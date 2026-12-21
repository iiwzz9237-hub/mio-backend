"""Shared PostgreSQL unit of work. All callers own the transaction, never do I/O to Telegram here."""
import hashlib
import json
import re
import time
import uuid

CAP = 500_000_000
UNIT = 10_000
RATE = 700
MAX_BALANCE = 10**38 - 1
MAX_TRIES = 6


class Problem(Exception):
    def __init__(self, code, message, status=409):
        self.code, self.status = code, status
        super().__init__(message)


def check(ok, code='invalid', msg='درخواست معتبر نیست.', status=400):
    if not ok:
        raise Problem(code, msg, status)


def dump(obj):
    return json.dumps(obj, ensure_ascii=False, sort_keys=True, separators=(',', ':'))


def new_id():
    return str(uuid.uuid4())


def valid_id(value):
    check(isinstance(value, str) and re.fullmatch(
        r'[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}', value))
    return value


def exact(body, *keys):
    check(type(body) is dict and set(body) == set(keys))


def toman(s):
    check(type(s) is str and re.fullmatch('[1-9][0-9]{0,37}', s),
          'amount', 'مبلغ باید عدد صحیح مثبت با حداکثر 38 رقم باشد.')
    return int(s)


def normalize(items):
    check(type(items) is list and len(items) <= 500,
          'rows', 'تعداد ردیف‌های سبد بیش از حد مجاز است.')
    rows = {}
    total = 0
    for row in items:
        exact(row, 'points', 'qty')
        p, q = row['points'], row['qty']
        check(type(p) is int and type(q) is int and p > 0 and p % UNIT == 0 and q > 0,
              'units', 'مقدار باید مثبت و مضرب 10,000 میوپوینت باشد.')
        total += p*q
        check(total <= CAP, 'cap', 'مجموع هر سفارش حداکثر 500,000,000 میوپوینت است.')
        rows[p] = rows.get(p, 0) + q
    return [{'points': p, 'qty': q} for p, q in rows.items()], total


def guard(c, u, lock=False):
    if lock:
        c.execute('SELECT user_id FROM public.users WHERE user_id=%s FOR UPDATE', (u,))
        check(c.fetchone(), 'inactive', 'ابتدا ربات را با Start فعال کن.', 403)
    c.execute('''SELECT 1 FROM public.users WHERE user_id=%s AND NOT EXISTS
                 (SELECT 1 FROM public.mio_user_bans WHERE user_id=%s AND active)''', (u, u))
    check(c.fetchone(), 'inactive', 'حساب فعال لازم است. وضعیت را در ربات بررسی کن.', 403)


def wallet(c, u, lock=False):
    if lock:
        c.execute('INSERT INTO wallets(uid) VALUES(%s) ON CONFLICT DO NOTHING', (u,))
    c.execute('SELECT balance FROM wallets WHERE uid=%s' + (' FOR UPDATE' if lock else ''), (u,))
    return int((c.fetchone() or {}).get('balance', 0))


def move(c, u, ref, op, delta):
    # All debits/credits, including those from /shop_pending, serialize on this wallet.
    check(0 < abs(delta) <= MAX_BALANCE)
    c.execute('''UPDATE wallets SET balance=balance+%s WHERE uid=%s
                 AND balance+%s BETWEEN 0 AND 99999999999999999999999999999999999999 RETURNING balance''', (delta, u, delta))
    row = c.fetchone()
    check(row, 'funds', 'موجودی کافی نیست یا مانده از ظرفیت حساب خارج می‌شود.', 409)
    c.execute('INSERT INTO ledger(id,op,uid,delta,after_balance) VALUES(%s,%s,%s,%s,%s)',
              (ref, op, u, delta, row['balance']))
    return int(row['balance'])


def cart(c, u):
    c.execute('SELECT version,items FROM carts25 WHERE uid=%s', (u,))
    row = c.fetchone()
    return dict(version=int(row['version']), items=json.loads(row['items'])) if row else dict(version=0, items=[])


def write_cart(c, u, version, rows):
    version += 1
    c.execute('''INSERT INTO carts25(uid,version,items) VALUES(%s,%s,%s)
                 ON CONFLICT(uid) DO UPDATE SET version=excluded.version,items=excluded.items''',
              (u, version, dump(rows)))
    return dict(version=version, items=rows)


def notify(c, u, ref, event, body='', target='user'):
    c.execute('''INSERT INTO outbox25(ref,event,target,uid,body) VALUES(%s,%s,%s,%s,%s)
                 ON CONFLICT(ref,event,target) DO NOTHING''', (ref, event, target, u, body))


def previous(c, u, kind, rid, payload=None):
    check(kind in ('order','invoice','resend','cart'))
    c.execute('SELECT payload,result FROM ops25 WHERE uid=%s AND kind=%s AND rid=%s',
              (u, kind, valid_id(rid)))
    rec = c.fetchone()
    if not rec:
        return None
    check(payload is None or rec['payload'] == dump(payload), 'reuse',
          'این شناسه برای درخواست دیگری استفاده شده است.', 409)
    return json.loads(rec['result'])


def versioned(c, u, version):
    current = cart(c, u)
    check(type(version) is int and version == current['version'], 'stale',
          'سبد خرید تغییر کرده است. دوباره بررسی کن.', 409)
    return current


def summary(c, u, version, balance):
    rows, p = normalize(versioned(c, u, version)['items'])
    check(p > 0, 'empty', 'سبد خرید خالی است.')
    cost = p*RATE//1_000_000
    check(balance >= cost, 'funds', 'موجودی کیف پول کافی نیست.', 409)
    c.execute('SELECT card FROM mio_cards.profile(%s)', (u,))
    card = (c.fetchone() or {}).get('card')
    check(isinstance(card, str) and re.fullmatch('[0-9]{10,20}', card), 'card',
          'ابتدا کارت میویی مقصد را در بخش برداشت ربات ثبت کن.', 409)
    return dict(points=p, qty=sum(x['qty'] for x in rows), amount=str(cost), card=card,
                before=str(balance), after=str(balance-cost), version=version)


def quote(c, u, body):
    exact(body, 'version')
    guard(c, u, True)
    b = wallet(c, u, True)
    data = summary(c, u, body['version'], b)
    key = new_id()
    c.execute('''INSERT INTO quotes25(uid,id,version,points,amount,card,balance,expires)
        VALUES(%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT(uid) DO UPDATE SET
        id=excluded.id,version=excluded.version,points=excluded.points,amount=excluded.amount,
        card=excluded.card,balance=excluded.balance,expires=excluded.expires''',
              (u, key, data['version'], data['points'], int(data['amount']), data['card'], b, int(time.time())+300))
    return dict(data, quote=key)


def order_notices(c, u, ref, p, amount, card):
    notify(c, u, ref, 'order', f"""✅ سفارش شما با موفقیت ثبت شد!
🪙 مقدار میوپوینت — {p:,}
💰 مبلغ پرداختی — {amount:,} تومان
💳 کارت میویی مقصد — {card}
🧾 کد پیگیری — {ref}
⏳ سفارش شما در انتظار انجام توسط مدیریت است.""")
    notify(c, u, ref, 'review', target='admin')


def buy(c, u, body, b):
    exact(body, 'rid','quote','confirm')
    check(body['confirm'] is True)
    c.execute('SELECT * FROM quotes25 WHERE uid=%s AND id=%s FOR UPDATE', (u, valid_id(body['quote'])))
    q = c.fetchone()
    changed = 'پیش‌فاکتور تغییر کرده یا منقضی شده است. دوباره تأیید کن.'
    check(q and q['expires'] >= int(time.time()), 'requote', changed, 409)
    data = summary(c, u, q['version'], b)
    p, amount, card = data['points'], int(data['amount']), data['card']
    check((p, amount, card, b) == (q['points'], q['amount'], q['card'], q['balance']),
          'requote', changed, 409)
    ref = new_id()
    c.execute('INSERT INTO tickets(id,uid,points,amount,card) VALUES(%s,%s,%s,%s,%s)',
              (ref, u, p, amount, card))
    move(c, u, ref, 'purchase', -amount)
    # This version must still contain exactly the quoted rows. Newer carts are never cleared.
    write_cart(c, u, q['version'], [])
    c.execute('DELETE FROM quotes25 WHERE uid=%s', (u,))
    order_notices(c,u,ref,p,amount,card)
    return dict(ref=ref, state='pending')


def write(c, u, kind, body):
    check(type(body) is dict)
    rid = valid_id(body.get('rid'))
    guard(c, u, True)
    replay = previous(c, u, kind, rid, body)
    if replay:
        return replay
    b = wallet(c, u, True)
    if kind == 'cart':
        exact(body, 'rid', 'version', 'items')
        versioned(c, u, body['version'])
        rows, _ = normalize(body['items'])
        result = write_cart(c, u, body['version'], rows)
    elif kind == 'order':
        result = buy(c, u, body, b)
    elif kind == 'invoice':
        exact(body, 'rid', 'amount')
        amount = toman(body['amount'])
        ref = new_id()
        c.execute('INSERT INTO invoices25(id,uid,amount) VALUES(%s,%s,%s)', (ref, u, amount))
        notify(c, u, ref, 'invoice')
        result = dict(ref=ref)
    else:
        exact(body, 'rid','ref')
        ref = valid_id(body['ref'])
        inv = invoice(c, u, ref, True)
        check(inv['state'] in ('open','awaiting'), 'closed', 'این فاکتور باز نیست.', 409)
        requeue(c, ref, 'invoice', u)
        result = dict(ref=ref)
    c.execute('INSERT INTO ops25(uid,kind,rid,payload,result) VALUES(%s,%s,%s,%s,%s)',
              (u, kind, rid, dump(body), dump(result)))
    return result


def invoice(c, u, ref, lock=False):
    c.execute('SELECT * FROM invoices25 WHERE uid=%s AND id=%s' + (' FOR UPDATE' if lock else ''),
              (u, valid_id(ref)))
    r = c.fetchone()
    check(r, 'missing', 'فاکتور یافت نشد.', 404)
    return r


def set_prompt(c, u, ref, message_id):
    guard(c, u, True)
    r = invoice(c, u, ref, True)
    check(r['state'] in ('open','awaiting'), 'closed', 'فاکتور بسته شده است.')
    c.execute("""UPDATE invoices25 SET prompt=%s,state='awaiting',changed=now()
                 WHERE uid=%s AND id=%s""", (message_id, u, ref))


def cancel_invoice(c, u, ref):
    guard(c, u, True)
    r = invoice(c, u, ref, True)
    if r['state'] == 'cancelled':
        return
    check(r['state'] in ('open','awaiting'), 'closed', 'این فاکتور در اختیار مدیریت است.')
    c.execute("UPDATE invoices25 SET state='cancelled',changed=now() WHERE uid=%s AND id=%s", (u,ref))
    obsolete(c, ref, 'invoice')


def receipt(c, u, ref, mid, photo):
    guard(c, u, True)
    inv = invoice(c, u, ref, True)
    check(inv['state'] == 'awaiting' and inv['prompt'] == mid, 'expired',
          'روی آخرین پیام درخواست رسیدِ همان فاکتور پاسخ بده.')
    check(photo and len(photo) <= 6_000_000, 'photo', 'عکس معتبر تا 6 مگابایت بفرست.')
    digest = hashlib.sha256(photo).hexdigest()
    c.execute('''INSERT INTO tickets(id,uid,amount,receipt,hash) VALUES(%s,%s,%s,%s,%s)
                 ON CONFLICT(hash) DO NOTHING RETURNING id''', (ref,u,inv['amount'],photo,digest))
    check(c.fetchone(), 'duplicate', 'این عکس قبلاً ثبت شده است.', 409)
    c.execute("UPDATE invoices25 SET state='submitted',changed=now() WHERE uid=%s AND id=%s", (u,ref))
    obsolete(c, ref, 'invoice')
    receipt_notices(c,u,ref)


def receipt_notices(c,u,ref):
    notify(c,u,ref,'review',target='admin')
    notify(c,u,ref,'receipt','✅ رسید در صف بررسی مدیریت ثبت شد.\nکد پیگیری — '+ref)


def obsolete(c, ref, event):
    c.execute("""UPDATE outbox25 SET state='obsolete',updated=now(),lease=NULL WHERE ref=%s AND event=%s
                 AND state NOT IN ('sent','obsolete')""", (ref,event))


def decide(c, manager, admin, ref, approve):
    check(manager == admin and type(approve) is bool, 'forbidden', 'فقط مدیر می‌تواند تصمیم بگیرد.', 403)
    # Match the locking order of the app, card updates and the private store. This also keeps
    # a snapshot from mixing a pre-decision balance with a post-decision ticket or ledger.
    # A ban after an order must not prevent refunding the original wallet.
    c.execute("SELECT user_id FROM public.users WHERE user_id=(SELECT uid FROM tickets WHERE id=%s) FOR UPDATE",
              (valid_id(ref),))
    c.execute("SELECT uid,points,amount,state FROM tickets WHERE id=%s FOR UPDATE", (valid_id(ref),))
    r = c.fetchone()
    check(r and r['state']=='pending', 'closed', 'این درخواست قبلاً بررسی شده یا وجود ندارد.', 409)
    u, a = r['uid'], int(r['amount'])
    state = 'approved' if approve else 'cancelled'
    c.execute("""UPDATE tickets SET state=%s,manager=%s,decided=now()
                 WHERE id=%s AND state='pending' RETURNING id""", (state,manager,ref))
    check(c.fetchone(), 'closed', 'قبلاً بررسی شده است.', 409)
    if r['points'] is None:
        text = '❌ درخواست شارژ لغو شد. موجودی تغییری نکرد.'
        if approve:
            # Leave room for refunds of outstanding purchases, including legacy orders.
            b = wallet(c,u,True)
            c.execute("SELECT sum(amount) AS reserved FROM tickets WHERE uid=%s AND points IS NOT NULL AND state='pending'", (u,))
            check(b + a + int(c.fetchone()['reserved'] or 0) <= MAX_BALANCE, 'overflow',
                  'این شارژ از ظرفیت کیف پول پس از احتساب برگشتی‌های باز بیشتر است.')
            b = move(c,u,ref,'deposit',a)
            text = f'✅ شارژ تأیید شد. مبلغ {a:,} تومان، موجودی جدید {b:,} تومان'
    elif approve:
        text = '✅ سفارش شما با موفقیت انجام شد'
    else:
        b = move(c,u,ref,'refund',a)
        text = f'❌ سفارش لغو شد. {a:,} تومان برگشت. موجودی جدید {b:,} تومان'
    obsolete(c,ref,'review')
    obsolete(c,ref,'receipt')
    notify(c,u,ref,'decision',text+'\nکد پیگیری — '+ref)
    return state

def history(c, u, ref=None, page=0, size=20):
    key = ' AND r.ref=%s' if ref else ''
    args = (u, u, valid_id(ref)) if ref else (u, u)
    c.execute("""SELECT r.*,d.state AS delivery,d.reason AS reason,a.state AS review,
                 f.state AS decision FROM (
                 SELECT i.id AS ref,i.amount,NULL AS points,
                    coalesce(t.state,i.state) AS state,i.created,'invoice' AS kind
                    FROM invoices25 i LEFT JOIN tickets t ON i.id=t.id AND i.uid=t.uid WHERE i.uid=%s
                 UNION ALL
                 SELECT t.id,t.amount,t.points,t.state,t.created,
                    CASE WHEN t.points IS NULL THEN 'deposit' ELSE 'order' END
                    FROM tickets t LEFT JOIN invoices25 i ON i.id=t.id
                    WHERE t.uid=%s AND i.id IS NULL
                 ) r LEFT JOIN outbox25 d ON d.ref=r.ref AND d.event=r.kind AND d.target='user'
                   LEFT JOIN outbox25 a ON a.ref=r.ref AND a.event='review' AND a.target='admin'
                   LEFT JOIN outbox25 f ON f.ref=r.ref AND f.event='decision' AND f.target='user'
                 WHERE 1=1""" + key + " ORDER BY r.created DESC,r.ref DESC LIMIT %s OFFSET %s",
              args+(size+1, page*size))
    rows=c.fetchall()
    if ref:
        check(rows, 'missing', 'درخواستی با این مشخصات پیدا نشد.', 404)
    return dict(records=[dict(ref=str(r['ref']), kind=r['kind'], state=r['state'],
                         created=str(r['created']), amount=str(int(r['amount'])),
                         points=str(int(r['points'])) if r['points'] else None,
                         notice=r['delivery'], reason=r['reason'], review=r['review'], decision=r['decision'])
                         for r in rows[:size]], more=len(rows)>size)


def ledger(c,u,page=0,size=20):
    c.execute('''SELECT id,op,delta,after_balance,created FROM ledger WHERE uid=%s
                 ORDER BY created DESC,id DESC,op LIMIT %s OFFSET %s''', (u,size+1,page*size))
    rows=c.fetchall()
    return dict(entries=[dict(ref=str(r['id']),op=r['op'],delta=str(int(r['delta'])),
                         balance=str(int(r['after_balance'])),created=str(r['created']))
                         for r in rows[:size]],moreLedger=len(rows)>size)


def snapshot(c,u):
    # All data from a single transaction. Writers take this same user row first.
    guard(c,u,True)
    b=wallet(c,u)
    c.execute("""SELECT 1 FROM invoices25 WHERE uid=%s AND state IN ('open','awaiting')
                 UNION ALL SELECT 1 FROM tickets WHERE uid=%s AND state='pending'
                 UNION ALL SELECT 1 FROM outbox25 WHERE uid=%s AND state IN ('queued','sending','retry')
                 LIMIT 1""",(u,u,u))
    active=bool(c.fetchone())
    return dict(balance=str(b),cap=CAP,rate=RATE,unit=UNIT,cart=cart(c,u),active=active,
                **history(c,u),**ledger(c,u))


def requeue(c,ref,event,u=None):
    target = 'admin' if event=='review' else 'user'
    c.execute("""UPDATE outbox25 SET state='queued',attempts=0,due=0,lease=NULL,reason=NULL,updated=now()
              WHERE ref=%s AND event=%s AND target=%s AND state IN ('failed','unknown')
              AND due<=%s""" + (" AND uid=%s" if u is not None else "") + " RETURNING ref",
              (valid_id(ref),event,target,int(time.time())) + ((u,) if u is not None else ()))
    check(c.fetchone(), 'not_retryable', 'ارسال در جریان است، قبلاً انجام شده یا هنوز زمان تکرار نرسیده است.', 409)


def claim(c,now):
    # A crash after Telegram accepted a send is not evidence that it failed.
    c.execute("""UPDATE outbox25 SET state='unknown',reason='timeout',lease=NULL,updated=now()
                 WHERE state='sending' AND until_at<=%s AND attempts>=%s""", (now,MAX_TRIES))
    c.execute("""SELECT * FROM outbox25 WHERE
                 (state IN ('queued','retry') AND due<=%s) OR (state='sending' AND until_at<=%s)
                 ORDER BY due,created,ref LIMIT 1 FOR UPDATE SKIP LOCKED""", (now,now))
    r=c.fetchone()
    if not r:
        return None
    token=new_id()
    c.execute("""UPDATE outbox25 SET lease=%s,until_at=%s,state='sending',attempts=attempts+1,updated=now()
                 WHERE ref=%s AND event=%s AND target=%s""", (token,now+100,r['ref'],r['event'],r['target']))
    return dict(r,ref=str(r['ref']),lease=token,attempts=r['attempts']+1)


def finish(c,job,state,mid=None,reason=None,delay=0):
    if state=='retry' and job['attempts']>=MAX_TRIES:
        state='unknown' if reason=='timeout' else 'failed'
    c.execute("""UPDATE outbox25 SET state=%s,reason=%s,message_id=%s,due=%s,lease=NULL,until_at=NULL,
                 updated=now() WHERE ref=%s AND event=%s AND target=%s AND lease=%s AND state='sending'
                 RETURNING ref""", (state,reason,mid,int(time.time())+delay,
                 job['ref'],job['event'],job['target'],job['lease']))
    return bool(c.fetchone())

