"""FreeMIO 28. One text room, Telegram identity supplied by server.authenticated."""
import re
from flask import request, jsonify

DEVELOPER = 7369780636
EMOJI = ('❤️', '😂', '🔥', '😍', '😢', '🤣', '👍', '👎')
PAGE = 40
COMMANDS = {'سکوت': True, 'حذف سکوت': False}


class Denied(Exception):
    def __init__(self, reason='invalid', status=400):
        self.reason, self.status = reason, status


def number(body, key):
    value = body.get(key, 0)
    if type(value) is not int or not 0 <= value < 2**53:
        raise Denied()
    return value


def clean(value):
    if not isinstance(value, str):
        raise Denied()
    value = re.sub(r'[\x00-\x09\x0b-\x1f\u202a-\u202e\u2066-\u2069\ud800-\udfff]', '', value)
    return value.strip()


def identity(user):
    name = ' '.join(clean(user.get(k) or '') for k in ('first_name', 'last_name')).strip()
    photo = user.get('photo_url') or ''
    if not re.fullmatch(r'https://(?:t\.me|(?:[a-z0-9-]+\.)*telegram-cdn\.org|(?:[a-z0-9-]+\.)*telesco\.pe)/[^\s"<>]{1,1024}', photo):
        photo = ''
    return name[:128] or clean(user.get('username') or '')[:64] or 'کاربر', photo


def person(uid, name, photo):
    return dict(uid=uid, name=name, photo=photo, dev=uid == DEVELOPER, bot=uid == 0)


# Count only up to 101, but find replies independently even when far down the backlog.
STATE = """
WITH me AS (
 SELECT u.user_id,coalesce(m.seen,0) AS seen,m.muted
 FROM (SELECT %s::bigint AS user_id) u LEFT JOIN mio28.members m ON m.uid=u.user_id
 WHERE NOT EXISTS (
   SELECT FROM public.mio_user_bans b WHERE b.user_id=u.user_id AND b.active)
)
SELECT seen,muted,rev,
 (SELECT count(*)::int FROM (
   SELECT 1 FROM mio28.messages WHERE id>me.seen AND uid<>me.user_id
     AND NOT removed ORDER BY id LIMIT 101
 ) pending) AS unread,
 (SELECT id FROM mio28.messages WHERE id>me.seen AND uid<>me.user_id
   AND NOT removed ORDER BY id LIMIT 1) AS first,
 (SELECT id FROM mio28.messages WHERE id>me.seen AND target=me.user_id
   AND uid<>me.user_id AND NOT removed ORDER BY id LIMIT 1) AS mention
 FROM me CROSS JOIN mio28.room
"""


def state(cur, uid, ticks=False):
    query=STATE
    if ticks:
        query=query.replace('SELECT seen,muted,rev,','''SELECT seen,muted,rev,
          (SELECT coalesce(max(seen),0) FROM mio28.members WHERE uid>0 AND uid<>me.user_id) AS others_seen,''')
    cur.execute(query, (uid,))
    info = cur.fetchone()
    if not info:
        raise Denied('unavailable', 403)
    return dict(info)


def read_up_to(cur, uid, mid):
    if mid:
        cur.execute("""UPDATE mio28.members SET seen=%s WHERE uid=%s AND seen<%s
                       AND EXISTS(SELECT FROM mio28.messages WHERE id=%s)""", (mid, uid, mid, mid))


# Query a bounded slice before joining profile, quoted text and reaction counts.
def messages(cur, uid, select, args):
    cur.execute("""
    WITH batch AS (""" + select + """)
    SELECT s.id,s.rev,s.uid,s.body,s.removed,s.notice,s.parent,
      floor(extract(epoch FROM s.sent)*1000)::bigint AS ts,m.name,m.photo,
      p.uid AS p_uid,left(p.body,90) AS snippet,n.name AS p_name,n.photo AS p_photo,p.removed AS p_removed,
      (SELECT json_agg(a) FROM (
        SELECT emoji,count(*)::int AS n,bool_or(uid=%s) AS mine
        FROM mio28.reacts WHERE mid=s.id GROUP BY emoji ORDER BY count(*) DESC,emoji
      ) a) AS reactions
    FROM batch s JOIN mio28.members m ON m.uid=s.uid
     LEFT JOIN mio28.messages p ON s.parent=p.id
     LEFT JOIN mio28.members n ON n.uid=p.uid
    ORDER BY s.id""", (*args, uid))
    result = []
    for row in cur.fetchall():
        if row['removed']:
            result.append(dict(id=row['id'], rev=row['rev'], removed=True))
            continue
        msg = {k: row[k] for k in ('id', 'rev', 'ts', 'body', 'notice', 'reactions')}
        msg['sender'] = person(row['uid'], row['name'], row['photo'])
        if row['uid']==0 and row['body'].startswith('👤 ') and row['p_uid']:
            msg['card']=person(row['p_uid'],row['p_name'],row['p_photo'])
        if row['parent']:
            msg['quote'] = (dict(id=row['parent'], removed=True) if row['p_removed'] else
                            dict(id=row['parent'], uid=row['p_uid'], body=row['snippet'], name=row['p_name'],
                                 dev=row['p_uid'] == DEVELOPER, bot=row['p_uid'] == 0))
        result.append(msg)
    return result


def window(cur, uid, mode, anchor):
    if mode not in ('before', 'after', 'around', 'latest'):
        raise Denied()
    if mode == 'around' and anchor:
        query = """(SELECT * FROM mio28.messages WHERE NOT removed AND id<%s ORDER BY id DESC LIMIT 12)
                 UNION ALL (SELECT * FROM mio28.messages WHERE NOT removed AND id>=%s ORDER BY id LIMIT %s)"""
        args = (anchor, anchor, PAGE)
    elif mode in ('before', 'after'):
        op, order = ('<', 'DESC') if mode == 'before' else ('>', 'ASC')
        query = f"SELECT * FROM mio28.messages WHERE NOT removed AND id{op}%s ORDER BY id {order} LIMIT %s"
        args = (anchor, PAGE)
    else:
        query = "SELECT * FROM mio28.messages WHERE NOT removed ORDER BY id DESC LIMIT %s"
        args = (PAGE,)
    items = messages(cur, uid, query, args)
    lo = items[0]['id'] if items else anchor
    hi = items[-1]['id'] if items else anchor
    cur.execute("""SELECT EXISTS(SELECT FROM mio28.messages WHERE NOT removed AND id<%s) AS older,
                    EXISTS(SELECT FROM mio28.messages WHERE NOT removed AND id>%s) AS newer""", (lo, hi))
    return dict(items=items, **cur.fetchone())


def profile(cur, target):
    cur.execute("""SELECT uid,name,photo,joined_at FROM mio28.members WHERE uid=%s""", (target,))
    who = cur.fetchone()
    if not who:
        raise Denied('missing', 404)
    if target == 0:
        return dict(member=person(0,'Meowie','./meowie29.webp'),bio='بات میویی مینی اپ Freemeowie')
    # Older deployments can create individual game tables lazily.
    tables = dict(mines='freemeowie_mines_shared.rounds',
                  barrels='freemeowie_mines_shared.barrels',
                  doz='public.mio_doz_rounds', slots='public.mio_game_rounds')
    cur.execute("SELECT t FROM unnest(%s::text[]) AS t WHERE to_regclass(t) IS NOT NULL",
                (list(tables.values()),))
    available = {r['t'] for r in cur.fetchall()}
    counts = dict.fromkeys(tables, 0)
    parts = [f"(SELECT count(*) FROM {table} WHERE user_id=%s) AS {key}"
             for key, table in tables.items() if table in available]
    if parts:
        cur.execute("SELECT " + ", ".join(parts), (target,)*len(parts))
        counts.update(cur.fetchone())
    favorite = max(counts, key=counts.get)
    return dict(member=person(target, who['name'], who['photo']),
                joined=who['joined_at'].isoformat(), total=sum(counts.values()),
                game=favorite if counts[favorite] else None, hands=counts[favorite])


def is_meow(text):
    return ' '.join(text.replace('ي','ی').split()) in {'میو','مع','معو','میو میو'}


def meow_reply(cur, uid, mid, rev):
    # The chat room is already locked. Lock the wallet before reading the clock.
    cur.execute("SELECT balance FROM public.users WHERE user_id=%s FOR UPDATE", (uid,))
    if not cur.fetchone():
        raise Denied('not_started', 403)
    cur.execute("""WITH moment AS (SELECT clock_timestamp() AS t)
        SELECT t, COALESCE(ceil(extract(epoch FROM (
        (SELECT awarded_at FROM mio28.meow29 WHERE uid=%s ORDER BY awarded_at DESC LIMIT 1)
        + interval '5 minutes' - t))),0)::integer AS wait FROM moment""", (uid,))
    clock = cur.fetchone()
    if clock['wait'] > 0:
        minutes, seconds = divmod(clock['wait'], 60)
        answer = f"🐱 هنوز میوت نمیاد..\n⏳ باید {minutes}:{seconds:02d} صبر کنی"
    else:
        cur.execute("""UPDATE public.users SET balance=COALESCE(balance,0)+10000
                      WHERE user_id=%s RETURNING balance""", (uid,))
        balance = int(cur.fetchone()['balance'])
        cur.execute("""INSERT INTO mio28.meow29(mid,uid,awarded_at,balance_after)
                    VALUES(%s,%s,%s,%s)""", (mid,uid,clock['t'],balance))
        answer = (f"10,000 میو پوینت گرفتی 🐾\n💰 میو پوینت هات : {balance:,} 🪙\n"
                  "⏳ بعد از 5:00 میتونی دوباره میو میو کنی")
    cur.execute("""INSERT INTO mio28.messages(rev,uid,nonce,body,parent,target)
                  VALUES(%s,0,%s,%s,%s,%s)""", (rev, f'meow29_{mid}',answer,mid,uid))


def my_meows(cur, uid, mid, rev):
    cur.execute("""SELECT m.name,u.balance,
        to_char(m.joined_at AT TIME ZONE 'Asia/Tehran','YYYY/MM/DD') AS joined
        FROM mio28.members m JOIN public.users u ON m.uid=u.user_id WHERE m.uid=%s""",(uid,))
    r=cur.fetchone()
    if not r:
        raise Denied('not_started',403)
    name=' '.join(r['name'].split())
    answer=(f"👤 {name}\n💰 میو پوینت هات : {int(r['balance'] or 0):,} 🪙\n"
            f"📅 تاریخ عضویت در چت : {r['joined']}")
    cur.execute("""INSERT INTO mio28.messages(rev,uid,nonce,body,parent,target)
        VALUES(%s,0,%s,%s,%s,%s)""",(rev,f'meow29_{mid}',answer,mid,uid))


def change(cur, uid, op, body):
    # Single writer order makes committed revisions safe across Gunicorn workers.
    cur.execute("SELECT rev FROM mio28.room FOR UPDATE")
    rev = cur.fetchone()['rev'] + 1
    cur.execute("""SELECT muted,last_post>clock_timestamp()-interval '900 ms' AS rapid,
                   last_react>clock_timestamp()-interval '250 ms' AS tapped
                   FROM mio28.members WHERE uid=%s""", (uid,))
    actor = cur.fetchone()
    mid, target = number(body, 'id'), None
    if op == 'send':
        token = body.get('nonce')
        if not isinstance(token, str) or not re.fullmatch('[a-zA-Z0-9_-]{12,64}', token):
            raise Denied()
        cur.execute('SELECT id FROM mio28.messages WHERE uid=%s AND nonce=%s', (uid, token))
        replay = cur.fetchone()
        if replay:
            return replay['id']
    if actor['muted'] and op in ('send', 'react', 'edit'):
        raise Denied('muted', 403)
    if mid:
        cur.execute("SELECT uid,notice,body,rev FROM mio28.messages WHERE id=%s AND NOT removed", (mid,))
        original = cur.fetchone()
        if not original:
            raise Denied('missing', 404)
        target = original['uid']
    elif op != 'send':
        raise Denied()
    if op == 'send':
        text = clean(body.get('text'))
        if not text or len(text) > 1000 or text.count('\n') > 30:
            raise Denied('bad_text')
        command = ' '.join(text.split())
        notice = command in COMMANDS and mid != 0
        if notice:
            if uid != DEVELOPER or target in (0, DEVELOPER):
                raise Denied('forbidden', 403)
            muted = COMMANDS[command]
            cur.execute("UPDATE mio28.members SET muted=%s WHERE uid=%s", (muted, target))
            text = '🔇 کاربر سکوت شد.' if muted else '🔊 سکوت کاربر برداشته شد.'
        elif actor['rapid']:
            raise Denied('slow', 429)
        cur.execute("""INSERT INTO mio28.messages (rev,uid,nonce,body,parent,target,notice)
                     VALUES (%s,%s,%s,%s,%s,%s,%s) RETURNING id""",
                    (rev, uid, token, text, mid or None, target, notice))
        mid = cur.fetchone()['id']
        if notice:
            cur.execute("INSERT INTO mio28.moderation(mid,actor,target,muted) VALUES (%s,%s,%s,%s)",
                        (mid, uid, target, muted))
        cur.execute("UPDATE mio28.members SET last_post=clock_timestamp() WHERE uid=%s", (uid,))
        if is_meow(text):
            rev += 1
            meow_reply(cur, uid, mid, rev)
        elif text == 'میوهام':
            rev += 1
            my_meows(cur,uid,mid,rev)
    elif op == 'edit':
        if target != uid or original['notice'] or original['body'].startswith('🎭 Se7enpk:'):
            raise Denied('forbidden',403)
        text=clean(body.get('text'))
        if not text or len(text)>1000 or text.count('\n')>30 or text.startswith('🎭 Se7enpk:'):
            raise Denied('bad_text')
        if text == original['body']:
            return mid
        if number(body,'rev') != original['rev']:
            raise Denied('stale',409)
        if actor['rapid']:
            raise Denied('slow',429)
        # Editing never runs commands, changes nonce or grants a second reward.
        cur.execute("UPDATE mio28.messages SET body=%s,rev=%s WHERE id=%s AND uid=%s",(text,rev,mid,uid))
        cur.execute("UPDATE mio28.members SET last_post=clock_timestamp() WHERE uid=%s",(uid,))
    elif op == 'react':
        emoji = body.get('emoji')
        if actor['tapped']:
            raise Denied('slow', 429)
        if emoji == '':
            cur.execute('DELETE FROM mio28.reacts WHERE uid=%s AND mid=%s', (uid, mid))
        elif emoji in EMOJI:
            cur.execute("""INSERT INTO mio28.reacts(mid,uid,emoji) VALUES(%s,%s,%s)
                      ON CONFLICT(mid,uid) DO UPDATE SET emoji=excluded.emoji""", (mid, uid, emoji))
        else:
            raise Denied()
        cur.execute("UPDATE mio28.members SET last_react=clock_timestamp() WHERE uid=%s", (uid,))
        cur.execute("UPDATE mio28.messages SET rev=%s WHERE id=%s", (rev, mid))
    elif op == 'delete':
        if uid not in (target, DEVELOPER) or original['notice']:
            raise Denied('forbidden', 403)
        cur.execute("UPDATE mio28.messages SET removed=true,body='',rev=%s WHERE id=%s", (rev, mid))
        cur.execute("DELETE FROM mio28.reacts WHERE mid=%s", (mid,))
    else:
        raise Denied()
    cur.execute("UPDATE mio28.room SET rev=%s", (rev,))
    return mid


def handle(cur, user, op, body):
    uid = user['id']
    info = state(cur, uid, op=='sync')
    if op == 'badge':
        return info
    if op == 'open':
        name, photo = identity(user)
        cur.execute("""INSERT INTO mio28.members AS m(uid,name,photo) VALUES(%s,%s,%s)
          ON CONFLICT(uid) DO UPDATE SET name=excluded.name,photo=excluded.photo
          WHERE (m.name,m.photo) IS DISTINCT FROM (excluded.name,excluded.photo)""", (uid, name, photo))
        info = state(cur, uid, True)
        return dict(**info, me=person(uid, name, photo), **window(cur, uid, 'around', info['first']))
    if info['muted'] is None:
        raise Denied('join', 403)
    if op == 'viewers':
        mid=number(body,'id')
        after=number(body,'after')
        cur.execute('SELECT uid FROM mio28.messages WHERE id=%s AND NOT removed',(mid,))
        original=cur.fetchone()
        if not original:
            raise Denied('missing',404)
        cur.execute('''SELECT uid,name,photo FROM mio28.members
                       WHERE seen>=%s AND uid<>%s AND uid>%s ORDER BY uid LIMIT 31''',
                    (mid,original['uid'],after))
        people=cur.fetchall()
        return dict(viewers=[person(r['uid'],r['name'],r['photo']) for r in people[:30]],more=len(people)>30)
    if op == 'profile':
        return profile(cur, number(body, 'uid'))
    if op == 'page':
        return dict(**info, **window(cur, uid, body.get('mode'), number(body, 'id')))
    if op in ('sync', 'read'):
        seen = number(body, 'seen')
        if seen > info['seen']:
            read_up_to(cur, uid, seen)
            info.update(state(cur, uid))
        if op == 'read':
            return info
        since = number(body, 'rev')
        changed = []
        if since < info['rev']:
            changed = messages(cur, uid, """SELECT * FROM mio28.messages WHERE rev>%s
                      AND rev<=%s ORDER BY rev LIMIT 60""", (since, info['rev']))
            if len(changed) == 60:
                info['rev'] = max(m['rev'] for m in changed)
        return dict(**info, items=changed)
    if op == 'report':
        cur.execute("""INSERT INTO mio28.reports(mid,uid) SELECT id,%s FROM mio28.messages
          WHERE id=%s AND uid<>%s AND NOT removed ON CONFLICT DO NOTHING""",
                    (uid, number(body, 'id'), uid))
        return {}
    if op not in ('send', 'react', 'delete','edit'):
        raise Denied()
    mid = change(cur, uid, op, body)
    item = messages(cur, uid, "SELECT * FROM mio28.messages WHERE id=%s", (mid,))[0]
    result = dict(item=item)
    if op == 'send' and (is_meow(item.get('body','')) or item.get('body')=='میوهام'):
        replies = messages(cur,uid,"SELECT * FROM mio28.messages WHERE uid=0 AND nonce=%s",(f'meow29_{mid}',))
        if replies:
            result['bot_reply'] = replies[0]
            cur.execute("SELECT balance FROM public.users WHERE user_id=%s",(uid,))
            account=cur.fetchone()
            if account:
                result['balance']=int(account['balance'] or 0)
    return result


def register(app, authenticated, db_transaction):
    @app.post('/api/chat28/<op>')
    @authenticated
    def chat28(user, op):
        if (request.content_length or 0) > 16384:
            return jsonify(ok=False, error='too_large'), 413
        body = request.get_json(silent=True)
        if not isinstance(body, dict):
            return jsonify(ok=False, error='invalid'), 400
        try:
            with db_transaction() as cur:
                result = handle(cur, user, op, body)
            response = jsonify(ok=True, **result)
            response.headers['Cache-Control'] = 'private, no-store'
            return response
        except Denied as error:
            return jsonify(ok=False, error=error.reason), error.status
