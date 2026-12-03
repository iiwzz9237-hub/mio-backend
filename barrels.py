"""Authenticated barrel rounds. All commands serialize on the shared user row."""
import os
from secrets import randbelow

from flask import Blueprint, jsonify, request
from mines import (ENTRY_LIMIT, MinesError, automatic_withdrawal_pending,
                   integer_between, is_uuid, manual_withdrawal_pending)


def result_for(level, special_slot, picked, stake):
    won = picked == special_slot if level == 'hard' else picked != special_slot
    percent = 285 if level == 'hard' else 140
    return ('won', stake * percent // 100) if won else ('lost', 0)


def settle(cur, account, hand, slot, cap):
    balance = account['balance'] or 0
    if slot is None:
        status, payout = 'cancelled', hand['stake']
        if payout + balance > cap:
            raise MinesError('refund_capacity')
    else:
        status, gross = result_for(hand['level'], hand['special_slot'], slot, hand['stake'])
        payout = min(gross, max(0, cap - balance))
    cur.execute("""
        UPDATE freemeowie_mines_shared.barrels SET status=%s, payout=%s, picked=%s,
            ended_at=clock_timestamp() WHERE id=%s AND user_id=%s AND status='active'
    """, (status, payout, slot, hand['id'], account['user_id']))
    if cur.rowcount != 1:
        raise MinesError('round_changed')
    if payout:
        cur.execute("UPDATE users SET balance=COALESCE(balance,0)+%s WHERE user_id=%s",
                    (payout, account['user_id']))
    account['balance'] = balance + payout
    hand.update(status=status, payout=payout, picked=slot)


def latest(cur, uid):
    cur.execute("""
        SELECT id::text, status, stake, level, special_slot, picked, payout,
               expires_at <= clock_timestamp() AS expired
        FROM freemeowie_mines_shared.barrels WHERE user_id=%s
        ORDER BY started_at DESC, id DESC LIMIT 1
    """, (uid,))
    return cur.fetchone()


def pending(cur, uid):
    return automatic_withdrawal_pending(cur, uid) or manual_withdrawal_pending(cur, uid)


def expire_barrel(cur, uid, get_user_row, cap):
    account = get_user_row(cur, uid, lock=True)
    hand = latest(cur, uid)
    if hand and hand['status'] == 'active' and hand['expired'] and not pending(cur, uid):
        settle(cur, account, hand, None, cap)


def barrels_blueprint(authenticated, db_transaction, get_user_row, cap):
    routes = Blueprint('barrels', __name__, url_prefix='/api/barrels')

    @routes.errorhandler(MinesError)
    def invalid(error):
        return jsonify(ok=False, error=error.code), error.status

    @routes.after_request
    def private(response):
        response.headers['Cache-Control'] = 'no-store'
        return response

    @routes.get('/status', defaults={'action': 'status'})
    @routes.post('/<action>')
    @authenticated
    def handle(user, action):
        body = request.get_json(silent=True) or {}
        uid = user['id']
        fields = {'start': {'request_id','previous_round','level','stake'},
                  'pick': {'round_id','slot'}, 'leave': {'round_id'}}
        if action != 'status':
            if action not in fields:
                raise MinesError('unknown_action', 404)
            if not isinstance(body, dict) or set(body) != fields[action]:
                raise MinesError('invalid_input', 400)
            if action == 'start':
                if (not is_uuid(body['request_id']) or body['level'] not in ('easy','hard')
                        or not integer_between(body['stake'], 1, ENTRY_LIMIT-1)
                        or body['previous_round'] is not None and not is_uuid(body['previous_round'])):
                    raise MinesError('invalid_input', 400)
            elif not is_uuid(body['round_id']) or action == 'pick' and not integer_between(body['slot'],0,2):
                raise MinesError('invalid_input', 400)

        with db_transaction() as cur:
            account = get_user_row(cur, uid, lock=True)
            if not account:
                raise MinesError('not_started', 403)
            hand = latest(cur, uid)
            enabled = os.environ.get('BARRELS_ENABLED', '1') == '1'
            if enabled:
                cur.execute("""SELECT EXISTS (SELECT FROM freemeowie_mines_shared.barrel_access
                               WHERE user_id=%s AND valid_until > clock_timestamp()) AS allowed""", (uid,))
                enabled = cur.fetchone()['allowed']
            def snapshot():
                visible = {k: hand[k] for k in ('id','status','stake','level','picked','payout')} if hand else None
                return jsonify(ok=True, round=visible, balance=int(account['balance'] or 0),
                               play_enabled=enabled, entry_limit=ENTRY_LIMIT)

            if hand and hand['status'] == 'active' and hand['expired']:
                if pending(cur, uid):
                    raise MinesError('withdrawal_pending')
                settle(cur, account, hand, None, cap)
                if action == 'pick':
                    return jsonify(ok=False, error='round_changed'), 409
            if action == 'status':
                return snapshot()
            if action == 'start':
                rid, level, stake = body['request_id'], body['level'], body['stake']
                if hand and hand['id'] == rid:
                    if level != hand['level'] or stake != hand['stake']:
                        raise MinesError('request_conflict')
                    return snapshot()
                if not enabled:
                    raise MinesError('read_only', 403)
                if (hand and hand['status'] == 'active') or body['previous_round'] != (hand and hand['id']):
                    raise MinesError('round_changed')
                if pending(cur, uid):
                    raise MinesError('withdrawal_pending')
                if (account['balance'] or 0) >= ENTRY_LIMIT:
                    raise MinesError('entry_limit')
                if (account['balance'] or 0) < stake:
                    raise MinesError('insufficient_balance')
                cur.execute("""INSERT INTO freemeowie_mines_shared.barrels(id,user_id,level,stake,special_slot)
                               VALUES (%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING""",
                            (rid, uid, level, stake, randbelow(3)))
                if cur.rowcount != 1:
                    raise MinesError('request_conflict')
                cur.execute("""UPDATE users SET balance=balance-%s WHERE user_id=%s
                               AND balance >= %s AND balance < %s RETURNING balance""",
                            (stake, uid, stake, ENTRY_LIMIT))
                row = cur.fetchone()
                if not row:
                    raise MinesError('insufficient_balance')
                account['balance'] = row['balance']
                hand = dict(id=rid, level=level, stake=stake, status='active', picked=None, payout=0)
            else:
                if not hand or body['round_id'] != hand['id']:
                    raise MinesError('round_changed')
                slot = body.get('slot')
                if hand['status'] != 'active':
                    if (action == 'leave' and hand['status'] == 'cancelled' or
                            action == 'pick' and hand['picked'] == slot):
                        return snapshot()
                    raise MinesError('round_changed')
                if pending(cur, uid):
                    raise MinesError('withdrawal_pending')
                settle(cur, account, hand, slot, cap)
            return snapshot()
    return routes
