"""Diamond Mines using the shared account. New rounds use an explicit deployment switch."""
import os
from math import comb
from secrets import SystemRandom
from uuid import UUID, uuid4

from flask import Blueprint, jsonify, request
from psycopg2.extras import Json


ENTRY_LIMIT = 380_000
rng = SystemRandom()


class MinesError(Exception):
    def __init__(self, code, status=409):
        self.code = code
        self.status = status


def is_uuid(value):
    if not isinstance(value, str) or len(value) != 36:
        return False
    try:
        return str(UUID(value)) == value
    except ValueError:
        return False


def integer_between(value, low, high):
    return type(value) is int and low <= value <= high


def validate_command(action, body):
    fields = {
        'start': {'stake', 'bomb_count', 'previous_round'},
        'reveal': {'round_id', 'opened_count', 'tile'},
        'collect': {'round_id', 'opened_count'},
        'leave': {'round_id', 'opened_count'},
    }
    if action not in fields:
        raise MinesError('unknown_action', 404)
    if not isinstance(body, dict) or set(body) != fields[action] | {'request_id'}:
        raise MinesError('invalid_input', 400)
    if not is_uuid(body['request_id']):
        raise MinesError('invalid_input', 400)
    if action == 'start':
        valid = (integer_between(body['stake'], 1, ENTRY_LIMIT - 1)
                 and integer_between(body['bomb_count'], 1, 24)
                 and (body['previous_round'] is None or is_uuid(body['previous_round'])))
    else:
        valid = (is_uuid(body['round_id']) and integer_between(body['opened_count'], 0, 24)
                 and (action != 'reveal' or integer_between(body['tile'], 0, 24)))
    if not valid:
        raise MinesError('invalid_input', 400)


def gross_payout(stake, bombs, opened):
    if not opened:
        return 0
    return stake * comb(25, opened) // comb(25 - bombs, opened)


def new_rounds_enabled():
    return os.environ.get('MINES_ENABLED', '0').strip() == '1'


def schema_ready(cur):
    cur.execute("""
        SELECT to_regclass('freemeowie_mines_shared.rounds') IS NOT NULL AND
               to_regclass('freemeowie_mines_shared.requests') IS NOT NULL AS ready
    """)
    return cur.fetchone()['ready']


def automatic_withdrawal_pending(cur, uid):
    # The v17 bot marks confirmed transfers as settled only after updating balance.
    cur.execute("""
        SELECT EXISTS (SELECT 1 FROM withdraw_queue q WHERE q.user_id = %s
            AND (q.status IN (0,1) OR (q.status = 2 AND
                to_jsonb(q)->>'mio_auto_settled' = 'false'))) AS pending
    """, (uid,))
    if cur.fetchone()['pending']:
        return True
    cur.execute("SELECT to_regclass('withdraw_success') IS NOT NULL AS present")
    if not cur.fetchone()['present']:
        return False
    cur.execute("""
        SELECT EXISTS (SELECT 1 FROM withdraw_success WHERE user_id = %s
                       AND status IN (1,2)) AS pending
    """, (uid,))
    return cur.fetchone()['pending']


def manual_withdrawal_pending(cur, uid):
    # The bot owns this lock. The minimal local test schema may not have it.
    # Read it only after the account row has been locked by the caller.
    cur.execute("""
        SELECT (to_jsonb(u)->>'mio_manual_lock') IS NOT NULL AS pending
        FROM users u WHERE u.user_id = %s
    """, (uid,))
    row = cur.fetchone()
    if row and row['pending']:
        return True
    cur.execute("SELECT to_regclass('mio_manual_withdrawals') IS NOT NULL AS present")
    if not cur.fetchone()['present']:
        return False
    cur.execute("""
        SELECT EXISTS (SELECT 1 FROM mio_manual_withdrawals
                       WHERE user_id = %s AND status = 'pending') AS pending
    """, (uid,))
    return cur.fetchone()['pending']


# Scalar subquery returns SQL NULL when the account has no rounds.
_LATEST_HAND = """
    (SELECT row_to_json(r) FROM (
        SELECT id, status, stake, bombs, opened, payout,
               expires_at <= clock_timestamp() AS expired
        FROM freemeowie_mines_shared.rounds WHERE user_id = %(uid)s
        ORDER BY started_at DESC, id DESC LIMIT 1
    ) AS r)
"""


def account_and_round(cur, uid):
    cur.execute(f"""
        SELECT balance, {_LATEST_HAND} AS hand FROM users WHERE user_id = %(uid)s
    """, {'uid': uid})
    return cur.fetchone()


def snapshot(enabled, balance_cap, hand=None, withdrawal_pending=False, balance=None):
    visible = None
    if hand:
        active = hand['status'] == 'active'
        count = len(hand['bombs'])
        visible = dict(id=str(hand['id']), status=hand['status'], stake=hand['stake'],
                       bomb_count=count, opened=hand['opened'], payout=hand['payout'],
                       gross_value=gross_payout(hand['stake'], count, len(hand['opened']))
                       if active else 0)
        if not active:
            visible['bombs'] = hand['bombs']
    return jsonify(ok=True, play_enabled=enabled, entry_limit=ENTRY_LIMIT, balance_cap=balance_cap,
                   withdrawal_pending=withdrawal_pending, round=visible, balance=balance)


def start(cur, account, hand, body):
    previous = str(hand['id']) if hand else None
    if body['previous_round'] != previous or (hand and hand['status'] == 'active'):
        raise MinesError('round_changed')
    stake, count, uid = body['stake'], body['bomb_count'], account['user_id']
    balance = account['balance'] or 0
    if stake > balance:
        raise MinesError('insufficient_balance')
    cur.execute("""
        UPDATE users SET balance = balance - %s
        WHERE user_id = %s AND balance >= %s AND balance < %s
    """, (stake, uid, stake, ENTRY_LIMIT))
    if cur.rowcount != 1:
        raise MinesError('insufficient_balance')
    hand_id = str(uuid4())
    cur.execute("""
        INSERT INTO freemeowie_mines_shared.rounds (id, user_id, stake, bombs) VALUES (%s,%s,%s,%s)
    """, (hand_id, uid, stake, rng.sample(range(25), count)))
    return hand_id


def play(cur, account, hand, action, body, balance_cap):
    if (not hand or str(hand['id']) != body['round_id'] or hand['status'] != 'active'
            or len(hand['opened']) != body['opened_count']):
        raise MinesError('round_changed')
    opened = list(hand['opened'])
    status = 'active'
    if action == 'leave' and not opened:
        status = 'cancelled'
    elif action in ('collect', 'leave'):
        if not opened:
            raise MinesError('choose_first')
        status = 'collected'
    else:
        tile = body['tile']
        if tile in opened:
            raise MinesError('round_changed')
        if tile in hand['bombs']:
            status = 'lost'
        else:
            opened.append(tile)
            if len(opened) + len(hand['bombs']) == 25:
                status = 'won'

    payout = 0
    if status in ('collected', 'won', 'cancelled'):
        gross = (hand['stake'] if status == 'cancelled' else
                 gross_payout(hand['stake'], len(hand['bombs']), len(opened)))
        if status == 'cancelled' and gross + (account['balance'] or 0) > balance_cap:
            raise MinesError('refund_capacity')
        payout = min(gross, max(0, balance_cap - (account['balance'] or 0)))
        cur.execute("UPDATE users SET balance = COALESCE(balance,0) + %s WHERE user_id = %s",
                    (payout, account['user_id']))
    cur.execute("""
        UPDATE freemeowie_mines_shared.rounds SET opened = %s, status = %s, payout = %s,
               expires_at = clock_timestamp() + interval '15 minutes',
               ended_at = CASE WHEN %s THEN clock_timestamp() ELSE NULL END WHERE id = %s
    """, (opened, status, payout, status != 'active', hand['id']))
    return str(hand['id'])


def expire_mine(cur, uid, get_user_row, balance_cap):
    account = get_user_row(cur, uid, lock=True)
    state = account_and_round(cur, uid)
    hand = state['hand']
    if (hand and hand['status'] == 'active' and hand['expired']
            and not automatic_withdrawal_pending(cur, uid) and not manual_withdrawal_pending(cur, uid)):
        play(cur, account, hand, 'leave', dict(round_id=hand['id'], opened_count=len(hand['opened'])), balance_cap)
        return account_and_round(cur, uid)
    return state


def mines_blueprint(authenticated, db_transaction, get_user_row, balance_cap):
    routes = Blueprint('mines', __name__, url_prefix='/api/mines/v2')

    @routes.after_request
    def private_response(response):
        response.headers['Cache-Control'] = 'no-store'
        return response

    @routes.errorhandler(MinesError)
    def invalid(error):
        return jsonify(ok=False, error=error.code), error.status

    @routes.get('/status')
    @authenticated
    def status(user):
        with db_transaction() as cur:
            uid = user['id']
            ready = schema_ready(cur)
            account = account_and_round(cur, uid) if ready else get_user_row(cur, uid)
            if not account:
                raise MinesError('not_started', 403)
            enabled = new_rounds_enabled() and ready
            hand = account.get('hand')
            pending = (automatic_withdrawal_pending(cur, user['id']) or
                       manual_withdrawal_pending(cur, user['id']))
            if hand and hand['status'] == 'active' and hand['expired'] and not pending:
                account = expire_mine(cur, uid, get_user_row, balance_cap)
                hand = account['hand']
            return snapshot(enabled, balance_cap, hand, pending, int(account["balance"] or 0))

    @routes.post('/<action>')
    @authenticated
    def command(user, action):
        body = request.get_json(silent=True)
        validate_command(action, body)
        uid = user['id']
        record = {'action': action, **body}
        with db_transaction() as cur:
            account = get_user_row(cur, uid, lock=True)
            if not account:
                raise MinesError('not_started', 403)
            if not schema_ready(cur):
                raise MinesError('read_only', 403)
            enabled = new_rounds_enabled()
            cur.execute(f"""
                SELECT {_LATEST_HAND} AS hand,
                       (SELECT command FROM freemeowie_mines_shared.requests
                        WHERE user_id = %(uid)s AND request_id = %(request_id)s) AS receipt
            """, {'uid': uid, 'request_id': body['request_id']})
            state = cur.fetchone()
            hand, receipt = state['hand'], state['receipt']
            if receipt is not None:
                if receipt != record:
                    raise MinesError('request_conflict')
                return snapshot(enabled, balance_cap, hand,
                                automatic_withdrawal_pending(cur, uid) or manual_withdrawal_pending(cur, uid),
                                int(account["balance"] or 0))

            if action == 'start' and (account['balance'] or 0) >= ENTRY_LIMIT:
                raise MinesError('entry_limit')
            if action == 'start' and not enabled:
                raise MinesError('read_only', 403)
            # Disabling new rounds must not strand a previously paid round.
            if automatic_withdrawal_pending(cur, uid) or manual_withdrawal_pending(cur, uid):
                raise MinesError('withdrawal_pending')
            if hand and hand['status'] == 'active' and hand['expired'] and action != 'leave':
                play(cur, account, hand, 'leave', dict(round_id=hand['id'], opened_count=len(hand['opened'])), balance_cap)
                return jsonify(ok=False, error='round_changed'), 409
            if action == 'start':
                hand_id = start(cur, account, hand, body)
            else:
                hand_id = play(cur, account, hand, action, body, balance_cap)
            cur.execute("""
                INSERT INTO freemeowie_mines_shared.requests (user_id, request_id, command, round_id)
                VALUES (%s,%s,%s,%s)
            """, (uid, body['request_id'], Json(record), hand_id))
            updated = account_and_round(cur, uid)
            return snapshot(enabled, balance_cap, updated['hand'],
                            balance=int(updated["balance"] or 0))
    return routes
