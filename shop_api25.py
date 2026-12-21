"""Only imports the web deployment. No credentials, bot startup or network on import."""
import os
import re
import time
from flask import request, jsonify
import psycopg2
import store25 as store

PREFIX='/api/shop/'


def register(app, authenticated, transaction, bot_username):
    origins={o.strip().rstrip('/') for o in os.getenv('SHOP_ORIGINS','').split(',')
             if re.fullmatch(r'https://[a-zA-Z0-9.-]+(?::[0-9]+)?/?',o.strip())}
    username=bot_username if re.fullmatch('[a-zA-Z][a-zA-Z0-9_]{4,31}',bot_username) else ''

    def fail(code, message, status):
        return jsonify(ok=False,error=code,message=message),status

    @app.before_request
    def shop_origin():
        if not request.path.startswith(PREFIX):
            return
        origin=request.headers.get('Origin')
        if origin and origin not in origins:
            return fail('origin','مبدأ فروشگاه مجاز نیست.',403)
        if request.method=='POST' and (not request.is_json or
                request.content_length is None or request.content_length>49152):
            return fail('format','قالب یا اندازهٔ درخواست معتبر نیست.',400)

    @app.after_request
    def shop_headers(resp):
        if request.path.startswith(PREFIX):
            resp.headers['Cache-Control']='no-store, private'
            resp.headers['X-Content-Type-Options']='nosniff'
            resp.vary.add('Origin')
            origin=request.headers.get('Origin')
            if origin in origins:
                resp.headers['Access-Control-Allow-Origin']=origin
                resp.headers['Access-Control-Allow-Headers']='Authorization, Content-Type'
                resp.headers['Access-Control-Allow-Methods']='GET, POST, OPTIONS'
            if resp.status_code==401:
                resp.set_data(app.json.dumps(dict(ok=False,error='unauthorized',
                              message='ورود معتبر نیست. برنامه را از تلگرام دوباره باز کن.')))
        return resp

    def limit(uid, cost):
        # Independent transaction so validation failures also count across gunicorn workers.
        with transaction() as c:
            c.execute("""INSERT INTO mio_store23.rate25(uid,window_start,hits) VALUES(%s,%s,%s)
                        ON CONFLICT(uid) DO UPDATE SET window_start=excluded.window_start,
                        hits=CASE WHEN rate25.window_start=excluded.window_start THEN rate25.hits+excluded.hits
                                  ELSE excluded.hits END RETURNING hits""",(uid,int(time.time())//60,cost))
            return c.fetchone()['hits']<=180

    @app.route(PREFIX+'<action>',methods=['GET','POST'])
    @authenticated
    def shop_endpoint(user,action):
        uid=user['id']
        read=action in ('state','history','status','operation')
        if not read and action not in ('cart','quote','invoice','order','resend'):
            return fail('unknown','مسیر فروشگاه پیدا نشد.',404)
        if read != (request.method=='GET'):
            return fail('method','روش نامعتبر است.',405)
        try:
            if action in ('order','invoice','quote') and os.getenv('SHOP25_WRITES','on').lower()=='off':
                return fail('paused','ثبت درخواست جدید موقتاً متوقف است. سوابق قابل مشاهده‌اند.',409)
            if not limit(uid,10 if action in ('invoice','resend') else 1 if read else 2):
                return fail('rate','درخواست‌ها زیاد است. یک دقیقه دیگر تلاش کن.',429)
            with transaction() as c:
                c.execute('SET LOCAL search_path=pg_catalog,mio_store23')
                if action=='state':
                    result=store.snapshot(c,uid)
                    result['profile']={k:user.get(k) for k in ('first_name','last_name','username','photo_url')}
                    result['profile']['id']=str(uid)
                    result['bot']=username
                elif read:
                    store.guard(c,uid,action=='operation')
                    if action=='history':
                        page=request.args.get('page','0')
                        store.check(re.fullmatch('[0-9]{1,6}',page))
                        result={**store.history(c,uid,page=int(page)),**store.ledger(c,uid,int(page))}
                    elif action=='operation':
                        result={'result':store.previous(c,uid,request.args.get('kind'),request.args.get('rid'))}
                    else:
                        ref=store.valid_id(request.args.get('ref'))
                        result=store.history(c,uid,ref)
                else:
                    body=request.get_json(silent=True)
                    result=(store.quote(c,uid,body) if action=='quote' else store.write(c,uid,action,body))
            return jsonify(ok=True, **result)
        except store.Problem as e:
            return fail(e.code,str(e),e.status)
        except psycopg2.Error as exc:
            app.logger.warning("shop DB error %s",type(exc).__name__)
            return fail('database_unavailable','ارتباط با پایگاه داده قطع شد. وضعیت درخواست را بررسی کن.',503)
        except Exception as exc:
            app.logger.error("shop request failed %s", type(exc).__name__)
            return fail('unavailable','پاسخ قطعی دریافت نشد. وضعیت درخواست را بررسی کن.',503)

