"""Anonymous progress counts and time-limited copies of submitted applications."""
import asyncio
import json
import time
from uuid import uuid4

from database import _db_one, _db_exec, _db_all, get_db


TTL = 30 * 86400


async def track(data):
    if "owner" not in data:
        return
    data.setdefault("attempt", uuid4().hex)
    now = int(time.time())
    index = data["ri"]
    review = data.get("complete")
    await _db_exec("""INSERT INTO recruit_records(ref,kind,round_no,started,updated,question_no,label,submitted)
            VALUES (%s,%s,%s,%s,%s,%s,%s,0) ON CONFLICT(ref) DO UPDATE SET
            updated=EXCLUDED.updated,question_no=EXCLUDED.question_no,label=EXCLUDED.label
            WHERE recruit_records.submitted=0""",
            (data["attempt"], data["rk"], data["round"], now, now, 0 if review else index+1,
             "Проверка ответов" if review else data["rform"]["steps"][index]["label"]))


async def cleanup():
    cutoff = int(time.time()) - TTL
    await _db_exec("""UPDATE recruit_records SET payload=NULL,application_id=NULL
                      WHERE updated<=%s AND payload IS NOT NULL""", (cutoff,))


async def stored(app_id, kind):
    row = await _db_one("""SELECT payload FROM recruit_records WHERE application_id=%s AND kind=%s
                           AND updated>%s AND payload IS NOT NULL""", (app_id, kind, int(time.time())-TTL))
    return json.loads(row[0]) if row else None


async def analytics(kind, rnd):
    total, sent, avg = await _db_one("""SELECT COUNT(*),COALESCE(SUM(submitted),0),
        AVG(CASE WHEN submitted=1 THEN updated-started END)
        FROM recruit_records WHERE kind=%s AND round_no=%s""", (kind,rnd))
    stops = await _db_all("""SELECT question_no,label,COUNT(*) FROM recruit_records
        WHERE kind=%s AND round_no=%s AND submitted=0 GROUP BY question_no,label
        ORDER BY COUNT(*) DESC,question_no,label LIMIT 30""", (kind,rnd))
    duration = f"{int(avg)//60} мин {int(avg)%60} с" if avg is not None else "—"
    text = (f"📊 Попытки за раунд №{rnd}\nНачато: {total} · Отправлено: {sent} · Не закончено: {total-sent}"
            f"\nСреднее время с паузами: {duration}")
    if stops:
        text += "\n\nГде остановились (включая активные, до 30 позиций)"
        for i, label, count in stops:
            text += "\n" + (f"{i}. " if i else "") + label[:45] + f" — {count}"
    return text


async def prune():
    while True:
        await cleanup()
        await asyncio.sleep(3600)


def _finish(uid, kind, mid, rnd, username, name, roblox_id, data):
    """Persist history, reply routing and the submitted copy together after Telegram delivery."""
    with get_db() as conn, conn.cursor() as cur:
        cur.execute("""INSERT INTO app_history(user_id,kind,msg_id,round,username,full_name,roblox_id)
                       VALUES (%s,%s,%s,%s,%s,%s,%s) RETURNING id""", (uid,kind,mid,rnd,username,name,roblox_id))
        app_id = cur.fetchone()[0]
        payload = json.dumps({key:data[key] for key in ("rform","responses")}, ensure_ascii=False)
        cur.execute("""UPDATE recruit_records SET updated=%s,submitted=1,application_id=%s,payload=%s
                       WHERE ref=%s""", (int(time.time()),app_id,payload,data["attempt"]))
        cur.execute("""INSERT INTO message_map(group_message_id,user_id,ticket_id) VALUES (%s,%s,0)
                       ON CONFLICT(group_message_id) DO UPDATE SET user_id=EXCLUDED.user_id,ticket_id=0""", (mid,uid))
        cur.execute("""INSERT INTO app_msgs(msg_id,card_id,user_id,kind,role) VALUES (%s,%s,%s,%s,'card')
                       ON CONFLICT(msg_id) DO NOTHING""", (mid,mid,uid,kind))


async def finish(user, kind, mid, rnd, roblox_id, data):
    await asyncio.to_thread(_finish, user.id, kind, mid, rnd, user.username or "", user.full_name or "",
                            int(roblox_id) if roblox_id else None, data)
