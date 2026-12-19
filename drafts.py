"""Private recruitment drafts. Only Telegram file IDs are persisted for media."""
import asyncio
import html
import json
import time
from datetime import datetime
from uuid import uuid4

from database import _db_one, _db_exec, _db_all, get_db
from question_editor import token, markup, question


TTL = 30 * 86400


def has_progress(data):
    return any(data.get(key) for key in ("responses", "items", "picked", "follow", "comment"))


def _save(data, now):
    index = data["ri"]
    review = data.get("complete")
    with get_db() as conn, conn.cursor() as cur:
        if has_progress(data):
            cur.execute("""INSERT INTO recruit_drafts(user_id,kind,payload,saved)
                VALUES (%s,%s,%s,%s) ON CONFLICT(user_id,kind)
                DO UPDATE SET payload=EXCLUDED.payload,saved=EXCLUDED.saved""",
                (data["owner"], data["rk"], json.dumps(data, ensure_ascii=False), now))
        else:
            cur.execute("DELETE FROM recruit_drafts WHERE user_id=%s AND kind=%s", (data["owner"], data["rk"]))
        cur.execute("""INSERT INTO recruit_records(ref,kind,round_no,started,updated,question_no,label,submitted)
            VALUES (%s,%s,%s,%s,%s,%s,%s,0) ON CONFLICT(ref) DO UPDATE SET
            updated=EXCLUDED.updated,question_no=EXCLUDED.question_no,label=EXCLUDED.label
            WHERE recruit_records.submitted=0""",
            (data["attempt"], data["rk"], data["round"], now, now, 0 if review else index+1,
             "Проверка ответов" if review else data["rform"]["steps"][index]["label"]))


async def save(state, data):
    if "owner" in data:
        data["revision"] = token()
        data.setdefault("attempt", uuid4().hex)
        await asyncio.to_thread(_save, data, int(time.time()))
    await state.set_data(data)


async def cleanup():
    cutoff = int(time.time()) - TTL
    await _db_exec("DELETE FROM recruit_drafts WHERE saved<=%s", (cutoff,))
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


async def read(uid, kind):
    row = await _db_one("SELECT payload,saved FROM recruit_drafts WHERE user_id=%s AND kind=%s AND saved>%s",
                        (uid, kind, int(time.time()) - TTL))
    if row:
        data = json.loads(row[0])
        if data.get("owner") == uid and data.get("rk") == kind and has_progress(data):
            return data, row[1]
    return None, None


async def remove(uid, kind):
    await _db_exec("DELETE FROM recruit_drafts WHERE user_id=%s AND kind=%s", (uid, kind))


async def prune():
    while True:
        await cleanup()
        await asyncio.sleep(3600)


def menu(data, stamp, tz, allowed, via_link=False):
    form = data["rform"]
    when = datetime.fromtimestamp(stamp, tz).strftime("%d.%m.%Y %H:%M МСК")
    text = (f"💾 <b>Черновик · {html.escape(form['title'])}</b>\n"
            f"Заполнено: {len(data['responses'])} из {len(form['steps'])}\n"
            f"Сохранено: {when}\nХранится 30 дней с последнего изменения.")
    suffix = f"{data['rk']}:{data['revision']}" + (":link" if via_link else "")
    rows = []
    if allowed:
        rows.append([("▶️ Продолжить", "rd:resume:" + suffix)])
    else:
        text += "\nЭтот набор закрыт или начался новый раунд. Отправка старой анкеты недоступна."
    rows += [[("Начать заново", "rd:new:" + suffix)], [("Удалить черновик", "rd:delete:" + suffix)]]
    return text, markup(rows)


async def resume(message, state, data):
    from questionnaire import keyboard, review
    if data.get("complete"):
        return await review(message, state, data)
    data["nonce"] = token()
    await save(state, data)
    step = data["rform"]["steps"][data["ri"]]
    prompt = html.escape(step["follow"]) if data.get("follow") else question(data["rform"], data["ri"])
    if data["items"]:
        prompt += f"\nВложений сохранено: {len(data['items'])}."
    await message.answer(prompt, parse_mode="HTML", reply_markup=keyboard(data))


def _finish(uid, kind, mid, rnd, username, name, roblox_id, data):
    """Persist history, reply routing and draft deletion together after Telegram delivery."""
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
        cur.execute("DELETE FROM recruit_drafts WHERE user_id=%s AND kind=%s", (uid, kind))


async def finish(user, kind, mid, rnd, roblox_id, data):
    await asyncio.to_thread(_finish, user.id, kind, mid, rnd, user.username or "", user.full_name or "",
                            int(roblox_id) if roblox_id else None, data)
