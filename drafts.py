"""Private recruitment drafts. Only Telegram file IDs are persisted for media."""
import asyncio
import html
import json
import time
from datetime import datetime

from database import _db_one, _db_exec
from question_editor import token, markup, question


TTL = 30 * 86400


async def save(state, data):
    if "owner" in data:
        data["revision"] = token()
        now = int(time.time())
        await _db_exec("""INSERT INTO recruit_drafts(user_id,kind,payload,saved)
            VALUES (%s,%s,%s,%s) ON CONFLICT(user_id,kind)
            DO UPDATE SET payload=EXCLUDED.payload,saved=EXCLUDED.saved""",
            (data["owner"], data["rk"], json.dumps(data, ensure_ascii=False), now))
    await state.set_data(data)


async def read(uid, kind):
    row = await _db_one("SELECT payload,saved FROM recruit_drafts WHERE user_id=%s AND kind=%s AND saved>%s",
                        (uid, kind, int(time.time()) - TTL))
    if row:
        data = json.loads(row[0])
        if data.get("owner") == uid and data.get("rk") == kind:
            return data, row[1]
    return None, None


async def remove(uid, kind):
    await _db_exec("DELETE FROM recruit_drafts WHERE user_id=%s AND kind=%s", (uid, kind))


async def prune():
    while True:
        await _db_exec("DELETE FROM recruit_drafts WHERE saved<=%s", (int(time.time()) - TTL,))
        await asyncio.sleep(3600)


def menu(data, stamp, tz, allowed):
    form = data["rform"]
    when = datetime.fromtimestamp(stamp, tz).strftime("%d.%m.%Y %H:%M МСК")
    text = (f"💾 <b>Черновик · {html.escape(form['title'])}</b>\n"
            f"Заполнено: {len(data['responses'])} из {len(form['steps'])}\n"
            f"Сохранено: {when}\nХранится 30 дней с последнего изменения.")
    suffix = f"{data['rk']}:{data['revision']}"
    rows = []
    if allowed:
        rows.append([("▶️ Продолжить", "rd:resume:" + suffix)])
    else:
        text += "\nЭтот набор закрыт или начался новый раунд. Отправка старой анкеты недоступна."
    rows += [[("Начать заново", "rd:new:" + suffix)], [("Удалить черновик", "rd:delete:" + suffix)]]
    return text, markup(rows)


async def resume(message, state, data):
    from questionnaire import keyboard
    data["nonce"] = token()
    await save(state, data)
    if data.get("complete"):
        return await message.answer("Анкета заполнена. Отправить её на рассмотрение?",
            reply_markup=markup([[("Отправить", f"qa:{data['nonce']}:send")],
                                 [("Сохранить и выйти", f"qa:{data['nonce']}:cancel")]]))
    step = data["rform"]["steps"][data["ri"]]
    prompt = html.escape(step["follow"]) if data.get("follow") else question(data["rform"], data["ri"])
    if data["items"]:
        prompt += f"\nВложений сохранено: {len(data['items'])}."
    await message.answer(prompt, parse_mode="HTML", reply_markup=keyboard(data))


def _finish(uid, kind, mid, rnd, username, name, roblox_id):
    """Persist history, reply routing and draft deletion together after Telegram delivery."""
    from database import get_db
    with get_db() as conn, conn.cursor() as cur:
        cur.execute("""INSERT INTO app_history(user_id,kind,msg_id,round,username,full_name,roblox_id)
                       VALUES (%s,%s,%s,%s,%s,%s,%s)""", (uid,kind,mid,rnd,username,name,roblox_id))
        cur.execute("""INSERT INTO message_map(group_message_id,user_id,ticket_id) VALUES (%s,%s,0)
                       ON CONFLICT(group_message_id) DO UPDATE SET user_id=EXCLUDED.user_id,ticket_id=0""", (mid,uid))
        cur.execute("""INSERT INTO app_msgs(msg_id,card_id,user_id,kind,role) VALUES (%s,%s,%s,%s,'card')
                       ON CONFLICT(msg_id) DO NOTHING""", (mid,mid,uid,kind))
        cur.execute("DELETE FROM recruit_drafts WHERE user_id=%s AND kind=%s", (uid, kind))


async def finish(user, kind, mid, rnd, roblox_id):
    await asyncio.to_thread(_finish, user.id, kind, mid, rnd, user.username or "", user.full_name or "",
                            int(roblox_id) if roblox_id else None)
