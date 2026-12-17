# -*- coding: utf-8 -*-
"""Антирейд для групп, где есть бот (группа комментариев, чат стаффа).

Что делает:
  • Рейд: RAID_JOINS и больше входов за RAID_WINDOW секунд. Бот банит вошедших, отзывает ссылки-приглашения,
    включает вход по заявкам и медленный режим, пишет в чат стаффа.
  • Пока режим рейда включён, каждый новый вошедший (не по одобренной заявке) сразу банится.
  • /nonrade снимает бан с тех, кого посчитали рейдом В ПОСЛЕДНИЙ РАЗ (прошлые рейды не трогает).
  • /stoprade выключает режим: убирает вход по заявкам и медленный режим. Ссылка остаётся как есть.
  • Спам: много стикеров подряд или одно и то же сообщение несколько раз: бан.

Вход по заявкам, медленный режим и отзыв чужих ссылок Bot API не умеет, это делает юзербот (Telethon). Он должен быть
админом группы с правами менять информацию группы и приглашать пользователей. Если юзербота нет, бот скажет, что
сделать вручную. Команды: только главные админы."""
import asyncio
import html
import logging
import re
import os
import time
from collections import deque

from aiogram import BaseMiddleware, Router
from aiogram.exceptions import TelegramRetryAfter
from aiogram.filters import Command
from aiogram.types import ChatMemberUpdated, Message

log = logging.getLogger("antiraid")
router = Router(name="antiraid")

# --- пороги (меняются здесь) ---
RAID_JOINS = 20          # столько входов...
RAID_WINDOW = 180        # ...за столько секунд считаются рейдом
SLOW_SECONDS = 30        # медленный режим на время рейда (Telegram допускает 10, 30, 60, 300, 900, 3600)
SPAM_SAME_COUNT = 4      # одинаковых сообщений подряд...
SPAM_SAME_WINDOW = 60    # ...за столько секунд
SPAM_STICKER_COUNT = 6   # стикеров...
SPAM_STICKER_WINDOW = 20  # ...за столько секунд
SPAM_STAFF_COUNT = 20     # в чате стаффа и командных чатах порог мягче: там любят повторять сообщения в шутку


def _spam_limits(chat_id: int):
    """(порог одинаковых, порог стикеров) для чата. Чат стаффа и командные группы (TEAM_CHAT_ID*) проверяются мягче."""
    if chat_id == _staff_chat:
        return SPAM_STAFF_COUNT, SPAM_STAFF_COUNT
    for k, v in os.environ.items():
        if k == "TEAM_CHAT_ID" or k.startswith("TEAM_CHAT_ID_"):
            try:
                if int(v.strip()) == chat_id:
                    return SPAM_STAFF_COUNT, SPAM_STAFF_COUNT
            except Exception:
                pass
    return SPAM_SAME_COUNT, SPAM_STICKER_COUNT

_bot = _get_db = _is_main_admin = _pings = _get_ub = None
_staff_chat = 0

_joins = {}        # chat_id -> deque[(ts, uid)]
_active = {}       # chat_id -> id события, пока идёт режим рейда
_ev_uids = {}      # id события -> список uid, которых считали рейдом
_raid_lock = {}    # chat_id -> asyncio.Lock
_msgs = {}         # (chat_id, uid) -> deque[(ts, fp, is_sticker)]
_spam_banned = {}  # (chat_id, uid) -> ts: уже забанен, повторно не пишем

_DDL = """
CREATE TABLE IF NOT EXISTS raid_events(
    id SERIAL PRIMARY KEY, chat_id BIGINT NOT NULL, title TEXT, started TIMESTAMPTZ DEFAULT now(),
    uids TEXT DEFAULT '', active BOOLEAN DEFAULT TRUE, restored BOOLEAN DEFAULT FALSE);
ALTER TABLE raid_events ADD COLUMN IF NOT EXISTS previous_join BOOLEAN;
ALTER TABLE raid_events ADD COLUMN IF NOT EXISTS previous_slow INTEGER;
"""


# ---------------------------------------------------------------- БД
def _q(sql, args=(), one=False, many=False):
    with _get_db() as conn:
        with conn.cursor() as c:
            c.execute(sql, args)
            if one:
                return c.fetchone()
            if many:
                return c.fetchall()
            return None


async def q(sql, args=(), one=False, many=False):
    return await asyncio.to_thread(_q, sql, args, one, many)


async def init_tables():
    await q(_DDL)
    for eid, cid, uids in (await q("SELECT id, chat_id, uids FROM raid_events WHERE active", many=True) or []):
        _active[int(cid)] = int(eid)
        _ev_uids[int(eid)] = [int(x) for x in (uids or "").split(",") if x]


# ---------------------------------------------------------------- вспомогательное
def _is_group(chat) -> bool:
    return getattr(chat, "type", "") in ("group", "supergroup")


def _mention(uid, name) -> str:
    return f'<a href="tg://user?id={uid}">{html.escape(name or str(uid))[:40]}</a>'


async def _notify(txt: str, ping: bool = False):
    try:
        extra = (await _pings()) if (ping and _pings) else ""
        await _bot.send_message(_staff_chat, txt + extra, parse_mode="HTML")
    except Exception as e:
        log.warning("антирейд: чат стаффа недоступен: %s", e)


async def _ban(cid: int, uid: int) -> bool:
    for _ in range(3):
        try:
            await _bot.ban_chat_member(cid, uid, revoke_messages=True)
            return True
        except TelegramRetryAfter as e:
            await asyncio.sleep(e.retry_after + 1)
        except Exception as e:
            log.info("антирейд: бан %s в %s не удался: %s", uid, cid, e)
            return False
    return False


async def _is_chat_admin(cid: int, uid: int) -> bool:
    try:
        if await _is_main_admin(uid):
            return True
        m = await _bot.get_chat_member(cid, uid)
        return m.status in ("administrator", "creator")
    except Exception:
        return False


# ---------------------------------------------------------------- юзербот: заявки, медленный режим, ссылки
async def _ub_entity(cid: int):
    ub = _get_ub() if _get_ub else None
    if ub is None:
        return None, None
    if not ub.is_connected():
        await ub.connect()
    try:
        ent = await ub.get_input_entity(cid)
    except Exception:
        await ub.get_dialogs()
        ent = await ub.get_input_entity(cid)
    return ub, ent


async def _set_join_requests(cid: int, on: bool) -> str:
    try:
        from telethon.tl.functions.channels import ToggleJoinRequestRequest
        ub, ent = await _ub_entity(cid)
        if not ub:
            return "⚠️ Вход по заявкам: юзербот не подключён, включите вручную"
        await ub(ToggleJoinRequestRequest(channel=ent, enabled=on))
        return "✅ Вход по заявкам " + ("включён" if on else "выключен")
    except Exception as e:
        return f"⚠️ Вход по заявкам не переключён ({type(e).__name__}), сделайте вручную"


async def _set_slow(cid: int, seconds: int) -> str:
    try:
        from telethon.tl.functions.channels import ToggleSlowModeRequest
        ub, ent = await _ub_entity(cid)
        if not ub:
            return "⚠️ Медленный режим: юзербот не подключён, включите вручную"
        await ub(ToggleSlowModeRequest(channel=ent, seconds=seconds))
        return f"✅ Медленный режим {seconds} с" if seconds else "✅ Медленный режим выключен"
    except Exception as e:
        return f"⚠️ Медленный режим не переключён ({type(e).__name__}), сделайте вручную"


async def _revoke_links(cid: int) -> str:
    """Отзывает ссылки-приглашения: юзербот все, бот хотя бы основную (новая основная ссылка заменит старую)."""
    revoked = failed = 0
    used_ub = False
    try:
        from telethon.tl.functions.messages import (EditExportedChatInviteRequest, GetAdminsWithInvitesRequest,
                                                    GetExportedChatInvitesRequest)
        ub, ent = await _ub_entity(cid)
        if ub:
            used_ub = True
            adm = await ub(GetAdminsWithInvitesRequest(peer=ent))
            for a in adm.admins:
                if not getattr(a, "invites_count", 0):
                    continue
                admin_peer = await ub.get_input_entity(a.admin_id)
                off_date = off_link = None
                while True:
                    res = await ub(GetExportedChatInvitesRequest(peer=ent, admin_id=admin_peer, revoked=False, limit=100,
                                                                 offset_date=off_date, offset_link=off_link))
                    invs = [i for i in res.invites if not getattr(i, "revoked", False)]
                    if not res.invites:
                        break
                    for inv in invs:
                        try:
                            await ub(EditExportedChatInviteRequest(peer=ent, link=inv.link, revoked=True))
                            revoked += 1
                        except Exception:
                            failed += 1
                    if len(res.invites) < 100:
                        break
                    off_date, off_link = res.invites[-1].date, res.invites[-1].link
    except Exception as e:
        log.info("антирейд: юзербот не смог отозвать ссылки: %s", e)
        used_ub = False
    if not used_ub:
        try:
            await _bot.export_chat_invite_link(cid)   # создаёт новую основную ссылку, старая перестаёт работать
            return "✅ Основная ссылка заменена (остальные ссылки отзовите вручную: юзербот недоступен)"
        except Exception as e:
            return f"⚠️ Ссылки не отозваны ({type(e).__name__}), отзовите вручную"
    return f"✅ Ссылки отозваны: {revoked}" + (f", не удалось: {failed}" if failed else "")


# ---------------------------------------------------------------- рейд
async def _start_raid(chat, uids: list):
    cid = chat.id
    lock = _raid_lock.setdefault(cid, asyncio.Lock())
    async with lock:
        if cid in _active:
            return
        try:
            before = await _bot.get_chat(cid)
            join = bool(before.join_by_request)
            slow = int(before.slow_mode_delay or 0)
        except Exception:
            # Never overwrite settings if they cannot be restored later.
            join = slow = None
        row = await q("INSERT INTO raid_events(chat_id, title, uids, previous_join, previous_slow) "
                      "VALUES(%s,%s,%s,%s,%s) RETURNING id",
                      (cid, chat.title or "", ",".join(map(str, uids)), join, slow), one=True)
        eid = int(row[0])
        _active[cid] = eid
        _ev_uids[eid] = list(uids)
        if join is None:
            results = ["⚠️ Настройки группы не прочитаны и оставлены без изменений.", await _revoke_links(cid)]
        else:
            results = await asyncio.gather(_set_join_requests(cid, True),
                                           _set_slow(cid, max(slow, SLOW_SECONDS)), _revoke_links(cid))
        banned = 0
        for uid in uids:
            if not await _is_main_admin(uid) and await _ban(cid, uid):
                banned += 1
    title = html.escape(chat.title or str(cid))
    await _notify(
        f"🚨 <b>Рейд в «{title}»</b>\n"
        f"Входов за {RAID_WINDOW // 60} мин: <b>{len(uids)}</b>, забанено: <b>{banned}</b>\n\n"
        + "\n".join(results)
        + "\n\n/nonrade: снять бан, если это был не рейд (только с этих людей)\n/stoprade: выключить режим рейда",
        ping=True)
    try:
        await _bot.send_message(cid, "🛡 Включена защита от рейда. Приносим извинения за неудобства.")
    except Exception:
        pass


async def _add_raider(cid: int, uid: int):
    eid = _active.get(cid)
    if not eid or await _is_main_admin(uid):
        return
    if await _ban(cid, uid):
        lst = _ev_uids.setdefault(eid, [])
        if uid not in lst:
            lst.append(uid)
            await q("UPDATE raid_events SET uids=%s WHERE id=%s", (",".join(map(str, lst)), eid))


@router.chat_member()
async def on_chat_member(upd: ChatMemberUpdated):
    chat = upd.chat
    if not _is_group(chat):
        return
    old, new = upd.old_chat_member, upd.new_chat_member
    was_in = old.status in ("member", "administrator", "creator") or (old.status == "restricted" and getattr(old, "is_member", False))
    now_in = new.status == "member" or (new.status == "restricted" and getattr(new, "is_member", False))
    if was_in or not now_in:
        return
    user = new.user
    if user.is_bot or getattr(upd, "via_join_request", False):
        return          # одобренные админом заявки и добавленные боты не считаем
    if upd.from_user and upd.from_user.id != user.id:
        return          # добавил другой человек
    cid = chat.id
    if cid in _active:
        await _add_raider(cid, user.id)
        return
    now = time.time()
    dq = _joins.setdefault(cid, deque())
    dq.append((now, user.id))
    while dq and now - dq[0][0] > RAID_WINDOW:
        dq.popleft()
    uids = list(dict.fromkeys(u for _, u in dq))
    if len(uids) >= RAID_JOINS:
        dq.clear()
        asyncio.create_task(_start_raid(chat, uids))


# ---------------------------------------------------------------- команды
async def _pick_chat(message: Message, only_active: bool):
    """В группе: эта группа. В чате стаффа или ЛС: единственный подходящий чат или /cmd <id чата>."""
    if _is_group(message.chat) and message.chat.id != _staff_chat:
        return message.chat.id
    parts = (message.text or "").split()
    if len(parts) > 1 and re.fullmatch(r"-?\d+", parts[1]):
        return int(parts[1])
    rows = await q("SELECT DISTINCT ON (chat_id) id, chat_id, title, active, restored FROM raid_events "
                   "ORDER BY chat_id, id DESC", many=True) or []
    cands = [r for r in rows if (r[3] if only_active else not r[4])]
    if not cands and _is_group(message.chat):
        return message.chat.id
    if len(cands) == 1:
        return int(cands[0][1])
    if not cands:
        await message.answer("Нечего делать: подходящих рейдов нет.")
        return None
    cmd = "/stoprade" if only_active else "/nonrade"
    await message.answer("Несколько чатов, укажите ID:\n" + "\n".join(
        f"{html.escape(r[2] or '')}: <code>{cmd} {r[1]}</code>" for r in cands), parse_mode="HTML")
    return None


@router.message(Command("nonrade"))
async def cmd_nonrade(message: Message):
    if not message.from_user or not await _is_main_admin(message.from_user.id):
        return
    cid = await _pick_chat(message, only_active=False)
    if cid is None:
        return
    row = await q("SELECT id, uids, restored, title FROM raid_events WHERE chat_id=%s ORDER BY id DESC LIMIT 1", (cid,), one=True)
    if not row:
        await message.answer("В этом чате рейдов не было.")
        return
    eid, uids_s, restored, title = int(row[0]), row[1] or "", bool(row[2]), row[3]
    if restored:
        await message.answer("Бан с последнего рейда уже снят. Более старые рейды не трогаю.")
        return
    uids = [int(x) for x in uids_s.split(",") if x]
    ok = 0
    for uid in uids:
        try:
            await _bot.unban_chat_member(cid, uid, only_if_banned=True)
            ok += 1
        except TelegramRetryAfter as e:
            await asyncio.sleep(e.retry_after + 1)
        except Exception:
            pass
    await q("UPDATE raid_events SET restored=TRUE WHERE id=%s", (eid,))
    tail = "\nРежим рейда ещё включён: новые входы банятся. Выключить: /stoprade" if cid in _active else ""
    await message.answer(f"✅ Бан снят с {ok} из {len(uids)} (рейд в «{html.escape(title or str(cid))}»). Это были не рейдеры.{tail}", parse_mode="HTML")


@router.message(Command("stoprade"))
async def cmd_stoprade(message: Message):
    if not message.from_user or not await _is_main_admin(message.from_user.id):
        return
    cid = await _pick_chat(message, only_active=True)
    if cid is None:
        return
    async with _raid_lock.setdefault(cid, asyncio.Lock()):
        row = await q("SELECT id, previous_join, previous_slow FROM raid_events "
                      "WHERE chat_id=%s AND active ORDER BY id DESC LIMIT 1", (cid,), one=True)
        if not row:
            await message.answer("Активного рейда нет. Настройки не изменены.")
            return
        eid, join, slow = row
        if join is None or slow is None:
            results = ["Прежние настройки неизвестны. Проверьте вход и медленный режим вручную."]
        else:
            results = await asyncio.gather(_set_join_requests(cid, join), _set_slow(cid, slow))
            if any(not result.startswith("✅") for result in results):
                await message.answer("Не все настройки восстановлены. Повторите /stoprade.\n" + "\n".join(results))
                return
        await q("UPDATE raid_events SET active=FALSE WHERE id=%s", (eid,))
        _active.pop(cid, None)
        _ev_uids.pop(eid, None)
    await message.answer("🛡 Режим рейда выключен. Ссылка остаётся как есть.\n" + "\n".join(results))


# ---------------------------------------------------------------- спам
def _fp(m: Message) -> str:
    if m.sticker:
        return "st:" + m.sticker.file_unique_id
    if m.text:
        return "t:" + re.sub(r"\s+", " ", m.text.strip().lower())
    for kind in ("photo", "animation", "video", "voice", "video_note", "audio", "document"):
        obj = getattr(m, kind, None)
        if obj:
            o = obj[-1] if isinstance(obj, list) else obj
            return f"{kind}:{o.file_unique_id}"
    return ""


async def _check_spam(m: Message):
    if not _is_group(m.chat) or not m.from_user or m.from_user.is_bot or m.sender_chat or m.is_automatic_forward:
        return
    fp = _fp(m)
    if not fp:
        return
    now = time.time()
    key = (m.chat.id, m.from_user.id)
    if key in _spam_banned and now - _spam_banned[key] < 300:
        return
    dq = _msgs.setdefault(key, deque())
    dq.append((now, fp, bool(m.sticker)))
    while dq and now - dq[0][0] > max(SPAM_SAME_WINDOW, SPAM_STICKER_WINDOW):
        dq.popleft()
    if len(_msgs) > 5000:                       # чистим давно молчавших
        for k in [k for k, v in _msgs.items() if not v or now - v[-1][0] > 120]:
            _msgs.pop(k, None)
    stickers = sum(1 for t, _f, st in dq if st and now - t <= SPAM_STICKER_WINDOW)
    same = sum(1 for t, f, _s in dq if f == fp and now - t <= SPAM_SAME_WINDOW)
    reason = ""
    lim_same, lim_stick = _spam_limits(m.chat.id)
    if stickers >= lim_stick:
        reason = f"{stickers} стикеров за {SPAM_STICKER_WINDOW} с"
    elif same >= lim_same:
        reason = f"одно и то же сообщение {same} раз за {SPAM_SAME_WINDOW} с"
    if not reason:
        return
    _msgs.pop(key, None)
    if await _is_chat_admin(m.chat.id, m.from_user.id):
        return
    _spam_banned[key] = now
    if await _ban(m.chat.id, m.from_user.id):
        u = m.from_user
        await _notify(f"🚫 <b>Спам</b>: забанен {_mention(u.id, u.full_name)} (<code>{u.id}</code>) в «{html.escape(m.chat.title or '')}»\nПричина: {reason}")


class _SpamMiddleware(BaseMiddleware):
    async def __call__(self, handler, event, data):
        try:
            if isinstance(event, Message):
                await _check_spam(event)
        except Exception as e:
            log.warning("антирейд: спам-проверка: %s", e)
        return await handler(event, data)


def setup(dp, bot, get_db, is_main_admin, staff_chat_id, pings_fn, get_userbot):
    global _bot, _get_db, _is_main_admin, _staff_chat, _pings, _get_ub
    _bot, _get_db, _is_main_admin, _staff_chat, _pings, _get_ub = bot, get_db, is_main_admin, staff_chat_id, pings_fn, get_userbot
    dp.message.outer_middleware(_SpamMiddleware())
    dp.include_router(router)
    try:                      # команды и события входов должны обрабатываться раньше общих обработчиков
        dp.sub_routers.remove(router)
        dp.sub_routers.insert(0, router)
    except Exception:
        pass
