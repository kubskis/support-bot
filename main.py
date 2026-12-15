from __future__ import annotations
import asyncio
import io
import logging
import os
import html
import re
import uuid
import base64
import hashlib
import hmac
import json
import secrets
from types import SimpleNamespace
import time
from datetime import datetime, timezone, timedelta
from contextlib import contextmanager
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Callable, Dict, List, Awaitable

import aiohttp
import psycopg2
import psycopg2.pool
from aiohttp import web
from aiogram.dispatcher.event.bases import SkipHandler
from aiogram import Bot, Dispatcher, F, Router, BaseMiddleware
from aiogram.exceptions import TelegramForbiddenError, TelegramRetryAfter, TelegramBadRequest, TelegramNetworkError
from aiogram.client.session.aiohttp import AiohttpSession
from aiogram.filters import Command, CommandStart, CommandObject, StateFilter
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.fsm.storage.memory import MemoryStorage
from aiogram.types import (
    ChatPermissions, ReplyKeyboardRemove, ChatMemberUpdated,
    LabeledPrice, PreCheckoutQuery,
    Message, CallbackQuery, ReplyKeyboardMarkup, KeyboardButton,
    InlineKeyboardMarkup, InlineKeyboardButton, TelegramObject,
    LinkPreviewOptions, InputMediaPhoto, InputMediaVideo, BotCommand, BotCommandScopeChat, 
    BotCommandScopeAllGroupChats, BotCommandScopeAllPrivateChats, FSInputFile, ChatJoinRequest
)

# Модуль юзербота для отправки с Telegram Premium (Telethon)
from telethon import TelegramClient as UserClient
from telethon.sessions import StringSession
from telethon.tl.types import MessageEntityCustomEmoji, MessageEntitySpoiler, User as TlUser
from telethon.tl.functions.channels import GetFullChannelRequest
from telethon.errors import FloodWaitError, MessageNotModifiedError, MessageIdInvalidError, MessageAuthorRequiredError

# ----------------------------------------------------------------------
# НАСТРОЙКИ И ОКРУЖЕНИЕ
# ----------------------------------------------------------------------
BOT_TOKEN = os.getenv("BOT_TOKEN")
ADMIN_CHAT_ID = int(os.getenv("ADMIN_CHAT_ID") or -1003522510756)   # ID группы поддержки; на хосте можно задать переменной ADMIN_CHAT_ID без пересборки
STAFF_DELAY_SECONDS = 30        # 1-я стадия: только стафф (группа)
PRELINK_DELAY_SECONDS = 30      # 2-я стадия: стафф + «Предссылки» (личка)
CHANNEL_DELAY_SECONDS = STAFF_DELAY_SECONDS + PRELINK_DELAY_SECONDS  # 3-я стадия: канал (через 60 сек. после группы)
OWNER_ID = int(os.getenv("ADMIN_ID", "0"))  # Главный создатель бота
MSK_TZ = timezone(timedelta(hours=3))
PHOTO_FILENAME = "supportphoto1.jpg"
SHOP_CHANNEL_LINK = "https://t.me/b1price"   # платные услуги: кнопка в меню ведёт сюда

# НАСТРОЙКИ PREMIUM-ЮЗЕРБОТА
USER_SESSION_STRING = (os.getenv("USER_SESSION_STRING") or "").strip()
TELEGRAM_API_HASH = (os.getenv("TELEGRAM_API_HASH") or "").strip()
try:
    TELEGRAM_API_ID = int((os.getenv("TELEGRAM_API_ID") or "0").strip())
except ValueError:
    TELEGRAM_API_ID = 0

# Конфигурация базы данных
DATABASE_URL = os.getenv("DATABASE_URL")
DB_HOST = os.getenv("DB_HOST", "localhost")
DB_PORT = os.getenv("DB_PORT", "5432")
DB_NAME = os.getenv("DB_NAME", "postgres")
DB_USER = os.getenv("DB_USER", "postgres")
DB_PASSWORD = os.getenv("DB_PASSWORD", "")
DB_SSLMODE = os.getenv("DB_SSLMODE", "prefer")

if not BOT_TOKEN:
    raise ValueError("ОШИБКА: Токен бота не найден! Укажите BOT_TOKEN в Environment Variables.")
if not DATABASE_URL and not DB_HOST:
    raise ValueError("ОШИБКА: Не указаны параметры подключения к базе данных!")

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
class RetrySession(AiohttpSession):
    """Сбой соединения с api.telegram.org (Connection reset, Cannot connect) обычно разовый: повторяем запрос до 3 раз.
    Повторяем только когда соединение не удалось установить, поэтому сообщение не может прийти дважды."""
    async def make_request(self, bot, method, *args, **kwargs):
        for attempt in range(3):
            try:
                return await super().make_request(bot, method, *args, **kwargs)
            except TelegramNetworkError as e:
                if "Cannot connect" not in str(e) or attempt == 2:
                    raise
                await asyncio.sleep(1 + attempt)

bot = Bot(token=BOT_TOKEN, session=RetrySession())
dp = Dispatcher(storage=MemoryStorage())
router = Router()

# Инициализация юзербота через Telethon
userbot: UserClient | None = None
if USER_SESSION_STRING and TELEGRAM_API_ID and TELEGRAM_API_HASH:
    # чистим пробелы, переносы и случайные кавычки, которые часто попадают при копировании
    _sess = "".join(str(USER_SESSION_STRING).split()).strip("\"'`")
    try:
        userbot = UserClient(
            StringSession(_sess),
            api_id=TELEGRAM_API_ID,
            api_hash=TELEGRAM_API_HASH
        )
    except Exception as _e:
        userbot = None
        logging.error(
            "Юзербот отключён: строка USER_SESSION_STRING повреждена (длина %d, нужно 352): %s. "
            "Скопируйте строку целиком заново.", len(_sess), _e
        )
else:
    logging.warning(
        "Юзербот отключён: задайте переменные окружения USER_SESSION_STRING, TELEGRAM_API_ID и TELEGRAM_API_HASH."
    )

_BG_TASKS: set = set()

def spawn(coro):
    """create_task, но с удержанием ссылки (иначе задачу может собрать GC) и логом ошибок."""
    task = asyncio.create_task(coro)
    _BG_TASKS.add(task)

    def _done(t):
        _BG_TASKS.discard(t)
        if not t.cancelled() and t.exception() is not None:
            logging.error(f"Фоновая задача упала: {t.exception()!r}")
    task.add_done_callback(_done)
    return task

_WORKER_ALERT: Dict[str, float] = {}

async def _supervised(fn):
    """Фоновый воркер, который сам перезапускается после падения. О падении сообщаем главным админам (раз в час на воркер)."""
    name = getattr(fn, "__name__", "worker")
    delay = 5
    while True:
        t0 = time.time()
        try:
            await fn()
            logging.warning(f"Воркер {name} завершился сам.")
            return
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logging.error(f"Воркер {name} упал: {e!r}", exc_info=True)
            now = time.time()
            if now - _WORKER_ALERT.get(name, 0) > 3600:
                _WORKER_ALERT[name] = now
                try:
                    await _notify_ops(
                        f"⚠️ <b>Фоновая задача «{html.escape(name)}» упала</b> и перезапускается.\n"
                        f"<code>{html.escape(repr(e)[:300])}</code>"
                    )
                    await alog(None, "incident", "", f"упал воркер {name}")
                except Exception:
                    pass
        delay = 5 if time.time() - t0 > 300 else min(delay * 2, 300)
        await asyncio.sleep(delay)

creation_lock = asyncio.Lock()
publish_lock = asyncio.Lock()
saboteur_lock = asyncio.Lock()
farm_lock = asyncio.Lock()

_FOOTER_LINKS = (
    "🤍Наш <a href='https://t.me/SecretsToH'>чат</a> | "
    "Наш <a href='https://t.me/ToHSecretss'>канал</a> | "
    "Наша <a href='https://t.me/ToHSecrets_bot'>поддержка</a>🤍"
)

DEFAULT_FARM_LIVE_ACTIVE = (
    "🌾 <b>Фарм серверы</b>\n\n"
    "[Список_Серверов]\n\n"
    + _FOOTER_LINKS
)
DEFAULT_FARM_LIVE_ITEM = (
    "🔹 <b>Сервер #[Номер_Сервера]</b>\n"
    "• Искатель: [Искатель]\n"
    "• Ник в Roblox: [Ник_Роблокс]\n"
    "• Секций: [Секции]\n"
    "• В друзья: [Друзья]\n"
    "• Ссылка: [Ссылка]"
)
DEFAULT_FARM_LIVE_ITEM_FX = (
    "🔹 <b>Сервер #[Номер_Сервера]</b>\n"
    "• Искатель: [Искатель]\n"
    "• Ник в Roblox: [Ник_Роблокс]\n"
    "• Секций: [Секции]\n"
    "• В друзья: [Друзья]\n"
    "• Эффекты: разрешены\n"
    "• Ссылка: [Ссылка]"
)
MUTATOR_TIMER_SECONDS = 490  # 8:10
MUTATOR_PHOTO = "mutator.jpg"
DEFAULT_MUTATOR_ACTIVE = (
    "🧬 <b>Бейдж мутатор</b>\n\n"
    "🔗 [Ссылка]"
)
DEFAULT_MUTATOR_EXPIRED = (
    "🧬 <b>Бейдж мутатор</b>\n\n"
    "Время вышло!"
)
RESEARCHER_PHOTO = "isled.jpg"   # фото для бейджа исследователя (если файла нет, пост уходит без фото)
DEFAULT_RESEARCHER_ACTIVE = (
    "🔍 <b>Бейдж исследователь</b>\n\n"
    "🔗 [Ссылка]"
)
DEFAULT_RESEARCHER_EXPIRED = (
    "🔍 <b>Бейдж исследователь</b>\n\n"
    "Пост закрыт!"
)
DEFAULT_FARM_LIVE_CLOSED = (
    "🌾 <b>Фарм завершён!</b>\n\n"
    "Все фарм-серверы закрыты. Следите за новыми в канале🤍\n\n"
    + _FOOTER_LINKS
)
processed_media_groups = set()

# Кастомные TGP цифры
NUM_1 = "<tg-emoji emoji-id='5285184495857715032'>1️⃣</tg-emoji>"
NUM_2 = "<tg-emoji emoji-id='5287236502382724614'>2️⃣</tg-emoji>"
NUM_3 = "<tg-emoji emoji-id='5287361241117911628'>3️⃣</tg-emoji>"
NUM_4 = "<tg-emoji emoji-id='5287402803516427365'>4️⃣</tg-emoji>"
NUM_5 = "<tg-emoji emoji-id='5285444878250033485'>5️⃣</tg-emoji>"
NUM_6 = "<tg-emoji emoji-id='5285078586259161715'>6️⃣</tg-emoji>"
NUM_7 = "<tg-emoji emoji-id='5287334204298773700'>7️⃣</tg-emoji>"
NUM_8 = "<tg-emoji emoji-id='5287337962395158575'>8️⃣</tg-emoji>"
NUM_9 = "<tg-emoji emoji-id='5287610387875775295'>9️⃣</tg-emoji>"

# Кастомные TGP иконки
ICON_CHECK = "<tg-emoji emoji-id='5346300789558101141'>✅</tg-emoji>"
ICON_BALL = "<tg-emoji emoji-id='5348292816864833864'>🔮</tg-emoji>"
ICON_PHOTO = "<tg-emoji emoji-id='5891119667388354506'>📷</tg-emoji>"
ICON_TIMER = "<tg-emoji emoji-id='5348236797606379943'>⏱</tg-emoji>"
ICON_USERS = "<tg-emoji emoji-id='5942877472163892475'>👥</tg-emoji>"
ICON_PENCIL = "<tg-emoji emoji-id='5879841310902324730'>✏️</tg-emoji>"
ICON_HORN = "<tg-emoji emoji-id='5771695636411847302'>📢</tg-emoji>"

ICON_CROSS = "<tg-emoji emoji-id='5348362704572664028'>❌</tg-emoji>"
ICON_LOCK = "<tg-emoji emoji-id='5879895758202735862'>🔒</tg-emoji>"
ICON_STAR = "<tg-emoji emoji-id='5348446245981536690'>⭐</tg-emoji>"
ICON_WARN = "<tg-emoji emoji-id='5348110675891731556'>⚠️</tg-emoji>"
ICON_TIME = "<tg-emoji emoji-id='5345780046248298257'>🌙</tg-emoji>"

# ----------------------------------------------------------------------
# ТГП-ЭМОДЗИ: единый реестр (обычный эмодзи -> ID премиум-эмодзи)
# ----------------------------------------------------------------------
EMOJI_IDS = {
    "✅": "5346300789558101141", "❌": "5348362704572664028", "⚠": "5348110675891731556",
    "⭐": "5348446245981536690", "🔒": "5879895758202735862", "⏱": "5348236797606379943",
    "⏰": "5348236797606379943", "🌙": "5345780046248298257", "👥": "5942877472163892475",
    "✏": "5879841310902324730", "🔮": "5348292816864833864", "📷": "5891119667388354506",
    "📢": "5771695636411847302", "📣": "5771695636411847302", "🔄": "5877410604225924969",
    "⚙": "5877260593903177342", "📊": "5913702317667913862", "🎫": "5346024704765347251",
    "👑": "5807868868886009920", "➕": "5346004239246183111", "➖": "5782743443348394021",
    "🛠": "5988023995125993550", "🎉": "5994502837327892086", "🔍": "5345840270279724328",
    "❓": "5220053623211305785", "🔙": "5352759161945867747", "🟢": "5980930633298350051",
    "🔴": "5980953710157632545", "👤": "5879770735999717115", "🌾": "5201950868634616095",
    "🧪": "5897607722295103204", "🔔": "5909201569898827582", "🗑": "5879896690210639947",
    "🕵": "5226658625782558732", "📋": "5345802826754835536", "📭": "5967456680940671207",
    "🧬": "5355270175920763448", "⚡": "5219943216781995020", "🚨": "5323679617716863034",
    "👯\u200d♀": "5942877472163892475", "📡": "5258500422393415126", "📌": "5796440171364749940",
    "🔹": "5915980888012755151", "🏆": "5345892905103932200", "➡": "5832251986635920010",
    "😡": "5924666978332578279", "📲": "6005775159384870794", "🌐": "5879585266426973039",
    "📩": "5348348681504441752", "👆": "5348221662141638097", "👨\u200d💻": "6197025088093556943",
    "🌟": "5323333018151045958", "🥇": "5440539497383087970", "🥈": "5447203607294265305",
    "🥉": "5453902265922376865", "📥": "5877307202888273539", "⏩": "5346172687863529237",
    "👁": "5960714428394507968", "📅": "5967412305338568701", "🗓": "5967382867632722656",
    "♾": "5908972566537572230", "🏃": "5348110675891731556", "✍": "5877214659227946561",
    "💬": "5818740758257077530", "🚫": "5872829476143894491", "👍": "5992199545151295755",
    "📝": "5960551395730919906", "⏳": "5875291072225087249",
    "💎": "5807465992363710697",
    "⏸": "5771511103141975115", "💰": "5992430854909989581", "🏷": "5854776233950188167",
    "⏯": "5952055319059239589", "💳": "5927169041595634481", "🧾": "5875206779196935950",
    "🛑": "5843482192243594901", "🧩": "5845947563601041174", "✨": "5397981293512243749",
    "ℹ": "5843482192243594901", "↩": "5992199545151295755",
    "🎟": "5875180111744995604",
}
_VS16 = "\ufe0f"
_ID_GLYPH = {}
for _k, _v in EMOJI_IDS.items():
    _ID_GLYPH.setdefault(_v, _k)


def _build_emoji_regex():
    """Собирает регулярки по текущему реестру (вызывается при старте и после подключения пака с новыми эмодзи)."""
    global _EMOJI_ALT, _EMOJI_RE, _LEAD_EMOJI_RE
    _EMOJI_ALT = "|".join(
        "".join(re.escape(_ch) + _VS16 + "?" for _ch in _k)
        for _k in sorted(EMOJI_IDS, key=len, reverse=True)
    )
    _EMOJI_RE = re.compile(_EMOJI_ALT)
    _LEAD_EMOJI_RE = re.compile(r"^\s*(" + _EMOJI_ALT + r")\s*")


_build_emoji_regex()
_PROTECTED_RE = re.compile(
    r"<tg-emoji\b[^>]*>.*?</tg-emoji>|<(code|pre)\b[^>]*>.*?</\1>|<[^>]+>", re.DOTALL
)


def _emoji_key(e: str) -> str:
    return e.replace(_VS16, "")


def tge(emoji: str) -> str:
    """Готовый тег тгп-эмодзи для обычного эмодзи (если ID нет, вернёт его как есть)."""
    i = EMOJI_IDS.get(_emoji_key(emoji))
    return f'<tg-emoji emoji-id="{i}">{emoji}</tg-emoji>' if i else emoji


_ENT_TAG_RE = re.compile(r"<(?:b|strong|i|em|u|ins|s|strike|del|a|code|pre|blockquote|tg-emoji|tg-spoiler|span)\b", re.I)
_MAX_ENTITIES = 90  # у Telegram лимит ~100 элементов форматирования на сообщение, оставляем запас


def _emojify_piece(piece: str, left: list) -> str:
    def _rep(x):
        if left[0] <= 0:
            return x.group(0)
        left[0] -= 1
        if STARS_CUR_ID and _norm_emoji(x.group(0)) == "⭐" and re.search(r"\d[ \u00a0]$", x.string[max(0, x.start() - 2):x.start()]):
            return f'<tg-emoji emoji-id="{STARS_CUR_ID}">⭐</tg-emoji>'     # «100 ⭐» — звезда-валюта, а не оценка
        return tge(x.group(0))
    out, pos = [], 0
    for m in _PROTECTED_RE.finditer(piece):
        out.append(_EMOJI_RE.sub(_rep, piece[pos:m.start()]))
        out.append(m.group(0))
        pos = m.end()
    out.append(_EMOJI_RE.sub(_rep, piece[pos:]))
    return "".join(out)


def emojify(text: str) -> str:
    """Заменяет обычные эмодзи в HTML-тексте на тгп. Готовые теги, <code>, <pre> и атрибуты не трогает.
    Следит, чтобы в сообщении не набралось больше ~100 элементов форматирования."""
    if not text:
        return text
    return _emojify_piece(text, [max(0, _MAX_ENTITIES - len(_ENT_TAG_RE.findall(text)))])


# --- Маркеры «не заменять эмодзи» (шаблоны, рассылки): невидимые символы-скобки ---
_NT_OPEN, _NT_CLOSE = "\u2063", "\u2064"
_NT_RE = re.compile(_NT_OPEN + r"(.*?)(?:" + _NT_CLOSE + r"|\Z)", re.DOTALL)


def NT(text):
    """Помечает текст (например, шаблон), в котором автозамену эмодзи делать нельзя."""
    if not text or not isinstance(text, str):
        return text
    if text.startswith(_NT_OPEN) and text.endswith(_NT_CLOSE) and text.count(_NT_OPEN) == 1:
        return text
    return _NT_OPEN + text + _NT_CLOSE


def strip_nt(text):
    if not isinstance(text, str):
        return text
    return text.replace(_NT_OPEN, "").replace(_NT_CLOSE, "")


def emojify_marked(text: str) -> str:
    """Автозамена эмодзи вне блоков NT(...); сами маркеры убираются."""
    if not text:
        return text
    left = [max(0, _MAX_ENTITIES - len(_ENT_TAG_RE.findall(strip_nt(text))))]
    out, pos = [], 0
    for m in _NT_RE.finditer(text):
        out.append(_emojify_piece(text[pos:m.start()], left))
        out.append(m.group(1))
        pos = m.end()
    out.append(_emojify_piece(text[pos:], left))
    return strip_nt("".join(out))


# --- Иконки на кнопках (icon_custom_emoji_id, Bot API 9.4) ---
# Работают, если у владельца бота есть Telegram Premium и aiogram достаточно свежий.
# Если что-то из этого не так, кнопки автоматически возвращаются к обычным эмодзи.
BUTTON_ICONS_ON = os.getenv("TGP_EMOJI_BUTTONS", "1") != "0"   # поле дойдёт до Telegram и в старом aiogram (extra=allow)
TEXT_EMOJI_ON = os.getenv("TGP_EMOJI_TEXT", "1") != "0"        # автозамена эмодзи в HTML-текстах


def _split_lead_emoji(text: str):
    m = _LEAD_EMOJI_RE.match(text)
    if not m:
        return None, text
    return m.group(1), text[m.end():]


def IB(text: str, **kw) -> InlineKeyboardButton:
    """Inline-кнопка: ведущий эмодзи в тексте становится тгп-иконкой кнопки."""
    if BUTTON_ICONS_ON and isinstance(text, str):
        emo, rest = _split_lead_emoji(text)
        if emo and rest:
            return InlineKeyboardButton(text=rest, icon_custom_emoji_id=EMOJI_IDS[_emoji_key(emo)], **kw)
    return InlineKeyboardButton(text=text, **kw)


def KB(text: str, **kw) -> KeyboardButton:
    """Кнопка обычной клавиатуры: то же, что IB. Обработчики ищут текст через contains, эмодзи им не нужен."""
    if BUTTON_ICONS_ON and isinstance(text, str):
        emo, rest = _split_lead_emoji(text)
        if emo and rest:
            return KeyboardButton(text=rest, icon_custom_emoji_id=EMOJI_IDS[_emoji_key(emo)], **kw)
    return KeyboardButton(text=text, **kw)


def _iconize_markup(markup):
    """Всем inline-кнопкам с эмодзи в начале текста ставит тгп-иконку, даже если кнопку создали обычным InlineKeyboardButton
    (так не нужно помнить про IB() в каждом новом разделе)."""
    rows = getattr(markup, "inline_keyboard", None)
    if not rows:
        return markup
    changed, out = False, []
    for row in rows:
        nr = []
        for b in row:
            t = getattr(b, "text", None)
            if isinstance(t, str) and not getattr(b, "icon_custom_emoji_id", None):
                emo, rest = _split_lead_emoji(t)
                if emo and rest:
                    data = b.model_dump(exclude_none=True)
                    data["text"] = rest
                    data["icon_custom_emoji_id"] = EMOJI_IDS[_emoji_key(emo)]
                    b = type(b)(**data)
                    changed = True
            nr.append(b)
        out.append(nr)
    return markup.model_copy(update={"inline_keyboard": out}) if changed else markup


def _btn_has_icon(b) -> bool:
    return bool(getattr(b, "icon_custom_emoji_id", None))


def _markup_has_icons(markup) -> bool:
    rows = getattr(markup, "inline_keyboard", None) or getattr(markup, "keyboard", None) or []
    return any(_btn_has_icon(b) for row in rows for b in row)


def _strip_icons(markup):
    """Копия клавиатуры без иконок: у inline-кнопок эмодзи возвращается в текст."""
    def fix(b, inline):
        if not _btn_has_icon(b):
            return b
        data = b.model_dump(exclude_none=True)
        icon = data.pop("icon_custom_emoji_id", None)
        if inline and icon and _ID_GLYPH.get(icon):
            data["text"] = f"{_ID_GLYPH[icon]} {data['text']}"
        return type(b)(**data)
    if getattr(markup, "inline_keyboard", None) is not None:
        return markup.model_copy(update={"inline_keyboard": [[fix(b, True) for b in row] for row in markup.inline_keyboard]})
    return markup.model_copy(update={"keyboard": [[fix(b, False) for b in row] for row in markup.keyboard]})


from aiogram.client.session.middlewares.base import BaseRequestMiddleware

_TG_BENIGN = ("not modified", "message to edit not found", "message can't be edited", "chat not found",
              "message to delete not found", "not enough rights", "have no rights", "user not found",
              "query is too old", "message to reply not found", "forbidden", "bot was blocked")


def _text_mode(obj) -> str:
    """'html' - текст уже в HTML; 'plain' - обычный текст без разметки (можно безопасно перевести в HTML); 'skip' - не трогать."""
    if "parse_mode" not in getattr(type(obj), "model_fields", {}):
        return "skip"          # например, всплывающие окна (answerCallbackQuery) эмодзи не поддерживают
    if getattr(obj, "entities", None) or getattr(obj, "caption_entities", None):
        return "skip"
    pm = getattr(obj, "parse_mode", None)
    if str(getattr(pm, "value", pm)) == "HTML":
        return "html"
    if pm is None or type(pm).__name__ == "Default":
        return "plain"
    return "skip"


def _conv_str(value, mode: str):
    """Возвращает (новый_текст, была_ли_замена_эмодзи, нужно_ли_поставить_HTML)."""
    if not isinstance(value, str) or not value:
        return value, False, False
    if not TEXT_EMOJI_ON or mode == "skip":
        return strip_nt(value), False, False
    if mode == "html":
        new = _remap_emoji_ids(emojify_marked(value))
        return new, new != strip_nt(value), False
    if _NT_OPEN in value or not _EMOJI_RE.search(value):
        return strip_nt(value), False, False
    return _remap_emoji_ids(emojify(html.escape(value, quote=False))), True, True


def _conv_media(m, plain: bool = False):
    cap = getattr(m, "caption", None)
    if not isinstance(cap, str) or not cap:
        return m, False
    if plain:
        new, used, set_html = strip_nt(cap), False, False
    else:
        new, used, set_html = _conv_str(cap, _text_mode(m))
    if new == cap and not set_html:
        return m, used
    upd = {"caption": new}
    if set_html:
        upd["parse_mode"] = "HTML"
    return m.model_copy(update=upd), used


def _convert_request(method, plain: bool = False):
    """Готовит запрос: автозамена эмодзи в text/caption, чистка маркеров NT, иконки кнопок.
    plain=True даёт «безопасную» версию без замен и без иконок."""
    upd, used_text = {}, False
    mode = _text_mode(method)
    for f in ("text", "caption"):
        v = getattr(method, f, None)
        if isinstance(v, str) and v:
            if plain:
                new, used, set_html = strip_nt(v), False, False
            else:
                new, used, set_html = _conv_str(v, mode)
            if new != v:
                upd[f] = new
                used_text = used_text or used
            if set_html:
                upd["parse_mode"] = "HTML"
    media = getattr(method, "media", None)
    if isinstance(media, (list, tuple)):
        pairs = [_conv_media(m, plain) for m in media]
        if any(p[0] is not m for p, m in zip(pairs, media)):
            upd["media"] = [p[0] for p in pairs]
        used_text = used_text or any(p[1] for p in pairs)
    elif media is not None and hasattr(media, "caption"):
        nm, used = _conv_media(media, plain)
        if nm is not media:
            upd["media"] = nm
        used_text = used_text or used
    markup = getattr(method, "reply_markup", None)
    if markup is not None and (plain or not BUTTON_ICONS_ON) and _markup_has_icons(markup):
        upd["reply_markup"] = _strip_icons(markup)
    elif markup is not None and BUTTON_ICONS_ON and not plain:
        new_markup = _iconize_markup(markup)
        if new_markup is not markup:
            upd["reply_markup"] = new_markup
    return (method.model_copy(update=upd) if upd else method), used_text


class TgpMiddleware(BaseRequestMiddleware):
    """Подменяет обычные эмодзи в HTML-текстах на тгп и следит за иконками на кнопках.
    Если Telegram отверг сообщение из-за этого, отправляет его без замен и выключает сломавшуюся часть."""
    async def __call__(self, make_request, bot, method):
        global BUTTON_ICONS_ON, TEXT_EMOJI_ON
        try:
            new_method, used_text = _convert_request(method)
        except Exception as conv_err:
            logging.warning(f"Автозамена эмодзи пропущена: {conv_err}")
            new_method, used_text = method, False
        used_icons = BUTTON_ICONS_ON and _markup_has_icons(getattr(new_method, "reply_markup", None))
        try:
            return await make_request(bot, new_method)
        except TelegramBadRequest as e:
            low = str(e).lower()
            if (not used_text and not used_icons) or any(x in low for x in _TG_BENIGN):
                raise
            try:
                result = await make_request(bot, _convert_request(method, plain=True)[0])
            except Exception:
                raise e
            about_buttons = "icon" in low or "button" in low
            about_text = "emoji" in low or "entit" in low or "parse" in low
            if used_icons and BUTTON_ICONS_ON and (about_buttons or not about_text):
                BUTTON_ICONS_ON = False
                logging.warning(f"Иконки на кнопках отключены: Telegram их не принял ({e}). Нужен Premium у владельца бота.")
            if used_text and TEXT_EMOJI_ON and (about_text or not about_buttons):
                TEXT_EMOJI_ON = False
                logging.warning(f"Автозамена эмодзи в текстах отключена: Telegram не принял сообщение ({e}).")
            return result


bot.session.middleware(TgpMiddleware())


def get_user_mention(user):
    safe_name = html.escape(user.full_name)
    return f'<a href="tg://user?id={user.id}">{safe_name}</a>'

def is_night_time() -> bool:
    now_msk = datetime.now(MSK_TZ)
    return now_msk.hour >= 22 or now_msk.hour < 10

def is_quiet_hours() -> bool:
    """Тихие часы напоминаний для админов: 00:00-08:00 МСК."""
    return datetime.now(MSK_TZ).hour < 8

def get_night_notice() -> str:
    if is_night_time():
        return f"\n\n{ICON_TIME} <i>Обратите внимание: сейчас ночное время (с 22:00 до 10:00 МСК). Ваша заявка принята, но ответ модераторов может поступить утром!</i>"
    return ""

def get_night_notice_application() -> str:
    """Ночная приписка для анкет: чётко говорит, что решения ещё нет."""
    if is_night_time():
        return (
            f"\n\n{ICON_TIME} <i>Сейчас ночное время (с 22:00 до 10:00 МСК). "
            "Анкета получена, но решение ещё <b>не принято</b>: модераторы рассмотрят её утром.</i>"
        )
    return ""

def normalize_nick(raw: str) -> str:
    """Убирает пробелы по краям и ведущие @ (в поддержку уходит ник без @)."""
    return (raw or "").strip().lstrip("@").strip()

async def lookup_roblox(raw_nick: str):
    """Возвращает (статус, ник_без_@, инфо): 'ok' | 'notfound' | 'error' (Roblox API недоступен)."""
    nick = normalize_nick(raw_nick)
    if not re.fullmatch(r"[A-Za-z0-9_]{3,20}", nick):
        return "notfound", nick, None
    url = "https://users.roblox.com/v1/usernames/users"
    payload = {"usernames": [nick], "excludeBannedUsers": False}
    try:
        async with aiohttp.ClientSession() as session:
            async with session.post(url, json=payload, timeout=aiohttp.ClientTimeout(total=5)) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    user_list = data.get("data", [])
                    if user_list:
                        u = user_list[0]
                        return "ok", nick, {"id": u["id"], "name": u["name"], "displayName": u["displayName"]}
                    return "notfound", nick, None
                logging.warning(f"Roblox API вернул {resp.status} при проверке {nick}")
    except Exception as e:
        logging.error(f"Ошибка проверки Roblox профиля {nick}: {e}")
    return "error", nick, None

NICK_NOT_FOUND_TEXT = (
    f"{ICON_CROSS} <b>Аккаунт с ником <code>{{nick}}</code> не найден в Roblox.</b>\n\n"
    "Проверьте написание и отправьте правильный ник. Ник пишется латиницей, цифрами и «_» (от 3 до 20 символов). "
    "Символ <b>@</b> в начале ставить не нужно."
)

async def check_roblox_username(username: str) -> dict | None:
    url = "https://users.roblox.com/v1/usernames/users"
    payload = {"usernames": [username], "excludeBannedUsers": False}
    try:
        async with aiohttp.ClientSession() as session:
            async with session.post(url, json=payload, timeout=aiohttp.ClientTimeout(total=4)) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    user_list = data.get("data", [])
                    if user_list:
                        return {
                            "id": user_list[0]["id"],
                            "name": user_list[0]["name"],
                            "displayName": user_list[0]["displayName"]
                        }
    except Exception as e:
        logging.error(f"Ошибка проверки Roblox профиля {username}: {e}")
    return None

async def build_admin_hidden_pings() -> str:
    """Собирает ID админов и зашивает их в невидимые спецсимволы tg://user?id= для пуш-созыва."""
    def _get_staff_ids():
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT admin_id FROM main_admins
                    UNION
                    SELECT admin_id FROM admin_agents
                """)
                return [row[0] for row in cur.fetchall() if row[0]]

    try:
        staff_ids = await asyncio.to_thread(_get_staff_ids)
    except Exception as e:
        logging.error(f"Ошибка получения списка стаффа: {e}")
        staff_ids = []

    if OWNER_ID and OWNER_ID not in staff_ids:
        staff_ids.append(OWNER_ID)

    return "".join([f'<a href="tg://user?id={uid}">\u2060</a>' for uid in staff_ids])

_member_cache: Dict[int, tuple] = {}

async def in_admin_chat(uid: int) -> bool:
    """Состоит ли человек в группе админов. Результат кэшируется на 10 минут; при сбое API считаем, что состоит (чтобы не потерять людей по ошибке)."""
    if OWNER_ID and uid == OWNER_ID:
        return True
    c = _member_cache.get(uid)
    if c and time.time() - c[1] < 600:
        return c[0]
    try:
        m = await bot.get_chat_member(ADMIN_CHAT_ID, uid)
        ok = m.status not in ("left", "kicked")
    except TelegramBadRequest as e:
        ok = "not found" not in str(e).lower() and "participant" not in str(e).lower()
    except Exception as e:
        logging.warning(f"Не удалось проверить участие {uid} в админ-группе: {e}")
        return True
    _member_cache[uid] = (ok, time.time())
    return ok

async def filter_in_admin_chat(rows: list, key=lambda r: r[0]) -> list:
    return [r for r in rows if await in_admin_chat(key(r))]

async def get_staff_ids() -> list:
    def _q():
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT admin_id FROM main_admins
                    UNION
                    SELECT admin_id FROM admin_agents
                """)
                return [row[0] for row in cur.fetchall() if row[0]]
    try:
        ids = await asyncio.to_thread(_q)
    except Exception as e:
        logging.error(f"Ошибка получения списка стаффа: {e}")
        ids = []
    if OWNER_ID and OWNER_ID not in ids:
        ids.append(OWNER_ID)
    return [u for u in ids if await in_admin_chat(u)]

_mention_cache: Dict[int, tuple] = {}

async def _mention_html(uid: int) -> str:
    """Видимая отметка: @username, а если его нет, то имя-ссылка (text mention)."""
    cached = _mention_cache.get(uid)
    if cached and time.time() - cached[1] < 3600:
        return cached[0]
    m = f'<a href="tg://user?id={uid}">админ</a>'
    try:
        ci = await asyncio.wait_for(bot.get_chat(uid), 4)
        if ci.username:
            m = f"@{ci.username}"
        elif ci.full_name:
            m = f'<a href="tg://user?id={uid}">{html.escape(ci.full_name)}</a>'
    except Exception:
        pass
    _mention_cache[uid] = (m, time.time())
    return m

async def get_user_label(uid: int) -> str:
    """@юзернейм, а если его нет, то имя (HTML-экранированное); если не найден, «Неизвестно»."""
    try:
        ci = await bot.get_chat(uid)
        if ci.username:
            return f"@{ci.username}"
        if ci.full_name:
            return html.escape(ci.full_name)
    except Exception:
        pass
    return "Неизвестно"

_USERNAME_RE = re.compile(r"^[A-Za-z][A-Za-z0-9_]{4,31}$")

def _user_token_kind(tok: str, require_at: bool = False):
    """('id', int) | ('name', 'lower') | None. Принимает 123456789, @name, t.me/name, https://t.me/name."""
    t = tok.strip().strip(",;")
    if not t:
        return None
    m = re.fullmatch(r"(?:https?://)?(?:t\.me|telegram\.me)/([A-Za-z0-9_]{5,32})/?", t, re.I)
    if m:
        return ("name", m.group(1).lower())
    if t.startswith("@"):
        t = t[1:]
        return ("name", t.lower()) if _USERNAME_RE.match(t) else None
    if re.fullmatch(r"\d{5,15}", t):
        return ("id", int(t))
    if not require_at and _USERNAME_RE.match(t):
        return ("name", t.lower())
    return None

async def resolve_username(name: str) -> int | None:
    """@юзернейм -> Telegram ID: сначала база (кто пользовался ботом), затем юзербот, затем Bot API."""
    name = name.lower().lstrip("@")
    try:
        row = await _db_one("SELECT user_id FROM users WHERE LOWER(username) = %s LIMIT 1", (name,))
        if row:
            return int(row[0])
    except Exception as e:
        logging.warning(f"Поиск юзернейма в базе не удался: {e}")
    if userbot:
        try:
            if not userbot.is_connected():
                await userbot.connect()
            ent = await asyncio.wait_for(userbot.get_entity(name), timeout=10)
            if isinstance(ent, TlUser) and not ent.bot:
                try:
                    await _db_exec("UPDATE users SET username = %s WHERE user_id = %s", (name, ent.id))
                except Exception:
                    pass
                return int(ent.id)
        except Exception as e:
            logging.info(f"Юзербот не нашёл @{name}: {type(e).__name__}")
    try:
        ci = await bot.get_chat("@" + name)
        if ci.type == "private":
            return int(ci.id)
    except Exception:
        pass
    return None

async def resolve_user_refs(text: str, require_at: bool = False):
    """Разбирает текст со списком людей (ID, @ники, ссылки t.me через пробел, запятую или с новой строки).
    Возвращает (список ID без повторов, список не найденных значений)."""
    ids, failed = [], []
    for tok in re.split(r"[\s,;]+", text or ""):
        if not tok:
            continue
        kind = _user_token_kind(tok, require_at)
        if kind is None:
            failed.append(tok)
            continue
        uid = kind[1] if kind[0] == "id" else await resolve_username(kind[1])
        if uid is None:
            failed.append(tok)
        elif uid not in ids:
            ids.append(uid)
    return ids, failed

async def resolve_user_one(text: str) -> int:
    """Один человек по ID или @юзернейму. Если не найден, бросает ValueError (ловится существующими except ValueError)."""
    ids, failed = await resolve_user_refs((text or "").strip())
    if len(ids) != 1 or failed:
        raise ValueError("user not found")
    return ids[0]

USER_NOT_FOUND_TEXT = (
    "Не нашёл такого пользователя. Отправьте <b>числовой ID</b> или <b>@юзернейм</b>. "
    "По @нику я нахожу тех, кто пользовался ботом, и людей с публичным юзернеймом."
)

_HTML_TOKEN_RE = re.compile(r"(<[^>]+>|&[#\w]+;)")

def html_visible_len(src: str) -> int:
    n = 0
    for tok in _HTML_TOKEN_RE.split(src):
        if not tok:
            continue
        if tok.startswith("<") and tok.endswith(">"):
            continue
        n += 1 if (tok.startswith("&") and tok.endswith(";")) else len(tok)
    return n

def html_cut(src: str, limit: int) -> str:
    """Обрезает HTML-текст до limit видимых символов, не ломая теги (закрывает открытые)."""
    if html_visible_len(src) <= limit:
        return src
    out, stack, used = [], [], 0
    budget = max(1, limit - 1)  # место под «…»
    for tok in _HTML_TOKEN_RE.split(src):
        if not tok:
            continue
        if tok.startswith("<") and tok.endswith(">"):
            m = re.match(r"</?\s*([a-zA-Z0-9-]+)", tok)
            name = m.group(1).lower() if m else ""
            if tok.startswith("</"):
                if name in stack:
                    while stack:
                        top = stack.pop()
                        out.append(f"</{top}>")
                        if top == name:
                            break
            elif not tok.endswith("/>"):
                stack.append(name)
                out.append(tok)
            continue
        if tok.startswith("&") and tok.endswith(";"):
            if used + 1 > budget:
                break
            out.append(tok)
            used += 1
            continue
        take = budget - used
        if len(tok) > take:
            out.append(tok[:take])
            used = budget
            break
        out.append(tok)
        used += len(tok)
        if used >= budget:
            break
    out.append("…")
    while stack:
        out.append(f"</{stack.pop()}>")
    return "".join(out)

# ----------------------------------------------------------------------
# ПРИЁМ «БОГАТОГО» СООБЩЕНИЯ КАК ШАБЛОНА: блоки Telegram -> текст шаблона (HTML + строки-префиксы)
# ----------------------------------------------------------------------
_PHOTO_LINE_RE = re.compile(r"^\[фото(?::([A-Za-z0-9_-]{1,64}))?(?:\|(.*))?\]$")

def _has_photo_line(text: str) -> bool:
    return any(_PHOTO_LINE_RE.match(ln.strip()) or (ln.lstrip().startswith("@@") and "tg://photo?id=" in ln)
               for ln in strip_nt(text or "").split("\n"))

def _slotify(text: str) -> str:
    """Для постов с «родным» фото (секретки, мутатор, исследователь): любое фото в шаблоне становится местом [фото],
    куда подставится настоящее (фото публикатора или картинка из репозитория)."""
    out = []
    for ln in strip_nt(text or "").split("\n"):
        m = _PHOTO_LINE_RE.match(ln.strip())
        if m:
            out.append(f"[фото|{m.group(2)}]" if m.group(2) else "[фото]")
        elif ln.lstrip().startswith("@@"):
            out.append(re.sub(r"tg://photo\?id=[A-Za-z0-9_-]+", "tg://photo?id=slot", ln))
        else:
            out.append(ln)
    return "\n".join(out)

def _msg_rich(message):
    """Богатое сообщение из входящего Message (как словарь) или None."""
    try:
        rm = getattr(message, "rich_message", None)
        if rm is None:
            rm = (getattr(message, "model_extra", None) or {}).get("rich_message")
        if rm is None:
            return None
        if hasattr(rm, "model_dump"):
            rm = rm.model_dump(mode="json", exclude_none=True)
        return rm if isinstance(rm, dict) else None
    except Exception:
        return None

def _rich_store_photo(sizes) -> str:
    """Запоминает фото из блока (по file_id бота) под именем rp_<уникальный id>. Возвращает имя или ''."""
    try:
        ph = (sizes or [])[-1]
        if not isinstance(ph, dict):
            return ""
        fid, uid = ph.get("file_id"), ph.get("file_unique_id") or ph.get("file_id", "")[-20:]
        name = "rp_" + re.sub(r"[^A-Za-z0-9_-]", "", uid)[:40]
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute("INSERT INTO rich_photos (name, file_id) VALUES (%s, %s) "
                            "ON CONFLICT (name) DO UPDATE SET file_id = EXCLUDED.file_id", (name, fid))
        return name
    except Exception as ex:
        logging.warning(f"Не удалось запомнить фото из богатого сообщения: {ex}")
        return ""

def _attr(v) -> str:
    return html.escape(str(v), quote=True)

def _rt_html(n) -> str:
    """Inline-текст богатого сообщения (RichText) -> HTML с полным набором тегов богатого формата."""
    if n is None:
        return ""
    if isinstance(n, str):
        return html.escape(n, quote=False)
    if isinstance(n, list):
        return "".join(_rt_html(x) for x in n)
    if not isinstance(n, dict):
        return ""
    t = n.get("type")
    inner = _rt_html(n.get("text"))
    simple = {"bold": "b", "italic": "i", "underline": "u", "strikethrough": "s", "spoiler": "tg-spoiler",
              "code": "code", "marked": "mark", "subscript": "sub", "superscript": "sup"}
    if t in simple:
        return f"<{simple[t]}>{inner}</{simple[t]}>"
    if t == "url" and n.get("url"): return f'<a href="{_attr(n["url"])}">{inner}</a>'
    if t == "email_address" and n.get("email_address"): return f'<a href="mailto:{_attr(n["email_address"])}">{inner}</a>'
    if t == "phone_number" and n.get("phone_number"): return f'<a href="tel:{_attr(n["phone_number"])}">{inner}</a>'
    if t == "text_mention" and (n.get("user") or {}).get("id"): return f'<a href="tg://user?id={int(n["user"]["id"])}">{inner}</a>'
    if t == "custom_emoji" and n.get("custom_emoji_id"):
        return f"<tg-emoji emoji-id='{int(n['custom_emoji_id'])}'>{html.escape(n.get('alternative_text') or '⭐', quote=False)}</tg-emoji>"
    if t == "date_time" and n.get("unix_time"):
        fmt = f' format="{_attr(n["date_time_format"])}"' if n.get("date_time_format") else ""
        return f'<tg-time unix="{int(n["unix_time"])}"{fmt}>{inner}</tg-time>'
    if t == "mathematical_expression":
        return f"<tg-math>{html.escape(str(n.get('expression') or ''), quote=False)}</tg-math>"
    if t == "anchor" and n.get("name"): return f'<a name="{_attr(n["name"])}"></a>'
    if t == "anchor_link": return f'<a href="#{_attr(n.get("anchor_name") or "")}">{inner}</a>'
    if t == "reference" and n.get("name"): return f'<tg-reference name="{_attr(n["name"])}">{inner}</tg-reference>'
    return inner

def _rt_plain(n) -> str:
    if n is None: return ""
    if isinstance(n, str): return n
    if isinstance(n, list): return "".join(_rt_plain(x) for x in n)
    if isinstance(n, dict): return _rt_plain(n.get("text")) or str(n.get("alternative_text") or "")
    return ""

def _one_line(s: str) -> str:
    return re.sub(r"\s*\n\s*", " ", s)

def _cite(credit) -> str:
    c = _one_line(_rt_html(credit)).strip()
    return f"<cite>{c}</cite>" if c else ""

def _rb_html(b, notes: list, depth: int = 0) -> str:
    """Любой блок богатого сообщения -> HTML богатого формата (одной строкой, без потерь). '' для неподдерживаемых."""
    if not isinstance(b, dict) or depth > 12:
        return ""
    t = b.get("type")
    if t == "paragraph":
        return f"<p>{_one_line(_rt_html(b.get('text')))}</p>"
    if t == "heading":
        lv = max(1, min(6, int(b.get("size") or 1)))
        return f"<h{lv}>{_one_line(_rt_html(b.get('text')))}</h{lv}>"
    if t == "footer":
        return f"<footer>{_one_line(_rt_html(b.get('text')))}</footer>"
    if t == "divider":
        return "<hr/>"
    if t == "pre":
        code = html.escape(_rt_plain(b.get("text")), quote=False).replace("\r", "").replace("\n", "&#10;")
        lang = b.get("language")
        return f'<pre><code class="language-{_attr(lang)}">{code}</code></pre>' if lang else f"<pre>{code}</pre>"
    if t == "mathematical_expression":
        return f"<tg-math-block>{html.escape(str(b.get('expression') or ''), quote=False)}</tg-math-block>"
    if t == "blockquote":
        inner = "".join(_rb_html(x, notes, depth + 1) for x in b.get("blocks") or [])
        return f"<blockquote>{inner}{_cite(b.get('credit'))}</blockquote>"
    if t == "pullquote":
        return f"<aside><p>{_one_line(_rt_html(b.get('text')))}</p>{_cite(b.get('credit'))}</aside>"
    if t == "details":
        inner = "".join(_rb_html(x, notes, depth + 1) for x in b.get("blocks") or [])
        op = " open" if b.get("is_open") else ""
        return f"<details{op}><summary>{_one_line(_rt_html(b.get('summary')))}</summary>{inner}</details>"
    if t == "list":
        items = b.get("items") or []
        labels = [str(it.get("label") or "").strip() for it in items]
        ordered = bool(labels) and bool(re.fullmatch(r"\d{1,4}[.)]?", labels[0]))
        tag, start = ("ol", "") if ordered else ("ul", "")
        if ordered:
            try:
                n0 = int(re.match(r"\d+", labels[0]).group(0))
                start = f' start="{n0}"' if n0 != 1 else ""
            except Exception:
                pass
        lis = []
        for it in items:
            cb = ("☑ " if it.get("is_checked") else "☐ ") if it.get("has_checkbox") else ""
            blocks = [x for x in (it.get("blocks") or []) if isinstance(x, dict)]
            if len(blocks) == 1 and blocks[0].get("type") == "paragraph":
                body = cb + _one_line(_rt_html(blocks[0].get("text")))
            else:
                body = (html.escape(cb) if cb else "") + "".join(_rb_html(x, notes, depth + 1) for x in blocks)
            val = f' value="{int(it["value"])}"' if isinstance(it.get("value"), int) and ordered and it.get("value") else ""
            lis.append(f"<li{val}>{body}</li>")
        return f"<{tag}{start}>{''.join(lis)}</{tag}>"
    if t == "table":
        attrs = (" bordered" if b.get("is_bordered") else "") + (" striped" if b.get("is_striped") else "")
        cap = b.get("caption")
        caption = ""
        if isinstance(cap, dict) and _rt_plain(cap.get("text")).strip():
            caption = f"<caption>{_one_line(_rt_html(cap.get('text')))}</caption>"
        rows = []
        for row in b.get("cells") or []:
            cells = []
            for c in row:
                c = c if isinstance(c, dict) else {"text": c}
                tg = "th" if c.get("is_header") else "td"
                at = ""
                for k in ("colspan", "rowspan"):
                    if isinstance(c.get(k), int) and c.get(k) > 1:
                        at += f' {k}="{c[k]}"'
                for k in ("align", "valign"):
                    if c.get(k):
                        at += f' {k}="{_attr(c[k])}"'
                cells.append(f"<{tg}{at}>{_one_line(_rt_html(c.get('text')))}</{tg}>")
            rows.append("<tr>" + "".join(cells) + "</tr>")
        return f"<table{attrs}>{caption}{''.join(rows)}</table>"
    if t == "photo":
        name = _rich_store_photo(b.get("photo"))
        if not name:
            notes.append("photo")
            return ""
        spoil = " tg-spoiler" if b.get("has_spoiler") else ""
        img = f'<img src="tg://photo?id={name}"{spoil}/>'
        c = b.get("caption")
        if isinstance(c, dict) and (_rt_plain(c.get("text")).strip() or _rt_plain(c.get("credit")).strip()):
            cr = f"<cite>{_one_line(_rt_html(c.get('credit')))}</cite>" if _rt_plain(c.get("credit")).strip() else ""
            return f"<figure>{img}<figcaption>{_one_line(_rt_html(c.get('text')))}{cr}</figcaption></figure>"
        return img
    notes.append(str(t))
    return ""

def _simple_list(b) -> bool:
    """Список, который точно передаётся строками «- » / «1. »: без вложений, галочек и особых номеров."""
    items = b.get("items") or []
    if not items:
        return False
    labels = []
    for it in items:
        bl = [x for x in (it.get("blocks") or []) if isinstance(x, dict)]
        if it.get("has_checkbox") or it.get("value") or len(bl) != 1 or bl[0].get("type") != "paragraph":
            return False
        if "\n" in _rt_plain(bl[0].get("text")):
            return False
        labels.append(str(it.get("label") or "").strip())
    if all(re.fullmatch(r"\d{1,4}[.)]?", l) for l in labels):
        return [int(re.match(r"\d+", l).group(0)) for l in labels] == list(range(1, len(labels) + 1))
    return not any(re.fullmatch(r"\d{1,4}[.)]?", l) for l in labels)

def _rb_lines(b, notes: list, depth: int = 0) -> list:
    """Блок богатого сообщения -> строки шаблона. Простое: строки с префиксами (# - 1. ---). Остальное: строка «@@HTML» без потерь."""
    if not isinstance(b, dict):
        return []
    t = b.get("type")
    if t == "paragraph":
        s = _rt_html(b.get("text"))
        return s.split("\n") if s.strip() else [""]
    if t == "heading":
        lv = max(1, min(6, int(b.get("size") or 1)))
        return ["#" * lv + " " + _rt_html(b.get("text")).replace("\n", " ")]
    if t == "divider":
        return ["---"]
    if t == "photo" and not b.get("has_spoiler"):
        name = _rich_store_photo(b.get("photo"))
        if not name:
            notes.append("photo")
            return []
        cap = ""
        c = b.get("caption")
        if isinstance(c, dict) and not _rt_plain(c.get("credit")).strip():
            cap = _rt_plain(c.get("text")).replace("\n", " ").replace("]", ")").strip()
        if not (isinstance(c, dict) and _rt_plain(c.get("credit")).strip()):
            return [f"[фото:{name}|{cap}]" if cap else f"[фото:{name}]"]
    if t == "list" and _simple_list(b):
        items = b.get("items") or []
        ordered = bool(re.fullmatch(r"\d{1,4}[.)]?", str(items[0].get("label") or "").strip()))
        out = []
        for idx, it in enumerate(items, 1):
            out.append((f"{idx}. " if ordered else "- ") + _rt_html(it["blocks"][0].get("text")))
        return out
    raw = _rb_html(b, notes, depth)
    return ["@@" + html.escape(raw, quote=False)] if raw else []

_BLOCK_NAMES_RU = {"video": "видео", "audio": "аудио", "animation": "анимация", "voice_note": "голосовое",
                   "collage": "коллаж", "slideshow": "слайд-шоу", "map": "карта", "thinking": "черновик ИИ",
                   "photo": "фото (не удалось запомнить)"}

def rich_message_to_template(rm: dict):
    """Богатое сообщение (из Bot API) -> (текст шаблона, список пропущенных типов блоков)."""
    notes: list = []
    lines: list = []
    for b in rm.get("blocks") or []:
        lines += _rb_lines(b, notes)
        lines.append("")
    while lines and not lines[-1].strip():
        lines.pop()
    return "\n".join(lines), notes

_CD_HEAD = re.compile(r"^(\s*)#{1,6} (.+)$")

_BOT_BAD_TAGS = re.compile(r"</?(?:mark|sub|sup|tg-time|tg-math|tg-reference)\b[^>]*>")

def _bot_tpl(text):
    """Текст шаблона для запасных путей через обычного бота: без тегов богатого формата и строк с префиксами."""
    return _BOT_BAD_TAGS.sub("", classic_downgrade(strip_nt(text or ""), drop_syntax=True))

def classic_downgrade(text: str, drop_syntax: bool = True) -> str:
    """Для обычной (не богатой) публикации: убирает строки фото и заменяет префиксы шаблона на обычное оформление."""
    out = []
    for ln in (text or "").split("\n"):
        s = ln.strip()
        if _PHOTO_LINE_RE.match(s):
            continue
        if s.startswith("@@"):
            raw = html.unescape(s[2:])
            raw = re.sub(r"</(p|li|tr|h[1-6]|summary|blockquote|aside|footer|figure|figcaption|caption|cite)>", "\n", raw)
            for piece in re.sub(r"<[^>]+>", " ", raw).split("\n"):
                piece = re.sub(r"[ \t]+", " ", html.unescape(piece)).strip()
                if piece:
                    out.append(html.escape(piece, quote=False))
            continue
        if drop_syntax:
            m = _CD_HEAD.match(ln)
            if m:
                out.append(f"{m.group(1)}<b>{m.group(2).strip()}</b>")
                continue
            if s in ("---", "***", "___"):
                out.append("———————")
                continue
            if s.startswith("+++"):
                rest = s[3:].strip()
                if rest:
                    out.append(f"<b>{rest}</b>")
                continue
            if ln.lstrip().startswith(("- ", "* ")):
                out.append("• " + ln.lstrip()[2:])
                continue
            q = next((pf for pf in ("&gt; ", "> ") if ln.lstrip().startswith(pf)), None)
            if q:
                out.append("\x00Q" + ln.lstrip()[len(q):])
                continue
        out.append(ln)
    res, i = [], 0
    while i < len(out):
        if out[i].startswith("\x00Q"):
            grp = []
            while i < len(out) and out[i].startswith("\x00Q"):
                grp.append(out[i][2:])
                i += 1
            res.append("<blockquote>" + "\n".join(grp) + "</blockquote>")
        else:
            res.append(out[i])
            i += 1
    return "\n".join(res)

def extract_text_with_custom_emojis(message: Message) -> str:
    """
    Использует нативный HTML-генератор aiogram.
    Корректно сохраняет все цитаты (<blockquote>), жирный, курсив,
    ссылки и Premium-эмодзи (<tg-emoji>) без поломки разметки.
    """
    rm = _msg_rich(message)
    if rm:
        try:
            tmpl, _notes = rich_message_to_template(rm)
            if _notes:
                cnt = {}
                for x in _notes:
                    cnt[x] = cnt.get(x, 0) + 1
                lost = ", ".join(f"{_BLOCK_NAMES_RU.get(k, k)} ×{v}" for k, v in cnt.items())
                spawn(message.answer(f"⚠️ В шаблон не попало (такие блоки пока не поддерживаются): {html.escape(lost)}.", parse_mode="HTML"))
            if tmpl.strip():
                return tmpl
        except Exception as ex:
            logging.warning(f"Не удалось разобрать богатое сообщение как шаблон: {ex!r}")
    return message.html_text or message.text or message.caption or ""

_SP_OPEN, _SP_CLOSE = "\uF8F0", "\uF8F1"


def _apply_spoilers(text: str, entities: list):
    """Убирает маркеры спойлера из текста, сдвигает остальные сущности и добавляет MessageEntitySpoiler."""
    marks, stack, spans, pos16 = [], [], [], 0
    keep = []
    for ch in text:
        if ch == _SP_OPEN:
            marks.append(pos16)
            stack.append(pos16)
        elif ch == _SP_CLOSE:
            marks.append(pos16)
            if stack:
                spans.append((stack.pop(), pos16))
        else:
            keep.append(ch)
        pos16 += 1 if ord(ch) < 0x10000 else 2

    def shift(o):
        return o - sum(1 for m in marks if m < o)

    for e in entities:
        try:
            o = shift(e.offset)
            e.length = shift(e.offset + e.length) - o
            e.offset = o
        except Exception:
            pass
    for a, b in spans:
        o, end = shift(a), shift(b)
        if end > o:
            entities.append(MessageEntitySpoiler(offset=o, length=end - o))
    return "".join(keep), entities


async def parse_telethon_custom_emojis(client: UserClient, text: str):
    """
    Преобразует теги <tg-emoji> в MessageEntityCustomEmoji Telethon
    с сохранением цитат, ссылок и всей HTML-разметки.
    Позиции эмодзи точные: каждое эмодзи на время разбора заменяется
    уникальным маркером той же длины (в UTF-16), затем маркер возвращается обратно.
    """
    text = _remap_emoji_ids(strip_nt(text))
    text = classic_downgrade(text, drop_syntax=((await _get_setting_raw("rich_posts", "0")) == "1"))
    pattern = re.compile(r"<tg-emoji emoji-id=['\"](\d+)['\"]>(.*?)</tg-emoji>", re.DOTALL)

    clean_html = ""
    last_idx = 0
    emoji_data = []  # (placeholder, inner_char, id)

    for match in pattern.finditer(text):
        clean_html += text[last_idx:match.start()]
        inner_char = match.group(2)
        units = max(1, len(inner_char.encode("utf-16-le")) // 2)
        idx = len(emoji_data)
        if idx < 6000:
            ph = chr(0xE000 + idx) + chr(0xF8FF) * (units - 1)
            clean_html += ph
            emoji_data.append((ph, inner_char, int(match.group(1))))
        else:
            clean_html += inner_char
        last_idx = match.end()
    clean_html += text[last_idx:]
    # Скрытый текст (спойлер): парсер Telethon может его терять, поэтому ставим свои маркеры и собираем сущности сами
    clean_html = re.sub(r"<tg-spoiler>", _SP_OPEN, clean_html, flags=re.I)
    clean_html = re.sub(r"</tg-spoiler>", _SP_CLOSE, clean_html, flags=re.I)

    try:
        parsed_text, entities = await client._parse_message_text(clean_html, "html")
    except Exception as parse_err:
        logging.warning(f"Ошибка Telethon HTML парсера: {parse_err}, парсим без разметки")
        parsed_text = re.sub(r"<[^>]+>", "", clean_html)
        entities = []

    if entities is None:
        entities = []

    if _SP_OPEN in parsed_text or _SP_CLOSE in parsed_text:
        parsed_text, entities = _apply_spoilers(parsed_text, entities)

    for ph, inner_char, e_id in emoji_data:
        pos = parsed_text.find(ph)
        if pos == -1:
            continue
        offset = len(parsed_text[:pos].encode("utf-16-le")) // 2
        entities.append(MessageEntityCustomEmoji(
            offset=offset,
            length=len(ph.encode("utf-16-le")) // 2,
            document_id=e_id
        ))
    for ph, inner_char, _ in emoji_data:
        parsed_text = parsed_text.replace(ph, inner_char, 1)

    entities.sort(key=lambda x: x.offset)
    return parsed_text, entities

# ----------------------------------------------------------------------
# АНТИФЛУД МИДЛВАРЬ
# ----------------------------------------------------------------------
class ThrottlingMiddleware(BaseMiddleware):
    def __init__(self, limit: float = 0.6):
        self.limit = limit
        self.users: Dict[int, float] = {}

    async def __call__(
        self,
        handler: Callable[[TelegramObject, Dict[str, Any]], Awaitable[Any]],
        event: TelegramObject,
        data: Dict[str, Any]
    ) -> Any:
        if isinstance(event, Message) and event.successful_payment:
            return await handler(event, data)
        if isinstance(event, Message) and (event.media_group_id or event.photo or event.video or event.video_note):
            return await handler(event, data)   # альбом приходит пачкой сообщений одновременно: их нельзя отбрасывать
        user = data.get("event_from_user")
        if user:
            user_id = user.id
            current_time = time.time()
            last_time = self.users.get(user_id, 0.0)

            if len(self.users) > 1500:
                self.users = {uid: t for uid, t in self.users.items() if current_time - t < 60}

            if current_time - last_time < self.limit:
                if isinstance(event, CallbackQuery):
                    try:
                        await event.answer("⚠️ Не спамьте кнопками! Подождите секунду.", show_alert=False)
                    except Exception:
                        pass
                return

            self.users[user_id] = current_time

        return await handler(event, data)

# ----------------------------------------------------------------------
# ТЕХНИЧЕСКИЙ ПЕРЕРЫВ
# ----------------------------------------------------------------------
MAINTENANCE_ON = False  # загружается из БД при старте, переключается кнопкой в админ-панели
TEST_MODE_ON = False    # тест-режим: публикации идут в тест-канал, стаффу и предссылкам ничего не шлётся
TEST_CHANNEL_ID = ""    # числовой ID тест-канала (задаёт только владелец)
TEST_STARTED_AT = None  # когда включён тест режим (UTC), для сводки теста

class TestErrorCollector(logging.Handler):
    """Пока включён тест режим, запоминает ошибки из лога для итоговой сводки."""
    def __init__(self):
        super().__init__(level=logging.ERROR)
        self.records: list = []
    def emit(self, record):
        if TEST_MODE_ON and len(self.records) < 50:
            try:
                self.records.append(f"{record.name}: {record.getMessage()}"[:300])
            except Exception:
                pass

test_error_collector = TestErrorCollector()
logging.getLogger().addHandler(test_error_collector)
MAINTENANCE_TEXT = (
    "🛠 <b>Технический перерыв</b>\n\n"
    "Бот временно недоступен: идут технические работы. Пожалуйста, загляните немного позже!"
)

async def can_bypass_maintenance(user_id: int) -> bool:
    if OWNER_ID:
        return user_id == OWNER_ID
    return await is_main_admin(user_id)  # если ADMIN_ID не задан, не запираем главных админов

class MaintenanceMiddleware(BaseMiddleware):
    def __init__(self):
        self.last_notice: Dict[int, float] = {}

    async def __call__(self, handler, event, data):
        if not MAINTENANCE_ON:
            return await handler(event, data)
        if isinstance(event, Message) and event.successful_payment:
            return await handler(event, data)   # оплата уже прошла: обязательно обработать
        user = data.get("event_from_user")
        # работает только для личных чатов: рабочий админ-чат и группы не затрагиваем
        chat = event.chat if isinstance(event, Message) else (event.message.chat if isinstance(event, CallbackQuery) and event.message else None)
        if chat is not None and chat.type != "private":
            return await handler(event, data)
        if user and await can_bypass_maintenance(user.id):
            return await handler(event, data)

        if isinstance(event, CallbackQuery):
            try:
                await event.answer("🛠 Технический перерыв. Бот временно недоступен, загляните позже.", show_alert=True)
            except Exception:
                pass
        elif isinstance(event, Message) and user:
            now = time.time()
            if now - self.last_notice.get(user.id, 0.0) > 60:   # не чаще раза в минуту
                self.last_notice[user.id] = now
                if len(self.last_notice) > 2000:
                    self.last_notice = {u: t for u, t in self.last_notice.items() if now - t < 60}
                try:
                    await event.answer(MAINTENANCE_TEXT, parse_mode="HTML")
                except Exception:
                    pass
        return  # хендлер не вызываем

_UNAME_CACHE: Dict[int, str] = {}

def telethon_primary_username(u) -> str:
    """Основной @username аккаунта Telethon. Если у человека обычный и коллекционный юзернейм,
    поле username бывает пустым, а имена лежат в списке usernames."""
    if getattr(u, "username", None):
        return u.username
    names = [x for x in (getattr(u, "usernames", None) or []) if getattr(x, "active", True) and getattr(x, "username", None)]
    if not names:
        return ""
    names.sort(key=lambda x: 0 if getattr(x, "editable", False) else 1)
    return names[0].username

class UsernameTrackerMiddleware(BaseMiddleware):
    """Запоминает @юзернеймы тех, кто пользуется ботом, чтобы админ мог вводить людей по @нику."""
    async def __call__(self, handler, event, data):
        u = data.get("event_from_user")
        if u and not u.is_bot:
            uname = (u.username or "").lower()
            if _UNAME_CACHE.get(u.id) != uname:
                spawn(_save_username(u.id, uname))
        return await handler(event, data)

async def _save_username(uid: int, uname: str):
    try:
        row = await _db_exec("UPDATE users SET username = %s WHERE user_id = %s RETURNING user_id", (uname or None, uid))
        if row:
            if len(_UNAME_CACHE) > 50000:
                _UNAME_CACHE.clear()
            _UNAME_CACHE[uid] = uname
    except Exception as e:
        logging.warning(f"Не удалось запомнить юзернейм {uid}: {e}")

# ---------------------------------------------------------------- сценарии: выход в меню, «Назад» и «Отмена»
from aiogram.methods import SendMessage as _SendMessage
from aiogram.fsm.storage.base import StorageKey as _StorageKey

_FLOW_EXCLUDE = ("BlStates:",)   # у них свои кнопки отмены или заказ нельзя «отменить» общей кнопкой
_FLOW_HIST = {}     # uid -> стек предыдущих состояний сценария
_FLOW_PROMPT = {}   # (uid, состояние) -> последний вопрос (текст, parse_mode), чтобы «Назад» его показал снова

def _is_flow_state(st) -> bool:
    return bool(st) and not str(st).startswith(_FLOW_EXCLUDE)

def _menu_texts() -> set:
    names = [BTN_QUESTION, BTN_RECRUIT,
             BTN_ADMIN_PANEL, BTN_REFRESH, BTN_SHOP]
    out = set()
    for n in names:
        out.update(btn_texts(n))
    return out

def _flow_kb(existing=None):
    rows = list(existing.inline_keyboard) if isinstance(existing, InlineKeyboardMarkup) else []
    texts = [str(getattr(b, "text", "") or "").lower() for r in rows for b in r]
    nav = []
    if not any("назад" in t for t in texts):          # свои «Назад» и «Отмена» у вопроса не дублируем
        nav.append(IB(text="🔙 Назад", callback_data="flow_back"))
    if not any("отмен" in t for t in texts):
        nav.append(IB(text="❌ Отмена", style="danger", callback_data="flow_cancel"))
    return InlineKeyboardMarkup(inline_keyboard=rows + ([nav] if nav else []))

class FlowMiddleware(BaseMiddleware):
    """Пока человек в сценарии: кнопка меню или команда выходят из сценария, а переходы между вопросами
    записываются, чтобы «Назад» знал, куда вернуться."""
    async def __call__(self, handler, event, data):
        st = data.get("state")
        user = data.get("event_from_user")
        if st is None or user is None:
            return await handler(event, data)
        chat = event.chat if isinstance(event, Message) else (event.message.chat if event.message else None)
        if chat is None or chat.type != "private":
            return await handler(event, data)
        uid = user.id
        if isinstance(event, CallbackQuery) and event.data in ("flow_back", "flow_cancel"):
            return await handler(event, data)
        if isinstance(event, Message) and event.text and (event.text in _menu_texts() or event.text.startswith("/")):
            if await st.get_state():
                await st.clear()
            _FLOW_HIST.pop(uid, None)
            return await handler(event, data)
        before = await st.get_state()
        res = await handler(event, data)
        after = await st.get_state()
        if before != after and _is_flow_state(before):
            if after is None:
                _FLOW_HIST.pop(uid, None)
            else:
                _FLOW_HIST.setdefault(uid, []).append(before)
        return res

class FlowButtonsMiddleware(BaseRequestMiddleware):
    """Вопросы в сценарии получают строку «Назад» и «Отмена». Свои кнопки (например «Пропустить») сохраняются."""
    async def __call__(self, make_request, bot, method):
        if isinstance(method, _SendMessage) and isinstance(method.chat_id, int) and method.chat_id > 0:
            try:
                key = _StorageKey(bot_id=bot.id, chat_id=method.chat_id, user_id=method.chat_id)
                st = await dp.storage.get_state(key)
            except Exception:
                st = None
            if _is_flow_state(st):
                if method.text:
                    _FLOW_PROMPT[(method.chat_id, st)] = (method.text, method.parse_mode)
                rm = method.reply_markup
                if rm is None or isinstance(rm, InlineKeyboardMarkup):
                    method = method.model_copy(update={"reply_markup": _flow_kb(rm)})
        return await make_request(bot, method)

@router.callback_query(F.data == "flow_cancel")
async def flow_cancel(cb: CallbackQuery, state: FSMContext):
    uid = cb.from_user.id
    await state.clear()
    _FLOW_HIST.pop(uid, None)
    try:
        await cb.message.edit_text("❌ Заявка отменена. Выберите нужный раздел в меню.", reply_markup=None)
    except Exception:
        pass
    await cb.message.answer("Меню:", reply_markup=await main_keyboard(uid))
    await cb.answer()

@router.callback_query(F.data == "flow_back")
async def flow_back(cb: CallbackQuery, state: FSMContext):
    uid = cb.from_user.id
    hist = _FLOW_HIST.get(uid) or []
    if not hist:
        return await flow_cancel(cb, state)
    prev = hist.pop()
    await state.set_state(prev)
    text, pm = _FLOW_PROMPT.get((uid, prev), (None, None))
    try:
        await cb.message.edit_reply_markup(reply_markup=None)
    except Exception:
        pass
    await cb.message.answer(text or "Вернулись к предыдущему вопросу. Отправьте ответ.", parse_mode=pm,
                            reply_markup=_flow_kb(None))
    await cb.answer()

dp.message.middleware(UsernameTrackerMiddleware())
dp.callback_query.middleware(UsernameTrackerMiddleware())
dp.message.middleware(MaintenanceMiddleware())
dp.callback_query.middleware(MaintenanceMiddleware())
dp.message.middleware(ThrottlingMiddleware(limit=0.6))
dp.callback_query.middleware(ThrottlingMiddleware(limit=0.6))
dp.message.middleware(FlowMiddleware())
dp.callback_query.middleware(FlowMiddleware())
bot.session.middleware(FlowButtonsMiddleware())
dp.include_router(router)

# ----------------------------------------------------------------------
# БАЗА ДАННЫХ
# ----------------------------------------------------------------------
def _make_db_pool():
    # connect_timeout: без него недоступная база держит запрос по 10 минут (так было в логах), с ним ответ придёт за 5 секунд
    if DATABASE_URL:
        return psycopg2.pool.ThreadedConnectionPool(minconn=2, maxconn=20, dsn=DATABASE_URL, sslmode=DB_SSLMODE, connect_timeout=5)
    return psycopg2.pool.ThreadedConnectionPool(minconn=2, maxconn=20, host=DB_HOST, port=DB_PORT, dbname=DB_NAME,
                                                user=DB_USER, password=DB_PASSWORD, sslmode=DB_SSLMODE, connect_timeout=5)

# При старте база может быть временно недоступна: пробуем до 5 минут, а не падаем сразу
for _attempt in range(30):
    try:
        db_pool = _make_db_pool()
        break
    except psycopg2.OperationalError as _e:
        logging.warning(f"База данных недоступна при старте (попытка {_attempt + 1}/30): {str(_e).splitlines()[0][:150]}")
        if _attempt == 29:
            raise
        time.sleep(10)

@contextmanager
def get_db():
    conn = db_pool.getconn()
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        db_pool.putconn(conn)

def _init_db_sync():
    with get_db() as conn:
        with conn.cursor() as cursor:
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS user_notes (
                    id SERIAL PRIMARY KEY,
                    user_id BIGINT,
                    note TEXT,
                    author_name TEXT,
                    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
                );
                CREATE TABLE IF NOT EXISTS users (
                    user_id BIGINT PRIMARY KEY
                );
                ALTER TABLE users ADD COLUMN IF NOT EXISTS username TEXT;
                CREATE TABLE IF NOT EXISTS tickets (
                    ticket_id SERIAL PRIMARY KEY,
                    user_id BIGINT,
                    admin_id BIGINT DEFAULT NULL,
                    status TEXT DEFAULT 'pending',
                    category TEXT DEFAULT 'general',
                    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
                    updated_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
                    last_actor TEXT DEFAULT 'user',
                    reminded_unassigned BOOLEAN DEFAULT FALSE,
                    reminded_idle BOOLEAN DEFAULT FALSE,
                    last_idle_remind TIMESTAMP WITH TIME ZONE DEFAULT NULL,
                    last_unassigned_remind TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
                    card_text TEXT DEFAULT NULL
                );
                CREATE TABLE IF NOT EXISTS message_map (
                    group_message_id BIGINT PRIMARY KEY,
                    user_id BIGINT,
                    ticket_id INTEGER
                );
                CREATE TABLE IF NOT EXISTS banned_users (
                    user_id BIGINT PRIMARY KEY,
                    reason TEXT
                );
                CREATE TABLE IF NOT EXISTS pending_rejections (
                    prompt_message_id BIGINT PRIMARY KEY,
                    ticket_id INTEGER,
                    card_message_id BIGINT,
                    card_text TEXT DEFAULT NULL
                );
                CREATE TABLE IF NOT EXISTS settings (
                    key TEXT PRIMARY KEY,
                    value TEXT
                );
                CREATE TABLE IF NOT EXISTS ratings (
                    ticket_id INTEGER PRIMARY KEY,
                    user_id BIGINT,
                    admin_id BIGINT,
                    score INTEGER,
                    review TEXT
                );
                ALTER TABLE ratings ADD COLUMN IF NOT EXISTS review_at TIMESTAMP WITH TIME ZONE;
                CREATE TABLE IF NOT EXISTS complaint_targets (
                    id SERIAL PRIMARY KEY,
                    ticket_id INTEGER,
                    reporter_id BIGINT,
                    tkey TEXT,
                    nick TEXT,
                    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
                );
                CREATE INDEX IF NOT EXISTS complaint_targets_tkey_idx ON complaint_targets (tkey);
                CREATE TABLE IF NOT EXISTS app_history (
                    id SERIAL PRIMARY KEY,
                    user_id BIGINT NOT NULL,
                    kind TEXT NOT NULL,
                    msg_id BIGINT,
                    round INT DEFAULT 0,
                    username TEXT,
                    full_name TEXT,
                    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
                );
                ALTER TABLE app_history ADD COLUMN IF NOT EXISTS decided BOOLEAN DEFAULT FALSE;
                ALTER TABLE app_history ADD COLUMN IF NOT EXISTS result TEXT;
                ALTER TABLE app_history ADD COLUMN IF NOT EXISTS roblox_id BIGINT;
                CREATE TABLE IF NOT EXISTS team_events (
                    id SERIAL PRIMARY KEY,
                    ts TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
                    chat_id BIGINT,
                    user_id BIGINT,
                    old_status TEXT,
                    new_status TEXT,
                    actor_id BIGINT,
                    actor_name TEXT
                );
                CREATE INDEX IF NOT EXISTS team_events_idx ON team_events (chat_id, user_id);
                CREATE TABLE IF NOT EXISTS team_joins (
                    id SERIAL PRIMARY KEY,
                    ts TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
                    owner_id BIGINT,
                    user_id BIGINT,
                    kind TEXT,
                    username TEXT,
                    full_name TEXT,
                    result TEXT
                );
                CREATE INDEX IF NOT EXISTS app_history_user_idx ON app_history (user_id, kind);
                CREATE TABLE IF NOT EXISTS team_links (
                    link TEXT PRIMARY KEY,
                    user_id BIGINT NOT NULL,
                    kind TEXT,
                    chat_id BIGINT,
                    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
                );
                CREATE TABLE IF NOT EXISTS app_msgs (
                    msg_id BIGINT PRIMARY KEY,
                    card_id BIGINT NOT NULL,
                    user_id BIGINT NOT NULL,
                    kind TEXT
                );
                ALTER TABLE app_msgs ADD COLUMN IF NOT EXISTS role TEXT;
                CREATE TABLE IF NOT EXISTS recruit_subs (
                    user_id BIGINT NOT NULL,
                    kind TEXT NOT NULL,
                    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
                    PRIMARY KEY (user_id, kind)
                );
                CREATE TABLE IF NOT EXISTS faq_votes (
                    voter TEXT NOT NULL,
                    q TEXT NOT NULL,
                    v SMALLINT NOT NULL,
                    ts TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
                    PRIMARY KEY (voter, q)
                );
                CREATE TABLE IF NOT EXISTS publisher_nicks (
                    id BIGSERIAL PRIMARY KEY,
                    user_id BIGINT NOT NULL,
                    nick TEXT NOT NULL,
                    nick_lower TEXT NOT NULL,
                    rbx_id BIGINT,
                    last_used TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
                    UNIQUE (user_id, nick_lower)
                );
                CREATE TABLE IF NOT EXISTS post_log (
                    id BIGSERIAL PRIMARY KEY,
                    kind TEXT NOT NULL,
                    user_id BIGINT NOT NULL,
                    group_msg_id BIGINT NOT NULL,
                    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
                );
                CREATE INDEX IF NOT EXISTS post_log_kind_ts_idx ON post_log (kind, created_at);
                CREATE TABLE IF NOT EXISTS rich_photos (
                    name TEXT PRIMARY KEY,
                    file_id TEXT NOT NULL,
                    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
                );
                CREATE TABLE IF NOT EXISTS channel_stats (
                    day DATE PRIMARY KEY,
                    subs INTEGER NOT NULL
                );
                CREATE TABLE IF NOT EXISTS ticket_messages (
                    id BIGSERIAL PRIMARY KEY,
                    ticket_id INTEGER NOT NULL,
                    sender TEXT NOT NULL,
                    sender_id BIGINT,
                    text TEXT DEFAULT '',
                    media TEXT DEFAULT '',
                    via TEXT DEFAULT 'bot',
                    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
                );
                CREATE INDEX IF NOT EXISTS ticket_messages_tid_idx ON ticket_messages (ticket_id, id);
                CREATE TABLE IF NOT EXISTS admin_log (
                    id BIGSERIAL PRIMARY KEY,
                    ts TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
                    actor_id BIGINT,
                    action TEXT NOT NULL,
                    target TEXT DEFAULT '',
                    details TEXT DEFAULT ''
                );
                CREATE INDEX IF NOT EXISTS admin_log_ts_idx ON admin_log (ts DESC);
                CREATE TABLE IF NOT EXISTS main_admins (
                    admin_id BIGINT PRIMARY KEY
                );
                CREATE TABLE IF NOT EXISTS admin_agents (
                    admin_id BIGINT PRIMARY KEY,
                    agent_number INTEGER UNIQUE
                );
                CREATE TABLE IF NOT EXISTS secret_publishers (
                    user_id BIGINT PRIMARY KEY
                );
                CREATE TABLE IF NOT EXISTS recruiters (
                    user_id BIGINT PRIMARY KEY
                );
                CREATE TABLE IF NOT EXISTS testers (
                    user_id BIGINT PRIMARY KEY
                );
                CREATE TABLE IF NOT EXISTS secret_channels (
                    user_id BIGINT PRIMARY KEY,
                    channel_id TEXT
                );
                CREATE TABLE IF NOT EXISTS secret_types (
                    name TEXT PRIMARY KEY,
                    declined TEXT
                );
                CREATE TABLE IF NOT EXISTS special_secret_types (
                    name TEXT PRIMARY KEY
                );
                CREATE TABLE IF NOT EXISTS secret_posts (
                    id SERIAL PRIMARY KEY,
                    user_id BIGINT,
                    channel_id TEXT,
                    message_id BIGINT,
                    secret_type TEXT,
                    base_text TEXT,
                    is_expired BOOLEAN DEFAULT FALSE,
                    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
                );
                -- ТАБЛИЦЫ ДЛЯ САБОТЕРА
                CREATE TABLE IF NOT EXISTS saboteur_posts (
                    id SERIAL PRIMARY KEY,
                    channel_id TEXT,
                    message_id BIGINT,
                    is_active BOOLEAN DEFAULT TRUE,
                    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
                );
                CREATE TABLE IF NOT EXISTS saboteur_servers (
                    id SERIAL PRIMARY KEY,
                    post_id INTEGER REFERENCES saboteur_posts(id) ON DELETE CASCADE,
                    user_id BIGINT,
                    roblox_nick TEXT,
                    tg_user TEXT,
                    link TEXT,
                    search_method TEXT,
                    accepts_friends TEXT,
                    is_active BOOLEAN DEFAULT TRUE,
                    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
                );
                CREATE TABLE IF NOT EXISTS farm_posts (
                    id SERIAL PRIMARY KEY,
                    channel_id TEXT,
                    message_id BIGINT DEFAULT 0,
                    is_active BOOLEAN DEFAULT TRUE,
                    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
                );
                CREATE TABLE IF NOT EXISTS farm_servers (
                    id SERIAL PRIMARY KEY,
                    post_id INTEGER REFERENCES farm_posts(id) ON DELETE CASCADE,
                    user_id BIGINT,
                    roblox_nick TEXT,
                    tg_user TEXT,
                    sections_count INTEGER,
                    link TEXT,
                    is_active BOOLEAN DEFAULT TRUE,
                    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
                );
                ALTER TABLE farm_servers ADD COLUMN IF NOT EXISTS accepts_friends TEXT DEFAULT 'Не принимает';
                ALTER TABLE farm_servers ADD COLUMN IF NOT EXISTS effects_allowed BOOLEAN DEFAULT FALSE;
                CREATE TABLE IF NOT EXISTS prelink_users (
                    user_id BIGINT PRIMARY KEY,
                    added_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
                );
                ALTER TABLE prelink_users ADD COLUMN IF NOT EXISTS expires_at TIMESTAMP WITH TIME ZONE;
                ALTER TABLE secret_posts ADD COLUMN IF NOT EXISTS link TEXT;
                ALTER TABLE saboteur_servers ADD COLUMN IF NOT EXISTS ended_at TIMESTAMP WITH TIME ZONE;
                ALTER TABLE farm_servers ADD COLUMN IF NOT EXISTS ended_at TIMESTAMP WITH TIME ZONE;
                CREATE TABLE IF NOT EXISTS prelink_msgs (
                    id SERIAL PRIMARY KEY,
                    kind TEXT NOT NULL,
                    rec_id BIGINT NOT NULL,
                    user_id BIGINT NOT NULL,
                    message_id BIGINT NOT NULL,
                    has_photo BOOLEAN DEFAULT FALSE,
                    label TEXT,
                    text TEXT,
                    closed BOOLEAN DEFAULT FALSE
                );
                ALTER TABLE prelink_msgs ADD COLUMN IF NOT EXISTS link TEXT;
                CREATE INDEX IF NOT EXISTS prelink_msgs_rec ON prelink_msgs (kind, rec_id);
                ALTER TABLE prelink_users ADD COLUMN IF NOT EXISTS is_test BOOLEAN DEFAULT FALSE;
                ALTER TABLE prelink_users ADD COLUMN IF NOT EXISTS renew_reminded_for TIMESTAMP WITH TIME ZONE;
                CREATE TABLE IF NOT EXISTS mutator_badges (
                    id SERIAL PRIMARY KEY,
                    user_id BIGINT,
                    channel_id TEXT,
                    message_id BIGINT,
                    link TEXT,
                    is_expired BOOLEAN DEFAULT FALSE,
                    attempts INTEGER DEFAULT 0,
                    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
                );
                CREATE TABLE IF NOT EXISTS shop_services (
                    id SERIAL PRIMARY KEY,
                    title TEXT NOT NULL,
                    description TEXT DEFAULT '',
                    kind TEXT DEFAULT 'custom',
                    is_active BOOLEAN DEFAULT TRUE,
                    sort INTEGER DEFAULT 0,
                    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
                );
                CREATE TABLE IF NOT EXISTS shop_tariffs (
                    id SERIAL PRIMARY KEY,
                    service_id INTEGER REFERENCES shop_services(id) ON DELETE CASCADE,
                    label TEXT NOT NULL,
                    stars INTEGER NOT NULL,
                    days INTEGER,
                    is_active BOOLEAN DEFAULT TRUE,
                    sort INTEGER DEFAULT 0
                );
                CREATE TABLE IF NOT EXISTS shop_payments (
                    id SERIAL PRIMARY KEY,
                    user_id BIGINT,
                    service_id INTEGER,
                    tariff_id INTEGER,
                    service_title TEXT,
                    tariff_label TEXT,
                    stars INTEGER,
                    charge_id TEXT UNIQUE,
                    status TEXT DEFAULT 'paid',
                    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
                );
                CREATE TABLE IF NOT EXISTS shop_promos (
                    id SERIAL PRIMARY KEY,
                    code TEXT UNIQUE NOT NULL,
                    percent INTEGER NOT NULL,
                    service_id INTEGER REFERENCES shop_services(id) ON DELETE CASCADE,
                    expires_at TIMESTAMP WITH TIME ZONE,
                    max_uses INTEGER,
                    uses INTEGER DEFAULT 0,
                    is_active BOOLEAN DEFAULT TRUE,
                    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
                );
                CREATE TABLE IF NOT EXISTS shop_promo_users (
                    promo_id INTEGER REFERENCES shop_promos(id) ON DELETE CASCADE,
                    user_id BIGINT,
                    activated_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
                    used_at TIMESTAMP WITH TIME ZONE,
                    PRIMARY KEY (promo_id, user_id)
                );
                CREATE TABLE IF NOT EXISTS shop_promo_cooldowns (
                    promo_id INTEGER REFERENCES shop_promos(id) ON DELETE CASCADE,
                    user_id BIGINT,
                    until TIMESTAMP WITH TIME ZONE NOT NULL,
                    PRIMARY KEY (promo_id, user_id)
                );
                CREATE TABLE IF NOT EXISTS applications_pending (
                    user_id BIGINT,
                    kind TEXT,
                    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
                    PRIMARY KEY (user_id, kind)
                );
                CREATE TABLE IF NOT EXISTS secret_apply_attempts (
                    user_id BIGINT,
                    epoch INTEGER,
                    cnt INTEGER DEFAULT 0,
                    PRIMARY KEY (user_id, epoch)
                );
                CREATE TABLE IF NOT EXISTS researcher_badges (
                    id SERIAL PRIMARY KEY,
                    user_id BIGINT,
                    channel_id TEXT,
                    message_id BIGINT,
                    link TEXT,
                    is_closed BOOLEAN DEFAULT FALSE,
                    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
                );
            """)

            cursor.execute("""
                ALTER TABLE shop_services ADD COLUMN IF NOT EXISTS addon_enabled BOOLEAN DEFAULT FALSE;
                ALTER TABLE shop_services ADD COLUMN IF NOT EXISTS addon_title TEXT DEFAULT '';
                ALTER TABLE shop_services ADD COLUMN IF NOT EXISTS addon_question TEXT DEFAULT '';
                ALTER TABLE shop_services ADD COLUMN IF NOT EXISTS addon_stars INTEGER DEFAULT 0;
                ALTER TABLE shop_payments ADD COLUMN IF NOT EXISTS addon_title TEXT;
                ALTER TABLE shop_payments ADD COLUMN IF NOT EXISTS addon_stars INTEGER DEFAULT 0;
                ALTER TABLE shop_payments ADD COLUMN IF NOT EXISTS promo_code TEXT;
                ALTER TABLE shop_payments ADD COLUMN IF NOT EXISTS discount_pct INTEGER DEFAULT 0;
                ALTER TABLE shop_payments ADD COLUMN IF NOT EXISTS kind TEXT;
                ALTER TABLE shop_payments ADD COLUMN IF NOT EXISTS grant_days INTEGER;
                CREATE TABLE IF NOT EXISTS shop_blremove_orders (
                    id SERIAL PRIMARY KEY,
                    charge_id TEXT UNIQUE,
                    user_id BIGINT NOT NULL,
                    attempts INTEGER DEFAULT 0,
                    status TEXT DEFAULT 'waiting',
                    nick TEXT,
                    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
                );
                ALTER TABLE shop_promos ADD COLUMN IF NOT EXISTS for_user BIGINT;
                ALTER TABLE shop_promos ADD COLUMN IF NOT EXISTS tariff_id INTEGER REFERENCES shop_tariffs(id) ON DELETE CASCADE;
                ALTER TABLE shop_promo_users ADD COLUMN IF NOT EXISTS reminders INTEGER DEFAULT 0;
                ALTER TABLE secret_posts ADD COLUMN IF NOT EXISTS photo_id TEXT;
                ALTER TABLE secret_posts ADD COLUMN IF NOT EXISTS publish_due TIMESTAMP WITH TIME ZONE;
                ALTER TABLE saboteur_posts ADD COLUMN IF NOT EXISTS publish_due TIMESTAMP WITH TIME ZONE;
                ALTER TABLE farm_posts ADD COLUMN IF NOT EXISTS publish_due TIMESTAMP WITH TIME ZONE;
                CREATE TABLE IF NOT EXISTS referrals (
                    invitee_id BIGINT PRIMARY KEY,
                    referrer_id BIGINT NOT NULL,
                    status TEXT DEFAULT 'pending',
                    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
                    subscribed_at TIMESTAMP WITH TIME ZONE,
                    confirmed_at TIMESTAMP WITH TIME ZONE,
                    checked_at TIMESTAMP WITH TIME ZONE
                );
                CREATE INDEX IF NOT EXISTS referrals_referrer_idx ON referrals (referrer_id, status);
                CREATE TABLE IF NOT EXISTS ref_users (
                    user_id BIGINT PRIMARY KEY,
                    rewards INTEGER DEFAULT 0
                );
                CREATE TABLE IF NOT EXISTS delayed_publishes (
                    token TEXT PRIMARY KEY,
                    kind TEXT,
                    user_id BIGINT,
                    user_name TEXT,
                    user_username TEXT,
                    data TEXT,
                    run_at TIMESTAMP WITH TIME ZONE,
                    chat_id BIGINT,
                    msg_id BIGINT,
                    status TEXT DEFAULT 'pending'
                );
                ALTER TABLE tickets ADD COLUMN IF NOT EXISTS category TEXT DEFAULT 'general';
                ALTER TABLE tickets ADD COLUMN IF NOT EXISTS created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP;
                ALTER TABLE tickets ADD COLUMN IF NOT EXISTS updated_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP;
                ALTER TABLE tickets ADD COLUMN IF NOT EXISTS last_actor TEXT DEFAULT 'user';
                ALTER TABLE tickets ADD COLUMN IF NOT EXISTS reminded_unassigned BOOLEAN DEFAULT FALSE;
                ALTER TABLE tickets ADD COLUMN IF NOT EXISTS reminded_idle BOOLEAN DEFAULT FALSE;
                ALTER TABLE tickets ADD COLUMN IF NOT EXISTS last_idle_remind TIMESTAMP WITH TIME ZONE DEFAULT NULL;
                ALTER TABLE tickets ADD COLUMN IF NOT EXISTS last_unassigned_remind TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP;
                ALTER TABLE tickets ADD COLUMN IF NOT EXISTS card_text TEXT DEFAULT NULL;
                ALTER TABLE tickets ADD COLUMN IF NOT EXISTS card_msg_id BIGINT DEFAULT NULL;
                ALTER TABLE tickets ADD COLUMN IF NOT EXISTS nopost BOOLEAN DEFAULT FALSE;
                ALTER TABLE tickets ADD COLUMN IF NOT EXISTS card_kind TEXT DEFAULT NULL;
                ALTER TABLE tickets ADD COLUMN IF NOT EXISTS link_msg_id BIGINT DEFAULT NULL;
                ALTER TABLE tickets ADD COLUMN IF NOT EXISTS user_close_offered BOOLEAN DEFAULT FALSE;
                ALTER TABLE pending_rejections ADD COLUMN IF NOT EXISTS card_message_id BIGINT;
                ALTER TABLE pending_rejections ADD COLUMN IF NOT EXISTS card_text TEXT DEFAULT NULL;
            """)

            if OWNER_ID:
                cursor.execute(
                    "INSERT INTO main_admins (admin_id) VALUES (%s) ON CONFLICT (admin_id) DO NOTHING",
                    (OWNER_ID,)
                )
                cursor.execute(
                    "INSERT INTO admin_agents (admin_id, agent_number) VALUES (%s, 1) ON CONFLICT (admin_id) DO NOTHING",
                    (OWNER_ID,)
                )

            cursor.execute("""
                DELETE FROM ratings 
                WHERE user_id IN (SELECT admin_id FROM main_admins)
                   OR user_id IN (SELECT admin_id FROM admin_agents)
                   OR user_id = %s
            """, (OWNER_ID,))

            cursor.execute("DELETE FROM secret_types WHERE name = 'Тропы'")

            cursor.execute("INSERT INTO settings (key, value) VALUES ('shop_channel_url', 'https://t.me/priceToHSecretss') ON CONFLICT (key) DO NOTHING")
            # один раз: убираем прежние платные услуги (предссылки и вынос из ЧС), новые владелец добавляет сам.
            # История оплат (shop_payments) остаётся: в ней названия записаны текстом.
            cursor.execute("SELECT 1 FROM settings WHERE key = 'shop_cleared_brookhaven'")
            if not cursor.fetchone():
                cursor.execute("DELETE FROM shop_services WHERE kind IN ('prelinks', 'bl_remove')")
                cursor.execute("INSERT INTO settings (key, value) VALUES ('shop_cleared_brookhaven', 'true') ON CONFLICT (key) DO NOTHING")

    logging.info("База данных успешно инициализирована.")

_init_db_sync()

async def setup_bot_commands(bot: Bot):
    try:
        default_commands = [
            BotCommand(command="start", description="🔄 Главное меню поддержки"),
        ]
        await bot.set_my_commands(default_commands, scope=BotCommandScopeAllPrivateChats())

        admin_commands = [
            BotCommand(command="note", description="📌 Добавить заметку игроку (Reply)"),
            BotCommand(command="ban", description="🔨 Заблокировать игрока"),
            BotCommand(command="unban", description="🔓 Разблокировать игрока"),
            BotCommand(command="news", description="📢 Рассылка новости всем (Гл. Админ)"),
            BotCommand(command="team", description="👥 Принятые по наборам и кто в группе"),
            BotCommand(command="pending", description="⏳ Анкеты без решения"),
            BotCommand(command="joins", description="🚪 Журнал входов по ссылкам"),
        ]
        # в обычных группах подсказок команд быть не должно: только в чате поддержки
        try:
            await bot.delete_my_commands(scope=BotCommandScopeAllGroupChats())
        except Exception as _e:
            logging.warning(f"Не удалось убрать подсказки в группах: {_e}")
        await bot.set_my_commands(admin_commands, scope=BotCommandScopeChat(chat_id=ADMIN_CHAT_ID))
        logging.info("Подсказки команд Telegram успешно зарегистрированы.")
    except Exception as e:
        logging.warning(f"Ошибка настройки подсказок команд: {e}")

# Кэш ролей: проверки роли идут почти в каждом обработчике, а база удалённая. Пока ответ свежий (30 с),
# в БД не ходим. При смене ролей кэш сбрасывается сразу (invalidate_roles), так что изменения видны мгновенно.
_ROLE_CACHE: Dict[tuple, tuple] = {}
_ROLE_TTL = 30

def invalidate_roles():
    _ROLE_CACHE.clear()

def _role_get(role: str, uid: int):
    hit = _ROLE_CACHE.get((role, uid))
    if hit and hit[1] > time.monotonic():
        return hit[0]
    return None

def _role_put(role: str, uid: int, val: bool, ttl: float = _ROLE_TTL):
    if len(_ROLE_CACHE) > 20000:
        _ROLE_CACHE.clear()
    _ROLE_CACHE[(role, uid)] = (val, time.monotonic() + ttl)

async def _role_in_table(role: str, sql: str, user_id: int) -> bool:
    hit = _role_get(role, user_id)
    if hit is not None:
        return hit
    try:
        val = bool(await _db_one(sql, (user_id,)))
    except Exception:
        return False   # сбой БД не кэшируем
    _role_put(role, user_id, val)
    return val

async def is_main_admin(user_id: int) -> bool:
    if OWNER_ID and user_id == OWNER_ID:
        return True
    return await _role_in_table("adm", "SELECT 1 FROM main_admins WHERE admin_id = %s", user_id)

async def is_recruiter(user_id: int) -> bool:
    return await _role_in_table("rec", "SELECT 1 FROM recruiters WHERE user_id = %s", user_id)

async def is_tester(user_id: int) -> bool:
    return await _role_in_table("tst", "SELECT 1 FROM testers WHERE user_id = %s", user_id)

async def can_use_tests(user_id: int) -> bool:
    """Тестовые команды (/htmltest в личке): главные админы и тестеры."""
    return await is_main_admin(user_id) or await is_tester(user_id)

async def can_decide_application(user_id: int) -> bool:
    """Кто решает анкеты наборов: ответственные по наборам. Пока список пуст, как раньше: главные админы и стафф."""
    hit = _role_get("anyrec", 0)
    if hit is None:
        try:
            hit = bool(await _db_one("SELECT 1 FROM recruiters LIMIT 1"))
            _role_put("anyrec", 0, hit)
        except Exception:
            hit = False
    if hit:
        return await is_recruiter(user_id)
    return await is_main_admin(user_id) or await is_support_member(user_id)

async def is_support_member(user_id: int) -> bool:
    if await is_main_admin(user_id):
        return True
    hit = _role_get("sup", user_id)
    if hit is not None:
        return hit
    try:
        member = await bot.get_chat_member(chat_id=ADMIN_CHAT_ID, user_id=user_id)
    except Exception as e:
        logging.error(f"Ошибка проверки статуса участника {user_id}: {e}")
        return False
    val = member.status in ["creator", "administrator", "member", "restricted"]
    _role_put("sup", user_id, val, ttl=300 if val else 60)   # вопрос к Telegram дорогой: помним дольше
    return val

async def get_or_create_agent_number(admin_id: int) -> int:
    if OWNER_ID and admin_id == OWNER_ID:
        return 1

    def _query():
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT agent_number FROM admin_agents WHERE admin_id = %s", (admin_id,))
                row = cur.fetchone()
                if row:
                    return row[0]
                
                cur.execute("SELECT COALESCE(MAX(agent_number), 1) + 1 FROM admin_agents")
                next_number = cur.fetchone()[0]
                cur.execute(
                    "INSERT INTO admin_agents (admin_id, agent_number) VALUES (%s, %s) ON CONFLICT (admin_id) DO NOTHING RETURNING agent_number",
                    (admin_id, next_number)
                )
                res = cur.fetchone()
                return res[0] if res else next_number

    return await asyncio.to_thread(_query)

async def get_user_notes(user_id: int) -> list:
    def _query():
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT id, note, author_name FROM user_notes WHERE user_id = %s ORDER BY id ASC", (user_id,))
                return cur.fetchall()
    try:
        return await asyncio.to_thread(_query)
    except Exception:
        return []

async def add_user_note(user_id: int, note: str, author_name: str) -> int:
    def _query():
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    INSERT INTO user_notes (user_id, note, author_name, created_at)
                    VALUES (%s, %s, %s, CURRENT_TIMESTAMP)
                    RETURNING id
                """, (user_id, note, author_name))
                return cur.fetchone()[0]
    return await asyncio.to_thread(_query)

async def delete_user_note_by_id(note_id: int, user_id: int) -> bool:
    def _query():
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute("DELETE FROM user_notes WHERE id = %s AND user_id = %s RETURNING id", (note_id, user_id))
                return cur.fetchone() is not None
    return await asyncio.to_thread(_query)

async def get_setting(key: str, default: str = "") -> str:
    val = await _get_setting_raw(key, default)
    # Шаблоны помечаются: автозамена эмодзи их не трогает (в Telethon и в Bot API маркеры убираются)
    return NT(val) if isinstance(key, str) and key.startswith("template_") else val

# Настройки читаем из памяти: вся таблица settings подгружается одним запросом раз в 30 с, а при записи
# через set_setting значение сразу обновляется и в базе, и в памяти.
_SETTINGS: Dict[str, Any] = {}
_SETTINGS_AT = 0.0
_SETTINGS_TTL = 30
_SETTINGS_LOCK = asyncio.Lock()

async def _settings_all() -> Dict[str, Any]:
    global _SETTINGS, _SETTINGS_AT
    if _SETTINGS_AT and time.monotonic() - _SETTINGS_AT < _SETTINGS_TTL:
        return _SETTINGS
    async with _SETTINGS_LOCK:
        if _SETTINGS_AT and time.monotonic() - _SETTINGS_AT < _SETTINGS_TTL:
            return _SETTINGS
        rows = await _db_all("SELECT key, value FROM settings")
        _SETTINGS = {k: v for k, v in rows}
        _SETTINGS_AT = time.monotonic()
    return _SETTINGS

async def _get_setting_raw(key: str, default: str = "") -> str:
    try:
        d = await _settings_all()
    except Exception:
        d = _SETTINGS   # база недоступна: берём то, что помним
        if not d:
            return default
    return d[key] if key in d else default

async def set_setting(key: str, value: str):
    def _query():
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO settings (key, value) VALUES (%s, %s) "
                    "ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
                    (key, value)
                )
    await asyncio.to_thread(_query)
    _SETTINGS[key] = value   # в памяти сразу новое значение

# ----------------------------------------------------------------------
# ЖУРНАЛ ДЕЙСТВИЙ КОМАНДЫ (виден главным админам в личном кабинете на сайте)
# ----------------------------------------------------------------------
# действие -> (подпись, группа для фильтра на сайте)
ALOG_INFO = {
    "ticket_take": ("Взял обращение в работу", "tickets"),
    "ticket_close": ("Закрыл обращение", "tickets"),
    "ticket_reject": ("Отклонил обращение", "tickets"),
    "ban": ("Заблокировал игрока", "people"),
    "unban": ("Разблокировал игрока", "people"),
    "helper_accept": ("Принял заявку в хелперы", "people"),
    "helper_reject": ("Отклонил заявку в хелперы", "people"),
    "secret_accept": ("Принял заявку в искатели", "people"),
    "secret_reject": ("Отклонил заявку в искатели", "people"),
    "pub_add": ("Выдал доступ публикатора", "people"),
    "pub_del": ("Забрал доступ публикатора", "people"),
    "admin_add": ("Назначил главного админа", "people"),
    "admin_del": ("Снял главного админа", "people"),
    "recruit_helper": ("Набор в хелперы", "settings"),
    "recruit_secret": ("Набор в искатели секреток", "settings"),
    "friend_toggle": ("Добавление в друзья", "settings"),
    "maintenance": ("Технический перерыв", "settings"),
    "testmode": ("Тест-режим", "settings"),
    "publish_pause": ("Публикации в канал", "settings"),
    "ticket_reply_web": ("Ответил игроку с сайта", "tickets"),
    "toh_update": ("Tower of Hell обновился", "system"),
    "welcome_edit": ("Изменил приветствие бота", "settings"),
    "toh_watch": ("Слежение за обновлением игры", "settings"),
    "event": ("Оформление сайта", "settings"),
    "rich": ("Богатый формат постов", "settings"),
    "incident": ("Сбой бота", "system"),
    "restart": ("Запуск бота", "system"),
}
ALOG_KEEP_DAYS = 180

async def alog(actor_id, action: str, target="", details=""):
    """Записывает действие в журнал. Никогда не бросает исключений: сбой журнала не должен ломать само действие."""
    try:
        await _db_exec(
            "INSERT INTO admin_log (actor_id, action, target, details) VALUES (%s, %s, %s, %s)",
            (int(actor_id) if actor_id else None, str(action)[:40], str(target)[:60], str(details)[:300])
        )
    except Exception as e:
        logging.warning(f"Журнал действий: не удалось записать {action}: {e}")

# ----------------------------------------------------------------------
# УВЕДОМЛЕНИЕ ОБ ОТКРЫТИИ НАБОРА (подписка с сайта или из бота)
# ----------------------------------------------------------------------
# вид набора -> (ключ настройки, название, ссылка на анкету)
RECRUIT_KINDS = {
    "actor": ("actor_recruitment", "Набор на актёров", "go_actor"),
    "operator": ("operator_recruitment", "Набор на операторов", "go_operator"),
    "host": ("host_recruitment", "Набор на ведущих", "go_host"),
    "creative": ("creative_recruitment", "Набор: творческая личность", "go_creative"),
}
RECRUIT_NOTIFY_KEYS = {"notify_actors": "actor", "notify_operators": "operator", "notify_hosts": "host", "notify_creative": "creative"}

async def recruit_sub_has(uid: int, kind: str) -> bool:
    try:
        return bool(await _db_one("SELECT 1 FROM recruit_subs WHERE user_id = %s AND kind = %s", (uid, kind)))
    except Exception as e:
        logging.warning(f"Подписка на набор: не удалось прочитать {uid}: {e}")
        return False

async def recruit_sub_set(uid: int, kind: str, on: bool):
    if kind not in RECRUIT_KINDS:
        return
    if on:
        await _db_exec("INSERT INTO recruit_subs (user_id, kind) VALUES (%s, %s) ON CONFLICT (user_id, kind) DO NOTHING", (uid, kind))
    else:
        await _db_exec("DELETE FROM recruit_subs WHERE user_id = %s AND kind = %s", (uid, kind))

async def recruit_sub_count(kind: str) -> int:
    try:
        r = await _db_one("SELECT COUNT(*) FROM recruit_subs WHERE kind = %s", (kind,))
        return int(r[0]) if r else 0
    except Exception:
        return 0

def _recruit_closed_text(kind: str, subscribed: bool) -> str:
    base = f"{ICON_WARN} {RECRUIT_KINDS[kind][1]} в данный момент закрыт."
    if subscribed:
        base += "\n\n🔔 Я напишу вам, как только набор откроется (один раз)."
    return base

async def _recruit_closed_kb(uid: int, kind: str):
    has = await recruit_sub_has(uid, kind)
    return InlineKeyboardMarkup(inline_keyboard=[[
        IB(text="🔕 Не уведомлять" if has else "🔔 Сообщить, когда откроется",
           callback_data=f"rsub_{'off' if has else 'on'}_{kind}")
    ]])


async def register_user(user_id: int):
    def _query():
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute("INSERT INTO users (user_id) VALUES (%s) ON CONFLICT (user_id) DO NOTHING", (user_id,))
    try:
        await asyncio.to_thread(_query)
    except Exception as e:
        logging.error(f"Ошибка регистрации пользователя: {e}")

async def get_all_users_count() -> int:
    def _query():
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT COUNT(*) FROM users")
                return cur.fetchone()[0]
    try:
        return await asyncio.to_thread(_query)
    except Exception:
        return 0

async def get_tickets_stats(since=None):
    """(всего, закрыто, отклонено, средняя оценка). since — только за период; None — за всё время."""
    def _query():
        with get_db() as conn:
            with conn.cursor() as cur:
                ps = (since,) if since else ()
                cw = " AND updated_at >= %s" if since else ""
                if since:
                    cur.execute("SELECT COUNT(*) FROM tickets WHERE created_at >= %s", ps)
                else:
                    cur.execute("SELECT COUNT(*) FROM tickets")
                total = cur.fetchone()[0]
                cur.execute("SELECT COUNT(*) FROM tickets WHERE status = 'closed'" + cw, ps)
                closed = cur.fetchone()[0]
                cur.execute("SELECT COUNT(*) FROM tickets WHERE status = 'rejected'" + cw, ps)
                rejected = cur.fetchone()[0]
                if since:
                    cur.execute("""
                        SELECT COALESCE(AVG(r.score), 0)
                        FROM ratings r JOIN tickets t ON t.ticket_id = r.ticket_id
                        WHERE r.user_id != %s
                          AND r.user_id NOT IN (SELECT admin_id FROM main_admins)
                          AND r.user_id NOT IN (SELECT admin_id FROM admin_agents)
                          AND t.updated_at >= %s
                    """, (OWNER_ID, since))
                else:
                    cur.execute("""
                        SELECT COALESCE(AVG(score), 0)
                        FROM ratings
                        WHERE user_id != %s
                          AND user_id NOT IN (SELECT admin_id FROM main_admins)
                          AND user_id NOT IN (SELECT admin_id FROM admin_agents)
                    """, (OWNER_ID,))
                avg_rating = cur.fetchone()[0]
                return total, closed, rejected, round(float(avg_rating), 2)
    try:
        return await asyncio.to_thread(_query)
    except Exception:
        return 0, 0, 0, 0.0

async def get_admin_list_stats(since=None):
    """Закрытые тикеты и средняя оценка по админам. since — за период (по времени закрытия), None — за всё время."""
    def _query():
        with get_db() as conn:
            with conn.cursor() as cur:
                cw = " AND t.updated_at >= %s" if since else ""
                params = (OWNER_ID,) + ((since,) if since else ())
                cur.execute("""
                    SELECT t.admin_id, COUNT(*) as closed_count,
                           COALESCE(AVG(CASE
                               WHEN r.user_id != %s
                                AND r.user_id NOT IN (SELECT admin_id FROM main_admins)
                                AND r.user_id NOT IN (SELECT admin_id FROM admin_agents)
                               THEN r.score
                               ELSE NULL
                           END), 0) as avg_score,
                           a.agent_number
                    FROM tickets t
                    LEFT JOIN ratings r ON t.ticket_id = r.ticket_id
                    LEFT JOIN admin_agents a ON t.admin_id = a.admin_id
                    WHERE t.admin_id IS NOT NULL AND t.status = 'closed'""" + cw + """
                    GROUP BY t.admin_id, a.agent_number
                """, params)
                return cur.fetchall()
    try:
        return await filter_in_admin_chat(await asyncio.to_thread(_query))
    except Exception:
        return []

async def create_ticket(user_id: int, category: str = 'general', card_text: str = None) -> int:
    def _query():
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO tickets (user_id, status, category, card_text, last_actor, created_at, updated_at, last_unassigned_remind, last_idle_remind) "
                    "VALUES (%s, 'pending', %s, %s, 'user', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP, NULL) RETURNING ticket_id",
                    (user_id, category, card_text)
                )
                return cur.fetchone()[0]
    return await asyncio.to_thread(_query)


async def touch_ticket(ticket_id: int, actor: str = 'user'):
    def _query():
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT last_actor FROM tickets WHERE ticket_id = %s", (ticket_id,))
                row = cur.fetchone()
                current_actor = row[0] if row else None

                if current_actor != actor:
                    cur.execute(
                        "UPDATE tickets SET updated_at = CURRENT_TIMESTAMP, last_actor = %s, reminded_idle = FALSE, last_idle_remind = NULL, user_close_offered = FALSE WHERE ticket_id = %s",
                        (actor, ticket_id)
                    )
    await asyncio.to_thread(_query)

_CAPTION_TYPES = {"photo", "video", "document", "audio", "animation", "voice"}

def _ctype(m: Message) -> str:
    """Тип сообщения обычной строкой ('photo', 'video'...): у Enum хэш не совпадает со строкой, поэтому приводим явно."""
    ct = m.content_type
    return str(getattr(ct, "value", ct))

async def relay_message(src: Message, chat_id: int, header_html: str, body: str = "", thread_id: int = None, reply_markup=None) -> list:
    """Пересылает сообщение ЛЮБОГО типа (текст, фото, видео, файл, голосовое, стикер, кружок...) с шапкой.
    Возвращает id отправленных сообщений. Текст и подпись не теряются: если подпись не помещается (1024), текст идёт отдельным сообщением."""
    kw = {"message_thread_id": thread_id} if thread_id else {}
    body = (body or "").strip()
    ids = []
    ctype = _ctype(src)
    if ctype == "text":
        full = header_html + (f"\n\n{html.escape(body)}" if body else "")
        m = await bot.send_message(chat_id, html_cut(full, 4000), parse_mode="HTML", reply_markup=reply_markup, **kw)
        return [m.message_id]
    if ctype in _CAPTION_TYPES:
        with_body = header_html + (f"\n\n{html.escape(body)}" if body else "")
        if html_visible_len(with_body) <= 1000:
            caption, extra = with_body, ""
        else:
            caption, extra = header_html, body
        m = await bot.copy_message(chat_id, from_chat_id=src.chat.id, message_id=src.message_id,
                                   caption=caption, parse_mode="HTML", reply_markup=None if extra else reply_markup, **kw)
        ids.append(m.message_id)
        if extra:
            m2 = await bot.send_message(chat_id, html_cut(html.escape(extra), 4000), parse_mode="HTML", reply_markup=reply_markup, **kw)
            ids.append(m2.message_id)
        return ids
    # стикер, кружок, геолокация, контакт и т. п.: шапка отдельно, само сообщение копией
    h = await bot.send_message(chat_id, header_html, parse_mode="HTML", **kw)
    ids.append(h.message_id)
    m = await bot.copy_message(chat_id, from_chat_id=src.chat.id, message_id=src.message_id, reply_markup=reply_markup, **kw)
    ids.append(m.message_id)
    return ids

async def map_message(group_msg_id: int, user_id: int, ticket_id: int):
    def _query():
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO message_map (group_message_id, user_id, ticket_id) VALUES (%s, %s, %s) "
                    "ON CONFLICT (group_message_id) DO UPDATE SET user_id = EXCLUDED.user_id, ticket_id = EXCLUDED.ticket_id",
                    (group_msg_id, user_id, ticket_id)
                )
    await asyncio.to_thread(_query)

async def get_user_by_group_msg(group_msg_id: int):
    def _query():
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT user_id, ticket_id FROM message_map WHERE group_message_id = %s", (group_msg_id,))
                return cur.fetchone()
    return await asyncio.to_thread(_query)

async def get_ticket_messages(ticket_id: int) -> list:
    def _query():
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT group_message_id FROM message_map WHERE ticket_id = %s", (ticket_id,))
                return [row[0] for row in cur.fetchall()]
    return await asyncio.to_thread(_query)

async def get_ticket_info(ticket_id: int):
    def _query():
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT user_id, admin_id, status, card_text FROM tickets WHERE ticket_id = %s", (ticket_id,))
                return cur.fetchone()
    return await asyncio.to_thread(_query)

async def get_active_ticket(user_id: int):
    def _query():
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT ticket_id, admin_id, status FROM tickets "
                    "WHERE user_id = %s AND status IN ('pending', 'active') "
                    "ORDER BY ticket_id DESC LIMIT 1",
                    (user_id,)
                )
                return cur.fetchone()
    return await asyncio.to_thread(_query)

async def activate_ticket(ticket_id: int, admin_id: int):
    def _query():
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "UPDATE tickets SET status = 'active', admin_id = %s, last_actor = 'admin', updated_at = CURRENT_TIMESTAMP, reminded_idle = FALSE, last_idle_remind = NULL, user_close_offered = FALSE WHERE ticket_id = %s",
                    (admin_id, ticket_id)
                )
    await asyncio.to_thread(_query)

async def tlog(ticket_id: int, sender: str, sender_id, text: str = "", media: str = "", via: str = "bot"):
    """Пишет сообщение обращения в базу (для архива на сайте). Никогда не бросает исключений."""
    try:
        await _db_exec(
            "INSERT INTO ticket_messages (ticket_id, sender, sender_id, text, media, via) VALUES (%s,%s,%s,%s,%s,%s)",
            (int(ticket_id), sender, int(sender_id) if sender_id else None, (text or "")[:4000], media[:20], via[:10]))
    except Exception as e:
        logging.warning(f"Архив обращений: не удалось записать сообщение по №{ticket_id}: {e}")

async def close_ticket_db(ticket_id: int, status: str = 'closed', admin_id: int = None):
    def _query():
        with get_db() as conn:
            with conn.cursor() as cur:
                if admin_id:
                    cur.execute(
                        "UPDATE tickets SET status = %s, admin_id = %s, updated_at = CURRENT_TIMESTAMP WHERE ticket_id = %s",
                        (status, admin_id, ticket_id)
                    )
                else:
                    cur.execute(
                        "UPDATE tickets SET status = %s, updated_at = CURRENT_TIMESTAMP WHERE ticket_id = %s",
                        (status, ticket_id)
                    )
    await asyncio.to_thread(_query)
    await tlog(ticket_id, "system", admin_id, "closed" if status == "closed" else status)

def _ticket_url(msg_id) -> str:
    """Ссылка на сообщение в админ-чате."""
    if not msg_id or not str(ADMIN_CHAT_ID).startswith("-100"):
        return ""
    return f"https://t.me/c/{str(ADMIN_CHAT_ID)[4:]}/{msg_id}"

async def get_ticket_links(ticket_ids: list) -> dict:
    """{ticket_id: url} на карточку тикета (для старых тикетов берём самое раннее сообщение из message_map)."""
    if not ticket_ids:
        return {}
    def _q():
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT t.ticket_id,
                           COALESCE(t.link_msg_id, (SELECT MIN(m.group_message_id) FROM message_map m WHERE m.ticket_id = t.ticket_id))
                    FROM tickets t WHERE t.ticket_id = ANY(%s)
                """, (list(ticket_ids),))
                return {r[0]: _ticket_url(r[1]) for r in cur.fetchall()}
    try:
        return await asyncio.to_thread(_q)
    except Exception as e:
        logging.error(f"Ошибка получения ссылок тикетов: {e}")
        return {}

def ticket_num_html(ticket_id: int, url: str) -> str:
    """«№123» со встроенной ссылкой на тикет (или просто жирный номер, если ссылки нет)."""
    return f'<a href="{url}"><b>№{ticket_id}</b></a>' if url else f"<b>№{ticket_id}</b>"

async def mark_ticket_card_closed(ticket_id: int, status_line: str):
    """Правит карточку тикета в админ-чате: добавляет статус и убирает кнопки."""
    def _q():
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT card_msg_id, card_kind, card_text,
                           (SELECT MIN(m.group_message_id) FROM message_map m WHERE m.ticket_id = tickets.ticket_id)
                    FROM tickets WHERE ticket_id = %s
                """, (ticket_id,))
                return cur.fetchone()
    try:
        row = await asyncio.to_thread(_q)
    except Exception as e:
        logging.error(f"Тикет #{ticket_id}: не удалось найти карточку: {e}")
        return
    if not row:
        return
    msg_id, kind, card_text, first_mapped = row
    if not msg_id:
        msg_id, kind = first_mapped, None   # старый тикет: пробуем самое раннее сообщение
    if not msg_id:
        return
    base = card_text or ""
    try:
        if kind == "ctrl":
            await bot.edit_message_text(chat_id=ADMIN_CHAT_ID, message_id=msg_id, text=status_line, reply_markup=None, parse_mode="HTML")
        elif kind == "photo":
            await bot.edit_message_caption(chat_id=ADMIN_CHAT_ID, message_id=msg_id, caption=html_cut(base + "\n\n" + status_line, 1024), reply_markup=None, parse_mode="HTML")
        elif kind == "text":
            await bot.edit_message_text(chat_id=ADMIN_CHAT_ID, message_id=msg_id, text=html_cut(base + "\n\n" + status_line, 4096), reply_markup=None, parse_mode="HTML")
        else:
            await bot.edit_message_reply_markup(chat_id=ADMIN_CHAT_ID, message_id=msg_id, reply_markup=None)
    except Exception as e:
        logging.warning(f"Тикет #{ticket_id}: не удалось обновить карточку ({e}), пробую убрать только кнопки.")
        try:
            await bot.edit_message_reply_markup(chat_id=ADMIN_CHAT_ID, message_id=msg_id, reply_markup=None)
        except Exception:
            pass

async def user_close_ticket(ticket_id: int, by_offer: bool):
    """Закрытие тикета самим пользователем: БД, карточка и уведомление в админ-чат."""
    info = await get_ticket_info(ticket_id)
    await close_ticket_db(ticket_id, 'closed')
    status_line = f"🔒 <b>Заявка №{ticket_id} закрыта самим пользователем</b>" + (" (админ не отвечал более часа)." if by_offer else ".")
    await mark_ticket_card_closed(ticket_id, status_line)
    try:
        sent = await bot.send_message(
            ADMIN_CHAT_ID,
            f"🔒 Заявка №{ticket_id} закрыта пользователем" + (" (поддержка не отвечала более часа)." if by_offer else " (до взятия в работу)."), parse_mode="HTML"
        )
        await map_message(sent.message_id, info[0] if info else 0, ticket_id)
    except Exception as e:
        logging.warning(f"Не удалось уведомить админ-чат о закрытии тикета №{ticket_id}: {e}")

async def is_banned(user_id: int):
    def _query():
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT reason FROM banned_users WHERE user_id = %s", (user_id,))
                return cur.fetchone()
    try:
        return await asyncio.to_thread(_query)
    except Exception:
        return None

async def ban_user_db(user_id: int, reason: str):
    def _query():
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO banned_users (user_id, reason) VALUES (%s, %s) "
                    "ON CONFLICT (user_id) DO UPDATE SET reason = EXCLUDED.reason",
                    (user_id, reason)
                )
    await asyncio.to_thread(_query)

async def unban_user_db(user_id: int):
    def _query():
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute("DELETE FROM banned_users WHERE user_id = %s", (user_id,))
    await asyncio.to_thread(_query)

async def save_rating_db(ticket_id: int, user_id: int, admin_id: int, score: int, review: str = None):
    def _query():
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO ratings (ticket_id, user_id, admin_id, score, review) VALUES (%s, %s, %s, %s, %s) "
                    "ON CONFLICT (ticket_id) DO UPDATE SET score = EXCLUDED.score, review = EXCLUDED.review",
                    (ticket_id, user_id, admin_id, score, review)
                )
    await asyncio.to_thread(_query)

async def add_pending_rejection(prompt_message_id: int, ticket_id: int, card_message_id: int, card_text: str = None):
    def _query():
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO pending_rejections (prompt_message_id, ticket_id, card_message_id, card_text) VALUES (%s, %s, %s, %s) "
                    "ON CONFLICT (prompt_message_id) DO UPDATE SET ticket_id = EXCLUDED.ticket_id, card_message_id = EXCLUDED.card_message_id, card_text = EXCLUDED.card_text",
                    (prompt_message_id, ticket_id, card_message_id, card_text)
                )
    await asyncio.to_thread(_query)

async def get_pending_rejection(prompt_message_id: int):
    def _query():
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT ticket_id, card_message_id, card_text FROM pending_rejections WHERE prompt_message_id = %s",
                    (prompt_message_id,)
                )
                return cur.fetchone()
    return await asyncio.to_thread(_query)

async def delete_pending_rejection(prompt_message_id: int):
    def _query():
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute("DELETE FROM pending_rejections WHERE prompt_message_id = %s", (prompt_message_id,))
    await asyncio.to_thread(_query)


# ----------------------------------------------------------------------
# УСТОЙЧИВЫЕ ЗАПРОСЫ ЮЗЕРБОТА: таймаут, переподключение, повтор, защита от дублей
# ----------------------------------------------------------------------
UB_REQUEST_TIMEOUT = 90     # дольше 60 с (порог автоожидания FloodWait в Telethon), но не 10 минут

async def _ub_reconnect():
    try:
        await asyncio.wait_for(userbot.disconnect(), 10)
    except Exception:
        pass
    try:
        await asyncio.wait_for(userbot.connect(), 20)
    except Exception as e:
        logging.warning(f"Юзербот: переподключение не удалось: {type(e).__name__}: {e}")

async def _ub_request(label: str, make_coro, attempts: int = 3, on_retry=None):
    """Выполняет запрос юзербота с таймаутом. При обрыве или зависании переподключает клиента и повторяет,
    при FloodWait ждёт и повторяет. Остальные ошибки (MessageNotModified и т.п.) отдаёт вызывающему."""
    last = None
    for i in range(1, attempts + 1):
        if i > 1 and on_retry is not None:
            try:
                found = await on_retry()
            except Exception:
                found = None
            if found is not None:
                logging.info(f"{label}: сообщение уже было отправлено до обрыва, повтор не нужен.")
                return found
        t0 = time.monotonic()
        try:
            if not userbot.is_connected():
                await asyncio.wait_for(userbot.connect(), 20)
            res = await asyncio.wait_for(make_coro(), UB_REQUEST_TIMEOUT)
            dt = time.monotonic() - t0
            if dt > 10:
                logging.warning(f"{label}: запрос к Telegram занял {dt:.0f} с (попытка {i})")
            return res
        except FloodWaitError as fw:
            last = fw
            if fw.seconds > 120:
                raise
            logging.warning(f"{label}: FloodWait {fw.seconds} с, жду и повторяю (попытка {i}/{attempts})")
            await asyncio.sleep(fw.seconds + 1)
        except (asyncio.TimeoutError, OSError) as e:
            last = e
            logging.warning(f"{label}: юзербот завис или потерял связь ({type(e).__name__}) за {time.monotonic() - t0:.0f} с, переподключаю (попытка {i}/{attempts})")
            await _ub_reconnect()
    raise last if last else RuntimeError(f"{label}: запрос юзербота не удался")


async def userbot_keepalive_worker():
    """Раз в 45 секунд «будит» соединение юзербота. Зависшее соединение переподключается сразу,
    а не при следующей проверке через 10 минут."""
    logging.info("Keepalive юзербота запущен.")
    await asyncio.sleep(45)
    while True:
        if userbot:
            try:
                if not userbot.is_connected():
                    await asyncio.wait_for(userbot.connect(), 20)
                await asyncio.wait_for(userbot.get_me(), 20)
            except Exception as e:
                logging.warning(f"Keepalive: юзербот не отвечает ({type(e).__name__}), переподключаю.")
                await _ub_reconnect()
        await asyncio.sleep(45)


# ----------------------------------------------------------------------
# СОСТОЯНИЯ (FSM)
# ----------------------------------------------------------------------
class Form(StatesGroup):
    question_content = State()


    add_main_admin_id = State()
    del_main_admin_id = State()

class RecruitStates(StatesGroup):
    answering = State()
    chatting = State()      # человек отвечает на вопрос стаффа по анкете

class ShopAdminStates(StatesGroup):
    new_title = State()
    new_desc = State()
    edit_title = State()
    edit_desc = State()
    tar_label = State()
    tar_price = State()
    tar_days = State()
    tar_edit_price = State()
    tar_edit_label = State()
    chan_url = State()
    ad_title = State()
    ad_question = State()
    ad_price = State()
    promo_code = State()
    promo_pct = State()
    promo_wait = State()
    promo_dur_custom = State()
    promo_max_custom = State()
    promo_edit_limit = State()
    promo_extend = State()
    promo_user = State()

class ShopUserStates(StatesGroup):
    waiting_promo = State()
    waiting_donate = State()

class RecruiterStates(StatesGroup):
    add_id = State()
    del_id = State()

class TesterStates(StatesGroup):
    add_id = State()
    del_id = State()

# ----------------------------------------------------------------------
# КЛАВИАТУРЫ
# ----------------------------------------------------------------------
BTN_QUESTION = "❓ Задать вопрос"
BTN_RECRUIT = "📝 Наборы"
BTN_ADMIN_PANEL = "⚙ Админ-панель"
BTN_REFRESH = "🔄 Перезагрузить меню"
BTN_SHOP = "💎 Платные услуги"

def btn_texts(btn: str) -> list:
    """Текст кнопки меню: с эмодзи и без (когда эмодзи вынесен в иконку кнопки)."""
    out = [btn]
    if " " in btn:
        out.append(btn.split(" ", 1)[1])
    return out

async def main_keyboard(user_id: int):
    # зелёные кнопки: на iOS с «жидким стеклом» обычные кнопки сливаются с фоном, текст не читается
    keyboard = [
        [KB(text=BTN_QUESTION, style="success")],
        [KB(text=BTN_RECRUIT, style="success")],
        [KB(text=BTN_SHOP, style="success")],
        [KB(text=BTN_REFRESH, style="success")],
    ]

    if await is_main_admin(user_id):
        keyboard.append([KB(text=BTN_ADMIN_PANEL, style="success")])

    return ReplyKeyboardMarkup(keyboard=keyboard, resize_keyboard=True, persistent=True)

async def admin_panel_kb():
    return InlineKeyboardMarkup(inline_keyboard=[
        [IB(text="👥 Доступ", callback_data="adm_access")],
        [IB(text="💎 Платные услуги", callback_data="adm_pay"),
         IB(text="⚙️ Система", callback_data="adm_system")],
    ])

def access_kb():
    return InlineKeyboardMarkup(inline_keyboard=[
        [IB(text="📝 Наборы", callback_data="adm_recruit")],
        [IB(text="🎯 Ответственные по наборам", callback_data="rec_manage")],
        [IB(text="🧪 Тестеры", callback_data="tst_manage")],
        [IB(text="👑 Главные админы", callback_data="manage_main_admins")],
        [IB(text="🔙 Назад", callback_data="back_to_adm")],
    ])

def pay_kb():
    return InlineKeyboardMarkup(inline_keyboard=[
        [IB(text="💎 Платные услуги (Stars)", callback_data="shopa_menu")],
        [IB(text="🔙 Назад", callback_data="back_to_adm")],
    ])

async def recruit_kb():
    def _st(v):
        return ("🟢", "открыт") if v == "true" else ("🔴", "закрыт")
    rows = []
    for kind, (setting, title, _go) in RECRUIT_KINDS.items():
        ic, word = _st(await get_setting(setting, "false"))
        # кружок стоит первым: в таком случае он становится тгп-иконкой кнопки
        rows.append([IB(text=f"{ic} {title}: {word}", callback_data=f"toggle_recruit_{kind}")])
    rows.append([IB(text="🔙 Назад", callback_data="adm_access")])
    return InlineKeyboardMarkup(inline_keyboard=rows)

async def system_kb():
    maint_icon, maint_word = ("🔴", "ВКЛЮЧЁН") if MAINTENANCE_ON else ("🟢", "Выкл")
    auto_on = (await get_setting("team_autoapprove", "false")) == "true"
    return InlineKeyboardMarkup(inline_keyboard=[
        [IB(text=f"{maint_icon} Тех. перерыв: {maint_word}", callback_data="toggle_maintenance")],
        [IB(text=f"{'🟢' if auto_on else '🔴'} Автоприём по ссылке набора: {'вкл' if auto_on else 'выкл'}", callback_data="toggle_team_autoapprove")],
        [IB(text="🌙 Ночной чат", callback_data="adm_night")],
        [IB(text="👋 Приветствие бота", callback_data="adm_welcome")],
        [IB(text="🔙 Назад", callback_data="back_to_adm")]
    ])


def take_ticket_kb(ticket_id: int):
    rows = [[
        IB(text="🟢 Начать работу", style="success", callback_data=f"take_{ticket_id}"),
        IB(text="🔴 Отклонить тикет", style="danger", callback_data=f"reject_{ticket_id}")
    ]]
    return InlineKeyboardMarkup(inline_keyboard=rows)

def close_ticket_kb(ticket_id: int, admin_id: int, **_ignored):
    rows = [[IB(text="🔒 Закрыть тикет", callback_data=f"close_{ticket_id}_{admin_id}")]]
    return InlineKeyboardMarkup(inline_keyboard=rows)

async def _ticket_nopost(ticket_id: int) -> bool:
    try:
        r = await _db_one("SELECT nopost FROM tickets WHERE ticket_id = %s", (ticket_id,))
        return bool(r and r[0])
    except Exception:
        return False

def solved_kb(ticket_id: int):
    return InlineKeyboardMarkup(inline_keyboard=[[
        IB(text="✅ Вопрос решён", callback_data=f"solved_{ticket_id}")
    ]])

def user_cancel_kb(ticket_id: int):
    return InlineKeyboardMarkup(inline_keyboard=[[
        IB(text="❌ Закрыть заявку", callback_data=f"user_cancel_{ticket_id}")
    ]])

SITE_URL = (os.getenv("SITE_URL") or "https://towerofsecrets.run.place").rstrip("/")


# ----------------------------------------------------------------------
# ОТПРАВКА БИЛЕТА С МЕДИА (В ТЕМУ ПОДДЕРЖКИ)
# ----------------------------------------------------------------------
async def dispatch_ticket_to_admin(user_id: int, user, category: str, text: str, photos: List[str], post_info: dict = None):
    user_mention = get_user_mention(user) + (f" (@{html.escape(user.username)})" if getattr(user, "username", None) else "")

    cat_titles = {
        "question": "❓ #Вопрос",
    }
    title = cat_titles.get(category, "📩 #Заявка")
    
    notes_list = await get_user_notes(user_id)
    notes_header = ""
    if notes_list:
        lines = []
        for n_id, n_text, n_author in notes_list:
            lines.append(f"• <b>[#{n_id}]</b> <i>{html.escape(n_text)}</i> (от: {html.escape(n_author)})")
        joined = "\n".join(lines)
        notes_header = f"📌 <b>Постоянные заметки:</b>\n{joined}\n━━━━━━━━━━━━━━━━━━━━\n"

    ticket_id = await create_ticket(user_id, category, "")
    take_kb = take_ticket_kb(ticket_id)
    admin_card_text = f"{notes_header}{title} | <b>Заявка №{ticket_id}</b>\n👤 От: {user_mention} | ID: <code>{user_id}</code>\n\n{text}"

    def _save_card_txt():
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute("UPDATE tickets SET card_text = %s WHERE ticket_id = %s", (admin_card_text, ticket_id))
    await asyncio.to_thread(_save_card_txt)

    def _is_vid(x): return isinstance(x, str) and x.startswith("VID:")
    def _fid(x): return x[4:] if _is_vid(x) else x
    def _input_media(x, **kw):
        return InputMediaVideo(media=_fid(x), **kw) if _is_vid(x) else InputMediaPhoto(media=_fid(x), **kw)

    async def _delete_ticket_row():
        def _d():
            with get_db() as conn:
                with conn.cursor() as cur:
                    cur.execute("DELETE FROM tickets WHERE ticket_id = %s", (ticket_id,))
                    cur.execute("DELETE FROM complaint_targets WHERE ticket_id = %s", (ticket_id,))
        try:
            await asyncio.to_thread(_d)
        except Exception as _e:
            logging.error(f"Тикет #{ticket_id}: не удалось откатить запись: {_e}")

    long_card = html_visible_len(admin_card_text) > 1000
    card_html = html_cut(admin_card_text, 4000)
    try:
        if photos:
            if len(photos) == 1 and not long_card:
                if _is_vid(photos[0]):
                    sent = await bot.send_video(
                        ADMIN_CHAT_ID, video=_fid(photos[0]), caption=admin_card_text,
                        reply_markup=take_kb, parse_mode="HTML"
                    )
                else:
                    sent = await bot.send_photo(
                        ADMIN_CHAT_ID, photo=photos[0], caption=admin_card_text,
                        reply_markup=take_kb, parse_mode="HTML"
                    )
                await map_message(sent.message_id, user_id, ticket_id)
                _card_msg, _card_kind, _link_msg = sent.message_id, "photo", sent.message_id
            elif len(photos) == 1:
                # длинный текст: медиа отдельно, карточка отдельным сообщением
                if _is_vid(photos[0]):
                    sm = await bot.send_video(ADMIN_CHAT_ID, video=_fid(photos[0]))
                else:
                    sm = await bot.send_photo(ADMIN_CHAT_ID, photo=photos[0])
                await map_message(sm.message_id, user_id, ticket_id)
                sent = await bot.send_message(
                    ADMIN_CHAT_ID, card_html, reply_markup=take_kb, parse_mode="HTML"
                )
                await map_message(sent.message_id, user_id, ticket_id)
                _card_msg, _card_kind, _link_msg = sent.message_id, "text", sm.message_id
            else:
                if long_card:
                    media = [_input_media(p) for p in photos]
                else:
                    media = [_input_media(photos[0], caption=admin_card_text, parse_mode="HTML")]
                    for p in photos[1:]:
                        media.append(_input_media(p))
                sent_group = await bot.send_media_group(ADMIN_CHAT_ID, media=media)
                for m in sent_group:
                    await map_message(m.message_id, user_id, ticket_id)
                if long_card:
                    ctrl_msg = await bot.send_message(
                        ADMIN_CHAT_ID, card_html, reply_markup=take_kb, parse_mode="HTML"
                    )
                    _kind = "text"
                else:
                    ctrl_msg = await bot.send_message(
                        ADMIN_CHAT_ID,
                        f"👆 <i>Управление заявкой №{ticket_id} (прикреплено файлов: {len(photos)}):</i>",
                        reply_markup=take_kb, parse_mode="HTML"
                    )
                    _kind = "ctrl"
                await map_message(ctrl_msg.message_id, user_id, ticket_id)
                _card_msg, _card_kind, _link_msg = ctrl_msg.message_id, _kind, sent_group[0].message_id
        else:
            sent = await bot.send_message(
                ADMIN_CHAT_ID, card_html, reply_markup=take_kb, parse_mode="HTML"
            )
            await map_message(sent.message_id, user_id, ticket_id)
            _card_msg, _card_kind, _link_msg = sent.message_id, "text", sent.message_id
    except Exception:
        await _delete_ticket_row()
        raise

    def _save_card_ref():
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "UPDATE tickets SET card_msg_id = %s, card_kind = %s, link_msg_id = %s WHERE ticket_id = %s",
                    (_card_msg, _card_kind, _link_msg, ticket_id)
                )
    try:
        await asyncio.to_thread(_save_card_ref)
    except Exception as e:
        logging.error(f"Тикет #{ticket_id}: не удалось сохранить ссылку на карточку: {e}")

    return ticket_id

# ----------------------------------------------------------------------
# СТАРТ И МЕНЮ
# ----------------------------------------------------------------------
@router.message(CommandStart(), F.chat.type == "private")
async def start_cmd(message: Message, state: FSMContext, command: CommandObject):
    payload = (command.args or "").strip()
    # вход на сайт: t.me/бот?start=login_<код>. Не требует подписки, показывает только кнопку подтверждения
    if payload.lower().startswith("login_"):
        await _web_login_prompt(message, payload[6:])
        return
    # ссылка с сайта t.me/бот?start=go_question: запоминаем, куда человек шёл, до проверки подписки
    go_key = _go_key(payload)
    if go_key:
        _go_remember(message.from_user.id, go_key)
    # без подписки на канал дальше не пускаем (кроме стаффа)
    if not await _gate_for_start(message):
        return
    if go_key:
        _GO_PENDING.pop(message.from_user.id, None)
        await _go_run(message, state, go_key)
        return
    await _start_welcome(message, state)
    # ссылка-приглашение с промокодом: t.me/бот?start=promo_КОД
    if payload.lower().startswith("promo_"):
        try:
            if not await is_banned(message.from_user.id):
                await _promo_redeem_reply(message, payload[6:])
        except Exception as e:
            logging.error(f"Ошибка активации промокода по ссылке: {e}", exc_info=True)

# ---------- переходы с сайта: t.me/бот?start=go_<раздел> ----------
# Сайт ведёт человека сразу в нужную анкету. Если он не подписан на канал, бот просит подписаться,
# а после «Я подписался» сам запускает ту же анкету (раздел запоминается на час).
_GO_TITLES = {
    "shop": "Платные услуги",
    "actor": "Набор на актёров",
    "operator": "Набор на операторов",
    "host": "Набор на ведущих",
    "creative": "Набор: творческая личность",
    "question": "Вопрос поддержке",
    "notify_actors": "Уведомление о наборе актёров",
    "notify_operators": "Уведомление о наборе операторов",
    "notify_hosts": "Уведомление о наборе ведущих",
    "notify_creative": "Уведомление о наборе творческих личностей",
}
_GO_PENDING: Dict[int, tuple] = {}
_GO_TTL = 3600

def _go_key(payload: str) -> str:
    p = (payload or "").strip().lower()
    if not p.startswith("go_"):
        return ""
    k = p[3:]
    if k in _GO_TITLES or re.fullmatch(r"shop_\d{1,9}", k):
        return k          # shop_12 = конкретная услуга магазина
    return ""

def _go_remember(uid: int, key: str):
    if len(_GO_PENDING) > 20000:
        _GO_PENDING.clear()
    _GO_PENDING[uid] = (key, time.time())

def _go_starter(key: str):
    # функции анкет определены ниже по файлу, поэтому берём их в момент вызова
    return {
        "actor": start_actor_apply,
        "operator": start_operator_apply,
        "host": start_host_apply,
        "creative": start_creative_apply,
        "question": start_question,
    }.get(key)

async def _go_run(message: Message, state: FSMContext, key: str):
    """Запускает анкету, выбранную на сайте. message.from_user должен быть самим пользователем."""
    uid = message.from_user.id
    starter = _go_starter(key)
    if starter is None and not key.startswith("shop"):
        await _start_welcome(message, state)
        return
    try:
        await register_user(uid)
    except Exception as e:
        logging.error(f"Ошибка при регистрации {uid}: {e}")
    banned = await is_banned(uid)
    if banned:
        await message.answer(
            f"{ICON_CROSS} Вы заблокированы в поддержке.\n<b>Причина:</b> {html.escape(banned[0])}",
            parse_mode="HTML"
        )
        return
    await state.clear()
    try:
        # короткое сообщение заодно ставит главное меню (клавиатуру), чтобы оно не пропало
        await message.answer(
            f"🌐 Переход с сайта: <b>{_GO_TITLES.get(key) or _GO_TITLES[key.split('_')[0]]}</b>",
            reply_markup=await main_keyboard(uid), parse_mode="HTML"
        )
    except Exception as e:
        logging.warning(f"Переход с сайта: не удалось отправить меню {uid}: {e}")
    if key.startswith("shop"):
        await _go_shop(message, int(key[5:]) if key.startswith("shop_") else 0)
        return
    if key in RECRUIT_NOTIFY_KEYS:
        kind = RECRUIT_NOTIFY_KEYS[key]
        if await get_setting(RECRUIT_KINDS[kind][0], "false") == "true":
            # набор уже открыт: подписка не нужна, сразу ведём в анкету
            await message.answer("🟢 Набор уже открыт, вот анкета.")
            await _RECRUIT_STARTERS[kind](message, state)
            return
        await recruit_sub_set(uid, kind, True)
        await message.answer(
            _recruit_closed_text(kind, True), reply_markup=await _recruit_closed_kb(uid, kind), parse_mode="HTML"
        )
        return
    await starter(message, state)

async def _go_shop(message: Message, sid: int):
    """Сайт → бот: открывает витрину магазина или конкретную услугу."""
    if sid:
        screen = await _shop_service_screen(message.from_user.id, sid)
        if screen:
            await message.answer(screen[0], reply_markup=screen[1], parse_mode="HTML")
            return
        await message.answer("Эта услуга сейчас недоступна. Вот актуальный список:")
    text, kb = await _shop_home_screen()
    await message.answer(text, reply_markup=kb, parse_mode="HTML")

# ---------- вход на сайт через бота (личный кабинет) ----------
async def _web_login_prompt(message: Message, code: str):
    ent = _LOGIN.get(code)
    if not ent or time.time() - ent["t"] > _LOGIN_TTL or ent["uid"] is not None:
        await message.answer("⌛ Эта ссылка для входа устарела. Вернитесь на сайт и нажмите «Войти» ещё раз.")
        return
    # сверка числа: на сайте показано одно число, здесь нужно выбрать именно его. Так чужую ссылку для входа
    # (например, присланную мошенником) подтвердить не получится: человек не видит число с чужой страницы.
    right = int(ent.get("num") or 0)
    opts = {right}
    while len(opts) < 4:
        opts.add(10 + secrets.randbelow(90))
    order = list(opts)
    secrets.SystemRandom().shuffle(order)
    kb = InlineKeyboardMarkup(inline_keyboard=[
        [IB(text=str(n), callback_data=f"weblogin_{code}_{n}") for n in order[:2]],
        [IB(text=str(n), callback_data=f"weblogin_{code}_{n}") for n in order[2:]],
        [IB(text="❌ Это не я", callback_data="weblogin_no")],
    ])
    await message.answer(
        "🔐 <b>Вход на сайт</b>\n\n"
        f"Запрос входа в личный кабинет на {html.escape(SITE_URL.replace('https://', ''))}.\n"
        "<b>Выберите число, которое сейчас показано на странице сайта.</b>\n\n"
        "Если вы сами не нажимали «Войти на сайте» или не видите там такого числа, нажмите «Это не я». "
        "Никому не показывайте эту ссылку и не подтверждайте вход по просьбе других людей.",
        reply_markup=kb, parse_mode="HTML"
    )
    try:
        if await _login_is_staff(message.from_user.id):
            await message.answer(
                "⚠️ <b>У вас есть роль в команде.</b> После входа на сайте откроется ваша рабочая статистика"
                " (для главных админов ещё и общая по проекту). Подтверждайте вход только со своего устройства. "
                f"Сессия команды действует {_SESS_DAYS_STAFF} дня.",
                parse_mode="HTML"
            )
    except Exception as e:
        logging.warning(f"Вход на сайт: не удалось проверить роль {message.from_user.id}: {e}")

@router.callback_query(F.data.startswith("weblogin_"))
async def web_login_confirm(call: CallbackQuery):
    payload = call.data[len("weblogin_"):]
    code, _, picked = payload.rpartition("_")
    if payload == "no":
        try:
            await call.message.edit_text("Вход отменён. Если это были не вы, ничего делать не нужно.")
        except Exception:
            pass
        await call.answer()
        return
    ent = _LOGIN.get(code)
    if not ent or time.time() - ent["t"] > _LOGIN_TTL or ent["uid"] is not None:
        await call.answer("Ссылка устарела. Нажмите «Войти» на сайте ещё раз.", show_alert=True)
        return
    if picked != str(ent.get("num")):
        _LOGIN.pop(code, None)      # одна попытка: после ошибки запрос входа аннулируется
        try:
            await call.message.edit_text("⛔ Число не совпало, вход отменён. Если это были не вы, ничего делать не нужно. "
                                         "Чтобы войти, нажмите «Войти» на сайте ещё раз.")
        except Exception:
            pass
        await call.answer()
        return
    ent["uid"] = call.from_user.id
    ent["name"] = (call.from_user.full_name or "")[:40]
    try:
        await call.message.edit_text("✅ Готово! Вернитесь на сайт, вход выполнится сам.")
    except Exception:
        pass
    await call.answer()

WELCOME_DEFAULT = (
    '<tg-emoji emoji-id="5206693654990717395">🔥</tg-emoji>'
    '<b>Добро пожаловать в поддержку Tower Of Hell Secrets (@ToHSecretss)!</b>'
    '<tg-emoji emoji-id="5206693654990717395">🔥</tg-emoji>\n\n'
    '<tg-emoji emoji-id="5208629654449064934">🔥</tg-emoji>'
    '<i>Выберите нужный раздел на клавиатуре ниже</i>'
)
WELCOME_MAX = 950   # подпись к фото ограничена 1024 знаками; запас на строку праздничного режима

async def get_welcome_html() -> str:
    """Свой текст приветствия (HTML) или пустая строка, если используется стандартный."""
    try:
        return ((await get_setting("welcome_text", "")) or "").strip()
    except Exception:
        return ""

# ----------------------------------------------------------------------
# НОЧНОЙ ЧАТ: чат комментариев закрывается на ночь и открывается утром сам
# ----------------------------------------------------------------------
class NightStates(StatesGroup):
    close_time = State()
    open_time = State()

def night_chat_id() -> int:
    try:
        return int((os.getenv("CHANNEL_CHAT_ID") or "").strip())
    except Exception:
        return 0

def parse_hhmm(txt: str):
    m = re.fullmatch(r"\s*(\d{1,2})[:.\-\s]?(\d{2})\s*", txt or "")
    if not m:
        return None
    h, mi = int(m.group(1)), int(m.group(2))
    if h > 23 or mi > 59:
        return None
    return f"{h:02d}:{mi:02d}"

def night_should_be_closed(now_hhmm: str, close: str, open_: str) -> bool:
    if close == open_:
        return False
    if close < open_:
        return close <= now_hhmm < open_
    return now_hhmm >= close or now_hhmm < open_    # окно через полночь, например 22:00-08:00

async def night_apply(closed: bool) -> str:
    """Закрывает или открывает чат. Возвращает пустую строку или текст ошибки."""
    cid = night_chat_id()
    if not cid:
        return "не задана переменная CHANNEL_CHAT_ID"
    try:
        if closed:
            chat = await bot.get_chat(cid)
            perms = chat.permissions
            if perms is not None and perms.can_send_messages is not False:
                await set_setting("night_saved_perms", json.dumps(perms.model_dump(exclude_none=True)))
            await bot.set_chat_permissions(cid, ChatPermissions(can_send_messages=False))
            close, open_ = await get_setting("night_close", "00:00"), await get_setting("night_open", "08:00")
            await bot.send_message(cid, f"🌙 <b>Ночной режим.</b> Чат закрыт до {open_} по МСК. Доброй ночи!", parse_mode="HTML")
        else:
            try:
                saved = json.loads(await get_setting("night_saved_perms", "") or "{}")
            except Exception:
                saved = {}
            if not saved:
                saved = dict(can_send_messages=True, can_send_audios=True, can_send_documents=True, can_send_photos=True, can_send_videos=True,
                             can_send_video_notes=True, can_send_voice_notes=True, can_send_polls=True, can_send_other_messages=True,
                             can_add_web_page_previews=True, can_invite_users=True)
            saved["can_send_messages"] = True
            await bot.set_chat_permissions(cid, ChatPermissions(**saved))
            await bot.send_message(cid, "☀️ <b>Чат открыт.</b> Доброе утро!", parse_mode="HTML")
    except Exception as e:
        return str(e)[:150]
    return ""

async def night_tick():
    on = (await get_setting("night_on", "false")) == "true"
    state = await get_setting("night_state", "open")
    if on:
        close, open_ = await get_setting("night_close", "00:00"), await get_setting("night_open", "08:00")
        want_closed = night_should_be_closed(datetime.now(MSK_TZ).strftime("%H:%M"), close, open_)
    else:
        want_closed = False   # ночной режим выключили: если чат был закрыт нами, открываем
    if want_closed == (state == "closed"):
        return
    err = await night_apply(want_closed)
    if err:
        key = f"night_err_{want_closed}"
        if time.time() - _WORKER_ALERT.get(key, 0) > 3600:
            _WORKER_ALERT[key] = time.time()
            await _notify_ops(f"⚠️ Ночной чат: не удалось {'закрыть' if want_closed else 'открыть'} чат: {html.escape(err)}. "
                              "Бот должен быть админом чата с правом ограничивать участников.")
        return
    await set_setting("night_state", "closed" if want_closed else "open")

async def night_worker():
    while True:
        try:
            await night_tick()
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logging.error(f"Ночной чат: {e!r}")
        await asyncio.sleep(30)

async def night_kb():
    on = (await get_setting("night_on", "false")) == "true"
    c, o = await get_setting("night_close", "00:00"), await get_setting("night_open", "08:00")
    return InlineKeyboardMarkup(inline_keyboard=[
        [IB(text=f"{'🟢' if on else '🔴'} Ночной чат: {'вкл' if on else 'выкл'}", callback_data="night_toggle")],
        [IB(text=f"🌙 Закрывать в {c}", callback_data="night_set_close")],
        [IB(text=f"☀️ Открывать в {o}", callback_data="night_set_open")],
        [IB(text="🔙 Назад", callback_data="adm_system")],
    ])

def night_text() -> str:
    warn = "" if night_chat_id() else "\n\n⚠️ Не задана переменная <code>CHANNEL_CHAT_ID</code> (ID чата, например -100...). Без неё режим не работает."
    return ("🌙 <b>Ночной чат</b>\n\nВ заданное время бот закрывает чат (участники не могут писать), пишет об этом в чат и утром открывает. "
            "Время по МСК. Бот должен быть админом чата с правом ограничивать участников." + warn)

@router.callback_query(F.data == "adm_night")
async def adm_night(call: CallbackQuery, state: FSMContext):
    if not await is_main_admin(call.from_user.id): return
    await state.clear()
    await call.message.edit_text(night_text(), reply_markup=await night_kb(), parse_mode="HTML")
    await call.answer()

@router.callback_query(F.data == "night_toggle")
async def night_toggle(call: CallbackQuery):
    if not await is_main_admin(call.from_user.id): return
    on = (await get_setting("night_on", "false")) == "true"
    await set_setting("night_on", "false" if on else "true")
    await alog(call.from_user.id, "night_chat", "", "выкл" if on else "вкл")
    spawn(night_tick())
    await call.answer(f"Ночной чат {'выключен' if on else 'включён'}")
    await call.message.edit_reply_markup(reply_markup=await night_kb())

@router.callback_query(F.data.in_({"night_set_close", "night_set_open"}))
async def night_set_ask(call: CallbackQuery, state: FSMContext):
    if not await is_main_admin(call.from_user.id): return
    closing = call.data == "night_set_close"
    await state.set_state(NightStates.close_time if closing else NightStates.open_time)
    kb = InlineKeyboardMarkup(inline_keyboard=[[IB(style="danger", text="Отмена", callback_data="adm_night")]])
    await call.message.edit_text(f"Напишите время, когда чат нужно <b>{'закрывать' if closing else 'открывать'}</b>, по МСК. Например: <code>{'00:00' if closing else '08:00'}</code>",
                                 reply_markup=kb, parse_mode="HTML")
    await call.answer()

@router.message(NightStates.close_time, F.chat.type == "private")
@router.message(NightStates.open_time, F.chat.type == "private")
async def night_set_time(message: Message, state: FSMContext):
    if not await is_main_admin(message.from_user.id):
        return
    val = parse_hhmm(message.text or "")
    if not val:
        await message.answer("❌ Не понял время. Напишите в формате ЧЧ:ММ, например 23:30.")
        return
    closing = (await state.get_state()) == NightStates.close_time.state
    await set_setting("night_close" if closing else "night_open", val)
    await alog(message.from_user.id, "night_chat_time", "close" if closing else "open", val)
    await state.clear()
    spawn(night_tick())
    await message.answer(night_text(), reply_markup=await night_kb(), parse_mode="HTML")

class WelcomeAdminStates(StatesGroup):
    waiting_text = State()

def _welcome_menu_kb(custom: bool):
    rows = [[IB(text="✏️ Изменить текст", callback_data="welcome_edit")]]
    if custom:
        rows.append([IB(text="♻️ Вернуть стандартный", callback_data="welcome_reset")])
    rows.append([IB(text="🔙 Назад", callback_data="adm_system")])
    return InlineKeyboardMarkup(inline_keyboard=rows)

async def _welcome_screen_text() -> tuple:
    custom = await get_welcome_html()
    head = ("👋 <b>Приветствие бота</b>\n\nТекст ниже показывается под фото при /start. "
            f"Фото берётся из файла <code>{PHOTO_FILENAME}</code> в репозитории, поменять его можно только заменой файла.\n"
            f"Сейчас: <b>{'свой текст' if custom else 'стандартный текст'}</b>.\n\n— — —\n")
    return head + (custom or WELCOME_DEFAULT), bool(custom)

@router.callback_query(F.data == "adm_welcome")
async def adm_welcome(call: CallbackQuery, state: FSMContext):
    if not await is_main_admin(call.from_user.id):
        await call.answer("❌ Нет доступа", show_alert=True); return
    await state.clear()
    text, custom = await _welcome_screen_text()
    try:
        await call.message.edit_text(text, reply_markup=_welcome_menu_kb(custom), parse_mode="HTML")
    except TelegramBadRequest:
        await call.message.edit_text("👋 <b>Приветствие бота</b>\n\nТекущий текст показать не удалось (ошибка разметки). Задайте новый или верните стандартный.",
                                     reply_markup=_welcome_menu_kb(True), parse_mode="HTML")
    await call.answer()

@router.callback_query(F.data == "welcome_edit")
async def welcome_edit(call: CallbackQuery, state: FSMContext):
    if not await is_main_admin(call.from_user.id):
        await call.answer("❌ Нет доступа", show_alert=True); return
    await state.set_state(WelcomeAdminStates.waiting_text)
    kb = InlineKeyboardMarkup(inline_keyboard=[[IB(style="danger", text="Отмена", callback_data="adm_welcome")]])
    await call.message.edit_text(
        "✏️ Отправьте <b>новый текст приветствия одним сообщением</b>.\n\n"
        "• Жирный, курсив, ссылки и эмодзи сохранятся в том виде, как вы их оформили.\n"
        f"• Не больше <b>{WELCOME_MAX}</b> символов (подпись к фото ограничена Telegram).\n"
        "• Фото остаётся прежним.", reply_markup=kb, parse_mode="HTML")
    await call.answer()

@router.message(WelcomeAdminStates.waiting_text, F.chat.type == "private")
async def welcome_save(message: Message, state: FSMContext):
    if not await is_main_admin(message.from_user.id):
        await state.clear(); return
    if not message.text:
        await message.answer("Нужен текст одним сообщением (без фото и файлов). Отправьте текст или нажмите «Отмена» выше.")
        return
    if message.text.startswith("/"):
        await state.clear()
        await message.answer("Изменение приветствия отменено.")
        return
    plain_len = len(message.text)
    if plain_len > WELCOME_MAX:
        await message.answer(f"❌ Слишком длинно: {plain_len} символов, максимум {WELCOME_MAX}. Сократите текст и отправьте снова.")
        return
    new_html = message.html_text
    await set_setting("welcome_text", new_html)
    await state.clear()
    await alog(message.from_user.id, "welcome_edit", "", f"{plain_len} симв.")
    text, custom = await _welcome_screen_text()
    try:
        await message.answer("✅ Приветствие сохранено. Так оно выглядит:\n\n— — —\n" + new_html, parse_mode="HTML", reply_markup=_welcome_menu_kb(True))
    except TelegramBadRequest:
        await message.answer("✅ Сохранено, но показать предпросмотр не удалось. Проверьте через /start.", reply_markup=_welcome_menu_kb(True))

@router.callback_query(F.data == "welcome_reset")
async def welcome_reset(call: CallbackQuery, state: FSMContext):
    if not await is_main_admin(call.from_user.id):
        await call.answer("❌ Нет доступа", show_alert=True); return
    await set_setting("welcome_text", "")
    await alog(call.from_user.id, "welcome_edit", "", "возвращён стандартный")
    await call.answer("Вернул стандартный текст.")
    text, custom = await _welcome_screen_text()
    await call.message.edit_text(text, reply_markup=_welcome_menu_kb(custom), parse_mode="HTML")

async def _start_welcome(message: Message, state: FSMContext):
    try:
        await register_user(message.from_user.id)
    except Exception as e:
        logging.error(f"Ошибка при регистрации {message.from_user.id}: {e}")

    banned = await is_banned(message.from_user.id)
    if banned:
        await message.answer(
            f"{ICON_CROSS} Вы заблокированы в поддержке.\n<b>Причина:</b> {html.escape(banned[0])}",
            parse_mode="HTML"
        )
        return

    await state.clear()
    kb = await main_keyboard(message.from_user.id)

    custom = await get_welcome_html()
    welcome_caption = custom or WELCOME_DEFAULT

    for caption in ([welcome_caption] if not custom else [welcome_caption, WELCOME_DEFAULT]):
        # если собственный текст Telegram не принял (редкая ошибка разметки), показываем стандартный, а не молчим
        if os.path.exists(PHOTO_FILENAME):
            try:
                await message.answer_photo(photo=FSInputFile(PHOTO_FILENAME), caption=html_cut(caption, 1024), reply_markup=kb, parse_mode="HTML")
                return
            except TelegramBadRequest as e:
                logging.error(f"Приветствие: Telegram не принял фото/текст ({e})")
                continue
            except Exception as e:
                logging.error(f"Не удалось отправить локальное фото {PHOTO_FILENAME}: {e}")
        try:
            await message.answer(text=caption, reply_markup=kb, parse_mode="HTML")
            return
        except TelegramBadRequest as e:
            logging.error(f"Приветствие: Telegram не принял текст ({e})")
    await message.answer("Выберите нужный раздел на клавиатуре ниже.", reply_markup=kb)

@router.message(F.text.in_(btn_texts(BTN_REFRESH)), F.chat.type == "private")
async def refresh_menu_handler(message: Message, state: FSMContext):
    await register_user(message.from_user.id)
    if await is_banned(message.from_user.id): return
    await state.clear()
    kb = await main_keyboard(message.from_user.id)
    await message.answer("<tg-emoji emoji-id='5877410604225924969'>🔄</tg-emoji> <b>Меню обновлено!</b>", reply_markup=kb, parse_mode="HTML")

@router.message(F.text.in_(btn_texts(BTN_ADMIN_PANEL)), F.chat.type == "private")
async def open_admin_panel(message: Message, state: FSMContext):
    if not await is_main_admin(message.from_user.id):
        return
    await state.clear()
    kb = await admin_panel_kb()
    await message.answer("<tg-emoji emoji-id='5877260593903177342'>⚙️</tg-emoji> <b>Панель администратора</b>", reply_markup=kb, parse_mode="HTML")

@router.callback_query(F.data == "back_to_adm")
async def back_to_admin_panel(call: CallbackQuery):
    if not await is_main_admin(call.from_user.id): return
    kb = await admin_panel_kb()
    await call.message.edit_text("<tg-emoji emoji-id='5877260593903177342'>⚙️</tg-emoji> <b>Панель администратора</b>", reply_markup=kb, parse_mode="HTML")
    await call.answer()

@router.callback_query(F.data == "adm_recruit")
async def adm_recruit_screen(call: CallbackQuery):
    if not await is_main_admin(call.from_user.id): return
    await call.message.edit_text(
        "📝 <b>Наборы</b>\n\nВключайте и выключайте приём заявок. 🟢 открыт, 🔴 закрыт.\n"
        f"🔔 Ждут открытия: актёры {await recruit_sub_count('actor')}, операторы {await recruit_sub_count('operator')}, ведущие {await recruit_sub_count('host')}, творческие {await recruit_sub_count('creative')}. "
        "Когда включите набор, им уйдёт разовое уведомление.",
        reply_markup=await recruit_kb(), parse_mode="HTML"
    )
    await call.answer()

@router.callback_query(F.data == "adm_system")
async def adm_system_screen(call: CallbackQuery):
    if not await is_main_admin(call.from_user.id): return
    await call.message.edit_text(
        "⚙️ <b>Система</b>\n\nТех. перерыв, ежедневная сводка и приветствие. Тест — только создателю бота.",
        reply_markup=await system_kb(), parse_mode="HTML"
    )
    await call.answer()

@router.callback_query(F.data == "manage_main_admins")
async def manage_main_admins_callback(call: CallbackQuery):
    if OWNER_ID and call.from_user.id != OWNER_ID:
        await call.answer("❌ Только создатель бота может управлять главными админами!", show_alert=True)
        return
    
    def _query():
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT admin_id FROM main_admins")
                return cur.fetchall()
    try:
        res = await asyncio.to_thread(_query)
    except Exception:
        res = []

    text = "<tg-emoji emoji-id='5807868868886009920'>👑</tg-emoji> <b>Главные администраторы бота:</b>\n\n"
    for r in res:
        text += f"• <code>{r[0]}</code> - {await get_user_label(r[0])}\n"
    
    kb = InlineKeyboardMarkup(inline_keyboard=[
        [IB(text="➕ Добавить главного админа", callback_data="add_main_admin_start")],
        [IB(text="➖ Удалить главного админа", callback_data="del_main_admin_start")],
        [IB(text="🔙 Назад", callback_data="adm_access")]
    ])
    await call.message.edit_text(text, reply_markup=kb, parse_mode="HTML")
    await call.answer()

@router.callback_query(F.data == "add_main_admin_start")
async def add_main_admin_start(call: CallbackQuery, state: FSMContext):
    if OWNER_ID and call.from_user.id != OWNER_ID:
        await call.answer("❌ Доступно только создателю бота!", show_alert=True)
        return
    await state.set_state(Form.add_main_admin_id)
    await call.message.answer("<tg-emoji emoji-id='5346004239246183111'>➕</tg-emoji> Введите <b>ID или @юзернейм</b> пользователя, которого хотите сделать главным администратором:", parse_mode="HTML")
    await call.answer()

@router.message(Form.add_main_admin_id, F.chat.type == "private")
async def process_add_main_admin(message: Message, state: FSMContext):
    if OWNER_ID and message.from_user.id != OWNER_ID:
        return
    try:
        new_id = await resolve_user_one(message.text)
        def _query():
            with get_db() as conn:
                with conn.cursor() as cur:
                    cur.execute("INSERT INTO main_admins (admin_id) VALUES (%s) ON CONFLICT (admin_id) DO NOTHING", (new_id,))
        await asyncio.to_thread(_query)
        invalidate_roles()
        await alog(message.from_user.id, "admin_add", f"ID {new_id}")
        await state.clear()
        kb = await main_keyboard(message.from_user.id)
        await message.answer(f"{ICON_CHECK} Пользователь <code>{new_id}</code> успешно назначен главным администратором!", reply_markup=kb, parse_mode="HTML")
    except ValueError:
        await message.answer(f"{ICON_CROSS} " + USER_NOT_FOUND_TEXT, parse_mode="HTML")

@router.callback_query(F.data == "del_main_admin_start")
async def del_main_admin_start(call: CallbackQuery, state: FSMContext):
    if OWNER_ID and call.from_user.id != OWNER_ID:
        await call.answer("❌ Доступно только создателю бота!", show_alert=True)
        return
    await state.set_state(Form.del_main_admin_id)
    await call.message.answer("<tg-emoji emoji-id='5782743443348394021'>➖</tg-emoji> Введите <b>ID или @юзернейм</b> главного администратора, которого хотите снять:", parse_mode="HTML")
    await call.answer()

@router.message(Form.del_main_admin_id, F.chat.type == "private")
async def process_del_main_admin(message: Message, state: FSMContext):
    if OWNER_ID and message.from_user.id != OWNER_ID:
        return
    try:
        del_id = await resolve_user_one(message.text)
        if OWNER_ID and del_id == OWNER_ID:
            await message.answer(f"{ICON_CROSS} Нельзя удалить создателя бота!", parse_mode="HTML")
            return
        def _query():
            with get_db() as conn:
                with conn.cursor() as cur:
                    cur.execute("DELETE FROM main_admins WHERE admin_id = %s", (del_id,))
        await asyncio.to_thread(_query)
        invalidate_roles()
        await alog(message.from_user.id, "admin_del", f"ID {del_id}")
        await state.clear()
        kb = await main_keyboard(message.from_user.id)
        await message.answer(f"{ICON_CHECK} Пользователь <code>{del_id}</code> снят с поста главного администратора.", reply_markup=kb, parse_mode="HTML")
    except ValueError:
        await message.answer(f"{ICON_CROSS} " + USER_NOT_FOUND_TEXT, parse_mode="HTML")


def _is_owner(uid: int) -> bool:
    return bool(OWNER_ID) and uid == OWNER_ID


@router.callback_query(F.data == "toggle_maintenance")
async def toggle_maintenance_callback(call: CallbackQuery):
    global MAINTENANCE_ON
    if not await can_bypass_maintenance(call.from_user.id):
        await call.answer("❌ Тех. перерыв может включать только создатель бота!", show_alert=True)
        return
    if MAINTENANCE_ON and TEST_MODE_ON:
        await call.answer("🧪 Включён тест режим. Выключите его, и тех. перерыв снимется сам.", show_alert=True)
        return
    MAINTENANCE_ON = not MAINTENANCE_ON
    await set_setting("maintenance_mode", "true" if MAINTENANCE_ON else "false")
    await alog(call.from_user.id, "maintenance", "", "включён" if MAINTENANCE_ON else "выключен")
    logging.warning(f"Технический перерыв {'ВКЛЮЧЁН' if MAINTENANCE_ON else 'выключен'} пользователем {call.from_user.id}")
    await call.answer(
        "🛠 Перерыв ВКЛЮЧЁН: бот закрыт для всех, кроме вас." if MAINTENANCE_ON else "🟢 Перерыв выключен, бот работает для всех.",
        show_alert=True
    )
    kb = await system_kb()
    try:
        await call.message.edit_reply_markup(reply_markup=kb)
    except Exception:
        pass


@router.callback_query(F.data == "rec_manage")
async def rec_manage(call: CallbackQuery):
    if not await is_main_admin(call.from_user.id):
        await call.answer("❌ Только главные админы.", show_alert=True)
        return
    rows = await _db_all("SELECT user_id FROM recruiters ORDER BY user_id")
    ids = [r[0] for r in rows]
    text = "🎯 <b>Ответственные по наборам</b>\n\nТолько они принимают и отклоняют анкеты в наборах (хелперы и искатели секреток).\n\n"
    if ids:
        names = await asyncio.gather(*[_plain_name(int(i)) for i in ids], return_exceptions=True)
        for idx, (uid, nm) in enumerate(zip(ids, names), 1):
            name_display = html.escape(nm) if isinstance(nm, str) else "Неизвестно"
            text += f"{idx}. <a href='tg://openmessage?user_id={uid}'>{uid}</a> - {name_display}\n"
    else:
        text += "<i>Список пуст: пока анкеты решают главные админы и стафф, как раньше. Как только добавите первого человека, решать смогут только ответственные.</i>\n"
    kb = InlineKeyboardMarkup(inline_keyboard=[
        [IB(text="➕ Добавить ответственного", callback_data="rec_add")],
        [IB(text="➖ Удалить ответственного", callback_data="rec_del")],
        [IB(text="🔙 Назад", callback_data="adm_access")],
    ])
    await call.message.edit_text(text, reply_markup=kb, parse_mode="HTML", link_preview_options=LinkPreviewOptions(is_disabled=True))
    await call.answer()

@router.callback_query(F.data == "rec_add")
async def rec_add_prompt(call: CallbackQuery, state: FSMContext):
    if not await is_main_admin(call.from_user.id): return
    await state.set_state(RecruiterStates.add_id)
    await call.message.answer("🎯 Введите <b>ID или @юзернейм</b> человека, который будет отвечать на анкеты в наборах:", parse_mode="HTML")
    await call.answer()

@router.message(RecruiterStates.add_id, F.text)
async def rec_add_proc(message: Message, state: FSMContext):
    if not await is_main_admin(message.from_user.id): return
    try:
        t_id = await resolve_user_one(message.text)
    except ValueError:
        await message.answer(f"{ICON_CROSS} " + USER_NOT_FOUND_TEXT, parse_mode="HTML")
        return
    await _db_exec("INSERT INTO recruiters (user_id) VALUES (%s) ON CONFLICT (user_id) DO NOTHING", (t_id,))
    invalidate_roles()
    await alog(message.from_user.id, "recruiter_add", f"ID {t_id}")
    await state.clear()
    await message.answer(
        f"{ICON_CHECK} Пользователь <code>{t_id}</code> теперь отвечает на анкеты в наборах. Остальные нажимать «Принять» и «Отклонить» больше не смогут.",
        reply_markup=await main_keyboard(message.from_user.id), parse_mode="HTML")
    try:
        await bot.send_message(t_id, "🎯 Вас назначили ответственным по наборам: теперь вы принимаете и отклоняете анкеты в теме заявок.", parse_mode="HTML")
    except Exception:
        pass

@router.callback_query(F.data == "rec_del")
async def rec_del_prompt(call: CallbackQuery, state: FSMContext):
    if not await is_main_admin(call.from_user.id): return
    await state.set_state(RecruiterStates.del_id)
    await call.message.answer("🎯 Введите <b>ID или @юзернейм</b> человека, которого нужно снять с ответственных по наборам:", parse_mode="HTML")
    await call.answer()

@router.message(RecruiterStates.del_id, F.text)
async def rec_del_proc(message: Message, state: FSMContext):
    if not await is_main_admin(message.from_user.id): return
    try:
        t_id = await resolve_user_one(message.text)
    except ValueError:
        await message.answer(f"{ICON_CROSS} " + USER_NOT_FOUND_TEXT, parse_mode="HTML")
        return
    await _db_exec("DELETE FROM recruiters WHERE user_id = %s", (t_id,))
    invalidate_roles()
    await alog(message.from_user.id, "recruiter_del", f"ID {t_id}")
    await state.clear()
    left = await _db_one("SELECT 1 FROM recruiters LIMIT 1")
    tail = "" if left else "\n⚠️ Список пуст: анкеты снова решают главные админы и стафф."
    await message.answer(f"{ICON_CHECK} Пользователь <code>{t_id}</code> снят с ответственных по наборам.{tail}",
                         reply_markup=await main_keyboard(message.from_user.id), parse_mode="HTML")

@router.callback_query(F.data == "tst_manage")
async def tst_manage(call: CallbackQuery):
    if not await is_main_admin(call.from_user.id):
        await call.answer("❌ Только главные админы.", show_alert=True)
        return
    ids = [r[0] for r in await _db_all("SELECT user_id FROM testers ORDER BY user_id")]
    text = ("🧪 <b>Тестеры</b>\n\nМогут пользоваться тестовыми командами в личке с ботом: "
            "<code>/htmltest</code>. Остальных возможностей админов у них нет.\n\n")
    if ids:
        names = await asyncio.gather(*[_plain_name(int(i)) for i in ids], return_exceptions=True)
        for idx, (uid, nm) in enumerate(zip(ids, names), 1):
            name_display = html.escape(nm) if isinstance(nm, str) else "Неизвестно"
            text += f"{idx}. <a href='tg://openmessage?user_id={uid}'>{uid}</a> - {name_display}\n"
    else:
        text += "<i>Список пуст.</i>\n"
    kb = InlineKeyboardMarkup(inline_keyboard=[
        [IB(text="➕ Добавить тестера", callback_data="tst_add")],
        [IB(text="➖ Удалить тестера", callback_data="tst_del")],
        [IB(text="🔙 Назад", callback_data="adm_access")],
    ])
    await call.message.edit_text(text, reply_markup=kb, parse_mode="HTML", link_preview_options=LinkPreviewOptions(is_disabled=True))
    await call.answer()

@router.callback_query(F.data == "tst_add")
async def tst_add_prompt(call: CallbackQuery, state: FSMContext):
    if not await is_main_admin(call.from_user.id): return
    await state.set_state(TesterStates.add_id)
    await call.message.answer("🧪 Введите <b>ID или @юзернейм</b> тестера:", parse_mode="HTML")
    await call.answer()

@router.message(TesterStates.add_id, F.text)
async def tst_add_proc(message: Message, state: FSMContext):
    if not await is_main_admin(message.from_user.id): return
    try:
        t_id = await resolve_user_one(message.text)
    except ValueError:
        await message.answer(f"{ICON_CROSS} " + USER_NOT_FOUND_TEXT, parse_mode="HTML")
        return
    await _db_exec("INSERT INTO testers (user_id) VALUES (%s) ON CONFLICT (user_id) DO NOTHING", (t_id,))
    invalidate_roles()
    await alog(message.from_user.id, "tester_add", f"ID {t_id}")
    await state.clear()
    await message.answer(f"{ICON_CHECK} Пользователь <code>{t_id}</code> теперь тестер.",
                         reply_markup=await main_keyboard(message.from_user.id), parse_mode="HTML")
    try:
        await bot.send_message(t_id, "🧪 Вас добавили в тестеры. В личке с ботом доступны тестовая команда /htmltest.", parse_mode="HTML")
    except Exception:
        pass

@router.callback_query(F.data == "tst_del")
async def tst_del_prompt(call: CallbackQuery, state: FSMContext):
    if not await is_main_admin(call.from_user.id): return
    await state.set_state(TesterStates.del_id)
    await call.message.answer("🧪 Введите <b>ID или @юзернейм</b> тестера, которого нужно убрать:", parse_mode="HTML")
    await call.answer()

@router.message(TesterStates.del_id, F.text)
async def tst_del_proc(message: Message, state: FSMContext):
    if not await is_main_admin(message.from_user.id): return
    try:
        t_id = await resolve_user_one(message.text)
    except ValueError:
        await message.answer(f"{ICON_CROSS} " + USER_NOT_FOUND_TEXT, parse_mode="HTML")
        return
    await _db_exec("DELETE FROM testers WHERE user_id = %s", (t_id,))
    invalidate_roles()
    await alog(message.from_user.id, "tester_del", f"ID {t_id}")
    await state.clear()
    await message.answer(f"{ICON_CHECK} Пользователь <code>{t_id}</code> больше не тестер.",
                         reply_markup=await main_keyboard(message.from_user.id), parse_mode="HTML")


# ----------------------------------------------------------------------
# ПЛАТНЫЕ УСЛУГИ: ОПЛАТА TELEGRAM STARS
# ----------------------------------------------------------------------
SHOP_DEFAULT_CHANNEL = "https://t.me/priceToHSecretss"

async def shop_channel_url() -> str:
    v = (await get_setting("shop_channel_url", SHOP_DEFAULT_CHANNEL)) or SHOP_DEFAULT_CHANNEL
    return v if v.startswith("http") else SHOP_DEFAULT_CHANNEL

def _db_all(sql: str, params=()):
    def _q():
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute(sql, params)
                return cur.fetchall()
    return asyncio.to_thread(_q)

def _db_one(sql: str, params=()):
    def _q():
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute(sql, params)
                return cur.fetchone()
    return asyncio.to_thread(_q)

def _db_exec(sql: str, params=()):
    def _q():
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute(sql, params)
                try:
                    return cur.fetchone()
                except psycopg2.ProgrammingError:
                    return None
    return asyncio.to_thread(_q)

async def shop_get_services(only_active: bool):
    sql = "SELECT id, title, description, kind, is_active FROM shop_services"
    if only_active:
        sql += " WHERE is_active = TRUE AND EXISTS (SELECT 1 FROM shop_tariffs t WHERE t.service_id = shop_services.id AND t.is_active = TRUE)"
    sql += " ORDER BY sort, id"
    return await _db_all(sql)

async def shop_get_service(sid: int):
    return await _db_one(
        "SELECT id, title, description, kind, is_active, addon_enabled, addon_title, addon_question, addon_stars "
        "FROM shop_services WHERE id = %s", (sid,)
    )

async def shop_get_tariffs(sid: int, only_active: bool):
    sql = "SELECT id, label, stars, days, is_active FROM shop_tariffs WHERE service_id = %s"
    if only_active:
        sql += " AND is_active = TRUE"
    sql += " ORDER BY sort, id"
    return await _db_all(sql, (sid,))

async def shop_get_tariff(tid: int):
    return await _db_one(
        "SELECT t.id, t.service_id, t.label, t.stars, t.days, t.is_active, s.title, s.kind, s.is_active, s.description, "
        "s.addon_enabled, s.addon_title, s.addon_question, s.addon_stars "
        "FROM shop_tariffs t JOIN shop_services s ON s.id = t.service_id WHERE t.id = %s", (tid,)
    )

def _tariff_addon(t):
    """Доп. услуга сервиса из строки shop_get_tariff: (title, question, stars) или None, если выключена/не настроена."""
    if t and t[10] and t[11] and t[12] and t[13] and int(t[13]) > 0:
        return t[11], t[12], int(t[13])
    return None

def _fmt_days(days) -> str:
    return "навсегда" if days is None else f"{days} дн."

# ----------------------------------------------------------------------
# ОБЯЗАТЕЛЬНАЯ ПОДПИСКА НА КАНАЛ + РЕФЕРАЛЬНАЯ СИСТЕМА + КОНКУРСЫ
# ----------------------------------------------------------------------
SUB_CHANNEL = "@beb1sa"   # обязательная подписка
SUB_CHANNEL_URL = "https://t.me/" + SUB_CHANNEL.lstrip("@")
REF_CONFIRM_MIN = 60        # через сколько минут после подписки приглашение подтверждается
REF_PENDING_DAYS = 7        # сколько дней ждём, пока приглашённый подпишется
REF_STEP = 10               # за каждых столько подтверждённых приглашённых
REF_REWARD_DAYS = 7         # выдаётся столько дней предссылок

# Включатели (по умолчанию ВЫКЛЮЧЕНЫ, включаются кнопками в админке: Рефералка)
_REF_CFG = {"gate": False}   # обязательная подписка на канал (по умолчанию выключена)

async def _ref_cfg_load():
    try:
        _REF_CFG["gate"] = True   # обязательная подписка всегда включена
    except Exception as e:
        logging.error(f"Не удалось прочитать настройку обязательной подписки: {e}")
    logging.info(f"Обязательная подписка: {'ВКЛ' if _REF_CFG['gate'] else 'выкл'}")

_SUB_CACHE: Dict[int, tuple] = {}
_SUB_ALERT = {"last": 0.0}
_STAFF_CACHE: Dict[int, tuple] = {}
_REF_SEEN: set = set()

async def _sub_infra_alert(reason: str):
    logging.error(f"Проверка подписки на {SUB_CHANNEL} не работает: {reason}")
    now = time.time()
    if OWNER_ID and now - _SUB_ALERT["last"] > 3600:
        _SUB_ALERT["last"] = now
        try:
            await bot.send_message(
                OWNER_ID,
                f"⚠️ <b>Не могу проверить подписку на {html.escape(SUB_CHANNEL)}.</b>\n<code>{html.escape(reason[:300])}</code>\n"
                "Бота я не закрыл: проверка временно пропускается. Убедитесь, что бот администратор канала.",
                parse_mode="HTML"
            )
        except Exception:
            pass

async def check_subscription(uid: int, fresh: bool = False):
    """True: подписан, False: нет, None: проверить не удалось (тогда пускаем, чтобы не запереть бота)."""
    now = time.time()
    c = _SUB_CACHE.get(uid)
    if c and not fresh and now - c[0] < (120 if c[1] else 5):
        return c[1]
    try:
        m = await bot.get_chat_member(SUB_CHANNEL, uid)
        ok = m.status in ("creator", "administrator", "member") or (m.status == "restricted" and bool(getattr(m, "is_member", True)))
    except TelegramRetryAfter:
        return None
    except TelegramBadRequest as e:
        low = str(e).lower()
        if "user not found" in low or "participant" in low:
            ok = False
        else:
            await _sub_infra_alert(str(e))
            return None
    except TelegramForbiddenError as e:
        await _sub_infra_alert(str(e))
        return None
    except Exception as e:
        logging.warning(f"Не удалось проверить подписку {uid}: {e}")
        return None
    if len(_SUB_CACHE) > 100000:
        _SUB_CACHE.clear()
    _SUB_CACHE[uid] = (now, ok)
    return ok

async def _is_staff_cached(uid: int) -> bool:
    now = time.time()
    c = _STAFF_CACHE.get(uid)
    if c and now - c[0] < 300:
        return c[1]
    try:
        v = bool(await is_support_member(uid))
    except Exception:
        v = False
    if len(_STAFF_CACHE) > 50000:
        _STAFF_CACHE.clear()
    _STAFF_CACHE[uid] = (now, v)
    return v

def _gate_text() -> str:
    return (
        "🔒 <b>Чтобы пользоваться ботом, подпишитесь на канал</b>\n\n"
        f"Канал: {html.escape(SUB_CHANNEL)}\nПосле подписки нажмите «Я подписался»."
    )

def _gate_kb():
    return InlineKeyboardMarkup(inline_keyboard=[
        [IB(text="📢 Подписаться", url=SUB_CHANNEL_URL)],
        [IB(text="✅ Я подписался", callback_data="subchk")],
    ])

class SubscriptionGateMiddleware(BaseMiddleware):
    """Без подписки на канал бот не работает (кроме /start, оплат и стаффа)."""
    def __init__(self):
        self.last_notice: Dict[int, float] = {}

    async def __call__(self, handler, event, data):
        user = data.get("event_from_user")
        if not _REF_CFG["gate"] or user is None or user.is_bot:
            return await handler(event, data)
        if isinstance(event, Message):
            if event.chat.type != "private" or event.successful_payment:
                return await handler(event, data)
            txt = (event.text or "").strip().lower()
            if txt.startswith(("/start", "/paysupport", "/refund")):
                return await handler(event, data)   # /start сам проверяет подписку после записи реферала
        elif isinstance(event, CallbackQuery):
            if event.data == "subchk" or (event.data or "").startswith("weblogin_") or event.message is None or event.message.chat.type != "private":
                return await handler(event, data)
        else:
            return await handler(event, data)
        if await _is_staff_cached(user.id):
            return await handler(event, data)
        ok = await check_subscription(user.id)
        if ok is not False:
            return await handler(event, data)
        # не подписан
        now = time.time()
        quiet = now - self.last_notice.get(user.id, 0.0) < 4
        if not quiet:
            self.last_notice[user.id] = now
            if len(self.last_notice) > 5000:
                self.last_notice = {u: t for u, t in self.last_notice.items() if now - t < 60}
        if isinstance(event, CallbackQuery):
            try:
                await event.answer("Сначала подпишитесь на канал.", show_alert=True)
            except Exception:
                pass
            if not quiet:
                try:
                    await bot.send_message(user.id, _gate_text(), reply_markup=_gate_kb(), parse_mode="HTML")
                except Exception:
                    pass
        elif not quiet:
            try:
                await event.answer(_gate_text(), reply_markup=_gate_kb(), parse_mode="HTML")
            except Exception:
                pass
        return

dp.message.middleware(SubscriptionGateMiddleware())
dp.callback_query.middleware(SubscriptionGateMiddleware())

async def _gate_for_start(message: Message) -> bool:
    """Для /start: пропускает подписанных и стафф, остальным показывает просьбу подписаться."""
    uid = message.from_user.id
    if not _REF_CFG["gate"]:
        return True
    if await _is_staff_cached(uid):
        return True
    ok = await check_subscription(uid, fresh=True)
    if ok is False:
        await message.answer(_gate_text(), reply_markup=_gate_kb(), parse_mode="HTML")
        return False
    return True

@router.callback_query(F.data == "subchk")
async def sub_check_cb(call: CallbackQuery, state: FSMContext):
    uid = call.from_user.id
    ok = await check_subscription(uid, fresh=True)
    if ok is False:
        await call.answer("Вы ещё не подписаны на канал.", show_alert=True)
        return
    try:
        await call.message.edit_text(f"{ICON_CHECK} <b>Подписка подтверждена, спасибо!</b>", parse_mode="HTML")
    except Exception:
        pass
    await call.answer()
    # человек пришёл с сайта в конкретный раздел: продолжаем с того места, где он остановился
    pend = _GO_PENDING.pop(uid, None)
    if pend and time.time() - pend[1] < _GO_TTL:
        try:
            fake = call.message.model_copy(update={"from_user": call.from_user}).as_(bot)
            await _go_run(fake, state, pend[0])
            return
        except Exception as e:
            logging.error(f"Не удалось продолжить переход с сайта ({pend[0]}) для {uid}: {e}", exc_info=True)
    try:
        await bot.send_message(uid, "Выберите нужный раздел на клавиатуре ниже.", reply_markup=await main_keyboard(uid))
    except Exception:
        pass


# ---------- промокоды: общая логика ----------
_PROMO_CODE_RE = re.compile(r"^[A-Z0-9_-]{3,24}$")
_PROMO_FAILS: dict = {}

def _disc(amount, pct) -> int:
    """Цена со скидкой в звёздах (округление к ближайшему, минимум 1 ⭐)."""
    return max(1, (int(amount) * (100 - int(pct)) + 50) // 100)

def _promo_rate_limited(uid: int) -> bool:
    now = time.time()
    lst = [t for t in _PROMO_FAILS.get(uid, []) if now - t < 600]
    _PROMO_FAILS[uid] = lst
    return len(lst) >= 5

def _promo_fail(uid: int):
    _PROMO_FAILS.setdefault(uid, []).append(time.time())

PROMO_HOLD_HOURS = 12        # сколько часов скидка закреплена за человеком после активации
PROMO_REMIND_EVERY = 3       # напоминания на 3, 6 и 9 часу (на 12-м только сообщение, что промокод ушёл)
_PROMO_HOLD_SQL = f"u.activated_at > CURRENT_TIMESTAMP - INTERVAL '{PROMO_HOLD_HOURS} hours'"

_PROMO_VALID_SQL = (
    "p.is_active = TRUE AND (p.expires_at IS NULL OR p.expires_at > CURRENT_TIMESTAMP) "
    "AND (p.service_id IS NULL OR p.service_id = %s) AND (p.tariff_id IS NULL OR p.tariff_id = %s)"
)

async def _best_promo(uid: int, service_id: int, tariff_id: int):
    """Лучший непотраченный промокод пользователя для тарифа: (id, code, percent) или None."""
    return await _db_one(
        "SELECT p.id, p.code, p.percent FROM shop_promo_users u JOIN shop_promos p ON p.id = u.promo_id "
        "WHERE u.user_id = %s AND u.used_at IS NULL AND " + _PROMO_HOLD_SQL + " AND " + _PROMO_VALID_SQL + " "
        "ORDER BY p.percent DESC, p.id LIMIT 1", (uid, service_id, tariff_id)
    )

async def _promo_valid_for(uid: int, promo_id: int, service_id: int, tariff_id: int):
    return await _db_one(
        "SELECT p.id, p.code, p.percent FROM shop_promo_users u JOIN shop_promos p ON p.id = u.promo_id "
        "WHERE u.user_id = %s AND p.id = %s AND u.used_at IS NULL AND " + _PROMO_HOLD_SQL + " AND " + _PROMO_VALID_SQL,
        (uid, promo_id, service_id, tariff_id)
    )

def _promo_deadline(activated_at, expires_at):
    """До какого момента скидка реально доступна: раньше из «закрепление 12 ч» и «срок самого промокода»."""
    d = activated_at + timedelta(hours=PROMO_HOLD_HOURS)
    return min(d, expires_at) if expires_at is not None else d

def _promo_short_lived(expires_at) -> bool:
    """Промокод закончится раньше, чем пройдёт срок закрепления."""
    return expires_at is not None and expires_at - datetime.now(timezone.utc) < timedelta(hours=PROMO_HOLD_HOURS)

def _next_midnight_msk():
    """Ближайшие 00:00 по Москве (в UTC-aware виде)."""
    now_msk = datetime.now(MSK_TZ)
    nxt = (now_msk + timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)
    return nxt.astimezone(timezone.utc)

def _redeem_promo_sync(uid: int, code: str, dry: bool = False):
    """Проверка и активация промокода. dry=True только проверяет, ничего не занимая.
    Возвращает (статус, строка_промокода, доп): доп это activated_at для «already» и время конца блокировки для «cooldown»."""
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT id, percent, service_id, expires_at, max_uses, uses, is_active, for_user FROM shop_promos WHERE code = %s"
                + ("" if dry else " FOR UPDATE"),
                (code,)
            )
            r = cur.fetchone()
            if not r:
                return "notfound", None, None
            pid, pct, sid, exp, mx, uses, active, fuser = r
            if fuser is not None and fuser != uid:
                return "notfound", None, None      # личный промокод: для остальных его как будто нет
            if not active:
                return "inactive", r, None
            now = datetime.now(timezone.utc)
            if exp is not None and exp <= now:
                return "expired", r, None
            cur.execute("SELECT until FROM shop_promo_cooldowns WHERE promo_id = %s AND user_id = %s", (pid, uid))
            c = cur.fetchone()
            if c:
                if c[0] > now:
                    return "cooldown", r, c[0]
                if not dry:
                    cur.execute("DELETE FROM shop_promo_cooldowns WHERE promo_id = %s AND user_id = %s", (pid, uid))
            cur.execute("SELECT used_at, activated_at FROM shop_promo_users WHERE promo_id = %s AND user_id = %s", (pid, uid))
            u = cur.fetchone()
            if u:
                return ("used" if u[0] else "already"), r, u[1]
            if mx is not None and (uses or 0) >= mx:
                return "exhausted", r, None
            if dry:
                return "ok", r, None
            cur.execute("INSERT INTO shop_promo_users (promo_id, user_id, reminders) VALUES (%s, %s, 0)", (pid, uid))
            cur.execute("UPDATE shop_promos SET uses = COALESCE(uses, 0) + 1 WHERE id = %s", (pid,))
            return "ok", r, None

def _revoke_promo_sync(pid: int, uid: int, cooldown: bool = True) -> bool:
    """Снимает неоплаченную активацию старше PROMO_HOLD_HOURS, возвращает её в лимит и (по желанию) блокирует код для человека до 00:00 МСК."""
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "DELETE FROM shop_promo_users WHERE promo_id = %s AND user_id = %s AND used_at IS NULL "
                f"AND activated_at <= CURRENT_TIMESTAMP - INTERVAL '{PROMO_HOLD_HOURS} hours' RETURNING 1",
                (pid, uid)
            )
            if not cur.fetchone():
                return False
            cur.execute("UPDATE shop_promos SET uses = GREATEST(COALESCE(uses, 0) - 1, 0) WHERE id = %s", (pid,))
            if cooldown:
                cur.execute(
                    "INSERT INTO shop_promo_cooldowns (promo_id, user_id, until) VALUES (%s, %s, %s) "
                    "ON CONFLICT (promo_id, user_id) DO UPDATE SET until = EXCLUDED.until",
                    (pid, uid, _next_midnight_msk())
                )
            return True

async def _promo_scope_title(service_id, promo_id=None) -> str:
    if service_id is None:
        return "все услуги"
    row = await _db_one("SELECT title FROM shop_services WHERE id = %s", (service_id,))
    title = row[0] if row else "удалённая услуга"
    if promo_id is not None:
        tr = await _db_one("SELECT t.label FROM shop_promos p JOIN shop_tariffs t ON t.id = p.tariff_id WHERE p.id = %s", (promo_id,))
        if tr:
            title += f", тариф «{tr[0]}»"
    return title

def _promo_status_message(res: str, extra=None, r=None) -> str:
    if res == "notfound":
        return f"{ICON_CROSS} Промокод не найден. Проверьте написание."
    if res in ("inactive", "expired"):
        return f"{ICON_CROSS} Этот промокод больше не действует."
    if res == "exhausted":
        return f"{ICON_CROSS} Лимит активаций этого промокода исчерпан."
    if res == "cooldown":
        when = extra.astimezone(MSK_TZ).strftime("%d.%m в %H:%M") if extra else "00:00"
        return (
            f"{ICON_CROSS} Этот промокод был закреплён за вами, но вы не оплатили покупку вовремя, и он вернулся в общий доступ. "
            f"Снова ввести его можно после {when} по МСК. Другие промокоды можно вводить сразу."
        )
    if res == "already":
        left = ""
        if extra:
            dl = _promo_deadline(extra, r[3] if r else None)
            h = (dl - datetime.now(timezone.utc)).total_seconds() / 3600
            left = f" Осталось примерно {max(1, int(h + 0.99))} ч."
        return f"{ICON_CHECK} Этот промокод уже закреплён за вами.{left} Скидка применится при оплате в «💎 Платные услуги»."
    if res == "used":
        return f"{ICON_CROSS} Вы уже использовали этот промокод."
    return f"{ICON_CROSS} Не удалось проверить промокод."

async def _promo_redeem_reply(message: Message, raw: str):
    """Шаг 1: проверяет код и показывает, что он даёт, с выбором «Активировать» / «Отказаться». Ничего не занимает."""
    uid = message.from_user.id
    code = (raw or "").strip().upper()
    if _promo_rate_limited(uid):
        await message.answer(f"{ICON_CROSS} Слишком много неверных попыток. Попробуйте через 10 минут.", parse_mode="HTML")
        return
    if not _PROMO_CODE_RE.match(code):
        # неверный формат подобрать нельзя, поэтому опечатка или нажатая кнопка меню не считаются попыткой подбора
        await message.answer(f"{ICON_CROSS} Промокод не найден. Он состоит из латинских букв и цифр, проверьте написание.", parse_mode="HTML")
        return
    res, r, extra = await asyncio.to_thread(_redeem_promo_sync, uid, code, True)
    if res != "ok":
        if res in ("notfound", "inactive", "expired"):
            _promo_fail(uid)
        await message.answer(_promo_status_message(res, extra, r), parse_mode="HTML")
        return
    scope = await _promo_scope_title(r[2], r[0])
    until = ("до " + r[3].astimezone(MSK_TZ).strftime("%d.%m.%Y %H:%M") + " МСК") if r[3] else "без срока"
    text = (
        f"🎟 <b>Промокод <code>{html.escape(code)}</code></b>\n\n"
        f"Скидка: <b>{r[1]}%</b>\n"
        f"Действует на: <b>{html.escape(scope)}</b>\n"
        f"Срок промокода: {until}\n"
        "Сработает на одну покупку.\n\n"
        + (
            f"Оплатите покупку в «💎 Платные услуги» до окончания срока промокода ({until.replace('до ', '')}), потом скидка пропадёт.\n\n"
            if _promo_short_lived(r[3]) else
            f"После активации скидка закрепляется за вами на <b>{PROMO_HOLD_HOURS} часов</b>: оплатите за это время в «💎 Платные услуги». "
            "Если не успеете, промокод вернётся в общий доступ.\n\n"
        ) +
        "Активировать?"
    )
    kb = InlineKeyboardMarkup(inline_keyboard=[
        [IB(text="✅ Активировать", callback_data=f"promo_ok_{r[0]}")],
        [IB(text="❌ Отказаться", callback_data="promo_no")],
    ])
    await message.answer(text, reply_markup=kb, parse_mode="HTML")

@router.callback_query(F.data.startswith("promo_ok_"))
async def promo_confirm(call: CallbackQuery):
    uid = call.from_user.id
    if await is_banned(uid):
        await call.answer()
        return
    try:
        pid = int(call.data.split("_")[2])
    except (IndexError, ValueError):
        await call.answer()
        return
    row = await _db_one("SELECT code FROM shop_promos WHERE id = %s", (pid,))
    if not row:
        await call.message.edit_text(f"{ICON_CROSS} Промокод не найден.", parse_mode="HTML")
        await call.answer()
        return
    res, r, extra = await asyncio.to_thread(_redeem_promo_sync, uid, row[0])
    if res != "ok":
        await call.message.edit_text(_promo_status_message(res, extra, r), parse_mode="HTML")
        await call.answer()
        return
    scope = await _promo_scope_title(r[2], r[0])
    until = ("до " + r[3].astimezone(MSK_TZ).strftime("%d.%m.%Y %H:%M") + " МСК") if r[3] else "без срока"
    await call.message.edit_text(
        f"{ICON_CHECK} <b>Промокод активирован!</b>\n\n"
        f"Скидка: <b>{r[1]}%</b> на: <b>{html.escape(scope)}</b>\n"
        f"Срок промокода: {until}\n\n"
        + (
            f"Оплатите покупку в «💎 Платные услуги» до окончания срока промокода ({until.replace('до ', '')}), скидка применится автоматически и сработает на одну покупку. "
            "После окончания срока она пропадёт."
            if _promo_short_lived(r[3]) else
            f"Скидка закреплена за вами на <b>{PROMO_HOLD_HOURS} часов</b>. Оплатите за это время в «💎 Платные услуги», она применится автоматически и сработает на одну покупку. "
            "Если не успеете, промокод вернётся в общий доступ, а вам его можно будет ввести снова только после 00:00 по МСК."
        ),
        parse_mode="HTML"
    )
    await call.answer("Промокод активирован")

@router.callback_query(F.data == "promo_no")
async def promo_decline(call: CallbackQuery):
    try:
        await call.message.edit_text("Хорошо, промокод не активирован. Его можно ввести позже командой /promocode.")
    except Exception:
        pass
    await call.answer()

# --- фоновая работа: напоминания и откат неоплаченных активаций ---
async def _promo_hold_pass():
    rows = await _db_all(
        "SELECT u.promo_id, u.user_id, u.activated_at, COALESCE(u.reminders, 0), p.code, p.percent, p.service_id, p.expires_at, p.is_active "
        "FROM shop_promo_users u JOIN shop_promos p ON p.id = u.promo_id WHERE u.used_at IS NULL"
    )
    now = datetime.now(timezone.utc)
    last_reminder = PROMO_HOLD_HOURS // PROMO_REMIND_EVERY - 1      # для 12 и 3: напоминания 1, 2, 3 (на 3, 6, 9 часу)
    for pid, uid, act, rem, code, pct, sid, exp, active in rows:
        hours = (now - act).total_seconds() / 3600
        valid = bool(active) and (exp is None or exp > now)
        if hours >= PROMO_HOLD_HOURS:
            done = await asyncio.to_thread(_revoke_promo_sync, pid, uid, valid)
            if done and valid:
                try:
                    await bot.send_message(
                        uid,
                        f"⌛ <b>Промокод <code>{html.escape(code)}</code> больше не ваш.</b>\n\n"
                        f"Вы не оплатили покупку в течение {PROMO_HOLD_HOURS} часов, поэтому он вернулся в общий доступ. "
                        "Ввести его снова можно будет только после 00:00 по МСК. Другие промокоды можно вводить в любой момент.",
                        parse_mode="HTML", disable_notification=is_night_time()
                    )
                except Exception as e:
                    logging.warning(f"Не удалось уведомить {uid} о снятии промокода: {e}")
            continue
        if not valid:
            continue
        due = int(hours // PROMO_REMIND_EVERY)
        if 1 <= due <= last_reminder and due > rem:
            # сколько реально осталось: меньше из закрепления и срока самого промокода
            left_real = (_promo_deadline(act, exp) - now).total_seconds() / 3600
            if left_real < 0.5:
                continue          # скоро всё равно закончится сам, напоминать бессмысленно
            left = max(1, round(left_real))
            await _db_exec(
                "UPDATE shop_promo_users SET reminders = %s WHERE promo_id = %s AND user_id = %s AND used_at IS NULL",
                (due, pid, uid)
            )
            try:
                scope = await _promo_scope_title(sid, pid)
                await bot.send_message(
                    uid,
                    f"🎟 Промокод <code>{html.escape(code)}</code> (скидка <b>{pct}%</b> на: {html.escape(scope)}) закреплён за вами ещё примерно на <b>{left} ч.</b>\n"
                    + ("Оплатите покупку в «💎 Платные услуги» до окончания срока промокода, потом скидка пропадёт."
                     if _promo_short_lived(exp) else
                     "Оплатите покупку в «💎 Платные услуги», иначе он вернётся в общий доступ."),
                    reply_markup=InlineKeyboardMarkup(inline_keyboard=[[IB(text="💎 Платные услуги", callback_data="shop_home")]]),
                    parse_mode="HTML", disable_notification=is_night_time()
                )
            except Exception as e:
                logging.warning(f"Не удалось отправить напоминание о промокоде {uid}: {e}")

async def promo_hold_worker():
    logging.info("Фоновый воркер закрепления промокодов запущен.")
    await asyncio.sleep(30)
    while True:
        try:
            await _promo_hold_pass()
        except Exception as err:
            logging.error(f"Ошибка в promo_hold_worker: {err}", exc_info=True)
        await asyncio.sleep(60)

_PROMO_CANCEL_KB = InlineKeyboardMarkup(inline_keyboard=[[IB(style="danger", text="❌ Отмена", callback_data="shop_promocancel")]])

@router.callback_query(F.data == "shop_promo")
async def shop_promo_button(call: CallbackQuery, state: FSMContext):
    if await is_banned(call.from_user.id):
        await call.answer()
        return
    await state.clear()
    await state.set_state(ShopUserStates.waiting_promo)
    await call.message.answer("🎟 Отправьте <b>промокод</b> одним сообщением:", reply_markup=_PROMO_CANCEL_KB, parse_mode="HTML")
    await call.answer()

@router.callback_query(F.data == "shop_promocancel")
async def shop_promo_cancel(call: CallbackQuery, state: FSMContext):
    await state.clear()
    try:
        await call.message.edit_text("Ввод промокода отменён.")
    except Exception:
        pass
    await call.answer()

@router.message(ShopUserStates.waiting_promo, F.text)
async def shop_promo_input(message: Message, state: FSMContext):
    await state.clear()
    if message.text.strip().startswith("/"):
        await message.answer("Ввод промокода отменён.")
        return
    await _promo_redeem_reply(message, message.text)

# ---------- пользователь ----------
async def _shop_home_screen(uid: int = 0):
    services = await shop_get_services(True)
    rows = []
    rows += [[IB(text=f"💎 {sv[1]}", callback_data=f"shop_s_{sv[0]}")] for sv in services]
    if not services:
        text = "💎 <b>Платные услуги</b>\n\nСейчас платных услуг в боте нет. Актуальные цены и способы оплаты смотрите в нашем канале."
        rows.append([IB(text="💳 Другие методы оплаты", url=await shop_channel_url())])
    else:
        text = "💎 <b>Платные услуги</b>\n\nВыберите услугу. Оплата в боте проходит через Telegram Stars ⭐."
        rows.append([IB(text="🎟 Ввести промокод", callback_data="shop_promo")])
    rows.append([IB(text="💖 Поддержать проект", callback_data="donate_menu")])
    return text, InlineKeyboardMarkup(inline_keyboard=rows)

@router.message(F.text.in_(btn_texts(BTN_SHOP)), F.chat.type == "private")
async def shop_open(message: Message, state: FSMContext):
    """Через бота ничего не продаётся: кнопка ведёт в канал с услугами и ценами."""
    await register_user(message.from_user.id)
    if await is_banned(message.from_user.id): return
    await state.clear()
    kb = InlineKeyboardMarkup(inline_keyboard=[[IB(text="💎 Открыть канал с услугами", url=SHOP_CHANNEL_LINK)]])
    await message.answer("💎 <b>Платные услуги</b>\n\nВсе услуги и цены в нашем канале.", reply_markup=kb, parse_mode="HTML")

@router.callback_query(F.data == "shop_home")
async def shop_home(call: CallbackQuery):
    text, kb = await _shop_home_screen(call.from_user.id)
    await call.message.edit_text(text, reply_markup=kb, parse_mode="HTML")
    await call.answer()

async def _shop_service_screen(uid: int, sid: int):
    """Экран услуги: (текст, клавиатура) или None, если услуга недоступна."""
    sv = await shop_get_service(sid)
    tariffs = await shop_get_tariffs(sid, True) if sv else []
    if not sv or not sv[4] or not tariffs:
        return None
    lines = [f"💎 <b>{html.escape(sv[1])}</b>"]
    if sv[2]:
        lines.append("\n" + html.escape(sv[2]))
    tpct = {}
    codes = {}
    for t in tariffs:
        pr_t = await _best_promo(uid, sid, t[0])
        tpct[t[0]] = pr_t[2] if pr_t else 0
        if pr_t:
            codes[pr_t[1]] = pr_t[2]
    lines.append("\n<b>Тарифы:</b>")
    for t in tariffs:
        pct = tpct[t[0]]
        if pct:
            lines.append(f"• {html.escape(t[1])}: <s>{t[2]}</s> <b>{_disc(t[2], pct)} ⭐</b>")
        else:
            lines.append(f"• {html.escape(t[1])}: {t[2]} ⭐")
    for code_, pct_ in codes.items():
        lines.append(f"\n🎟 Промокод <code>{html.escape(code_)}</code>: скидка <b>{pct_}%</b>")
    rows = [[IB(text=(f"{t[1]} — {_disc(t[2], tpct[t[0]])} ⭐ (−{tpct[t[0]]}%)" if tpct[t[0]] else f"{t[1]} — {t[2]} ⭐"), callback_data=f"shop_buy_{t[0]}")] for t in tariffs]
    rows.append([IB(text="🎟 Ввести промокод", callback_data="shop_promo")])
    rows.append([IB(text="💳 Другие методы оплаты", url=await shop_channel_url())])
    rows.append([IB(text="🔙 Назад", callback_data="shop_home")])
    return "\n".join(lines), InlineKeyboardMarkup(inline_keyboard=rows)

@router.callback_query(F.data.startswith("shop_s_"))
async def shop_service_view(call: CallbackQuery):
    if await is_banned(call.from_user.id):
        await call.answer()
        return
    sid = int(call.data.split("_")[2])
    screen = await _shop_service_screen(call.from_user.id, sid)
    if not screen:
        await call.answer("Эта услуга сейчас недоступна.", show_alert=True)
        return
    await call.message.edit_text(screen[0], reply_markup=screen[1], parse_mode="HTML")
    await call.answer()

async def _send_shop_invoice(chat_id: int, t, addon_taken: bool, promo=None):
    ad = _tariff_addon(t) if addon_taken else None
    desc = (f"{t[2]}" + (f". {t[9]}" if t[9] else ""))[:255] or t[2]
    # Stars (XTR): Telegram принимает в счёте ровно одну строку цены, поэтому допуслуга и скидка входят в общую сумму
    price_label = f"{t[6]}: {t[2]}"
    amount = int(t[3])
    if ad:
        desc = (f"{t[2]} + {ad[0]}" + (f". {t[9]}" if t[9] else ""))[:255]
        price_label = f"{t[2]} + {ad[0]}"
        amount += ad[2]
    promo_id = 0
    if promo:
        amount = _disc(amount, promo[2])
        promo_id = promo[0]
        price_label = f"{price_label} (-{promo[2]}%)"
        desc = (desc + f" Промокод {promo[1]}: скидка {promo[2]}%.")[:255]
    await bot.send_invoice(
        chat_id=chat_id,
        title=t[6][:32],
        description=desc,
        payload=f"shop:{t[0]}:{1 if ad else 0}:{promo_id}",
        currency="XTR",
        prices=[LabeledPrice(label=price_label[:60], amount=amount)],
        provider_token="",
    )

@router.callback_query(F.data.startswith("shop_buy_"))
async def shop_buy(call: CallbackQuery):
    if await is_banned(call.from_user.id):
        await call.answer()
        return
    tid = int(call.data.split("_")[2])
    t = await shop_get_tariff(tid)
    # t: id, service_id, label, stars, days, t_active, s_title, kind, s_active, s_desc, addon_enabled, addon_title, addon_question, addon_stars
    if not t or not t[5] or not t[8]:
        await call.answer("Этот тариф сейчас недоступен.", show_alert=True)
        return
    promo = await _best_promo(call.from_user.id, t[1], t[0])
    pct = promo[2] if promo else 0
    ad = _tariff_addon(t)
    if ad:
        # допуслуга: сначала спрашиваем, потом счёт
        base = int(t[3])
        tot_no = _disc(base, pct) if pct else base
        tot_yes = _disc(base + ad[2], pct) if pct else base + ad[2]
        delta = tot_yes - tot_no
        promo_line = f"\n🎟 Промокод <code>{html.escape(promo[1])}</code>: скидка {pct}%" if promo else ""
        text = (
            f"💎 <b>{html.escape(t[6])}</b> — {html.escape(t[2])}: <b>{tot_no} ⭐</b>{promo_line}\n\n"
            f"{html.escape(ad[1])}\n\n"
            f"➕ <b>{html.escape(ad[0])}</b>: +{delta} ⭐ (итого {tot_yes} ⭐)"
        )
        kb = InlineKeyboardMarkup(inline_keyboard=[
            [IB(text=f"✅ Да, {ad[0]} (+{delta} ⭐)"[:60], callback_data=f"shop_ad_{tid}_1")],
            [IB(text=f"➡️ Нет, только {t[2]} ({tot_no} ⭐)"[:60], callback_data=f"shop_ad_{tid}_0")],
            [IB(text="🔙 Назад", callback_data=f"shop_s_{t[1]}")],
        ])
        await call.message.edit_text(text, reply_markup=kb, parse_mode="HTML")
        await call.answer()
        return
    try:
        await _send_shop_invoice(call.from_user.id, t, False, promo)
    except Exception as e:
        logging.error(f"Не удалось выставить счёт Stars: {e}")
        await call.answer("Не удалось выставить счёт. Попробуйте позже.", show_alert=True)
        return
    await call.answer("Счёт отправлен ⬇️")

@router.callback_query(F.data.startswith("shop_ad_"))
async def shop_addon_choice(call: CallbackQuery):
    if await is_banned(call.from_user.id):
        await call.answer()
        return
    try:
        _, _, tid_s, choice = call.data.split("_")
        tid = int(tid_s)
    except ValueError:
        await call.answer()
        return
    t = await shop_get_tariff(tid)
    if not t or not t[5] or not t[8]:
        await call.answer("Этот тариф сейчас недоступен.", show_alert=True)
        return
    take = choice == "1"
    if take and not _tariff_addon(t):
        await call.answer("Эта опция сейчас недоступна. Откройте услугу заново.", show_alert=True)
        return
    promo = await _best_promo(call.from_user.id, t[1], t[0])
    try:
        await _send_shop_invoice(call.from_user.id, t, take, promo)
    except Exception as e:
        logging.error(f"Не удалось выставить счёт Stars (допуслуга): {e}")
        await call.answer("Не удалось выставить счёт. Попробуйте позже.", show_alert=True)
        return
    await call.answer("Счёт отправлен ⬇️")

@router.pre_checkout_query()
async def shop_pre_checkout(q: PreCheckoutQuery):
    try:
        if (q.invoice_payload or "").startswith("donate:") and q.currency == "XTR":
            try:
                want = int(q.invoice_payload.split(":")[1])
            except (IndexError, ValueError):
                want = -1
            if want == int(q.total_amount) and DONATE_MIN <= want <= DONATE_MAX:
                await q.answer(ok=True)
            else:
                await q.answer(ok=False, error_message="Сумма доната не совпадает. Откройте меню заново.")
            return
        if not (q.invoice_payload or "").startswith("shop:") or q.currency != "XTR":
            await q.answer(ok=False, error_message="Неизвестный счёт.")
            return
        parts = q.invoice_payload.split(":")
        tid = int(parts[1])
        addon_flag = len(parts) > 2 and parts[2] == "1"
        promo_id = int(parts[3]) if len(parts) > 3 else 0
        t = await shop_get_tariff(tid)
        if not t or not t[5] or not t[8]:
            await q.answer(ok=False, error_message="Эта услуга больше недоступна.")
            return
        expected = int(t[3])
        if addon_flag:
            ad = _tariff_addon(t)
            if not ad:
                await q.answer(ok=False, error_message="Эта опция больше недоступна. Откройте услугу заново.")
                return
            expected += ad[2]
        if promo_id:
            pr = await _promo_valid_for(q.from_user.id, promo_id, t[1], t[0])
            if not pr:
                await q.answer(ok=False, error_message="Промокод больше недействителен. Откройте услугу заново.")
                return
            expected = _disc(expected, pr[2])
        if expected != int(q.total_amount):
            await q.answer(ok=False, error_message="Цена изменилась. Откройте услугу заново.")
            return
        await q.answer(ok=True)
    except Exception as e:
        logging.error(f"Ошибка pre_checkout: {e}")
        try:
            await q.answer(ok=False, error_message="Техническая ошибка, попробуйте позже.")
        except Exception:
            pass

async def get_main_admin_ids() -> list:
    ids = set()
    if OWNER_ID:
        ids.add(OWNER_ID)
    try:
        rows = await _db_all("SELECT admin_id FROM main_admins")
        ids.update(r[0] for r in rows if r[0])
    except Exception as e:
        logging.error(f"Не удалось прочитать главных админов: {e}")
    return list(ids)

async def notify_admins_payment(text: str):
    for aid in await get_main_admin_ids():
        try:
            await bot.send_message(aid, text, parse_mode="HTML")
        except Exception as e:
            logging.warning(f"Не удалось отправить уведомление об оплате админу {aid}: {e}")


# ---------- «Спасибо проекту»: добровольные донаты Stars ----------
DONATE_MIN, DONATE_MAX = 1, 10000
DONATE_PRESETS = (5, 10, 15)

def _donate_kb():
    row = [IB(text=f"{n} ⭐", callback_data=f"don_{n}") for n in DONATE_PRESETS]
    return InlineKeyboardMarkup(inline_keyboard=[row, [IB(text="✏️ Своя сумма", callback_data="donate_custom")],
                                                 [IB(text="🔙 Назад", callback_data="shop_home")]])

_DONATE_TEXT = ("💖 <b>Поддержать проект</b>\n\n"
                "Это добровольный донат Telegram Stars: он ничего не покупает и не даёт доступа, это просто «спасибо» команде. "
                "Выберите сумму или введите свою.")

@router.callback_query(F.data == "donate_menu")
async def donate_menu(call: CallbackQuery, state: FSMContext):
    if await is_banned(call.from_user.id):
        await call.answer(); return
    await state.clear()
    await call.message.edit_text(_DONATE_TEXT, reply_markup=_donate_kb(), parse_mode="HTML")
    await call.answer()

async def _send_donate_invoice(chat_id: int, amount: int):
    await bot.send_invoice(
        chat_id=chat_id, title="Поддержка проекта", description="Добровольный донат команде. Спасибо! 💖",
        payload=f"donate:{amount}", currency="XTR", prices=[LabeledPrice(label="Донат", amount=amount)], provider_token="",
    )

@router.callback_query(F.data.regexp(r"^don_\d+$"))
async def donate_preset(call: CallbackQuery):
    if await is_banned(call.from_user.id):
        await call.answer(); return
    n = int(call.data.split("_")[1])
    if n not in DONATE_PRESETS:
        await call.answer(); return
    await call.answer()
    await _send_donate_invoice(call.message.chat.id, n)

@router.callback_query(F.data == "donate_custom")
async def donate_custom(call: CallbackQuery, state: FSMContext):
    if await is_banned(call.from_user.id):
        await call.answer(); return
    await state.set_state(ShopUserStates.waiting_donate)
    kb = InlineKeyboardMarkup(inline_keyboard=[[IB(style="danger", text="🔙 Отмена", callback_data="donate_menu")]])
    await call.message.edit_text(f"✏️ Введите сумму в звёздах целым числом (от {DONATE_MIN} до {DONATE_MAX}).", reply_markup=kb, parse_mode="HTML")
    await call.answer()

@router.message(ShopUserStates.waiting_donate, F.text, F.chat.type == "private")
async def donate_custom_amount(message: Message, state: FSMContext):
    t = (message.text or "").strip().replace(" ", "")
    if not re.fullmatch(r"\d{1,5}", t) or not (DONATE_MIN <= int(t) <= DONATE_MAX):
        await message.answer(f"{ICON_CROSS} Нужно целое число от {DONATE_MIN} до {DONATE_MAX}. Попробуйте ещё раз:", parse_mode="HTML")
        return
    await state.clear()
    await _send_donate_invoice(message.chat.id, int(t))

async def _process_donation(message: Message, sp, is_test: bool):
    user = message.from_user
    charge_id = sp.telegram_payment_charge_id
    try:
        row = await _db_exec(
            "INSERT INTO shop_payments (user_id, service_id, tariff_id, service_title, tariff_label, stars, charge_id, status, kind) "
            "VALUES (%s, NULL, NULL, %s, %s, %s, %s, %s, 'donation') ON CONFLICT (charge_id) DO NOTHING RETURNING id",
            (user.id, "Поддержка проекта", "Донат", sp.total_amount, charge_id, "test" if is_test else "paid"))
    except Exception as e:
        logging.error(f"Не удалось записать донат {charge_id}: {e}")
        await notify_admins_payment(f"🚨 <b>Донат не записался в базу!</b>\n{get_user_mention(user)} (<code>{user.id}</code>), {sp.total_amount} ⭐\n"
                                    f"Платёж: <code>{html.escape(charge_id)}</code>")
        await message.answer("💖 Спасибо за поддержку!", parse_mode="HTML")
        return
    if not row:
        return
    await message.answer(f"💖 <b>Спасибо за поддержку!</b>\nВаш донат: <b>{sp.total_amount} ⭐</b>. Нам очень приятно.", parse_mode="HTML")
    who = f"{get_user_mention(user)}" + (f" (@{user.username})" if user.username else "") + f", ID <code>{user.id}</code>"
    await notify_admins_payment(f"💖 <b>{'🧪 ТЕСТ. ' if is_test else ''}Донат</b>\n{who}\nСумма: <b>{sp.total_amount} ⭐</b>\nПлатёж: <code>{html.escape(charge_id)}</code>")

@router.message(F.successful_payment)
async def shop_successful_payment(message: Message, state: FSMContext):
    await _process_shop_payment(message, message.successful_payment, False, state)

async def _process_shop_payment(message: Message, sp, is_test: bool, state: FSMContext = None):
    tag = "🧪 ТЕСТ. " if is_test else ""
    user = message.from_user
    payload = sp.invoice_payload or ""
    if payload.startswith("donate:"):
        await _process_donation(message, sp, is_test)
        return
    charge_id = sp.telegram_payment_charge_id
    addon_flag = False
    promo_id = 0
    try:
        _parts = payload.split(":")
        tid = int(_parts[1]) if payload.startswith("shop:") else 0
        addon_flag = len(_parts) > 2 and _parts[2] == "1"
        promo_id = int(_parts[3]) if len(_parts) > 3 else 0
    except (IndexError, ValueError):
        tid = 0
    t = await shop_get_tariff(tid) if tid else None
    # допуслуга: берём название из услуги, цену из реально оплаченной суммы
    addon_title = None
    addon_stars = 0
    if addon_flag and t:
        addon_title = t[11] or "Доп. услуга"
        _ad_cfg = _tariff_addon(t)
        addon_stars = _ad_cfg[2] if _ad_cfg else max(0, int(sp.total_amount) - int(t[3]))
    promo_code, promo_pct = None, 0
    if promo_id:
        try:
            _pr = await _db_one("SELECT code, percent FROM shop_promos WHERE id = %s", (promo_id,))
            if _pr:
                promo_code, promo_pct = _pr
        except Exception as e:
            logging.error(f"Не удалось прочитать промокод платежа: {e}")
    rec_kind = t[7] if t else None
    rec_grant = None
    svc_title = t[6] if t else "удалённая услуга"
    label = t[2] if t else "?"
    sid = t[1] if t else None

    # фиксируем платёж первым делом; дубль по charge_id пропускаем
    try:
        row = await _db_exec(
            "INSERT INTO shop_payments (user_id, service_id, tariff_id, service_title, tariff_label, stars, charge_id, status, addon_title, addon_stars, promo_code, discount_pct, kind, grant_days) "
            "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s) ON CONFLICT (charge_id) DO NOTHING RETURNING id",
            (user.id, sid, tid or None, svc_title, label, sp.total_amount, charge_id, "test" if is_test else "paid", addon_title, addon_stars, promo_code, promo_pct, rec_kind, rec_grant)
        )
    except Exception as e:
        logging.error(f"Не удалось записать платёж {charge_id}: {e}")
        await notify_admins_payment(
            f"🚨 <b>Оплата Stars не записалась в базу!</b>\nПользователь: {get_user_mention(user)} (<code>{user.id}</code>)\n"
            f"Сумма: {sp.total_amount} ⭐\nПлатёж: <code>{html.escape(charge_id)}</code>\nНужна ручная обработка."
        )
        await message.answer("✅ Оплата получена! Если доступ не появился, напишите администрации, мы всё проверим.", parse_mode="HTML")
        return
    if not row:
        return  # этот платёж уже обработан
    if promo_id:
        try:
            await _db_exec(
                "UPDATE shop_promo_users SET used_at = CURRENT_TIMESTAMP WHERE promo_id = %s AND user_id = %s AND used_at IS NULL",
                (promo_id, user.id)
            )
        except Exception as e:
            logging.error(f"Не удалось отметить промокод использованным: {e}")

    who = f"{get_user_mention(user)}" + (f" (@{user.username})" if user.username else "") + f", ID <code>{user.id}</code>"
    addon_note = f"\n➕ <b>Доп. услуга: {html.escape(addon_title)}</b> (+{addon_stars} ⭐) — <b>ВЗЯТА</b>" if addon_title else ""
    addon_user = f"\nДоп. услуга: <b>{html.escape(addon_title)}</b>." if addon_title else ""
    promo_note = f"\n🎟 Промокод: <b>{html.escape(promo_code)}</b> (−{promo_pct}%)" if promo_code else ""
    await message.answer(
        f"✅ <b>Оплата получена!</b>\n\nУслуга: <b>{html.escape(svc_title)}</b> — {html.escape(label)}.{addon_user}\n"
        "Администрация скоро свяжется с вами. Если не напишем в течение суток, обратитесь через «Задать вопрос».",
        parse_mode="HTML"
    )
    await notify_admins_payment(
        f"💎 <b>{tag}Оплата Stars</b>\n{who}\nУслуга: <b>{html.escape(svc_title)}</b> — {html.escape(label)}\n"
        f"Сумма: <b>{sp.total_amount} ⭐</b>{addon_note}{promo_note}\n⚠️ Услуга не привязана к боту: нужно выдать вручную.\nПлатёж: <code>{html.escape(charge_id)}</code>"
    )


async def _testpay_list_text() -> str:
    rows = await _db_all(
        "SELECT t.id, s.title, t.label, t.stars, s.kind FROM shop_tariffs t JOIN shop_services s ON s.id = t.service_id ORDER BY s.sort, s.id, t.sort, t.id"
    )
    lines = [f"<code>/testpay {r[0]}</code> — {html.escape(r[1])}: {html.escape(r[2])}, {r[3]} ⭐" for r in rows]
    lines.append("\nС допуслугой: <code>/testpay НОМЕР 1</code> (если у услуги она включена).")
    lines.append("С вашим промокодом: добавьте слово <code>promo</code>, например <code>/testpay НОМЕР promo</code>.")
    return ("🧪 <b>Тест оплаты без звёзд</b>\nИмитирует успешную оплату выбранного тарифа: запись в историю, уведомления вам и админам.\n\n"
            + ("\n".join(lines) if rows else "Тарифов пока нет."))

@router.message(Command("paysupport"), F.chat.type == "private")
async def cmd_paysupport(message: Message):
    url = await shop_channel_url()
    await message.answer(
        "💬 <b>Поддержка по оплатам</b>\n\nВопросы по оплате и возвратам: нажмите «Задать вопрос» в меню бота "
        f"и укажите номер платежа или напишите нам. Цены и другие способы оплаты: {html.escape(url)}",
        parse_mode="HTML", link_preview_options=LinkPreviewOptions(is_disabled=True)
    )


# ---------- админка ----------
async def _shopa_menu_screen():
    services = await shop_get_services(False)
    rows = []
    for sv in services:
        mark = "🟢" if sv[4] else "⏸"
        rows.append([IB(text=f"{mark} {sv[1]}"[:60], callback_data=f"shopa_svc_{sv[0]}")])
    rows.append([IB(text="➕ Добавить услугу", callback_data="shopa_new")])
    rows.append([IB(text="🎟 Промокоды", callback_data="shopp_menu")])
    rows.append([IB(text="🔗 Ссылка на канал прайса", callback_data="shopa_chan"),
                 IB(text="🧾 Последние оплаты", callback_data="shopa_hist")])
    rows.append([IB(text="🔙 Назад в админку", callback_data="back_to_adm")])
    text = (
        "💎 <b>Платные услуги (Telegram Stars)</b>\n\n"
        "Здесь вы задаёте услуги и цены в звёздах. После оплаты бот присылает вам уведомление, "
        "дальнейшее вы выдаёте вручную.\n"
        "🟢 включена, ⏸ выключена или без активных тарифов."
    )
    return text, InlineKeyboardMarkup(inline_keyboard=rows)

@router.callback_query(F.data == "shopa_menu")
async def shopa_menu(call: CallbackQuery, state: FSMContext):
    if not await is_main_admin(call.from_user.id): return
    await state.clear()
    text, kb = await _shopa_menu_screen()
    await call.message.edit_text(text, reply_markup=kb, parse_mode="HTML")
    await call.answer()

async def _shopa_service_screen(sid: int):
    sv = await shop_get_service(sid)
    if not sv:
        return None, None
    tariffs = await shop_get_tariffs(sid, False)
    lines = [
        f"💎 <b>{html.escape(sv[1])}</b> {'🟢' if sv[4] else '⏸ выключена'}",
        "Тип: обычная услуга (только уведомление)",
        f"Описание: {html.escape(sv[2]) if sv[2] else '—'}",
        "",
        "<b>Тарифы:</b>",
    ]
    rows = []
    if not tariffs:
        lines.append("<i>— пока нет —</i>")
    for t in tariffs:
        extra = ""
        lines.append(f"{'🟢' if t[4] else '⏸'} {html.escape(t[1])}: {t[2]} ⭐{extra}")
        rows.append([IB(text=f"{'🟢' if t[4] else '⏸'} {t[1]} — {t[2]} ⭐"[:60], callback_data=f"shopa_tf_{t[0]}")])
    rows.append([IB(text="➕ Добавить тариф", callback_data=f"shopa_ta_{sid}")])
    rows.append([IB(text="✏ Название", callback_data=f"shopa_et_{sid}"), IB(text="✏ Описание", callback_data=f"shopa_ed_{sid}")])
    rows.append([IB(text="⏯ Вкл/выкл услугу", callback_data=f"shopa_tg_{sid}")])
    if True:
        if sv[6] and sv[8]:
            ad_state = "🟢" if sv[5] else "⏸"
            ad_btn = f"{ad_state} Допуслуга: {sv[6]}"[:60]
        else:
            ad_btn = "➕ Допуслуга (не настроена)"
        rows.append([IB(text=ad_btn, callback_data=f"shopa_ao_{sid}")])
        rows.append([IB(text="🗑 Удалить услугу", callback_data=f"shopa_dl_{sid}")])
    rows.append([IB(text="🔙 К услугам", callback_data="shopa_menu")])
    return "\n".join(lines), InlineKeyboardMarkup(inline_keyboard=rows)

async def _show_service(call_or_msg, sid: int, edit: bool = True):
    text, kb = await _shopa_service_screen(sid)
    if not text:
        return
    if edit and isinstance(call_or_msg, CallbackQuery):
        await call_or_msg.message.edit_text(text, reply_markup=kb, parse_mode="HTML")
    else:
        msg = call_or_msg.message if isinstance(call_or_msg, CallbackQuery) else call_or_msg
        await msg.answer(text, reply_markup=kb, parse_mode="HTML")

@router.callback_query(F.data.startswith("shopa_svc_"))
async def shopa_service(call: CallbackQuery, state: FSMContext):
    if not await is_main_admin(call.from_user.id): return
    await state.clear()
    await _show_service(call, int(call.data.split("_")[2]))
    await call.answer()

def _shopa_cancel_kb(back: str):
    return InlineKeyboardMarkup(inline_keyboard=[[IB(style="danger", text="❌ Отменить", callback_data=back)]])

@router.callback_query(F.data == "shopa_new")
async def shopa_new(call: CallbackQuery, state: FSMContext):
    if not await is_main_admin(call.from_user.id): return
    await state.set_state(ShopAdminStates.new_title)
    await call.message.answer("➕ Отправьте <b>название услуги</b> (до 32 символов), например «Реклама в канале»:", reply_markup=_shopa_cancel_kb("shopa_menu"), parse_mode="HTML")
    await call.answer()

@router.message(ShopAdminStates.new_title, F.text)
async def shopa_new_title(message: Message, state: FSMContext):
    if not await is_main_admin(message.from_user.id): return
    title = message.text.strip()
    if not title or len(title) > 32:
        await message.answer(f"{ICON_CROSS} Название должно быть от 1 до 32 символов. Отправьте ещё раз.", parse_mode="HTML")
        return
    await state.update_data(title=title)
    await state.set_state(ShopAdminStates.new_desc)
    await message.answer("Отправьте <b>описание</b> услуги (до 600 символов) или «-», если описание не нужно:", reply_markup=_shopa_cancel_kb("shopa_menu"), parse_mode="HTML")

@router.message(ShopAdminStates.new_desc, F.text)
async def shopa_new_desc(message: Message, state: FSMContext):
    if not await is_main_admin(message.from_user.id): return
    desc = message.text.strip()
    if desc == "-":
        desc = ""
    if len(desc) > 600:
        await message.answer(f"{ICON_CROSS} Описание длиннее 600 символов. Сократите и отправьте ещё раз.", parse_mode="HTML")
        return
    data = await state.get_data()
    await state.clear()
    row = await _db_exec(
        "INSERT INTO shop_services (title, description, kind, is_active, sort) VALUES (%s, %s, 'custom', TRUE, (SELECT COALESCE(MAX(sort), 0) + 1 FROM shop_services)) RETURNING id",
        (data["title"], desc)
    )
    await message.answer(f"{ICON_CHECK} Услуга создана. Теперь добавьте тарифы (цены в звёздах).", parse_mode="HTML")
    await _show_service(message, row[0], edit=False)

@router.callback_query(F.data.startswith("shopa_et_"))
async def shopa_edit_title(call: CallbackQuery, state: FSMContext):
    if not await is_main_admin(call.from_user.id): return
    sid = int(call.data.split("_")[2])
    await state.set_state(ShopAdminStates.edit_title)
    await state.update_data(sid=sid)
    await call.message.answer("✏ Отправьте новое <b>название</b> (до 32 символов):", reply_markup=_shopa_cancel_kb(f"shopa_svc_{sid}"), parse_mode="HTML")
    await call.answer()

@router.message(ShopAdminStates.edit_title, F.text)
async def shopa_edit_title_proc(message: Message, state: FSMContext):
    if not await is_main_admin(message.from_user.id): return
    title = message.text.strip()
    if not title or len(title) > 32:
        await message.answer(f"{ICON_CROSS} Название должно быть от 1 до 32 символов.", parse_mode="HTML")
        return
    sid = (await state.get_data())["sid"]
    await state.clear()
    await _db_exec("UPDATE shop_services SET title = %s WHERE id = %s", (title, sid))
    await _show_service(message, sid, edit=False)

@router.callback_query(F.data.startswith("shopa_ed_"))
async def shopa_edit_desc(call: CallbackQuery, state: FSMContext):
    if not await is_main_admin(call.from_user.id): return
    sid = int(call.data.split("_")[2])
    await state.set_state(ShopAdminStates.edit_desc)
    await state.update_data(sid=sid)
    await call.message.answer("✏ Отправьте новое <b>описание</b> (до 600 символов) или «-», чтобы очистить:", reply_markup=_shopa_cancel_kb(f"shopa_svc_{sid}"), parse_mode="HTML")
    await call.answer()

@router.message(ShopAdminStates.edit_desc, F.text)
async def shopa_edit_desc_proc(message: Message, state: FSMContext):
    if not await is_main_admin(message.from_user.id): return
    desc = message.text.strip()
    if desc == "-":
        desc = ""
    if len(desc) > 600:
        await message.answer(f"{ICON_CROSS} Описание длиннее 600 символов.", parse_mode="HTML")
        return
    sid = (await state.get_data())["sid"]
    await state.clear()
    await _db_exec("UPDATE shop_services SET description = %s WHERE id = %s", (desc, sid))
    await _show_service(message, sid, edit=False)

@router.callback_query(F.data.startswith("shopa_tg_"))
async def shopa_toggle(call: CallbackQuery):
    if not await is_main_admin(call.from_user.id): return
    sid = int(call.data.split("_")[2])
    await _db_exec("UPDATE shop_services SET is_active = NOT is_active WHERE id = %s", (sid,))
    await _show_service(call, sid)
    await call.answer("Готово")

@router.callback_query(F.data.startswith("shopa_dl_"))
async def shopa_delete_ask(call: CallbackQuery):
    if not await is_main_admin(call.from_user.id): return
    sid = int(call.data.split("_")[2])
    kb = InlineKeyboardMarkup(inline_keyboard=[[
        IB(text="🗑 Да, удалить", callback_data=f"shopa_dly_{sid}"),
        IB(text="❌ Нет", callback_data=f"shopa_svc_{sid}")
    ]])
    await call.message.edit_text("Удалить услугу вместе со всеми тарифами? История оплат останется.", reply_markup=kb, parse_mode="HTML")
    await call.answer()

@router.callback_query(F.data.startswith("shopa_dly_"))
async def shopa_delete(call: CallbackQuery):
    if not await is_main_admin(call.from_user.id): return
    sid = int(call.data.split("_")[2])
    await _db_exec("DELETE FROM shop_services WHERE id = %s", (sid,))
    text, kb = await _shopa_menu_screen()
    await call.message.edit_text(text, reply_markup=kb, parse_mode="HTML")
    await call.answer("Удалено")

# тарифы
@router.callback_query(F.data.startswith("shopa_ta_"))
async def shopa_tariff_add(call: CallbackQuery, state: FSMContext):
    if not await is_main_admin(call.from_user.id): return
    sid = int(call.data.split("_")[2])
    await state.set_state(ShopAdminStates.tar_label)
    await state.update_data(sid=sid)
    await call.message.answer(
        "➕ Отправьте <b>название тарифа</b> (до 30 символов), например «Неделя» или «1 день»:",
        reply_markup=_shopa_cancel_kb(f"shopa_svc_{sid}"), parse_mode="HTML"
    )
    await call.answer()

@router.message(ShopAdminStates.tar_label, F.text)
async def shopa_tariff_label(message: Message, state: FSMContext):
    if not await is_main_admin(message.from_user.id): return
    label = message.text.strip()
    if not label or len(label) > 30:
        await message.answer(f"{ICON_CROSS} Название тарифа: от 1 до 30 символов.", parse_mode="HTML")
        return
    await state.update_data(label=label)
    await state.set_state(ShopAdminStates.tar_price)
    await message.answer("Отправьте <b>цену в звёздах</b> целым числом (от 1 до 100000):", parse_mode="HTML")

def _parse_stars(text: str):
    t = (text or "").strip()
    if not t.isdigit():
        return None
    v = int(t)
    return v if 1 <= v <= 100000 else None

@router.message(ShopAdminStates.tar_price, F.text)
async def shopa_tariff_price(message: Message, state: FSMContext):
    if not await is_main_admin(message.from_user.id): return
    stars = _parse_stars(message.text)
    if stars is None:
        await message.answer(f"{ICON_CROSS} Нужно целое число от 1 до 100000.", parse_mode="HTML")
        return
    data = await state.get_data()
    sv = await shop_get_service(data["sid"])
    if not sv:
        await state.clear()
        return
    await state.clear()
    await _db_exec(
        "INSERT INTO shop_tariffs (service_id, label, stars, days, is_active, sort) "
        "VALUES (%s, %s, %s, NULL, TRUE, (SELECT COALESCE(MAX(sort), 0) + 1 FROM shop_tariffs WHERE service_id = %s))",
        (data["sid"], data["label"], stars, data["sid"])
    )
    await _show_service(message, data["sid"], edit=False)

@router.message(ShopAdminStates.tar_days, F.text)
async def shopa_tariff_days(message: Message, state: FSMContext):
    if not await is_main_admin(message.from_user.id): return
    t = message.text.strip()
    if t.isdigit() and 1 <= int(t) <= 3650:
        days = int(t)
    else:
        await message.answer(f"{ICON_CROSS} Нужно число дней от 1 до 3650.", parse_mode="HTML")
        return
    data = await state.get_data()
    await state.clear()
    await _db_exec(
        "INSERT INTO shop_tariffs (service_id, label, stars, days, is_active, sort) "
        "VALUES (%s, %s, %s, %s, TRUE, (SELECT COALESCE(MAX(sort), 0) + 1 FROM shop_tariffs WHERE service_id = %s))",
        (data["sid"], data["label"], data["stars"], days, data["sid"])
    )
    await _show_service(message, data["sid"], edit=False)

@router.callback_query(F.data.startswith("shopa_tf_"))
async def shopa_tariff_menu(call: CallbackQuery, state: FSMContext):
    if not await is_main_admin(call.from_user.id): return
    await state.clear()
    tid = int(call.data.split("_")[2])
    t = await shop_get_tariff(tid)
    if not t:
        await call.answer("Тариф не найден.", show_alert=True)
        return
    extra = ""
    text = f"✏ <b>{html.escape(t[6])}</b> — тариф «{html.escape(t[2])}»\nЦена: <b>{t[3]} ⭐</b>{extra}\nСтатус: {'🟢 включён' if t[5] else '⏸ выключен'}"
    kb = InlineKeyboardMarkup(inline_keyboard=[
        [IB(text="💰 Изменить цену", callback_data=f"shopa_tp_{tid}"), IB(text="🏷 Название", callback_data=f"shopa_tl_{tid}")],
        [IB(text="⏯ Вкл/выкл", callback_data=f"shopa_tt_{tid}"), IB(text="🗑 Удалить", callback_data=f"shopa_td_{tid}")],
        [IB(text="🔙 К услуге", callback_data=f"shopa_svc_{t[1]}")],
    ])
    await call.message.edit_text(text, reply_markup=kb, parse_mode="HTML")
    await call.answer()

@router.callback_query(F.data.startswith("shopa_tp_"))
async def shopa_tariff_price_ask(call: CallbackQuery, state: FSMContext):
    if not await is_main_admin(call.from_user.id): return
    tid = int(call.data.split("_")[2])
    await state.set_state(ShopAdminStates.tar_edit_price)
    await state.update_data(tid=tid)
    await call.message.answer("💰 Отправьте новую <b>цену в звёздах</b> (целое число). Тариф после этого включится:", reply_markup=_shopa_cancel_kb(f"shopa_tf_{tid}"), parse_mode="HTML")
    await call.answer()

@router.message(ShopAdminStates.tar_edit_price, F.text)
async def shopa_tariff_price_proc(message: Message, state: FSMContext):
    if not await is_main_admin(message.from_user.id): return
    stars = _parse_stars(message.text)
    if stars is None:
        await message.answer(f"{ICON_CROSS} Нужно целое число от 1 до 100000.", parse_mode="HTML")
        return
    tid = (await state.get_data())["tid"]
    await state.clear()
    row = await _db_exec("UPDATE shop_tariffs SET stars = %s, is_active = TRUE WHERE id = %s RETURNING service_id", (stars, tid))
    if row:
        await _show_service(message, row[0], edit=False)

@router.callback_query(F.data.startswith("shopa_tl_"))
async def shopa_tariff_label_ask(call: CallbackQuery, state: FSMContext):
    if not await is_main_admin(call.from_user.id): return
    tid = int(call.data.split("_")[2])
    await state.set_state(ShopAdminStates.tar_edit_label)
    await state.update_data(tid=tid)
    await call.message.answer("🏷 Отправьте новое <b>название тарифа</b> (до 30 символов):", reply_markup=_shopa_cancel_kb(f"shopa_tf_{tid}"), parse_mode="HTML")
    await call.answer()

@router.message(ShopAdminStates.tar_edit_label, F.text)
async def shopa_tariff_label_proc(message: Message, state: FSMContext):
    if not await is_main_admin(message.from_user.id): return
    label = message.text.strip()
    if not label or len(label) > 30:
        await message.answer(f"{ICON_CROSS} Название тарифа: от 1 до 30 символов.", parse_mode="HTML")
        return
    tid = (await state.get_data())["tid"]
    await state.clear()
    row = await _db_exec("UPDATE shop_tariffs SET label = %s WHERE id = %s RETURNING service_id", (label, tid))
    if row:
        await _show_service(message, row[0], edit=False)

@router.callback_query(F.data.startswith("shopa_tt_"))
async def shopa_tariff_toggle(call: CallbackQuery):
    if not await is_main_admin(call.from_user.id): return
    tid = int(call.data.split("_")[2])
    row = await _db_exec("UPDATE shop_tariffs SET is_active = NOT is_active WHERE id = %s RETURNING service_id", (tid,))
    if row:
        await _show_service(call, row[0])
    await call.answer("Готово")

@router.callback_query(F.data.startswith("shopa_td_"))
async def shopa_tariff_delete(call: CallbackQuery):
    if not await is_main_admin(call.from_user.id): return
    tid = int(call.data.split("_")[2])
    row = await _db_exec("DELETE FROM shop_tariffs WHERE id = %s RETURNING service_id", (tid,))
    if row:
        await _show_service(call, row[0])
    await call.answer("Удалено")

# допуслуга (предлагается после выбора тарифа)
async def _shopa_addon_screen(sid: int):
    sv = await shop_get_service(sid)
    if not sv:
        return None, None
    configured = bool(sv[6] and sv[7] and sv[8])
    if configured:
        text = (
            f"➕ <b>Допуслуга для «{html.escape(sv[1])}»</b> {'🟢 включена' if sv[5] else '⏸ выключена'}\n\n"
            f"Название: <b>{html.escape(sv[6])}</b>\n"
            f"Цена: <b>+{sv[8]} ⭐</b> к выбранному тарифу\n"
            f"Вопрос пользователю:\n<i>{html.escape(sv[7])}</i>\n\n"
            "После выбора тарифа бот задаёт этот вопрос с кнопками «Да (+цена)» и «Нет». "
            "В счёт идёт сумма тарифа и допуслуги, а в уведомлении об оплате будет видно, взял ли человек допуслугу."
        )
    else:
        text = (
            f"➕ <b>Допуслуга для «{html.escape(sv[1])}»</b>\n\nПока не настроена. Например, для рекламы это может быть "
            "«Закреп поста» с вопросом «Хотите закрепить пост в канале?». Нажмите «Настроить»: бот спросит название, вопрос и цену."
        )
    rows = [[IB(text="🛠 Настроить заново" if configured else "🛠 Настроить", callback_data=f"shopa_aw_{sid}")]]
    if configured:
        rows.append([IB(text="🏷 Название", callback_data=f"shopa_at_{sid}"), IB(text="❓ Вопрос", callback_data=f"shopa_aq_{sid}")])
        rows.append([IB(text="💰 Цена", callback_data=f"shopa_ap_{sid}"), IB(text="⏯ Вкл/выкл", callback_data=f"shopa_ag_{sid}")])
        rows.append([IB(text="🗑 Убрать допуслугу", callback_data=f"shopa_ax_{sid}")])
    rows.append([IB(text="🔙 К услуге", callback_data=f"shopa_svc_{sid}")])
    return text, InlineKeyboardMarkup(inline_keyboard=rows)

async def _show_addon(call_or_msg, sid: int, edit: bool = True):
    text, kb = await _shopa_addon_screen(sid)
    if not text:
        return
    if edit and isinstance(call_or_msg, CallbackQuery):
        await call_or_msg.message.edit_text(text, reply_markup=kb, parse_mode="HTML")
    else:
        msg = call_or_msg.message if isinstance(call_or_msg, CallbackQuery) else call_or_msg
        await msg.answer(text, reply_markup=kb, parse_mode="HTML")

async def _shopa_addon_ok_service(sid: int):
    sv = await shop_get_service(sid)
    return sv if sv else None

@router.callback_query(F.data.startswith("shopa_ao_"))
async def shopa_addon_menu(call: CallbackQuery, state: FSMContext):
    if not await is_main_admin(call.from_user.id): return
    await state.clear()
    sid = int(call.data.split("_")[2])
    if not await _shopa_addon_ok_service(sid):
        await call.answer("Для этой услуги допуслуга недоступна.", show_alert=True)
        return
    await _show_addon(call, sid)
    await call.answer()

@router.callback_query(F.data.startswith("shopa_aw_"))
async def shopa_addon_wizard(call: CallbackQuery, state: FSMContext):
    if not await is_main_admin(call.from_user.id): return
    sid = int(call.data.split("_")[2])
    if not await _shopa_addon_ok_service(sid):
        await call.answer("Для этой услуги допуслуга недоступна.", show_alert=True)
        return
    await state.set_state(ShopAdminStates.ad_title)
    await state.update_data(sid=sid, wizard=True)
    await call.message.answer(
        "🏷 Отправьте <b>название допуслуги</b> (до 25 символов), например «Закреп поста»:",
        reply_markup=_shopa_cancel_kb(f"shopa_ao_{sid}"), parse_mode="HTML"
    )
    await call.answer()

@router.callback_query(F.data.startswith("shopa_at_"))
async def shopa_addon_title_ask(call: CallbackQuery, state: FSMContext):
    if not await is_main_admin(call.from_user.id): return
    sid = int(call.data.split("_")[2])
    await state.set_state(ShopAdminStates.ad_title)
    await state.update_data(sid=sid, wizard=False)
    await call.message.answer("🏷 Отправьте новое <b>название допуслуги</b> (до 25 символов):", reply_markup=_shopa_cancel_kb(f"shopa_ao_{sid}"), parse_mode="HTML")
    await call.answer()

@router.message(ShopAdminStates.ad_title, F.text)
async def shopa_addon_title_proc(message: Message, state: FSMContext):
    if not await is_main_admin(message.from_user.id): return
    title = message.text.strip()
    if not title or len(title) > 25:
        await message.answer(f"{ICON_CROSS} Название: от 1 до 25 символов.", parse_mode="HTML")
        return
    data = await state.get_data()
    sid = data["sid"]
    await _db_exec("UPDATE shop_services SET addon_title = %s WHERE id = %s", (title, sid))
    if data.get("wizard"):
        await state.set_state(ShopAdminStates.ad_question)
        await message.answer(
            "❓ Отправьте <b>вопрос пользователю</b> (до 300 символов), например «Хотите за доплату закрепить пост в канале?»:",
            reply_markup=_shopa_cancel_kb(f"shopa_ao_{sid}"), parse_mode="HTML"
        )
        return
    await state.clear()
    await _show_addon(message, sid, edit=False)

@router.callback_query(F.data.startswith("shopa_aq_"))
async def shopa_addon_question_ask(call: CallbackQuery, state: FSMContext):
    if not await is_main_admin(call.from_user.id): return
    sid = int(call.data.split("_")[2])
    await state.set_state(ShopAdminStates.ad_question)
    await state.update_data(sid=sid, wizard=False)
    await call.message.answer("❓ Отправьте новый <b>вопрос пользователю</b> (до 300 символов):", reply_markup=_shopa_cancel_kb(f"shopa_ao_{sid}"), parse_mode="HTML")
    await call.answer()

@router.message(ShopAdminStates.ad_question, F.text)
async def shopa_addon_question_proc(message: Message, state: FSMContext):
    if not await is_main_admin(message.from_user.id): return
    q = message.text.strip()
    if not q or len(q) > 300:
        await message.answer(f"{ICON_CROSS} Вопрос: от 1 до 300 символов.", parse_mode="HTML")
        return
    data = await state.get_data()
    sid = data["sid"]
    await _db_exec("UPDATE shop_services SET addon_question = %s WHERE id = %s", (q, sid))
    if data.get("wizard"):
        await state.set_state(ShopAdminStates.ad_price)
        await message.answer("💰 Отправьте <b>цену допуслуги в звёздах</b> (целое число), она добавляется к цене тарифа:", reply_markup=_shopa_cancel_kb(f"shopa_ao_{sid}"), parse_mode="HTML")
        return
    await state.clear()
    await _show_addon(message, sid, edit=False)

@router.callback_query(F.data.startswith("shopa_ap_"))
async def shopa_addon_price_ask(call: CallbackQuery, state: FSMContext):
    if not await is_main_admin(call.from_user.id): return
    sid = int(call.data.split("_")[2])
    await state.set_state(ShopAdminStates.ad_price)
    await state.update_data(sid=sid, wizard=False)
    await call.message.answer("💰 Отправьте новую <b>цену допуслуги в звёздах</b> (целое число):", reply_markup=_shopa_cancel_kb(f"shopa_ao_{sid}"), parse_mode="HTML")
    await call.answer()

@router.message(ShopAdminStates.ad_price, F.text)
async def shopa_addon_price_proc(message: Message, state: FSMContext):
    if not await is_main_admin(message.from_user.id): return
    stars = _parse_stars(message.text)
    if stars is None:
        await message.answer(f"{ICON_CROSS} Нужно целое число от 1 до 100000.", parse_mode="HTML")
        return
    data = await state.get_data()
    sid = data["sid"]
    wizard = data.get("wizard")
    await state.clear()
    # после настройки целиком допуслуга включается; при смене только цены статус сохраняется
    if wizard:
        await _db_exec("UPDATE shop_services SET addon_stars = %s, addon_enabled = TRUE WHERE id = %s", (stars, sid))
    else:
        await _db_exec("UPDATE shop_services SET addon_stars = %s WHERE id = %s", (stars, sid))
    await _show_addon(message, sid, edit=False)

@router.callback_query(F.data.startswith("shopa_ag_"))
async def shopa_addon_toggle(call: CallbackQuery):
    if not await is_main_admin(call.from_user.id): return
    sid = int(call.data.split("_")[2])
    await _db_exec("UPDATE shop_services SET addon_enabled = NOT COALESCE(addon_enabled, FALSE) WHERE id = %s", (sid,))
    await _show_addon(call, sid)
    await call.answer("Готово")

@router.callback_query(F.data.startswith("shopa_ax_"))
async def shopa_addon_clear(call: CallbackQuery):
    if not await is_main_admin(call.from_user.id): return
    sid = int(call.data.split("_")[2])
    await _db_exec("UPDATE shop_services SET addon_enabled = FALSE, addon_title = '', addon_question = '', addon_stars = 0 WHERE id = %s", (sid,))
    await _show_addon(call, sid)
    await call.answer("Допуслуга убрана")

# ---------- промокоды: админка ----------
def _promo_status_text(p) -> tuple:
    """p: id, code, percent, service_id, expires_at, max_uses, uses, is_active -> (эмодзи, слово)"""
    if not p[7]:
        return "⏸", "выключен"
    if p[4] is not None and p[4] <= datetime.now(timezone.utc):
        return "⌛", "истёк"
    if p[5] is not None and (p[6] or 0) >= p[5]:
        return "🈵", "лимит исчерпан"
    return "🟢", "действует"

_BOT_USERNAME = None

async def _bot_username():
    global _BOT_USERNAME
    if not _BOT_USERNAME:
        try:
            _BOT_USERNAME = (await bot.get_me()).username
        except Exception as e:
            logging.warning(f"Не удалось получить username бота: {e}")
            return None
    return _BOT_USERNAME

async def _promo_link(code: str):
    uname = await _bot_username()
    return f"https://t.me/{uname}?start=promo_{code}" if uname else None

async def _promo_get(pid: int):
    return await _db_one(
        "SELECT id, code, percent, service_id, expires_at, max_uses, uses, is_active, for_user FROM shop_promos WHERE id = %s", (pid,)
    )

async def _shopp_menu_screen():
    promos = await _db_all(
        "SELECT id, code, percent, service_id, expires_at, max_uses, uses, is_active, for_user FROM shop_promos ORDER BY id DESC LIMIT 30"
    )
    rows = []
    for p in promos:
        em, _w = _promo_status_text(p)
        rows.append([IB(f"{em} {'👤' if p[8] else ''}{p[1]} −{p[2]}% · {p[6] or 0}/{p[5] if p[5] is not None else '∞'}"[:60], callback_data=f"shopp_v_{p[0]}")])
    rows.append([IB(text="➕ Создать промокод", callback_data="shopp_new")])
    rows.append([IB(text="🔙 К услугам", callback_data="shopa_menu")])
    text = (
        "🎟 <b>Промокоды</b>\n\n"
        "Скидка в процентах на одну услугу или на все. У промокода есть срок, лимит активаций и процент. "
        "Пользователь вводит код командой /promocode или кнопкой в «💎 Платные услуги», скидка применяется автоматически и срабатывает на одну покупку. "
        f"После активации скидка закреплена за человеком на {PROMO_HOLD_HOURS} ч. (напоминания на 3, 6 и 9 часу): не оплатил, и активация возвращается в лимит. "
        "У каждого промокода есть ссылка-приглашение (переход по ней сразу активирует код). 👤 личный промокод работает только для одного человека.\n\n"
        + ("<i>Промокодов пока нет.</i>" if not promos else "🟢 действует, ⏸ выключен, ⌛ истёк, 🈵 лимит исчерпан. Показаны последние 30.")
    )
    return text, InlineKeyboardMarkup(inline_keyboard=rows)

@router.callback_query(F.data == "shopp_menu")
async def shopp_menu(call: CallbackQuery, state: FSMContext):
    if not await is_main_admin(call.from_user.id): return
    await state.clear()
    text, kb = await _shopp_menu_screen()
    try:
        await call.message.edit_text(text, reply_markup=kb, parse_mode="HTML")
    except Exception:
        await call.message.answer(text, reply_markup=kb, parse_mode="HTML")
    await call.answer()

async def _shopp_view_screen(pid: int):
    p = await _promo_get(pid)
    if not p:
        return None, None
    em, word = _promo_status_text(p)
    scope = await _promo_scope_title(p[3], p[0])
    until = ("до " + p[4].astimezone(MSK_TZ).strftime("%d.%m.%Y %H:%M") + " МСК") if p[4] else "без срока"
    lim = p[5] if p[5] is not None else "без лимита"
    who_line = ""
    if p[8]:
        who_line = f"Только для: <b>{await get_user_label(p[8])}</b> (<code>{p[8]}</code>)\n"
    link = await _promo_link(p[1])
    link_line = f"\n\n🔗 Ссылка-приглашение (активирует код при переходе):\n<code>{html.escape(link)}</code>" if link else ""
    text = (
        f"🎟 <b>{html.escape(p[1])}</b> {em} {word}\n\n"
        f"Скидка: <b>{p[2]}%</b>\n"
        f"Действует на: <b>{html.escape(scope)}</b>\n"
        f"{who_line}"
        f"Срок: {until}\n"
        f"Активаций: <b>{p[6] or 0}</b> из {lim}"
        f"{link_line}"
    )
    send_row = [[IB(text="📨 Отправить человеку", callback_data=f"shopp_snd_{pid}")]] if p[8] else []
    kb = InlineKeyboardMarkup(inline_keyboard=send_row + [
        [IB(text="⏯ Вкл/выкл", callback_data=f"shopp_tg_{pid}")],
        [IB(text="🔢 Лимит", callback_data=f"shopp_lm_{pid}"), IB(text="⏱ Продлить", callback_data=f"shopp_ex_{pid}")],
        [IB(text="🗑 Удалить", callback_data=f"shopp_dl_{pid}")],
        [IB(text="🔙 К промокодам", callback_data="shopp_menu")],
    ])
    return text, kb

async def _shopp_show_view(call_or_msg, pid: int, edit: bool = True):
    text, kb = await _shopp_view_screen(pid)
    if not text:
        return
    if edit and isinstance(call_or_msg, CallbackQuery):
        await call_or_msg.message.edit_text(text, reply_markup=kb, parse_mode="HTML")
    else:
        msg = call_or_msg.message if isinstance(call_or_msg, CallbackQuery) else call_or_msg
        await msg.answer(text, reply_markup=kb, parse_mode="HTML")

@router.callback_query(F.data.startswith("shopp_v_"))
async def shopp_view(call: CallbackQuery, state: FSMContext):
    if not await is_main_admin(call.from_user.id): return
    await state.clear()
    await _shopp_show_view(call, int(call.data.split("_")[2]))
    await call.answer()

@router.callback_query(F.data.startswith("shopp_tg_"))
async def shopp_toggle(call: CallbackQuery):
    if not await is_main_admin(call.from_user.id): return
    pid = int(call.data.split("_")[2])
    await _db_exec("UPDATE shop_promos SET is_active = NOT is_active WHERE id = %s", (pid,))
    await _shopp_show_view(call, pid)
    await call.answer("Готово")

@router.callback_query(F.data.startswith("shopp_dl_"))
async def shopp_delete_ask(call: CallbackQuery):
    if not await is_main_admin(call.from_user.id): return
    pid = int(call.data.split("_")[2])
    kb = InlineKeyboardMarkup(inline_keyboard=[[
        IB(text="🗑 Да, удалить", callback_data=f"shopp_dly_{pid}"),
        IB(text="❌ Нет", callback_data=f"shopp_v_{pid}")
    ]])
    await call.message.edit_text("Удалить промокод? Он пропадёт и у тех, кто его уже активировал, но ещё не использовал.", reply_markup=kb)
    await call.answer()

@router.callback_query(F.data.startswith("shopp_dly_"))
async def shopp_delete(call: CallbackQuery):
    if not await is_main_admin(call.from_user.id): return
    pid = int(call.data.split("_")[2])
    await _db_exec("DELETE FROM shop_promos WHERE id = %s", (pid,))
    text, kb = await _shopp_menu_screen()
    await call.message.edit_text(text, reply_markup=kb, parse_mode="HTML")
    await call.answer("Удалено")

# --- создание ---
@router.callback_query(F.data == "shopp_new")
async def shopp_new(call: CallbackQuery, state: FSMContext):
    if not await is_main_admin(call.from_user.id): return
    await state.clear()
    await state.set_state(ShopAdminStates.promo_code)
    await call.message.answer(
        "🎟 Отправьте <b>код промокода</b>: латиница, цифры, «_» и «-», от 3 до 24 символов. Регистр не важен. "
        "Или отправьте «авто», я придумаю код сам.",
        reply_markup=_shopa_cancel_kb("shopp_menu"), parse_mode="HTML"
    )
    await call.answer()

@router.message(ShopAdminStates.promo_code, F.text)
async def shopp_code_proc(message: Message, state: FSMContext):
    if not await is_main_admin(message.from_user.id): return
    raw = message.text.strip()
    code = ("PROMO-" + uuid.uuid4().hex[:6].upper()) if raw.lower() in ("авто", "auto") else raw.upper()
    if not _PROMO_CODE_RE.match(code):
        await message.answer(f"{ICON_CROSS} Код: латиница, цифры, «_» и «-», от 3 до 24 символов.", parse_mode="HTML")
        return
    if await _db_one("SELECT 1 FROM shop_promos WHERE code = %s", (code,)):
        await message.answer(f"{ICON_CROSS} Такой код уже есть, выберите другой.", parse_mode="HTML")
        return
    await state.update_data(pcode=code)
    await state.set_state(ShopAdminStates.promo_pct)
    await message.answer(
        f"Код: <b>{html.escape(code)}</b>\n\nОтправьте <b>процент скидки</b> числом от 1 до 99:",
        reply_markup=_shopa_cancel_kb("shopp_menu"), parse_mode="HTML"
    )

@router.message(ShopAdminStates.promo_pct, F.text)
async def shopp_pct_proc(message: Message, state: FSMContext):
    if not await is_main_admin(message.from_user.id): return
    t = message.text.strip().rstrip("%").strip()
    if not t.isdigit() or not (1 <= int(t) <= 99):
        await message.answer(f"{ICON_CROSS} Нужно целое число от 1 до 99.", parse_mode="HTML")
        return
    await state.update_data(pct=int(t))
    await state.set_state(ShopAdminStates.promo_wait)
    services = await shop_get_services(False)
    rows = [[IB(text="🌐 Все услуги", callback_data="shopp_scope_all")]]
    for sv in services:
        rows.append([IB(text=f"💎 {sv[1]}"[:60], callback_data=f"shopp_scope_{sv[0]}")])
    rows.append([IB(style="danger", text="❌ Отменить", callback_data="shopp_menu")])
    await message.answer(
        f"Скидка: <b>{int(t)}%</b>\n\nНа что действует промокод?",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=rows), parse_mode="HTML"
    )

async def _shopp_wiz(call: CallbackQuery, state: FSMContext):
    data = await state.get_data()
    if not data or "pcode" not in data or "pct" not in data:
        await call.answer("Создание устарело, начните заново.", show_alert=True)
        return None
    return data

def _shopp_dur_kb():
    return InlineKeyboardMarkup(inline_keyboard=[
        [IB(text="6 ч", callback_data="shopp_dur_6"), IB(text="1 день", callback_data="shopp_dur_24"), IB(text="3 дня", callback_data="shopp_dur_72")],
        [IB(text="7 дней", callback_data="shopp_dur_168"), IB(text="30 дней", callback_data="shopp_dur_720"), IB(text="♾ Без срока", callback_data="shopp_dur_0")],
        [IB(text="✏ Своё", callback_data="shopp_dur_c")],
        [IB(style="danger", text="❌ Отменить", callback_data="shopp_menu")],
    ])

_SHOPP_DUR_TEXT = "⏱ <b>Сколько времени действует промокод</b> (до какого момента его можно активировать и использовать)?"

async def _shopp_ask_for(call: CallbackQuery):
    kb = InlineKeyboardMarkup(inline_keyboard=[
        [IB(text="👥 Для всех", callback_data="shopp_for_all")],
        [IB(text="👤 Личный (одному человеку)", callback_data="shopp_for_one")],
        [IB(style="danger", text="❌ Отменить", callback_data="shopp_menu")],
    ])
    await call.message.edit_text("👥 <b>Кому доступен промокод?</b>\n\nЛичный промокод работает только для одного человека (по ID или @юзернейму) и на одну активацию.", reply_markup=kb, parse_mode="HTML")

@router.callback_query(F.data.startswith("shopp_scope_"))
async def shopp_scope(call: CallbackQuery, state: FSMContext):
    if not await is_main_admin(call.from_user.id): return
    if await _shopp_wiz(call, state) is None: return
    v = call.data[len("shopp_scope_"):]
    sid = 0 if v == "all" else int(v)
    await state.update_data(sid=sid, tid=0, fuser=None)
    tariffs = await shop_get_tariffs(sid, False) if sid else []
    if tariffs:
        rows = [[IB(text="🧩 Все тарифы услуги", callback_data="shopp_tar_all")]]
        for t in tariffs:
            rows.append([IB(text=f"{t[1]} ({t[2]} ⭐)"[:60], callback_data=f"shopp_tar_{t[0]}")])
        rows.append([IB(style="danger", text="❌ Отменить", callback_data="shopp_menu")])
        await call.message.edit_text("🧩 <b>На какие тарифы действует промокод?</b>", reply_markup=InlineKeyboardMarkup(inline_keyboard=rows), parse_mode="HTML")
        await call.answer()
        return
    await _shopp_ask_for(call)
    await call.answer()

@router.callback_query(F.data.startswith("shopp_tar_"))
async def shopp_tariff(call: CallbackQuery, state: FSMContext):
    if not await is_main_admin(call.from_user.id): return
    data = await _shopp_wiz(call, state)
    if data is None: return
    v = call.data[len("shopp_tar_"):]
    tid = 0 if v == "all" else int(v)
    if tid:
        t = await shop_get_tariff(tid)
        if not t or t[1] != data.get("sid"):
            await call.answer("Тариф не найден, начните заново.", show_alert=True)
            return
    await state.update_data(tid=tid)
    await _shopp_ask_for(call)
    await call.answer()

@router.callback_query(F.data == "shopp_for_all")
async def shopp_for_all(call: CallbackQuery, state: FSMContext):
    if not await is_main_admin(call.from_user.id): return
    if await _shopp_wiz(call, state) is None: return
    await state.update_data(fuser=None)
    await call.message.edit_text(_SHOPP_DUR_TEXT, reply_markup=_shopp_dur_kb(), parse_mode="HTML")
    await call.answer()

@router.callback_query(F.data == "shopp_for_one")
async def shopp_for_one(call: CallbackQuery, state: FSMContext):
    if not await is_main_admin(call.from_user.id): return
    if await _shopp_wiz(call, state) is None: return
    await state.set_state(ShopAdminStates.promo_user)
    await call.message.answer(
        "👤 Отправьте <b>ID или @юзернейм</b> человека. Человек должен хотя бы раз запускать бота, иначе ему нельзя будет написать.",
        reply_markup=_shopa_cancel_kb("shopp_menu"), parse_mode="HTML"
    )
    await call.answer()

@router.message(ShopAdminStates.promo_user, F.text)
async def shopp_user_proc(message: Message, state: FSMContext):
    if not await is_main_admin(message.from_user.id): return
    try:
        uid = await resolve_user_one(message.text)
    except ValueError:
        await message.answer(f"{ICON_CROSS} " + USER_NOT_FOUND_TEXT, parse_mode="HTML")
        return
    known = await _db_one("SELECT 1 FROM users WHERE user_id = %s", (uid,))
    await state.update_data(fuser=uid)
    await state.set_state(ShopAdminStates.promo_wait)
    note = "" if known else "\n⚠️ Этот ID не найден среди пользователей бота: проверьте, что он верный. Промокод всё равно можно создать."
    await message.answer(
        f"Для: <b>{await get_user_label(uid)}</b> (<code>{uid}</code>){note}\n\n" + _SHOPP_DUR_TEXT,
        reply_markup=_shopp_dur_kb(), parse_mode="HTML"
    )

def _shopp_limit_kb():
    return InlineKeyboardMarkup(inline_keyboard=[
        [IB(text="1", callback_data="shopp_max_1"), IB(text="5", callback_data="shopp_max_5"), IB(text="10", callback_data="shopp_max_10")],
        [IB(text="50", callback_data="shopp_max_50"), IB(text="100", callback_data="shopp_max_100"), IB(text="♾ Без лимита", callback_data="shopp_max_0")],
        [IB(text="✏ Своё", callback_data="shopp_max_c")],
        [IB(style="danger", text="❌ Отменить", callback_data="shopp_menu")],
    ])

@router.callback_query(F.data.startswith("shopp_dur_"))
async def shopp_dur(call: CallbackQuery, state: FSMContext):
    if not await is_main_admin(call.from_user.id): return
    data = await _shopp_wiz(call, state)
    if data is None: return
    v = call.data[len("shopp_dur_"):]
    if v == "c":
        await state.set_state(ShopAdminStates.promo_dur_custom)
        await call.message.answer(
            "✏ Отправьте срок: число и единица. Например <code>12ч</code> (12 часов) или <code>5д</code> (5 дней). Без единицы считаются дни.",
            reply_markup=_shopa_cancel_kb("shopp_menu"), parse_mode="HTML"
        )
        await call.answer()
        return
    await state.update_data(hours=int(v))
    if data.get("fuser"):
        await _shopp_create(call, state, 1)      # личный промокод: ровно одна активация
        await call.answer()
        return
    await call.message.edit_text("🔢 <b>Сколько активаций</b> доступно (сколько разных людей смогут ввести код)?", reply_markup=_shopp_limit_kb(), parse_mode="HTML")
    await call.answer()

@router.message(ShopAdminStates.promo_dur_custom, F.text)
async def shopp_dur_custom(message: Message, state: FSMContext):
    if not await is_main_admin(message.from_user.id): return
    m = re.fullmatch(r"(\d{1,4})\s*([чhдd]?)", message.text.strip().lower())
    if not m:
        await message.answer(f"{ICON_CROSS} Пример: <code>12ч</code> или <code>5д</code>.", parse_mode="HTML")
        return
    n = int(m.group(1))
    hours = n if m.group(2) in ("ч", "h") else n * 24
    if not (1 <= hours <= 24 * 365):
        await message.answer(f"{ICON_CROSS} Срок: от 1 часа до 365 дней.", parse_mode="HTML")
        return
    await state.update_data(hours=hours)
    await state.set_state(ShopAdminStates.promo_wait)
    if (await state.get_data()).get("fuser"):
        await _shopp_create(message, state, 1)   # личный промокод: ровно одна активация
        return
    await message.answer("🔢 <b>Сколько активаций</b> доступно (сколько разных людей смогут ввести код)?", reply_markup=_shopp_limit_kb(), parse_mode="HTML")

async def _shopp_create(target, state: FSMContext, max_uses):
    data = await state.get_data()
    code, pct, sid, hours = data["pcode"], data["pct"], data.get("sid", 0), data.get("hours", 0)
    expires = (datetime.now(timezone.utc) + timedelta(hours=hours)) if hours else None
    try:
        row = await _db_exec(
            "INSERT INTO shop_promos (code, percent, service_id, expires_at, max_uses, for_user, tariff_id) VALUES (%s, %s, %s, %s, %s, %s, %s) RETURNING id",
            (code, pct, sid or None, expires, max_uses, data.get("fuser") or None, data.get("tid") or None)
        )
    except Exception as e:
        logging.error(f"Не удалось создать промокод: {e}")
        await state.clear()
        msg = target.message if isinstance(target, CallbackQuery) else target
        await msg.answer(f"{ICON_CROSS} Не удалось создать промокод (возможно, такой код уже есть).", parse_mode="HTML")
        return
    await state.clear()
    msg = target.message if isinstance(target, CallbackQuery) else target
    await msg.answer(f"{ICON_CHECK} Промокод создан!", parse_mode="HTML")
    await _shopp_show_view(msg, row[0], edit=False)

@router.callback_query(F.data.startswith("shopp_max_"))
async def shopp_max(call: CallbackQuery, state: FSMContext):
    if not await is_main_admin(call.from_user.id): return
    data = await _shopp_wiz(call, state)
    if data is None: return
    v = call.data[len("shopp_max_"):]
    if v == "c":
        await state.set_state(ShopAdminStates.promo_max_custom)
        await call.message.answer("✏ Отправьте число активаций (от 1 до 100000):", reply_markup=_shopa_cancel_kb("shopp_menu"), parse_mode="HTML")
        await call.answer()
        return
    n = int(v)
    await _shopp_create(call, state, n if n > 0 else None)
    await call.answer()

@router.message(ShopAdminStates.promo_max_custom, F.text)
async def shopp_max_custom(message: Message, state: FSMContext):
    if not await is_main_admin(message.from_user.id): return
    n = _parse_stars(message.text)   # то же правило: целое от 1 до 100000
    if n is None:
        await message.answer(f"{ICON_CROSS} Нужно целое число от 1 до 100000.", parse_mode="HTML")
        return
    await _shopp_create(message, state, n)

@router.callback_query(F.data.startswith("shopp_snd_"))
async def shopp_send_personal(call: CallbackQuery):
    if not await is_main_admin(call.from_user.id): return
    pid = int(call.data.split("_")[2])
    p = await _promo_get(pid)
    if not p or not p[8]:
        await call.answer("Это не личный промокод.", show_alert=True)
        return
    scope = await _promo_scope_title(p[3], p[0])
    until = ("до " + p[4].astimezone(MSK_TZ).strftime("%d.%m.%Y %H:%M") + " МСК") if p[4] else "без срока"
    link = await _promo_link(p[1])
    text = (
        "🎁 <b>Для вас персональный промокод!</b>\n\n"
        f"Код: <code>{html.escape(p[1])}</code>\n"
        f"Скидка: <b>{p[2]}%</b> на: <b>{html.escape(scope)}</b>\n"
        f"Срок: {until}\n\n"
        "Нажмите кнопку ниже или отправьте боту <code>/promocode " + html.escape(p[1]) + "</code>. "
        "Скидка применится автоматически при оплате в «💎 Платные услуги»."
    )
    kb = InlineKeyboardMarkup(inline_keyboard=[[IB(text="🎟 Активировать", url=link)]]) if link else None
    try:
        await bot.send_message(p[8], text, reply_markup=kb, parse_mode="HTML")
    except Exception as e:
        logging.warning(f"Не удалось отправить личный промокод {p[8]}: {e}")
        await call.answer("Не удалось отправить: человек не запускал бота или заблокировал его.", show_alert=True)
        return
    await call.answer("Отправлено человеку ✅", show_alert=True)

# --- правка лимита и срока ---
@router.callback_query(F.data.startswith("shopp_lm_"))
async def shopp_limit_ask(call: CallbackQuery, state: FSMContext):
    if not await is_main_admin(call.from_user.id): return
    pid = int(call.data.split("_")[2])
    await state.set_state(ShopAdminStates.promo_edit_limit)
    await state.update_data(pid=pid)
    await call.message.answer("🔢 Отправьте новый лимит активаций (целое число) или <code>0</code>, чтобы убрать лимит:", reply_markup=_shopa_cancel_kb(f"shopp_v_{pid}"), parse_mode="HTML")
    await call.answer()

@router.message(ShopAdminStates.promo_edit_limit, F.text)
async def shopp_limit_proc(message: Message, state: FSMContext):
    if not await is_main_admin(message.from_user.id): return
    t = message.text.strip()
    if not t.isdigit() or int(t) > 100000:
        await message.answer(f"{ICON_CROSS} Нужно целое число от 0 до 100000.", parse_mode="HTML")
        return
    pid = (await state.get_data())["pid"]
    await state.clear()
    await _db_exec("UPDATE shop_promos SET max_uses = %s WHERE id = %s", (int(t) or None, pid))
    await _shopp_show_view(message, pid, edit=False)

@router.callback_query(F.data.startswith("shopp_ex_"))
async def shopp_extend_ask(call: CallbackQuery, state: FSMContext):
    if not await is_main_admin(call.from_user.id): return
    pid = int(call.data.split("_")[2])
    await state.set_state(ShopAdminStates.promo_extend)
    await state.update_data(pid=pid)
    await call.message.answer(
        "⏱ На сколько <b>дней</b> продлить промокод (1–365)? Отсчёт от текущего окончания, а если он уже истёк или был бессрочным, то от сейчас.",
        reply_markup=_shopa_cancel_kb(f"shopp_v_{pid}"), parse_mode="HTML"
    )
    await call.answer()

@router.message(ShopAdminStates.promo_extend, F.text)
async def shopp_extend_proc(message: Message, state: FSMContext):
    if not await is_main_admin(message.from_user.id): return
    t = message.text.strip()
    if not t.isdigit() or not (1 <= int(t) <= 365):
        await message.answer(f"{ICON_CROSS} Нужно целое число от 1 до 365.", parse_mode="HTML")
        return
    pid = (await state.get_data())["pid"]
    await state.clear()
    p = await _promo_get(pid)
    if not p:
        return
    now = datetime.now(timezone.utc)
    base = p[4] if (p[4] is not None and p[4] > now) else now
    await _db_exec("UPDATE shop_promos SET expires_at = %s WHERE id = %s", (base + timedelta(days=int(t)), pid))
    await _shopp_show_view(message, pid, edit=False)

# ссылка на канал прайса и история
@router.callback_query(F.data == "shopa_chan")
async def shopa_chan(call: CallbackQuery, state: FSMContext):
    if not await is_main_admin(call.from_user.id): return
    await state.set_state(ShopAdminStates.chan_url)
    await call.message.answer(
        f"🔗 Сейчас кнопка «Другие методы оплаты» ведёт на:\n{html.escape(await shop_channel_url())}\n\n"
        "Отправьте новую ссылку (начинается с https://):",
        reply_markup=_shopa_cancel_kb("shopa_menu"), parse_mode="HTML", link_preview_options=LinkPreviewOptions(is_disabled=True)
    )
    await call.answer()

@router.message(ShopAdminStates.chan_url, F.text)
async def shopa_chan_proc(message: Message, state: FSMContext):
    if not await is_main_admin(message.from_user.id): return
    url = message.text.strip()
    if not re.match(r"^https?://\S+$", url):
        await message.answer(f"{ICON_CROSS} Ссылка должна начинаться с https://", parse_mode="HTML")
        return
    await set_setting("shop_channel_url", url)
    await state.clear()
    text, kb = await _shopa_menu_screen()
    await message.answer(f"{ICON_CHECK} Ссылка сохранена.\n\n" + text, reply_markup=kb, parse_mode="HTML")

@router.callback_query(F.data == "shopa_hist")
async def shopa_history(call: CallbackQuery):
    if not await is_main_admin(call.from_user.id): return
    rows = await _db_all(
        "SELECT created_at, user_id, service_title, tariff_label, stars, status, charge_id, addon_title, promo_code FROM shop_payments ORDER BY id DESC LIMIT 15"
    )
    if not rows:
        body = "<i>Оплат пока не было.</i>"
    else:
        parts = []
        for created, uid, st, tl, stars, status, ch, adt, pcode in rows:
            when = created.astimezone(MSK_TZ).strftime("%d.%m %H:%M") if created else ""
            mark = "↩️" if status == "refunded" else ("🧪" if status == "test" else "✅")
            parts.append(f"{mark} {when} · <code>{uid}</code> · {html.escape(st or '')} / {html.escape(tl or '')}{(' + ' + html.escape(adt)) if adt else ''} · {stars} ⭐{(' · 🎟 ' + html.escape(pcode)) if pcode else ''}\n<code>{html.escape(ch or '')}</code>")
        body = "\n\n".join(parts)
    kb = InlineKeyboardMarkup(inline_keyboard=[[IB(text="🔙 Назад", callback_data="shopa_menu")]])
    await call.message.edit_text(
        "🧾 <b>Последние оплаты</b>\n\n" + body + "\n\n<i>Возврат: владелец отправляет боту /refund и ID платежа.</i>",
        reply_markup=kb, parse_mode="HTML"
    )
    await call.answer()

# ----------------------------------------------------------------------
# СИСТЕМА НАБОРА В ХЕЛПЕРЫ И ИСКАТЕЛИ СЕКРЕТОВ
# ----------------------------------------------------------------------

@router.callback_query(F.data.regexp(r"^rsub_(on|off)_(actor|operator|host|creative)$"))
async def recruit_sub_callback(call: CallbackQuery):
    _, act, kind = call.data.split("_")
    uid = call.from_user.id
    if await is_banned(uid):
        await call.answer("Недоступно.", show_alert=True)
        return
    if act == "on":
        if await get_setting(RECRUIT_KINDS[kind][0], "false") == "true":
            await call.answer("Набор уже открыт! Нажмите кнопку подачи заявки в меню.", show_alert=True)
            return
        await recruit_sub_set(uid, kind, True)
        await call.answer("Готово, напишу, когда откроется.")
    else:
        await recruit_sub_set(uid, kind, False)
        await call.answer("Уведомление отменено.")
    try:
        await call.message.edit_text(
            _recruit_closed_text(kind, act == "on"), reply_markup=await _recruit_closed_kb(uid, kind), parse_mode="HTML"
        )
    except Exception:
        pass

async def notify_recruit_open(kind: str, admin_id: int = 0):
    """Набор открыли: один раз пишем подписчикам. Если набор успели снова закрыть, остальные подписки остаются до следующего раза."""
    if kind not in RECRUIT_KINDS:
        return
    setting, title, go = RECRUIT_KINDS[kind]
    try:
        rows = await _db_all("SELECT user_id FROM recruit_subs WHERE kind = %s ORDER BY created_at", (kind,))
    except Exception as e:
        logging.error(f"Подписки на набор: не удалось прочитать список ({kind}): {e}")
        return
    if not rows:
        return
    uname = await _bot_username()
    kb = None
    if uname:
        kb = InlineKeyboardMarkup(inline_keyboard=[[IB(text="📝 Подать заявку", url=f"https://t.me/{uname}?start={go}")]])
    text = (f"🟢 <b>{html.escape(title)} открыт!</b>\n\nМожно подавать заявку, нажмите кнопку ниже.\n"
            "<i>Это разовое уведомление. Чтобы получить следующее, подпишитесь снова на сайте или в боте.</i>")
    sent = failed = 0
    for i, (uid,) in enumerate(rows):
        if i % 20 == 0 and await get_setting(setting, "false") != "true":
            break                      # набор закрыли обратно: оставшихся не трогаем
        try:
            if await is_banned(uid):
                pass
            else:
                try:
                    await bot.send_message(uid, text, reply_markup=kb, parse_mode="HTML")
                except TelegramRetryAfter as e:
                    await asyncio.sleep(min(int(getattr(e, "retry_after", 3)) + 1, 30))
                    await bot.send_message(uid, text, reply_markup=kb, parse_mode="HTML")
                sent += 1
        except Exception:
            failed += 1                # заблокировал бота и т. п.
        try:
            await recruit_sub_set(uid, kind, False)
        except Exception:
            pass
        await asyncio.sleep(0.06)
    logging.info(f"Набор открыт ({kind}): уведомлено {sent}, не доставлено {failed}")
    if admin_id and (sent or failed):
        try:
            await bot.send_message(admin_id, f"🔔 Подписчикам набора разослано: {sent}" + (f" (не доставлено: {failed})" if failed else ""))
        except Exception:
            pass


# ----------------------------------------------------------------------
# НАБОРЫ: АКТЁР, ОПЕРАТОР, ПРОВОДЯЩИЙ
# ----------------------------------------------------------------------
# Анкета устроена как список шагов (RECRUIT_FORMS):
# чтобы добавить вопрос, достаточно дописать шаг в нужный набор.
#   type "text"   : текстовый ответ
#   type "photos" : фото, нужно не меньше "min" штук (человек присылает их и жмёт «Готово»)
#   type "video"  : одно видео не короче "min_seconds" секунд
# "prompt": текст вопроса; пока None, показывается короткая подсказка по умолчанию.
ACTOR_MIN_PHOTOS = 3              # актёр: минимум фото
OPERATOR_MIN_VIDEO_SECONDS = 25   # оператор: минимальная длина видео
RECRUIT_MAX_PHOTOS = 10           # больше фото в одной анкете не принимаем
RECRUIT_MAX_VIDEOS = 5            # больше видео в одной анкете не принимаем
_REC_LOCKS: Dict[int, "asyncio.Lock"] = {}     # по человеку: альбом приходит пачкой сообщений одновременно
_REC_LASTKB: Dict[int, int] = {}               # id последнего сообщения с «Готово»: у прошлого кнопку снимаем
_REC_TOKEN: Dict[int, int] = {}                # номер последнего медиа: ответ шлёт только последнее сообщение альбома

RECRUIT_FORMS = {
    "actor": {"title": "Актёр",
        "intro": ("<b>Требования:</b>\n"
                  "• быть подписанным на наш ТГК и ТТ;\n"
                  f"• скинуть минимум {ACTOR_MIN_PHOTOS} разных скина (можно из Roblox или Brookhaven);\n"
                  "• иметь свободное время и желание сниматься в проектах."),
        "steps": [
        {"key": "name", "type": "text", "label": "Псевдоним или имя", "prompt": "Псевдоним или ваше имя"},
        {"key": "age", "type": "text", "digits": True, "label": "Возраст", "prompt": "Ваш возраст (цифрами)"},
        {"key": "roblox", "type": "text", "label": "Ник в Roblox", "roblox": True, "prompt": "Ваш ник в Roblox. Нужен именно основной ник (username), а не отображаемое имя (display name). Он есть в профиле под отображаемым именем со знаком @."},
        {"key": "exp", "type": "text", "label": "Опыт в съёмках", "prompt": "Есть ли опыт в съёмках?"},
        {"key": "other", "type": "yesno", "label": "Другой проект или команда", "prompt": "Состоите в другом проекте или команде?",
         "follow": "В каком проекте или команде?"},
        {"key": "before", "type": "text", "label": "Были у нас раньше", "prompt": "Были раньше у нас?"},
        {"key": "skins", "type": "photos", "label": "Скины", "min": ACTOR_MIN_PHOTOS,
         "prompt": f"Покажите ваши скины: пришлите не меньше {ACTOR_MIN_PHOTOS} фото (не больше {RECRUIT_MAX_PHOTOS}) и нажмите «Готово»."},
        {"key": "style", "type": "text", "label": "Стиль в Roblox", "prompt": "Какой у вас стиль в Roblox?"},
        {"key": "free", "type": "text", "label": "Как часто свободны", "prompt": "Как часто вы свободны?"},
        {"key": "priority", "type": "text", "label": "Отложит дела ради съёмок", "prompt": "Вы сможете откладывать свои дела ради съёмок?"},
    ]},
    "operator": {"title": "Оператор",
        "intro": ("<b>Требования:</b>\n"
                  "• быть подписанным на наш ТГК и ТТ;\n"
                  "• иметь ПК или ноутбук (снимающих с телефона не принимаем)."),
        "steps": [
        {"key": "name", "type": "text", "label": "Псевдоним или имя", "prompt": "Псевдоним или ваше имя"},
        {"key": "age", "type": "text", "digits": True, "label": "Возраст", "prompt": "Ваш возраст (цифрами)"},
        {"key": "roblox", "type": "text", "label": "Ник в Roblox", "roblox": True, "prompt": "Ваш ник в Roblox. Нужен именно основной ник (username), а не отображаемое имя (display name). Он есть в профиле под отображаемым именем со знаком @."},
        {"key": "exp", "type": "text", "label": "Опыт в съёмках", "prompt": "Есть ли опыт в съёмках?"},
        {"key": "other", "type": "yesno", "label": "Другой проект или команда", "prompt": "Состоите в другом проекте или команде?",
         "follow": "В каком проекте или команде?"},
        {"key": "video", "type": "video", "label": "Видео", "min_seconds": OPERATOR_MIN_VIDEO_SECONDS,
         "prompt": "Пришлите запись от 30 секунд в Brookhaven на публичном сервере с людьми (видео, не файлом)."},
    ]},
    # на будущее: набор выключен и скрыт, вопросов пока нет (только ник Roblox, остальное допишем)
    "creative": {"title": "Творческая личность", "hidden": True, "steps": [
        {"key": "roblox", "type": "text", "label": "Ник в Roblox", "roblox": True, "prompt": "Ваш ник в Roblox. Нужен именно основной ник (username), а не отображаемое имя (display name). Он есть в профиле под отображаемым именем со знаком @."},
    ]},
    "host": {"title": "Ведущий",
        "intro": ("<b>Обязательно:</b>\n"
                  "• не иметь свой проект;\n"
                  "• иметь много времени для игр;\n"
                  "• не быть в стаффе других проектов;\n"
                  "• говорить в войсе (ГЧ);\n"
                  "• быть подписанным на наш ТГК и ТТ."),
        "steps": [
        {"key": "name", "type": "text", "label": "Имя (псевдоним)", "prompt": "Имя (псевдоним)"},
        {"key": "age", "type": "text", "digits": True, "label": "Возраст", "prompt": "Ваш возраст (цифрами)"},
        {"key": "other", "type": "yesno", "label": "В чьей-то команде", "prompt": "Состоите у кого-нибудь в команде?", "follow": "У кого?"},
        {"key": "time", "type": "text", "label": "Времени на игры", "prompt": "Сколько времени вы готовы уделять играм?"},
        {"key": "per_week", "type": "text", "label": "Игр в неделю", "prompt": "Сколько игр в неделю вы готовы проводить? (точное количество)"},
        {"key": "tz", "type": "text", "label": "Часовой пояс", "prompt": "Ваш часовой пояс"},
        {"key": "school", "type": "text", "label": "Смена учёбы", "prompt": "В какую смену у вас учёба?"},
        {"key": "vip", "type": "text", "label": "Вип-сервера", "prompt": "Есть ли вип-сервера?"},
        {"key": "ideas", "type": "text", "label": "Идеи для игр", "prompt": "Какие идеи для игр у вас есть? (перечислите)"},
        {"key": "raider", "type": "text", "label": "Реакция на нарушителя", "prompt": "Вы увидели человека, который мешает: ваша реакция? Перечислите все ваши действия."},
        {"key": "covers", "type": "photos", "optional": True, "min": 0, "label": "Обложки",
         "prompt": "Умеете ли делать обложки? Напишите ответ текстом. Если есть пример, пришлите его фото и нажмите «Готово»."},
        {"key": "voice", "type": "text", "label": "Игры с войсом", "prompt": "Есть ли у вас возможность проводить игры с войсом (ГЧ)?"},
        {"key": "banned", "type": "text", "label": "Баны на наших серверах", "prompt": "Банили ли вас на наших серверах?"},
        {"key": "why", "type": "text", "label": "Зачем к нам", "prompt": "Для чего вы хотите попасть к нам?"},
        {"key": "roblox", "type": "text", "label": "Ник в Roblox", "roblox": True, "prompt": "Ваш ник в Roblox. Нужен именно основной ник (username), а не отображаемое имя (display name). Он есть в профиле под отображаемым именем со знаком @."},
    ]},
}

async def roblox_lookup(name: str):
    """Ищет аккаунт Roblox по основному нику. Возвращает (id, ник) или None, если такого нет.
    Бросает исключение, если сам Roblox не ответил."""
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=10)) as sess:
        async with sess.post("https://users.roblox.com/v1/usernames/users",
                             json={"usernames": [name], "excludeBannedUsers": False}) as r:
            if r.status != 200:
                raise RuntimeError(f"HTTP {r.status}")
            data = await r.json()
    for u in data.get("data", []):
        if str(u.get("requestedUsername", "")).lower() == name.lower():
            return int(u["id"]), u["name"]
    return None

def roblox_link(uid) -> str:
    return f"https://www.roblox.com/users/{uid}/profile"

async def app_pending_exists(uid: int, kind: str) -> bool:
    """Есть ли у человека анкета этого типа без решения (старше 7 суток не считаем: карточку могли потерять)."""
    try:
        return bool(await _db_one(
            "SELECT 1 FROM applications_pending WHERE user_id = %s AND kind = %s AND created_at > CURRENT_TIMESTAMP - INTERVAL '7 days'",
            (uid, kind)))
    except Exception as e:
        logging.error(f"Ошибка проверки анкеты без решения: {e}")
        return False

async def app_pending_set(uid: int, kind: str):
    try:
        await _db_exec(
            "INSERT INTO applications_pending (user_id, kind) VALUES (%s, %s) "
            "ON CONFLICT (user_id, kind) DO UPDATE SET created_at = CURRENT_TIMESTAMP", (uid, kind))
    except Exception as e:
        logging.error(f"Ошибка записи анкеты без решения: {e}")

async def app_pending_clear(uid: int, kind: str):
    try:
        await _db_exec("DELETE FROM applications_pending WHERE user_id = %s AND kind = %s", (uid, kind))
    except Exception as e:
        logging.error(f"Ошибка очистки анкеты без решения: {e}")

_APP_PENDING_TEXT = f"{ICON_WARN} Ваша анкета уже отправлена и ждёт решения. Дождитесь ответа, подать вторую до этого нельзя."

def recruit_decision_kb(kind: str, user_id: int):
    return InlineKeyboardMarkup(inline_keyboard=[[
        IB(text="🟢 Принять", callback_data=f"recdec_ok_{kind}_{user_id}"),
        IB(text="🔴 Отклонить", callback_data=f"recdec_no_{kind}_{user_id}")
    ], [IB(text="❓ Задать вопрос", callback_data=f"recq_{kind}_{user_id}")]])

def recruit_ask_kb(kind: str, user_id: int):
    """После решения по анкете остаётся только кнопка вопроса."""
    return InlineKeyboardMarkup(inline_keyboard=[[IB(text="❓ Задать вопрос", callback_data=f"recq_{kind}_{user_id}")]])

async def app_msg_add(msg_id: int, card_id: int, user_id: int, kind: str = "", role: str = ""):
    await _db_exec("INSERT INTO app_msgs (msg_id, card_id, user_id, kind, role) VALUES (%s, %s, %s, %s, %s) "
                   "ON CONFLICT (msg_id) DO NOTHING", (msg_id, card_id, user_id, kind, role or None))

async def app_msg_get(msg_id: int):
    return await _db_one("SELECT card_id, user_id, kind, role FROM app_msgs WHERE msg_id = %s", (msg_id,))

def _recruit_step_prompt(form: dict, step: dict) -> str:
    """Текст шага. Пока тексты не написаны, показывается короткая подсказка по типу шага."""
    if step.get("prompt"):
        return step["prompt"]
    if step["type"] == "photos":
        return (f"📷 Пришлите фото (не меньше {step.get('min', 1)}, не больше {RECRUIT_MAX_PHOTOS}). "
                "Когда отправите все, нажмите «Готово».")
    if step["type"] == "video":
        return (f"🎬 Пришлите видео (каждое не короче {step.get('min_seconds', 1)} сек, можно несколько, не больше {RECRUIT_MAX_VIDEOS}). "
                "Именно видео, не файлом. Когда отправите все, нажмите «Готово».")
    return "Ваш ответ:"

def _recruit_done_kb():
    return InlineKeyboardMarkup(inline_keyboard=[[IB(text="✅ Готово", callback_data="rec_done")]])

async def _recruit_ask(message: Message, kind: str, idx: int):
    form = RECRUIT_FORMS[kind]
    step = form["steps"][idx]
    kb = None   # «Готово» появляется только после первого принятого фото или видео
    if step["type"] == "yesno":
        kb = InlineKeyboardMarkup(inline_keyboard=[[IB(text="✅ Да", callback_data="recyn_yes"), IB(text="❌ Нет", callback_data="recyn_no")]])
    text = _recruit_step_prompt(form, step)
    if idx == 0 and form.get("intro"):
        text = form["intro"] + "\n\n" + text
    await message.answer(text, reply_markup=kb, parse_mode="HTML")

async def recruit_round(kind: str) -> int:
    """Номер «открытия» набора: растёт каждый раз, когда набор включают заново."""
    try:
        return int(await get_setting(f"{kind}_round", "0"))
    except Exception:
        return 0

async def recruit_summary(kind: str) -> str:
    """Итоги текущего набора: сколько подано, принято, отклонено и ждёт решения."""
    rnd = await recruit_round(kind)
    r = await _db_one("SELECT COUNT(*), COUNT(*) FILTER (WHERE result = 'ok'), COUNT(*) FILTER (WHERE result = 'no'), "
                      "COUNT(*) FILTER (WHERE NOT COALESCE(decided, FALSE)) FROM app_history WHERE kind = %s AND round = %s", (kind, rnd))
    total, ok, no, wait = (r or (0, 0, 0, 0))
    return (f"📊 <b>Итоги: {html.escape(RECRUIT_FORMS[kind]['title'])}</b>\n"
            f"Подано анкет: <b>{total}</b>\n✅ Принято: <b>{ok}</b>\n❌ Отклонено: <b>{no}</b>\n⏳ Ждут решения: <b>{wait}</b>"
            + ("\n\nСписок ожидающих: /pending" if wait else ""))

async def post_recruit_summary(kind: str):
    try:
        await bot.send_message(ADMIN_CHAT_ID, await recruit_summary(kind), parse_mode="HTML")
    except Exception as e:
        logging.error(f"Итоги набора не отправлены: {e}")

async def recruit_round_bump(kind: str):
    await set_setting(f"{kind}_round", str(await recruit_round(kind) + 1))

def staff_msg_link(msg_id: int) -> str:
    return f"https://t.me/c/{str(ADMIN_CHAT_ID)[4:]}/{msg_id}"

async def app_history_rows(uid: int, kind: str):
    return await _db_all("SELECT msg_id, round, username, full_name, created_at FROM app_history "
                         "WHERE user_id = %s AND kind = %s ORDER BY id", (uid, kind)) or []

async def _recruit_start(kind: str, message: Message, state: FSMContext, user=None):
    uid = (user or message.from_user).id
    await register_user(uid)
    if await is_banned(uid):
        return
    setting, title, _go = RECRUIT_KINDS[kind]
    if await get_setting(setting, "false") != "true":
        has = await recruit_sub_has(uid, kind)
        await message.answer(_recruit_closed_text(kind, has), reply_markup=await _recruit_closed_kb(uid, kind), parse_mode="HTML")
        return
    if await app_pending_exists(uid, kind):
        await message.answer(_APP_PENDING_TEXT, parse_mode="HTML")
        return
    form = RECRUIT_FORMS[kind]
    if not form["steps"] or form.get("hidden"):
        await message.answer(f"{ICON_WARN} Анкета для набора «{html.escape(form['title'])}» пока не готова. Загляните позже.", parse_mode="HTML")
        return
    await state.clear()
    await state.set_state(RecruitStates.answering)
    await state.update_data(rk=kind, ri=0, ra={}, rphotos=[], rvideos=[])
    await _recruit_ask(message, kind, 0)

async def start_actor_apply(message: Message, state: FSMContext):
    await _recruit_start("actor", message, state)

async def start_operator_apply(message: Message, state: FSMContext):
    await _recruit_start("operator", message, state)

async def start_host_apply(message: Message, state: FSMContext):
    await _recruit_start("host", message, state)

async def start_creative_apply(message: Message, state: FSMContext):
    await _recruit_start("creative", message, state)

@router.message(F.text.in_(btn_texts(BTN_RECRUIT)), F.chat.type == "private")
async def recruit_menu(message: Message, state: FSMContext):
    """Кнопка «Наборы»: показывает только открытые наборы (все закрыты: сообщение об этом)."""
    uid = message.from_user.id
    await register_user(uid)
    if await is_banned(uid):
        return
    await state.clear()
    opened = [(k, v[1]) for k, v in RECRUIT_KINDS.items() if RECRUIT_FORMS[k]["steps"] and not RECRUIT_FORMS[k].get("hidden") and await get_setting(v[0], "false") == "true"]
    if not opened:
        await message.answer(f"{ICON_LOCK} Сейчас все наборы закрыты. Следите за новостями.", parse_mode="HTML")
        return
    kb = InlineKeyboardMarkup(inline_keyboard=[[IB(text=t, callback_data=f"recopen_{k}")] for k, t in opened])
    await message.answer("📝 <b>Открытые наборы</b>\n\nВыберите набор:", reply_markup=kb, parse_mode="HTML")

@router.callback_query(F.data.regexp(r"^recopen_(actor|operator|host|creative)$"))
async def recruit_menu_pick(call: CallbackQuery, state: FSMContext):
    await call.answer()
    await _recruit_start(call.data.split("_", 1)[1], call.message, state, user=call.from_user)

_RECRUIT_STARTERS = {"actor": start_actor_apply, "operator": start_operator_apply, "host": start_host_apply, "creative": start_creative_apply}

async def _recruit_advance(message: Message, state: FSMContext, user):
    """Шаг принят: идём к следующему или отправляем анкету."""
    data = await state.get_data()
    kind, idx = data["rk"], int(data["ri"]) + 1
    form = RECRUIT_FORMS[kind]
    if idx < len(form["steps"]):
        await state.update_data(ri=idx)
        await _recruit_ask(message, kind, idx)
        return
    await _recruit_submit(message, state, user)

@router.callback_query(RecruitStates.answering, F.data.regexp(r"^recyn_(yes|no)$"))
async def recruit_yesno(call: CallbackQuery, state: FSMContext):
    data = await state.get_data()
    kind, idx = data.get("rk"), int(data.get("ri", 0))
    form = RECRUIT_FORMS.get(kind)
    if not form or idx >= len(form["steps"]) or form["steps"][idx]["type"] != "yesno":
        await call.answer()
        return
    step = form["steps"][idx]
    await call.answer()
    try:
        await call.message.edit_reply_markup(reply_markup=None)
    except Exception:
        pass
    if call.data == "recyn_no":
        answers = dict(data.get("ra", {}))
        answers[step["key"]] = "Нет"
        await state.update_data(ra=answers, ryn=False)
        await _recruit_advance(call.message, state, call.from_user)
    else:
        await state.update_data(ryn=True)
        await call.message.answer(step.get("follow") or "Уточните:")

@router.message(RecruitStates.answering, F.chat.type == "private")
async def recruit_answer(message: Message, state: FSMContext):
    data = await state.get_data()
    kind, idx = data.get("rk"), int(data.get("ri", 0))
    form = RECRUIT_FORMS.get(kind)
    if not form or idx >= len(form["steps"]):
        await state.clear()
        return
    step = form["steps"][idx]
    if step["type"] == "yesno":
        if data.get("ryn") and message.text:
            answers = dict(data.get("ra", {}))
            answers[step["key"]] = "Да: " + message.text.strip()
            await state.update_data(ra=answers, ryn=False)
            await _recruit_advance(message, state, message.from_user)
        elif data.get("ryn"):
            await message.answer(f"{ICON_CROSS} Напишите ответ текстом.", parse_mode="HTML")
        else:
            await message.answer(f"{ICON_CROSS} Нажмите кнопку «Да» или «Нет» под вопросом.", parse_mode="HTML")
        return
    if step["type"] == "text":
        if not message.text:
            await message.answer(f"{ICON_CROSS} Здесь нужен текстовый ответ.", parse_mode="HTML")
            return
        txt = message.text.strip()
        if step.get("digits") and not (txt.isdigit() and 1 <= len(txt) <= 3 and int(txt) > 0):
            await message.answer(f"{ICON_CROSS} Напишите только цифры, например: 15", parse_mode="HTML")
            return
        answers = dict(data.get("ra", {}))
        if step.get("roblox"):
            nick = txt.lstrip("@").strip()
            if not re.fullmatch(r"[A-Za-z0-9_]{3,20}", nick):
                await message.answer(f"{ICON_CROSS} Ник Roblox состоит из 3–20 латинских букв, цифр и знака _. Напишите основной ник (username), не отображаемое имя.", parse_mode="HTML")
                return
            try:
                found = await roblox_lookup(nick)
            except Exception as e:
                logging.warning(f"Проверка ника Roblox не удалась: {e}")
                found = "skip"
            if found is None:
                await message.answer(f"{ICON_CROSS} Аккаунт Roblox с ником <b>{html.escape(nick)}</b> не найден. Нужен основной ник (username), "
                                     "а не отображаемое имя (display name). Проверьте написание и отправьте ещё раз.", parse_mode="HTML")
                return
            if found == "skip":
                answers[step["key"]] = nick + " (не проверен: Roblox не ответил)"
            else:
                answers[step["key"]] = found[1]
                answers[step["key"] + "_id"] = found[0]
        else:
            answers[step["key"]] = txt
        await state.update_data(ra=answers)
        await _recruit_advance(message, state, message.from_user)
    elif step["type"] in ("photos", "video"):
        if step.get("optional") and message.text:
            answers = dict(data.get("ra", {}))
            answers[step["key"]] = message.text.strip()
            await state.update_data(ra=answers)
            if step["type"] == "photos" and not (await state.get_data()).get("rphotos"):
                await _recruit_advance(message, state, message.from_user)
            else:
                await message.answer("Принято. Нажмите «Готово».", reply_markup=_recruit_done_kb(), parse_mode="HTML")
            return
        await _recruit_media(message, state, step)

async def _recruit_media(message: Message, state: FSMContext, step: dict):
    """Фото или видео. Альбом приходит отдельными сообщениями одновременно: считаем под замком, отвечаем один раз."""
    uid = message.from_user.id
    is_photo = step["type"] == "photos"
    vid = None if is_photo else (message.video or message.video_note)
    if is_photo and not message.photo:
        await message.answer(f"{ICON_CROSS} Нужны именно фото. Отправьте их сюда и нажмите «Готово».", parse_mode="HTML")
        return
    if not is_photo and not vid:
        await message.answer(f"{ICON_CROSS} Нужно видео. Отправьте его как видео, а не файлом.", parse_mode="HTML")
        return
    lock = _REC_LOCKS.setdefault(uid, asyncio.Lock())
    async with lock:
        data = await state.get_data()
        key, limit = ("rphotos", RECRUIT_MAX_PHOTOS) if is_photo else ("rvideos", RECRUIT_MAX_VIDEOS)
        items = list(data.get(key, []))
        if len(items) >= limit:
            reply = f"{ICON_WARN} Больше {limit} {'фото' if is_photo else 'видео'} принять не могу. Нажмите «Готово»."
        else:
            reply = None
            if is_photo:
                items.append(message.photo[-1].file_id)
            else:
                need = int(step.get("min_seconds", 1))
                dur = int(getattr(vid, "duration", 0) or 0)
                if dur < need:
                    await message.answer(
                        f"{ICON_CROSS} Видео слишком короткое: {dur} сек. Нужно не меньше {need} сек. Пришлите другое видео.",
                        parse_mode="HTML")
                    return
                items.append({"id": vid.file_id, "sec": dur, "note": bool(message.video_note)})
            await state.update_data(**{key: items})
        token = _REC_TOKEN.get(uid, 0) + 1
        _REC_TOKEN[uid] = token
        count = len(items)
    if message.media_group_id:
        await asyncio.sleep(1.2)          # ждём остальной альбом
        if _REC_TOKEN.get(uid) != token:
            return                        # пришло ещё медиа: ответит последнее
    if reply is None:
        need = int(step.get("min", 1)) if is_photo else 1
        tail = "Можно нажать «Готово»." if count >= need else f"Нужно ещё хотя бы {need - count}."
        reply = f"{ICON_CHECK} {'Фото' if is_photo else 'Видео'} принято: {count}. {tail}"
    old_id = _REC_LASTKB.get(uid)
    if old_id:
        try:
            await bot.edit_message_reply_markup(chat_id=message.chat.id, message_id=old_id, reply_markup=None)
        except Exception:
            pass
    sent = await message.answer(reply, reply_markup=_recruit_done_kb(), parse_mode="HTML")
    _REC_LASTKB[uid] = sent.message_id

@router.callback_query(F.data == "rec_done", RecruitStates.answering)
async def recruit_done(call: CallbackQuery, state: FSMContext):
    data = await state.get_data()
    kind, idx = data.get("rk"), int(data.get("ri", 0))
    form = RECRUIT_FORMS.get(kind)
    if not form or idx >= len(form["steps"]):
        await call.answer()
        return
    step = form["steps"][idx]
    if step["type"] not in ("photos", "video"):
        await call.answer()
        return
    if step["type"] == "photos":
        have, need, what = len(data.get("rphotos", [])), int(step.get("min", 1)), "фото"
    else:
        have, need, what = len(data.get("rvideos", [])), 1, "видео"
    if have < need:
        await call.answer(f"Нужно не меньше {need} {what}, сейчас {have}.", show_alert=True)
        return
    try:
        await call.message.edit_reply_markup(reply_markup=None)
    except Exception:
        pass
    await call.answer()
    await _recruit_advance(call.message, state, call.from_user)

async def _recruit_post_card(kind: str, user, text: str, photos: list, vids: list, head: str = ""):
    """Анкета в чат стаффа: фото и видео человека, текст анкеты и кнопки решения под ними.
    У альбома кнопок быть не может, поэтому последнее медиа уходит отдельным сообщением с подписью и кнопками."""
    kb = recruit_decision_kb(kind, user.id)
    text = html_cut(text, 4000)
    long_text = html_visible_len(text) > 900
    caption = html_cut(head if (long_text and head) else text, 900)   # 1024 минус место под строку о решении
    regular = [InputMediaPhoto(media=p) for p in photos]
    notes = []
    for v in vids:
        if v.get("note"):
            notes.append(v["id"])
        else:
            regular.append(InputMediaVideo(media=v["id"]))
    try:
        for nid in notes:
            await bot.send_video_note(ADMIN_CHAT_ID, nid)
        if not regular:
            return await bot.send_message(ADMIN_CHAT_ID, text, reply_markup=kb, parse_mode="HTML")
        if long_text:
            # длинная анкета: сначала все фото и видео без подписи, а полный текст с кнопками идёт последним, под ними
            for i in range(0, len(regular), 10):
                chunk = regular[i:i + 10]
                if len(chunk) == 1:
                    m = chunk[0]
                    if isinstance(m, InputMediaVideo):
                        await bot.send_video(ADMIN_CHAT_ID, m.media)
                    else:
                        await bot.send_photo(ADMIN_CHAT_ID, m.media)
                else:
                    await bot.send_media_group(ADMIN_CHAT_ID, media=chunk)
            return await bot.send_message(ADMIN_CHAT_ID, text, reply_markup=kb, parse_mode="HTML")
        head, last = regular[:-1], regular[-1]
        for i in range(0, len(head), 10):
            chunk = head[i:i + 10]
            if len(chunk) == 1:
                m = chunk[0]
                if isinstance(m, InputMediaVideo):
                    await bot.send_video(ADMIN_CHAT_ID, m.media)
                else:
                    await bot.send_photo(ADMIN_CHAT_ID, m.media)
            else:
                await bot.send_media_group(ADMIN_CHAT_ID, media=chunk)
        if isinstance(last, InputMediaVideo):
            return await bot.send_video(ADMIN_CHAT_ID, last.media, caption=caption, reply_markup=kb, parse_mode="HTML")
        return await bot.send_photo(ADMIN_CHAT_ID, last.media, caption=caption, reply_markup=kb, parse_mode="HTML")
    except Exception as e:
        logging.error(f"Анкета {kind} от {user.id}: не удалось переслать медиа: {e}")
        sent = await bot.send_message(ADMIN_CHAT_ID, text, reply_markup=kb, parse_mode="HTML")
        await bot.send_message(ADMIN_CHAT_ID, f"{ICON_WARN} Не удалось переслать фото или видео анкеты, попросите их у человека.", parse_mode="HTML")
        return sent

async def _recruit_submit(message: Message, state: FSMContext, user):
    """Отправка анкеты под замком: двойное нажатие «Готово» или дубль сообщения давали две карточки."""
    async with _REC_LOCKS.setdefault(user.id, asyncio.Lock()):
        if not (await state.get_data()).get("rk"):
            return   # первая отправка уже прошла и очистила состояние
        await _recruit_submit_locked(message, state, user)

async def _recruit_submit_locked(message: Message, state: FSMContext, user):
    data = await state.get_data()
    kind = data["rk"]
    form = RECRUIT_FORMS[kind]
    if not user.username:
        await message.answer(
            f"{ICON_WARN} <b>У вас не установлен @username в профиле Telegram!</b>\n\n"
            "Для связи с администрацией нужен юзернейм. Установите его в настройках Telegram и отправьте анкету заново.",
            reply_markup=await main_keyboard(user.id), parse_mode="HTML")
        await state.clear()
        return
    if await app_pending_exists(user.id, kind):
        await state.clear()
        await message.answer(_APP_PENDING_TEXT, reply_markup=await main_keyboard(user.id), parse_mode="HTML")
        return
    photos, vids = list(data.get("rphotos", [])), list(data.get("rvideos", []))
    _ans_cut = 200 if len(form["steps"]) > 9 else 150
    lines = []
    n = 0
    for st in form["steps"]:
        if st["type"] in ("text", "yesno") or (st.get("optional") and data.get("ra", {}).get(st["key"])):
            n += 1
            val = html.escape(str(data.get('ra', {}).get(st['key'], ''))[:_ans_cut])
            rid = data.get('ra', {}).get(st['key'] + "_id")
            if rid:
                val = f'<a href="{roblox_link(rid)}">{val}</a>'
            lines.append(f"{n}. <b>{html.escape(st.get('label', st['key']))}:</b> {val}")
    media_line = ""
    if photos:
        media_line += f"\n📷 <b>Фото:</b> {len(photos)} шт."
    if vids:
        media_line += f"\n🎬 <b>Видео:</b> {len(vids)} шт."
    top = (
        f"📝 <b>Новая заявка: {html.escape(form['title'])}</b>\n\n"
        f"👤 От: {get_user_mention(user)}\n🆔 ID: <code>{user.id}</code>\n👤 Username: @{html.escape(user.username)}"
    )
    cur_round = await recruit_round(kind)
    prev = [r for r in await app_history_rows(user.id, kind) if int(r[1] or 0) == cur_round]   # только этот набор: после нового открытия счёт с нуля
    if prev:
        last = prev[-1]
        old_name, old_un = (last[3] or ""), (last[2] or "")
        changed = (old_name != (user.full_name or "")) or (old_un != (user.username or ""))
        top += (f'\n\n⚠️ <b>ОСТОРОЖНО: уже подавал(а) анкету в этом наборе</b> (раз: {len(prev)}). '
                f'<a href="{staff_msg_link(last[0])}">Прошлая анкета</a> от {last[4].astimezone(MSK_TZ).strftime("%d.%m %H:%M")}'
                f'\nТогда: {html.escape(old_name)} {("@" + html.escape(old_un)) if old_un else "(без @username)"}'
                + ("\n❗ <b>Профиль изменился</b>" if changed else ""))
    rb_id = data.get("ra", {}).get("roblox_id")
    if rb_id:
        try:
            twins = await _db_all("SELECT user_id, kind, msg_id, username, full_name FROM app_history WHERE roblox_id = %s AND user_id <> %s ORDER BY id DESC LIMIT 5",
                                  (int(rb_id), user.id)) or []
        except Exception as e:
            logging.error(f"Проверка повтора ника Roblox: {e}")
            twins = []
        if twins:
            top += "\n\n🚨 <b>Этот ник Roblox уже указывали другие люди:</b>"
            for t_uid, t_kind, t_mid, t_un, t_name in twins:
                lnk = f' · <a href="{staff_msg_link(t_mid)}">анкета</a>' if t_mid else ""
                top += (f"\n• {html.escape(t_name or str(t_uid))}{(' @' + html.escape(t_un)) if t_un else ''} (<code>{t_uid}</code>), "
                        f"{html.escape(RECRUIT_FORMS.get(t_kind, {}).get('title', t_kind or ''))}{lnk}")
    head = top + media_line                                   # коротко: для подписи к медиа
    text = top + ("\n\n" + "\n".join(lines) if lines else "") + media_line   # полная анкета
    await app_pending_set(user.id, kind)
    await state.clear()
    try:
        sent = await _recruit_post_card(kind, user, text, photos, vids, head)
    except Exception:
        await app_pending_clear(user.id, kind)
        raise
    await map_message(sent.message_id, user.id, 0)
    await app_msg_add(sent.message_id, sent.message_id, user.id, kind, "card")
    try:
        await _db_exec("INSERT INTO app_history (user_id, kind, msg_id, round, username, full_name, roblox_id) VALUES (%s, %s, %s, %s, %s, %s, %s)",
                       (user.id, kind, sent.message_id, await recruit_round(kind), user.username or "", user.full_name or "",
                        int(rb_id) if rb_id else None))
    except Exception as e:
        logging.error(f"Не удалось записать историю анкеты: {e}")
    await message.answer(f"{ICON_CHECK} Ваша анкета успешно отправлена администрации! Ожидайте ответа.{get_night_notice_application()}",
                         reply_markup=await main_keyboard(user.id), parse_mode="HTML")

async def _mark_application_decision(call: CallbackQuery, accepted: bool, kind: str = "", target_uid: int = 0) -> bool:
    """Дописывает в анкету, кто и когда принял решение. False, если решение уже есть."""
    cur_html = call.message.html_text or ""
    if "<b>Принял:</b>" in cur_html or "<b>Отклонил:</b>" in cur_html:
        await call.answer("Эта анкета уже обработана.", show_alert=True)
        return False
    who = get_user_mention(call.from_user)
    uname = f" (@{call.from_user.username})" if call.from_user.username else ""
    when = datetime.now(MSK_TZ).strftime("%d.%m %H:%M")
    if accepted:
        line = f"\n\n🟢 <b>Статус:</b> Одобрено ✅\n👤 <b>Принял:</b> {who}{uname} · {when} МСК"
    else:
        line = f"\n\n🔴 <b>Статус:</b> Отклонено ❌\n👤 <b>Отклонил:</b> {who}{uname} · {when} МСК"
    if call.message.photo or call.message.video:
        await call.message.edit_caption(caption=html_cut(cur_html + line, 1024), parse_mode="HTML",
                                        reply_markup=None)
    else:
        await call.message.edit_text(cur_html + line, parse_mode="HTML",
                                     reply_markup=None)
    if kind and target_uid:
        await app_pending_clear(target_uid, kind)
        try:
            await _db_exec("UPDATE app_history SET decided = TRUE, result = %s WHERE msg_id = %s",
                           ("ok" if accepted else "no", call.message.message_id))
        except Exception as e:
            logging.error(f"Не удалось отметить решение по анкете: {e}")
    await call.answer("Заявка принята!" if accepted else "Заявка отклонена!")
    return True

def team_chat_id(kind: str) -> int:
    raw = os.getenv(f"TEAM_CHAT_ID_{kind.upper()}") or os.getenv("TEAM_CHAT_ID") or ""
    try:
        return int(raw.strip())
    except Exception:
        return 0

async def _send_chunks(chat_id: int, lines: list, reply_to: int = None):
    """Длинный список режем на сообщения по 3800 символов."""
    buf = ""
    for ln in lines:
        if len(buf) + len(ln) + 1 > 3800:
            await bot.send_message(chat_id, buf, parse_mode="HTML", reply_to_message_id=reply_to, link_preview_options=LinkPreviewOptions(is_disabled=True))
            buf, reply_to = "", None
        buf += ln + "\n"
    if buf.strip():
        await bot.send_message(chat_id, buf, parse_mode="HTML", reply_to_message_id=reply_to, link_preview_options=LinkPreviewOptions(is_disabled=True))

@router.message(Command("joins"), F.chat.id == ADMIN_CHAT_ID)
async def cmd_joins(message: Message):
    """Журнал входов по личным ссылкам: кто, когда, кому выдана ссылка и что сделал бот."""
    if not await can_decide_application(message.from_user.id):
        return
    rows = await _db_all("SELECT ts, owner_id, user_id, kind, username, full_name, result FROM team_joins ORDER BY id DESC LIMIT 30") or []
    if not rows:
        await message.reply("Входов по ссылкам пока нет.")
        return
    lines = ["🚪 <b>Входы по ссылкам</b> (последние 30)\n"]
    for ts, owner, uid, kind, un, name, res in rows:
        who = html.escape(name or str(uid)) + (f" @{html.escape(un)}" if un else "")
        diff = "" if owner == uid else f" ❗ ссылка была для <code>{owner}</code>"
        lines.append(f"• {ts.astimezone(MSK_TZ).strftime('%d.%m %H:%M')} {who} (<code>{uid}</code>), "
                     f"{html.escape(RECRUIT_FORMS.get(kind, {}).get('title', kind or ''))}: {html.escape(res or '')}{diff}")
    await _send_chunks(message.chat.id, lines, message.message_id)

@router.message(Command("clearkb"))
async def cmd_clearkb(message: Message):
    """Убирает «залипшую» кнопку-клавиатуру внизу чата (например, оставленную чужим конструктором ботов)."""
    if message.chat.type != "private" and message.chat.id != ADMIN_CHAT_ID:
        return
    if message.chat.id == ADMIN_CHAT_ID and not await can_decide_application(message.from_user.id) and not await is_main_admin(message.from_user.id):
        return
    await message.answer("Клавиатура убрана.", reply_markup=ReplyKeyboardRemove())

def team_chat_ids() -> set:
    ids = set()
    for k, v in os.environ.items():
        if k == "TEAM_CHAT_ID" or k.startswith("TEAM_CHAT_ID_"):
            try:
                ids.add(int(v.strip()))
            except Exception:
                pass
    return ids

class TeamMemberLogger(BaseMiddleware):
    """Пишет в журнал входы, выходы, удаления и баны в командных группах (и кто это сделал). Работает до остальных обработчиков."""
    async def __call__(self, handler, event, data):
        try:
            if isinstance(event, ChatMemberUpdated) and event.chat.id in team_chat_ids():
                o, n = event.old_chat_member, event.new_chat_member
                o_in = o.status in ("member", "administrator", "creator") or (o.status == "restricted" and getattr(o, "is_member", False))
                n_in = n.status in ("member", "administrator", "creator") or (n.status == "restricted" and getattr(n, "is_member", False))
                if o.status != n.status and (o_in != n_in or n.status == "kicked"):
                    actor = event.from_user
                    await _db_exec("INSERT INTO team_events (chat_id, user_id, old_status, new_status, actor_id, actor_name) VALUES (%s, %s, %s, %s, %s, %s)",
                                   (event.chat.id, n.user.id, o.status, n.status, actor.id if actor else None,
                                    (actor.full_name + (f" @{actor.username}" if actor.username else "")) if actor else ""))
        except Exception as e:
            logging.error(f"Журнал командной группы: {e}")
        return await handler(event, data)

dp.chat_member.outer_middleware(TeamMemberLogger())

async def team_member_state(cid: int, uid: int) -> str:
    """Понятная строка: в группе, вышел сам, удалён или забанен (кем и когда) либо не заходил."""
    try:
        st = (await bot.get_chat_member(cid, uid)).status
    except Exception:
        return "❔ не удалось проверить"
    ev = await _db_one("SELECT ts, old_status, new_status, actor_id, actor_name FROM team_events WHERE chat_id = %s AND user_id = %s ORDER BY id DESC LIMIT 1", (cid, uid))
    when = ev[0].astimezone(MSK_TZ).strftime("%d.%m %H:%M") if ev else ""
    if st in ("member", "administrator", "creator", "restricted"):
        return f"✅ в группе" + (f" с {when}" if ev and ev[2] in ("member", "administrator", "restricted") else "")
    if st == "kicked":
        who = f" — {html.escape(ev[4])}" if ev and ev[4] and ev[3] != uid else (" (кто, не известно: до включения журнала)" if not ev else "")
        return f"🥾 удалён{who}" + (f", {when}" if ev else "")
    if st == "left":
        if not ev:
            return "🚪 не в группе (не заходил или вышел до включения журнала)"
        if ev[3] and ev[3] != uid:
            return f"🥾 удалён — {html.escape(ev[4])}, {when}"
        return f"🚪 вышел сам, {when}"
    return f"❔ {html.escape(st)}"

async def send_rich_team_table(chat_id: int, title: str, rows: list) -> bool:
    """Настоящая таблица Telegram (метод sendRichMessage, Bot API 10.1). Возвращает False, если не вышло."""
    def cell(text, header=False, align="left"):
        c = {"text": text if text else "—", "align": align, "valign": "middle"}
        if header:
            c["is_header"] = True
        return c
    table = [[cell(h, True) for h in ("Ник", "Юз", "ID", "Группа", "Анкета")]]
    for name, un, uid, state, mid in rows:
        link = [{"type": "url", "text": "анкета", "url": staff_msg_link(mid)}] if mid else "—"
        table.append([cell(name), cell(un), cell(uid), cell(state), cell(link)])
    payload = {"chat_id": chat_id, "rich_message": {"blocks": [{"type": "table", "is_bordered": True, "is_striped": True,
                                                              "caption": title, "cells": table}]}}
    try:
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=20)) as sess:
            async with sess.post(f"https://api.telegram.org/bot{BOT_TOKEN}/sendRichMessage", json=payload) as r:
                data = await r.json()
        if data.get("ok"):
            return True
        logging.warning(f"sendRichMessage не принят: {data.get('description')}")
    except Exception as e:
        logging.warning(f"sendRichMessage не удался: {e}")
    return False

async def team_state_short(cid: int, uid: int) -> str:
    """Короткий статус для таблицы /team (без разметки и без времени)."""
    try:
        st = (await bot.get_chat_member(cid, uid)).status
    except Exception:
        return "❔ не проверить"
    ev = await _db_one("SELECT new_status, actor_id, actor_name FROM team_events WHERE chat_id = %s AND user_id = %s ORDER BY id DESC LIMIT 1", (cid, uid))
    if st in ("member", "administrator", "creator", "restricted"):
        return "✅ в группе"
    if st in ("kicked", "left") and ev and ev[1] and ev[1] != uid:
        by = (ev[2] or "").split(" @")[0][:12]
        return f"🥾 удалён ({by})" if by else "🥾 удалён"
    if st == "kicked":
        return "🥾 удалён"
    if st == "left":
        return "🚪 вышел" if ev else "🚪 не заходил"
    return "❔ " + st

@router.message(Command("pending"), F.chat.id == ADMIN_CHAT_ID)
async def cmd_pending(message: Message):
    if not await can_decide_application(message.from_user.id):
        return
    rows = await _db_all("SELECT p.user_id, p.kind, p.created_at, "
                         "(SELECT h.msg_id FROM app_history h WHERE h.user_id = p.user_id AND h.kind = p.kind ORDER BY h.id DESC LIMIT 1), "
                         "(SELECT h.username FROM app_history h WHERE h.user_id = p.user_id AND h.kind = p.kind ORDER BY h.id DESC LIMIT 1), "
                         "(SELECT h.full_name FROM app_history h WHERE h.user_id = p.user_id AND h.kind = p.kind ORDER BY h.id DESC LIMIT 1) "
                         "FROM applications_pending p ORDER BY p.created_at") or []
    if not rows:
        await message.reply("✅ Анкет без решения нет.")
        return
    lines = [f"⏳ <b>Анкеты без решения: {len(rows)}</b>\n"]
    for uid, kind, ts, mid, un, name in rows:
        title = RECRUIT_FORMS.get(kind, {}).get("title", kind)
        who = html.escape(name or str(uid)) + (f" @{html.escape(un)}" if un else "")
        when = ts.astimezone(MSK_TZ).strftime("%d.%m %H:%M")
        link = f' · <a href="{staff_msg_link(mid)}">анкета</a>' if mid else " · ссылки на анкету нет"
        lines.append(f"• <b>{html.escape(title)}</b>: {who} (<code>{uid}</code>), {when}{link}")
    await _send_chunks(message.chat.id, lines, message.message_id)

@router.message(Command("team"), F.chat.id == ADMIN_CHAT_ID)
async def cmd_team(message: Message):
    """Принятые по наборам (последние 2 набора каждого вида) и отметка, кто сейчас в командной группе."""
    if not await can_decide_application(message.from_user.id):
        return
    note = "" if any(team_chat_id(k) for k in RECRUIT_KINDS) else "\n⚠️ Не задана TEAM_CHAT_ID: членство в группе проверить нельзя."
    await bot.send_message(message.chat.id, "👥 <b>Принятые по наборам</b> (последние 2 набора каждого вида)" + note, parse_mode="HTML", reply_to_message_id=message.message_id)
    out = []
    shown = 0   # сколько настоящих таблиц уже отправлено
    for kind in RECRUIT_KINDS:
        acc = await _db_all("SELECT target, details, ts FROM admin_log WHERE action = %s ORDER BY ts DESC LIMIT 200",
                            (f"recruit_{kind}_accept",)) or []
        people = {}
        for tgt, details, ts in acc:
            m = re.search(r"\d+", tgt or "") or re.search(r"\d+", details or "")   # ID пишется в поле target ("ID 123")
            if not m:
                continue
            uid = int(m.group(0))
            if uid in people:
                continue
            h = await _db_one("SELECT msg_id, round, username, full_name FROM app_history WHERE user_id = %s AND kind = %s AND created_at <= %s "
                              "ORDER BY id DESC LIMIT 1", (uid, kind, ts))
            if not h:
                h = await _db_one("SELECT msg_id, round, username, full_name FROM app_history WHERE user_id = %s AND kind = %s ORDER BY id DESC LIMIT 1", (uid, kind))
            people[uid] = (ts, int(h[1] or 0) if h else 0, h[0] if h else None, h[2] if h else "", h[3] if h else "")
        if not people:
            continue
        rounds = sorted({v[1] for v in people.values()}, reverse=True)[:2]
        cid = team_chat_id(kind)
        rows = []
        for uid, (ts, rnd, mid, un, name) in sorted(people.items(), key=lambda kv: kv[1][0], reverse=True):
            if rnd not in rounds:
                continue
            if not name and not un:
                continue   # о человеке известен только ID (принят до появления истории анкет): в таблицу не включаем
            state = "группа не задана"
            if cid:
                state = await team_state_short(cid, uid)
                await asyncio.sleep(0.05)
            rows.append(((name or "—")[:30], ("@" + un) if un else "—", str(uid), state, mid))
        if not rows:
            continue
        if await send_rich_team_table(message.chat.id, RECRUIT_FORMS[kind]["title"], rows):
            shown += 1
            continue   # настоящая таблица Telegram (Bot API 10.1+) ушла; иначе ниже запасной вариант
        # запасной вариант: моноширинная таблица в блоке кода, анкеты ссылками ниже по номерам
        for start in range(0, len(rows), 12):
            part = rows[start:start + 12]
            w = [max(len(r[i]) for r in part + [("Ник", "Юз", "ID", "Группа", 0)]) for i in range(4)]
            def fmt(n, u, i, g, num):
                return f"{num:>2} " + " | ".join(x.ljust(w[k]) for k, x in enumerate((n, u, i, g)))
            body = [fmt("Ник", "Юз", "ID", "Группа", "№")]
            body.append("-" * len(body[0]))
            links = []
            for k, (n, u, i, g, mid) in enumerate(part, start + 1):
                body.append(fmt(n, u, i, g, str(k)))
                if mid:
                    links.append(f'<a href="{staff_msg_link(mid)}">{k}</a>')
            msg = (f"<b>{html.escape(RECRUIT_FORMS[kind]['title'])}</b>\n<pre>{html.escape(chr(10).join(body))}</pre>"
                   + (f"\nАнкеты: {' · '.join(links)}" if links else ""))
            out.append(msg)
    if not out and not shown:
        await bot.send_message(message.chat.id, "Принятых по наборам в журнале пока нет.")
        return
    for m_ in out:
        await bot.send_message(message.chat.id, m_, parse_mode="HTML", link_preview_options=LinkPreviewOptions(is_disabled=True))

_TEAM_LINK_LOCK = asyncio.Lock()

async def _send_retry(chat_id: int, text: str, **kw):
    """Отправка с повтором при лимитах Telegram. Бросает исключение, если не вышло."""
    for attempt in range(4):
        try:
            return await bot.send_message(chat_id, text, **kw)
        except TelegramRetryAfter as e:
            await asyncio.sleep(min(int(e.retry_after) + 1, 60))
        except (TelegramForbiddenError, TelegramBadRequest):
            raise
        except Exception:
            if attempt >= 2:
                raise
            await asyncio.sleep(2)
    raise RuntimeError("Telegram не принял сообщение после повторов")

async def _make_team_link(kind: str, uid: int):
    """Ссылка в командную группу для принятого: вход по заявке. Группа задаётся переменной TEAM_CHAT_ID
    (или TEAM_CHAT_ID_<ВИД>, например TEAM_CHAT_ID_ACTOR). Возвращает (ссылка, причина ошибки)."""
    cid = team_chat_id(kind)
    if not cid:
        return None, "не задана переменная TEAM_CHAT_ID"
    # Под замком и с повтором: при пачке принятых подряд Telegram отвечает «слишком часто», и ссылка раньше молча не создавалась
    async with _TEAM_LINK_LOCK:
        inv, last_err = None, ""
        for attempt in range(5):
            try:
                inv = await bot.create_chat_invite_link(cid, name=f"{kind} {uid}"[:32], creates_join_request=True)
                break
            except TelegramRetryAfter as e:
                last_err = f"Telegram просит подождать {e.retry_after} с"
                await asyncio.sleep(min(int(e.retry_after) + 1, 60))
            except Exception as e:
                last_err = str(e)[:100]
                if attempt >= 1:
                    break
                await asyncio.sleep(2)
        if not inv:
            return None, f"не удалось создать ссылку ({last_err})"
        await asyncio.sleep(1)   # небольшая пауза между ссылками, чтобы не упереться в лимит
    try:
        await _db_exec("INSERT INTO team_links (link, user_id, kind, chat_id) VALUES (%s, %s, %s, %s) ON CONFLICT (link) DO NOTHING",
                       (inv.invite_link, uid, kind, cid))
    except Exception as e:
        logging.error(f"Не удалось записать ссылку в базу: {e}")
    return inv.invite_link, ""

@router.chat_join_request()
async def team_join_request(req: ChatJoinRequest):
    """Заявка по нашей персональной ссылке: тот, кому выдали, одобряется сразу и ссылка гаснет; чужой отклоняется."""
    inv = req.invite_link
    row = await _db_one("SELECT user_id, kind FROM team_links WHERE link = %s", (inv.invite_link,)) if inv else None
    if not row:
        return
    owner, kind = int(row[0]), row[1]
    who = req.from_user
    mention = f"{get_user_mention(who)}{(' (@' + html.escape(who.username) + ')') if who.username else ''} | ID: <code>{who.id}</code>"
    async def _log_join(result: str):
        try:
            await _db_exec("INSERT INTO team_joins (owner_id, user_id, kind, username, full_name, result) VALUES (%s, %s, %s, %s, %s, %s)",
                           (owner, who.id, kind, who.username or "", who.full_name or "", result))
        except Exception as e:
            logging.error(f"Журнал входов: {e}")
    auto = (await get_setting("team_autoapprove", "false")) == "true"
    result = ""   # итог пишется в журнал после попытки, а не заранее
    if not auto:
        result = "заявка пришла (автоприём выкл)" + ("" if who.id == owner else " [не тот человек]")
        note = (f"📨 Заявка в команду по ссылке для <code>{owner}</code> ({html.escape(RECRUIT_FORMS.get(kind, {}).get('title', kind or ''))}) от {mention}. "
                + ("Это тот, кому ссылку выдали." if who.id == owner else "❗ Это НЕ тот, кому ссылку выдали.")
                + " Автоприём выключен, решайте сами в группе.")
    elif who.id == owner:
        try:
            try:
                await bot.approve_chat_join_request(req.chat.id, who.id)
            except TelegramBadRequest as e1:
                if "HIDE_REQUESTER_MISSING" not in str(e1):
                    raise
                await asyncio.sleep(3)   # заявка могла ещё не дойти до серверов: повторяем один раз
                await bot.approve_chat_join_request(req.chat.id, who.id)
            try:
                await bot.revoke_chat_invite_link(req.chat.id, inv.invite_link)
            except Exception:
                pass
            await _db_exec("DELETE FROM team_links WHERE link = %s", (inv.invite_link,))
            note = f"✅ По ссылке вошёл тот, кому её выдали: {mention}. Ссылка отозвана."
            result = "одобрен"
        except Exception as e:
            # HIDE_REQUESTER_MISSING: заявки уже нет (одобрена вручную или повторным событием, либо человек её отозвал)
            result = "НЕ одобрен: " + str(e)[:80]
            member = False
            try:
                member = (await bot.get_chat_member(req.chat.id, who.id)).status in ("member", "administrator", "creator", "restricted")
            except Exception:
                pass
            if member:
                try:
                    await bot.revoke_chat_invite_link(req.chat.id, inv.invite_link)
                except Exception:
                    pass
                await _db_exec("DELETE FROM team_links WHERE link = %s", (inv.invite_link,))
                await _log_join("уже в группе (одобрено ранее или вручную)")
                return   # человек уже в группе: повторное событие или одобрили руками, шуметь не нужно
            if "HIDE_REQUESTER_MISSING" in str(e):
                note = (f"ℹ️ Заявка {mention} исчезла до одобрения: Telegram говорит «заявки нет» (HIDE_REQUESTER_MISSING), человека в группе нет. "
                        "Это не отказ и не одобрение. Ссылка рабочая, человеку отправлено сообщение нажать на неё ещё раз.")
                try:
                    await bot.send_message(who.id, "Ваша заявка на вход в группу не дошла до нас. Нажмите на ссылку из сообщения о принятии ещё раз и отправьте заявку заново.")
                except Exception:
                    pass
            else:
                note = f"⚠️ Не удалось одобрить заявку {mention}: {html.escape(str(e)[:100])}. Одобрите вручную."
    else:
        try:
            await bot.decline_chat_join_request(req.chat.id, who.id)
        except Exception:
            pass
        result = "отклонён: чужой"
        note = (f"🚫 По личной ссылке для <code>{owner}</code> ({html.escape(RECRUIT_FORMS.get(kind, {}).get('title', kind or ''))}) "
                f"пытался войти другой человек: {mention}. Заявка отклонена, ссылка осталась рабочей для владельца.")
    await _log_join(result or "—")
    try:
        await bot.send_message(ADMIN_CHAT_ID, note, parse_mode="HTML")
    except Exception:
        pass

_RECRUIT_ROLES = {"actor": ("актёром", "актёра"), "operator": ("оператором", "оператора"), "host": ("ведущим", "ведущего"), "creative": ("творческой личностью", "творческую личность")}

@router.callback_query(F.data.regexp(r"^recq_(actor|operator|host|creative)_\d+$"))
async def recruit_ask_button(call: CallbackQuery):
    """Стафф нажал «Задать вопрос» на анкете: просим ответить Reply, вопрос уйдёт человеку от бота."""
    if not await can_decide_application(call.from_user.id):
        await call.answer("❌ Вопросы по анкетам задают только ответственные по наборам.", show_alert=True)
        return
    _, kind, uid_s = call.data.split("_")
    await call.answer()
    prompt = await bot.send_message(
        ADMIN_CHAT_ID,
        f"❓ {call.from_user.mention_html()}, ответьте Reply на это сообщение вопросом, и я отправлю его человеку от имени поддержки. "
        "Он сможет ответить кнопкой, ответ придёт сюда.",
        reply_to_message_id=call.message.message_id, parse_mode="HTML")
    await app_msg_add(prompt.message_id, call.message.message_id, int(uid_s), kind, "prompt")

async def app_decided(card_id: int) -> bool:
    """По этой карточке уже принято решение (принята или отклонена)."""
    try:
        row = await _db_one("SELECT decided FROM app_history WHERE msg_id = %s", (card_id,))
        return bool(row and row[0])
    except Exception:
        return False

async def relay_app_question(message: Message, card_id: int, user_id: int, kind: str) -> bool:
    """Вопрос стаффа по анкете человеку в ЛС, под ним кнопка «Ответить»."""
    if await app_decided(card_id):
        await message.answer(f"{ICON_WARN} По этой анкете уже принято решение, вопрос человеку не отправлен.", parse_mode="HTML")
        return False
    text = (message.text or message.caption or "").strip()
    form = RECRUIT_FORMS.get(kind) or {}
    head = f"💬 <b>Вопрос по вашей анкете{(' (' + html.escape(form.get('title', '')) + ')') if form.get('title') else ''}:</b>"
    kb = InlineKeyboardMarkup(inline_keyboard=[[IB(text="✍️ Ответить", callback_data=f"recans_{card_id}")]])
    try:
        await relay_message(message, user_id, head, text, reply_markup=kb)
    except Exception as e:
        await message.answer(f"❌ Не удалось отправить (возможно, человек заблокировал бота): {e}")
        return False
    try:
        await message.react([{"type": "emoji", "emoji": "👍"}])
    except Exception:
        pass
    return True

@router.callback_query(F.data.regexp(r"^recans_\d+$"))
async def recruit_answer_button(call: CallbackQuery, state: FSMContext):
    await call.answer()
    await state.set_state(RecruitStates.chatting)
    await state.update_data(rc_card=int(call.data.split("_")[1]))
    await call.message.answer("✍️ Напишите ответ одним сообщением (можно с фото или видео), я передам его поддержке.")

@router.message(RecruitStates.chatting, F.chat.type == "private")
async def recruit_chat_message(message: Message, state: FSMContext):
    data = await state.get_data()
    card_id = int(data.get("rc_card", 0))
    row = await app_msg_get(card_id)
    kind = row[2] if row else ""
    user = message.from_user
    head_txt = (f"💬 <b>Ответ по анкете</b> от {get_user_mention(user)}"
                + (f" (@{html.escape(user.username)})" if user.username else "") + f" | ID: <code>{user.id}</code>")
    try:
        ids = await relay_message(message, ADMIN_CHAT_ID, head_txt, (message.text or message.caption or "").strip())
        for mid in ids or []:
            await app_msg_add(mid, card_id, user.id, kind, "answer")
            await map_message(mid, user.id, 0)
    except Exception as e:
        logging.error(f"Ответ по анкете не доставлен: {e}")
        await message.answer(f"{ICON_CROSS} Не удалось передать ответ, попробуйте ещё раз позже.", parse_mode="HTML")
        return
    await state.clear()
    await message.answer(f"{ICON_CHECK} Ответ передан поддержке.", reply_markup=await main_keyboard(user.id), parse_mode="HTML")

@router.callback_query(F.data.regexp(r"^recdec_(ok|no)_(actor|operator|host|creative)_\d+$"))
async def recruit_decision(call: CallbackQuery):
    if not await can_decide_application(call.from_user.id):
        await call.answer("❌ Анкеты в наборах решают только ответственные по наборам.", show_alert=True)
        return
    _, act, kind, uid_s = call.data.split("_")
    user_id = int(uid_s)
    accepted = act == "ok"
    if not await _mark_application_decision(call, accepted, kind, user_id):
        return
    await alog(call.from_user.id, f"recruit_{kind}_{'accept' if accepted else 'reject'}", f"ID {user_id}")
    role_in, role_on = _RECRUIT_ROLES[kind]
    link, link_err = (None, "")
    if accepted:
        link, link_err = await _make_team_link(kind, user_id)
    if accepted:
        text_u = (f"🎉 <b>Вы приняты в команду {role_in}!</b>\n\nПоздравляем!"
                  + (f"\n\nВаша ссылка для входа (только для вас, по ней подаётся заявка, её рассмотрит администрация): {html.escape(link)}" if link
                     else " Администрация свяжется с вами в ближайшее время и пришлёт ссылку для входа.")
                  + "\nНе передавайте ссылку другим: администрация видит, кто подал заявку.")
    else:
        text_u = f"Вам отказано по анкете на {role_on}.\n\nНе расстраивайтесь: вы можете подать анкету снова, когда набор откроется."
    delivered, deliver_err = True, ""
    try:
        await _send_retry(user_id, text_u, parse_mode="HTML", link_preview_options=LinkPreviewOptions(is_disabled=True))
    except Exception as e:
        delivered, deliver_err = False, str(e)[:120]
        logging.error(f"Решение по анкете не доставлено {user_id}: {e}")
    # Стафф всегда получает итог: что создано и дошло ли до человека
    if accepted:
        parts = [f"🔗 Ссылка: {html.escape(link)}" if link else f"⚠️ Ссылку не создал: {html.escape(link_err)}. Добавьте человека вручную."]
    else:
        parts = ["Отказ"]
    parts.append("✅ Человеку отправлено." if delivered else f"❌ Человеку НЕ доставлено ({html.escape(deliver_err)}). Напишите ему сами.")
    try:
        await _send_retry(call.message.chat.id, "\n".join(parts), reply_to_message_id=call.message.message_id, parse_mode="HTML",
                          link_preview_options=LinkPreviewOptions(is_disabled=True))
    except Exception as e:
        logging.error(f"Итог по анкете не отправлен стаффу: {e}")

@router.callback_query(F.data == "toggle_team_autoapprove")
async def toggle_team_autoapprove(call: CallbackQuery):
    if not await is_main_admin(call.from_user.id): return
    on = (await get_setting("team_autoapprove", "false")) == "true"
    await set_setting("team_autoapprove", "false" if on else "true")
    await alog(call.from_user.id, "team_autoapprove", "", "выкл" if on else "вкл")
    await call.answer(f"Автоприём по ссылке: {'выключен' if on else 'включён'}")
    try:
        await call.message.edit_reply_markup(reply_markup=await system_kb())
    except Exception:
        pass

@router.callback_query(F.data.startswith("toggle_recruit_"))
async def toggle_recruit_callback(call: CallbackQuery):
    if not await is_main_admin(call.from_user.id): return
    kind = call.data[len("toggle_recruit_"):]
    if kind not in RECRUIT_KINDS:
        await call.answer()
        return
    setting, title, _go = RECRUIT_KINDS[kind]
    now_open = (await get_setting(setting, "false")) == "true"
    await set_setting(setting, "false" if now_open else "true")
    if not now_open:
        await recruit_round_bump(kind)
    await alog(call.from_user.id, "recruit_toggle", kind, "закрыт" if now_open else "открыт")
    if not now_open:
        spawn(notify_recruit_open(kind, call.from_user.id))
    else:
        spawn(post_recruit_summary(kind))
    await call.answer(f"{title}: {'закрыт' if now_open else 'открыт'}")
    try:
        await call.message.edit_reply_markup(reply_markup=await recruit_kb())
    except Exception:
        pass

# ----------------------------------------------------------------------
# СОЗДАНИЕ ТИКЕТОВ С МЕДИА-БУФЕРОМ (ДО 5 ФОТО)
# ----------------------------------------------------------------------
async def check_active_ticket(message: Message) -> bool:
    active = await get_active_ticket(message.from_user.id)
    if active:
        await message.answer(
            f"{ICON_WARN} У вас уже есть активный тикет <b>№{active[0]}</b>.\nДождитесь ответа или закройте его, прежде чем открывать новый.",
            parse_mode="HTML"
        )
        return True
    return False

async def collect_media_photos(message: Message, state: FSMContext, key: str = "photos") -> list:
    data = await state.get_data()
    photos = data.get(key, [])
    if message.photo:
        photos.append(message.photo[-1].file_id)
        await state.update_data({key: photos})
    elif message.video:
        photos.append("VID:" + message.video.file_id)
        await state.update_data({key: photos})
    return photos


# --- 3. ВОПРОС ---
@router.message(F.text.in_(btn_texts(BTN_QUESTION)), F.chat.type == "private")
async def start_question(message: Message, state: FSMContext):
    await register_user(message.from_user.id)
    if await is_banned(message.from_user.id) or await check_active_ticket(message): return
    await state.clear()
    await state.set_state(Form.question_content)
    await message.answer("<tg-emoji emoji-id='5220053623211305785'>❓</tg-emoji> Задайте ваш вопрос (можно отправить текст или до 5 фото с описанием):", parse_mode="HTML")

@router.message(Form.question_content, F.photo | F.text)
async def process_question(message: Message, state: FSMContext):
    if await check_active_ticket(message):
        await state.clear()
        return

    mg_id = message.media_group_id

    if message.photo:
        photos = await collect_media_photos(message, state, "q_photos")
        if len(photos) > 5:
            await message.answer(f"{ICON_CROSS} Лимит превышен! Прикрепите не более 5 фото.", parse_mode="HTML")
            await state.clear()
            return
        
        caption_text = message.caption or ""
        data = await state.get_data()
        if "q_text" not in data and message.caption:
            await state.update_data(q_text=caption_text)

        if mg_id:
            await asyncio.sleep(1.2)
            async with creation_lock:
                if mg_id in processed_media_groups:
                    return
                processed_media_groups.add(mg_id)
                if len(processed_media_groups) > 500:
                    processed_media_groups.clear()

                cur_data = await state.get_data()
                photos = cur_data.get("q_photos", photos)
                caption_text = cur_data.get("q_text", caption_text)
                if not caption_text.strip():
                    await state.update_data(q_photos=[])
                    await message.answer(
                        f"{ICON_CROSS} <b>К фото нужно добавить описание вопроса!</b>\n"
                        "Отправьте фото ещё раз с подписью (текстом) или просто напишите вопрос текстом.",
                        parse_mode="HTML"
                    )
                    return

                if await check_active_ticket(message):
                    await state.clear()
                    return

                ticket_id = await dispatch_ticket_to_admin(
                    message.from_user.id, message.from_user, "question", html.escape(caption_text), photos
                )
                await state.clear()
                night_txt = get_night_notice()
                await message.answer(f"{ICON_CHECK} Вопрос №{ticket_id} отправлен!{night_txt}", reply_markup=user_cancel_kb(ticket_id), parse_mode="HTML")
                return

        if not caption_text.strip():
            await state.update_data(q_photos=[])
            await message.answer(
                f"{ICON_CROSS} <b>К фото нужно добавить описание вопроса!</b>\n"
                "Отправьте фото ещё раз с подписью (текстом) или просто напишите вопрос текстом.",
                parse_mode="HTML"
            )
            return
        async with creation_lock:
            if await check_active_ticket(message):
                await state.clear()
                return
            ticket_id = await dispatch_ticket_to_admin(
                message.from_user.id, message.from_user, "question", html.escape(caption_text), photos
            )
            await state.clear()
            night_txt = get_night_notice()
            await message.answer(f"{ICON_CHECK} Вопрос №{ticket_id} отправлен!{night_txt}", reply_markup=user_cancel_kb(ticket_id), parse_mode="HTML")
            return
    else:
        async with creation_lock:
            if await check_active_ticket(message):
                await state.clear()
                return
            ticket_id = await dispatch_ticket_to_admin(
                message.from_user.id, message.from_user, "question", html.escape(message.text or ''), []
            )
            await state.clear()
            night_txt = get_night_notice()
            await message.answer(f"{ICON_CHECK} Вопрос №{ticket_id} отправлен!{night_txt}", reply_markup=user_cancel_kb(ticket_id), parse_mode="HTML")


@router.message(Form.question_content, ~(F.text | F.photo), F.chat.type == "private")
async def wrong_type_question(message: Message):
    await message.answer(
        f"{ICON_CROSS} <b>Принимаются только текст или фото с описанием.</b>\n"
        "Видео и файлы в вопросе не поддерживаются.",
        parse_mode="HTML"
    )


# ----------------------------------------------------------------------
# КНОПКИ УПРАВЛЕНИЯ ТИКЕТАМИ
# ----------------------------------------------------------------------
@router.callback_query(F.data.startswith("take_"))
async def take_ticket_handler(call: CallbackQuery):
    ticket_id = int(call.data.split("_")[1])

    if call.message.chat.id != ADMIN_CHAT_ID and not await is_support_member(call.from_user.id):
        await call.answer("❌ У вас нет прав хелпера!", show_alert=True)
        return

    ticket_info = await get_ticket_info(ticket_id)
    if not ticket_info:
        await call.answer("❌ Заявка не найдена в базе!", show_alert=True)
        return

    if ticket_info[2] not in ('pending', None, ''):
        await call.answer("❌ Заявка уже занята или обработана!", show_alert=True)
        return

    agent_number = await get_or_create_agent_number(call.from_user.id)
    await activate_ticket(ticket_id, call.from_user.id)
    await alog(call.from_user.id, "ticket_take", f"№{ticket_id}")
    await tlog(ticket_id, "system", call.from_user.id, "taken")
    await call.answer("✅ Заявка взята в работу!")

    try:
        await bot.send_message(
            ticket_info[0],
            f"👨‍💻 <b>Агент #{agent_number}</b> взял вашу заявку <b>№{ticket_id}</b> в работу!\nТеперь вы можете писать сюда сообщения.",
            parse_mode="HTML"
        )
    except Exception as e:
        logging.warning(f"Не удалось уведомить пользователя {ticket_info[0]}: {e}")

    base_text = ticket_info[3] if ticket_info[3] else (call.message.caption or call.message.text or f"Заявка №{ticket_id}")
    new_text = base_text + f"\n\n🟢 <b>В работе у:</b> {call.from_user.mention_html()} (Агент #{agent_number})"
    _np = await _ticket_nopost(ticket_id)
    
    try:
        if call.message.photo or call.message.video:
            await call.message.edit_caption(caption=new_text, reply_markup=close_ticket_kb(ticket_id, call.from_user.id, nopost=_np), parse_mode="HTML")
        else:
            await call.message.edit_text(text=new_text, reply_markup=close_ticket_kb(ticket_id, call.from_user.id, nopost=_np), parse_mode="HTML")
    except Exception as e:
        logging.error(f"Ошибка обновления карточки при взятии: {e}")

@router.callback_query(F.data.startswith("reject_"))
async def reject_ticket_handler(call: CallbackQuery):
    ticket_id = int(call.data.split("_")[1])
    
    if call.message.chat.id != ADMIN_CHAT_ID and not await is_support_member(call.from_user.id):
        await call.answer("❌ У вас нет прав хелпера!", show_alert=True)
        return

    ticket_info = await get_ticket_info(ticket_id)
    if not ticket_info:
        await call.answer("❌ Заявка не найдена в базе!", show_alert=True)
        return

    if ticket_info[2] not in ('pending', None, ''):
        await call.answer("❌ Заявка уже обработана!", show_alert=True)
        return

    await call.answer()
    base_text = ticket_info[3] if ticket_info[3] else (call.message.caption or call.message.text or f"Заявка №{ticket_id}")

    prompt_msg = await bot.send_message(
        ADMIN_CHAT_ID,
        f"❓ <b>Укажите причину отказа для заявки №{ticket_id}:</b>\n<i>(Ответьте Reply на это сообщение)</i>",
        parse_mode="HTML"
    )
    await add_pending_rejection(prompt_msg.message_id, ticket_id, call.message.message_id, base_text)
    await map_message(prompt_msg.message_id, 0, ticket_id)

@router.callback_query(F.data.startswith("close_"))
async def close_ticket_handler(call: CallbackQuery):
    parts = call.data.split("_")
    ticket_id = int(parts[1])
    assigned_admin_id = int(parts[2])

    ticket_info = await get_ticket_info(ticket_id)
    
    if not ticket_info or ticket_info[2] == 'closed':
        await call.answer("⚠️ Заявка уже закрыта!", show_alert=False)
        try:
            await call.message.edit_reply_markup(reply_markup=None)
        except Exception:
            pass
        return

    if call.from_user.id != assigned_admin_id and not await is_main_admin(call.from_user.id):
        if not await is_support_member(call.from_user.id):
            await call.answer("❌ Нет доступа!", show_alert=True)
            return
        await call.answer("❌ Закрыть тикет может только тот админ, который взял его в работу!", show_alert=True)
        return

    await call.answer("Заявка закрыта!")
    agent_no = await get_or_create_agent_number(call.from_user.id)

    await close_ticket_db(ticket_id, status='closed', admin_id=call.from_user.id)
    await alog(call.from_user.id, "ticket_close", f"№{ticket_id}",
               "" if call.from_user.id == assigned_admin_id else "закрыл чужое обращение")

    try:
        await bot.send_message(
            ticket_info[0],
            f"{ICON_LOCK} Ваша заявка <b>№{ticket_id}</b> закрыта поддержкой.",
            parse_mode="HTML"
        )
    except Exception:
        pass

    base_text = ticket_info[3] or (call.message.caption or call.message.text or f"Заявка <b>№{ticket_id}</b>")
    status_text = f"\n\n🔒 <b>Заявка №{ticket_id} закрыта</b> администратором {call.from_user.mention_html()} (Агент #{agent_no})."
    new_content = base_text + status_text

    try:
        if call.message.photo or call.message.video:
            await call.message.edit_caption(caption=new_content, reply_markup=None, parse_mode="HTML")
        else:
            await call.message.edit_text(text=new_content, reply_markup=None, parse_mode="HTML")
    except Exception as e:
        logging.error(f"Ошибка редактирования карточки при закрытии: {e}")
        try:
            await call.message.edit_reply_markup(reply_markup=None)
        except Exception:
            pass

@router.callback_query(F.data.startswith("user_cancel_"))
async def user_cancel_ticket(call: CallbackQuery):
    ticket_id = int(call.data.split("_")[2])
    ticket_info = await get_ticket_info(ticket_id)
    if ticket_info and ticket_info[2] == 'pending':
        await call.answer()
        await user_close_ticket(ticket_id, by_offer=False)
        try:
            await call.message.edit_text(f"{ICON_CROSS} Заявка <b>№{ticket_id}</b> отменена вами.", parse_mode="HTML")
        except Exception:
            pass
    else:
        await call.answer("❌ Заявка уже взята в работу или закрыта, отмена недоступна.", show_alert=True)

def user_force_close_kb(ticket_id: int):
    return InlineKeyboardMarkup(inline_keyboard=[[
        IB(text="🔒 Закрыть заявку самому", callback_data=f"ufc_{ticket_id}")
    ]])

@router.callback_query(F.data.startswith("ufc_"))
async def user_force_close(call: CallbackQuery):
    ticket_id = int(call.data.split("_")[1])
    info = await get_ticket_info(ticket_id)
    if not info or info[0] != call.from_user.id:
        await call.answer("❌ Это не ваша заявка.", show_alert=True)
        return
    if info[2] not in ('pending', 'active'):
        await call.answer("ℹ️ Заявка уже закрыта.", show_alert=True)
        try:
            await call.message.edit_reply_markup(reply_markup=None)
        except Exception:
            pass
        return
    await call.answer()
    await user_close_ticket(ticket_id, by_offer=True)
    try:
        await call.message.edit_text(
            f"{ICON_LOCK} Вы закрыли заявку <b>№{ticket_id}</b>.\nТеперь вы можете создать новую через меню.",
            parse_mode="HTML"
        )
    except Exception:
        pass

@router.callback_query(F.data.startswith("solved_"))
async def user_mark_solved(call: CallbackQuery):
    try:
        ticket_id = int(call.data.split("_")[1])
    except (IndexError, ValueError):
        await call.answer()
        return
    info = await get_ticket_info(ticket_id)
    if not info or info[0] != call.from_user.id:
        await call.answer("❌ Это не ваша заявка.", show_alert=True)
        return
    if info[2] not in ('pending', 'active'):
        await call.answer("ℹ️ Заявка уже закрыта.", show_alert=True)
        try:
            await call.message.edit_reply_markup(reply_markup=None)
        except Exception:
            pass
        return
    await call.answer()
    await close_ticket_db(ticket_id, 'closed')
    await mark_ticket_card_closed(ticket_id, f"✅ <b>Заявка №{ticket_id} закрыта: пользователь отметил вопрос решённым.</b>")
    try:
        sent = await bot.send_message(
            ADMIN_CHAT_ID, f"✅ Заявка №{ticket_id} закрыта: пользователь отметил, что вопрос решён.", parse_mode="HTML"
        )
        await map_message(sent.message_id, info[0], ticket_id)
    except Exception as e:
        logging.warning(f"Не удалось уведомить админ-чат о решённой заявке №{ticket_id}: {e}")
    try:
        await call.message.edit_reply_markup(reply_markup=None)
    except Exception:
        pass
    try:
        user_kb = await main_keyboard(call.from_user.id)
        await bot.send_message(
            call.from_user.id,
            f"{ICON_CHECK} Рады, что вопрос решён! Заявка <b>№{ticket_id}</b> закрыта.", parse_mode="HTML"
        )
    except Exception as e:
        logging.warning(f"Не удалось отправить оценку по заявке №{ticket_id}: {e}")

# ----------------------------------------------------------------------
# ДИАЛОГ В ЛС С ПОЛЬЗОВАТЕЛЕМ (ОТПРАВКА В ТЕМУ ПОДДЕРЖКИ)
# ----------------------------------------------------------------------
async def user_private_message(message: Message, state: FSMContext):
    await register_user(message.from_user.id)
    if await is_banned(message.from_user.id): return

    current_state = await state.get_state()
    if current_state is not None:
        return

    active_ticket = await get_active_ticket(message.from_user.id)
    if active_ticket and active_ticket[2] == 'active':
        await touch_ticket(active_ticket[0], actor='user')
        await tlog(active_ticket[0], "user", message.from_user.id, message.text or message.caption or "",
                   media=("" if message.text else _ctype(message)))
        user_mention = get_user_mention(message.from_user)
        header = f"📩 <b>Сообщение по заявке №{active_ticket[0]} от {user_mention} | ID: <code>{message.from_user.id}</code>:</b>"
        try:
            ids = await relay_message(message, ADMIN_CHAT_ID, header, message.text or message.caption or "")
        except Exception as e:
            logging.error(f"Заявка №{active_ticket[0]}: не удалось переслать сообщение игрока ({_ctype(message)}): {e}")
            try:
                await bot.send_message(ADMIN_CHAT_ID, header + f"\n\n⚠️ Вложение ({_ctype(message)}) переслать не удалось. Игрок его отправил, напишите ему в личку, если нужно.\n"
                                       + html.escape(message.text or message.caption or ""), parse_mode="HTML")
            except Exception:
                pass
            return
        for mid in ids:
            await map_message(mid, message.from_user.id, active_ticket[0])
        return

    kb = await main_keyboard(message.from_user.id)
    await message.answer(f"{ICON_WARN} Пожалуйста, выберите нужный пункт меню для обращения.", reply_markup=kb, parse_mode="HTML")

# ----------------------------------------------------------------------
# КОМАНДА ПРОВЕРКИ ТОЧНОГО ID ТЕМЫ
# ----------------------------------------------------------------------
# ----------------------------------------------------------------------
# КОМАНДЫ В АДМИН-ЧАТЕ
# ----------------------------------------------------------------------
async def _send_long(message: Message, text: str):
    """Режет длинный список на сообщения по строкам (лимит Telegram 4096)."""
    chunk = ""
    for line in text.split("\n"):
        if len(chunk) + len(line) + 1 > 3800:
            await message.answer(chunk, parse_mode="HTML", link_preview_options=LinkPreviewOptions(is_disabled=True))
            chunk = ""
        chunk += line + "\n"
    if chunk.strip():
        await message.answer(chunk, parse_mode="HTML", link_preview_options=LinkPreviewOptions(is_disabled=True))

def _fmt_minutes(mins) -> str:
    m = int(mins)
    return f"{m // 60} ч. {m % 60} мин." if m >= 60 else f"{m} мин."

@router.callback_query(F.data.startswith("mystat:"))
async def cb_my_stats(cb: CallbackQuery):
    parts = cb.data.split(":")
    screen = parts[1]
    uid = int(parts[2]) if len(parts) > 2 and parts[2].isdigit() else cb.from_user.id
    invoker = int(parts[3]) if len(parts) > 3 and parts[3].isdigit() else uid
    if cb.from_user.id != invoker:
        await cb.answer("Это статистику вызвал другой человек. Вызовите свою командой /mystats", show_alert=True)
        return
    sup, pub = await _ms_roles(uid)
    if not sup and not pub:
        await cb.answer("Статистика недоступна для этого человека", show_alert=True)
        return
    allowed = {"sum": True, "menu": True, "sup": sup, "sec": pub, "typ": pub}
    if not allowed.get(screen):
        await cb.answer("Этот раздел недоступен", show_alert=True)
        return
    await cb.answer()
    text, kb = await _ms_render(uid, screen, sup, pub, invoker)
    try:
        await cb.message.edit_text(text, parse_mode="HTML", reply_markup=kb)
    except TelegramBadRequest:
        pass  # текст не изменился или сообщение нельзя править


_MS_CAT = {"complaint": "Жалоба", "appeal": "Обжалование", "question": "Вопрос",
           "friends": "Друзья", "general": "Общее"}


async def _ms_roles(uid: int) -> tuple:
    sup = bool(await is_support_member(uid) or await is_main_admin(uid))
    return sup, False


def _ms_sync(uid: int, sup: bool, pub: bool) -> dict:
    out = {}
    with get_db() as conn:
        with conn.cursor() as cur:
            if sup:
                cur.execute("SELECT COUNT(*) FROM tickets WHERE admin_id = %s AND status = 'closed'", (uid,))
                out["closed_all"] = cur.fetchone()[0]
                cur.execute("""SELECT COUNT(*) FROM tickets WHERE admin_id = %s AND status = 'closed'
                               AND updated_at >= CURRENT_TIMESTAMP - INTERVAL '24 hours'""", (uid,))
                out["closed_24h"] = cur.fetchone()[0]
                cur.execute("""SELECT COUNT(*) FROM tickets WHERE admin_id = %s AND status = 'closed'
                               AND updated_at >= CURRENT_TIMESTAMP - INTERVAL '7 days'""", (uid,))
                out["closed_7d"] = cur.fetchone()[0]
                cur.execute("SELECT COUNT(*) FROM tickets WHERE admin_id = %s AND status = 'rejected'", (uid,))
                out["rejected"] = cur.fetchone()[0]
                cur.execute("""SELECT COALESCE(category, 'general'), COUNT(*) FROM tickets
                               WHERE admin_id = %s AND status = 'closed'
                               GROUP BY 1 ORDER BY 2 DESC""", (uid,))
                out["cats"] = cur.fetchall()
                cur.execute("""
                    SELECT COALESCE(AVG(score), 0), COUNT(*) FROM ratings
                    WHERE admin_id = %s AND user_id != %s
                      AND user_id NOT IN (SELECT admin_id FROM main_admins)
                      AND user_id NOT IN (SELECT admin_id FROM admin_agents)
                """, (uid, OWNER_ID))
                avg, n = cur.fetchone()
                out["avg"], out["rated"] = round(float(avg), 2), n
                cur.execute("""
                    SELECT t.admin_id, COUNT(t.ticket_id) AS cnt,
                        COALESCE(AVG(CASE WHEN r.user_id != %s
                                           AND r.user_id NOT IN (SELECT admin_id FROM main_admins)
                                           AND r.user_id NOT IN (SELECT admin_id FROM admin_agents)
                                          THEN r.score ELSE NULL END), 0) AS avg_sc
                    FROM tickets t
                    LEFT JOIN ratings r ON t.ticket_id = r.ticket_id
                    WHERE t.admin_id IS NOT NULL AND t.status = 'closed'
                    GROUP BY t.admin_id
                    ORDER BY avg_sc DESC, cnt DESC
                """, (OWNER_ID,))
                out["ranking_sup"] = cur.fetchall()
    return out


def _ms_place(ranking: list, uid: int) -> str:
    for idx, row in enumerate(ranking, 1):
        if row[0] == uid:
            return f"#{idx} из {len(ranking)}"
    return "без места"


async def _ms_render(uid: int, screen: str, sup: bool, pub: bool, invoker: int) -> tuple:
    label = await get_user_label(uid)
    mention = f'<a href="tg://user?id={uid}">{label}</a>'

    def btn(text, data):
        return IB(text, callback_data=f"mystat:{data}:{uid}:{invoker}")

    def kb(*rows):
        return InlineKeyboardMarkup(inline_keyboard=[list(r) for r in rows])

    d = await asyncio.to_thread(_ms_sync, uid, sup, pub)
    if sup:
        d["ranking_sup"] = await filter_in_admin_chat(d.get("ranking_sup", []))

    if screen == "sum":
        parts = [f"📊 <b>Статистика</b>\n👤 {mention}"]
        if sup:
            agent_no = await get_or_create_agent_number(uid)
            parts.append(
                f"\n🛠 <b>Поддержка</b> (Агент #{agent_no})\n"
                f"🔒 Закрыто: <code>{d['closed_all']}</code> · за неделю <code>{d['closed_7d']}</code>\n"
                f"⭐ Оценка: <code>{d['avg']} / 5</code> ({d['rated']} оц.)\n"
                f"🏆 Место: <b>{_ms_place(d['ranking_sup'], uid)}</b>"
            )
        parts.append("\n<i>Подробности — кнопка ниже.</i>")
        return "\n".join(parts), kb([btn("🔍 Подробная статистика", "menu")])

    if screen == "menu":
        rows = []
        if sup:
            rows.append([btn("🛠 Поддержка", "sup")])
        rows.append([btn("⬅️ К сводке", "sum")])
        return "🔍 <b>Подробная статистика</b>\n\nВыберите раздел:", kb(*rows)

    back = [btn("⬅️ К разделам", "menu")]

    if screen == "sup":
        cats = "\n".join(f"   • {_MS_CAT.get(c, html.escape(str(c)))}: <code>{n}</code>" for c, n in d["cats"]) or "   нет закрытых"
        text = (
            f"🛠 <b>Поддержка: подробно</b>\n\n"
            f"🔒 Закрыто тикетов:\n"
            f"   всего <code>{d['closed_all']}</code> · за сутки <code>{d['closed_24h']}</code> · за неделю <code>{d['closed_7d']}</code>\n"
            f"❌ Отклонено: <code>{d['rejected']}</code>\n"
            f"⭐ Средняя оценка: <code>{d['avg']} / 5</code> (оценок: {d['rated']})\n"
            f"🏆 Место в рейтинге: <b>{_ms_place(d['ranking_sup'], uid)}</b>\n\n"
            f"📂 Закрытые по категориям:\n{cats}"
        )
        return text, kb(back)

    return "Раздел не найден.", kb(back)


@router.message(Command("note"), F.chat.id == ADMIN_CHAT_ID)
async def cmd_admin_note(message: Message):
    if not await is_support_member(message.from_user.id) and not await is_main_admin(message.from_user.id):
        return

    if not message.reply_to_message:
        await message.answer(
            "⚠️ <b>Как использовать команду:</b>\nОтветьте (Reply) на карточку заявки или сообщение игрока командой:\n<code>/note Текст заметки</code>",
            parse_mode="HTML"
        )
        return

    args = message.text.split(maxsplit=1)
    if len(args) < 2 or not args[1].strip():
        await message.answer(
            "⚠️ <b>Вы не указали текст заметки!</b>\nНапишите текст через пробел после команды, например:\n<code>/note Часто ускоряет таймер</code>",
            parse_mode="HTML"
        )
        return

    user_id = None
    ticket_id = None
    replied_msg = message.reply_to_message

    mapping = await get_user_by_group_msg(replied_msg.message_id)
    if mapping:
        user_id, ticket_id = mapping[0], mapping[1]

    raw_text = replied_msg.text or replied_msg.caption or ""
    if not user_id and raw_text:
        match_id = re.search(r"ID:?\s*(\d+)", raw_text, re.IGNORECASE)
        if match_id:
            user_id = int(match_id.group(1))

    if not ticket_id and raw_text:
        match_t = re.search(r"№(\d+)", raw_text)
        if match_t:
            t_id = int(match_t.group(1))
            t_info = await get_ticket_info(t_id)
            if t_info:
                ticket_id = t_id
                if not user_id:
                    user_id = t_info[0]

    if not user_id:
        await message.answer("❌ <b>Не удалось определить игрока!</b> Ответьте именно на карточку тикета (где есть ID) или на сообщение игрока.", parse_mode="HTML")
        return

    agent_no = await get_or_create_agent_number(message.from_user.id)
    author_str = f"Агент #{agent_no}"
    note_content = args[1].strip()

    try:
        note_id = await add_user_note(user_id, note_content, author_str)
    except Exception as e:
        logging.error(f"Ошибка сохранения заметки: {e}")
        await message.answer(f"❌ Ошибка сохранения в базе данных: {e}")
        return

    try:
        await message.react([{"type": "emoji", "emoji": "✍"}])
    except Exception:
        pass

    ticket_str = f" по заявке №{ticket_id}" if ticket_id else ""
    confirm_text = (
        f"📌 <b>Постоянная заметка [#{note_id}] сохранена{ticket_str}!</b>\n\n"
        f"👤 <b>Пользователь:</b> <code>{user_id}</code>\n"
        f"✍️ <b>Автор:</b> {message.from_user.mention_html()} ({author_str})\n"
        f"💬 <b>Заметка:</b> <i>{html.escape(note_content)}</i>\n\n"
        f"🔒 <i>Заметка закреплена и будет автоматически выводиться во всех будущих заявках этого игрока.</i>"
    )
    sent = await message.answer(confirm_text, parse_mode="HTML")
    if ticket_id:
        await map_message(sent.message_id, user_id, ticket_id)

@router.message(Command("news"), F.chat.id == ADMIN_CHAT_ID)
async def cmd_news_broadcast(message: Message):
    if not await is_main_admin(message.from_user.id):
        await message.answer(f"{ICON_CROSS} Рассылку могут запускать только главные администраторы!", parse_mode="HTML")
        return

    args = message.text.split(maxsplit=1)
    has_text = len(args) > 1 and bool(args[1].strip())

    broadcast_text = args[1].strip() if has_text else None
    target_msg = message.reply_to_message if (not has_text and message.reply_to_message) else None

    if not has_text and not target_msg:
        await message.answer(
            f"{ICON_CROSS} <b>Использование команды:</b>\n"
            f"{NUM_1} <code>/news Текст вашей новости</code>\n"
            f"{NUM_2} Или ответьте (Reply) командой <code>/news</code> на пост/фото с медиа.",
            parse_mode="HTML"
        )
        return

    def _get_all_users():
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT user_id FROM users")
                return [row[0] for row in cur.fetchall()]

    try:
        users = await asyncio.to_thread(_get_all_users)
    except Exception as e:
        await message.answer(f"❌ Ошибка получения пользователей из БД: {e}")
        return

    if not users:
        await message.answer("📭 В базе данных пока нет пользователей для рассылки.")
        return

    status_msg = await message.answer(f"📢 <b>Рассылка запущена...</b>\nВсего получателей: <code>{len(users)}</code>", parse_mode="HTML")

    success = 0
    blocked = 0
    errors = 0

    for user_id in users:
        try:
            if has_text:
                await bot.send_message(chat_id=user_id, text=NT(broadcast_text), parse_mode="HTML")
            else:
                await target_msg.copy_to(chat_id=user_id)
            
            success += 1
            await asyncio.sleep(0.05)
        except TelegramForbiddenError:
            blocked += 1
        except TelegramRetryAfter as e:
            await asyncio.sleep(e.retry_after)
            try:
                if has_text:
                    await bot.send_message(chat_id=user_id, text=NT(broadcast_text), parse_mode="HTML")
                else:
                    await target_msg.copy_to(chat_id=user_id)
                success += 1
            except Exception as ex_retry:
                logging.error(f"Ошибка повторной отправки пользователю {user_id}: {ex_retry}")
                errors += 1
        except TelegramBadRequest as ex_bad:
            logging.error(f"Невозможно доставить пользователю {user_id} (BadRequest): {ex_bad}")
            errors += 1
        except Exception as ex_other:
            logging.error(f"Неизвестная ошибка отправки пользователю {user_id}: {ex_other}")
            errors += 1

    await status_msg.edit_text(
        f"{ICON_CHECK} <b>Рассылка завершена!</b>\n\n"
        f"✅ Успешно доставлено: <code>{success}</code>\n"
        f"🚫 Заблокировали бота: <code>{blocked}</code>\n"
        f"⚠️ Ошибок отправки: <code>{errors}</code>\n"
        f"👥 Всего в базе: <code>{len(users)}</code>",
        parse_mode="HTML"
    )

@router.message(Command("ban"), F.chat.id == ADMIN_CHAT_ID)
async def cmd_ban_reply(message: Message):
    if not await is_support_member(message.from_user.id) and not await is_main_admin(message.from_user.id):
        return

    user_id = None
    ticket_id = None
    reason = "Нарушение правил"

    if message.reply_to_message:
        replied_msg = message.reply_to_message
        mapping = await get_user_by_group_msg(replied_msg.message_id)
        if mapping:
            user_id, ticket_id = mapping[0], mapping[1]

        raw_text = replied_msg.text or replied_msg.caption or ""
        if not user_id and raw_text:
            match_id = re.search(r"ID:?\s*(\d+)", raw_text, re.IGNORECASE)
            if match_id:
                user_id = int(match_id.group(1))

        if not user_id and raw_text:
            match_ticket = re.search(r"№(\d+)", raw_text)
            if match_ticket:
                t_id = int(match_ticket.group(1))
                t_info = await get_ticket_info(t_id)
                if t_info:
                    user_id, ticket_id = t_info[0], t_id

        args = message.text.split(maxsplit=1)
        if len(args) > 1:
            reason = args[1].strip()
    else:
        parts = message.text.split(maxsplit=2)
        if len(parts) > 1:
            _ids, _bad = await resolve_user_refs(parts[1], require_at=True)
            if len(_ids) == 1 and not _bad:
                user_id = _ids[0]
                if len(parts) > 2:
                    reason = parts[2].strip()

    if not user_id:
        await message.answer(
            f"{ICON_CROSS} <b>Не удалось определить пользователя.</b>\n\n"
            "• Ответьте командой <code>/ban [причина]</code> на карточку тикета или сообщение игрока.\n"
            "• Либо введите напрямую: <code>/ban [ID или @юзернейм] [причина]</code>",
            parse_mode="HTML"
        )
        return

    is_owner_target = (OWNER_ID and user_id == OWNER_ID)
    if is_owner_target and user_id != message.from_user.id:
        await message.answer(f"{ICON_CROSS} Нельзя заблокировать создателя бота!", parse_mode="HTML")
        return

    if not ticket_id:
        active = await get_active_ticket(user_id)
        if active:
            ticket_id = active[0]

    await ban_user_db(user_id, reason)
    await alog(message.from_user.id, "ban", f"ID {user_id}", reason)

    if ticket_id:
        await close_ticket_db(ticket_id, 'rejected')

    try:
        await bot.send_message(
            user_id,
            f"{ICON_CROSS} <b>Ваш доступ к поддержке заблокирован.</b>\n<b>Причина:</b> {html.escape(reason)}",
            parse_mode="HTML"
        )
    except Exception:
        pass

    ticket_note = f" (тикет №{ticket_id} закрыт)" if ticket_id else ""
    test_note = " <i>[Тест создателя]</i>" if is_owner_target else ""
    await message.answer(
        f"✅ Пользователь с ID <code>{user_id}</code> успешно заблокирован{ticket_note}.{test_note}\n"
        f"<b>Причина:</b> {html.escape(reason)}",
        parse_mode="HTML"
    )

@router.message(Command("unban"), F.chat.id == ADMIN_CHAT_ID)
async def cmd_unban(message: Message):
    if not await is_support_member(message.from_user.id) and not await is_main_admin(message.from_user.id): 
        return

    user_id = None

    if message.reply_to_message:
        replied_msg = message.reply_to_message
        mapping = await get_user_by_group_msg(replied_msg.message_id)
        if mapping:
            user_id = mapping[0]

        raw_text = replied_msg.text or replied_msg.caption or ""
        if not user_id and raw_text:
            match_id = re.search(r"ID:?\s*(\d+)", raw_text, re.IGNORECASE)
            if match_id:
                user_id = int(match_id.group(1))

        if not user_id and raw_text:
            match_ticket = re.search(r"№(\d+)", raw_text)
            if match_ticket:
                t_id = int(match_ticket.group(1))
                t_info = await get_ticket_info(t_id)
                if t_info:
                    user_id = t_info[0]
    else:
        args = message.text.split(maxsplit=1)
        if len(args) > 1:
            _ids, _bad = await resolve_user_refs(args[1].split()[0], require_at=True)
            if len(_ids) == 1 and not _bad:
                user_id = _ids[0]

    if not user_id:
        await message.answer(
            f"{ICON_CROSS} <b>Не удалось определить пользователя.</b>\n\n"
            "• Ответьте командой <code>/unban</code> на карточку тикета или сообщение игрока.\n"
            "• Либо введите напрямую: <code>/unban [ID или @юзернейм]</code>",
            parse_mode="HTML"
        )
        return

    await unban_user_db(user_id)
    await alog(message.from_user.id, "unban", f"ID {user_id}")
    await message.answer(f"✅ Пользователь с ID <code>{user_id}</code> успешно разблокирован.", parse_mode="HTML")

# ----------------------------------------------------------------------
# МОДЕРАЦИЯ И ДИАЛОГ В АДМИН-ЧАТЕ (ЕДИНЫЙ ХЭНДЛЕР С ПРОВЕРКОЙ ТОПИКОВ)
# ----------------------------------------------------------------------
@router.message(F.chat.id == ADMIN_CHAT_ID)
async def handle_admin_group_messages(message: Message):
    text = (message.text or message.caption or "").strip()
    if text.startswith("/"):
        # команды не наша забота: пропускаем дальше, иначе этот общий обработчик «съедает» все команды,
        # объявленные в коде ниже него (/htmltest) и в подключаемых модулях
        raise SkipHandler()

    # Чат без тем: всё идёт в общий чат, обычные сообщения без Reply игнорируем (ничего не удаляем).
    is_real_reply = bool(message.reply_to_message)

    # А. Сообщение без Reply на тикет: просто разговор в чате, не трогаем
    if not is_real_reply:
        return

    # Б. Ответ с префиксом "!" — внутренняя заметка хелперов
    if text.startswith("!"):
        return

    # В. Ответ хелпера по тикету
    replied_msg_id = message.reply_to_message.message_id
    pending_data = await get_pending_rejection(replied_msg_id)

    # 1) Ответ на запрос причины отказа
    if pending_data:
        pending_ticket_id, card_message_id, saved_card_text = pending_data
        ticket_info = await get_ticket_info(pending_ticket_id)
        if ticket_info:
            reason = html.escape(text or "Без причины")
            agent_no = await get_or_create_agent_number(message.from_user.id)
            await close_ticket_db(pending_ticket_id, 'rejected', admin_id=message.from_user.id)
            await alog(message.from_user.id, "ticket_reject", f"№{pending_ticket_id}", text or "Без причины")
            await tlog(pending_ticket_id, "admin", message.from_user.id, f"Причина отказа: {text or 'Без причины'}")

            try:
                user_kb = await main_keyboard(ticket_info[0])
                await bot.send_message(
                    ticket_info[0],
                    f"{ICON_CROSS} Заявка <b>№{pending_ticket_id}</b> отклонена.\n<b>Причина:</b> {reason}",
                    parse_mode="HTML",
                    reply_markup=user_kb
                )
            except Exception:
                pass

            if card_message_id:
                base = saved_card_text or ticket_info[3] or f"Заявка <b>№{pending_ticket_id}</b>"
                new_text = (
                    f"{base}\n\n"
                    f"🔴 <b>Заявка №{pending_ticket_id} отклонена</b> "
                    f"администратором {message.from_user.mention_html()} (Агент #{agent_no}).\n"
                    f"<b>Причина:</b> {reason}"
                )
                try:
                    await bot.edit_message_text(
                        chat_id=ADMIN_CHAT_ID,
                        message_id=card_message_id,
                        text=new_text,
                        reply_markup=None,
                        parse_mode="HTML"
                    )
                except TelegramBadRequest:
                    try:
                        await bot.edit_message_caption(
                            chat_id=ADMIN_CHAT_ID,
                            message_id=card_message_id,
                            caption=new_text,
                            reply_markup=None,
                            parse_mode="HTML"
                        )
                    except Exception as e:
                        logging.error(f"Не удалось обновить подпись карточки: {e}")
                except Exception as e:
                    logging.error(f"Не удалось обновить текст карточки: {e}")

        try:
            await bot.delete_message(chat_id=ADMIN_CHAT_ID, message_id=replied_msg_id)
        except Exception:
            pass

        await delete_pending_rejection(replied_msg_id)
        await message.answer(f"✅ Отказ по заявке №{pending_ticket_id} отправлен.")
        return

    # 1б) Вопрос по анкете набора (ответ Reply на анкету, на подсказку «Задать вопрос» или на ответ человека)
    app_row = await app_msg_get(replied_msg_id)
    if app_row:
        # Человеку уходит только Reply на подсказку «Задать вопрос» или на его ответ. Reply на саму анкету это обычное обсуждение стаффа.
        is_card = app_row[3] == "card" or int(app_row[0]) == replied_msg_id
        if not is_card and app_row[3] in ("prompt", "answer", None) and await can_decide_application(message.from_user.id):
            sent_ok = await relay_app_question(message, int(app_row[0]), int(app_row[1]), app_row[2] or "")
            if sent_ok and app_row[3] == "prompt":
                try:
                    await _db_exec("DELETE FROM app_msgs WHERE msg_id = %s", (replied_msg_id,))   # подсказка одноразовая
                except Exception:
                    pass
        return

    # 2) Пересылка ответа клиенту в ЛС
    mapping = await get_user_by_group_msg(replied_msg_id)
    if mapping:
        user_id, ticket_id = mapping[0], mapping[1]
        ticket_info = await get_ticket_info(ticket_id)

        if ticket_info and ticket_info[2] == 'active':
            if ticket_info[1] != message.from_user.id and not await is_main_admin(message.from_user.id):
                await message.answer("❌ Этот тикет ведет другой администратор. Вы не можете в него отвечать!")
                return

            await touch_ticket(ticket_id, actor='admin')
            agent_no = await get_or_create_agent_number(message.from_user.id)

            client_head = f"👨‍💻 <b>Ответ поддержки (Агент #{agent_no}):</b>"
            try:
                await relay_message(message, user_id, client_head, text, reply_markup=solved_kb(ticket_id))
                await message.react([{"type": "emoji", "emoji": "👍"}])
                await map_message(message.message_id, user_id, ticket_id)
                await tlog(ticket_id, "admin", message.from_user.id, text or "", media=("" if message.text else _ctype(message)))
            except Exception as e:
                await message.answer(f"❌ Ошибка отправки: {e}")


_userbot_alert = {"bad": False, "last": 0.0}

async def userbot_watchdog_worker():
    """Раз в 10 минут проверяет юзербота; при сбое сообщает владельцу (повтор не чаще раза в 6 часов)."""
    logging.info("Сторож юзербота запущен.")
    await asyncio.sleep(60)
    while True:
        try:
            if userbot:
                err = None
                try:
                    if not userbot.is_connected():
                        await userbot.connect()
                    if not await userbot.is_user_authorized():
                        err = "сессия недействительна, нужна новая USER_SESSION_STRING"
                    else:
                        await userbot.get_me()
                except Exception as e:
                    err = f"{type(e).__name__}: {e}"
                now = time.time()
                if err:
                    logging.error(f"Сторож: юзербот не работает: {err}")
                    if OWNER_ID and (not _userbot_alert["bad"] or now - _userbot_alert["last"] > 6 * 3600):
                        _userbot_alert["bad"], _userbot_alert["last"] = True, now
                        try:
                            await _notify_ops(
                                f"⚠️ <b>Юзербот не работает.</b>\n<code>{html.escape(err[:300])}</code>\n"
                                "Посты уйдут запасным путём (ботом) без премиум-эмодзи. Проверьте сессию и переменные окружения."
                            )
                            await alog(None, "incident", "", f"юзербот: {err[:150]}")
                        except Exception:
                            pass
                elif _userbot_alert["bad"]:
                    _userbot_alert["bad"] = False
                    if OWNER_ID:
                        try:
                            await _notify_ops("✅ Юзербот снова работает.")
                        except Exception:
                            pass
        except Exception as err2:
            logging.error(f"Ошибка в userbot_watchdog_worker: {err2}")
        await asyncio.sleep(600)

# ----------------------------------------------------------------------
# СТОРОЖ ЗДОРОВЬЯ БОТА: Bot API, база данных, «сколько бот был выключен»
# ----------------------------------------------------------------------
HEALTH_ALERT_AFTER = 300      # сек: о проблеме сообщаем, если она тянется дольше 5 минут
_health = {"bad_since": None, "reason": "", "alerted": False, "last_ok": None, "last_check": None}
_PROC_START = time.time()
_STARTED_AT = time.time()
_LOG_PRUNE = {"t": 0.0}
_ERR_TIMES: list = []          # моменты необработанных ошибок в обработчиках (для всплесков)
_ERR_SPIKE = {"last": 0.0}

_STARTUP = {}   # итоги запуска модулей: имя -> (ок, пояснение)

def _su(name: str, ok: bool, note: str = ""):
    _STARTUP[name] = (ok, str(note)[:150])

async def _staff_general(text: str, silent: bool = False) -> bool:
    """Пишет в чат стаффа, в основную тему (General): без message_thread_id."""
    try:
        await bot.send_message(ADMIN_CHAT_ID, text, parse_mode="HTML", disable_notification=silent,
                               link_preview_options=LinkPreviewOptions(is_disabled=True))
        return True
    except Exception as e:
        logging.warning(f"Не удалось написать в основную тему чата стаффа: {e}")
        return False

async def _startup_report():
    """Один раз при запуске: что работает, а что нет, в основную тему чата стаффа."""
    lines = []
    try:
        await asyncio.wait_for(_db_one("SELECT 1"), timeout=15)
        lines.append("✅ База данных")
    except Exception as e:
        lines.append(f"❌ База данных: {html.escape(type(e).__name__)}")
    if userbot is None:
        lines.append("➖ Юзербот: не настроен")
    for name, (ok, note) in _STARTUP.items():
        lines.append(f"{'✅' if ok else '❌'} {html.escape(name)}" + (f": {html.escape(note)}" if note else ""))
    bad = sum(1 for l in lines if l.startswith("❌"))
    head = "🟢 <b>Бот запущен</b>" if not bad else f"🟠 <b>Бот запущен, есть проблемы ({bad})</b>"
    when = datetime.now(MSK_TZ).strftime("%d.%m %H:%M")
    await _staff_general(f"{head} · {when} МСК\n\n" + "\n".join(lines), silent=not bad)

async def _notify_ops(text: str) -> bool:
    """Служебное сообщение о сбое: владельцу и всем главным админам, а также в основную тему чата стаффа. True, если дошло хотя бы до одного."""
    ok = await _staff_general(text)
    for aid in await get_main_admin_ids():
        try:
            await bot.send_message(aid, text, parse_mode="HTML")
            ok = True
        except Exception as e:
            logging.warning(f"Не удалось написать {aid}: {e}")
    return ok

def _err_register(exc):
    """Считает ошибки обработчиков. Много ошибок подряд (например, после неудачного обновления) = сообщение главным админам."""
    now = time.time()
    _ERR_TIMES.append(now)
    del _ERR_TIMES[:-300]
    recent = [t for t in _ERR_TIMES if now - t < 300]
    if len(recent) >= 10 and now - _ERR_SPIKE["last"] > 1800:
        _ERR_SPIKE["last"] = now
        spawn(_notify_ops(
            f"🔥 <b>Всплеск ошибок:</b> {len(recent)} за 5 минут.\nПоследняя: <code>{html.escape(repr(exc)[:300])}</code>\n"
            "Если это началось после обновления, возможно, стоит откатить его."
        ))
        spawn(alog(None, "incident", "", f"всплеск ошибок: {len(recent)} за 5 мин"))

async def _health_check_once() -> str | None:
    try:
        await asyncio.wait_for(bot.get_me(), timeout=20)
    except Exception as e:
        return f"Telegram Bot API не отвечает ({type(e).__name__})"
    try:
        await asyncio.wait_for(_db_one("SELECT 1"), timeout=15)
    except Exception as e:
        return f"база данных не отвечает ({type(e).__name__})"
    return None

def _fmt_minutes(sec: float) -> str:
    m = max(1, int(round(sec / 60)))
    return f"{m} мин." if m < 120 else f"{m // 60} ч. {m % 60} мин."

async def _notify_owner(text: str) -> bool:
    if not OWNER_ID:
        return False
    try:
        await bot.send_message(OWNER_ID, text, parse_mode="HTML")
        return True
    except Exception as e:
        logging.warning(f"Не удалось написать владельцу: {e}")
        return False

async def health_watchdog_worker():
    """Раз в минуту проверяет бота и базу. Если сбой длится дольше 5 минут, пишет владельцу.
    Если сам процесс был выключен (деплой, падение), сообщает об этом при запуске."""
    logging.info("Сторож здоровья бота запущен.")
    await asyncio.sleep(20)
    try:
        last = await get_setting("last_heartbeat", "")
        if last:
            gap = time.time() - float(last)
            await alog(None, "restart", "", f"не работал ≈ {_fmt_minutes(gap)}" if gap > HEALTH_ALERT_AFTER else "перезапуск")
            if gap > HEALTH_ALERT_AFTER:
                started = datetime.fromtimestamp(float(last), MSK_TZ).strftime("%d.%m %H:%M")
                await _notify_ops(
                    f"ℹ️ <b>Бот снова запущен.</b>\nОн не работал примерно <b>{_fmt_minutes(gap)}</b> (с {started} по МСК). "
                    "Это перезапуск или сбой: отложенные публикации, которые не успели выйти, восстановлены."
                )
    except Exception as e:
        logging.warning(f"Сторож здоровья: не удалось прочитать прошлый сигнал: {e}")
    while True:
        try:
            reason = await _health_check_once()
            now = time.time()
            _health["last_check"] = now
            if reason:
                if _health["bad_since"] is None:
                    _health["bad_since"] = now
                _health["reason"] = reason
                logging.warning(f"Сторож здоровья: {reason}")
                if not _health["alerted"] and now - _health["bad_since"] >= HEALTH_ALERT_AFTER:
                    if await _notify_ops(f"⚠️ <b>Проблема с ботом уже {_fmt_minutes(now - _health['bad_since'])}:</b> {html.escape(reason)}."):
                        _health["alerted"] = True
                        await alog(None, "incident", "", reason)
            else:
                _health["last_ok"] = now
                if _health["bad_since"] is not None:
                    dur = now - _health["bad_since"]
                    if _health["alerted"] or dur >= HEALTH_ALERT_AFTER:
                        await _notify_ops(f"✅ <b>Бот снова в порядке.</b> Сбой длился {_fmt_minutes(dur)} ({html.escape(_health['reason'])}).")
                        await alog(None, "incident", "", f"восстановлено, сбой длился {_fmt_minutes(dur)}")
                    _health.update(bad_since=None, reason="", alerted=False)
                await set_setting("last_heartbeat", str(int(now)))
                if now - _LOG_PRUNE["t"] > 3600:
                    _LOG_PRUNE["t"] = now
                    await _db_exec(f"DELETE FROM admin_log WHERE ts < CURRENT_TIMESTAMP - INTERVAL '{int(ALOG_KEEP_DAYS)} days'")
        except Exception as e:
            logging.error(f"Ошибка в health_watchdog_worker: {e}", exc_info=True)
        await asyncio.sleep(60)


# ----------------------------------------------------------------------
# АНАЛИТИКА КАНАЛА (через юзербота): подписчики, просмотры, лучшие часы
# ----------------------------------------------------------------------
_CHAN_CACHE = {"ts": 0.0, "data": None}
_DOW = ["пн", "вт", "ср", "чт", "пт", "сб", "вс"]

async def _chan_subs_now() -> int | None:
    full = await _ub_request("channel_stats subs", lambda: userbot(GetFullChannelRequest(SUB_CHANNEL)))
    return getattr(full.full_chat, "participants_count", None)

async def _chan_snapshot():
    """Раз в сутки (по МСК) записывает число подписчиков для графика роста."""
    if not userbot:
        return
    today = datetime.now(MSK_TZ).date()
    if await _db_one("SELECT 1 FROM channel_stats WHERE day = %s", (today,)):
        return
    n = await _chan_subs_now()
    if n:
        await _db_exec("INSERT INTO channel_stats (day, subs) VALUES (%s,%s) ON CONFLICT (day) DO UPDATE SET subs = EXCLUDED.subs", (today, int(n)))

async def channel_stats_worker():
    logging.info("Воркер аналитики канала запущен.")
    await asyncio.sleep(120)
    while True:
        try:
            await _chan_snapshot()
        except Exception as err:
            logging.warning(f"Аналитика канала: снимок не записан: {err}")
        await asyncio.sleep(3600)

async def channel_analytics(force: bool = False) -> dict:
    """Собирает сводку по каналу. Кэш 10 минут. Всегда возвращает словарь; при сбое там ключ 'error'."""
    now = time.time()
    if not force and _CHAN_CACHE["data"] and now - _CHAN_CACHE["ts"] < 600:
        return _CHAN_CACHE["data"]
    if not userbot:
        return {"error": "Юзербот не настроен: аналитика недоступна."}
    try:
        msgs = await _ub_request("channel_stats posts", lambda: userbot.get_messages(SUB_CHANNEL, limit=200))
        subs = await _chan_subs_now()
        if subs:
            await _db_exec("INSERT INTO channel_stats (day, subs) VALUES (%s,%s) ON CONFLICT (day) DO UPDATE SET subs = EXCLUDED.subs",
                           (datetime.now(MSK_TZ).date(), int(subs)))
    except Exception as e:
        return {"error": f"Не удалось получить данные канала: {type(e).__name__}: {e}"}
    posts = [m for m in msgs if getattr(m, "views", None) is not None and m.date]
    now_dt = datetime.now(timezone.utc)
    d30 = [m for m in posts if (now_dt - m.date).days < 30]
    d7 = [m for m in posts if (now_dt - m.date).days < 7]
    def avg(lst, attr):
        vals = [getattr(m, attr) or 0 for m in lst]
        return round(sum(vals) / len(vals)) if vals else 0
    # лучшие часы/дни: берём посты старше суток, чтобы свежие с малыми просмотрами не занижали средние
    mature = [m for m in posts if (now_dt - m.date).total_seconds() > 86400 and (now_dt - m.date).days < 90]
    by_h, by_d = {}, {}
    for m in mature:
        loc = m.date.astimezone(MSK_TZ)
        by_h.setdefault(loc.hour, []).append(m.views or 0)
        by_d.setdefault(loc.weekday(), []).append(m.views or 0)
    best_hours = sorted(((h, round(sum(v) / len(v)), len(v)) for h, v in by_h.items() if len(v) >= 2), key=lambda x: -x[1])[:3]
    best_days = sorted(((_DOW[d], round(sum(v) / len(v)), len(v)) for d, v in by_d.items() if len(v) >= 2), key=lambda x: -x[1])[:3]
    top = sorted(d30, key=lambda m: -(m.views or 0))[:3]
    uname = SUB_CHANNEL.lstrip("@")
    top_posts = [{"id": m.id, "views": m.views or 0, "forwards": m.forwards or 0,
                  "date": m.date.astimezone(MSK_TZ).strftime("%d.%m %H:%M"), "url": f"https://t.me/{uname}/{m.id}"} for m in top]
    # рост по снимкам
    growth = {}
    rows = await _db_all("SELECT day, subs FROM channel_stats ORDER BY day DESC LIMIT 40")
    if subs and rows:
        today = datetime.now(MSK_TZ).date()
        for days in (1, 7, 30):
            target = today - timedelta(days=days)
            older = [r for r in rows if r[0] <= target]
            if older:
                growth[days] = int(subs) - int(older[0][1])
    per = {}
    for pk, span in (("d", timedelta(days=1)), ("w", timedelta(days=7)), ("a", None)):
        lst = [m for m in posts if span is None or (now_dt - m.date) < span]
        mat_p = [m for m in lst if (now_dt - m.date).total_seconds() > 86400]
        ph, pdy = {}, {}
        for m in mat_p:
            loc = m.date.astimezone(MSK_TZ)
            ph.setdefault(loc.hour, []).append(m.views or 0)
            pdy.setdefault(loc.weekday(), []).append(m.views or 0)
        tops = sorted(lst, key=lambda m: -(m.views or 0))[:3]
        per[pk] = {
            "posts": len(lst), "avg_views": avg(lst, "views"), "avg_fwd": avg(lst, "forwards"),
            "best_hours": [] if pk == "d" else sorted(((h_, round(sum(v) / len(v)), len(v)) for h_, v in ph.items() if len(v) >= 2), key=lambda x: -x[1])[:3],
            "best_days": [] if pk == "d" else sorted(((_DOW[d_], round(sum(v) / len(v)), len(v)) for d_, v in pdy.items() if len(v) >= 2), key=lambda x: -x[1])[:3],
            "top": [{"url": f"https://t.me/{uname}/{m.id}", "views": m.views or 0, "forwards": m.forwards or 0,
                     "date": m.date.astimezone(MSK_TZ).strftime("%d.%m %H:%M")} for m in tops],
        }
    data = {"subs": subs, "growth": growth, "per": per, "fetched": len(posts), "posts_30": len(d30), "posts_7": len(d7),
            "avg_views_30": avg(d30, "views"), "avg_fwd_30": avg(d30, "forwards"),
            "best_hours": best_hours, "best_days": best_days, "top": top_posts,
            "snap_days": len(rows), "updated": datetime.now(MSK_TZ).strftime("%d.%m %H:%M МСК")}
    _CHAN_CACHE.update(ts=now, data=data)
    return data

# ---------------------------------------------------------------- разделы «Доступ» и «Платное»
@router.callback_query(F.data == "adm_access")
async def adm_access_screen(call: CallbackQuery):
    if not await is_main_admin(call.from_user.id):
        await call.answer("❌ Нет доступа", show_alert=True)
        return
    await call.message.edit_text(
        "👥 <b>Доступ</b>\n\nНаборы, ответственные, тестеры и главные админы.",
        reply_markup=access_kb(), parse_mode="HTML")
    await call.answer()

@router.callback_query(F.data == "adm_pay")
async def adm_pay_screen(call: CallbackQuery):
    if not await is_main_admin(call.from_user.id):
        await call.answer("❌ Нет доступа", show_alert=True)
        return
    await call.message.edit_text(
        "💎 <b>Платные услуги</b>\n\nУслуги за Stars, тарифы и промокоды.",
        reply_markup=pay_kb(), parse_mode="HTML")
    await call.answer()

# ----------------------------------------------------------------------
# ПРАЗДНИЧНЫЙ РЕЖИМ (Хэллоуин и другие даты): оформление сайта и строка в приветствии бота
# ----------------------------------------------------------------------
EVENTS = {
    "winter": {"title": "Зима", "icon": "❄️",
               "line": "❄️ <b>Зима в Brookhaven!</b> Ищите праздничные акции в «Платных услугах»."},
}
_EVENT_CACHE = {"t": 0.0, "name": ""}

async def current_event() -> str:
    """Имя активного праздничного режима или ''. Сам выключается по истечении срока. Кэш 20 с."""
    now = time.time()
    if now - _EVENT_CACHE["t"] < 20:
        return _EVENT_CACHE["name"]
    name = ""
    try:
        mode = (await get_setting("event_mode", "")) or ""
        if mode in EVENTS:
            until = float((await get_setting("event_until", "0")) or 0)
            if until and now > until:
                await set_setting("event_mode", "")
                logging.info(f"Праздничный режим «{mode}» закончился по сроку и выключен.")
            else:
                name = mode
    except Exception as e:
        logging.warning(f"Праздничный режим: не удалось прочитать настройки: {e}")
        name = _EVENT_CACHE["name"]
    _EVENT_CACHE.update(t=now, name=name)
    return name


async def _send_rich_raw(chat_id, rich_message: dict, reply_markup: dict = None) -> str:
    """Сырой вызов Bot API sendRichMessage (не зависит от версии aiogram). Возвращает 'ok …' или текст ошибки."""
    url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendRichMessage"
    body = {"chat_id": chat_id, "rich_message": rich_message}
    if reply_markup:
        body["reply_markup"] = reply_markup
    try:
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=20)) as sess:
            async with sess.post(url, json=body) as r:
                data = await r.json(content_type=None)
        if data.get("ok"):
            return f"ok, message_id={data.get('result', {}).get('message_id')}"
        return f"ОШИБКА {data.get('error_code')}: {data.get('description')}"
    except Exception as ex:
        return f"сбой запроса: {ex!r}"

async def _bot_api_raw(method: str, body: dict) -> tuple:
    """Сырой вызов Bot API (для методов новее aiogram). Возвращает (ok, result или текст ошибки)."""
    url = f"https://api.telegram.org/bot{BOT_TOKEN}/{method}"
    try:
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=20)) as sess:
            async with sess.post(url, json=body) as r:
                data = await r.json(content_type=None)
        if data.get("ok"):
            return True, data.get("result")
        return False, f"ОШИБКА {data.get('error_code')}: {data.get('description')}"
    except Exception as ex:
        return False, f"сбой запроса: {ex!r}"

async def _on_widget_query(wq: dict):
    """Ответ на нажатие в виджете (update widget_query / shared_widget_query)."""
    qid, data = wq.get("id"), wq.get("data")
    if not qid:
        return
    who = (wq.get("from") or {}).get("first_name", "")
    answer = f"pong, {who}, {datetime.now(MSK_TZ).strftime('%H:%M:%S')} МСК" if data == "ping" else "неизвестный запрос"
    ok, res = await _bot_api_raw("answerWidgetQuery", {"widget_query_id": qid, "data": answer[:200]})
    if not ok:
        logging.warning(f"answerWidgetQuery: {res}")


class WidgetQueryMiddleware(BaseMiddleware):
    """aiogram 3.31 знает Bot API только до 10.3 и пропускает update widget_query. Перехватываем его до диспетчера."""
    async def __call__(self, handler, event, data):
        extra = getattr(event, "model_extra", None) or {}
        wq = extra.get("widget_query") or extra.get("shared_widget_query")
        if wq:
            spawn(_on_widget_query(dict(wq) if isinstance(wq, dict) else {}))
            return None
        return await handler(event, data)

dp.update.outer_middleware(WidgetQueryMiddleware())


# ───────── /commands — полный список команд бота (для главных админов) ─────────
_CMD_REGISTRY = [
    ("👤 Для всех (личка с ботом)", False, [
        ("/start", "главное меню поддержки"),
        ("/promocode", "ввести промокод"),
        ("/donate", "поддержать проект"),
        ("/paysupport", "помощь по оплатам и возвратам"),
    ]),
    ("🛠 Чат админов/поддержки (только в рабочей группе)", False, [
        ("/mystats", "моя статистика поддержки (агент/гл. админ)"),
        ("/givetik №", "передать тикет другому хелперу"),
        ("/note текст", "заметка игроку (Reply на тикет/сообщение)"),
        ("/ban [ID|@ник] [причина]", "бан игрока (или Reply на тикет)"),
        ("/unban [ID|@ник]", "разбан игрока (или Reply)"),
    ]),
    ("👑 Главные админы — чат админов", True, [
        ("/opentickets", "неразобранные тикеты"),
        ("/worktickets", "тикеты в работе"),
        ("/supptop", "топ агентов поддержки"),
        ("/deletenote", "удалить заметку игрока (Reply)"),
        ("/news текст", "рассылка всем пользователям (или Reply на пост/медиа)"),
    ]),
    ("👑 Главные админы — личка с ботом", True, [
        ("/commands", "этот список"),
        ("/theme [winter|off]", "зимнее оформление сайта (включить/выключить)"),
        ("/monitor", "мониторинг/состояние бота"),
    ]),
    ("🔑 Только создатель", None, [
        ("/testpay [id] [1] [promo]", "тестовая оплата"),
        ("/refund ID_платежа", "возврат платежа"),
        ("/emojipack [sync|on|off|anim on|off]", "пак тгп-эмодзи из папки emoji_pack на GitHub"),
    ]),
]


def _cmds_pages(is_owner: bool) -> list:
    pages, cur = [], ""
    for title, level, items in _CMD_REGISTRY:
        if level is None and not is_owner:
            continue
        block = f"<b>{title}</b>\n" + "\n".join(
            f"<code>{html.escape(c)}</code> — {html.escape(d)}" for c, d in items) + "\n\n"
        if len(cur) + len(block) > 3800:
            pages.append(cur)
            cur = ""
        cur += block
    # команды, которых нет в реестре (на случай новых)
    try:
        known = {c.split()[0].lstrip("/") for _, _, its in _CMD_REGISTRY for c, _ in its}
        known.add("start")
        found = set()
        for h in router.message.handlers:
            for f in getattr(h, "filters", []) or []:
                cmds = getattr(getattr(f, "callback", None), "commands", None)
                for c in cmds or ():
                    found.add(c if isinstance(c, str) else getattr(c, "pattern", ""))
        extra = sorted(x for x in found if isinstance(x, str) and x and x not in known)
        if extra:
            cur += "<b>❓ Не описаны в списке</b>\n" + "\n".join(f"<code>/{html.escape(x)}</code>" for x in extra) + "\n\n"
    except Exception:
        pass
    if cur.strip():
        pages.append(cur)
    return pages


# ───────── Пак тгп-эмодзи из папки emoji_pack на GitHub (/emojipack) ─────────
EMOJI_PACK_RAW = os.getenv("EMOJI_PACK_RAW", "https://raw.githubusercontent.com/kubskis/support-bot/main/emoji_pack")
EMOJI_IDS_ORIG = dict(EMOJI_IDS)
STARS_CUR_ID = None       # звезда-валюта Telegram Stars из нашего пака (🌠 в manifest)
EMOJI_REMAP = {}          # старый emoji-id -> новый (из нашего пака)
_EMOJI_ID_ATTR_RE = re.compile(r"""emoji-id=(['"])(\d+)\1""")
_pack_busy = False
_pack_last = (0, 0)


def _norm_emoji(e: str) -> str:
    return (e or "").replace("️", "")


def _remap_emoji_ids(text: str) -> str:
    if not EMOJI_REMAP or not isinstance(text, str) or "emoji-id" not in text:
        return text
    return _EMOJI_ID_ATTR_RE.sub(lambda m: f"emoji-id={m.group(1)}{EMOJI_REMAP.get(m.group(2), m.group(2))}{m.group(1)}", text)


def _reset_pack_ids():
    """Возвращает реестр к исходному (без эмодзи, добавленных паком)."""
    for k in list(EMOJI_IDS):
        if k in EMOJI_IDS_ORIG:
            EMOJI_IDS[k] = EMOJI_IDS_ORIG[k]
        else:
            EMOJI_IDS.pop(k, None)


def _apply_pack_ids(glyph_ids: dict):
    """glyph_ids: {эмодзи: custom_emoji_id нашего пака}. Подменяет ID в реестре и в готовых тегах.
    Эмодзи, которых не было в исходном реестре (новые иконки пака), добавляются в реестр: их тоже заменяет автозамена."""
    global STARS_CUR_ID
    STARS_CUR_ID = glyph_ids.get("🌠")
    EMOJI_REMAP.clear()
    _reset_pack_ids()
    by_norm = {_norm_emoji(g): i for g, i in glyph_ids.items()}
    for k, old in EMOJI_IDS_ORIG.items():
        new = by_norm.get(_norm_emoji(k))
        if new:
            EMOJI_IDS[k] = new
            _ID_GLYPH.setdefault(new, k)
            EMOJI_REMAP.setdefault(old, new)
    known = {_norm_emoji(k) for k in EMOJI_IDS_ORIG}
    for g, i in glyph_ids.items():
        n = _norm_emoji(g)
        if n in known or n == "🌠" or n.endswith("\u20e3"):      # цифры в рамке и звезда-валюта ставятся отдельно
            continue
        EMOJI_IDS[n] = i
        _ID_GLYPH.setdefault(i, n)
    _build_emoji_regex()


def _clear_pack_ids():
    global STARS_CUR_ID
    STARS_CUR_ID = None
    EMOJI_REMAP.clear()
    _reset_pack_ids()
    _build_emoji_regex()


async def _pack_effective_ids() -> dict:
    """Статичные эмодзи + (если включено) анимированные поверх них."""
    ids = json.loads(await _get_setting_raw("emoji_pack_ids", "{}") or "{}")
    if await _get_setting_raw("emoji_pack_anim", "1") == "1":
        ids.update(json.loads(await _get_setting_raw("emoji_pack_ids_anim", "{}") or "{}"))
    return ids


async def load_emoji_pack_setting():
    try:
        if await _get_setting_raw("emoji_pack_on", "0") == "1":
            ids = await _pack_effective_ids()
            if ids:
                _apply_pack_ids(ids)
                logging.info(f"Пак тгп-эмодзи подключён: {len(ids)} эмодзи.")
    except Exception as e:
        logging.warning(f"Пак тгп-эмодзи не загружен: {e}")


async def _tg_call(method: str, fields: dict, files: dict = None, ctype: str = "image/png"):
    """Вызов Bot API напрямую (multipart). Ждёт при 429."""
    url = f"https://api.telegram.org/bot{BOT_TOKEN}/{method}"
    for _ in range(6):
        fd = aiohttp.FormData()
        for k, v in fields.items():
            fd.add_field(k, v if isinstance(v, str) else json.dumps(v, ensure_ascii=False))
        for k, (fn, data) in (files or {}).items():
            fd.add_field(k, data, filename=fn, content_type=ctype)
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=60)) as s:
            async with s.post(url, data=fd) as r:
                js = await r.json(content_type=None)
        if js.get("ok"):
            return js["result"]
        if js.get("error_code") == 429:
            await asyncio.sleep(int((js.get("parameters") or {}).get("retry_after", 5)) + 1)
            continue
        raise RuntimeError(f"{method}: {js.get('description')}")
    raise RuntimeError(f"{method}: слишком много запросов")


async def _http_get(url: str, as_json: bool = False):
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=30)) as s:
        async with s.get(url, headers={"Cache-Control": "no-cache"}) as r:
            if r.status != 200:
                raise RuntimeError(f"{url} → HTTP {r.status}")
            return await (r.json(content_type=None) if as_json else r.read())


async def _pack_name(prefix: str = "tohs") -> str:
    uname = await _bot_username()
    if not uname:
        raise RuntimeError("не удалось узнать username бота")
    if not re.fullmatch(r"[a-z][a-z0-9_]{1,20}", prefix or ""):
        raise RuntimeError("некорректный name_prefix в manifest.json")
    return f"{prefix}_{uname}_by_{uname}"


async def _sync_one(folder: str, force: bool):
    """Синхронизирует один набор (папка emoji_pack/<folder>). Возвращает (отчёт, {эмодзи: id}, число_изменений, число_ошибок)."""
    import hashlib
    base = f"{EMOJI_PACK_RAW}/{folder}"
    man = await _http_get(f"{base}/manifest.json", True)
    icons = man.get("icons") or {}
    if not icons or not all(isinstance(v, list) and v for v in icons.values()):
        raise RuntimeError(f"{folder}: manifest.json пуст или повреждён")
    firsts = [_norm_emoji(v[0]) for v in icons.values()]
    if len(set(firsts)) != len(firsts):
        raise RuntimeError(f"{folder}: у двух иконок одинаковое основное эмодзи")
    if len(icons) > 200:
        raise RuntimeError(f"{folder}: в паке не может быть больше 200 эмодзи")
    title = str(man.get("title") or "Emoji")[:64]
    repaint = bool(man.get("repaint"))
    ext = "webm" if man.get("format") == "video" else "png"
    ctype = "video/webm" if ext == "webm" else "image/png"
    fmt = "video" if ext == "webm" else "static"
    pack = await _pack_name(man.get("name_prefix") or "tohs")
    files = {n: await _http_get(f"{base}/{n}.{ext}") for n in icons}
    sha = {n: hashlib.sha1(b).hexdigest() for n, b in files.items()}
    skey = f"emoji_pack_state_{folder}"
    try:
        state = json.loads(await _get_setting_raw(skey, "{}") or "{}")
    except Exception:
        state = {}

    def ist(n):
        return {"sticker": f"attach://f_{n}", "format": fmt, "emoji_list": icons[n][:20]}

    try:
        cur = await _tg_call("getStickerSet", {"name": pack})
    except RuntimeError:
        cur = None
    owner = OWNER_ID
    title_changed = False
    if cur is not None and cur.get("title") != title:
        try:
            await _tg_call("setStickerSetTitle", {"name": pack, "title": title})
            title_changed = True
        except Exception as e:
            logging.warning(f"Название пака не изменено: {e}")
    added = replaced = deleted = 0
    errors = []
    todo_rep, stale, have = [], [], {}
    if cur is None:
        names = list(icons)
        first = names[:50]
        fields = {"user_id": str(owner), "name": pack, "title": title, "sticker_type": "custom_emoji",
                  "stickers": [ist(n) for n in first]}
        if repaint:
            fields["needs_repainting"] = "true"
        await _tg_call("createNewStickerSet", fields, {f"f_{n}": (f"{n}.{ext}", files[n]) for n in first}, ctype)
        added += len(first)
        todo_add = names[50:]
    else:
        have = {_norm_emoji(s.get("emoji", "")): s for s in cur.get("stickers", [])}
        todo_add = [n for n in icons if _norm_emoji(icons[n][0]) not in have]
        todo_rep = [n for n in icons if _norm_emoji(icons[n][0]) in have and (force or state.get(n) != sha[n])]
        want = {_norm_emoji(v[0]) for v in icons.values()}
        stale = [s for e, s in have.items() if e not in want]
    for n in todo_add:
        try:
            await _tg_call("addStickerToSet", {"user_id": str(owner), "name": pack, "sticker": ist(n)}, {f"f_{n}": (f"{n}.{ext}", files[n])}, ctype)
            added += 1
        except Exception as e:
            errors.append(f"{n}: {e}")
        await asyncio.sleep(0.5)
    for n in todo_rep:
        try:
            old = have[_norm_emoji(icons[n][0])]["file_id"]
            await _tg_call("replaceStickerInSet", {"user_id": str(owner), "name": pack, "old_sticker": old, "sticker": ist(n)}, {f"f_{n}": (f"{n}.{ext}", files[n])}, ctype)
            replaced += 1
        except Exception as e:
            errors.append(f"{n}: {e}")
        await asyncio.sleep(0.5)
    for s in stale:
        try:
            await _tg_call("deleteStickerFromSet", {"sticker": s["file_id"]})
            deleted += 1
        except Exception as e:
            errors.append(f"удаление {s.get('emoji')}: {e}")
        await asyncio.sleep(0.5)
    fin = await _tg_call("getStickerSet", {"name": pack})
    by_first = {_norm_emoji(s.get("emoji", "")): s.get("custom_emoji_id") for s in fin.get("stickers", [])}
    glyph_ids = {}
    for n, gl in icons.items():
        cid = by_first.get(_norm_emoji(gl[0]))
        if cid:
            for g in gl:
                glyph_ids[g] = cid
    failed = {e.split(":")[0] for e in errors}
    await set_setting(skey, json.dumps({n: sha[n] for n in icons if icons[n][0] in glyph_ids and n not in failed}))
    rep = (f"{ICON_CHECK} <a href=\"https://t.me/addemoji/{pack}\">{html.escape(title)}</a>: "
           f"добавлено {added}, обновлено {replaced}, удалено {deleted}, всего {len(fin.get('stickers', []))}.")
    if errors:
        rep += "\n" + f"{ICON_WARN} Ошибки ({len(errors)}):\n" + "\n".join(f"• {html.escape(e)[:200]}" for e in errors[:6])
    return rep, glyph_ids, added + replaced + deleted + (1 if title_changed else 0), len(errors), ext == "webm"


async def sync_emoji_pack(force: bool = False) -> str:
    """Создаёт или обновляет все наборы из emoji_pack/packs.json на GitHub. Возвращает отчёт."""
    global _pack_last
    folders = await _http_get(f"{EMOJI_PACK_RAW}/packs.json", True)
    if not isinstance(folders, list) or not folders:
        raise RuntimeError("packs.json пуст или повреждён")
    reports, merged, merged_anim, changes, errs = [], {}, {}, 0, 0
    for fo in folders:
        try:
            rep, ids, ch, er, is_anim = await _sync_one(str(fo), force)
            (merged_anim if is_anim else merged).update(ids)      # следующий пак перекрывает предыдущий
            changes += ch
            errs += er
            reports.append(rep)
        except Exception as e:
            errs += 1
            reports.append(f"{ICON_CROSS} {html.escape(str(fo))}: {html.escape(str(e))[:300]}")
    if merged or merged_anim:
        await set_setting("emoji_pack_ids", json.dumps(merged, ensure_ascii=False))
        await set_setting("emoji_pack_ids_anim", json.dumps(merged_anim, ensure_ascii=False))
        if await _get_setting_raw("emoji_pack_on", "0") == "1":
            _apply_pack_ids(await _pack_effective_ids())
    _pack_last = (changes, errs)
    return "\n\n".join(reports)


async def emoji_pack_autosync():
    """Каждый запуск бота: сверяет пак с папкой emoji_pack на GitHub. Владельцу пишет, только если что-то изменилось или была ошибка."""
    global _pack_busy
    await asyncio.sleep(20)
    if _pack_busy or not OWNER_ID:
        return
    _pack_busy = True
    try:
        rep = await sync_emoji_pack()
        if await get_setting("emoji_pack_fail_sig", ""):
            await set_setting("emoji_pack_fail_sig", "")
        paras = rep.split("\n\n")
        # подпись ошибок: те же ошибки, что уже присылали, повторно не пишем
        err_lines = sorted(l for p in paras for l in p.split("\n") if l.startswith("•") or l.startswith(ICON_CROSS))
        sig = hashlib.sha1("\n".join(err_lines).encode()).hexdigest() if err_lines else ""
        old_sig = await get_setting("emoji_pack_err_sig", "")
        new_errors = bool(sig) and sig != old_sig
        if sig != old_sig:
            await set_setting("emoji_pack_err_sig", sig)
        if _pack_last[0] or new_errors:
            keep = [p for p in paras if "добавлено 0, обновлено 0, удалено 0" not in p or any(l.startswith("•") or l.startswith(ICON_CROSS) for l in p.split("\n"))]
            await bot.send_message(OWNER_ID, "🔄 Автообновление пака при запуске.\n" + "\n\n".join(keep or paras), parse_mode="HTML",
                                   link_preview_options=LinkPreviewOptions(is_disabled=True))
        else:
            logging.info("Пак тгп-эмодзи актуален (изменений и новых ошибок нет).")
    except Exception as e:
        logging.warning(f"Автообновление пака не удалось: {e}")
        text = f"{ICON_WARN} Автообновление пака эмодзи не удалось: {html.escape(str(e))[:500]}"
        try:
            sig = hashlib.sha1(text.encode()).hexdigest()
            if sig != await get_setting("emoji_pack_fail_sig", ""):
                await set_setting("emoji_pack_fail_sig", sig)
                await bot.send_message(OWNER_ID, text, parse_mode="HTML")
        except Exception:
            pass
    finally:
        _pack_busy = False


async def reminder_worker():
    logging.info("Фоновый воркер напоминаний запущен.")
    while True:
        try:
            def _check():
                with get_db() as conn:
                    with conn.cursor() as cur:
                        cur.execute("""
                            SELECT ticket_id, category, user_id, 
                                   EXTRACT(EPOCH FROM (CURRENT_TIMESTAMP - created_at))/3600 as hours_total
                            FROM tickets
                            WHERE status = 'pending' 
                              AND COALESCE(last_unassigned_remind, created_at) <= CURRENT_TIMESTAMP - INTERVAL '2 hours'
                        """)
                        unassigned = cur.fetchall()

                        cur.execute("""
                            SELECT t.ticket_id, t.admin_id, t.user_id,
                                   EXTRACT(EPOCH FROM (CURRENT_TIMESTAMP - t.updated_at))/60 as mins_passed,
                                   a.agent_number, t.last_actor, t.reminded_idle
                            FROM tickets t
                            LEFT JOIN admin_agents a ON t.admin_id = a.admin_id
                            WHERE t.status = 'active' 
                              AND (
                                  (t.reminded_idle = FALSE AND t.updated_at <= CURRENT_TIMESTAMP - INTERVAL '20 minutes')
                                  OR
                                  (t.reminded_idle = TRUE AND t.last_idle_remind IS NOT NULL AND t.last_idle_remind <= CURRENT_TIMESTAMP - INTERVAL '1 hour')
                              )
                        """)
                        idle = cur.fetchall()

                        cur.execute("""
                            SELECT ticket_id, user_id, admin_id, card_text
                            FROM tickets
                            WHERE status = 'active' 
                              AND last_actor = 'admin'
                              AND updated_at <= CURRENT_TIMESTAMP - INTERVAL '24 hours'
                        """)
                        expired_active = cur.fetchall()

                        return unassigned, idle, expired_active

            unassigned_tickets, idle_tickets, expired_active = await asyncio.to_thread(_check)
            quiet_hours = is_quiet_hours()  # админам ночью не напоминаем, напоминания сработают после 08:00 МСК

            def _offer_check():
                with get_db() as conn:
                    with conn.cursor() as cur:
                        cur.execute("""
                            SELECT ticket_id, user_id FROM tickets
                            WHERE status IN ('pending', 'active')
                              AND last_actor = 'user'
                              AND COALESCE(user_close_offered, FALSE) = FALSE
                              AND updated_at <= CURRENT_TIMESTAMP - INTERVAL '1 hour'
                        """)
                        return cur.fetchall()
            for o_id, o_user in await asyncio.to_thread(_offer_check):
                try:
                    await bot.send_message(
                        o_user,
                        f"⏳ По вашей заявке <b>№{o_id}</b> поддержка не отвечает уже более часа.\n"
                        "Если вопрос уже неактуален или вы хотите создать новую заявку, вы можете закрыть эту самостоятельно.",
                        parse_mode="HTML", reply_markup=user_force_close_kb(o_id)
                    )
                except Exception as e:
                    logging.warning(f"Не удалось предложить закрыть тикет №{o_id}: {e}")
                def _mark_offered(o_id=o_id):
                    with get_db() as conn:
                        with conn.cursor() as cur:
                            cur.execute("UPDATE tickets SET user_close_offered = TRUE WHERE ticket_id = %s", (o_id,))
                await asyncio.to_thread(_mark_offered)

            _links_un = await get_ticket_links([r[0] for r in unassigned_tickets] + [r[0] for r in idle_tickets])
            for t_id, cat, u_id, hrs in ([] if quiet_hours else unassigned_tickets):
                hours_str = f"{int(hrs)} ч." if hrs else "2+ ч."
                alert_text = (
                    f"⏰ <b>Внимание! Необработанная заявка!</b>\n\n"
                    f"Заявка {ticket_num_html(t_id, _links_un.get(t_id))} ({cat}) ожидает ответа уже более <b>{hours_str}</b>!\n"
                    f"👤 ID пользователя: <code>{u_id}</code>\n\n"
                    f"Пожалуйста, возьмите тикет в работу!"
                )
                try:
                    sent = await bot.send_message(
                        ADMIN_CHAT_ID, 
                        alert_text,
                        parse_mode="HTML"
                    )
                    await map_message(sent.message_id, u_id, t_id)
                    def _update_last_remind():
                        with get_db() as conn:
                            with conn.cursor() as cur:
                                cur.execute("UPDATE tickets SET last_unassigned_remind = CURRENT_TIMESTAMP WHERE ticket_id = %s", (t_id,))
                    await asyncio.to_thread(_update_last_remind)
                except Exception as e:
                    logging.error(f"Ошибка отправки напоминания о заявке №{t_id}: {e}")

            for t_id, adm_id, u_id, mins, agent_no, last_act, was_reminded in idle_tickets:
                if last_act == 'admin':
                    client_alert = (
                        f"⏳ <b>Напоминание по заявке №{t_id}</b>\n\n"
                        "Поддержка ожидает вашего ответа. Если вопрос ещё актуален, пожалуйста, отправьте сообщение в этот чат.\n"
                        "<i>Обратите внимание: при отсутствии активности заявка может быть автоматически закрыта!</i>"
                    )
                    try:
                        await bot.send_message(u_id, client_alert, parse_mode="HTML")
                        def _mark_user_reminded():
                            with get_db() as conn:
                                with conn.cursor() as cur:
                                    cur.execute("""
                                        UPDATE tickets 
                                        SET reminded_idle = TRUE, last_idle_remind = CURRENT_TIMESTAMP 
                                        WHERE ticket_id = %s
                                    """, (t_id,))
                        await asyncio.to_thread(_mark_user_reminded)
                    except TelegramForbiddenError:
                        logging.info(f"Тикет №{t_id}: пользователь заблокировал бота, напоминание отмечено выполненным.")
                        def _mark_blocked(t_id=t_id):
                            with get_db() as conn:
                                with conn.cursor() as cur:
                                    cur.execute("UPDATE tickets SET reminded_idle = TRUE, last_idle_remind = CURRENT_TIMESTAMP WHERE ticket_id = %s", (t_id,))
                        try:
                            await asyncio.to_thread(_mark_blocked)
                        except Exception:
                            pass
                    except Exception as e:
                        logging.error(f"Ошибка отправки напоминания пользователю по тикету №{t_id}: {e}")
                else:
                    if quiet_hours:
                        continue
                    agent_str = f"Агент #{agent_no}" if agent_no else f"ID {adm_id}"
                    admin_mention = agent_str
                    try:
                        chat_member = await bot.get_chat(adm_id)
                        admin_mention = f'<a href="tg://user?id={adm_id}">{html.escape(chat_member.full_name)}</a> ({agent_str})'
                    except Exception:
                        pass

                    repeat_prefix = "Повторное напоминание" if was_reminded else "Напоминание"
                    admin_alert = (
                        f"⏳ <b>{repeat_prefix} по активному тикету!</b>\n\n"
                        f"Тикет {ticket_num_html(t_id, _links_un.get(t_id))} находится в работе у {admin_mention}.\n"
                        f"Пользователь ожидает вашего ответа (простой: <b>{int(mins)} минут</b>).\n"
                        f"Пожалуйста, ответьте игроку или закройте заявку!"
                    )
                    try:
                        sent = await bot.send_message(
                            ADMIN_CHAT_ID, 
                            admin_alert,
                            parse_mode="HTML"
                        )
                        await map_message(sent.message_id, u_id, t_id)
                        def _mark_admin_reminded():
                            with get_db() as conn:
                                with conn.cursor() as cur:
                                    cur.execute("""
                                        UPDATE tickets 
                                        SET reminded_idle = TRUE, last_idle_remind = CURRENT_TIMESTAMP 
                                        WHERE ticket_id = %s
                                    """, (t_id,))
                        await asyncio.to_thread(_mark_admin_reminded)
                    except Exception as e:
                        logging.error(f"Ошибка отправки напоминания хелперу по тикету №{t_id}: {e}")

            for t_id, u_id, adm_id, c_txt in expired_active:
                try:
                    await close_ticket_db(t_id, status='closed', admin_id=adm_id)
                    await bot.send_message(
                        u_id,
                        f"{ICON_LOCK} Ваша заявка <b>№{t_id}</b> автоматически закрыта в связи с отсутствием активности в течение 24 часов.\n"
                        "Если у вас остались вопросы, вы всегда можете открыть новый тикет через меню!",
                        parse_mode="HTML"
                    )
                    await bot.send_message(
                        ADMIN_CHAT_ID,
                        f"⏱ <b>Тикет №{t_id} автоматически закрыт</b> (пользователь не отвечал более 24 часов).",
                        parse_mode="HTML"
                    )
                except Exception as ex:
                    logging.error(f"Ошибка автозакрытия тикета №{t_id}: {ex}")

        except Exception as err:
            logging.error(f"Ошибка в цикле reminder_worker: {err}")

        await asyncio.sleep(60)

# ----------------------------------------------------------------------
# ВЕБ-СЕРВЕР И ЗАПУСК
# ----------------------------------------------------------------------
@router.errors()
async def global_error_handler(event):
    exc = event.exception
    upd = event.update
    text = str(exc).lower()
    logging.error(f"Необработанная ошибка: {exc!r}", exc_info=exc)
    if isinstance(exc, TelegramBadRequest) and ("not modified" in text or "query is too old" in text or "query id is invalid" in text):
        return True
    if isinstance(exc, TelegramNetworkError):
        return True   # разовый сбой сети до Telegram: уже записан в лог, пугать людей и стафф ни к чему
    _err_register(exc)
    try:
        if upd.message and upd.message.chat.type == "private":
            await upd.message.answer("⚠️ Что-то пошло не так. Попробуйте ещё раз или нажмите «Перезагрузить меню».")
        elif upd.callback_query:
            await upd.callback_query.answer("⚠️ Что-то пошло не так. Попробуйте ещё раз.", show_alert=True)
    except Exception:
        pass
    global _LAST_ERR_ALERT
    now = time.time()
    if OWNER_ID and now - _LAST_ERR_ALERT > 60:
        _LAST_ERR_ALERT = now
        try:
            await bot.send_message(OWNER_ID, f"⚠️ Ошибка в боте:\n<code>{html.escape(repr(exc)[:600])}</code>", parse_mode="HTML")
        except Exception:
            pass
        await _staff_general(f"⚠️ <b>Ошибка в боте:</b>\n<code>{html.escape(repr(exc)[:600])}</code>")
    return True

_LAST_ERR_ALERT = 0.0

SITE_DIR = os.path.dirname(os.path.abspath(__file__))
# Сайт: страницы и файлы лежат рядом с main.py. Отдаём только безопасные расширения (код .py, .txt, .jpg бота не отдаём).
_SITE_EXT = {".html", ".css", ".js", ".svg", ".ico", ".png", ".webp"}
_SITE_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]{0,39}(\.[A-Za-z0-9]{2,5})?$")

def _site_file(name: str):
    """'rules' -> rules.html, 'style.css' -> style.css. Возвращает путь или None."""
    if not _SITE_NAME_RE.match(name):
        return None
    base, ext = os.path.splitext(name)
    fname = base + ".html" if not ext else name
    if os.path.splitext(fname)[1].lower() not in _SITE_EXT:
        return None
    path = os.path.join(SITE_DIR, fname)
    return path if os.path.isfile(path) else None

async def _site_404():
    page = os.path.join(SITE_DIR, "404.html")
    if os.path.isfile(page):
        return web.FileResponse(page, status=404, headers={"Cache-Control": "no-cache"})
    return web.Response(status=404, text="404 — страница не найдена")

async def handle_ping(request):
    """Главная: index.html рядом с main.py, иначе простая заглушка."""
    path = _site_file("index")
    if path:
        return web.FileResponse(path, headers={"Cache-Control": "no-cache"})
    return web.Response(text="Bot is running!")

async def handle_page(request):
    """Остальные страницы и файлы сайта: /rules, /privacy, /style.css ..."""
    path = _site_file(request.match_info["name"])
    if path:
        return web.FileResponse(path, headers={"Cache-Control": "no-cache"})
    return await _site_404()

_SITE_FLAGS = {"t": 0.0, "data": {}}

async def _site_flags() -> dict:
    """Публичные флаги для сайта (набор открыт/закрыт, рефералка). Кэш 30 с, чтобы сайт не нагружал базу."""
    now = time.time()
    if _SITE_FLAGS["data"] and now - _SITE_FLAGS["t"] < 30:
        return _SITE_FLAGS["data"]
    try:
        data = {"recruit": {k: (await get_setting(v[0], "false")) == "true" for k, v in RECRUIT_KINDS.items()},
                "event": await current_event()}
        _SITE_FLAGS.update(t=now, data=data)
        return data
    except Exception as e:
        logging.warning(f"/api/status: не удалось прочитать настройки: {e}")
        return _SITE_FLAGS["data"] or {}

_SITE_SHOP = {"t": 0.0, "data": None}

async def _site_shop() -> dict:
    """Витрина услуг для сайта: то же, что видит человек в боте (активные услуги и тарифы). Кэш 30 с."""
    now = time.time()
    if _SITE_SHOP["data"] is not None and now - _SITE_SHOP["t"] < 30:
        return _SITE_SHOP["data"]
    try:
        out = []
        for sv in await shop_get_services(True):
            tariffs = await shop_get_tariffs(sv[0], True)
            if not tariffs:
                continue
            out.append({
                "id": int(sv[0]),
                "title": str(sv[1] or "")[:80],
                "description": str(sv[2] or "")[:600],
                "kind": str(sv[3] or ""),
                "tariffs": [{"label": str(t[1] or "")[:60], "stars": int(t[2]), "days": (int(t[3]) if t[3] else None)} for t in tariffs],
            })
        data = {"services": out, "channel": await shop_channel_url()}
        _SITE_SHOP.update(t=now, data=data)
        return data
    except Exception as e:
        logging.warning(f"/api/shop: не удалось прочитать услуги: {e}")
        return _SITE_SHOP["data"] or {"services": [], "channel": SHOP_DEFAULT_CHANNEL, "error": True}

async def handle_api_shop(request):
    return web.json_response(await _site_shop(), headers={"Cache-Control": "no-store"})

# ---------- личный кабинет на сайте ----------
# Вход без паролей: сайт выдаёт одноразовый код, человек подтверждает его в боте, сайт получает подписанную куку.
_LOGIN: Dict[str, dict] = {}
_LOGIN_TTL = 600
_LOGIN_RATE: Dict[str, list] = {}
_SESS_COOKIE = "tos_sess"
_SESS_DAYS = 30
_SESS_KEY = hashlib.sha256(("site-session:" + (os.getenv("SESSION_SECRET") or BOT_TOKEN or "dev")).encode()).digest()
_CAB_CACHE: Dict[int, tuple] = {}

_SESS_DAYS_STAFF = 3     # у команды сессия короче: на сайте открыта статистика и данные других людей

async def _login_is_staff(uid: int) -> bool:
    try:
        return bool(await is_main_admin(uid) or await _is_staff_cached(uid))
    except Exception:
        return True      # при сомнении считаем стаффом: сессия короче, это безопаснее

def _sess_make(uid: int, name: str, days: int = None) -> str:
    raw = json.dumps({"u": int(uid), "n": (name or "")[:40], "e": int(time.time()) + (days or _SESS_DAYS) * 86400}, separators=(",", ":"), ensure_ascii=False)
    payload = base64.urlsafe_b64encode(raw.encode()).decode().rstrip("=")
    sig = hmac.new(_SESS_KEY, payload.encode(), hashlib.sha256).hexdigest()[:32]
    return payload + "." + sig

def _sess_read(value) -> dict:
    try:
        payload, sig = str(value).rsplit(".", 1)
        good = hmac.new(_SESS_KEY, payload.encode(), hashlib.sha256).hexdigest()[:32]
        if not hmac.compare_digest(sig, good):
            return None
        d = json.loads(base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4)))
        if int(d.get("e", 0)) < time.time():
            return None
        return {"uid": int(d["u"]), "name": str(d.get("n", ""))}
    except Exception:
        return None

def _sess_from_request(request):
    v = request.cookies.get(_SESS_COOKIE)
    return _sess_read(v) if v else None

def _client_ip(request) -> str:
    # последний адрес в цепочке добавляет наш прокси, первый мог подставить сам клиент
    return (request.headers.get("X-Forwarded-For", "").split(",")[-1].strip() or request.remote or "?")[:64]

def _login_rate_ok(ip: str) -> bool:
    now = time.time()
    lst = [t for t in _LOGIN_RATE.get(ip, []) if now - t < 600]
    if len(lst) >= 10:
        _LOGIN_RATE[ip] = lst
        return False
    lst.append(now)
    _LOGIN_RATE[ip] = lst
    if len(_LOGIN_RATE) > 5000:
        for k in [k for k, v in _LOGIN_RATE.items() if not v or now - v[-1] > 600]:
            _LOGIN_RATE.pop(k, None)
    return True

_NOSTORE = {"Cache-Control": "no-store"}

async def handle_login_start(request):
    if not _login_rate_ok(_client_ip(request)):
        return web.json_response({"error": "rate"}, status=429, headers=_NOSTORE)
    now = time.time()
    for k in [k for k, v in _LOGIN.items() if now - v["t"] > _LOGIN_TTL]:
        _LOGIN.pop(k, None)
    uname = await _bot_username()
    if not uname or len(_LOGIN) > 3000:
        return web.json_response({"error": "unavailable"}, status=503, headers=_NOSTORE)
    code = secrets.token_urlsafe(9)
    sec = secrets.token_urlsafe(18)
    num = 10 + secrets.randbelow(90)      # число для сверки: сайт его показывает, в боте его нужно выбрать среди вариантов
    _LOGIN[code] = {"secret": sec, "t": now, "uid": None, "name": "", "num": num}
    return web.json_response(
        {"code": code, "secret": sec, "num": num, "link": f"https://t.me/{uname}?start=login_{code}", "ttl": _LOGIN_TTL},
        headers=_NOSTORE
    )

async def handle_login_check(request):
    try:
        body = await request.json()
        code = str(body.get("code", ""))[:40]
        sec = str(body.get("secret", ""))[:80]
    except Exception:
        return web.json_response({"status": "unknown"}, status=400, headers=_NOSTORE)
    ent = _LOGIN.get(code)
    if not ent or not hmac.compare_digest(ent["secret"], sec):
        return web.json_response({"status": "unknown"}, headers=_NOSTORE)
    if time.time() - ent["t"] > _LOGIN_TTL:
        _LOGIN.pop(code, None)
        return web.json_response({"status": "expired"}, headers=_NOSTORE)
    if ent["uid"] is None:
        return web.json_response({"status": "wait"}, headers=_NOSTORE)
    _LOGIN.pop(code, None)
    resp = web.json_response({"status": "ok"}, headers=_NOSTORE)
    secure = request.headers.get("X-Forwarded-Proto", "").lower() == "https" or request.secure
    days = _SESS_DAYS_STAFF if await _login_is_staff(ent["uid"]) else _SESS_DAYS
    resp.set_cookie(_SESS_COOKIE, _sess_make(ent["uid"], ent["name"], days), max_age=days * 86400,
                    httponly=True, samesite="Lax", secure=secure, path="/")
    return resp

async def handle_logout(request):
    resp = web.json_response({"ok": True}, headers=_NOSTORE)
    resp.del_cookie(_SESS_COOKIE, path="/")
    return resp

async def _cabinet_data(uid: int) -> dict:
    """Только данные самого человека: статусы обращений без текста, заявки, подписка, рефералы, Предссылки, оплаты."""
    now = time.time()
    c = _CAB_CACHE.get(uid)
    if c and now - c[0] < 10:
        return c[1]
    data = {}
    try:
        rows = await _db_all(
            "SELECT t.ticket_id, t.category, t.status, t.created_at, r.score FROM tickets t "
            "LEFT JOIN ratings r ON r.ticket_id = t.ticket_id WHERE t.user_id = %s ORDER BY t.ticket_id DESC LIMIT 15", (uid,)
        )
        data["tickets"] = [{"id": r[0], "category": r[1], "status": r[2], "created": int(r[3].timestamp()) if r[3] else 0, "rating": r[4]} for r in rows]
    except Exception as e:
        logging.warning(f"/api/me: обращения: {e}")
        data["tickets"] = []
    try:
        data["apps"] = [r[0] for r in await _db_all("SELECT kind FROM applications_pending WHERE user_id = %s", (uid,))]
    except Exception:
        data["apps"] = []
    try:
        sub = await check_subscription(uid)
        data["subscribed"] = sub if sub in (True, False) else None
    except Exception:
        data["subscribed"] = None
    try:
        ban = await is_banned(uid)
        data["banned"] = bool(ban)
        data["ban_reason"] = str(ban[0])[:200] if ban else ""
    except Exception:
        data["banned"] = False
        data["ban_reason"] = ""
    data["ref"] = None
    data["prelinks"] = {"active": False, "until": ""}
    try:
        pay = await _db_all(
            "SELECT service_title, tariff_label, stars, created_at FROM shop_payments WHERE user_id = %s AND status = 'paid' ORDER BY id DESC LIMIT 5", (uid,)
        )
        data["payments"] = [{"title": str(p[0] or "")[:80], "label": str(p[1] or "")[:60], "stars": int(p[2] or 0), "created": int(p[3].timestamp()) if p[3] else 0} for p in pay]
    except Exception:
        data["payments"] = []
    if len(_CAB_CACHE) > 2000:
        _CAB_CACHE.clear()
    _CAB_CACHE[uid] = (now, data)
    return data

# ---------- статистика команды для личного кабинета ----------
# Роли определяются на сервере по тем же правилам, что и в боте (/mystats, /supptop):
#   хелпер (участник админ-чата) видит свою статистику; публикатор секреток или главный админ видит статистику публикаций;
#   главный админ видит ещё полную статистику проекта и общий рейтинг команды.
_NAME_CACHE: Dict[int, tuple] = {}
_RANK_CACHE = {"t": 0.0, "data": []}
_ADMIN_STATS_CACHE = {"t": 0.0, "data": None}
_STAFF_SITE_CACHE: Dict[int, tuple] = {}

def _rater_filter() -> str:
    """Оценки считаются только от обычных игроков: свои оценки стафф не накручивает (как и в боте)."""
    owner = int(OWNER_ID or 0)
    return (f"r.user_id != {owner} AND r.user_id NOT IN (SELECT admin_id FROM main_admins) "
            "AND r.user_id NOT IN (SELECT admin_id FROM admin_agents)")

async def _plain_name(uid: int) -> str:
    c = _NAME_CACHE.get(uid)
    if c and time.time() - c[1] < 3600:
        return c[0]
    name = f"ID {uid}"
    try:
        ci = await asyncio.wait_for(bot.get_chat(uid), 4)
        if ci.username:
            name = "@" + ci.username
        elif ci.full_name:
            name = ci.full_name
    except Exception:
        pass
    name = name[:40]
    if len(_NAME_CACHE) > 2000:
        _NAME_CACHE.clear()
    _NAME_CACHE[uid] = (name, time.time())
    return name

async def _support_ranking() -> list:
    """[(admin_id, закрыто, средняя оценка, номер агента, оценок)] от лучшего к худшему, только те, кто ещё в админ-чате. Кэш 60 с."""
    now = time.time()
    if _RANK_CACHE["data"] and now - _RANK_CACHE["t"] < 60:
        return _RANK_CACHE["data"]
    ok = _rater_filter()
    rows = await _db_all(
        "SELECT t.admin_id, COUNT(t.ticket_id), COALESCE(AVG(CASE WHEN " + ok + " THEN r.score END), 0), a.agent_number, "
        "COUNT(CASE WHEN " + ok + " THEN r.score END) "
        "FROM tickets t LEFT JOIN ratings r ON r.ticket_id = t.ticket_id LEFT JOIN admin_agents a ON a.admin_id = t.admin_id "
        "WHERE t.admin_id IS NOT NULL AND t.status = 'closed' GROUP BY t.admin_id, a.agent_number "
        "ORDER BY 3 DESC, 2 DESC, t.admin_id"
    )
    rows = await filter_in_admin_chat(rows)
    data = [(int(r[0]), int(r[1]), round(float(r[2]), 2), (int(r[3]) if r[3] else None), int(r[4])) for r in rows]
    _RANK_CACHE.update(t=now, data=data)
    return data

async def _site_helper_stats(uid: int) -> dict:
    ok = _rater_filter()
    cl = await _db_one(
        "SELECT COUNT(*), COUNT(*) FILTER (WHERE updated_at >= CURRENT_TIMESTAMP - INTERVAL '7 days'), "
        "COUNT(*) FILTER (WHERE updated_at >= CURRENT_TIMESTAMP - INTERVAL '30 days') "
        "FROM tickets WHERE admin_id = %s AND status = 'closed'", (uid,))
    act = await _db_one("SELECT COUNT(*) FROM tickets WHERE admin_id = %s AND status = 'active'", (uid,))
    rt = await _db_one("SELECT COALESCE(AVG(r.score), 0), COUNT(*) FROM ratings r WHERE r.admin_id = %s AND " + ok, (uid,))
    dist = dict(await _db_all("SELECT r.score, COUNT(*) FROM ratings r WHERE r.admin_id = %s AND " + ok + " GROUP BY r.score", (uid,)))
    revs = await _db_all(
        "SELECT r.ticket_id, r.score, r.review, COALESCE(EXTRACT(EPOCH FROM r.review_at), 0) FROM ratings r "
        "WHERE r.admin_id = %s AND r.review IS NOT NULL AND r.review <> '' AND " + ok + " ORDER BY r.review_at DESC NULLS LAST LIMIT 5", (uid,))
    ag = await _db_one("SELECT agent_number FROM admin_agents WHERE admin_id = %s", (uid,))
    agent = 1 if (OWNER_ID and uid == OWNER_ID) else (int(ag[0]) if ag and ag[0] else None)
    ranking = await _support_ranking()
    rank, of = None, len(ranking)
    for i, r in enumerate(ranking, 1):
        if r[0] == uid:
            rank = i
            break
    return {
        "agent": agent,
        "closed": int(cl[0]), "closed7": int(cl[1]), "closed30": int(cl[2]),
        "active": int(act[0]) if act else 0,
        "avg": round(float(rt[0]), 2), "rated": int(rt[1]),
        "dist": {str(k): int(dist.get(k, 0)) for k in (5, 4, 3, 2, 1)},
        "rank": rank, "of": of,
        "reviews": [{"ticket": int(x[0]), "score": int(x[1]), "text": str(x[2])[:300], "at": int(x[3])} for x in revs],
    }

async def _site_admin_stats() -> dict:
    """Полная статистика проекта для главных админов. Кэш 60 с (общий для всех админов)."""
    now = time.time()
    if _ADMIN_STATS_CACHE["data"] is not None:
        if now - _ADMIN_STATS_CACHE["t"] < 60:
            return _ADMIN_STATS_CACHE["data"]
        if now - _ADMIN_STATS_CACHE["t"] < 1800:
            # данные чуть устарели: отдаём сразу, а свежие досчитываем в фоне (страница не ждёт)
            if not _ADMIN_STATS_CACHE.get("busy"):
                _ADMIN_STATS_CACHE["busy"] = True
                async def _refresh():
                    try:
                        await _site_admin_stats_compute()
                    except Exception as e:
                        logging.warning(f"Статистика админки: фоновое обновление не удалось: {e}")
                    finally:
                        _ADMIN_STATS_CACHE["busy"] = False
                spawn(_refresh())
            return _ADMIN_STATS_CACHE["data"]
    return await _site_admin_stats_compute()

async def _site_admin_stats_compute() -> dict:
    ok = _rater_filter()
    out = {}
    total, closed, rejected, avg = await get_tickets_stats()
    out["tickets"] = {"total": int(total), "closed": int(closed), "rejected": int(rejected), "avg": float(avg)}
    out["users"] = int(await get_all_users_count())
    st = dict(await _db_all("SELECT status, COUNT(*) FROM tickets GROUP BY status"))
    out["tickets"]["pending"] = int(st.get("pending", 0))
    out["tickets"]["active"] = int(st.get("active", 0))
    old = await _db_one("SELECT COALESCE(EXTRACT(EPOCH FROM (CURRENT_TIMESTAMP - MIN(created_at))) / 3600, 0) FROM tickets WHERE status = 'pending'")
    out["tickets"]["oldest_wait_h"] = int(float(old[0])) if old else 0
    out["categories"] = {str(k): int(v) for k, v in await _db_all("SELECT category, COUNT(*) FROM tickets GROUP BY category")}
    new_by = dict(await _db_all(
        "SELECT TO_CHAR((created_at AT TIME ZONE 'Europe/Moscow')::date, 'YYYY-MM-DD'), COUNT(*) FROM tickets "
        "WHERE created_at >= CURRENT_TIMESTAMP - INTERVAL '16 days' GROUP BY 1"))
    done_by = dict(await _db_all(
        "SELECT TO_CHAR((updated_at AT TIME ZONE 'Europe/Moscow')::date, 'YYYY-MM-DD'), COUNT(*) FROM tickets "
        "WHERE status = 'closed' AND updated_at >= CURRENT_TIMESTAMP - INTERVAL '16 days' GROUP BY 1"))
    days = []
    for i in range(13, -1, -1):
        d = (datetime.now(MSK_TZ) - timedelta(days=i)).strftime("%Y-%m-%d")
        days.append({"d": d, "new": int(new_by.get(d, 0)), "closed": int(done_by.get(d, 0))})
    out["days"] = days
    dist = dict(await _db_all("SELECT r.score, COUNT(*) FROM ratings r WHERE " + ok + " GROUP BY r.score"))
    out["dist"] = {str(k): int(dist.get(k, 0)) for k in (5, 4, 3, 2, 1)}
    team = []
    for aid, cnt, avg_sc, agent, rated in await _support_ranking():
        team.append({"id": aid, "name": await _plain_name(aid), "agent": agent, "closed": cnt, "avg": avg_sc, "rated": rated})
    out["team"] = team
    pay = {}
    for key, interval in (("week", "7 days"), ("month", "30 days")):
        try:
            r = await _db_one("SELECT COUNT(*), COALESCE(SUM(stars), 0) FROM shop_payments WHERE status = 'paid' "
                              f"AND created_at >= CURRENT_TIMESTAMP - INTERVAL '{interval}'")
            pay[key] = {"count": int(r[0]), "stars": int(r[1])}
        except Exception as e:
            logging.warning(f"Кабинет: оплаты: {e}")
            pay[key] = {"count": 0, "stars": 0}
    out["payments"] = pay
    try:
        out["apps"] = {str(k): int(v) for k, v in await _db_all("SELECT kind, COUNT(*) FROM applications_pending GROUP BY kind")}
    except Exception:
        out["apps"] = {}
    try:
        titles = _faq_items()
        rows = await _db_all(
            "SELECT q, COUNT(*) FILTER (WHERE v = 1), COUNT(*) FILTER (WHERE v = -1) FROM faq_votes GROUP BY q")
        faq = [{"q": q, "title": titles.get(q, q), "yes": int(y), "no": int(n)} for q, y, n in rows if q in titles]
        faq.sort(key=lambda x: (-x["no"], x["yes"], x["q"]))
        out["faq"] = faq[:12]
    except Exception as e:
        logging.warning(f"Кабинет: статистика FAQ: {e}")
        out["faq"] = []
    out["recruit_subs"] = {k: await recruit_sub_count(k) for k in RECRUIT_KINDS}
    _ADMIN_STATS_CACHE.update(t=time.time(), data=out)
    return out

async def _site_staff(uid: int):
    """Блок «для команды»: None, если человек не стафф. Каждая часть независима: сбой одной не ломает остальные."""
    c = _STAFF_SITE_CACHE.get(uid)
    if c and time.time() - c[0] < 30:
        return c[1]
    is_main = await is_main_admin(uid)
    is_helper = is_main or await _is_staff_cached(uid)
    res = None
    if is_helper or is_main:
        res = {"roles": [], "helper": None, "admin": None}
        if is_helper:
            res["roles"].append("helper")
            try:
                res["helper"] = await _site_helper_stats(uid)
            except Exception as e:
                logging.warning(f"/api/me: статистика хелпера {uid}: {e}")
        if is_main:
            res["roles"].append("admin")
            try:
                res["admin"] = await _site_admin_stats()
            except Exception as e:
                logging.warning(f"/api/me: статистика админа {uid}: {e}")
    if len(_STAFF_SITE_CACHE) > 500:
        _STAFF_SITE_CACHE.clear()
    _STAFF_SITE_CACHE[uid] = (time.time(), res)
    return res

async def handle_api_me(request):
    sess = _sess_from_request(request)
    if not sess:
        return web.json_response({"error": "auth"}, status=401, headers=_NOSTORE)
    data = dict(await _cabinet_data(sess["uid"]))
    data["user"] = {"id": sess["uid"], "name": sess["name"]}
    try:
        data["staff"] = await _site_staff(sess["uid"])
    except Exception as e:
        logging.warning(f"/api/me: блок для команды: {e}")
        data["staff"] = None
    return web.json_response(data, headers=_NOSTORE)

# ---------- голосование «ответ помог?» на странице /faq ----------
_FAQ_RATE: Dict[str, list] = {}
_ADMLOG_RATE: Dict[str, list] = {}
_FAQ_CACHE = {"mt": 0.0, "items": {}}
_VOTER_COOKIE = "tos_v"

def _hit(bucket: dict, key: str, limit: int, window: int) -> bool:
    """Простой лимитер: не больше limit обращений за window секунд на ключ."""
    now = time.time()
    lst = [t for t in bucket.get(key, []) if now - t < window]
    if len(lst) >= limit:
        bucket[key] = lst
        return False
    lst.append(now)
    bucket[key] = lst
    if len(bucket) > 5000:
        for k in [k for k, v in bucket.items() if not v or now - v[-1] > window]:
            bucket.pop(k, None)
    return True

def _faq_items() -> dict:
    """{id вопроса: заголовок}: берём из faq.html, поэтому голосовать можно только за существующие вопросы."""
    path = os.path.join(SITE_DIR, "faq.html")
    try:
        mt = os.path.getmtime(path)
    except OSError:
        return {}
    if _FAQ_CACHE["items"] and _FAQ_CACHE["mt"] == mt:
        return _FAQ_CACHE["items"]
    try:
        with open(path, encoding="utf-8") as f:
            txt = f.read()
    except Exception:
        return _FAQ_CACHE["items"]
    items = {}
    for m in re.finditer(r'<details[^>]*\bdata-q="([a-z0-9-]{1,40})"[^>]*>\s*<summary>(.*?)</summary>', txt, re.S):
        items[m.group(1)] = re.sub(r"<[^>]+>", "", html.unescape(m.group(2))).strip()[:120]
    _FAQ_CACHE.update(mt=mt, items=items)
    return items

def _voter_token(request) -> str:
    v = request.cookies.get(_VOTER_COOKIE, "")
    return v if re.fullmatch(r"[0-9a-f]{32}", v or "") else ""

def _voter_key(tok: str) -> str:
    return hashlib.sha256((tok + "|faq").encode()).hexdigest()[:32]

async def handle_faq_vote(request):
    if not _hit(_FAQ_RATE, "ip:" + _client_ip(request), 120, 600):
        return web.json_response({"error": "rate"}, status=429, headers=_NOSTORE)
    try:
        body = await request.json()
        q = str(body.get("q", ""))[:40]
        v = int(body.get("v"))
    except Exception:
        return web.json_response({"error": "bad"}, status=400, headers=_NOSTORE)
    if q not in _faq_items() or v not in (-1, 0, 1):
        return web.json_response({"error": "bad"}, status=400, headers=_NOSTORE)
    tok = _voter_token(request)
    fresh = not tok
    if fresh:
        tok = secrets.token_hex(16)
    key = _voter_key(tok)
    if not _hit(_FAQ_RATE, "v:" + key, 40, 600):
        return web.json_response({"error": "rate"}, status=429, headers=_NOSTORE)
    try:
        if v == 0:
            await _db_exec("DELETE FROM faq_votes WHERE voter = %s AND q = %s", (key, q))
        else:
            await _db_exec(
                "INSERT INTO faq_votes (voter, q, v) VALUES (%s, %s, %s) "
                "ON CONFLICT (voter, q) DO UPDATE SET v = EXCLUDED.v, ts = CURRENT_TIMESTAMP", (key, q, v))
    except Exception as e:
        logging.warning(f"/api/faq/vote: {e}")
        return web.json_response({"error": "db"}, status=503, headers=_NOSTORE)
    resp = web.json_response({"ok": True, "v": v}, headers=_NOSTORE)
    if fresh:
        secure = request.headers.get("X-Forwarded-Proto", "").lower() == "https" or request.secure
        resp.set_cookie(_VOTER_COOKIE, tok, max_age=365 * 86400, httponly=True, samesite="Lax", secure=secure, path="/")
    return resp

async def handle_faq_votes(request):
    """Только свои голоса этого браузера. Чужие и общие счётчики публично не отдаются."""
    tok = _voter_token(request)
    mine = {}
    if tok:
        try:
            rows = await _db_all("SELECT q, v FROM faq_votes WHERE voter = %s", (_voter_key(tok),))
            known = _faq_items()
            mine = {str(q): int(v) for q, v in rows if q in known}
        except Exception as e:
            logging.warning(f"/api/faq/votes: {e}")
    return web.json_response({"mine": mine}, headers=_NOSTORE)

# ---------- журнал действий команды: только для главных админов ----------
# ----------------------------------------------------------------------
# АДМИНКА НА САЙТЕ (/admin): только главные админы. Права проверяются при КАЖДОМ запросе.
# ----------------------------------------------------------------------
_ADM_RATE: Dict[str, list] = {}
_ADM_WRITE_RATE: Dict[str, list] = {}

def _jerr(code: int, err: str, **extra):
    return web.json_response({"error": err, **extra}, status=code, headers=_NOSTORE)

async def _adm_auth(request, write: bool = False):
    """Возвращает (uid, None) или (None, готовый ответ с ошибкой)."""
    sess = _sess_from_request(request)
    if not sess:
        return None, _jerr(401, "auth")
    if not await is_main_admin(sess["uid"]):
        return None, _jerr(403, "forbidden")
    if not _hit(_ADM_RATE, str(sess["uid"]), 240, 60):
        return None, _jerr(429, "rate")
    if write:
        # защита от чужих сайтов: такой заголовок браузер не отправит на чужой домен без нашего разрешения
        if request.headers.get("X-Requested-With") != "tos":
            return None, _jerr(403, "csrf")
        if not _hit(_ADM_WRITE_RATE, str(sess["uid"]), 30, 60):
            return None, _jerr(429, "rate")
    return sess["uid"], None

def _plain_card(t) -> str:
    return html.unescape(re.sub(r"<[^>]+>", "", t or "")).strip()

_CAT_NAMES = {"complaint": "Жалоба", "appeal": "Обжалование", "question": "Вопрос", "friends": "Друзья", "general": "Заявка"}

async def handle_adm_overview(request):
    uid, err = await _adm_auth(request)
    if err: return err
    out = dict(await _site_admin_stats())
    out["flags"] = {
        "maintenance": bool(MAINTENANCE_ON),
        "recruit": {k: (await get_setting(v[0], "false")) == "true" for k, v in RECRUIT_KINDS.items()},
        "event": await current_event(),
    }
    out["me"] = {"id": uid, "owner": bool(OWNER_ID and uid == OWNER_ID)}
    return web.json_response(out, headers=_NOSTORE)

async def handle_adm_tickets(request):
    uid, err = await _adm_auth(request)
    if err: return err
    q = request.query
    where, params = [], []
    st = q.get("status", "")
    if st in ("pending", "active", "closed", "rejected"):
        where.append("t.status = %s"); params.append(st)
    elif st == "open":
        where.append("t.status IN ('pending','active')")
    cat = q.get("cat", "")
    if cat in _CAT_NAMES:
        where.append("t.category = %s"); params.append(cat)
    adm = q.get("admin", "")
    if adm.isdigit():
        where.append("(t.admin_id = %s OR EXISTS (SELECT 1 FROM ticket_messages x WHERE x.ticket_id = t.ticket_id "
                     "AND x.sender = 'system' AND x.text = 'taken' AND x.sender_id = %s))")
        params += [int(adm), int(adm)]
    before = q.get("before", "")
    if before.isdigit():
        where.append("t.ticket_id < %s"); params.append(int(before))
    term = (q.get("q", "") or "").strip()[:80]
    if term:
        if term.lstrip("№#").isdigit():
            n = int(term.lstrip("№#"))
            where.append("(t.ticket_id = %s OR t.user_id = %s)"); params += [n, n]
        else:
            like = "%" + term.lstrip("@").replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_") + "%"
            where.append("(u.username ILIKE %s OR t.card_text ILIKE %s OR EXISTS (SELECT 1 FROM ticket_messages m WHERE m.ticket_id = t.ticket_id AND m.text ILIKE %s))")
            params += [like, like, like]
    try:
        rows = await _db_all(
            "SELECT t.ticket_id, t.user_id, u.username, t.status, t.category, t.admin_id, a.agent_number, "
            "EXTRACT(EPOCH FROM t.created_at), EXTRACT(EPOCH FROM t.updated_at), r.score, "
            "(SELECT COUNT(*) FROM ticket_messages m WHERE m.ticket_id = t.ticket_id AND m.sender <> 'system'), "
            "(SELECT ARRAY_AGG(m.sender_id ORDER BY m.id) FROM ticket_messages m WHERE m.ticket_id = t.ticket_id AND m.sender = 'system' AND m.text = 'taken') "
            "FROM tickets t LEFT JOIN users u ON u.user_id = t.user_id LEFT JOIN admin_agents a ON a.admin_id = t.admin_id "
            "LEFT JOIN ratings r ON r.ticket_id = t.ticket_id"
            + (" WHERE " + " AND ".join(where) if where else "") + " ORDER BY t.ticket_id DESC LIMIT 31", tuple(params))
    except Exception as e:
        logging.warning(f"/api/admin/tickets: {e}")
        return _jerr(503, "db")
    names = {}
    async def _nm(i):
        if i not in names:
            names[i] = await _plain_name(i)
        return names[i]
    items = []
    for r in rows[:30]:
        chain_ids = [int(x) for x in (r[11] or []) if x]
        if r[5] and (not chain_ids or chain_ids[-1] != int(r[5])):
            chain_ids.append(int(r[5]))      # старые обращения (до журнала) и текущий хелпер
        chain = []
        for cid in chain_ids:
            if not chain or chain[-1]["id"] != cid:
                chain.append({"id": cid, "name": await _nm(cid)})
        items.append({"id": int(r[0]), "user": int(r[1]) if r[1] else None, "uname": r[2] or "", "status": r[3], "cat": _CAT_NAMES.get(r[4], str(r[4] or "")),
                      "admin": int(r[5]) if r[5] else None, "agent": r[6], "created": int(r[7] or 0), "updated": int(r[8] or 0),
                      "score": r[9], "msgs": int(r[10] or 0), "chain": chain[:6]})
    return web.json_response({"items": items, "more": len(rows) > 30}, headers=_NOSTORE)

async def handle_adm_ticket(request):
    uid, err = await _adm_auth(request)
    if err: return err
    tid = request.match_info.get("id", "")
    if not tid.isdigit():
        return _jerr(404, "not_found")
    tid = int(tid)
    t = await _db_one(
        "SELECT t.ticket_id, t.user_id, u.username, t.status, t.category, t.admin_id, a.agent_number, "
        "EXTRACT(EPOCH FROM t.created_at), EXTRACT(EPOCH FROM t.updated_at), t.card_text, t.link_msg_id, t.card_msg_id "
        "FROM tickets t LEFT JOIN users u ON u.user_id = t.user_id LEFT JOIN admin_agents a ON a.admin_id = t.admin_id WHERE t.ticket_id = %s", (tid,))
    if not t:
        return _jerr(404, "not_found")
    rt = await _db_one("SELECT score, review FROM ratings WHERE ticket_id = %s", (tid,))
    msgs = await _db_all(
        "SELECT sender, sender_id, text, media, via, EXTRACT(EPOCH FROM created_at) FROM ticket_messages WHERE ticket_id = %s ORDER BY id LIMIT 500", (tid,))
    targets = await _db_all("SELECT nick FROM complaint_targets WHERE ticket_id = %s ORDER BY id", (tid,))
    names = {}
    for sid in {m[1] for m in msgs if m[0] in ("admin", "system") and m[1]} | ({t[5]} if t[5] else set()):
        names[int(sid)] = await _plain_name(int(sid))
    timeline = []
    for sender, sid, text, media, via, ts in msgs:
        if sender == "system":
            label = {"closed": "Обращение закрыто", "rejected": "Обращение отклонено", "taken": "Взял в работу",
                     "transferred": "Передал обращение другому хелперу"}.get(text, text)
            timeline.append({"kind": "system", "text": label, "at": int(ts), "who": names.get(int(sid), "") if sid else ""})
        else:
            timeline.append({"kind": sender, "text": text or "", "media": media or "", "via": via, "at": int(ts),
                             "who": names.get(int(sid), "") if (sender == "admin" and sid) else ""})
    link = _ticket_url(t[10] or t[11])
    chain_ids = []
    for sender, sid, text, *_ in msgs:
        if sender == "system" and text == "taken" and sid and (not chain_ids or chain_ids[-1] != int(sid)):
            chain_ids.append(int(sid))
    if t[5] and (not chain_ids or chain_ids[-1] != int(t[5])):
        chain_ids.append(int(t[5]))
    chain = []
    for cid in chain_ids[:8]:
        chain.append({"id": cid, "name": names.get(cid) or await _plain_name(cid)})
    out = {
        "chain": chain, "id": int(t[0]), "user": int(t[1]) if t[1] else None, "uname": t[2] or "", "status": t[3], "cat": _CAT_NAMES.get(t[4], str(t[4] or "")),
        "admin": int(t[5]) if t[5] else None, "admin_name": names.get(int(t[5]), "") if t[5] else "", "agent": t[6],
        "created": int(t[7] or 0), "updated": int(t[8] or 0), "card": _plain_card(t[9])[:3500], "link": link,
        "score": rt[0] if rt else None, "review": (rt[1] or "") if rt else "",
        "targets": [r[0] for r in targets][:10], "messages": timeline,
        "logged": bool(msgs),
    }
    return web.json_response(out, headers=_NOSTORE)

async def handle_adm_helpers(request):
    uid, err = await _adm_auth(request)
    if err: return err
    days = request.query.get("days", "30")
    cond = ""
    if days.isdigit() and 0 < int(days) <= 365:
        cond = f" AND t.updated_at >= CURRENT_TIMESTAMP - INTERVAL '{int(days)} days'"
    try:
        rows = await _db_all(
            "SELECT t.admin_id, a.agent_number, COUNT(*) FILTER (WHERE t.status = 'closed'), COUNT(*) FILTER (WHERE t.status = 'rejected'), "
            "COUNT(*) FILTER (WHERE t.status = 'active'), AVG(r.score), COUNT(r.score) "
            "FROM tickets t LEFT JOIN admin_agents a ON a.admin_id = t.admin_id LEFT JOIN ratings r ON r.ticket_id = t.ticket_id "
            "WHERE t.admin_id IS NOT NULL" + cond + " GROUP BY t.admin_id, a.agent_number ORDER BY 3 DESC, 1 LIMIT 100")
        fr = dict(await _db_all(
            "SELECT t.admin_id, AVG(EXTRACT(EPOCH FROM (m.ts - t.created_at))) FROM tickets t "
            "JOIN (SELECT ticket_id, MIN(created_at) ts FROM ticket_messages WHERE sender = 'admin' GROUP BY ticket_id) m ON m.ticket_id = t.ticket_id "
            "WHERE t.admin_id IS NOT NULL" + cond + " GROUP BY t.admin_id"))
    except Exception as e:
        logging.warning(f"/api/admin/helpers: {e}")
        return _jerr(503, "db")
    items = []
    for aid, agent, closed, rej, act, avg_sc, rated in rows:
        items.append({"id": int(aid), "name": await _plain_name(int(aid)), "agent": agent, "closed": int(closed), "rejected": int(rej),
                      "active": int(act), "avg": round(float(avg_sc), 2) if avg_sc is not None else None, "rated": int(rated),
                      "first_reply_min": round(float(fr[aid]) / 60, 1) if fr.get(aid) is not None else None})
    return web.json_response({"items": items}, headers=_NOSTORE)

async def _read_json(request) -> dict:
    try:
        d = await request.json()
        return d if isinstance(d, dict) else {}
    except Exception:
        return {}

async def handle_adm_reply(request):
    uid, err = await _adm_auth(request, write=True)
    if err: return err
    tid = request.match_info.get("id", "")
    body = await _read_json(request)
    text = str(body.get("text", "")).strip()
    if not tid.isdigit() or not (1 <= len(text) <= 3500):
        return _jerr(400, "bad_request")
    tid = int(tid)
    info = await get_ticket_info(tid)
    if not info:
        return _jerr(404, "not_found")
    if info[2] != "active":
        return _jerr(409, "not_active")
    agent_no = await get_or_create_agent_number(uid)
    try:
        await bot.send_message(info[0], f"👨‍💻 <b>Ответ поддержки (Агент #{agent_no}):</b>\n\n{html.escape(text)}",
                               parse_mode="HTML", reply_markup=solved_kb(tid))
    except Exception as e:
        logging.warning(f"Админка: не удалось отправить ответ по №{tid}: {e}")
        return _jerr(502, "send_failed", detail=type(e).__name__)
    await touch_ticket(tid, actor="admin")
    await tlog(tid, "admin", uid, text, via="site")
    await alog(uid, "ticket_reply_web", f"№{tid}", text[:200])
    try:   # копия в тему поддержки, чтобы хелперы в группе видели ответ; на неё можно отвечать как на обычное сообщение
        sent = await bot.send_message(ADMIN_CHAT_ID, f"🌐 <b>Ответ с сайта по заявке №{tid}</b> (Агент #{agent_no}):\n\n{html.escape(text)}", parse_mode="HTML")
        await map_message(sent.message_id, info[0], tid)
    except Exception as e:
        logging.info(f"Админка: копия ответа в группу не отправлена: {e}")
    return web.json_response({"ok": True}, headers=_NOSTORE)

async def handle_adm_close(request):
    uid, err = await _adm_auth(request, write=True)
    if err: return err
    tid = request.match_info.get("id", "")
    if not tid.isdigit():
        return _jerr(404, "not_found")
    tid = int(tid)
    info = await get_ticket_info(tid)
    if not info:
        return _jerr(404, "not_found")
    if info[2] != "active":
        return _jerr(409, "not_active")
    agent_no = await get_or_create_agent_number(uid)
    await close_ticket_db(tid, status="closed", admin_id=info[1] or uid)   # заслуга остаётся у хелпера, который вёл обращение
    await alog(uid, "ticket_close", f"№{tid}", "с сайта")
    try:
        await bot.send_message(info[0], f"{ICON_LOCK} Ваша заявка <b>№{tid}</b> закрыта поддержкой.", parse_mode="HTML")
    except Exception:
        pass
    await mark_ticket_card_closed(tid, f"🔒 <b>Заявка №{tid} закрыта</b> главным админом через сайт (Агент #{agent_no}).")
    return web.json_response({"ok": True}, headers=_NOSTORE)

async def handle_adm_recruit(request):
    uid, err = await _adm_auth(request, write=True)
    if err: return err
    body = await _read_json(request)
    kind, op = body.get("kind"), body.get("open")
    if kind not in RECRUIT_KINDS or not isinstance(op, bool):
        return _jerr(400, "bad_request")
    was_open = (await get_setting(RECRUIT_KINDS[kind][0], "false")) == "true"
    await set_setting(RECRUIT_KINDS[kind][0], "true" if op else "false")
    if op and not was_open:
        await recruit_round_bump(kind)
    if op:
        spawn(notify_recruit_open(kind, uid))
    elif was_open:
        spawn(post_recruit_summary(kind))
    await alog(uid, f"recruit_{kind}", "", ("открыт" if op else "закрыт") + " (сайт)")
    _SITE_FLAGS["t"] = 0.0
    return web.json_response({"ok": True}, headers=_NOSTORE)

async def handle_adm_event(request):
    uid, err = await _adm_auth(request, write=True)
    if err: return err
    body = await _read_json(request)
    mode = str(body.get("mode", ""))
    if mode and mode not in EVENTS:
        return _jerr(400, "bad_request")
    await set_setting("event_mode", mode)
    await set_setting("event_until", "0")
    await alog(uid, "event", mode or "off", "без срока (сайт)" if mode else "выключен (сайт)")
    _EVENT_CACHE["t"] = 0.0
    _SITE_FLAGS["t"] = 0.0
    return web.json_response({"ok": True}, headers=_NOSTORE)

async def handle_adm_channel(request):
    uid, err = await _adm_auth(request)
    if err: return err
    d = await channel_analytics(force=request.query.get("force") == "1")
    return web.json_response(d, headers=_NOSTORE)

async def handle_admin_log(request):
    sess = _sess_from_request(request)
    if not sess:
        return web.json_response({"error": "auth"}, status=401, headers=_NOSTORE)
    if not await is_main_admin(sess["uid"]):          # права проверяем при каждом запросе, не по кэшу
        return web.json_response({"error": "forbidden"}, status=403, headers=_NOSTORE)
    if not _hit(_ADMLOG_RATE, str(sess["uid"]), 60, 60):
        return web.json_response({"error": "rate"}, status=429, headers=_NOSTORE)
    group = request.query.get("g", "")
    try:
        before = max(0, int(request.query.get("before", "0") or 0))
    except ValueError:
        before = 0
    where, params = [], []
    if group in ("tickets", "people", "settings", "system"):
        acts = [a for a, (_, g) in ALOG_INFO.items() if g == group]
        where.append("action IN (" + ",".join(["%s"] * len(acts)) + ")")
        params += acts
    if before:
        where.append("id < %s")
        params.append(before)
    sql = ("SELECT id, EXTRACT(EPOCH FROM ts), actor_id, action, target, details FROM admin_log"
           + (" WHERE " + " AND ".join(where) if where else "") + " ORDER BY id DESC LIMIT 41")
    try:
        rows = await _db_all(sql, tuple(params))
    except Exception as e:
        logging.warning(f"/api/admin/log: {e}")
        return web.json_response({"error": "db"}, status=503, headers=_NOSTORE)
    more = len(rows) > 40
    items = []
    for rid, ts, actor, action, target, details in rows[:40]:
        label, grp = ALOG_INFO.get(action, (action, "other"))
        items.append({
            "id": int(rid), "at": int(ts),
            "who": (await _plain_name(int(actor))) if actor else "Система",
            "action": label, "group": grp,
            "target": str(target or "")[:60], "details": str(details or "")[:300],
        })
    return web.json_response({"items": items, "more": more}, headers=_NOSTORE)

async def handle_api_status(request):
    """Публичный статус для сайта. Только безопасные данные, без личной информации."""
    payload = {
        "ok": True,
        "bot": "up",
        "health": "ok" if _health["bad_since"] is None else "degraded",
        "time": int(time.time()),
    }
    payload.update(await _site_flags())
    return web.json_response(payload, headers={"Cache-Control": "no-store"})

async def handle_health(request):
    """Для внешнего монитора (UptimeRobot и т.п.): 200, пока всё хорошо, 503 при затяжном сбое."""
    now = time.time()
    if _health["bad_since"] is not None and now - _health["bad_since"] >= 120:
        return web.Response(status=503, text=f"unhealthy: {_health['reason']}")
    # сторож перестал отмечаться (зависла основная петля) — тоже сбой; первые 3 минуты после запуска не считаем
    last = _health.get("last_check")
    if now - _PROC_START > 180 and (last is None or now - last > 300):
        return web.Response(status=503, text="unhealthy: сторож здоровья не отвечает")
    return web.Response(text="ok")

async def web_server():
    app = web.Application()
    app.router.add_get("/", handle_ping)
    app.router.add_get("/health", handle_health)
    app.router.add_get("/api/status", handle_api_status)
    app.router.add_get("/api/shop", handle_api_shop)
    app.router.add_get("/api/me", handle_api_me)
    app.router.add_post("/api/faq/vote", handle_faq_vote)
    app.router.add_get("/api/faq/votes", handle_faq_votes)
    app.router.add_get("/api/admin/log", handle_admin_log)
    app.router.add_get("/api/admin/overview", handle_adm_overview)
    app.router.add_get("/api/admin/tickets", handle_adm_tickets)
    app.router.add_get("/api/admin/ticket/{id}", handle_adm_ticket)
    app.router.add_get("/api/admin/helpers", handle_adm_helpers)
    app.router.add_get("/api/admin/channel", handle_adm_channel)
    app.router.add_post("/api/admin/ticket/{id}/reply", handle_adm_reply)
    app.router.add_post("/api/admin/ticket/{id}/close", handle_adm_close)
    app.router.add_post("/api/admin/recruit", handle_adm_recruit)
    app.router.add_post("/api/admin/event", handle_adm_event)
    app.router.add_post("/api/login/start", handle_login_start)
    app.router.add_post("/api/login/check", handle_login_check)
    app.router.add_post("/api/logout", handle_logout)
    app.router.add_get("/{name}", handle_page)   # ставим последним: /health и /api/status имеют приоритет
    runner = web.AppRunner(app)
    await runner.setup()
    port = int(os.getenv("PORT", 3000))
    site = web.TCPSite(runner, "0.0.0.0", port)
    await site.start()
    logging.info(f"Health-check сервер запущен на порту {port}")

# Общий обработчик личных сообщений регистрируем ПОСЛЕДНИМ: aiogram берёт первый подходящий обработчик,
# и если он стоит раньше команд (/monitor, /theme, /tohwatch), те никогда не срабатывают.
router.message.register(user_private_message, F.chat.type == "private")

async def main():
    global MAINTENANCE_ON
    # по умолчанию у asyncio всего cpu+4 потока (на 2 ядрах их 6): запросы к БД стояли в очереди друг за другом.
    # Пул соединений на 20, поэтому потоков столько же.
    asyncio.get_running_loop().set_default_executor(ThreadPoolExecutor(max_workers=20, thread_name_prefix="bot"))
    MAINTENANCE_ON = (await get_setting("maintenance_mode", "false")) == "true"
    await _ref_cfg_load()
    if MAINTENANCE_ON:
        logging.warning("Бот запущен в режиме ТЕХНИЧЕСКОГО ПЕРЕРЫВА (включён ранее).")
    try:
        import punish
        punish.setup(dp, bot, is_main_admin, resolve_username)
        logging.info("Ручные наказания (бан/мут) подключены.")
        _su("Бан и мут командами", True)
    except Exception as e:
        logging.error(f"Ручные наказания не подключены: {e}")
        _su("Бан и мут командами", False, e)
    try:
        import antiraid
        antiraid.setup(dp, bot, get_db, is_main_admin, ADMIN_CHAT_ID, build_admin_hidden_pings, lambda: userbot)
        await antiraid.init_tables()
        logging.info("Антирейд подключён.")
        _su("Антирейд", True)
    except Exception as e:
        logging.error(f"Антирейд не подключён: {e}")
        _su("Антирейд", False, e)
    await web_server()
    await setup_bot_commands(bot)
    await load_emoji_pack_setting()
    asyncio.create_task(emoji_pack_autosync())
    
    if userbot:
        try:
            await userbot.connect()
            if not await userbot.is_user_authorized():
                logging.error("Юзербот не авторизован: сессия недействительна. Создайте новую USER_SESSION_STRING. Публикации через юзербота отключены.")
                _su("Юзербот", False, "сессия недействительна, нужна новая USER_SESSION_STRING")
            else:
                me = await userbot.get_me()
                _un = telethon_primary_username(me)
                logging.info(f"Premium-юзербот успешно запущен под аккаунтом: {me.first_name} (@{_un})")
                _su("Юзербот", True, (f"@{_un}" if _un else f"{me.first_name or 'без имени'}, без @username") + f" (ID {me.id})")
        except Exception as e:
            logging.error(f"Не удалось запустить юзербота: {e}")
            _su("Юзербот", False, e)
            
    spawn(_supervised(reminder_worker))
    spawn(_supervised(userbot_watchdog_worker))
    spawn(_supervised(promo_hold_worker))
    spawn(_supervised(health_watchdog_worker))
    spawn(_supervised(channel_stats_worker))
    spawn(_supervised(night_worker))
    spawn(_supervised(userbot_keepalive_worker))
    for _try in range(1, 7):   # Telegram может на минуту отдать Bad Gateway: ждём и повторяем
        try:
            me_bot = await bot.get_me()
            await bot.delete_webhook(drop_pending_updates=False)   # вебхук мешал бы polling
            logging.info(f"Бот @{me_bot.username} проверен, начинаю получать сообщения.")
            break
        except Exception as e:
            logging.error(f"НЕ УДАЛОСЬ связаться с Telegram Bot API (попытка {_try}/6; проверьте BOT_TOKEN/сеть): {e}")
            if "Unauthorized" in str(e):
                break
            await asyncio.sleep(min(5 * _try, 20))
    logging.info("Бот успешно запущен и готов к работе!")
    spawn(_startup_report())
    
    try:
        _fails = 0
        while True:
            _t0 = time.monotonic()
            try:
                # сессию бота не закрываем между попытками: сбой Telegram не должен ронять весь процесс
                await dp.start_polling(bot, close_bot_session=False)
                break   # штатная остановка
            except (KeyboardInterrupt, SystemExit, asyncio.CancelledError):
                raise
            except Exception as e:
                _fails = 1 if time.monotonic() - _t0 > 120 else _fails + 1
                _wait = min(5 * _fails, 60)
                logging.error(f"Polling прервался ({type(e).__name__}: {e}). Перезапуск через {_wait} с.")
                await asyncio.sleep(_wait)
    finally:
        if userbot and userbot.is_connected():
            await userbot.disconnect()
        try:
            await bot.session.close()
        except Exception:
            pass

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except (KeyboardInterrupt, SystemExit):
        logging.info("Бот остановлен.")
    finally:
        if not db_pool.closed:
            db_pool.closeall()
