"""Role definitions for recruitment. Immutable short keys keep existing cards usable."""
import asyncio
import html
import json
import re
import time
from copy import deepcopy
from uuid import uuid4

from aiogram.fsm.state import State, StatesGroup
from database import _db_all, _db_one, get_db
from question_editor import markup

CONFIG = {}
LOCK = asyncio.Lock()
FIELDS = {
    "title": ("Должность", "Название должности, например Монтажёр", 40),
    "button": ("Кнопка", "Текст кнопки кандидата, например 🎬 Стать монтажёром", 54),
    "intro": ("Требования", "Описание и требования перед первым вопросом", 800),
    "yes": ("Принятие", "Сообщение при принятии. Бот сам добавит информацию о входе в группу", 1400),
    "no": ("Отказ", "Сообщение при отказе", 1400),
    "chat": ("Группа", "ID группы команды, например -1001234567890. Боту нужны права администратора", 20),
    "staff": ("Ответственные", "Telegram ID сотрудников через пробел или запятую. Они должны состоять в чате сотрудников", 500),
    "limit": ("Мест", "Лимит принятых за раунд. 0 — без ограничения", 5),
    "attempts": ("Попыток", "Число подач на человека за раунд. 0 — без ограничения", 5),
    "days": ("После отказа", "Пауза после отказа в днях в этом раунде. 0 — без паузы", 4),
}
FLAGS = {"auto": "Закрывать по лимиту", "username": "Требовать @username",
         "notify": "Уведомлять об открытии", "visible": "Показывать закрытый"}
WIZARD = list(FIELDS)[:6]


class RoleEditor(StatesGroup):
    input = State()


def config(k):
    return CONFIG.get(k, {})


def flag(k, key):
    return config(k).get(key, key != "visible")


def archived(k):
    return config(k).get("archived", False)


def register(k, cfg, kinds, forms):
    CONFIG[k] = cfg
    if k not in forms:
        forms[k] = dict(steps=[], intro="", hidden=True)
    forms[k]["title"] = cfg["title"]
    if "intro" in cfg:
        forms[k]["intro"] = html.escape(cfg["intro"])
    kinds[k] = (k + "_recruitment", cfg["button"], "go_" + k)


async def load(kinds, forms):
    rows = await _db_all("SELECT key,value FROM settings WHERE key LIKE %s", ("position:%",))
    for key, raw in rows:
        k = key.split(":", 1)[1]
        if k in kinds or re.fullmatch("r[0-9a-f]{12}", k):
            register(k, json.loads(raw), kinds, forms)


def base(k, kinds, forms):
    return dict(config(k) or {"title": forms[k]["title"], "button": kinds[k][1]})


def persist(k, cfg, form=None):
    with get_db() as conn, conn.cursor() as cur:
        def write(key, value):
            cur.execute("""INSERT INTO settings(key,value) VALUES (%s,%s)
                        ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value""", (key, value))
        if form is not None:
            write("recruit_form_" + k, json.dumps(dict(steps=form["steps"], intro=form.get("intro",""),
                                                       version=uuid4().hex), ensure_ascii=False))
        write("position:" + k, json.dumps(cfg, ensure_ascii=False))


async def store(k, cfg, kinds, forms, form=None):
    await asyncio.to_thread(persist, k, cfg, form)
    register(k, cfg, kinds, forms)


def value(field, raw):
    raw = raw.strip()
    if not raw or len(raw) > FIELDS[field][2]:
        raise ValueError(f"Допустимо от 1 до {FIELDS[field][2]} символов.")
    if field in ("title", "button"):
        return " ".join(raw.split())
    if field == "chat":
        if not re.fullmatch(r"-[1-9][0-9]{2,15}", raw):
            raise ValueError("Нужен отрицательный числовой ID группы.")
        return int(raw)
    if field == "staff":
        ids = re.split(r"[,\s]+", raw)
        if not all(re.fullmatch(r"[1-9][0-9]{0,15}", i) for i in ids):
            raise ValueError("Укажите числовые Telegram ID.")
        return sorted(set(map(int, ids)))
    if field in ("limit", "attempts", "days"):
        if not raw.isascii() or not raw.isdecimal():
            raise ValueError("Введите целое число от нуля.")
        return int(raw)
    return raw


def prompt(field, wizard):
    label, tip, length = FIELDS[field]
    prefix = f"Шаг {WIZARD.index(field)+1}/6 · " if wizard else ""
    hint = "" if field == "title" else "\nОтправьте «-» для значения по умолчанию."
    return f"{prefix}{label}\n\n{tip}. До {length} символов.{hint}"


def settings(k, cfg):
    rows = []
    for a, b in (("title", "button"), ("yes", "no"), ("chat","staff"), ("limit","attempts")):
        rows.append([(FIELDS[f][0], f"pos:{f}:{k}") for f in (a,b)])
    rows.append([("Пауза после отказа", f"pos:days:{k}")])
    rows.extend([("🟢 " + name if flag(k, key) else "⚪ " + name, f"pos:{key}:{k}")]
                for key, name in FLAGS.items())
    rows.append([("← Назад", f"pos:view:{k}")])
    staff = ", ".join(map(str, cfg.get("staff", []))) or "общие"
    text = (f"<b>{html.escape(cfg['title'])}</b> · Настройки\n"
            f"Кнопка: {html.escape(cfg['button'])}\nГруппа: {cfg.get('chat') or 'из настроек хоста'}\n"
            f"Ответственные: {staff}\nМест: {cfg.get('limit') or '∞'} · Попыток: {cfg.get('attempts') or '∞'}\n"
            f"Пауза: {cfg.get('days',0)} дн.\n\nПринятие: {html.escape((cfg.get('yes') or 'стандартное')[:180])}"
            f"\nОтказ: {html.escape((cfg.get('no') or 'стандартное')[:180])}")
    return text, markup(rows)


def copy_config(source, title):
    cfg = deepcopy(config(source))
    cfg.pop("archived", None)
    cfg.update(title=title, button="Набор · " + title)
    return cfg


async def restriction(k, uid, rnd):
    cfg = config(k)
    if not cfg.get("attempts") and not cfg.get("days"):
        return ""
    row = await _db_one("""SELECT COUNT(*), MAX(CASE WHEN result='no' THEN decided_at END)
        FROM app_history WHERE kind=%s AND user_id=%s AND COALESCE(round,0)=%s""", (k, uid, rnd))
    if cfg.get("attempts") and row[0] >= cfg["attempts"]:
        return "Вы использовали все попытки в этом наборе."
    if cfg.get("days") and row[1]:
        left = row[1] + cfg["days"] * 86400 - time.time()
        if left > 0:
            return f"После отказа нужно подождать. Осталось часов: {int(left//3600)+1}."
    return ""
