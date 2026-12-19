"""Recruitment question editor and versioned PostgreSQL publication."""
import html
import json
import re
import time
from datetime import datetime
from copy import deepcopy
from uuid import uuid4

from aiogram.fsm.state import State, StatesGroup
from aiogram.types import InlineKeyboardButton, InlineKeyboardMarkup

from database import _db_one
from safe_logging import event

TYPES = {
    "text": "Текст", "number": "Число", "yesno": "Да / Нет",
    "choice": "Один вариант", "multi": "Несколько вариантов",
    "photos": "Фото", "video": "Видео", "voice": "Голосовое",
    "document": "Файл", "link": "Ссылка", "roblox": "Ник Roblox",
}
CONFIG = {
    "number": "Пришлите минимум и максимум через пробел, например 12 99. Допустимы целые числа от 0 до 999999999.",
    "yesno": "Пришлите уточняющий вопрос для ответа «Да» или знак − без уточнения.",
    "choice": "Пришлите от 2 до 10 вариантов, каждый с новой строки. До 50 символов на вариант.",
    "photos": "Сколько фото нужно как минимум? Введите число от 1 до 10.",
    "video": "Введите минимальную длительность каждого видео в секундах, от 1 до 3600.",
}
CONFIG["multi"] = CONFIG["choice"]
LIMIT = 30


class QuestionEditor(StatesGroup):
    editing = State()


def token():
    return uuid4().hex[:10]


def type_of(step):
    if step.get("roblox"):
        return "roblox"
    if step.get("digits"):
        return "number"
    return step["type"]


def change_type(step, typ):
    new = {k: step[k] for k in ("key", "prompt", "label", "skip") if k in step}
    new["type"] = "text" if typ in ("number", "roblox") else typ
    if typ == "number":
        new.update(digits=True, low=1, high=999)
    if typ == "roblox":
        new["roblox"] = True
    return new


def configure(step, value):
    typ = type_of(step)
    if typ in ("choice", "multi"):
        opts = [o.strip() for o in value.splitlines() if o.strip()]
        if not (2 <= len(opts) <= 10 and all(len(o) <= 50 for o in opts)
                and len(set(o.casefold() for o in opts)) == len(opts)):
            raise ValueError("Нужны 2–10 разных вариантов до 50 символов, каждый с новой строки.")
        step["options"] = opts
    elif typ == "yesno":
        if len(value) > 500:
            raise ValueError("Максимум 500 символов.")
        step["follow"] = "" if value in ("-", "−", "—") else value
    elif typ == "number":
        if not re.fullmatch(r"[0-9]{1,9}\s+[0-9]{1,9}", value):
            raise ValueError(CONFIG[typ])
        lo, hi = map(int, value.split())
        if lo > hi:
            raise ValueError("Минимум больше максимума. Введите диапазон ещё раз.")
        step.update(low=lo, high=hi)
    elif typ in ("photos", "video"):
        if not re.fullmatch(r"[0-9]{1,4}", value) or not 1 <= int(value) <= (10 if typ == "photos" else 3600):
            raise ValueError(CONFIG[typ])
        step["min" if typ == "photos" else "min_seconds"] = int(value)
        step.pop("optional", None)
        step.pop("suggested_seconds", None)


def hint(step):
    typ = type_of(step)
    if typ == "number":
        return f"Целое число от {step.get('low', 1)} до {step.get('high', 999)}."
    if typ == "photos":
        return ("Можно ответить текстом или прислать фото." if step.get("optional") else
                f"Фото от {step.get('min', 1)} до 10.") + " После загрузки нажмите «Готово»."
    if typ == "video":
        return f"До 5 видео, каждое от {step.get('min_seconds', 1)} сек. Затем нажмите «Готово»."
    return {"multi": "Отметьте один или несколько вариантов и нажмите «Готово».",
            "choice": "Выберите один вариант.", "voice": "Пришлите голосовое сообщение.",
            "document": "Пришлите один файл как документ.", "link": "Пришлите ссылку http или https.",
            "roblox": "Укажите основной ник Roblox."}.get(typ, "")


def question(form, idx):
    step = form["steps"][idx]
    text = f"<b>Вопрос {idx+1} из {len(form['steps'])}</b>\n{html.escape(step['prompt'])}"
    if idx == 0 and form.get("intro"):
        text = form["intro"] + "\n\n" + text
    tip = hint(step)
    if step.get("suggested_seconds"):
        tip = f"До 5 видео. Желательно от {step['suggested_seconds']} сек. После загрузки нажмите «Готово»."
    if tip:
        text += "\n\n<i>" + tip + "</i>"
    return text


def preview(form, i):
    steps = form["steps"]
    q = steps[i]
    text = question(form, i)
    choices = q.get("options") or (["Да", "Нет"] if q["type"] == "yesno" else [])
    if choices:
        text += "\n\n" + html.escape(" • ".join(choices))
    if q.get("follow"):
        text += "\nЕсли да → " + html.escape(q["follow"])
    if q.get("skip"):
        text += "\nМожно пропустить."
    return text


async def load(kind, defaults):
    row = await _db_one("SELECT value FROM settings WHERE key=%s", ("recruit_form_" + kind,))
    form = deepcopy(defaults[kind])
    if row:
        form.update(json.loads(row[0]))
        form.pop("history", None)
        form.pop("hidden", None)
    return form, row[0] if row else None


async def publish(kind, form, previous, initial=None):
    steps = form["steps"]
    if not 1 <= len(steps) <= LIMIT:
        raise ValueError("Нужно от 1 до 30 вопросов.")
    if sum(bool(q.get("roblox")) for q in steps) > 1:
        raise ValueError("В одной анкете можно проверять только один ник Roblox.")
    if len({q["key"] for q in steps}) != len(steps):
        raise ValueError("Повторяется идентификатор вопроса.")
    key = "recruit_form_" + kind
    prior = json.loads(previous) if previous else deepcopy(initial or {})
    history = prior.pop("history", [])
    if prior.get("steps") and not prior.get("hidden"):
        history.insert(0, {k:prior[k] for k in ("steps","intro","version","published") if k in prior})
    value = json.dumps(dict(steps=steps, intro=form.get("intro", ""), version=token(),
                            published=int(time.time()), history=history[:10]), ensure_ascii=False)
    if previous is None:
        result = await _db_one("INSERT INTO settings(key,value) VALUES (%s,%s) ON CONFLICT DO NOTHING RETURNING key",
                               (key, value))
    else:
        result = await _db_one("UPDATE settings SET value=%s WHERE key=%s AND value=%s RETURNING key",
                               (value, key, previous))
    if result:
        event("form_saved", role=kind)
    return bool(result)


def markup(rows):
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text=label, callback_data=action) for label, action in row] for row in rows
    ])


async def screen(message, state, editing, page="list", *, send=False, note=""):
    nonce = token()
    editing.update(nonce=nonce, page=page)
    form, i = editing["form"], editing["i"]
    steps = form["steps"]
    rows = []

    def b(label, act):
        return label, f"qe:{nonce}:{act}"

    title = f"<b>{html.escape(form['title'])} · Вопросы</b>"
    if page == "list":
        text = "Выберите вопрос, чтобы изменить его. Публикация обновит только новые анкеты."
        if editing["dirty"]:
            text += "\n\n🟠 Есть неопубликованные изменения. Они сохраняются до выхода или перезапуска."
        if form.get("hidden"):
            text += "\nПосле публикации анкету можно будет открыть для кандидатов."
        rows = [[b(f"{j+1}. {q['label'][:34]} · {TYPES[type_of(q)]}", f"item{j}")] for j, q in enumerate(steps)]
        if len(steps) < LIMIT:
            rows.append([b("➕ Добавить вопрос", "add")])
        rows += [[b("Вступление", "intro"), b("👁 Предпросмотр", "preview0")],
                 [b("✅ Опубликовать", "save")], [b("Назад к наборам", "exit")]]
    elif page == "types":
        text = "Как кандидат должен ответить?"
        opts = [b(label, "type_" + typ) for typ, label in TYPES.items()]
        rows = [opts[j:j+2] for j in range(0, len(opts), 2)]
    elif page == "item":
        q = steps[i]
        text = (f"<b>{i+1}. {html.escape(q['label'])}</b> · {TYPES[type_of(q)]}\n\n"
                + html.escape(q["prompt"]) + "\n" + hint(q))
        text += "\n" + ("Можно пропустить" if q.get("skip") else "Обязательный вопрос")
        if q.get("options"):
            text += "\n" + html.escape(" / ".join(q["options"]))
        if q.get("follow"):
            text += "\nПри «Да» → " + html.escape(q["follow"])
        rows = [[b("✏️ Текст", "prompt"), b("Подпись в заявке", "label")], [b("Сменить тип", "types")]]
        if type_of(q) in CONFIG:
            rows[-1].append(b("Настроить ответ", "config"))
        rows.append([b("Сделать обязательным" if q.get("skip") else "Разрешить пропуск", "skip")])
        move = []
        if i:
            move.append(b("↑ Выше", "up"))
        if i+1 < len(steps):
            move.append(b("↓ Ниже", "down"))
        if move:
            rows.append(move)
        rows.append([b("👁 Посмотреть", f"preview{i}"), b("🗑 Удалить", "delete")])
    elif page == "preview":
        text = preview(form, i)
        nav = []
        if i:
            nav.append(b("← Предыдущий", f"preview{i-1}"))
        if i+1 < len(steps):
            nav.append(b("Следующий →", f"preview{i+1}"))
        if nav:
            rows.append(nav)
        rows.append([b("Изменить", f"item{i}")])
    elif page in ("delete", "discard", "save"):
        text, label, act = {
            "delete": ("Удалить этот вопрос?", "Удалить", "remove"),
            "discard": ("Выйти без публикации? Изменения будут потеряны.", "Выйти", "leave"),
            "save": ("Опубликовать анкету? Список открытых наборов не изменится.", "Опубликовать", "publish"),
        }[page]
        rows = [[b(label, act)]]
    else:
        text = {"prompt": "Отправьте текст вопроса (до 500 символов).",
                "label": "Как подписать ответ в карточке? До 50 символов.",
                "intro": "Отправьте вступление к анкете (до 800 символов) или знак − для удаления."}.get(page)
        if page in ("prompt", "label") and page in editing["work"]:
            text += "\n\nСейчас — " + html.escape(editing["work"][page])
        if page == "intro" and form.get("intro"):
            text += "\n\n" + form["intro"]
        if page == "config":
            text = CONFIG[type_of(editing["work"])]
    if page != "list":
        rows.append([b("← К вопросам", "list")])
    await state.set_state(QuestionEditor.editing)
    await state.set_data({"editor": editing})
    method = message.answer if send else message.edit_text
    await method(title + "\n\n" + (note + "\n\n" if note else "") + text, reply_markup=markup(rows), parse_mode="HTML")


def finish(d):
    steps, i = d["form"]["steps"], d["i"]
    q = d.pop("work")
    steps[i:i+1] = [q]
    d["dirty"] = True


async def receive(message, state):
    data = await state.get_data()
    d = deepcopy(data["editor"])
    page = d["page"]
    value = (message.text or "").strip()
    if page not in ("prompt", "label", "config", "intro"):
        return await message.answer("Используйте кнопки редактора выше.")
    limit = {"intro": 800, "label": 50, "prompt": 500, "config": 800}[page]
    if not value or len(value) > limit:
        return await message.answer(f"Пришлите текст от 1 до {limit} символов.")
    if page == "intro":
        d["form"]["intro"] = "" if value in ("-", "−", "—") else html.escape(value)
        d["dirty"] = True
        return await screen(message, state, d, send=True)
    q = d["work"]
    if page == "config":
        try:
            configure(q, value)
        except ValueError as exc:
            return await message.answer(str(exc))
    else:
        q[page] = value
        if "label" not in q:
            q["label"] = " ".join(value.split())[:50]
            if type_of(q) in CONFIG:
                return await screen(message, state, d, "config", send=True)
    finish(d)
    await screen(message, state, d, "item", send=True)


async def navigate(call, state, defaults, back):
    _, nonce, action = call.data.split(":", 2)
    if nonce == "open" and action in defaults:
        form, previous = await load(action, defaults)
        d = dict(kind=action, form=form, previous=previous, i=0, dirty=False)
        await call.answer()
        return await screen(call.message, state, d)
    d = deepcopy((await state.get_data()).get("editor"))
    if not d or nonce != d["nonce"]:
        return await call.answer("Это старое меню. Откройте последнее сообщение редактора.", show_alert=True)
    steps, i = d["form"]["steps"], d["i"]
    page = action
    if action == "leave" or (action == "exit" and not d["dirty"]):
        await state.clear()
        return await back(call)
    if action == "exit":
        page = "discard"
    elif action == "list":
        d.pop("work", None)
    elif action == "add":
        d["i"], page = len(steps), "types"
    elif action.startswith("item"):
        d["i"], page = int(action[4:]), "item"
    elif action.startswith("preview") and not steps:
        return await call.answer("Сначала добавьте вопрос.", show_alert=True)
    elif action.startswith("preview"):
        d["i"], page = int(action[7:]), "preview"
    elif action in ("up", "down"):
        j = i + (1 if action == "down" else -1)
        steps[i], steps[j] = steps[j], steps[i]
        d["i"], d["dirty"], page = j, True, "item"
    elif action == "skip":
        steps[i]["skip"] = not steps[i].get("skip")
        d["dirty"], page = True, "item"
    elif action == "remove":
        if len(steps) == 1:
            return await call.answer("Оставьте хотя бы один вопрос.", show_alert=True)
        steps.pop(i)
        d["dirty"], d["i"], page = True, 0, "list"
    elif action in ("label", "prompt", "config"):
        d["work"] = deepcopy(steps[i])
    elif action.startswith("type_"):
        typ = action[5:]
        d["work"] = change_type(steps[i] if i < len(steps) else {"key": "q" + token()}, typ)
        if i == len(steps):
            page = "prompt"
        elif typ in CONFIG:
            page = "config"
        else:
            finish(d)
            page = "item"
    elif action == "publish":
        try:
            ok = await publish(d["kind"], d["form"], d["previous"], defaults[d["kind"]])
        except ValueError as exc:
            return await call.answer(str(exc), show_alert=True)
        if not ok:
            return await call.answer("Анкету уже изменил другой админ. Выйдите и откройте её заново.", show_alert=True)
        await state.clear()
        await call.answer("Анкета опубликована")
        return await call.message.edit_text("✅ Анкета опубликована. Новые кандидаты увидят эти вопросы.",
            reply_markup=markup([[("К наборам", "adm_recruit")]]))
    await call.answer()
    await screen(call.message, state, d, page)

async def versions(call, kind, defaults, action, args, tz):
    _, raw = await load(kind, defaults)
    current = json.loads(raw or "{}")
    history = current.get("history", [])
    prefix = f"pos:version:{kind}:{current.get('version')}:"
    if action == "versions":
        if not history:
            return await call.answer("Пока нет предыдущих версий.", show_alert=True)
        rows = []
        for i, old in enumerate(history):
            date = datetime.fromtimestamp(old["published"], tz).strftime("%d.%m.%y %H:%M") if old.get("published") else "Исходная"
            rows.append([(f"{date} · вопросов {len(old['steps'])}", prefix + str(i))])
        await call.answer()
        return await call.message.edit_text("Предыдущие версии, от новых к старым (МСК)",
            reply_markup=markup(rows + [[("← Назад", "pos:view:"+kind)]]))
    if len(args)!=2 or args[0]!=current.get("version") or not args[1].isdigit() or int(args[1])>=len(history):
        return await call.answer("Список изменился. Откройте версии заново.", show_alert=True)
    old = history[int(args[1])]
    if action == "version":
        labels = "\n".join(f"{n}. {q['label'][:45]}" for n,q in enumerate(old["steps"],1))
        await call.answer()
        return await call.message.edit_text(labels + "\n\nВосстановить для новых анкет? Уже начатые анкеты останутся без изменений.",
            parse_mode=None, reply_markup=markup([[("Восстановить", f"pos:rollback:{kind}:{args[0]}:{args[1]}")],
                                                 [("Отмена", "pos:versions:"+kind)]]))
    ok = await publish(kind, old, raw)
    await call.answer("Вопросы восстановлены." if ok else "Анкета изменилась. Откройте версии заново.", show_alert=True)
    await call.message.edit_text("Версия восстановлена." if ok else "Изменения не сохранены.",
                                 reply_markup=markup([[("К набору", "pos:view:"+kind)]]))
