"""Candidate flow. Each application owns a snapshot of its published questions."""
import asyncio
from drafts import save, has_progress
import html
from safe_logging import event
import re
from urllib.parse import urlsplit

from question_editor import markup, question, token, type_of


def exits(d):
    prefix = f"qa:{d['nonce']}:"
    if d.get("sandbox"):
        return [[("Выйти из теста", prefix+"cancel")]]
    if not has_progress(d):
        return [[("❌ Отменить", prefix+"discard")]]
    return [[("Сохранить и выйти", prefix+"cancel")], [("❌ Отменить без сохранения", prefix+"discard")]]


def keyboard(d):
    step = d["rform"]["steps"][d["ri"]]
    typ = step["type"]

    def b(text, act):
        return text, f"qa:{d['nonce']}:{act}"

    rows = []
    if typ == "yesno" and not d.get("follow"):
        rows.append([b("Да", "yes"), b("Нет", "no")])
    elif typ in ("choice", "multi"):
        for i, value in enumerate(step["options"]):
            rows.append([b(("✓ " if i in d["picked"] else "") + value, str(i))])
        if typ == "multi":
            rows.append([b("✅ Готово", "done")])
    elif typ in ("photos", "video") and d["items"]:
        rows.append([b("✅ Готово", "done")])
    if step.get("skip"):
        rows.append([b("Пропустить", "skip")])
    nav = [b("🔙 Назад", "back")] if d["ri"] or d.get("follow") else []
    if d.get("editing") and not d.get("follow"):
        nav = [b("К проверке", "back")]
    if nav:
        rows.append(nav)
    return markup(rows + exits(d))


async def ask(message, state, d, index):
    d.pop("complete", None)
    d.update(ri=index, nonce=token(), picked=[], items=[], follow=False, comment="")
    await save(state, d)
    await message.answer(question(d["rform"], index), parse_mode="HTML", reply_markup=keyboard(d))


async def accept(message, state, d, answer):
    i = d["ri"]
    step = d["rform"]["steps"][i]
    d["responses"] = {**d["responses"], step["key"]: answer}
    if d.get("editing") or i + 1 == len(d["rform"]["steps"]):
        return await review(message, state, d)
    await ask(message, state, d, i+1)


async def review(message, state, d):
    d.pop("editing", None)
    d.update(complete=True, nonce=token(), items=[], picked=[], follow=False, comment="")
    await save(state, d)
    lines, _, _ = results(d)
    for page in pages("<b>Проверьте ответы перед отправкой</b>", lines):
        await message.answer(page, parse_mode="HTML")
    await message.answer("Выберите ответ для исправления или подтвердите анкету.", reply_markup=review_keyboard(d, 0))


def review_keyboard(d, page):
    prefix = f"qa:{d['nonce']}:"
    steps = d["rform"]["steps"]
    rows = [[(f"✏️ {i+1}. " + step["label"][:40], prefix + f"edit{i}")]
            for i, step in enumerate(steps) if i//7 == page]
    nav = [(label, prefix + f"page{j}") for label,j in (("←",page-1),("→",page+1))
           if 0 <= j*7 < len(steps)]
    if nav:
        rows.append(nav)
    rows.append([("Показать результат теста" if d.get("sandbox") else "✅ Отправить анкету", prefix+"send")])
    return markup(rows + exits(d))


async def button(call, state, d, submit, cancel):
    _, nonce, act = call.data.split(":", 2)
    if not d.get("rform") or d.get("nonce") != nonce:
        return await call.answer("Эта кнопка устарела. Используйте последний вопрос.")
    i = d["ri"]
    step = d["rform"]["steps"][i]
    typ = step["type"]
    msg = call.message
    if act == "keep":
        await call.answer()
        return await msg.edit_text("Заполнение продолжается. Используйте кнопки под анкетой.")
    if act == "discard" and has_progress(d) and not d.get("sandbox"):
        await call.answer()
        prefix = f"qa:{nonce}:"
        return await msg.answer("Отменить заполнение? Все ответы и черновик этой анкеты будут удалены.",
            reply_markup=markup([[("Удалить и выйти", prefix+"erase:"+d["revision"])],
                                 [("Продолжить заполнение", prefix+"keep")]]))
    if act.startswith("erase:") and act[6:] != d.get("revision"):
        return await call.answer("Ответы изменились. Нажмите отмену заново.")
    if act in ("cancel", "discard") or act.startswith("erase:"):
        return await cancel(call, state, discard=act != "cancel" or not has_progress(d))
    if d.get("complete"):
        await call.answer()
        if re.fullmatch(r"page[0-9]", act) and int(act[4:])*7 < len(d["rform"]["steps"]):
            return await msg.edit_reply_markup(reply_markup=review_keyboard(d, int(act[4:])))
        if act == "send":
            return await submit(msg, state, call.from_user)
        if re.fullmatch(r"edit[0-9]{1,2}", act) and int(act[4:]) < len(d["rform"]["steps"]):
            d["editing"] = True
            return await ask(msg, state, d, int(act[4:]))
        return
    if act == "back" and d.get("editing") and not d["follow"]:
        await call.answer()
        return await review(msg, state, d)
    if act == "back" and (d["follow"] or i):
        await call.answer()
        return await ask(msg, state, d, i if d["follow"] else i-1)
    if act == "skip" and step.get("skip"):
        answer = {"value": "Пропущено"}
    elif typ == "yesno" and act in ("yes", "no") and not d["follow"]:
        if act == "yes" and step.get("follow"):
            d.update(follow=True, nonce=token())
            await save(state, d)
            await call.answer()
            return await msg.answer(html.escape(step["follow"]), parse_mode="HTML", reply_markup=keyboard(d))
        answer = {"value": "Да" if act == "yes" else "Нет"}
    elif typ in ("choice", "multi") and act.isdecimal() and int(act) < len(step["options"]):
        ix = int(act)
        if typ == "multi":
            d["picked"] = sorted(set(d["picked"]) ^ {ix})
            await save(state, d)
            await call.answer()
            return await msg.edit_reply_markup(reply_markup=keyboard(d))
        answer = {"value": step["options"][ix]}
    elif typ == "multi" and act == "done":
        if not d["picked"]:
            return await call.answer("Выберите хотя бы один вариант.", show_alert=True)
        answer = {"value": ", ".join(step["options"][n] for n in d["picked"])}
    elif typ in ("photos", "video") and act == "done":
        need = max(1, int(step.get("min", 1)))
        if len(d["items"]) < need:
            return await call.answer(f"Нужно ещё {need - len(d['items'])}.", show_alert=True)
        answer = {"items": d["items"], "value": d.get("comment") or f"Вложений — {len(d['items'])}"}
    else:
        return await call.answer("Используйте кнопки текущего вопроса.")
    await call.answer()
    await accept(msg, state, d, answer)


def valid_link(value):
    try:
        url = urlsplit(value)
        return url.scheme in ("http", "https") and bool(url.hostname) and not re.search(r"\s", value)
    except ValueError:
        return False


async def media_receipt(message, state, d):
    if message.media_group_id:
        await asyncio.sleep(1.2)
    current = await state.get_data()
    if current.get("nonce") != d["nonce"] or len(current.get("items", [])) != len(d["items"]):
        return
    step = d["rform"]["steps"][d["ri"]]
    n = len(d["items"])
    missing = step.get("min", 1) - n
    tail = f"Нужно ещё {missing}." if missing > 0 else "Нажмите «Готово», когда закончите."
    await message.answer(f"Вложений принято — {n}. {tail}", reply_markup=keyboard(d))


async def respond(message, state, d, lookup, submit, spawn):
    if not d.get("rform"):
        return
    if d.get("complete"):
        return await review(message, state, d)
    step = d["rform"]["steps"][d["ri"]]
    typ = type_of(step)
    value = (message.text or "").strip()
    answer = {"value": value}
    if typ in ("multi", "choice") or (typ == "yesno" and not d["follow"]):
        return await message.answer("Выберите ответ кнопками под вопросом.")
    if typ in ("photos", "video"):
        if value and step.get("optional"):
            if d["items"]:
                d["comment"] = value
                await save(state, d)
                return await message.answer("Комментарий сохранён. Нажмите «Готово».", reply_markup=keyboard(d))
        else:
            photo = typ == "photos"
            limit = 10 if photo else 5
            if len(d["items"]) >= limit:
                return await message.answer(f"Лимит на этот вопрос — {limit}.", reply_markup=keyboard(d))
            if photo and message.photo:
                item = message.photo[-1].file_id
            elif not photo and (message.video or message.video_note):
                vid = message.video or message.video_note
                if vid.duration < step.get("min_seconds", 1):
                    return await message.answer(f"Нужно видео от {step.get('min_seconds', 1)} сек.")
                item = {"id": vid.file_id, "note": bool(message.video_note), "sec": vid.duration}
            else:
                return await message.answer("Пришлите фото." if photo else "Пришлите видео, не документ.")
            d["items"] = [*d["items"], item]
            await save(state, d)
            spawn(media_receipt(message, state, d))
            return
    elif typ in ("voice", "document"):
        media = getattr(message, typ, None)
        if not media:
            return await message.answer("Пришлите голосовое сообщение." if typ == "voice" else "Пришлите файл документом.")
        answer = {"value": "Голосовое" if typ == "voice" else "Документ", "file": media.file_id}
    elif not value:
        return await message.answer("Напишите ответ текстом.")
    elif typ == "yesno":
        answer["value"] = "Да — " + value
    elif typ == "number":
        lo, hi = step.get("low", 1), step.get("high", 999)
        if not re.fullmatch("[0-9]{1,9}", value) or not lo <= int(value) <= hi:
            return await message.answer(f"Введите целое число от {lo} до {hi}.")
    elif typ == "link" and not valid_link(value):
        return await message.answer("Нужна одна ссылка, например https://example.org")
    elif typ == "roblox":
        nick = value.lstrip("@").strip()
        if not re.fullmatch(r"[A-Za-z0-9_]{3,20}", nick):
            return await message.answer("Ник Roblox должен содержать 3–20 латинских букв, цифр или знаков _.")
        try:
            found = await lookup(nick)
        except Exception:
            event("roblox")
            answer["value"] = nick + " (Roblox недоступен, ник не проверен)"
        else:
            if not found:
                return await message.answer("Аккаунт не найден. Проверьте основной ник Roblox.")
            answer.update(value=found[1], roblox_id=found[0])
    await accept(message, state, d, answer)


def results(d):
    lines, attachments, roblox_id = [], [], None
    for index, step in enumerate(d["rform"]["steps"], 1):
        answer = d["responses"][step["key"]]
        label = f"{index}. <b>{html.escape(step['label'])}</b>"
        value = answer["value"]
        if answer.get("roblox_id"):
            roblox_id = int(answer["roblox_id"])
            lines.append(f'{label} — <a href="https://www.roblox.com/users/{roblox_id}/profile">{html.escape(value)}</a>')
        else:
            # Keep complete answers and split only before HTML escaping.
            for start in range(0, len(value), 1500):
                lines.append(f"{label} — {html.escape(value[start:start+1500])}")
        if answer.get("items") or answer.get("file"):
            attachments.append((label, step["type"], answer))
    return lines, attachments, roblox_id


def pages(top, lines):
    parts = [top]
    for line in lines:
        if len((parts[-1] + "\n" + line).encode("utf-16-le")) > 7100:
            parts.append(line)
        else:
            parts[-1] += "\n" + line
    return parts
