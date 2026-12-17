"""Telegram rich text, HTML and custom emoji conversion."""
from __future__ import annotations
import html
import re
import logging
from aiogram.types import Message
from telethon import TelegramClient as UserClient
import asyncio
from database import get_db
from telethon.tl.types import MessageEntityCustomEmoji, MessageEntitySpoiler

def strip_nt(text):
    return text.replace("\u2063", "").replace("\u2064", "") if isinstance(text, str) else text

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
                asyncio.create_task(message.answer(f"⚠️ В шаблон не попало (такие блоки пока не поддерживаются): {html.escape(lost)}.", parse_mode="HTML"))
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


async def parse_telethon_custom_emojis(client: UserClient, text: str, *, remap, rich_posts: bool):
    """
    Преобразует теги <tg-emoji> в MessageEntityCustomEmoji Telethon
    с сохранением цитат, ссылок и всей HTML-разметки.
    Позиции эмодзи точные: каждое эмодзи на время разбора заменяется
    уникальным маркером той же длины (в UTF-16), затем маркер возвращается обратно.
    """
    text = remap(strip_nt(text))
    text = classic_downgrade(text, drop_syntax=rich_posts)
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
