"""Synchronize data from main. Do not fetch or execute remote Python."""
import asyncio
import paired_packs
import base64
import hashlib
import io
import json
import re
from contextvars import ContextVar
from pathlib import Path
from zipfile import ZipFile

REPO = "kubskis/support-bot"
TREE = f"https://api.github.com/repos/{REPO}/git/trees/main?recursive=1"
RAW = f"https://raw.githubusercontent.com/{REPO}/main"
CATALOG = "design_packs/catalog-v2.json"
ROOT = Path(__file__).parent
LOCK = asyncio.Lock()
UI_TREE = ContextVar("ui_tree", default=None)


def reason(exc):
    if isinstance(exc, asyncio.TimeoutError):
        return "сервер не ответил вовремя"
    if isinstance(exc, OSError):
        return "не удалось установить соединение"
    if isinstance(exc, json.JSONDecodeError):
        return "получен повреждённый JSON"
    if isinstance(exc, ValueError):
        return {
            "GitHub snapshot changed": "GitHub вернул файлы разных версий",
            "Invalid catalog or bot username": "пустой каталог или недоступно имя бота",
            "Missing glyph history": "нет надёжной привязки букв к ID, замены остановлены",
            "Duplicate prefix": "совпадают имена двух наборов",
            "Unexpected Telegram set": "название или тип набора в Telegram не совпадает",
            "Telegram IDs changed": "состав набора в Telegram изменился, замены остановлены",
            "Telegram order changed": "изменился порядок эмодзи в Telegram",
        }.get(str(exc), "неверный формат данных")
    if isinstance(exc, RuntimeError):
        code = re.search(r"HTTP (\d{3})$", str(exc))
        if code:
            return "GitHub вернул HTTP " + code[1]
        if "STICKER" in str(exc).upper():
            return "Telegram отклонил запрос к набору"
    return "сбой при обмене данными"


def digest(obj):
    return hashlib.sha256(json.dumps(obj, sort_keys=True).encode()).hexdigest()


def git_id(data):
    return hashlib.sha1(f"blob {len(data)}\0".encode() + data).hexdigest()


def file_path(item):
    path = item.split("!", 1)[0]
    if not re.fullmatch(r"[a-zA-Z0-9_/-]+\.(zip|png|webm)", path):
        raise ValueError("Invalid asset path")
    return "design_packs/" + path


async def asset(path, sha, fetch):
    if ".." in path.split("/") or path.startswith("/"):
        raise ValueError("Invalid asset path")
    local = ROOT / path
    if local.is_file():
        data = local.read_bytes()
        if git_id(data) == sha:
            return data
    try:
        data = await fetch(f"{RAW}/{path}")
        if git_id(data) == sha:
            return data
    except (OSError, RuntimeError, asyncio.TimeoutError):
        pass
    # Raw main can lag behind the Git tree. Request the exact object by ID.
    if not re.fullmatch("[0-9a-f]{40}", sha):
        raise ValueError("Invalid blob id")
    blob = await fetch(f"https://api.github.com/repos/{REPO}/git/blobs/{sha}", True)
    if blob.get("encoding") == "base64":
        data = base64.b64decode(blob["content"])
        if git_id(data) == sha:
            return data
    raise ValueError("GitHub snapshot changed")


def validate(spec):
    if not re.fullmatch(r"[a-z][a-z0-9]*(?:_[a-z0-9]+)*",spec["prefix"]) or len(spec["prefix"]) > 28:
        raise ValueError("Invalid pack prefix")
    if not 1 <= len(spec["items"]) <= 200 or not 1 <= len(spec["title"]) <= 64:
        raise ValueError("Invalid pack size or title")
    if spec["prefix"] in {"fears_to_fathom_beb1sa", "episode1_beb1sa", "silver_beb1sa",
                           "pink_beb1sa", "glamour_beb1sa"} and "keys" not in spec:
        raise ValueError("Missing glyph history")
    if "keys" in spec or "order" in spec:
        paired_packs.validate_order(spec)
    paths = set()
    for path, tag in spec["items"]:
        file_path(path)
        if path in paths or not tag or not path.endswith((".png",".webm")):
            raise ValueError("Invalid sticker")
        paths.add(path)
    for start, width, rows in spec.get("previews", []):
        if not (0 <= start and 1 <= width <= 9 and 1 <= rows <= 10 and start+width*rows <= len(paths)):
            raise ValueError("Invalid preview")


async def artwork(spec, tree, fetch):
    data, archives, tiles = {}, {}, []
    try:
        for path, tag in spec["items"]:
            key = file_path(path)
            if key not in data:
                data[key] = await asset(key, tree[key], fetch)
            raw = data[key]
            if "!" in path:
                if key not in archives:
                    archives[key] = ZipFile(io.BytesIO(raw))
                archive = archives[key]
                info = archive.getinfo(path.split("!",1)[1])
                if info.file_size > 512*1024:
                    raise ValueError("Oversized tile")
                raw = archive.read(info)
            if path.endswith(".png"):
                if not raw.startswith(b"\x89PNG\r\n\x1a\n") or raw[16:24] != bytes.fromhex("0000006400000064"):
                    raise ValueError("Expected 100x100 PNG")
            elif b"V_VP9" not in raw or len(raw)>256*1024:
                raise ValueError("Expected VP9")
            tiles.append((tag,raw))
        return tiles
    finally:
        for archive in archives.values():
            archive.close()


def hashes(tiles):
    return [hashlib.sha256(tag.encode()+raw).hexdigest() for tag,raw in tiles]


async def publish(api, owner, name, spec, tiles, previous, journal=None, save=None):
    """Use stable glyphs for alphabets and original positions for wordmark fragments."""
    base = dict(user_id=str(owner), name=name)
    title = spec["title"]
    total = len(tiles)
    current = hashes(tiles)

    async def read():
        pack = await api("getStickerSet", {"name": name})
        if pack["sticker_type"] != "custom_emoji" or pack["title"] not in (title,previous.get("title")):
            raise ValueError("Unexpected Telegram set")
        return pack

    def prepare(indices):
        files, items = {}, []
        for i in indices:
            tag, raw = tiles[i]
            key = f"tile{i}"
            video = spec["items"][i][0].endswith(".webm")
            files[key] = (key+(".webm" if video else ".png"),raw)
            items.append(dict(sticker=f"attach://{key}", format="video" if video else "static", emoji_list=[tag]))
        return files, items

    if "keys" in spec:
        return await paired_packs.reconcile(api, read, prepare, base, spec, current,
                                            previous, journal, save)

    try:
        pack = await read()
    except RuntimeError as err:
        if not any(s in str(err).lower() for s in ("stickerset_invalid","sticker set not found",
                                                    "sticker set name is invalid","sticker set is invalid")):
            raise
        files, items = prepare(range(min(total,50)))
        await api("createNewStickerSet", dict(base,title=title,sticker_type="custom_emoji",stickers=items),files)
        pack = await read()
        previous = {}
    remote = pack["stickers"]
    if len(remote) > total:
        raise ValueError("Refusing to shrink a set")
    old = previous.get("hashes", [])
    old_ids = previous.get("ids", [])
    for i, item in enumerate(remote):
        if i < len(old_ids) and item["custom_emoji_id"] != old_ids[i] and item["custom_emoji_id"] in old_ids:
            raise ValueError("Telegram order changed")
    for i in range(total):
        if i < len(remote) and (i >= len(old) or old[i] == current[i]):
            continue
        files, items = prepare([i])
        if i < len(remote):
            await api("replaceStickerInSet",dict(base, old_sticker=remote[i]["file_id"],sticker=items[0]),files)
        else:
            await api("addStickerToSet",dict(base,sticker=items[0]),files)
        await asyncio.sleep(.55)
    if pack["title"] != title:
        await api("setStickerSetTitle",dict(name=name,title=title))
    final = (await read())["stickers"]
    if len(final)!=total:
        raise RuntimeError("Incomplete sticker set")
    return dict(title=title, hashes=current, ids=[s["custom_emoji_id"] for s in final],
                link=f"https://t.me/addemoji/{name}",previews=spec.get("previews",[]))


def state_key(bot_id, prefix):
    return f"design_state_{bot_id}_{prefix}"


async def snapshot(fetch):
    result = await fetch(TREE, True)
    if result.get("truncated") or not result.get("tree"):
        raise ValueError("Incomplete tree")
    return {entry["path"]: entry["sha"] for entry in result["tree"] if entry["type"] == "blob"}


async def raw_snapshot(fetch):
    """Shared hosting may exhaust the GitHub API quota. Use raw files for designs."""
    data = {CATALOG: await fetch(f"{RAW}/{CATALOG}")}
    for spec in json.loads(data[CATALOG]):
        validate(spec)
        for path, _ in spec["items"]:
            key = file_path(path)
            if key not in data:
                data[key] = await fetch(f"{RAW}/{key}")

    async def cached(url):
        return data[url.removeprefix(RAW + "/")]

    return {k: git_id(v) for k, v in data.items()}, cached


def ui_revision(tree):
    return digest({k: v for k, v in tree.items() if k.startswith("emoji_pack/")
                   and k.endswith((".png", ".webm", "/manifest.json", "/packs.json"))})


async def check(tree, bot_id, owner, username, fetch, api, read, write, notify, deliver, *, manual=False):
    specs = json.loads(await asset(CATALOG, tree[CATALOG], fetch))
    if not username or not isinstance(specs, list) or not specs:
        raise ValueError("Invalid catalog or bot username")
    if len({s["prefix"] for s in specs}) != len(specs):
        raise ValueError("Duplicate prefix")
    updated = failed = 0
    for spec in specs:
        prefix = spec["prefix"]
        legacy_key = state_key(bot_id, prefix)
        key = legacy_key + "_paired" if "keys" in spec else legacy_key
        notice = key + "_notice"
        status = await read(notice, "")
        revision = digest(spec)
        progress = ""
        try:
            validate(spec)
            sources = {file_path(path) for path, _ in spec["items"]}
            revision = digest([spec, {k: tree[k] for k in sources}])
            previous = json.loads(await read(key, "{}"))
            if "keys" in spec and not previous:
                previous = json.loads(await read(legacy_key, "{}"))
            checkpoint = key + "_migration"
            journal = json.loads(await read(checkpoint, "{}")) if "keys" in spec else {}
            name = f"{prefix}_by_{username.lower()}"
            unchanged = not journal and previous.get("revision") == revision
            if unchanged and manual and "keys" in spec:
                # A catalog hash says nothing about changes made in Telegram.
                pack = await api("getStickerSet", {"name": name})
                if pack["sticker_type"] != "custom_emoji" or pack["title"] != spec["title"]:
                    raise ValueError("Unexpected Telegram set")
                glyphs = previous.get("glyphs", {})
                if set(glyphs) != set(spec["keys"]):
                    raise ValueError("Missing glyph history")
                desired = [glyphs[k][0] for k in spec["order"]]
                actual = list(paired_packs.identify(pack["stickers"]))
                if set(actual) != set(desired) or len(actual) != len(desired):
                    raise ValueError("Telegram IDs changed")
                unchanged = actual == desired
            if unchanged:
                if status:
                    await write(notice, "")
                continue
            if status not in (revision, "failed:" + revision):
                await notify(f"🎨 Начинаю собирать пак «{spec['title']}»\nЭмодзи в наборе — {len(spec['items'])}")
                await write(notice, revision)
            tiles = await artwork(spec, tree, fetch)

            async def save(data):
                nonlocal progress
                done = sum(data["glyphs"].get(k, [None, None])[1] == h
                           for k, h in zip(spec["keys"], checksums))
                progress = f"\nПроверено изображений — {done}/{len(tiles)}"
                await write(checkpoint, json.dumps(data, ensure_ascii=False))

            checksums = hashes(tiles)
            state = await publish(api, owner, name, spec, tiles, previous, journal, save)
            state["revision"] = revision
            if "keys" in spec:
                # A failed delivery can resume from the verified mapping.
                await write(checkpoint, json.dumps({"glyphs": state["glyphs"]}, ensure_ascii=False))
            await deliver(state)
            await write(key, json.dumps(state, ensure_ascii=False))
            if "keys" in spec:
                await write(checkpoint, "{}")
            await write(notice, "")
            updated += 1
        except Exception as exc:
            failed += 1
            if manual or status != "failed:" + revision:
                await notify(f"⚠️ Не удалось собрать «{spec.get('title', prefix)}» — {reason(exc)}{progress}"
                             "\nПовторю автоматически через 3 минуты")
                await write(notice, "failed:" + revision)
    return updated, failed
