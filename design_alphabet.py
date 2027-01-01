"""Owner's standalone Telegram alphabet. Never register its IDs as bot icons."""
import asyncio
import json
from pathlib import Path
from zipfile import ZipFile

TITLE = "fears to fathom @beb1sa"
ARCHIVE = Path(__file__).with_name("design_packs") / "fears2027.zip"
COUNT = 200
LOCK = asyncio.Lock()


def load():
    with ZipFile(ARCHIVE) as archive:
        chars = json.loads(archive.read("alphabet.json"))
        if len(chars) != COUNT or len(set(chars)) != COUNT:
            raise ValueError("Invalid alphabet")
        return [(ch, archive.read(f"{idx:03}.png")) for idx, ch in enumerate(chars)]


def sticker(index, char):
    tag = "🔠" if char.isupper() else "🔡" if char.islower() else "🔢" if char.isdigit() else "🔣"
    return {"sticker": f"attach://glyph{index}", "format": "static", "emoji_list": [tag]}


async def publish(api, owner, name, sleep=asyncio.sleep):
    """Continue an interrupted upload using the length of this append-only set."""
    args = {"user_id": str(owner), "name": name}
    glyphs = load()

    async def size():
        pack = await api("getStickerSet", {"name": name})
        if pack["sticker_type"] != "custom_emoji" or pack["title"] != TITLE:
            raise ValueError("Unexpected sticker set")
        return len(pack["stickers"])

    def files(indices):
        return {f"glyph{i}": (f"{i:03}.png", glyphs[i][1]) for i in indices}

    try:
        start = await size()
    except RuntimeError as err:
        if not any(s in str(err).lower() for s in ("stickerset_invalid", "sticker set not found",
                                                    "sticker set name is invalid", "sticker set is invalid")):
            raise
        initial = range(50)
        await api("createNewStickerSet", dict(args, title=TITLE, sticker_type="custom_emoji",
                  stickers=[sticker(i, glyphs[i][0]) for i in initial]), files(initial))
        start = len(initial)
    for i in range(start, COUNT):
        await api("addStickerToSet", dict(args, sticker=sticker(i, glyphs[i][0])), files([i]))
        await sleep(0.55)
    if await size() != COUNT:
        raise RuntimeError("Incomplete alphabet")
    return f"https://t.me/addemoji/{name}"


WORDMARK_LOCK = asyncio.Lock()
WORDMARK_TITLE = "fears to fathom · logo @beb1sa"
MARKS = ("1️⃣", "2️⃣", "3️⃣")


async def publish_wordmark(api, owner, username):
    """Three adjacent tiles, independent of the full 200-character alphabet."""
    name = f"fears_logo_beb1sa_by_{username.lower()}"
    try:
        pack = await api("getStickerSet", {"name": name})
    except RuntimeError as err:
        if not any(s in str(err).lower() for s in ("stickerset_invalid", "sticker set not found",
                                                    "sticker set name is invalid", "sticker set is invalid")):
            raise
        tiles, files = [], {}
        for index, mark in enumerate(MARKS, 1):
            file = ARCHIVE.parent / "wordmark" / f"{index:02}.png"
            key = f"tile{index}"
            files[key] = (file.name, file.read_bytes())
            tiles.append(dict(sticker=f"attach://{key}", format="static", emoji_list=[mark]))
        await api("createNewStickerSet", dict(user_id=str(owner), name=name, title=WORDMARK_TITLE,
                  sticker_type="custom_emoji", stickers=tiles), files)
        pack = await api("getStickerSet", {"name": name})
    if pack["sticker_type"] != "custom_emoji" or pack["title"] != WORDMARK_TITLE or len(pack["stickers"]) != 3:
        raise ValueError("Unexpected wordmark set")
    by_key = {s["emoji"].replace("\ufe0f", ""):s["custom_emoji_id"] for s in pack["stickers"]}
    return f"https://t.me/addemoji/{name}", [by_key[m.replace("\ufe0f", "")] for m in MARKS]
