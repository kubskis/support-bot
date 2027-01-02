"""Migrate positional design sets. Keys follow original slots, order controls display."""

import asyncio
import hashlib
import json

# SHA256 of the ordered hash lists at 2795691, 918b8d4, 7d93dd0.
LEGACY_GLAMOUR = {
    "71bc48809c78030b35d77fb4b2bbc80aedbc5578241bd4b90800013603a881f8",
    "a0c3ab521ae68910167cf717a6abf654969be2a755886181027ee322e7daa2c5",
    "664124ac3d33a4511be3f1df66dd6d7f454b199ac5feb49a2e1146985ecb88ad",
}


def interrupted_glamour(spec, previous, stickers):
    """The old writer replaced 0..n in sequence without recording progress."""
    ids = previous.get("ids", [])
    if (
        spec["prefix"] != "glamour_beb1sa"
        or len(ids) != len(stickers)
        or len(ids) != 200
    ):
        return 0
    signature = hashlib.sha256(json.dumps(previous.get("hashes")).encode()).hexdigest()
    if signature not in LEGACY_GLAMOUR or len(set(ids)) != len(ids):
        return 0
    actual = [s["custom_emoji_id"] for s in stickers]
    n = next((i for i, cid in enumerate(actual) if cid in ids), len(ids))
    if n == len(ids) or actual[n:] != ids[n:]:
        return 0
    if any(s.get("emoji") != spec["items"][i][1] for i, s in enumerate(stickers[:n])):
        return 0
    return n


def validate_order(spec):
    keys, order = spec["keys"], spec["order"]
    if (
        len(keys) != len(spec["items"])
        or len(set(keys)) != len(keys)
        or sorted(keys) != sorted(order)
        or not all(isinstance(k, str) and k for k in keys)
    ):
        raise ValueError("Invalid glyph map")


def identify(stickers):
    by_id = {s["custom_emoji_id"]: s["file_id"] for s in stickers}
    if len(by_id) != len(stickers) or not all(by_id):
        raise ValueError("Telegram order changed")
    return by_id


async def reconcile(api, read, prepare, base, spec, current, previous, journal, save):
    """Checkpoint before writes. An ambiguous response must be reconciled before retry."""
    keys, order = spec["keys"], spec["order"]
    expected = dict(zip(keys, current))
    positions = {key: i for i, key in enumerate(keys)}
    title = spec["title"]
    legacy = not journal and "glyphs" not in previous
    if not journal:
        if "glyphs" in previous:
            glyphs = previous["glyphs"]
        else:
            ids, hashes = previous.get("ids", []), previous.get("hashes", [])
            if len(ids) != len(hashes) or len(ids) > len(keys):
                raise ValueError("Missing glyph history")
            glyphs = {k: [cid, h] for k, cid, h in zip(keys, ids, hashes)}
        journal = {"glyphs": glyphs}
    glyphs = journal["glyphs"]
    if not glyphs.keys() <= positions.keys():
        raise ValueError("Telegram order changed")

    async def begin(action, targets):
        journal["pending"] = [action, [[k, expected[k]] for k in targets]]
        await save(journal)

    async def verify():
        pack = await read()
        remote = identify(pack["stickers"])
        if (
            legacy
            and "pending" not in journal
            and remote.keys() != {v[0] for v in glyphs.values()}
        ):
            count = interrupted_glamour(spec, previous, pack["stickers"])
            for i in range(count):
                glyphs[keys[i]] = [pack["stickers"][i]["custom_emoji_id"], None]
            if count:
                await save(journal)
        known = {value[0] for value in glyphs.values()}
        if len(known) != len(glyphs):
            raise ValueError("Telegram order changed")
        if "pending" in journal:
            action, targets = journal["pending"]
            extra = [cid for cid in remote if cid not in known]
            if action == "replace":
                key, checksum = targets[0]
                old = glyphs[key][0]
                if known - remote.keys() == {old} and len(extra) == 1:
                    glyphs[key] = [extra[0], checksum]
                elif remote.keys() == known:
                    # No change visible yet. Retry only against the same ID.
                    return pack, remote
                else:
                    raise ValueError("Telegram order changed")
            elif len(extra) == len(targets) and known <= remote.keys():
                for (key, checksum), cid in zip(targets, extra):
                    glyphs[key] = [cid, checksum]
            elif remote.keys() == known:
                return pack, remote
            else:
                raise ValueError("Telegram order changed")
            del journal["pending"]
            await save(journal)
        if not glyphs and remote:
            raise ValueError("Missing glyph history")
        if remote.keys() != {v[0] for v in glyphs.values()}:
            raise ValueError("Telegram order changed")
        return pack, remote

    try:
        pack, remote = await verify()
    except RuntimeError as err:
        if glyphs or not any(
            s in str(err).lower()
            for s in (
                "stickerset_invalid",
                "sticker set not found",
                "sticker set is invalid",
            )
        ):
            raise
        initial = order[:50]
        files, items = prepare([positions[k] for k in initial])
        await begin("create", initial)
        await api(
            "createNewStickerSet",
            dict(base, title=title, sticker_type="custom_emoji", stickers=items),
            files,
        )
        pack, remote = await verify()

    legacy = False
    for key in order:
        if key in glyphs and glyphs[key][1] == expected[key]:
            continue
        files, items = prepare([positions[key]])
        if key in glyphs:
            await begin("replace", [key])
            await api(
                "replaceStickerInSet",
                dict(base, old_sticker=remote[glyphs[key][0]], sticker=items[0]),
                files,
            )
        else:
            await begin("add", [key])
            await api("addStickerToSet", dict(base, sticker=items[0]), files)
        await asyncio.sleep(0.55)
        pack, remote = await verify()
        if "pending" in journal:
            raise RuntimeError("Incomplete sticker update")

    if "pending" in journal:
        raise RuntimeError("Unresolved sticker update")
    if pack["title"] != title:
        await api("setStickerSetTitle", dict(name=base["name"], title=title))
    desired = [glyphs[k][0] for k in order]
    actual = list(remote)
    for i, cid in enumerate(desired):
        if actual[i] != cid:
            await api("setStickerPositionInSet", dict(sticker=remote[cid], position=i))
            actual.insert(i, actual.pop(actual.index(cid)))
            await asyncio.sleep(0.55)
    pack, remote = await verify()
    if list(remote) != desired or pack["title"] != title:
        raise ValueError("Telegram order changed")
    return dict(
        title=title,
        glyphs=glyphs,
        ids=desired,
        hashes=[expected[k] for k in order],
        link="https://t.me/addemoji/" + base["name"],
        previews=[],
    )
