"""Align original Pink artwork. Requires Pillow and git history through 39e3d64."""

import json
import subprocess
from io import BytesIO
from pathlib import Path
from zipfile import ZipFile, ZipInfo

from PIL import Image

ROOT = Path(__file__).resolve().parents[1]
SOURCE = "39e3d641abe157689d20b2b5a0c5e5677779e7e2"
BASE = 77


def original(name):
    return subprocess.check_output(
        ["git", "show", f"{SOURCE}:design_packs/{name}"], cwd=ROOT
    )


def align(key, im):
    # Measure ink, ignoring the nearly invisible resampling fringe.
    box = im.getchannel("A").point(lambda a: 255 if a >= 80 else 0).getbbox()
    left, top, right, bottom = box
    height, tail = 54, 0
    if key.startswith("small:"):
        height = 50
    elif key.isupper() or key.isdigit():
        height = 73
        if key in "ЦЩQУY":
            tail = 12
    elif key in "бдёйbdfhijklt":
        height = 71
    elif key in "руцщgpqy":
        tail = 20
    elif key == "ф":
        height, tail = 69, 18
    if key in "jf":
        tail = 17
    width = min(94, round((right - left) * (height + tail) / (bottom - top)))
    if key.islower() and len(key) == 1:
        width = min(94, max(width, 75 if key not in "iljf" else 49))
    if key.isupper():
        width = max(72, width)
    if key in "Ii1":
        width = min(width, 49 if key == "i" else 58)
    if key.startswith("small:"):
        width = min(width, 63)
    # Transform the whole transparent source so the antialiased edge survives.
    sx, sy = (right - left) / width, (bottom - top) / (height + tail)
    matrix = (sx, 0, left - sx * (100 - width) / 2, 0, sy, top - sy * (BASE - height))
    return im.transform(
        (100, 100), Image.Transform.AFFINE, matrix, Image.Resampling.BICUBIC
    )


def preview(images):
    rows = ["Diva", "Актриса", "Кристина", "Привет", "Дарья", "Yasminka", "Pink2027"]
    sheet = Image.new("RGB", (576, len(rows) * 78 + 20), "#1c2635")
    for j, row in enumerate(rows):
        for i, k in enumerate(row):
            tile = images[k].resize((66, 66), Image.Resampling.LANCZOS)
            sheet.paste(tile, (22 + 66 * i, 15 + j * 78), tile)
    sheet.save(ROOT / "docs/pink.png")


def build():
    path = ROOT / "design_packs/catalog-v2.json"
    spec = next(
        a for a in json.loads(path.read_bytes()) if a["prefix"] == "pink_beb1sa"
    )
    source = next(
        a for a in json.loads(original("catalog.json")) if a["prefix"] == "pink_beb1sa"
    )
    images, archives = {}, {}
    with ZipFile(path.parent / "pink-line.zip", "w") as archive:
        for i, key in enumerate(spec["keys"][:138]):
            src, member = source["items"][i][0].split("!")
            if src not in archives:
                archives[src] = ZipFile(BytesIO(original(src)))
            assert (
                member == f"{i:03}.png"
                and spec["items"][i][0] == "pink-line.zip!" + member
            )
            im = Image.open(BytesIO(archives[src].read(member))).convert("RGBA")
            tile = images[key] = align(key, im)
            buf = BytesIO()
            tile.save(buf, format="PNG")
            archive.writestr(ZipInfo(member), buf.getvalue())
    preview(images)


if __name__ == "__main__":
    build()
