"""Build Pink lettering with a shared baseline. Requires Pillow, numpy, scipy
and Playfair Display Bold Italic (Google Fonts). Run from the repository root.
"""

import json
from io import BytesIO
from pathlib import Path
from zipfile import ZipFile, ZipInfo

import numpy as np
from PIL import Image, ImageDraw, ImageFont
from scipy.ndimage import distance_transform_edt

ROOT = Path(__file__).resolve().parents[1]
FONT = ImageFont.truetype("PlayfairDisplay_700Bold_Italic.ttf", 500)
BASE = 77
S = 4
Y, X = np.indices((100 * S, 100 * S)) / S


def draw(key, index):
    ch = key[-1]
    small = key.startswith("small:")
    x0, top, x1, bottom = FONT.getbbox(ch, anchor="ls")
    canvas = Image.new("L", (x1 - x0 + 20, bottom - top + 20))
    ImageDraw.Draw(canvas).text(
        (10 - x0, 10 - top), ch, font=FONT, anchor="ls", fill=255
    )
    left, start, right, end = canvas.getbbox()
    # Trim the optional high swash on p so it reads at the x-height.
    if ch in "рp":
        start = 10 - top - 266
    scale = 0.202
    upper = min(73, round((10 - top - start) * scale))
    lower = min(20, round((end + top - 10) * scale))
    if ch.isdigit():
        upper, lower = (51, 0) if small else (73, 0)
    width = np.clip(round(83 + 0.085 * (right - left - 260)), 48, 94)
    if ch in "IiJlijf1":
        width = min(width, 59)
    if ch in "рp":
        width = 86
    if small:
        width = round(width * 0.74)
    glyph = canvas.crop((left, start, right, end)).resize(
        (int(width * S), (upper + lower) * S), Image.Resampling.LANCZOS
    )
    mask = Image.new("L", (100 * S, 100 * S))
    mask.paste(glyph, ((100 * S - glyph.width) // 2, (BASE - upper) * S))
    ink = np.asarray(mask) > 120
    depth = distance_transform_edt(ink) / S
    outer = distance_transform_edt(~ink) / S
    # The reflected horizon runs across the entire line of type.
    level = Y + 1.4 * np.sin(X / 16 + index * 0.17)
    stops = [0, 19, 36, 45, 46, 49, 57, 72, 83, 100]
    palette = np.array(
        [
            [255, 220, 239],
            [255, 97, 163],
            [255, 135, 190],
            [255, 228, 245],
            [199, 46, 115],
            [145, 16, 76],
            [188, 32, 104],
            [255, 113, 179],
            [255, 201, 225],
            [220, 46, 123],
        ]
    )
    rgb = np.stack([np.interp(level, stops, c) for c in palette.T], -1)
    dy, dx = np.gradient(depth, S**-1)
    shine = (dx * 0.82 + dy * 0.48) * 64 * np.exp(-depth / 2.5)
    shine += 22 * np.cos((X + Y * 0.23 + index * 0.8) / 8)
    rgb += shine[:, :, None]
    rgb[~ink] = [255, 156, 203]
    alpha = np.where(ink, 255, np.where(outer <= 0.55, 205, 0))
    data = np.dstack((rgb, alpha)).clip(0, 255).astype("uint8")
    return Image.fromarray(data).resize((100, 100), Image.Resampling.LANCZOS)


def preview(images):
    rows = ["Актриса", "Кристина", "Привет", "Дарья", "Yasminka", "Pink2027"]
    sheet = Image.new("RGB", (576, 6 * 78 + 20), "#1c2635")
    for j, row in enumerate(rows):
        for i, k in enumerate(row):
            tile = images[k].resize((66, 66), Image.Resampling.LANCZOS)
            sheet.paste(tile, (22 + 66 * i, 15 + j * 78), tile)
    sheet.save(ROOT / "docs/pink.png")


def build():
    path = ROOT / "design_packs/catalog-v2.json"
    catalog = json.loads(path.read_bytes())
    spec = next(a for a in catalog if a["prefix"] == "pink_beb1sa")
    images = {}
    with ZipFile(path.parent / "pink-line.zip", "w") as archive:
        for i, key in enumerate(spec["keys"][:138]):
            tile = images[key] = draw(key, i)
            buf = BytesIO()
            tile.save(buf, format="PNG")
            name = f"{i:03}.png"
            archive.writestr(ZipInfo(name), buf.getvalue())
            spec["items"][i][0] = "pink-line.zip!" + name
    preview(images)
    path.write_text(
        json.dumps(catalog, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )


if __name__ == "__main__":
    build()
