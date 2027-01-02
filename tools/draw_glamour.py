"""Offline build. Pillow, NumPy, scipy, Cormorant Garamond Bold and DejaVu Sans."""

from io import BytesIO
import json
from pathlib import Path
from zipfile import ZipFile, ZipInfo

import numpy as np
from PIL import Image, ImageDraw, ImageFont
from scipy.ndimage import distance_transform_edt, map_coordinates

ROOT = Path(__file__).resolve().parents[1] / "design_packs"
FONT = ImageFont.truetype("CormorantGaramond_700Bold.ttf", 420)
ICONS = ImageFont.truetype("DejaVuSans.ttf", 420)
Y, X = np.indices((400, 400), dtype=float)


# Ribbon strokes in a 100 × 120 design square. Each cubic is given by
# its two handles and the endpoint. Counterforms are drawn separately.
RIBBONS = {
    "B": [
        [
            (12, 5),
            (34, 5),
            (34, 28),
            (45, -12, 98, 1, 87, 29),
            (82, 41, 62, 47, 47, 52),
            (105, 34, 101, 108, 66, 117),
            (42, 122, 41, 75, 36, 64),
            (34, 118),
            (12, 118),
        ],
        [(35, 53), (37, 1, 69, 1, 66, 25), (65, 40, 47, 45, 35, 53)],
        [(38, 61), (77, 37, 77, 100, 66, 112), (51, 116, 54, 74, 38, 61)],
    ],
    "O": [
        [(50, 2), (109, 2, 109, 118, 50, 118), (-9, 118, -9, 2, 50, 2)],
        [(50, 6), (78, 6, 78, 114, 50, 114), (22, 114, 22, 6, 50, 6)],
        [(49, 88), (32, 64, 63, 54, 50, 30), (74, 55, 43, 68, 49, 88)],
    ],
    "o": [
        [(50, 8), (110, 8, 110, 116, 50, 116), (-10, 116, -10, 8, 50, 8)],
        [(50, 14), (80, 14, 80, 110, 50, 110), (20, 110, 20, 14, 50, 14)],
        [(50, 50), (59, 62), (50, 74), (41, 62)],
    ],
    "P": [
        [
            (10, 6),
            (34, 6),
            (34, 22),
            (49, -14, 99, 4, 91, 47),
            (84, 84, 51, 70, 42, 45),
            (35, 35),
            (35, 118),
            (10, 118),
        ],
        [(36, 28), (55, -10, 76, 24, 65, 57), (54, 74, 52, 36, 36, 28)],
    ],
    "R": [
        [
            (10, 6),
            (34, 6),
            (34, 22),
            (49, -14, 99, 4, 88, 36),
            (83, 52, 63, 58, 49, 59),
            (86, 61, 78, 96, 98, 118),
            (71, 118),
            (61, 104, 67, 66, 35, 60),
            (35, 118),
            (10, 118),
        ],
        [(36, 28), (59, -15, 85, 51, 36, 56)],
    ],
}


def ribbon(ch):
    paths = RIBBONS[ch.translate(str.maketrans("ВОоР", "BOoP"))]
    mask = Image.new("L", (500, 600))
    for j, path in enumerate(paths):
        pts = [np.array(path[0])]
        for part in path[1:]:
            if len(part) == 2:
                pts.append(np.array(part))
            else:
                a = pts[-1]
                b, c, d = np.array(part).reshape(3, 2)
                for t in np.linspace(0, 1, 60):
                    pts.append(
                        (1 - t) ** 3 * a
                        + 3 * (1 - t) ** 2 * t * b
                        + 3 * (1 - t) * t * t * c
                        + t**3 * d
                    )
        ImageDraw.Draw(mask).polygon(
            [tuple(p * 5) for p in pts],
            fill=0 if j and not (ch in "OoОо" and j == 2) else 255,
        )
    return mask


def draw(key, index):
    ch = key[-1]
    small = key.startswith("small:")
    face = ICONS if ch in "♥★☆✓✦✕" else FONT
    box = face.getbbox(ch)
    mask = Image.new("L", (800, 800))
    ImageDraw.Draw(mask).text(
        (15 - box[0], 15 - box[1]), ch, font=face, fill=255, stroke_width=3
    )
    if ch in "BOPRoВОоР":
        mask = ribbon(ch)
    mask = mask.crop(mask.getbbox())
    height = 87
    if small:
        height = 58
    elif ch.islower():
        height = 81 if ch in "фбёйіїbdfghjklpqty" else 66
    elif ch in "'‘’“”„\"°":
        height = 35
    elif ch in ":;":
        height = 58
    elif ch in "•":
        height = 33
    elif ch in ".,":
        height = 23
    w = min(79, height * mask.width / mask.height * 0.89)
    h = min(height, w * mask.height / mask.width * 1.32)
    if ch in "АA":
        w = 61
    if ch in "ф":
        w = 51
    bottom = 93 if ch.isalnum() or ch in ".,_„" else 50 + h / 2
    if ch in "'‘’“”\"°":
        bottom = 45
    u = (Y / 4 - bottom + h) / h
    # Bend the hairlines gently, with a different sweep on either side of the waist.
    bend = 1.65 * np.sin(2 * np.pi * u) if ch.isalpha() else 0
    v = (X / 4 - 50 + (u - 0.5) * h * 0.082 + bend) / w + 0.5
    shape = (
        map_coordinates(
            np.asarray(mask), [u * (mask.height - 1), v * (mask.width - 1)], order=1
        )
        > 110
    )
    inside = distance_transform_edt(shape) / 4
    outside = distance_transform_edt(~shape) / 4
    # Soft polished bevel and two narrow travelling reflections.
    phase = (Y + 0.38 * X) / 400 + index * 0.037
    shade = 243 + 9 * np.cos(phase * 14) - 48 * np.maximum(0, np.cos(phase * 19)) ** 10
    shade += 18 * np.sin(phase * 24) + 32 * np.exp(-(((inside - 1.6) / 0.7) ** 2))
    shade = np.where(shape, shade, np.where(outside < 0.46, 178, 98))
    alpha = np.where(shape, 255, np.where(outside < 0.85, 224, 0))
    if ch.isalnum():
        # Glints sit on ink, never on a detached rectangle.
        dist = (X - (252 + index % 4 * 26)) ** 2 + (Y - (bottom - h * 0.76) * 4) ** 2
        y, x = np.unravel_index(np.argmin(np.where(shape, dist, np.inf)), dist.shape)
        rays = np.maximum(0, 1 - np.abs(X - x) / 5 - np.abs(Y - y) / 25)
        rays = np.maximum(
            rays, np.maximum(0, 1 - np.abs(Y - y) / 5 - np.abs(X - x) / 19)
        )
        alpha = np.maximum(alpha, 255 * rays)
        shade = np.where(rays > 0, 255, shade)
    rgba = (
        np.stack((shade - 3, shade, shade + 5, alpha), axis=-1)
        .clip(0, 255)
        .astype("uint8")
    )
    return Image.fromarray(rgba).resize((100, 100), Image.Resampling.LANCZOS)


def put(archive, i, im):
    buf = BytesIO()
    im.save(buf, format="PNG")
    archive.writestr(ZipInfo(f"{i:03}.png"), buf.getvalue())


def build():
    legacy = json.loads((ROOT / "catalog.json").read_bytes())
    with ZipFile(ROOT / "fears2027.zip") as z, ZipFile(
        ROOT / "fears-small.zip", "w"
    ) as small:
        chars = json.loads(z.read("alphabet.json"))
        for i in range(10):
            im = Image.open(BytesIO(z.read(f"{59+i:03}.png"))).convert("RGBA")
            tile = Image.new("RGBA", (100, 100))
            tile.paste(im.resize((68, 68), Image.Resampling.LANCZOS), (16, 30))
            put(small, i, tile)
    slots = [137, 139, 141, 155, 156, 158, 159, 180, 182, 186]
    tiny = [f"small:{i}" for i in range(10)]
    modern = (
        chars[:69]
        + tiny
        + [c for i, c in enumerate(chars) if i >= 69 and i not in slots]
    )
    for spec in legacy:
        if spec["prefix"] == "fears_logo_beb1sa":
            continue
        keys = modern.copy()
        if spec["prefix"] in ("fears_to_fathom_beb1sa", "episode1_beb1sa"):
            keys = chars.copy()
            for j, i in enumerate(slots):
                keys[i] = tiny[j]
                if spec["prefix"] == "fears_to_fathom_beb1sa":
                    spec["items"][i] = [f"fears-small.zip!{j:03}.png", "🔢"]
        if spec["prefix"] == "glamour_beb1sa":
            with ZipFile(ROOT / "glamour-ivory.zip", "w") as z:
                for i, key in enumerate(keys):
                    put(z, i, draw(key, i))
                    spec["items"][i][0] = f"glamour-ivory.zip!{i:03}.png"
        spec["keys"] = keys
        spec["order"] = [c for cap in chars[:59] for c in (cap, cap.lower())]
        spec["order"] += [c for i in range(10) for c in (str(i), tiny[i])] + modern[
            138:
        ]
        assert sorted(keys) == sorted(spec["order"]) and len(set(keys)) == 200
    (ROOT / "catalog-v2.json").write_text(
        json.dumps(legacy, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )


def preview():
    spec = json.loads((ROOT / "catalog-v2.json").read_bytes())[-1]
    with ZipFile(ROOT / "glamour-ivory.zip") as archive:
        for name, count, columns, size in (
            ("glamour", 200, 16, 76),
            ("glamour-detail", 32, 8, 115),
        ):
            sheet = Image.new(
                "RGB",
                (columns * size + 32, ((count + columns - 1) // columns) * size + 32),
                "#192531",
            )
            for j, key in enumerate(spec["order"][:count]):
                i = spec["keys"].index(key)
                im = Image.open(BytesIO(archive.read(f"{i:03}.png")))
                side = min(100, size - 6)
                im = im.resize((side, side), Image.Resampling.LANCZOS)
                offset = 16 + (size - side) // 2
                sheet.paste(
                    im, (offset + j % columns * size, offset + j // columns * size), im
                )
            sheet.save(ROOT.parent / "docs" / (name + ".png"))


if __name__ == "__main__":
    build()
    preview()
