"""Generate contact sheets from the active Glamour catalog without modifying assets."""
import json
from io import BytesIO
from pathlib import Path
from zipfile import ZipFile

from PIL import Image

ROOT = Path(__file__).resolve().parents[1] / "design_packs"


def preview():
    catalog = json.loads((ROOT / "catalog-v2.json").read_bytes())
    spec = next(a for a in catalog if a["prefix"] == "glamour_beb1sa")
    images = {}
    for key, (path, _) in zip(spec["keys"], spec["items"], strict=True):
        archive, member = path.split("!")
        with ZipFile(ROOT / archive) as z:
            images[key] = Image.open(BytesIO(z.read(member))).convert("RGBA")
    for name, keys, columns, side in (
        ("glamour", spec["order"], 20, 58),
        ("glamour-detail", "удфдфдфАаБбВвГгЁёДдУуФфЯяAaBbCcDd01", 7, 100),
    ):
        size = side + 6
        rows = (len(keys) + columns - 1) // columns
        sheet = Image.new("RGB", (columns * size + 32, rows * size + 32), "#131e2d")
        for j, key in enumerate(keys):
            im = images[key].resize((side, side), Image.Resampling.LANCZOS)
            sheet.paste(im, (19 + j % columns * size, 19 + j // columns * size), im)
        sheet.save(ROOT.parent / "docs" / (name + ".png"))


if __name__ == "__main__":
    preview()
