"""Regenerate the README GIFs. Run: python scripts/make_readme_gifs.py"""
from pathlib import Path

from PIL import Image, ImageDraw, ImageFont

OUT = Path(__file__).resolve().parent.parent / "docs" / "assets"
W, H = 960, 420
BG = (13, 13, 20)
BOX = (10, 10, 26)
ACCENT = (250, 204, 21)
TEXT = (240, 240, 235)
MUTED = (170, 170, 180)


def font(size, bold=False):
    names = [
        "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf" if bold
        else "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf",
        "/usr/share/fonts/truetype/liberation/LiberationSans-Bold.ttf" if bold
        else "/usr/share/fonts/truetype/liberation/LiberationSans-Regular.ttf",
    ]
    for name in names:
        try:
            return ImageFont.truetype(name, size)
        except OSError:
            continue
    return ImageFont.load_default()


def wrap(draw, text, fnt, width):
    lines, line = [], ""
    for word in text.split():
        trial = f"{line} {word}".strip()
        if draw.textlength(trial, font=fnt) <= width:
            line = trial
        else:
            lines.append(line)
            line = word
    if line:
        lines.append(line)
    return lines


def frame(title, steps, active, caption):
    img = Image.new("RGB", (W, H), BG)
    d = ImageDraw.Draw(img)
    d.text((W // 2, 34), title, font=font(26, True), fill=ACCENT, anchor="mm")
    n = len(steps)
    bw, gap, y, bh = 158, 18, 110, 150
    total = n * bw + (n - 1) * gap
    x = (W - total) // 2
    for i, (head, body) in enumerate(steps):
        lit = i <= active
        d.rounded_rectangle([x, y, x + bw, y + bh], 10, fill=BOX,
                            outline=ACCENT if lit else (70, 70, 85), width=3 if i == active else 1)
        d.text((x + bw // 2, y + 26), head, font=font(17, True),
               fill=ACCENT if lit else MUTED, anchor="mm")
        ty = y + 56
        for line in wrap(d, body, font(14), bw - 18):
            d.text((x + bw // 2, ty), line, font=font(14),
                   fill=TEXT if lit else MUTED, anchor="mm")
            ty += 19
        if i < n - 1:
            ay = y + bh // 2
            d.line([x + bw + 2, ay, x + bw + gap - 2, ay], fill=ACCENT, width=3)
            d.polygon([(x + bw + gap - 2, ay), (x + bw + gap - 10, ay - 5),
                       (x + bw + gap - 10, ay + 5)], fill=ACCENT)
        x += bw + gap
    for j, line in enumerate(wrap(d, caption, font(18), W - 120)):
        d.text((W // 2, 320 + j * 26), line, font=font(18), fill=TEXT, anchor="mm")
    d.text((W // 2, H - 24), "github.com/itsnikhile/realtime-analytics-platform",
           font=font(13), fill=MUTED, anchor="mm")
    return img


def save(name, title, steps, captions):
    frames = [frame(title, steps, i, captions[i]) for i in range(len(steps))]
    frames.append(frames[-1])
    OUT.mkdir(parents=True, exist_ok=True)
    frames[0].save(OUT / name, save_all=True, append_images=frames[1:],
                   duration=[900] * (len(frames) - 1) + [2200], loop=0)
    print("wrote", OUT / name)


if __name__ == "__main__":
    save(
        "how-it-works.gif",
        "How it works",
        [
            ("Producer", "synthetic events: page views, clicks, purchases"),
            ("Kafka", "topic analytics.events.raw, keyed by user"),
            ("Processor", "buffers events, flushes every 10k or 5 seconds"),
            ("ClickHouse", "MergeTree table, monthly partitions, 90 day TTL"),
            ("Rollups", "hourly stats and daily active users views"),
        ],
        [
            "A producer generates synthetic analytics events.",
            "Events land on a Kafka topic, keyed by user id.",
            "The processor batches them instead of inserting one by one.",
            "Batches go into a ClickHouse MergeTree table built for time series scans.",
            "Materialized views keep hourly and daily rollups up to date.",
        ],
    )
    save(
        "offset-safety.gif",
        "No silent data loss",
        [
            ("Buffer", "events collect in memory"),
            ("Insert", "batch written to ClickHouse first"),
            ("Commit", "Kafka offset committed only after insert"),
            ("On failure", "buffer kept, offset untouched"),
            ("Redelivery", "Kafka sends the events again"),
        ],
        [
            "Events collect in a buffer before anything is committed.",
            "The batch is inserted into ClickHouse first.",
            "Only then does the processor commit the Kafka offset.",
            "If the insert fails, the buffer stays and nothing is committed.",
            "Kafka redelivers, so events are not lost in a crash.",
        ],
    )
