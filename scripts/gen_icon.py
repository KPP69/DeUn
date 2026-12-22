"""Generate DeUn geometric 'De' + 3-bar app icons (binaries, not committed).

Writes src-tauri/icons/icon.png (512x512) and src-tauri/icons/icon.ico
(256x256 PNG embedded in an ICO container, required by tauri-build on
Windows for the .exe resource file). Pure stdlib, no Pillow needed.
"""
import math
import pathlib
import struct
import zlib

root = pathlib.Path(__file__).resolve().parent.parent
icons_dir = root / "src-tauri" / "icons"
icons_dir.mkdir(parents=True, exist_ok=True)

# Matte Carbon universal app icon palette (viewBox 112x112):
BG_TL = (27, 30, 34)        # #1B1E22 top-left gradient stop
BG_BR = (21, 23, 26)        # #15171A bottom-right gradient stop
BORDER_RGB = (60, 67, 76)   # #3C434C outer border
FG_RGB = (214, 217, 212)    # #D6D9D4 soft warm silver 'De'
BAR1_RGB = (136, 141, 147)  # #888D93 muted slate bar
BAR2_RGB = (194, 152, 86)   # #C29856 matte ochre-gold bar
BAR3_L = (96, 152, 166)     # #6098A6 matte teal gradient start
BAR3_R = (110, 165, 178)    # #6EA5B2 matte teal gradient end


def _cubic(p0, p1, p2, p3, steps=24):
    pts = []
    for i in range(1, steps + 1):
        t = i / steps
        mt = 1.0 - t
        x = mt**3 * p0[0] + 3 * mt**2 * t * p1[0] + 3 * mt * t**2 * p2[0] + t**3 * p3[0]
        y = mt**3 * p0[1] + 3 * mt**2 * t * p1[1] + 3 * mt * t**2 * p2[1] + t**3 * p3[1]
        pts.append((x, y))
    return pts


def _build_de_contours():
    """Exact polygonized contours matching the approved SVG paths (112x112 space)."""
    contours = []

    # D outer: M24 27 H38 C50 27 57 34.5 57 47.5 C57 60.5 50 68 38 68 H24 Z
    c = [(24.0, 27.0), (38.0, 27.0)]
    c += _cubic((38.0, 27.0), (50.0, 27.0), (57.0, 34.5), (57.0, 47.5))
    c += _cubic((57.0, 47.5), (57.0, 60.5), (50.0, 68.0), (38.0, 68.0))
    c.append((24.0, 68.0))
    contours.append(c)

    # D inner hole: M33.5 36 V59 H37.8 C44 59 47 54.8 47 47.5 C47 40.2 44 36 37.8 36 Z
    c = [(33.5, 36.0), (33.5, 59.0), (37.8, 59.0)]
    c += _cubic((37.8, 59.0), (44.0, 59.0), (47.0, 54.8), (47.0, 47.5))
    c += _cubic((47.0, 47.5), (47.0, 40.2), (44.0, 36.0), (37.8, 36.0))
    contours.append(c)

    # e outer:
    # M84.5 53.5 H68.2 C69 57.8 72.3 60.4 77.2 60.4 C80.4 60.4 82.8 59.3 84.6 57.6
    # L88.8 62.6 C85.8 66 81.6 68 76.2 68 C66.2 68 60 61.3 60 51.4
    # C60 41.7 66.2 35 75.5 35 C84.5 35 89.8 41.4 89.8 50.6
    # C89.8 51.7 89.7 52.7 89.5 53.5 Z
    c = [(84.5, 53.5), (68.2, 53.5)]
    c += _cubic((68.2, 53.5), (69.0, 57.8), (72.3, 60.4), (77.2, 60.4))
    c += _cubic((77.2, 60.4), (80.4, 60.4), (82.8, 59.3), (84.6, 57.6))
    c.append((88.8, 62.6))
    c += _cubic((88.8, 62.6), (85.8, 66.0), (81.6, 68.0), (76.2, 68.0))
    c += _cubic((76.2, 68.0), (66.2, 68.0), (60.0, 61.3), (60.0, 51.4))
    c += _cubic((60.0, 51.4), (60.0, 41.7), (66.2, 35.0), (75.5, 35.0))
    c += _cubic((75.5, 35.0), (84.5, 35.0), (89.8, 41.4), (89.8, 50.6))
    c += _cubic((89.8, 50.6), (89.8, 51.7), (89.7, 52.7), (89.5, 53.5))
    contours.append(c)

    # e inner hole: M68.3 47.2 H81.4 C81.1 43.2 78.7 41 75.2 41 C71.6 41 69 43.2 68.3 47.2 Z
    c = [(68.3, 47.2), (81.4, 47.2)]
    c += _cubic((81.4, 47.2), (81.1, 43.2), (78.7, 41.0), (75.2, 41.0))
    c += _cubic((75.2, 41.0), (71.6, 41.0), (69.0, 43.2), (68.3, 47.2))
    contours.append(c)

    return contours


DE_CONTOURS = _build_de_contours()


def _lerp_rgb(c0, c1, t: float):
    t = max(0.0, min(1.0, t))
    return (
        round(c0[0] + (c1[0] - c0[0]) * t),
        round(c0[1] + (c1[1] - c0[1]) * t),
        round(c0[2] + (c1[2] - c0[2]) * t),
    )


def _rounded_rect_sdf(px: float, py: float, hx: float, hy: float, r: float) -> float:
    qx = abs(px) - (hx - r)
    qy = abs(py) - (hy - r)
    return math.hypot(max(qx, 0.0), max(qy, 0.0)) + min(max(qx, qy), 0.0) - r


def _rasterize_contours_into(rows, size: int, contours, fg_rgb):
    """4x4 supersampled scanline rasterizer (even-odd rule) over De bounding box."""
    scale = size / 112.0
    # Build scaled edge list (y0 < y1)
    edges = []
    min_y = size
    max_y = 0
    for pts in contours:
        n = len(pts)
        for i in range(n):
            x0, y0 = pts[i][0] * scale, pts[i][1] * scale
            x1, y1 = pts[(i + 1) % n][0] * scale, pts[(i + 1) % n][1] * scale
            if abs(y1 - y0) < 1e-9:
                continue
            if y0 > y1:
                x0, y0, x1, y1 = x1, y1, x0, y0
            edges.append((y0, y1, x0, (x1 - x0) / (y1 - y0)))
            if y0 < min_y:
                min_y = y0
            if y1 > max_y:
                max_y = y1

    y_start = max(0, int(math.floor(min_y)))
    y_end = min(size - 1, int(math.ceil(max_y)))
    sub_offsets = (0.125, 0.375, 0.625, 0.875)
    fr, fg, fb = fg_rgb

    for y in range(y_start, y_end + 1):
        # Accumulate horizontal coverage per pixel across 4 sub-scanlines
        cov_row = {}
        for sy in sub_offsets:
            yy = y + sy
            xs = []
            for y0, y1, x0, inv_slope in edges:
                if y0 <= yy < y1:
                    xs.append(x0 + (yy - y0) * inv_slope)
            if not xs:
                continue
            xs.sort()
            for i in range(0, len(xs) - 1, 2):
                xa, xb = xs[i], xs[i + 1]
                ix0 = max(0, int(math.floor(xa)))
                ix1 = min(size - 1, int(math.floor(xb)))
                if ix0 == ix1:
                    cov_row[ix0] = cov_row.get(ix0, 0.0) + (xb - xa) * 0.25
                else:
                    cov_row[ix0] = cov_row.get(ix0, 0.0) + (ix0 + 1.0 - xa) * 0.25
                    for x in range(ix0 + 1, ix1):
                        cov_row[x] = cov_row.get(x, 0.0) + 0.25
                    cov_row[ix1] = cov_row.get(ix1, 0.0) + (xb - ix1) * 0.25

        if not cov_row:
            continue
        row = rows[y]
        for x, a in cov_row.items():
            if a <= 0.0:
                continue
            off = x * 4
            if a >= 0.999:
                row[off] = fr
                row[off + 1] = fg
                row[off + 2] = fb
            else:
                inv = 1.0 - a
                row[off] = round(fr * a + row[off] * inv)
                row[off + 1] = round(fg * a + row[off + 1] * inv)
                row[off + 2] = round(fb * a + row[off + 2] * inv)


def png_bytes(size: int) -> bytes:
    scale = size / 112.0
    half = 54.0 * scale
    radius = 26.0 * scale
    border_w = 2.5 * scale
    cx = (size - 1) / 2.0
    cy = (size - 1) / 2.0
    br_r, br_g, br_b = BORDER_RGB

    # 1. Base rounded square with diagonal gradient + anti-aliased border
    rows = []
    for y in range(size):
        row = bytearray(size * 4)
        py = y - cy
        ty = y / max(1, size - 1)
        for x in range(size):
            px = x - cx
            d = _rounded_rect_sdf(px, py, half, half, radius)
            if d > 0.75:
                continue
            t = 0.5 * (x / max(1, size - 1) + ty)
            bg_r, bg_g, bg_b = _lerp_rgb(BG_TL, BG_BR, t)
            off = x * 4
            if d > -0.75:
                cov = max(0.0, min(1.0, 0.5 - d / 1.5))
                row[off] = br_r
                row[off + 1] = br_g
                row[off + 2] = br_b
                row[off + 3] = round(255 * cov)
            elif d > -border_w + 0.75:
                row[off] = br_r
                row[off + 1] = br_g
                row[off + 2] = br_b
                row[off + 3] = 255
            elif d > -border_w - 0.75:
                cov = max(0.0, min(1.0, (d + border_w + 0.75) / 1.5))
                inv = 1.0 - cov
                row[off] = round(br_r * cov + bg_r * inv)
                row[off + 1] = round(br_g * cov + bg_g * inv)
                row[off + 2] = round(br_b * cov + bg_b * inv)
                row[off + 3] = 255
            else:
                row[off] = bg_r
                row[off + 1] = bg_g
                row[off + 2] = bg_b
                row[off + 3] = 255
        rows.append(row)

    # 2. Geometric 'De' letterforms (4x4 supersampled scanline fill)
    _rasterize_contours_into(rows, size, DE_CONTOURS, FG_RGB)

    # 3. Three rounded-pill status bars below 'De' (y=79..86, rx=3.5)
    bars = (
        (24.0, 22.0, BAR1_RGB, BAR1_RGB),
        (50.0, 16.0, BAR2_RGB, BAR2_RGB),
        (70.0, 19.0, BAR3_L, BAR3_R),
    )
    bar_cy = 82.5 * scale
    bar_hy = 3.5 * scale
    bar_r = 3.5 * scale
    by0 = max(0, int(math.floor(bar_cy - bar_hy - 1.5)))
    by1 = min(size - 1, int(math.ceil(bar_cy + bar_hy + 1.5)))

    for bx, bw, c_left, c_right in bars:
        bar_cx = (bx + bw * 0.5) * scale
        bar_hx = (bw * 0.5) * scale
        bx0 = max(0, int(math.floor(bar_cx - bar_hx - 1.5)))
        bx1 = min(size - 1, int(math.ceil(bar_cx + bar_hx + 1.5)))
        span = max(1.0, bw * scale)
        x_left = bx * scale
        for y in range(by0, by1 + 1):
            row = rows[y]
            py = y - bar_cy
            for x in range(bx0, bx1 + 1):
                d = _rounded_rect_sdf(x - bar_cx, py, bar_hx, bar_hy, bar_r)
                if d > 0.75:
                    continue
                cr, cg, cb = _lerp_rgb(c_left, c_right, (x - x_left) / span)
                off = x * 4
                if d <= -0.75:
                    row[off] = cr
                    row[off + 1] = cg
                    row[off + 2] = cb
                else:
                    a = max(0.0, min(1.0, 0.5 - d / 1.5))
                    inv = 1.0 - a
                    row[off] = round(cr * a + row[off] * inv)
                    row[off + 1] = round(cg * a + row[off + 1] * inv)
                    row[off + 2] = round(cb * a + row[off + 2] * inv)

    raw = b"".join(b"\x00" + bytes(r) for r in rows)

    def chunk(tag: bytes, data: bytes) -> bytes:
        c = struct.pack(">I", len(data)) + tag + data
        return c + struct.pack(">I", zlib.crc32(tag + data) & 0xFFFFFFFF)

    return (
        b"\x89PNG\r\n\x1a\n"
        + chunk(b"IHDR", struct.pack(">IIBBBBB", size, size, 8, 6, 0, 0, 0))
        + chunk(b"IDAT", zlib.compress(raw, level=6))
        + chunk(b"IEND", b"")
    )


png_path = icons_dir / "icon.png"
png_path.write_bytes(png_bytes(512))
print(f"wrote {png_path}")

# ICO container with a single PNG-compressed 256x256 image.
# Width/height bytes of 0 mean 256.
ico_png = png_bytes(256)
header = struct.pack("<HHH", 0, 1, 1)
entry = struct.pack(
    "<BBBBHHII",
    0,  # width = 256
    0,  # height = 256
    0,  # palette colors
    0,  # reserved
    1,  # color planes
    32,  # bits per pixel
    len(ico_png),
    len(header) + 16,  # offset of image data
)
ico_path = icons_dir / "icon.ico"
ico_path.write_bytes(header + entry + ico_png)
print(f"wrote {ico_path}")
