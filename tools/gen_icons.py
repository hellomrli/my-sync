#!/usr/bin/env python3
"""生成桌面端打包所需图标（PNG / ICO / ICNS），无第三方依赖。

用法：python3 tools/gen_icons.py
"""

import os
import struct
import zlib

OUT = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "apps", "desktop", "src-tauri", "icons")


def render(size: int) -> bytes:
    """返回 RGBA 原始像素（逐行，无 filter 前缀由调用方加）。"""
    s = float(size)
    cx = cy = s / 2.0
    px = []
    for y in range(size):
        row = bytearray()
        for x in range(size):
            # 3x3 超采样抗锯齿
            acc = [0.0, 0.0, 0.0, 0.0]
            for sy in range(3):
                for sx in range(3):
                    fx = x + (sx + 0.5) / 3.0
                    fy = y + (sy + 0.5) / 3.0
                    r, g, b, a = sample(fx, fy, cx, cy, s)
                    a = a / 255.0
                    acc[0] += r * a
                    acc[1] += g * a
                    acc[2] += b * a
                    acc[3] += a
            n = 9.0
            a = acc[3] / n
            if a <= 0.001:
                row += b"\x00\x00\x00\x00"
            else:
                row += bytes(
                    (
                        int(acc[0] / acc[3]),
                        int(acc[1] / acc[3]),
                        int(acc[2] / acc[3]),
                        int(a * 255),
                    )
                )
        px.append(bytes(row))
    return b"".join(b"\x00" + r for r in px)


def sample(x: float, y: float, cx: float, cy: float, s: float):
    dx = (x - cx) / s
    dy = (y - cy) / s
    # 圆角方块
    half = 0.46
    radius = 0.20
    ax, ay = abs(dx), abs(dy)
    if ax > half or ay > half:
        return (0, 0, 0, 0)
    # 圆角裁切
    qx, qy = ax - (half - radius), ay - (half - radius)
    if qx > 0 and qy > 0 and (qx * qx + qy * qy) > radius * radius:
        return (0, 0, 0, 0)

    dist = (dx * dx + dy * dy) ** 0.5
    # 底：竖向渐变
    t = (dy + half) / (2 * half)
    bg = (int(20 + 6 * (1 - t)), int(24 + 8 * (1 - t)), int(33 + 10 * (1 - t)), 255)

    if 0.285 < dist < 0.345:
        return (91, 140, 255, 255)
    if 0.165 < dist < 0.225:
        return (53, 194, 143, 255)
    if dist < 0.055:
        return (231, 235, 243, 255)
    return bg


def png_bytes(size: int) -> bytes:
    raw = render(size)

    def chunk(tag: bytes, data: bytes) -> bytes:
        return (
            struct.pack(">I", len(data))
            + tag
            + data
            + struct.pack(">I", zlib.crc32(tag + data) & 0xFFFFFFFF)
        )

    return (
        b"\x89PNG\r\n\x1a\n"
        + chunk(b"IHDR", struct.pack(">IIBBBBB", size, size, 8, 6, 0, 0, 0))
        + chunk(b"IDAT", zlib.compress(raw, 9))
        + chunk(b"IEND", b"")
    )


def write_ico(path: str, sizes):
    images = [(s, png_bytes(s)) for s in sizes]
    header = struct.pack("<HHH", 0, 1, len(images))
    offset = 6 + 16 * len(images)
    entries = b""
    blobs = b""
    for size, data in images:
        w = 0 if size >= 256 else size
        h = 0 if size >= 256 else size
        entries += struct.pack("<BBBBHHII", w, h, 0, 0, 1, 32, len(data), offset)
        offset += len(data)
        blobs += data
    with open(path, "wb") as f:
        f.write(header + entries + blobs)


def write_icns(path: str, sizes):
    # PNG-capable ICNS 类型
    types = {128: b"ic07", 256: b"ic08", 512: b"ic09", 1024: b"ic10"}
    body = b""
    for size in sizes:
        data = png_bytes(size)
        tag = types[size]
        body += tag + struct.pack(">I", len(data) + 8) + data
    with open(path, "wb") as f:
        f.write(b"icns" + struct.pack(">I", len(body) + 8) + body)


def main():
    os.makedirs(OUT, exist_ok=True)
    for size, name in [(32, "32x32.png"), (128, "128x128.png"), (256, "128x128@2x.png"), (512, "icon.png")]:
        with open(os.path.join(OUT, name), "wb") as f:
            f.write(png_bytes(size))
        print("wrote", name, size)
    write_ico(os.path.join(OUT, "icon.ico"), [16, 32, 48, 64, 128, 256])
    print("wrote icon.ico")
    write_icns(os.path.join(OUT, "icon.icns"), [128, 256, 512, 1024])
    print("wrote icon.icns")


if __name__ == "__main__":
    main()
