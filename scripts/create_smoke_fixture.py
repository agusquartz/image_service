#!/usr/bin/env python3
"""Create a deterministic, noisy PNG fixture using only Python's stdlib."""

import random
import struct
import sys
import zlib
from pathlib import Path


def png_chunk(kind: bytes, data: bytes) -> bytes:
    checksum = zlib.crc32(kind + data) & 0xFFFFFFFF
    return struct.pack(">I", len(data)) + kind + data + struct.pack(">I", checksum)


def main() -> None:
    if len(sys.argv) not in (2, 4):
        raise SystemExit(f"usage: {sys.argv[0]} OUTPUT.png [WIDTH HEIGHT]")

    width, height = (128, 96) if len(sys.argv) == 2 else map(int, sys.argv[2:4])
    if width < 1 or height < 1:
        raise SystemExit("WIDTH and HEIGHT must be positive")
    rng = random.Random(20261202)
    rows = b"".join(bytes((0,)) + rng.randbytes(width * 3) for _ in range(height))
    png = b"\x89PNG\r\n\x1a\n"
    png += png_chunk(b"IHDR", struct.pack(">IIBBBBB", width, height, 8, 2, 0, 0, 0))
    png += png_chunk(b"IDAT", zlib.compress(rows))
    png += png_chunk(b"IEND", b"")
    Path(sys.argv[1]).write_bytes(png)


if __name__ == "__main__":
    main()
