"""压测数据生成（确定性，可复演）。

约束：
- 不少于 30000 行；
- 正文平均不超过 180 B（不含换行）；
- 允许单行到 12 KiB（含一条贴近上限的长行）；
- 混入重送、同身份冲突、前向撤销、跨日同编号、坏行与残行场景；
- 固定种子，三轮复演输入逐字节相同。
"""

from __future__ import annotations

import json
import random

from bore_daily.protocol import MAX_LINE_BYTES

DAYS = [f"D{i:02d}" for i in range(6)]
DEVICES = ["A", "B"]


def _line(obj: dict) -> bytes:
    return (json.dumps(obj, ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8")


def generate(n: int = 30_000, seed: int = 20261210) -> bytes:
    rng = random.Random(seed)
    out = bytearray()
    body_total = 0
    line_count = 0

    def emit(obj: dict) -> bytes:
        nonlocal body_total, line_count
        line = _line(obj)
        body_total += len(line) - 1
        line_count += 1
        out.extend(line)
        return line

    for i in range(n):
        day = DAYS[i % len(DAYS)]
        device = DEVICES[rng.randrange(len(DEVICES))]
        hole = f"H{rng.randrange(200):03d}"
        seq = rng.randrange(50) + 1
        version = rng.randrange(3) + 1
        roll = rng.random()

        if roll < 0.78:
            kind = "measure" if rng.random() < 0.8 else "correct"
            emit({"type": kind, "day": day, "device": device, "hole": hole,
                  "seq": seq, "version": version, "distance": round(rng.uniform(0, 500), 3)})
        elif roll < 0.90:
            # 撤销：约一半引用已发版本，一半前向
            ref = version if rng.random() < 0.5 else None
            obj = {"type": "revoke", "day": day, "device": device, "hole": hole,
                   "seq": seq, "version": (rng.randrange(50) + 1)}
            if ref is not None:
                obj["ref_version"] = ref
            emit(obj)
        elif roll < 0.96:
            # 完全重送：再发一条此前的测量（靠身份+版本落到 DUP_VERSION）
            emit({"type": "measure", "day": day, "device": device, "hole": hole,
                  "seq": seq, "version": version, "distance": round(rng.uniform(0, 500), 3)})
        elif roll < 0.985:
            # 损坏 JSON 行：起始字节仍可定位，后续行不受影响
            line_count += 1
            bad = b'{"type":"measure","day":"' + day.encode() + b'","broken":,\n'
            body_total += len(bad) - 1
            out.extend(bad)
        else:
            # 跨日同编号：另一工程日写相同孔号/序号，身份不同
            other = DAYS[(DAYS.index(day) + 1) % len(DAYS)]
            emit({"type": "measure", "day": other, "device": device, "hole": hole,
                  "seq": seq, "version": version, "distance": round(rng.uniform(0, 500), 3)})

    # 一条贴近 12 KiB 上限的合法长行：用超长 hole 名撑到上限，不引入未知字段。
    head = b'{"type":"measure","day":"D00","device":"Z","hole":"'
    tail = b'","seq":1,"version":1,"distance":1.0}\n'
    fill = b"x" * (MAX_LINE_BYTES - len(head) - len(tail))
    long_line = head + fill + tail
    assert len(long_line) <= MAX_LINE_BYTES
    out.extend(long_line)
    body_total += len(long_line) - 1
    line_count += 1

    # 末尾故意留一个残行（无换行），断开时确定性记 RESIDUAL
    residual = b'{"type":"measure","day":"D00","device":"A","hole":"H999","seq":1,' \
               b'"version":1,"distance":9.0}'
    out.extend(residual)
    body_total += len(residual)
    line_count += 1

    meta = {
        "lines": line_count,
        "bytes": len(out),
        "avg_body": body_total / line_count,
        "max_line": MAX_LINE_BYTES,
    }
    assert meta["avg_body"] <= 180, meta
    return bytes(out), meta


def chunk_1b(data: bytes):
    for i in range(len(data)):
        yield data[i:i + 1]


def chunk_sized(data: bytes, rng: random.Random, lo: int = 1024, hi: int = 24576):
    pos = 0
    while pos < len(data):
        size = rng.randint(lo, hi)
        yield data[pos:pos + size]
        pos += size
