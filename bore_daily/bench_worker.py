"""压测 worker：在独立进程里复演一轮，输出 JSON 指标。

用法：
    python -m bore_daily.bench_worker <wal路径> <模式: 1b|sized> <轮次> \
        [--crash-at 0.17] [--resume]

指标：
- ttft_ms          首个有效行从首字节到进预览的等待时间
- elapsed_ms       整轮处理墙钟时间（须 ≤ 25000 ms）
- bytes_read       真实读到的字节数（与生成器字节数对齐）
- maxrss_kb        本进程峰值 RSS（须 ≤ 96 MiB = 98304 KiB）
- summaries        各工程日汇总与摘要，供恢复后比对
- resume_position  恢复所需输入范围（已结算完整行之后的字节位置）
"""

from __future__ import annotations

import json
import random
import resource
import sys
import time

from .benchgen import chunk_1b, chunk_sized, generate
from .journal import Journal
from .protocol import Decoder
from .service import PREVIEW_DECISIONS, DailyService


def _chunks(data: bytes, mode: str, round_idx: int):
    if mode == "1b":
        return chunk_1b(data)
    return chunk_sized(data, random.Random(7700 + round_idx))


def run(wal_path: str, mode: str, round_idx: int, crash_at: float | None,
        resume: bool) -> dict:
    data, meta = generate()
    first_preview: list[float] = []

    journal = Journal(wal_path)
    svc = DailyService(journal, on_preview=lambda d: first_preview.append(time.perf_counter()))

    # 恢复模式：只重放崩溃点之后的输入范围，证明不会二次扣减。
    # 续传字节的绝对偏移从 resume_position 起算，解码器必须带同一基准，
    # 否则重放的完整行会被当成偏移 0 的“新行”而无法命中幂等去重。
    # 恢复轮不再二次崩溃，把剩余流一次跑完。
    start_pos = svc.resume_position if resume else 0
    dec = Decoder(base_offset=start_pos)
    stream = data[start_pos:]
    crash_byte = None if resume else (
        int(len(stream) * crash_at) if crash_at is not None else None
    )

    t0 = time.perf_counter()
    bytes_read = 0
    for chunk in _chunks(stream, mode, round_idx):
        if crash_byte is not None and bytes_read + len(chunk) >= crash_byte:
            # 模拟进程在写穿 WAL 前被杀：只处理到崩溃点，残行不结算。
            svc.feed(chunk[: max(0, crash_byte - bytes_read)], dec)
            bytes_read = crash_byte
            break
        svc.feed(chunk, dec)
        bytes_read += len(chunk)
    if crash_byte is None:
        svc.finish(dec)
    t1 = time.perf_counter()
    journal.close()

    rusage = resource.getrusage(resource.RUSAGE_SELF)
    days = sorted({f"D{i:02d}" for i in range(6)})
    summaries = {d: svc.summary(d) for d in days}

    # 自检：在线状态与“新进程重放同一 WAL”的状态必须逐字段一致。
    replay = DailyService(Journal(wal_path))
    replay_summaries = {d: replay.summary(d) for d in days}
    replay_match = replay_summaries == summaries

    digest_blob = json.dumps(summaries, sort_keys=True, ensure_ascii=False)
    import hashlib

    return {
        "mode": mode,
        "round": round_idx,
        "resume": resume,
        "elapsed_ms": round((t1 - t0) * 1000, 2),
        "ttft_ms": round((first_preview[0] - t0) * 1000, 3) if first_preview else None,
        "bytes_read": bytes_read,
        "stream_bytes": len(stream),
        "input_bytes": meta["bytes"],
        "avg_body": round(meta["avg_body"], 2),
        "lines": meta["lines"],
        "maxrss_kb": rusage.ru_maxrss,
        "resume_position": svc.resume_position,
        "decisions": len(svc.decisions),
        "diagnostics": len(svc.diagnostics),
        "summary_digest": hashlib.sha256(digest_blob.encode()).hexdigest()[:16],
        "replay_match": replay_match,
        "summaries": summaries,
    }


def main(argv: list[str]) -> int:
    wal_path, mode, round_idx = argv[1], argv[2], int(argv[3])
    crash_at = None
    resume = False
    if "--crash-at" in argv:
        crash_at = float(argv[argv.index("--crash-at") + 1])
    if "--resume" in argv:
        resume = True
    result = run(wal_path, mode, round_idx, crash_at, resume)
    print(json.dumps(result, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
