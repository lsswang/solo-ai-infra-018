"""压测编排：两种工况各三轮 + 崩溃恢复一致性证据。

工况：
1. 1 B 分块（每字节一次 feed）；
2. 每块 1024–24576 B 随机成段（种子固定，可复演）。

每轮硬约束：墙钟 ≤ 25 s、峰值 RSS ≤ 96 MiB。
另做一次“崩溃 -> 重放 -> 按恢复范围续传”的对照，验证恢复后汇总摘要
与一次跑完完全相同，且先前结算过的行没有被二次扣减。
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile

MODES = ("1b", "sized")
ROUNDS = 3
TIME_LIMIT_MS = 25_000
RSS_LIMIT_KB = 96 * 1024


def _invoke(workdir: str, wal: str, mode: str, round_idx: int,
            crash_at: float | None = None, resume: bool = False) -> dict:
    cmd = [sys.executable, "-m", "bore_daily.bench_worker", wal, mode, str(round_idx)]
    if crash_at is not None:
        cmd += ["--crash-at", str(crash_at)]
    if resume:
        cmd += ["--resume"]
    proc = subprocess.run(cmd, cwd=workdir, check=True, capture_output=True, text=True)
    return json.loads(proc.stdout.strip())


def main() -> int:
    workdir = tempfile.mkdtemp(prefix="bore_bench_")
    report: list[dict] = []
    failures: list[str] = []

    for mode in MODES:
        for round_idx in range(ROUNDS):
            wal = os.path.join(workdir, f"{mode}-{round_idx}.log")
            r = _invoke(workdir, wal, mode, round_idx)
            r["ok_time"] = r["elapsed_ms"] <= TIME_LIMIT_MS
            r["ok_rss"] = r["maxrss_kb"] <= RSS_LIMIT_KB
            r["ok_bytes"] = r["bytes_read"] == r["input_bytes"]
            if not r["ok_time"]:
                failures.append(f"{mode}#{round_idx} 超时 {r['elapsed_ms']}ms")
            if not r["ok_rss"]:
                failures.append(f"{mode}#{round_idx} RSS {r['maxrss_kb']}KB 超限")
            if not r["ok_bytes"]:
                failures.append(f"{mode}#{round_idx} 读字节 {r['bytes_read']}!={r['input_bytes']}")
            report.append(r)

    # 同工况三轮结果必须逐决定一致（确定性复演）
    for mode in MODES:
        rows = [r for r in report if r["mode"] == mode]
        digests = {r["summary_digest"] for r in rows}
        if len(digests) != 1:
            failures.append(f"{mode} 三轮摘要不一致: {digests}")
    # 两种工况之间也必须得到同一汇总（分段无关性）
    cross = {r["summary_digest"] for r in report}
    if len(cross) != 1:
        failures.append(f"两工况摘要不一致: {cross}")

    # 崩溃恢复证据：17% 处杀掉 -> 重放 WAL -> 从 resume_position 续传
    crash_wal = os.path.join(workdir, "crash.log")
    c1 = _invoke(workdir, crash_wal, "sized", 0, crash_at=0.17)
    c2 = _invoke(workdir, crash_wal, "sized", 0, crash_at=0.17, resume=True)
    baseline = report[0]
    recovery_ok = (
        c2["summary_digest"] == baseline["summary_digest"]
        and c2["summaries"] == baseline["summaries"]
        and c2["decisions"] == baseline["decisions"]
        and c1["resume_position"] > 0
    )
    if not recovery_ok:
        failures.append("崩溃恢复后汇总/决定数与基线不一致")

    result = {
        "rounds": report,
        "recovery": {
            "crash_resume_position": c1["resume_position"],
            "resume_bytes_read": c2["bytes_read"],
            "baseline_digest": baseline["summary_digest"],
            "resumed_digest": c2["summary_digest"],
            "decisions_baseline": baseline["decisions"],
            "decisions_resumed": c2["decisions"],
            "ok": recovery_ok,
        },
        "failures": failures,
        "limits": {"time_ms": TIME_LIMIT_MS, "rss_kb": RSS_LIMIT_KB},
        "workdir": workdir,
    }
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
