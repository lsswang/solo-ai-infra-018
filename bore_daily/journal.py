"""只追加结算日志（WAL）与崩溃恢复。

每个被服务接受处理的输入行（含被拒绝的决定和坏行诊断）都按顺序落盘，
重启时重放即可重建全部工程日状态。文件中每条目是一行 JSON：

- {"kind": "decision", ...}  一条结算决定
- {"kind": "diag", ...}      一条坏行/残行诊断
- {"kind": "checkpoint", ...} 含最近一条完整行之后的绝对流位置

崩溃可能留下半条 JSON（没有结束换行）。打开时把这种残缺尾行确定性地
截掉——它对应的输入字节会在恢复后由设备重传，绝不重复结算。
"""

from __future__ import annotations

import json
import os
from typing import Any, Iterator


class Journal:
    def __init__(self, path: str, fsync: bool = False) -> None:
        self.path = path
        self.fsync = fsync
        self._trim_torn_tail()
        self._fh = open(path, "ab", buffering=0)

    def _trim_torn_tail(self) -> None:
        if not os.path.exists(self.path):
            return
        with open(self.path, "rb") as fh:
            data = fh.read()
        last_nl = data.rfind(b"\n")
        good_len = last_nl + 1  # 无换行时为 0：整个文件都是残尾
        if good_len != len(data):
            with open(self.path, "r+b") as fh:
                fh.truncate(good_len)

    def append(self, entry: dict[str, Any]) -> None:
        payload = json.dumps(entry, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        self._fh.write(payload + b"\n")
        if self.fsync:
            self._fh.flush()
            os.fsync(self._fh.fileno())

    def replay(self) -> Iterator[dict[str, Any]]:
        with open(self.path, "rb") as fh:
            for line in fh:
                if not line.endswith(b"\n"):
                    # 打开时已截过残尾；防御性跳过。
                    continue
                yield json.loads(line.decode("utf-8"))

    def close(self) -> None:
        try:
            self._fh.flush()
            if self.fsync:
                os.fsync(self._fh.fileno())
        finally:
            self._fh.close()

    def __enter__(self) -> "Journal":
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()
