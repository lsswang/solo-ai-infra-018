"""按工程日持久结算的日报服务。

不变量：
1. 身份含工程日 (day, device, hole, seq)：跨日同编号永不串联；
2. 只有完整、协议有效的行会进入结算，半行留在成帧器缓冲里，汇总
   绝不会提前扣掉半行更正；
3. 工程日关闭后一切变更（测量/更正/撤销/重复重送）一律拒绝，历史
   查询保留关闭时的决定与汇总；
4. 所有决定与诊断按输入顺序进 WAL，重放结果与原进程逐决定一致。
"""

from __future__ import annotations

import hashlib
import json
import math
from dataclasses import dataclass, field
from typing import Callable

from .journal import Journal
from .protocol import (
    KIND_CORRECT,
    KIND_MEASURE,
    Decoder,
    ProtocolError,
    Record,
    parse_line,
)

# 决定代码。
ACC_MEASURE = "ACCEPT_MEASURE"        # 测量/更正成为当前有效版本
ACC_CORRECT = "ACCEPT_CORRECT"
DUP_VERSION = "DUPLICATE_VERSION"     # 同身份同版本完全重送
ID_CONFLICT = "IDENTITY_CONFLICT"     # 同身份同版本内容不一致
ACC_REVOKE = "ACCEPT_REVOKE"          # 撤销已确认有效的引用
DUP_REVOKE = "DUPLICATE_REVOKE"
REVOKE_CONFLICT = "REVOKE_CONFLICT"
FORWARD_REVOKE = "FORWARD_REVOKE"     # 引用尚未到达，挂起等待
DAY_CLOSED = "DAY_CLOSED"
REVOKE_UNRESOLVED = "REVOKE_UNRESOLVED"  # 关日时仍无目标的挂起撤销
CLOSE_DAY = "CLOSE_DAY"
BAD_LINE = "BAD_LINE"                 # 坏 JSON/坏字段/坏 UTF-8/残行

PREVIEW_DECISIONS = (ACC_MEASURE, ACC_CORRECT)


@dataclass(frozen=True)
class Decision:
    code: str
    offset: int
    length: int
    day: str | None = None
    identity: tuple | None = None
    version: int | None = None          # 消息自身版本
    target_version: int | None = None   # 撤销决定中被撤销的目标版本
    detail: str = ""
    raw: str | None = None


@dataclass
class _DayState:
    closed: bool = False
    # identity -> {version: record}
    records: dict[tuple, dict[int, Record]] = field(default_factory=dict)
    # identity -> 被撤销目标版本集合
    revoked: dict[tuple, set[int]] = field(default_factory=dict)
    # identity -> {目标版本: 已生效撤销记录}，用于重送识别 DUP_REVOKE
    applied_revokes: dict[tuple, dict[int, Record]] = field(default_factory=dict)
    # identity -> {目标版本(0 表示不限版本): 前向撤销记录}
    pending: dict[tuple, dict[int, Record]] = field(default_factory=dict)


class DailyService:
    def __init__(self, journal: Journal, on_preview: Callable[[Decision], None] | None = None) -> None:
        self.journal = journal
        self.on_preview = on_preview
        self._days: dict[str, _DayState] = {}
        self.decisions: list[Decision] = []
        self.diagnostics: list[Decision] = []
        # 已结算行的结束位置（不含），恢复/续传从该位置之后重放。
        self._watermark = 0
        self._replay()

    # ------------------------------------------------------------------ #
    # 输入入口：字节块 -> 成帧 -> 解析 -> 结算
    # ------------------------------------------------------------------ #
    def feed(self, chunk: bytes, decoder: Decoder | None = None) -> list[Decision]:
        dec = decoder or Decoder(base_offset=self._watermark)
        return [self._ingest(event) for event in dec.feed(chunk)]

    def finish(self, decoder: Decoder) -> list[Decision]:
        return [self._ingest(event) for event in decoder.finish()]

    def _ingest(self, event: Record | ProtocolError) -> Decision:
        if isinstance(event, ProtocolError):
            return self._journal_decision(
                Decision(BAD_LINE, event.offset, event.length, detail=event.code)
            )
        return self.process_record(event)

    # ------------------------------------------------------------------ #
    # 记录结算
    # ------------------------------------------------------------------ #
    def process_record(self, rec: Record) -> Decision:
        day = self._days.setdefault(rec.day, _DayState())
        ident = rec.identity()

        if day.closed:
            return self._journal_decision(
                Decision(DAY_CLOSED, rec.offset, rec.length, rec.day, ident, rec.version,
                         detail="engineering day is closed", raw=rec.raw)
            )

        if rec.kind in (KIND_MEASURE, KIND_CORRECT):
            return self._settle_data(day, rec)
        return self._settle_revoke(day, rec)

    def _settle_data(self, day: _DayState, rec: Record) -> Decision:
        ident = rec.identity()
        versions = day.records.setdefault(ident, {})
        existing = versions.get(rec.version)
        if existing is not None:
            # 重送必须逐字节一致；不一致是同身份冲突，旧值保留。
            code = DUP_VERSION if existing.raw == rec.raw else ID_CONFLICT
            return self._journal_decision(
                Decision(code, rec.offset, rec.length, rec.day, ident, rec.version, raw=rec.raw)
            )

        versions[rec.version] = rec
        # 到达即尝试兑现引用该身份的前向撤销。
        pend = day.pending.get(ident)
        if pend:
            matched = pend.pop(rec.version, None)
            if matched is None:
                matched = pend.pop(0, None)  # 不限版本的撤销兑现最新到达者
            if matched is not None:
                day.revoked.setdefault(ident, set()).add(rec.version)
                day.applied_revokes.setdefault(ident, {})[rec.version] = matched
                if not pend:
                    day.pending.pop(ident, None)
                return self._journal_decision(
                    Decision(ACC_REVOKE, rec.offset, rec.length, rec.day, ident,
                             version=matched.version, target_version=rec.version,
                             detail="forward revoke resolved", raw=rec.raw)
                )
            if not pend:
                day.pending.pop(ident, None)

        code = ACC_MEASURE if rec.kind == KIND_MEASURE else ACC_CORRECT
        return self._journal_decision(
            Decision(code, rec.offset, rec.length, rec.day, ident, rec.version, raw=rec.raw)
        )

    def _settle_revoke(self, day: _DayState, rec: Record) -> Decision:
        ident = rec.identity()
        key = rec.ref_version or 0
        pending = day.pending.setdefault(ident, {})

        versions = day.records.get(ident, {})
        target_version = rec.ref_version
        if target_version is None and versions:
            target_version = max(versions)

        revoked_set = day.revoked.get(ident, set())
        if target_version is not None and target_version in revoked_set:
            # 该目标已有生效撤销：逐字节一致是重送，否则是同身份冲突。
            applied = day.applied_revokes.get(ident, {}).get(target_version)
            code = DUP_REVOKE if applied is not None and applied.raw == rec.raw else REVOKE_CONFLICT
            return self._journal_decision(
                Decision(code, rec.offset, rec.length, rec.day, ident, rec.version,
                         target_version=target_version, raw=rec.raw)
            )

        if target_version is not None and target_version in versions:
            # 引用的是已确认有效的记录：合格撤销原样生效。
            day.revoked.setdefault(ident, set()).add(target_version)
            day.applied_revokes.setdefault(ident, {})[target_version] = rec
            pending.pop(key, None)
            if not pending:
                day.pending.pop(ident, None)
            return self._journal_decision(
                Decision(ACC_REVOKE, rec.offset, rec.length, rec.day, ident, rec.version,
                         target_version=target_version, raw=rec.raw)
            )

        # 前向撤销：目标尚未到达，挂起；同目标 key 重送只保留一份。
        pending[key] = rec
        return self._journal_decision(
            Decision(FORWARD_REVOKE, rec.offset, rec.length, rec.day, ident, rec.version,
                     target_version=rec.ref_version, raw=rec.raw)
        )

    def close_day(self, day: str) -> Decision:
        state = self._days.setdefault(day, _DayState())
        if state.closed:
            # 关日幂等：重复关闭只回历史决定，不产生新变更。
            return next(d for d in reversed(self.decisions)
                        if d.code == CLOSE_DAY and d.day == day)
        unresolved = [r for pend in state.pending.values() for r in pend.values()]
        state.pending.clear()
        state.closed = True
        close_dec = self._journal_decision(
            Decision(CLOSE_DAY, self._watermark, 0, day,
                     detail=f"{len(unresolved)} unresolved revokes" if unresolved else "")
        )
        # 每条未兑现撤销各留一条带原始位置的历史决定。
        for rec in unresolved:
            self._journal_decision(
                Decision(REVOKE_UNRESOLVED, rec.offset, rec.length, day, rec.identity(),
                         version=rec.version, target_version=rec.ref_version,
                         detail="day closed before target arrived", raw=rec.raw)
            )
        return close_dec

    # ------------------------------------------------------------------ #
    # 查询：值班预览（逐行回调/列表）与工程日地层汇总
    # ------------------------------------------------------------------ #
    def preview_decisions(self) -> list[Decision]:
        """值班屏：已成行且有效的测距/更正，按到达顺序立即可见。"""
        return [d for d in self.decisions if d.code in PREVIEW_DECISIONS]

    def summary(self, day: str) -> dict:
        state = self._days.get(day)
        if state is None:
            return {"day": day, "closed": False, "holes": 0, "rows": 0,
                    "distance_sum": 0.0, "digest": _digest([])}
        rows = []
        for ident, versions in sorted(state.records.items()):
            for ver, rec in sorted(versions.items()):
                if ver in state.revoked.get(ident, set()):
                    continue
                rows.append((ident, ver, rec.kind, rec.distance))
        # 排序后按固定顺序求和：恢复进程的插入顺序可能不同，结果仍逐位一致。
        values = sorted(row[3] for row in rows)
        return {
            "day": day,
            "closed": state.closed,
            "holes": len({ident[2] for ident, _, _, _ in rows}),
            "rows": len(rows),
            "distance_sum": round(math.fsum(values), 6),
            "digest": _digest(rows),
        }

    def history(self, day: str) -> list[Decision]:
        """历史查询：该工程日已作的全部决定，关闭后冻结不变。"""
        return [d for d in self.decisions if d.day == day]

    @property
    def resume_position(self) -> int:
        """恢复所需输入范围：此位置之前的完整行都已结算，设备从此重传。"""
        return self._watermark

    # ------------------------------------------------------------------ #
    # WAL：追加与重放
    # ------------------------------------------------------------------ #
    def _journal_decision(self, dec: Decision) -> Decision:
        self.decisions.append(dec)
        if dec.code == BAD_LINE:
            self.diagnostics.append(dec)
        entry = {
            "kind": "decision",
            "code": dec.code,
            "offset": dec.offset,
            "length": dec.length,
            "day": dec.day,
            "identity": list(dec.identity) if dec.identity is not None else None,
            "version": dec.version,
            "target_version": dec.target_version,
            "detail": dec.detail,
            "raw": dec.raw,
        }
        self.journal.append(entry)
        end = dec.offset + dec.length
        if end > self._watermark:
            self._watermark = end
            self.journal.append({"kind": "checkpoint", "position": self._watermark})
        if self.on_preview is not None and dec.code in PREVIEW_DECISIONS:
            self.on_preview(dec)
        return dec

    def _replay(self) -> None:
        for entry in self.journal.replay():
            kind = entry.get("kind")
            if kind == "checkpoint":
                self._watermark = max(self._watermark, int(entry["position"]))
                continue
            dec = Decision(
                code=entry["code"],
                offset=entry["offset"],
                length=entry["length"],
                day=entry["day"],
                identity=tuple(entry["identity"]) if entry["identity"] is not None else None,
                version=entry["version"],
                target_version=entry.get("target_version"),
                detail=entry.get("detail", ""),
                raw=entry.get("raw"),
            )
            self.decisions.append(dec)
            if dec.code == BAD_LINE:
                self.diagnostics.append(dec)
            self._restore_state(dec)
            self._watermark = max(self._watermark, dec.offset + dec.length)
            if self.on_preview is not None and dec.code in PREVIEW_DECISIONS:
                self.on_preview(dec)

    def _restore_state(self, dec: Decision) -> None:
        """重放路径：只重建内存状态，不再二次写日志。"""
        if dec.code == CLOSE_DAY:
            state = self._days.setdefault(dec.day, _DayState())
            state.closed = True
            # 关日时挂起撤销全部作废，后续 REVOKE_UNRESOLVED 仅留历史。
            state.pending.clear()
            return
        if dec.identity is None or dec.day is None:
            return
        state = self._days.setdefault(dec.day, _DayState())
        ident = dec.identity
        if dec.code in (ACC_MEASURE, ACC_CORRECT, DUP_VERSION) and dec.raw is not None:
            rec = parse_line(dec.raw, dec.offset, dec.length)
            if isinstance(rec, Record):
                # DUP_VERSION/正常记录只在缺失时补建；ID_CONFLICT 不进这里，
                # 保证冲突时保留的始终是先到的那个版本。
                state.records.setdefault(ident, {}).setdefault(rec.version, rec)
        elif dec.code == ID_CONFLICT:
            # 同身份冲突：旧值保留，重放不得用冲突原文覆盖。
            return
        elif dec.code == ACC_REVOKE and dec.target_version is not None:
            state.revoked.setdefault(ident, set()).add(dec.target_version)
            if dec.raw is not None:
                rec = parse_line(dec.raw, dec.offset, dec.length)
                # 前向撤销兑现时 raw 是数据记录；只有直接撤销才留底撤销原文。
                if isinstance(rec, Record) and rec.kind == "revoke":
                    state.applied_revokes.setdefault(ident, {})[dec.target_version] = rec
            state.pending.get(ident, {}).pop(dec.target_version, None)
            state.pending.get(ident, {}).pop(0, None)
        elif dec.code == FORWARD_REVOKE and dec.raw is not None:
            rec = parse_line(dec.raw, dec.offset, dec.length)
            if isinstance(rec, Record):
                state.pending.setdefault(ident, {})[rec.ref_version or 0] = rec
        elif dec.code == REVOKE_UNRESOLVED:
            state.pending.get(ident, {}).pop(dec.target_version or 0, None)
        # DAY_CLOSED / DUP_REVOKE / REVOKE_CONFLICT 等无需改状态。


def _digest(rows: list[tuple]) -> str:
    # rows 已按身份/版本排序；整体再排序一次，使摘要只取决于行集合而与
    # 进程内插入顺序（在线处理 vs WAL 重放）无关。
    payload = json.dumps(sorted(rows), ensure_ascii=False, separators=(",", ":"),
                         sort_keys=True)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:16]
