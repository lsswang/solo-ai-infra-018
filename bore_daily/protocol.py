"""协议层：把成行文本解析为有效记录或按起始字节登记的诊断。

记录的“身份”由四元组确定：
    (工程日 day, 设备 device, 孔号 hole, 序号 seq)
同身份带不同 version 的是同一记录的不同版本；撤销按身份引用，可选地
限定被撤销版本。跨工程日即使孔号/序号相同，身份也不同——这是“跨日
相同编号不得串联”的根。
"""

from __future__ import annotations

import json
import math
from dataclasses import dataclass

from .framing import Diagnostic, Framer, LineFrame

KIND_MEASURE = "measure"
KIND_CORRECT = "correct"
KIND_REVOKE = "revoke"
RECORD_KINDS = (KIND_MEASURE, KIND_CORRECT, KIND_REVOKE)
DATA_KINDS = (KIND_MEASURE, KIND_CORRECT)

# 协议层诊断代码。
BAD_JSON = "BAD_JSON"          # 不是合法 JSON 或键重复
BAD_RECORD = "BAD_RECORD"      # JSON 合法但字段不满足记录约束
LINE_TOO_LONG = "LINE_TOO_LONG"

MAX_LINE_BYTES = 12 * 1024
_KNOWN_FIELDS = {"type", "day", "device", "hole", "seq", "version", "distance", "ref_version"}


@dataclass(frozen=True)
class Record:
    kind: str
    day: str
    device: str
    hole: str
    seq: int
    version: int
    distance: float | None       # measure/correct 有效；revoke 为 None
    ref_version: int | None      # revoke 可选；其余为 None
    offset: int                  # 起始字节绝对偏移
    length: int                  # 含换行的字节长度
    raw: str

    def identity(self) -> tuple[str, str, str, int]:
        """记录身份：工程日是身份的一部分，跨日天然隔离。"""
        return (self.day, self.device, self.hole, self.seq)


@dataclass(frozen=True)
class ProtocolError:
    code: str
    offset: int
    length: int
    detail: str = ""


def _reject(frame: LineFrame, code: str, detail: str) -> ProtocolError:
    return ProtocolError(code, frame.offset, frame.length, detail)


def _is_int(value: object) -> bool:
    # bool 是 int 的子类，序号/版本不接受布尔值。
    return isinstance(value, int) and not isinstance(value, bool)


def _non_empty_str(value: object) -> bool:
    return isinstance(value, str) and value != ""


def parse_line(text: str, offset: int, length: int) -> Record | ProtocolError:
    """解析单行；任何失败都退化为带起始偏移的确定性诊断。"""
    frame = LineFrame(text, offset, length)
    if length > MAX_LINE_BYTES:
        return _reject(frame, LINE_TOO_LONG, f"line exceeds {MAX_LINE_BYTES} bytes")

    def _dup_hook(pairs: list[tuple[str, object]]) -> dict[str, object]:
        keys = [k for k, _ in pairs]
        if len(keys) != len(set(keys)):
            raise ValueError("duplicate JSON key")
        return dict(pairs)

    try:
        obj = json.loads(text, object_pairs_hook=_dup_hook)
    except (json.JSONDecodeError, ValueError) as exc:
        return _reject(frame, BAD_JSON, str(exc))
    if not isinstance(obj, dict):
        return _reject(frame, BAD_RECORD, "top-level value must be an object")

    unknown = set(obj) - _KNOWN_FIELDS
    if unknown:
        return _reject(frame, BAD_RECORD, f"unknown fields: {sorted(unknown)}")

    kind = obj.get("type")
    if kind not in RECORD_KINDS:
        return _reject(frame, BAD_RECORD, "type must be measure/correct/revoke")
    for field in ("day", "device", "hole"):
        if not _non_empty_str(obj.get(field)):
            return _reject(frame, BAD_RECORD, f"{field} must be a non-empty string")
    for field in ("seq", "version"):
        if not _is_int(obj.get(field)) or obj[field] <= 0:
            return _reject(frame, BAD_RECORD, f"{field} must be a positive integer")

    distance: float | None = None
    ref_version: int | None = None
    if kind in DATA_KINDS:
        value = obj.get("distance")
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            return _reject(frame, BAD_RECORD, "distance must be a finite number")
        if not math.isfinite(float(value)):
            return _reject(frame, BAD_RECORD, "distance must be finite")
        distance = float(value)
        if "ref_version" in obj:
            return _reject(frame, BAD_RECORD, "ref_version only allowed on revoke")
    else:
        if "distance" in obj:
            return _reject(frame, BAD_RECORD, "distance not allowed on revoke")
        if "ref_version" in obj:
            if not _is_int(obj["ref_version"]) or obj["ref_version"] <= 0:
                return _reject(frame, BAD_RECORD, "ref_version must be a positive integer")
            ref_version = int(obj["ref_version"])

    return Record(
        kind=kind,
        day=obj["day"],
        device=obj["device"],
        hole=obj["hole"],
        seq=int(obj["seq"]),
        version=int(obj["version"]),
        distance=distance,
        ref_version=ref_version,
        offset=offset,
        length=length,
        raw=text,
    )


class Decoder:
    """Framer + 协议解析：喂任意字节块，产出记录或诊断。"""

    def __init__(self, base_offset: int = 0) -> None:
        self.framer = Framer(base_offset=base_offset)

    def feed(self, chunk: bytes) -> list[Record | ProtocolError]:
        return [self._on_frame(ev) for ev in self.framer.feed(chunk)]

    def finish(self) -> list[ProtocolError]:
        # 残行与坏 UTF-8 诊断原样上抛，偏移即起始字节。
        return [ProtocolError(d.code, d.offset, d.length, d.detail) for d in self.framer.finish()]

    @staticmethod
    def _on_frame(event: LineFrame | Diagnostic) -> Record | ProtocolError:
        if isinstance(event, Diagnostic):
            return ProtocolError(event.code, event.offset, event.length, event.detail)
        return parse_line(event.text, event.offset, event.length)
