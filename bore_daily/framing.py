"""增量成帧层。

职责（与协议/结算层严格分开）：
- 接受任意大小的字节分块（含 1 字节一段），以 ``\\n`` 切出完整行；
- 行内不解释 JSON，正文换行若出现只能是 JSON 合法转义，即字节层面不会
  出现裸 ``\\n``，因此按裸 ``\\n`` 切分与按任意分块切分结果一致；
- 空行跳过；只含空白的行不是空行，交给协议层诊断；
- 完整行立即交给上层（值班屏“合法行完成即可取预览”的基础）；
- 坏 UTF-8 行按“起始字节”的绝对流偏移记录诊断；
- 流断开时未结束的残行在 ``finish()`` 中确定性地记为 RESIDUAL；
- 支持按字节偏移续传：残行不丢，重放的完整行由上层幂等去重。
"""

from __future__ import annotations

from dataclasses import dataclass


# 诊断代码，全部按起始字节偏移登记，不影响后续完整有效行。
DIAG_UTF8 = "BAD_UTF8"       # 完整行不是合法 UTF-8
DIAG_RESIDUAL = "RESIDUAL"   # 流结束时仍未收到换行的残行


@dataclass(frozen=True)
class LineFrame:
    """一条已成行的输入。"""

    text: str            # 去掉行尾换行后的文本（CRLF 容忍结尾 \\r）
    offset: int          # 该行起始字节在整个输入流中的绝对偏移
    length: int          # 含换行在内的字节长度（CRLF 为 2 字节）


@dataclass(frozen=True)
class Diagnostic:
    """损坏行诊断：按起始字节记录。"""

    code: str
    offset: int          # 损坏行的起始字节绝对偏移
    length: int          # 占用的字节数（残行可能不含换行）
    detail: str = ""


class Framer:
    """流式切行器。

    喂入方式不影响输出序列：对同一字节流，任意成段方式（1B、随机、
    两分）产出的 LineFrame/Diagnostic 序列完全相同。
    """

    def __init__(self, base_offset: int = 0) -> None:
        # 残行缓冲只保留最后一个换行之后的字节，单行上限由上层约束。
        self._buf = bytearray()
        self._cursor = 0          # 已扫描到的位置，避免重复扫描 O(n²)
        # 残行起始的绝对偏移 = 已消费字节数（相对 base）。
        self._consumed = 0
        self.base_offset = base_offset
        self.closed = False

    @property
    def stream_position(self) -> int:
        """已接收字节的绝对位置（下一字节的偏移）。"""
        return self.base_offset + self._consumed + len(self._buf)

    @property
    def pending_bytes(self) -> int:
        """残行中尚未成行的字节数。"""
        return len(self._buf)

    def feed(self, chunk: bytes) -> list[LineFrame | Diagnostic]:
        if self.closed:
            raise RuntimeError("framer already finished")
        if not chunk:
            return []
        self._buf.extend(chunk)
        out: list[LineFrame | Diagnostic] = []
        buf = self._buf
        # 每次找到换行就切走一行；del 后剩余字节整体前移，从头再找即可，
        # 累计工作量与输入字节数线性相关。
        while True:
            nl = buf.find(b"\n", self._cursor)
            if nl < 0:
                self._cursor = len(buf)
                break
            line_start = self.base_offset + self._consumed
            line_len = nl + 1  # 含 \n
            line_bytes = bytes(buf[:nl])
            # 跳过空行（正好 0 字节）；CRLF 输入容忍结尾 \r。
            if line_bytes:
                payload = line_bytes[:-1] if line_bytes.endswith(b"\r") else line_bytes
                out.append(self._decode(payload, line_start, line_len))
            del buf[:line_len]
            self._consumed += line_len
            self._cursor = 0
        return out

    @staticmethod
    def _decode(payload: bytes, line_start: int, line_len: int) -> LineFrame | Diagnostic:
        try:
            text = payload.decode("utf-8")
        except UnicodeDecodeError as exc:
            return Diagnostic(DIAG_UTF8, line_start, line_len, str(exc))
        return LineFrame(text, line_start, line_len)

    def finish(self) -> list[Diagnostic]:
        """流断开：残行作为确定性诊断输出，随后成帧器关闭。"""
        self.closed = True
        if not self._buf:
            return []
        diag = Diagnostic(
            DIAG_RESIDUAL,
            self.base_offset + self._consumed,
            len(self._buf),
            "stream ended before newline",
        )
        self._consumed += len(self._buf)
        self._buf.clear()
        self._cursor = 0
        return [diag]
