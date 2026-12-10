"""钻孔日报服务。

模块划分：
- framing  ：增量字节流成帧（残行、1B 分段、坏 UTF-8、断开残行）
- protocol ：单行 JSON 解析与记录校验（测量/更正/撤销）
- journal  ：仅追加的结算日志与崩溃恢复
- service  ：按工程日开放/关闭状态持久结算，值班预览与地层汇总
"""

from .framing import Framer, LineFrame, Diagnostic
from .protocol import Decoder, Record, parse_line
from .journal import Journal
from .service import DailyService, Decision

__all__ = [
    "Framer",
    "LineFrame",
    "Diagnostic",
    "Decoder",
    "Record",
    "parse_line",
    "Journal",
    "DailyService",
    "Decision",
]
