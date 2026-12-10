"""成帧层确定性测试：任意分段方式必须得到同一事件序列。"""

import random

from bore_daily.framing import DIAG_RESIDUAL, DIAG_UTF8, Framer


def _run(data: bytes, sizes):
    fr = Framer()
    events = []
    pos = 0
    for size in sizes:
        events.extend(fr.feed(data[pos:pos + size]))
        pos += size
    events.extend(fr.finish())
    return events


def test_chunking_modes_identical():
    text = '{"a":1}\n\n{"b":"x\\ny"}\n\r\n{"c":3}\n'
    data = text.encode("utf-8")
    ref = _run(data, [len(data)])

    # 1 字节一段
    assert _run(data, [1] * len(data)) == ref
    # 随机成段（固定种子，测试本身确定）
    rng = random.Random(20261210)
    sizes = []
    pos = 0
    while pos < len(data):
        size = rng.randint(1, 7)
        sizes.append(size)
        pos += size
    assert _run(data, sizes) == ref
    # 每个两分位置都要一致（逐位置两分）
    for cut in range(len(data) + 1):
        assert _run(data, [cut, len(data) - cut]) == ref


def test_empty_lines_skipped_whitespace_kept():
    fr = Framer()
    events = fr.feed(b'{"k":1}\n\n   \n\t\n{"k":2}\n')
    assert [e.text for e in events] == ['{"k":1}', '   ', '\t', '{"k":2}']
    assert fr.finish() == []


def test_crlf_tolerated():
    fr = Framer()
    events = fr.feed(b'{"a":1}\r\n{"b":2}\n')
    assert [e.text for e in events] == ['{"a":1}', '{"b":2}']
    # CRLF 行长含两个行尾字节，偏移连续
    assert events[0].offset == 0 and events[0].length == 9
    assert events[1].offset == 9 and events[1].length == 8


def test_bad_utf8_reports_start_offset():
    fr = Framer()
    events = fr.feed(b'{"ok":1}\n\xff\xfe{"broken"\n{"ok":2}\n')
    bad = [e for e in events if not hasattr(e, "text")]
    good = [e for e in events if hasattr(e, "text")]
    assert len(bad) == 1
    assert bad[0].code == DIAG_UTF8
    assert bad[0].offset == 9  # 第二行起始字节
    assert [e.text for e in good] == ['{"ok":1}', '{"ok":2}']


def test_residual_on_disconnect():
    fr = Framer()
    events = fr.feed(b'{"ok":1}\npartia')
    assert [e.text for e in events] == ['{"ok":1}']
    tail = fr.finish()
    assert len(tail) == 1 and tail[0].code == DIAG_RESIDUAL
    assert tail[0].offset == 9 and tail[0].length == 6
    # 残行诊断后成帧器关闭，再喂报错
    try:
        fr.feed(b"x")
        assert False, "should raise after finish"
    except RuntimeError:
        pass


def test_resume_with_base_offset_reassembles_residual():
    # 模拟断开后续传：设备从残行行首重发整行，新成帧器按同一绝对偏移拼出
    fr1 = Framer()
    fr1.feed(b'{"a":1}\n{"b":')
    tail1 = fr1.finish()
    assert tail1[0].offset == 8 and tail1[0].length == 5

    # 恢复输入范围：从最后一条完整行之后（偏移 8）重传整个残行
    fr2 = Framer(base_offset=8)
    events = fr2.feed(b'{"b":2}\n{"c":3}\n')
    assert [e.text for e in events] == ['{"b":2}', '{"c":3}']
    assert events[0].offset == 8


def test_offsets_are_absolute_under_all_chunkings():
    data = b"a\nbb\ncccc\n"
    ref = _run(data, [len(data)])
    for cut in range(len(data) + 1):
        got = _run(data, [cut, len(data) - cut])
        assert [(e.offset, e.length) for e in got] == \
               [(e.offset, e.length) for e in ref]


def test_short_stream_bisection_deterministic():
    # 短流：空流、单字节、无换行、只有换行
    for data in (b"", b"\n", b"x", b"x\n", b"\xff", b"ab\r\n"):
        ref = _run(data, [len(data)]) if data else []
        for cut in range(len(data) + 1):
            assert _run(data, [cut, len(data) - cut]) == ref


def test_empty_feeds_are_noop():
    fr = Framer()
    assert fr.feed(b"") == []
    assert fr.feed(b"") == []
    events = fr.feed(b'{"a":1}\n')
    assert [e.text for e in events] == ['{"a":1}']
    assert fr.finish() == []
    # 空流断开没有残行
    assert Framer().finish() == []
