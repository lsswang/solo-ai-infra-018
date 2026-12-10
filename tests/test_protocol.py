"""协议层测试：合法行解析、损坏行诊断、12KiB 上限。"""

from bore_daily.protocol import (
    BAD_JSON,
    BAD_RECORD,
    LINE_TOO_LONG,
    MAX_LINE_BYTES,
    Decoder,
    parse_line,
)


def _parse(text):
    return parse_line(text, 0, len(text.encode("utf-8")) + 1)


def test_valid_measure_and_correct():
    m = _parse('{"type":"measure","day":"D1","device":"A","hole":"H1","seq":3,'
               '"version":1,"distance":12.5}')
    assert m.kind == "measure" and m.distance == 12.5
    assert m.identity() == ("D1", "A", "H1", 3)
    c = _parse('{"type":"correct","day":"D1","device":"A","hole":"H1","seq":3,'
               '"version":2,"distance":11.0}')
    assert c.kind == "correct" and c.version == 2


def test_valid_revoke_with_and_without_ref():
    r1 = _parse('{"type":"revoke","day":"D1","device":"A","hole":"H1","seq":1,'
                '"version":1,"ref_version":2}')
    assert r1.ref_version == 2 and r1.distance is None
    r2 = _parse('{"type":"revoke","day":"D1","device":"A","hole":"H1","seq":1,"version":2}')
    assert r2.ref_version is None


def test_bad_json_and_duplicate_keys():
    assert _parse("{not json").code == BAD_JSON
    dup = '{"type":"measure","type":"correct","day":"d","device":"a","hole":"h",' \
          '"seq":1,"version":1,"distance":1}'
    assert _parse(dup).code == BAD_JSON


def test_bad_records():
    cases = [
        '{"type":"nope","day":"d","device":"a","hole":"h","seq":1,"version":1,"distance":1}',
        '{"type":"measure","day":"","device":"a","hole":"h","seq":1,"version":1,"distance":1}',
        '{"type":"measure","day":"d","device":"a","hole":"h","seq":0,"version":1,"distance":1}',
        '{"type":"measure","day":"d","device":"a","hole":"h","seq":1,"version":1,"distance":"x"}',
        '{"type":"measure","day":"d","device":"a","hole":"h","seq":1,"version":1,"distance":1,"extra":2}',
        '{"type":"correct","day":"d","device":"a","hole":"h","seq":1,"version":1,"distance":1,"ref_version":1}',
        '{"type":"revoke","day":"d","device":"a","hole":"h","seq":1,"version":1,"distance":1}',
        '{"type":"measure","day":"d","device":"a","hole":"h","seq":true,"version":1,"distance":1}',
        '{"type":"measure","day":"d","device":"a","hole":"h","seq":1,"version":1,"distance":1e999}',
    ]
    for text in cases:
        assert _parse(text).code == BAD_RECORD, text


def test_line_too_long():
    text = '{"type":"measure","day":"d","device":"a","hole":"h","seq":1,' \
           '"version":1,"distance":1,"pad":"%s"}' % ("x" * MAX_LINE_BYTES)
    assert _parse(text).code == LINE_TOO_LONG


def test_decoder_maps_framing_diagnostics():
    dec = Decoder()
    out = dec.feed(b'{"type":"measure","day":"d","device":"a","hole":"h","seq":1,'
                   b'"version":1,"distance":1}\n\xff\n{"bad"\n')
    assert out[0].identity() == ("d", "a", "h", 1)
    assert out[1].code == "BAD_UTF8" and out[1].offset > 0
    assert out[2].code == BAD_JSON
    tail = dec.finish()
    assert tail == []


def test_escaped_newline_does_not_split_line():
    dec = Decoder()
    raw = '{"type":"measure","day":"d","device":"a","hole":"h\\nx","seq":1,' \
          '"version":1,"distance":1}\n'
    out = dec.feed(raw.encode("utf-8"))
    assert len(out) == 1 and out[0].hole == "h\nx"
