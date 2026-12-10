"""服务层测试：重送、冲突、前向撤销、跨日隔离、关日冻结、恢复。"""

import os

from bore_daily.journal import Journal
from bore_daily.protocol import Decoder
from bore_daily.service import (
    ACC_CORRECT,
    ACC_MEASURE,
    ACC_REVOKE,
    CLOSE_DAY,
    DAY_CLOSED,
    DUP_REVOKE,
    DUP_VERSION,
    FORWARD_REVOKE,
    ID_CONFLICT,
    REVOKE_UNRESOLVED,
    DailyService,
)


def measure(day, device, hole, seq, version, distance):
    return (f'{{"type":"measure","day":"{day}","device":"{device}","hole":"{hole}",'
            f'"seq":{seq},"version":{version},"distance":{distance}}}\n').encode()


def correct(day, device, hole, seq, version, distance):
    return (f'{{"type":"correct","day":"{day}","device":"{device}","hole":"{hole}",'
            f'"seq":{seq},"version":{version},"distance":{distance}}}\n').encode()


def revoke(day, device, hole, seq, version, ref_version=None):
    ref = "" if ref_version is None else f',"ref_version":{ref_version}'
    return (f'{{"type":"revoke","day":"{day}","device":"{device}","hole":"{hole}",'
            f'"seq":{seq},"version":{version}{ref}}}\n').encode()


def make_service(tmp_path, name="wal.log"):
    return DailyService(Journal(os.path.join(tmp_path, name)))


def feed(svc, data, chunk=None):
    dec = Decoder()
    if chunk is None:
        decs = svc.feed(data, dec)
    else:
        decs = []
        for i in range(0, len(data), chunk):
            decs.extend(svc.feed(data[i:i + chunk], dec))
    decs.extend(svc.finish(dec))
    return decs


def codes(decs):
    return [d.code for d in decs]


def test_duplicate_resend_is_idempotent(tmp_path):
    svc = make_service(tmp_path)
    line = measure("D1", "A", "H1", 1, 1, 10.0)
    first = feed(svc, line)
    again = feed(svc, line)
    assert codes(first) == [ACC_MEASURE]
    assert codes(again) == [DUP_VERSION]
    # 重送不改变汇总，且行只结算一次
    assert svc.summary("D1")["rows"] == 1
    assert svc.summary("D1")["distance_sum"] == 10.0


def test_identity_conflict_keeps_first(tmp_path):
    svc = make_service(tmp_path)
    feed(svc, measure("D1", "A", "H1", 1, 1, 10.0))
    conflict = feed(svc, measure("D1", "A", "H1", 1, 1, 99.0))
    assert codes(conflict) == [ID_CONFLICT]
    assert svc.summary("D1")["distance_sum"] == 10.0  # 旧值保留


def test_correction_replaces_in_summary(tmp_path):
    svc = make_service(tmp_path)
    feed(svc, measure("D1", "A", "H1", 1, 1, 10.0))
    feed(svc, correct("D1", "A", "H1", 1, 2, 7.5))
    summ = svc.summary("D1")
    assert summ["rows"] == 2 and summ["distance_sum"] == 17.5
    assert codes(feed(svc, correct("D1", "A", "H1", 1, 2, 7.5))) == [DUP_VERSION]


def test_forward_revoke_resolves_on_arrival(tmp_path):
    svc = make_service(tmp_path)
    # 撤销先到，测量后到
    decs = feed(svc, revoke("D1", "A", "H1", 1, 1, ref_version=1))
    assert codes(decs) == [FORWARD_REVOKE]
    assert svc.summary("D1")["rows"] == 0
    decs = feed(svc, measure("D1", "A", "H1", 1, 1, 10.0))
    assert codes(decs) == [ACC_REVOKE]
    assert svc.summary("D1")["rows"] == 0  # 到达即被撤销，汇总未提前扣减


def test_revoke_confirmed_reference(tmp_path):
    svc = make_service(tmp_path)
    feed(svc, measure("D1", "A", "H1", 1, 1, 10.0))
    decs = feed(svc, revoke("D1", "A", "H1", 1, 2, ref_version=1))
    assert codes(decs) == [ACC_REVOKE]
    assert svc.summary("D1")["rows"] == 0
    # 同引用撤销重送
    assert codes(feed(svc, revoke("D1", "A", "H1", 1, 2, ref_version=1))) == [DUP_REVOKE]


def test_cross_day_same_numbers_never_link(tmp_path):
    svc = make_service(tmp_path)
    feed(svc, measure("D1", "A", "H1", 7, 1, 10.0))
    feed(svc, measure("D2", "A", "H1", 7, 1, 20.0))
    # 撤销 D1 不得借走 D2 的记录
    feed(svc, revoke("D1", "A", "H1", 7, 2, ref_version=1))
    assert svc.summary("D1")["rows"] == 0
    assert svc.summary("D2")["rows"] == 1
    assert svc.summary("D2")["distance_sum"] == 20.0


def test_two_devices_same_hole_and_seq_are_distinct(tmp_path):
    svc = make_service(tmp_path)
    feed(svc, measure("D1", "A", "H1", 1, 1, 10.0))
    feed(svc, measure("D1", "B", "H1", 1, 1, 30.0))
    summ = svc.summary("D1")
    assert summ["rows"] == 2 and summ["distance_sum"] == 40.0


def test_fixed_application_two_revokes_differ_by_device(tmp_path):
    """固定一份日报申请：两条只差设备归属的合法撤销，结算不同。"""
    def application(device):
        return revoke("D1", device, "H9", 5, 1, ref_version=1)

    # 设备 A 的目标存在 -> 合格撤销生效
    svc = make_service(tmp_path, "a.log")
    feed(svc, measure("D1", "A", "H9", 5, 1, 12.0))
    assert codes(feed(svc, application("A"))) == [ACC_REVOKE]
    assert svc.summary("D1")["rows"] == 0

    # 同一申请文本仅换设备 B，B 无该身份的记录 -> 前向挂起
    svc2 = make_service(tmp_path, "b.log")
    feed(svc2, measure("D1", "A", "H9", 5, 1, 12.0))
    assert codes(feed(svc2, application("B"))) == [FORWARD_REVOKE]
    assert svc2.summary("D1")["rows"] == 1


def test_close_day_freezes_and_history_kept(tmp_path):
    svc = make_service(tmp_path)
    feed(svc, measure("D1", "A", "H1", 1, 1, 10.0))
    feed(svc, revoke("D1", "A", "H2", 9, 1, ref_version=1))  # 永不兑现
    closed_summary = svc.summary("D1")
    close = svc.close_day("D1")
    assert close.code == CLOSE_DAY
    # 关日后变更全部拒绝
    assert codes(feed(svc, measure("D1", "A", "H3", 1, 1, 5.0))) == [DAY_CLOSED]
    assert codes(feed(svc, revoke("D1", "A", "H1", 1, 2, ref_version=1))) == [DAY_CLOSED]
    assert svc.close_day("D1").code == CLOSE_DAY  # 重复关闭幂等
    # 历史查询保留决定；除 closed 标志外汇总完全冻结
    after = svc.summary("D1")
    assert after["closed"] is True
    assert {k: v for k, v in after.items() if k != "closed"} == \
           {k: v for k, v in closed_summary.items() if k != "closed"}
    hist_codes = {d.code for d in svc.history("D1")}
    assert ACC_MEASURE in hist_codes and FORWARD_REVOKE in hist_codes
    assert REVOKE_UNRESOLVED in hist_codes and DAY_CLOSED in hist_codes


def test_other_day_still_open_after_one_closes(tmp_path):
    svc = make_service(tmp_path)
    svc.close_day("D1")
    assert codes(feed(svc, measure("D2", "A", "H1", 1, 1, 1.0))) == [ACC_MEASURE]


def test_half_line_never_settled(tmp_path):
    svc = make_service(tmp_path)
    line = correct("D1", "A", "H1", 1, 1, 4.0)
    dec = Decoder()
    # 只喂半个更正行，没有换行 -> 汇总里什么都没有
    svc.feed(line[:7], dec)
    assert svc.summary("D1")["rows"] == 0
    assert svc.resume_position == 0
    # 残行诊断在断开时出现
    tail = svc.finish(dec)
    assert tail[0].code == "BAD_LINE" and tail[0].detail == "RESIDUAL"


def test_bad_line_diagnosed_then_good_line_observed(tmp_path):
    svc = make_service(tmp_path)
    data = b'{"broken"\n' + measure("D1", "A", "H1", 1, 1, 3.0) + b'\xff\n'
    decs = feed(svc, data, chunk=1)
    assert decs[0].code == "BAD_LINE" and decs[0].detail == "BAD_JSON"
    assert decs[1].code == ACC_MEASURE
    assert decs[2].code == "BAD_LINE" and decs[2].detail == "BAD_UTF8"
    assert svc.summary("D1")["rows"] == 1


def test_preview_fires_immediately_on_complete_line(tmp_path):
    seen = []
    svc = DailyService(Journal(os.path.join(tmp_path, "w.log")), on_preview=seen.append)
    dec = Decoder()
    line = measure("D1", "A", "H1", 1, 1, 6.0)
    # 先喂不完整的一半，无预览
    svc.feed(line[:5], dec)
    assert seen == []
    svc.feed(line[5:], dec)
    svc.finish(dec)
    assert len(seen) == 1 and seen[0].code == ACC_MEASURE


def test_recovery_rebuilds_and_resumes_without_double_settle(tmp_path):
    path = os.path.join(tmp_path, "wal.log")
    svc = DailyService(Journal(path))
    data = (measure("D1", "A", "H1", 1, 1, 10.0)
            + correct("D1", "A", "H1", 1, 2, 2.0)
            + measure("D1", "B", "H1", 1, 1, 5.0))
    feed(svc, data, chunk=1)
    feed(svc, revoke("D1", "A", "H1", 1, 3, ref_version=2))
    before = svc.summary("D1")
    decisions_before = [(d.code, d.offset) for d in svc.decisions]
    position = svc.resume_position
    svc.journal.close()

    # 重启：重放 WAL，汇总逐决定一致
    svc2 = DailyService(Journal(path))
    assert svc2.summary("D1") == before
    assert [(d.code, d.offset) for d in svc2.decisions] == decisions_before
    assert svc2.resume_position == position

    # 设备从 position 重传最后一条完整行：幂等，不二次扣减
    tail = measure("D1", "B", "H1", 1, 1, 5.0)
    dec = Decoder(base_offset=position - len(tail))
    again = svc2.feed(tail, dec)
    svc2.finish(dec)
    assert codes(again) == [DUP_VERSION]
    assert svc2.summary("D1") == before


def test_recovery_with_torn_journal_tail(tmp_path):
    path = os.path.join(tmp_path, "wal.log")
    svc = DailyService(Journal(path))
    feed(svc, measure("D1", "A", "H1", 1, 1, 10.0))
    svc.journal.close()
    # 手工追加半条 WAL 条目模拟崩溃写穿
    with open(path, "ab") as fh:
        fh.write(b'{"kind":"decision","code":"ACCEPT_MEASURE",')
    svc2 = DailyService(Journal(path))
    # 残尾被确定性截掉，已结算的行仍在
    assert svc2.summary("D1")["rows"] == 1
    with open(path, "rb") as fh:
        assert not fh.read().endswith(b"ACCEPT_MEASURE\",")


def test_chunking_independence_end_to_end(tmp_path):
    data = (measure("D1", "A", "H1", 1, 1, 10.0)
            + revoke("D1", "A", "H1", 1, 2, ref_version=1)
            + measure("D1", "A", "H2", 1, 1, 4.0)
            + b'{"bad"\n'
            + measure("D2", "A", "H1", 1, 1, 8.0))
    ref = DailyService(Journal(os.path.join(tmp_path, "ref.log")))
    feed(ref, data)
    ref_summ = {d: ref.summary(d) for d in ("D1", "D2")}
    ref_codes = codes(ref.decisions)

    for chunk in (1, 2, 3, 7, 64):
        svc = DailyService(Journal(os.path.join(tmp_path, f"c{chunk}.log")))
        feed(svc, data, chunk=chunk)
        assert codes(svc.decisions) == ref_codes
        assert {d: svc.summary(d) for d in ("D1", "D2")} == ref_summ
