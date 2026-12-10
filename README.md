# 钻孔日报服务（bore_daily）

设备分段逐行发送合成测距、更正与带引用的正式撤销。本服务把任意分块的
字节流确定性地切成 JSON 行，立即给值班屏预览，并在**工程日**维度做可
持久化、可恢复的地层汇总结算。

## 规格条款 -> 实现位置

| 规格要求 | 实现 |
| --- | --- |
| 空行跳过，正文换行只以合法转义出现 | `framing.Framer` 只按裸 `\n` 切行；转义换行在字节流里不是裸 `\n`，天然不切断 |
| 独立整行可解析为有效记录 | `protocol.parse_line`，字段/类型/有限数/未知字段/重复键全量校验 |
| 空段、断开残行、1B 分段、随机成段、短流逐位置两分有确定性结果 | `tests/test_framing.py`：同一字节流任意成段方式事件序列完全相同；残行在 `finish()` 记 `RESIDUAL` |
| 合法行完成即可取预览 | `DailyService(on_preview=...)` 回调；半行留在成帧器缓冲，不产生任何决定 |
| 损坏行按起始字节记诊断，后续有效行仍可观察 | `Diagnostic(offset=行首绝对偏移)`；`BAD_UTF8/BAD_JSON/BAD_RECORD/RESIDUAL` 互不阻断 |
| 半行更正不能提前扣减 | 未成行不进 `process_record`；`test_half_line_never_settled` |
| 重复版本重送 | 同身份同版本且逐字节一致 -> `DUPLICATE_VERSION`，幂等不二次入账 |
| 同身份冲突 | 同身份同版本内容不一致 -> `IDENTITY_CONFLICT`，**先到的值保留**，重放路径同样不覆盖 |
| 前向撤销 | 引用目标未到达 -> `FORWARD_REVOKE` 按身份挂起；目标到达时兑现为 `ACCEPT_REVOKE` |
| 跨日相同编号不串联 | 身份四元组 `(day, device, hole, seq)`，工程日是身份的一部分 |
| 撤销不能借走别的日子的记录 | `test_cross_day_same_numbers_never_link` |
| 两条只差设备归属的合法撤销得到不同结算 | `test_fixed_application_two_revokes_differ_by_device`：同一申请文本换 device，一个生效一个挂起 |
| 合格撤销原样生效，关闭工程日后拒绝变更 | `ACCEPT_REVOKE` 后 `close_day`；关日一切变更 -> `DAY_CLOSED`，历史查询 `history()` 冻结 |
| 历史查询保留已作决定 | 每条决定按输入顺序进 WAL，`history(day)` 原样返回 |
| 恢复所需输入范围 | `resume_position`：最后一条已结算完整行之后的绝对字节位置；设备从此重传 |
| 先前结算过的行不能再扣一次 | 重送行命中 `DUPLICATE_VERSION`/`DUPLICATE_REVOKE`；恢复测试断言汇总与决定数不变 |

## 分层

- `bore_daily/framing.py`：增量切行（单次扫描 O(n)，残行只保留最后一个换行之后的字节）。
- `bore_daily/protocol.py`：JSON 行 -> `Record` 或 `ProtocolError`，单行上限 12 KiB。
- `bore_daily/journal.py`：只追加 WAL；打开时确定性截断无换行的残缺尾行。
- `bore_daily/service.py`：工程日状态机、版本/撤销/挂起表、关日冻结、WAL 重放。
- `bore_daily/benchgen.py` / `bench_worker.py` / `bench.py`：确定性压测数据、子进程指标、三轮编排。

## 持久化与恢复语义

1. 每个决定（含拒绝与坏行诊断）按输入顺序追加为一行 JSON，水位推进时
   额外写 `checkpoint`。
2. 崩溃可能留下半条 WAL 条目；重启 `Journal._trim_torn_tail` 把无结束
   换行的尾段截掉，对应输入字节由设备重传。
3. 重放只重建内存状态、不二次写日志。`ID_CONFLICT` 不覆盖先到版本；
   求和用 `math.fsum` 且 digest 基于排序后的行集合，在线处理与重放
   逐字段一致（worker 内置 `replay_match` 自检）。

## 测试

```
python3 -m pytest tests/ -q
```

31 个用例覆盖成帧确定性、协议校验、重送/冲突/前向撤销/跨日隔离、
关日冻结、半行不结算、坏行诊断、WAL 残尾、恢复不二次扣减、端到端
分段无关性。

## 压测

```
PYTHONPATH=. python3 -m bore_daily.bench
```

- 输入 30002 行 / 2,856,299 B，正文平均 94.2 B（限 180 B），含一条
  12 KiB 长行与末尾残行；种子固定，三轮逐字节相同。
- 工况：1 B 分块、1024–24576 B 随机成段，各三轮。
- 指标：首次展示等待 `ttft_ms`、真实读字节 `bytes_read`、进程峰值
  RSS `maxrss_kb`（`resource.getrusage`，子进程独立测量）。
- 恢复证据：17% 处模拟崩溃 -> 重放 WAL -> 从 `resume_position`
  续传，摘要 digest 与一次跑完的基线相同，决定数同为 30002。

最近一次结果（本环境）：

| 工况 | 轮次 | 耗时 ms | TTFT ms | 峰值 RSS KiB |
| --- | --- | --- | --- | --- |
| 1b | 0–2 | 1135 / 1135 / 1178 | 0.15 / 0.14 / 0.15 | ≈ 50200 |
| sized | 0–2 | 286 / 291 / 341 | 0.79 / 0.86 / 0.57 | ≈ 50100 |

限制：每轮 ≤ 25000 ms、RSS ≤ 98304 KiB（96 MiB），全部通过；
`replay_match=true`，恢复 digest 与基线一致。
