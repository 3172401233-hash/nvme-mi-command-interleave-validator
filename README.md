# NVMe-MI 命令交错响应绑定校验器

这个项目用纯 Python 标准库实现一个 NVMe-MI 管理接口的并发命令内核和确定性验收器，覆盖多命令交错、响应乱序、重复响应、交叉错配、超时重试、控制器 reset、晚到响应和排队内存上限。它不访问真实硬件；传输层由验收场景模拟，但网关的线程安全、绑定、围栏和提交语义与真实适配层要求一致。

## 运行

一键运行单元测试和完整验收：

```bash
./run_checks.sh
```

只运行验收器：

```bash
python3 validate.py
```

快速小规模验收：

```bash
python3 validate.py --quick --no-write-report
```

只运行回归测试：

```bash
python3 -m unittest discover -s tests -v
```

完整报告默认写入 `artifacts/nvme-mi-validation-report.json`，也可以用 `--report-path` 指定路径。验收门限为：reset 恢复不超过 5 秒、混沌吞吐不低于基线 85%、排队内存不超过 2 MiB；任一检查失败时 `validate.py` 返回非零退出码。

## 核心不变量

- 每个请求尝试都有独立的 `instance_id` 和稳定的 `request_digest`。响应必须携带完整绑定元组：`controller_id`、`epoch`、`instance_id`、`target_id`、`request_digest`、`attempt`。
- `NvmeMiGateway.handle_response()` 只按完整元组查找活动尝试。字段不一致时返回 `mismatch_rejected`，并列出不匹配字段；正确响应随后仍可正常提交。
- `reset_controller()` 递增 epoch，并把旧 epoch 中所有未完成尝试标记为 `fenced`。旧响应即使晚到，也只能得到 `late_after_fenced`，不能匹配新 epoch 的命令。
- 已提交尝试再次收到相同响应时计为重复响应并吸收，不第二次写入状态；`DeviceStateStore` 还用提交键做幂等兜底。
- 相同 `idempotency_key` 的并发提交返回同一个句柄；相同键携带不同请求指纹时抛出 `IdempotencyConflict`。
- 超时尝试进入 `timed_out`，重试会创建新的 attempt/instance；旧尝试的晚到响应不会提交。
- 每个排队请求按规范化 JSON 长度加固定信封开销计入 `queued_bytes`。超过 `queue_budget_bytes` 时在创建尝试前拒绝，计数器和高水位指标保留在报告中。
- 网关使用可重入锁保护注册表、epoch、预算和生命周期转换；状态存储有独立锁和审计记录。`tests/test_nvme_mi.py` 包含 32 线程、500 条交错命令的零错配测试。

## 代码结构

- `nvme_mi/model.py`：请求、绑定元组、响应、观测结果和句柄。
- `nvme_mi/gateway.py`：精确匹配、reset 围栏、超时/重试、幂等和字节预算。
- `nvme_mi/state.py`：温度和设备状态的一次性提交存储与审计。
- `nvme_mi/metrics.py`：线程安全计数器和水位指标。
- `nvme_mi/acceptance.py`：策展场景、基线负载、混沌故障导演和 SLA 门控。
- `tests/test_nvme_mi.py`：绑定、重复、reset、超时、预算、幂等和并发回归。
- `validate.py`：命令行入口和 JSON 报告输出。
- `run_checks.sh`：编译、单元测试和完整验收。

## 最近一次一键验证

`./run_checks.sh` 在当前环境中通过 11 个单元测试和 18 项验收检查。完整混沌负载为 1000/1000 正确完成、`wrong=0`、`audit_errors=0`；注入 3 组交叉响应、5 次 reset、42 次晚到/围栏响应和 18 次重复线响应，错配与晚到均被拒绝且没有重复存储提交。吞吐门控使用 5 轮、每轮 2000 条命令的配对测量，比率样本约为 `[0.954, 0.974, 0.927, 0.948, 0.953]`，中位数约 `0.953`；最大 reset 恢复样本约 `0.0014s`；排队内存高水位为 `35,547` 字节，低于 `2,097,152` 字节上限。
