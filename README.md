# 数据库检修 CronJob 暂停服务

数据库检修前，值班员用本服务按**检修单号**暂停同一命名空间下会访问该库的
Kubernetes CronJob；检修完成后凭**原单号**恢复。服务保证：

- 同一任务被多张未结束检修单引用时持续暂停，**最后一张单结束后才恢复**；
- 恢复目标是**第一张单受理前该任务的原始 `spec.suspend`（基线）**；
- 接口**逐项返回**处理结果，并明确列出 `retryable_jobs`（待重试任务）；
- 即使 Kubernetes 已更新暂停状态但响应超时，甚至服务进程重启，
  按原单号重新提交即可从断点续作，引用计数不会重复、基线不会丢失；
- 批量受理按 16 项一批处理，64 项全部成功时只需 6 次写事务；
  任意时刻“已发出暂停请求但结果尚未落盘”的任务不超过 16 项。

## 目录结构

```
app/                  FastAPI 检修暂停服务
  main.py             HTTP 路由（/orders/start、/orders/end、/orders、/cronjobs）
  service.py          工单状态机 + 引用计数 + 崩溃恢复（核心逻辑）
  k8s_client.py       Kubernetes batch/v1 CronJob 客户端（错误归一化）
  db.py               SQLite 持久化（WAL）
  schemas.py          请求/响应模型与状态枚举
fake_k8s/             本地 Kubernetes API 替身（可复现“已生效但超时”）
  app.py              batch/v1 CronJob 的 GET/PATCH + 故障注入管理接口
  store.py            内存对象存储、故障规则、审计日志
tests/                27 个端到端用例（含真实 HTTP 超时与进程重启模拟）
scripts/
  run_local.sh        不用 Docker 的本地双进程启动
  e2e_check.py        三阶段端到端校验脚本（含两次重启）
demo.sh               docker compose 一键演示
docker-compose.yml    maintenance-api + fake-k8s 两个服务
Dockerfile
```

## 快速开始（docker compose）

```bash
docker compose up --build
# 检修服务:  http://localhost:8000  （Swagger 文档 /docs）
# K8s 替身:  http://localhost:8001
```

替身在启动时播种了三个 CronJob（见 `docker-compose.yml` 的 `FAKE_K8S_SEED`）：

| 命名空间 | CronJob | 受理前 suspend |
| --- | --- | --- |
| db-maint | backup-job | false（运行） |
| db-maint | cleanup-job | false（运行） |
| db-maint | report-job | **true（本就暂停）** |

另开终端运行完整演示（正常流程 + 超时续作 + 重叠工单 + 基线恢复）：

```bash
./demo.sh
```

## 接口

### 1. 受理检修单（暂停）

```bash
curl -sS -X POST http://localhost:8000/orders/start \
  -H 'Content-Type: application/json' \
  -d '{
    "order_id": "WO-20261128-01",
    "namespace": "db-maint",
    "cron_jobs": ["backup-job", "cleanup-job"]
  }'
```

响应逐项给出每个任务的 `state`、`retryable`、`message`、当前 `suspend`，
并汇总 `retryable_jobs`。同一单号重复提交即为**续作/重试**（清单不一致会返回 409）。

### 2. 结束检修单（恢复）

```bash
curl -sS -X POST http://localhost:8000/orders/end \
  -H 'Content-Type: application/json' -d '{"order_id": "WO-20261128-01"}'
```

### 3. 查询

- `GET /orders/{order_id}`：工单与逐项状态
- `GET /orders`：全部工单
- `GET /cronjobs`：每个任务的基线、当前暂停态、引用计数

### 任务项状态机

```
开始: PENDING_START ──> SUSPENDING ──> SUSPENDED（终态）
                         └─ 超时/5xx ─> 保持 SUSPENDING（retryable=true，重试先 GET 对账）
                       GET 404/PATCH 404 ─> NOT_FOUND（不可重试终态）
结束: SUSPENDED ──> RESUMING ──> RELEASED（终态）
                     └─ 超时/5xx ─> 保持 RESUMING（retryable=true）
```

## 批量受理的写入与并发上限

一次 `/orders/start` 可能包含几十个任务（典型为 64 个运行中的 CronJob）。
服务层按 `BATCH_SIZE = 16` 分批，并把“上一批的结果”和“本批的处理中状态”
合并成同一个 SQLite 事务：

```
建单: 落盘工单 + 64 个 PENDING_START ────────────commit #1────────────>
批 1: GET 对账(16) -> 落盘基线+SUSPENDING ────────commit #2──> PATCH(16) 结果留在内存
批 2: GET 对账(16) -> 落盘本批处理中状态 ─────────commit #3──> PATCH(16)
批 3: ...                                        commit #4
批 4: ...                                        commit #5
收尾: 落盘末批结果 + 工单阶段                    commit #6──> 返回响应
```

- **写事务上限**：`MAX_START_WRITE_TRANSACTIONS = 12`，由“建单 1 次 +
  批次 10 次 + 收尾 1 次”组成。64 项全部成功时提交 **6 次**写入事务；
  单次最多处理 10 × 16 = 160 项。超出上限的剩余任务保持
  `PENDING_START`（待重试），按原单号续作即可；
- **在途上限**：每批 PATCH 发出后、下一批提交前，最多 16 个任务处于
  “已发出请求但结果尚未落盘”的状态；
- **崩溃边界**：进程在 PATCH 之后、下一次提交之前退出时，丢失的只是
  内存中的一批结果；这些任务在库里仍是 `SUSPENDING`，续作时先 `GET`
  对账——已生效则补登记引用，未生效才补发 PATCH；
- **顺序保证**：基线总是在对应 PATCH 之前提交，因此即使整批结果丢失，
  最后一张单结束时仍能恢复到第一张单受理前的 `suspend`。

## “已生效但响应超时”是怎么被正确处理的

Kubernetes 的 PATCH 超时存在一种危险情况：**服务端对象已经更新，只是响应没回来**。
本服务的处理原则：

1. **先落盘再调用**：下发 PATCH 前，基线 `baseline_suspend` 和 `SUSPENDING`
   状态已写入 SQLite；PATCH 返回前绝不增加引用计数；
2. 超时后任务保持 `SUSPENDING/RESUMING` 并标记 `retryable=true`，
   不假定成功也不假定失败；
3. 重试（或重启后凭原单号续作）时**先 GET 对账**：发现目标状态已生效则补登记
   引用并结项，不会重复 PATCH、不会重复计数；
4. 结束流程同理，且引用计数与每个任务项的 `ref_counted` 标志都持久化，
   任何时刻崩溃都不会产生悬挂引用。

## Kubernetes API 替身（fake-k8s）

替身实现了 `GET/PATCH /apis/batch/v1/namespaces/{ns}/cronjobs/{name}`。
故障注入的关键顺序是**先把 PATCH 合并进对象（状态生效），再挂起/断连**，
从而真实复现“集群已更新但客户端超时”：

```bash
# backup-job 的下一次 PATCH：先生效，再挂起 10 秒（客户端 2 秒超时）
curl -sS -X POST http://localhost:8001/__admin__/faults \
  -H 'Content-Type: application/json' \
  -d '{"method":"PATCH","namespace":"db-maint","name":"backup-job",
       "action":"delay","delay":10,"times":1}'
```

- `action`：`delay`（挂读到超时）、`drop`（生效后重置连接）、`error`（返回 500）；
- `times`：命中次数，`-1` 为永久；规则在动作执行前消费，重试不会被反复命中；
- 也可在单次请求上加头 `X-Fake-K8s-Fault: {"action":"delay","delay":10}`；
- `GET /__admin__/requests`：审计日志，每条记录 `applied`（故障前是否已生效）；
- `GET /__admin__/objects`、`GET /__admin__/state/{ns}/{name}`：查看替身中的对象；
- `POST /__admin__/seed`、`POST /__admin__/reset`、`POST /__admin__/drain`。

## 重启恢复的验证方式

单元测试中用“新建 Database + 新 K8sClient 指向同一 SQLite 文件”模拟进程重启；
真实进程级验证：

```bash
pip install -r requirements.txt
./scripts/run_local.sh                      # 终端 A：启动两个服务
API=http://127.0.0.1:8000 FAKE=http://127.0.0.1:8001 \
  python3 scripts/e2e_check.py 1            # 终端 B：注入故障并受理（出现待重试）
# 杀掉 8000 端口的 uvicorn 后重新执行 run_local.sh 中的 API 启动命令
python3 scripts/e2e_check.py 2              # 重启后续作 + 结束侧再注入一次故障
# 再次重启 API
python3 scripts/e2e_check.py 3              # 原单号结束，校验基线恢复
```

## 运行测试

```bash
pip install -r requirements.txt
python3 -m pytest tests/ -q
```

27 个用例覆盖：完整生命周期、本就暂停任务的基线保持、多单引用计数、
404 不可重试、幂等续作、409 冲突、GET/PATCH 超时与 500、连接中断、
重启后续作、引用不重复计数、HTTP 层状态码与响应结构；以及 64 项批量受理的
写事务上限、在途请求上限、批次中途崩溃后续作/直接结单、单项失败隔离。

## 接入真实集群

通过环境变量切换目标（无需改代码），推荐用 RBAC 限制 ServiceAccount 仅拥有
CronJob 的 `get/patch` 权限：

| 变量 | 说明 | 默认 |
| --- | --- | --- |
| `K8S_BASE_URL` | apiserver 地址，如 `https://kubernetes.default.svc` | `http://fake-k8s:8001` |
| `K8S_TOKEN` | ServiceAccount 令牌 | 空 |
| `K8S_CA_FILE` | 集群 CA 证书路径 | 空（TLS 验证） |
| `K8S_TIMEOUT` | 单次请求超时秒数 | `2.0` |
| `DB_PATH` | SQLite 文件路径（建议挂载持久卷） | `/data/maintenance.db` |

> 部署形态说明：服务按单副本设计，工单处理在进程内串行化并配合 SQLite 事务；
> 多副本部署需更换为带行锁/事务的外部数据库。
