# Cold-store replica replay & export drill

FastAPI + SQLite 本地演练：冷库值班员从只读副本按测点导出读数，副本同时按提交顺序
追上主库的新增与到期删除。

## 启动

```bash
docker compose up --build -d
# open http://localhost:8000/docs
docker compose down          # keeps the replica-data volume
docker compose down -v       # wipes replica state
```

环境变量：`DB_PATH`（默认 `/data/replica.db`）、`RETENTION_LIMIT`（默认 `2`，
即最多留存 2 条仍被导出使用的已删读数）。本地不带 Docker 时：

```bash
pip install -r requirements.txt
uvicorn app.main:app --reload --port 8000
```

## 演示脚本

在服务运行后、`down` 之前执行，可复现实测结论：

```bash
python scripts/demo.py            # BASE_URL 可覆盖，默认 http://127.0.0.1:8000
```

## API（也可在 /docs 直接点）

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| POST | `/ingest` | 把主库提交按顺序追加到回放日志（不改变可见状态）；`as_transaction: true` 把整批记为一笔事务 |
| POST | `/replay` | 按 seq 回放待应用提交；`limit` 按操作条数分批且不切开事务，`fail_at_seq` 模拟失败并整轮回滚 |
| GET | `/points/{point}/readings` | 回放后的现状，`after`/`limit` 按编号翻页 |
| POST | `/exports` | 开启导出：固定开启时可见的读数编号，不复制读数快照 |
| GET | `/exports/{id}` | 导出状态、开启水位、被撤时间与原因 |
| GET | `/exports/{id}/readings` | 按编号翻页读原快照；被撤销返回 410 |
| GET | `/state` | 回放水位、待回放数、待回放事务边界、留存已删读数、全部导出 |

## 语义要点

1. **按提交顺序回放**：`oplog.seq` 即提交顺序，`replay` 单事务顺序应用；
   任一条失败（含 `fail_at_seq`）整轮回滚——读数、导出、留存、水位全部不变，日志留待重试。
2. **事务化 ingest（换探头场景）**：`/ingest` 带 `as_transaction: true` 时，本次整批操作
   记为一笔事务。每条操作照常各自编号（各占一个 seq），事务边界（首末 seq、条数）持久化在
   `op_transactions` 表。副本查询因此只会看到换探头之前的读数、或整笔切换后的读数，
   绝不会看到"旧读数已撤、新读数未登记"的中间态。未带此选项的操作与旧日志（`txn_id` 为 NULL）
   仍是逐条独立回放。
3. **limit 不切开事务**：`/replay` 的 `limit` 仍按操作条数计数。回放前先按边界把待回放日志
   切成"回放单元"（单条操作 = 1 条的单元，事务 = 多操作单元）；本轮只取能整笔放入剩余额度的
   单元日志正文。下一笔超过剩余额度时停在它前面，响应的 `blocked` 给出该笔的
   `first_seq`/`last_seq`/`required_ops`（所需条数）和 `remaining_limit`，水位不移动。
4. **重启续播**：事务边界与 `applied_seq` 水位都在 SQLite 里落盘；进程重启后从已保存水位
   接着按同样规则回放，旧库启动时自动 `ALTER TABLE` 加列迁移，历史日志保持逐条语义。
5. **普通查询看现状**：测点查询只返回 `status='active'` 的读数，按 id 升序 keyset 翻页；
   水位只会落在回放单元末尾，所以查询不可能落在一笔事务中间。
6. **导出轻量开启**：开启时只把当时可见的读数 id 写入 `export_pins`（外加一个全局
   单调 `created_seq` 作为先后次序），不复制读数内容；之后翻页通过 id join 回读原行。
7. **回放不等导出**：整个进程一把可重入锁，回放与取页都是短事务，导出没有"会话"要关闭。
8. **留存上限**：仍被任一启用导出使用的已删读数（悬挂行的 `status='deleted'`）最多保留
   `RETENTION_LIMIT` 条，**按去重后的读数编号计数**，多条导出共用只算一条。每个删除操作
   应用后检查一次；超额时反复挑"仍需要已删读数、创建最早"的启用导出撤销，直到不超额或
   没有可撤的导出。撤销会释放它的编号，独占的已删行随即被清理。
9. **撤销后**：该导出再取页返回 `410 export_revoked`（附撤销时间/原因）；其它导出继续
   翻自己的原快照，未受影响的导出页无需重开。

## 代码结构

- `app/db.py` — SQLite 模式（含 `oplog.txn_id` 与 `op_transactions` 边界表、旧库自动迁移）、
  回放引擎（回放单元切分、事务级 limit 拦截、失败回滚）、留存与撤销、导出的 keyset 查询。
- `app/main.py` — FastAPI 路由与 OpenAPI 文档，`create_app()` 便于测试。
- `tests/test_api.py` — 18 个用例覆盖回放顺序/分批/失败回滚、现状查询、导出快照、
  共用计数、按早到晚撤销、410 与继续翻页、参数校验，以及事务边界登记、limit 卡事务、
  整笔回滚、重启续播、旧库迁移与旧日志逐条回放。
- `scripts/demo.py` — 实跑一遍：留存撤销、普通失败回滚，外加**额度卡在换探头事务中间**与
  **事务回放失败整轮回滚**两个场景，最后打印每个导出是撤销还是仍可翻页。
