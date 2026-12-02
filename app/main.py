"""FastAPI surface for the cold-store replica replay + export drill."""

from __future__ import annotations

import os
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import RedirectResponse
from pydantic import BaseModel, Field

from .db import (
    ExportNotFound,
    ExportRevoked,
    IngestValidationError,
    ReplayFailure,
    Store,
)

DESCRIPTION = """
本地演练：只读副本按提交顺序回放主库的新增与到期删除。

* **回放**：`POST /ingest` 只把提交追加到回放日志；`POST /replay` 才按 seq（提交顺序）应用，
  失败会整批回滚，读数与导出保持不变。
* **事务**：`POST /ingest` 带 `"as_transaction": true` 时，本次整批操作记为一笔事务
  （每条操作照常各自编号，边界持久化在日志里）。回放时该笔要么整笔生效、要么一笔不动：
  `limit` 按操作条数计数，若下一笔事务超过剩余额度，本轮停在它前面并在 `blocked` 里
  返回这笔所需条数；重启后按已保存的水位和事务边界接着回放。旧日志与未勾选项的操作
  仍是逐条独立回放。
* **普通查询**：`GET /points/{point}/readings` 只返回回放后的现状（已删读数不出现），
  因此换探头事务只会整体可见——要么看到旧探头读数，要么看到切换后的新读数。
* **导出**：`POST /exports` 在开启时固定当时可见的读数编号（不复制读数），
  之后用 `GET /exports/{id}/readings?after=<last id>` 按编号翻页，读原快照。
* **留存上限**：仍被导出使用的已删读数最多保留 `RETENTION_LIMIT` 条（共用只算一条）。
  超额时从最早创建、且仍需要这些读数的导出开始撤销；被撤导出取页返回 **410**，
  其余导出照常翻页。
"""


class Op(BaseModel):
    op: str = Field(description="`insert` or `delete`")
    id: int = Field(gt=0, description="reading id")
    point: str | None = Field(default=None, description="measurement point (insert only)")
    value: float | None = Field(default=None, description="reading value (insert only)")


class IngestRequest(BaseModel):
    ops: list[Op] = Field(min_length=1)
    as_transaction: bool = Field(
        default=False,
        description=(
            "register this whole batch as one transaction: every op still gets its own seq, "
            "but replay applies the batch atomically (or skips it when the limit cannot cover it)"
        ),
    )

    model_config = {
        "json_schema_extra": {
            "examples": [
                {
                    "as_transaction": True,
                    "ops": [
                        {"op": "delete", "id": 101},
                        {"op": "insert", "id": 201, "point": "cold-1", "value": -19.8},
                    ],
                }
            ]
        }
    }


class ReplayRequest(BaseModel):
    limit: int | None = Field(
        default=None,
        ge=1,
        description=(
            "apply at most this many pending ops, counted per op; a transaction that would "
            "exceed the remaining budget is not split — the round stops before it and its "
            "required op count is returned in `blocked`"
        ),
    )
    fail_at_seq: int | None = Field(
        default=None,
        ge=1,
        description="simulate a replay failure before this seq; the whole attempt rolls back",
    )

    model_config = {"json_schema_extra": {"examples": [{"limit": 10}]}}


class ExportRequest(BaseModel):
    point: str = Field(min_length=1)

    model_config = {"json_schema_extra": {"examples": [{"point": "cold-1"}]}}


def create_app(db_path: str | None = None, retention_limit: int | None = None) -> FastAPI:
    db_path = db_path or os.environ.get("DB_PATH") or str(
        Path(__file__).resolve().parent.parent / "data" / "replica.db"
    )
    retention_limit = (
        retention_limit
        if retention_limit is not None
        else int(os.environ.get("RETENTION_LIMIT", "2"))
    )
    store = Store(db_path, retention_limit=retention_limit)

    @asynccontextmanager
    async def lifespan(_: FastAPI):
        yield
        store.close()

    app = FastAPI(
        title="Cold-store replica replay & export drill",
        version="1.0.0",
        description=DESCRIPTION,
        lifespan=lifespan,
    )
    app.state.store = store

    def _store(request: Request) -> Store:
        return request.app.state.store

    @app.get("/", include_in_schema=False)
    def root() -> RedirectResponse:
        return RedirectResponse(url="/docs")

    @app.get("/health")
    def health() -> dict[str, str]:
        return {"status": "ok"}

    @app.post("/ingest", summary="Append primary commits to the replay log")
    def ingest(request: Request, body: IngestRequest) -> dict:
        try:
            return _store(request).ingest(
                [op.model_dump() for op in body.ops],
                as_transaction=body.as_transaction,
            )
        except IngestValidationError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc

    @app.post("/replay", summary="Replay pending ops in commit order")
    def replay(request: Request, body: ReplayRequest | None = None) -> dict:
        body = body or ReplayRequest()
        try:
            return _store(request).replay(limit=body.limit, fail_at_seq=body.fail_at_seq)
        except ReplayFailure as exc:
            raise HTTPException(
                status_code=409,
                detail={
                    "error": "replay_failed",
                    "seq": exc.seq,
                    "message": exc.message,
                    "rolled_back": True,
                },
            ) from exc

    @app.get("/points/{point}/readings", summary="Current post-replay view for a point")
    def point_readings(
        request: Request,
        point: str,
        after: int = Query(default=0, ge=0, description="keyset cursor: last id already seen"),
        limit: int = Query(default=50, ge=1, le=200),
    ) -> dict:
        return _store(request).point_readings(point, after=after, limit=limit)

    @app.post("/exports", status_code=201, summary="Open an export snapshot for a point")
    def open_export(request: Request, body: ExportRequest) -> dict:
        return _store(request).open_export(body.point)

    @app.get("/exports/{export_id}", summary="Export metadata and revocation state")
    def export_meta(request: Request, export_id: str) -> dict:
        try:
            return _store(request).export_meta(export_id)
        except ExportNotFound as exc:
            raise HTTPException(status_code=404, detail="export not found") from exc

    @app.get("/exports/{export_id}/readings", summary="Page an export snapshot by reading id")
    def export_page(
        request: Request,
        export_id: str,
        after: int = Query(default=0, ge=0, description="keyset cursor: last id already seen"),
        limit: int = Query(default=50, ge=1, le=200),
    ) -> dict:
        try:
            return _store(request).export_page(export_id, after=after, limit=limit)
        except ExportNotFound as exc:
            raise HTTPException(status_code=404, detail="export not found") from exc
        except ExportRevoked as exc:
            raise HTTPException(
                status_code=410,
                detail={
                    "error": "export_revoked",
                    "export_id": exc.export_id,
                    "revoked_at": exc.revoked_at,
                    "reason": exc.reason,
                },
            ) from exc

    @app.get("/state", summary="Replica watermark, retained deleted readings, export list")
    def state(request: Request) -> dict:
        return _store(request).state()

    return app


app = create_app()
