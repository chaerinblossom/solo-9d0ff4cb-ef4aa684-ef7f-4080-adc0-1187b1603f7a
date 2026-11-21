"""FastAPI 归并服务。

端点
----
POST   /jobs                       登记作业（static 一次性 / append 追加模式）
GET    /jobs                       作业列表
GET    /jobs/{job_id}              作业状态
POST   /jobs/{job_id}/segments/{order}/seal   封段（append 模式；幂等）
POST   /jobs/{job_id}/advance      推进并发布一页，回收耗尽的段文件
POST   /jobs/{job_id}/run          连续推进到结束（追加模式可能停在等待态）
GET    /jobs/{job_id}/pages        已发布页清单
GET    /jobs/{job_id}/pages/{no}   单页读取（NDJSON 流式）
GET    /jobs/{job_id}/pages/{no}/json  单页读取（JSON 数组）
GET    /mount                      查看挂载目录（便于在 /docs 对照登记）
GET    /healthz                    健康检查
"""

from __future__ import annotations

import json
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, HTTPException
from fastapi.responses import StreamingResponse

from .config import Settings
from .engine import (
    EngineError,
    JobNotFound,
    MergeService,
    SegmentNotFound,
    SegmentNotReady,
)
from .models import (
    AdvanceResult,
    JobCreate,
    JobStatus,
    PageMeta,
    RunResult,
    SealResult,
)


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or Settings.from_env()
    service = MergeService(mount_dir=settings.mount_dir, work_dir=settings.work_dir)

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> Any:
        # 启动即确保目录存在；状态恢复是惰性的，在首次访问作业时对账
        settings.mount_dir.mkdir(parents=True, exist_ok=True)
        settings.work_dir.mkdir(parents=True, exist_ok=True)
        yield

    app = FastAPI(
        title="离线归并发布服务",
        version="1.1.0",
        description=(
            "k 路已排序 JSONL 段的末道归并：逐页发布、单页读取、"
            "发布后回收段文件，支持进程中断后续跑，不漏不重。\n\n"
            "追加模式（登记时 mode=\"append\"）：排序进程可继续向各路独占的 "
            "JSONL 段按整数键非降序追加（换行结束一条记录）；写完一路调用 "
            "封段端点封口，末行未写完返回 409，重复封段不改变进度。"
            "未封段暂时读不到完整记录时推进停在等待态（waiting 列出在等哪些段），"
            "已发布进度保持不变；只有所有段封口且读尽才发末页短页。"
        ),
        lifespan=lifespan,
    )

    def _raise_engine(e: EngineError) -> HTTPException:
        if isinstance(e, JobNotFound):
            return HTTPException(status_code=404, detail=str(e))
        if isinstance(e, SegmentNotFound):
            return HTTPException(status_code=404, detail=str(e))
        if isinstance(e, SegmentNotReady):
            return HTTPException(status_code=409, detail=str(e))
        return HTTPException(status_code=400, detail=str(e))

    @app.get("/healthz", tags=["meta"])
    def healthz() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/mount", tags=["meta"])
    def show_mount() -> dict[str, Any]:
        """列出挂载目录下的 JSONL 文件（相对路径），登记作业时照抄即可。"""
        root = settings.mount_dir
        files: list[str] = []
        if root.exists():
            for p in sorted(root.rglob("*")):
                if p.is_file() and p.suffix == ".jsonl":
                    files.append(str(p.relative_to(root)))
        return {"mount_dir": str(root), "jsonl_files": files}

    @app.post("/jobs", response_model=JobStatus, status_code=201, tags=["jobs"])
    def register_job(req: JobCreate) -> JobStatus:
        try:
            return service.register_job(req)
        except EngineError as e:
            raise _raise_engine(e) from e

    @app.get("/jobs", response_model=list[JobStatus], tags=["jobs"])
    def list_jobs() -> list[JobStatus]:
        return service.list_jobs()

    @app.get("/jobs/{job_id}", response_model=JobStatus, tags=["jobs"])
    def get_job(job_id: str) -> JobStatus:
        try:
            return service.get_status(job_id)
        except EngineError as e:
            raise _raise_engine(e) from e

    @app.post(
        "/jobs/{job_id}/segments/{order}/seal",
        response_model=SealResult,
        tags=["jobs"],
    )
    def seal_segment(job_id: str, order: int) -> SealResult:
        """封段：宣告该路已写完。

        - 末行未以换行结束（半行）时返回 409，状态不变；
        - 重复封段（含 static 模式）幂等：``sealed_already=true``，进度不变；
        - 段文件从未出现视同空段，允许直接封口。
        """
        try:
            return service.seal_segment(job_id, order)
        except EngineError as e:
            raise _raise_engine(e) from e

    @app.post("/jobs/{job_id}/advance", response_model=AdvanceResult, tags=["jobs"])
    def advance_job(job_id: str) -> AdvanceResult:
        """推进一轮：发布下一页并回收耗尽段。

        追加模式下若任一未封段暂时读不到下一条完整记录，不发布新页
        （``page_no=null``），由 ``waiting`` 给出在等哪些段及原因，
        已发布进度保持不变；作业已结束时同样 ``page_no=null`` 且
        ``finished=true``。
        """
        try:
            return service.advance(job_id)
        except EngineError as e:
            raise _raise_engine(e) from e

    @app.post("/jobs/{job_id}/run", response_model=RunResult, tags=["jobs"])
    def run_job(job_id: str, max_pages: int | None = None) -> RunResult:
        """服务端连续推进；max_pages 用于分批驱动。

        追加模式下遇到未封段等待会停下并返回 ``waiting``，已发布的页
        与进度不变，待写入方补齐 / 封段后再次调用即可继续。
        """
        try:
            return service.run_to_end(job_id, max_pages=max_pages)
        except EngineError as e:
            raise _raise_engine(e) from e

    @app.get("/jobs/{job_id}/pages", response_model=list[PageMeta], tags=["pages"])
    def list_pages(job_id: str) -> list[PageMeta]:
        try:
            return service.list_pages(job_id)
        except EngineError as e:
            raise _raise_engine(e) from e

    @app.get("/jobs/{job_id}/pages/{page_no}", tags=["pages"])
    def read_page(job_id: str, page_no: int, download: bool = False) -> StreamingResponse:
        """单页读取，返回 application/x-ndjson，逐行流式输出。"""
        try:
            meta, lines = service.read_page_lines(job_id, page_no)
        except EngineError as e:
            raise _raise_engine(e) from e

        def _stream() -> Any:
            for line in lines:
                yield line

        headers = {"X-Page-No": str(meta.page_no), "X-Page-Rows": str(meta.rows)}
        if download:
            headers["Content-Disposition"] = f'attachment; filename="{meta.filename}"'
        return StreamingResponse(
            _stream(),
            media_type="application/x-ndjson",
            headers=headers,
        )

    @app.get("/jobs/{job_id}/pages/{page_no}/json", tags=["pages"])
    def read_page_as_json(job_id: str, page_no: int) -> dict[str, Any]:
        """同页内容的 JSON 数组形式，方便浏览器 / 客户端直接消费。"""
        try:
            meta, lines = service.read_page_lines(job_id, page_no)
        except EngineError as e:
            raise _raise_engine(e) from e
        records = [json.loads(line) for line in lines]
        return {"page_no": meta.page_no, "rows": meta.rows, "records": records}

    # 暴露给测试使用
    app.state.service = service
    app.state.settings = settings
    return app


# 模块级默认应用，供 uvicorn app.main:app 使用
app = create_app()
