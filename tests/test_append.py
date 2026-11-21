"""追加模式（mode="append"）测试：半行、封段、等待态、重启续跑、回收时机。

场景背景：排序进程还在向各路独占的段文件里按整数键非降序追加 JSONL，
下游需要边追加边读归并结果。
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from app.engine import (
    EngineError,
    MergeService,
    SegmentNotReady,
    page_filename,
)
from app.models import JobCreate, SegmentSpec

from .conftest import write_segment


def _append_job(mount: Path, job_id: str = "app", page_size: int = 3) -> JobCreate:
    """登记一个三路追加作业；段文件先不创建。"""
    return JobCreate(
        job_id=job_id,
        key_field="key",
        page_size=page_size,
        mode="append",
        segments=[
            SegmentSpec(path=f"segments/run-{i}.jsonl", order=i) for i in range(3)
        ],
    )


def _seg(mount: Path, order: int) -> Path:
    return mount / "segments" / f"run-{order}.jsonl"


def _append_line(path: Path, key: int, payload: str | None = None,
                 newline: bool = True) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    rec = json.dumps({"key": key, "payload": payload or f"k{key}"})
    with open(path, "ab") as f:
        f.write(rec.encode("utf-8") + (b"\n" if newline else b""))


def _append_partial_then_complete(path: Path, key: int) -> None:
    """先写半行（无换行），再只补换行把同一行补完整。"""
    path.parent.mkdir(parents=True, exist_ok=True)
    rec = json.dumps({"key": key, "payload": "patched"})
    with open(path, "ab") as f:
        f.write(rec.encode("utf-8"))
    with open(path, "ab") as f:
        f.write(b"\n")


def _published_keys(work: Path, job_id: str, n_pages: int) -> list[int]:
    out: list[int] = []
    for no in range(1, n_pages + 1):
        p = work / job_id / page_filename(no)
        out.extend(json.loads(line)["key"]
                   for line in p.read_text().splitlines() if line.strip())
    return out


# --------------------------------------------------------------------- #
# 1. 登记：段可以全部缺失；状态为未封口
# --------------------------------------------------------------------- #
def test_append_register_with_missing_segments(service: MergeService, dirs):
    mount, _ = dirs
    status = service.register_job(_append_job(mount))
    assert status.mode == "append"
    assert all(not s.sealed for s in status.segments)
    assert status.published_pages == 0 and not status.finished


def test_append_register_accepts_partial_tail(service: MergeService, dirs):
    mount, _ = dirs
    p = _seg(mount, 0)
    _append_line(p, 1)
    _append_line(p, 2, newline=False)  # 末行半行
    # 登记不报错，半行被忽略；last_key 停在最后一条完整行
    status = service.register_job(_append_job(mount))
    seg0 = next(s for s in status.segments if s.order == 0)
    assert seg0.last_key == 1 and not seg0.sealed


def test_static_mode_still_requires_existing_files(service: MergeService, dirs):
    mount, _ = dirs
    req = JobCreate(
        job_id="stc", key_field="key", page_size=2,
        segments=[SegmentSpec(path="nope.jsonl", order=0)],
    )
    with pytest.raises(EngineError, match="不存在"):
        service.register_job(req)


# --------------------------------------------------------------------- #
# 2. 等待态：任一未封段给不出完整记录就不推进、不发页、进度不变
# --------------------------------------------------------------------- #
def test_blocked_when_any_segment_missing(service: MergeService, dirs):
    mount, work = dirs
    service.register_job(_append_job(mount))
    # 只有路0 有数据，路1/2 文件都还没出现
    _append_line(_seg(mount, 0), 1)

    r = service.advance("app")
    assert r.page_no is None and r.rows == 0 and not r.finished
    assert {(w.order, w.reason) for w in r.waiting} == {
        (1, "missing"), (2, "missing")}
    assert service.get_status("app").published_pages == 0
    assert not list((work / "app").glob(f"page-*"))  # 没有任何页文件


def test_blocked_on_half_line_and_progress_unchanged(service: MergeService, dirs):
    mount, work = dirs
    service.register_job(_append_job(mount, page_size=2))
    _append_line(_seg(mount, 0), 1)
    _append_line(_seg(mount, 1), 2)
    _append_line(_seg(mount, 2), 3, newline=False)  # 路2 半行

    r1 = service.advance("app")
    assert r1.page_no is None
    assert len(r1.waiting) == 1
    w = r1.waiting[0]
    assert (w.order, w.path, w.reason) == (2, "segments/run-2.jsonl", "partial_line")
    # 状态与页文件原样未动
    assert service.get_status("app").published_pages == 0
    assert not list((work / "app").glob("page-*"))

    # 半行补齐后同一次推进即可发布，且不丢半行那条。给三路各再备一条
    # 完整行，避免未封段补读撞 EOF 进入等待；页容量 2 -> 先发满页
    with open(_seg(mount, 2), "ab") as f:
        f.write(b"\n")
    _append_line(_seg(mount, 0), 10)
    _append_line(_seg(mount, 1), 11)
    r2 = service.advance("app")
    assert r2.page_no == 1 and r2.rows == 2
    assert _published_keys(work, "app", 1) == [1, 2]


def test_run_to_end_stops_and_reports_waiting(service: MergeService, dirs):
    mount, _ = dirs
    service.register_job(_append_job(mount, page_size=2))
    for k in (1, 3):
        _append_line(_seg(mount, 0), k)
    _append_line(_seg(mount, 1), 2)
    # 路2 缺失 -> run 停下并报告等待段，published 为空
    run = service.run_to_end("app")
    assert run.finished is False and run.published == []
    assert [w.order for w in run.waiting] == [2]
    assert all(w.reason == "missing" for w in run.waiting)


# --------------------------------------------------------------------- #
# 3. 封段：半行拒绝、重复封段幂等、缺失文件视同空段
# --------------------------------------------------------------------- #
def test_seal_rejects_half_line(service: MergeService, dirs):
    mount, _ = dirs
    service.register_job(_append_job(mount))
    _append_line(_seg(mount, 1), 5, newline=False)
    with pytest.raises(SegmentNotReady):
        service.seal_segment("app", 1)
    # 被拒绝后仍是未封口状态
    status = service.get_status("app")
    assert next(s for s in status.segments if s.order == 1).sealed is False


def test_seal_is_idempotent(service: MergeService, dirs):
    mount, _ = dirs
    service.register_job(_append_job(mount))
    r1 = service.seal_segment("app", 0)
    assert r1.sealed and r1.sealed_already is False
    r2 = service.seal_segment("app", 0)  # 重复封段
    assert r2.sealed and r2.sealed_already is True
    # static 作业的段登记即封口，封段调用同样幂等
    write_segment(mount, "s.jsonl", [1, 2])
    req = JobCreate(job_id="stc", key_field="key", page_size=2,
                    segments=[SegmentSpec(path="s.jsonl", order=0)])
    service.register_job(req)
    r3 = service.seal_segment("stc", 0)
    assert r3.sealed_already is True


def test_seal_unknown_order_raises(service: MergeService, dirs):
    mount, _ = dirs
    service.register_job(_append_job(mount))
    with pytest.raises(EngineError):
        service.seal_segment("app", 99)


def test_seal_missing_file_treated_as_empty(service: MergeService, dirs):
    mount, work = dirs
    service.register_job(_append_job(mount, page_size=5))
    # 三路都没写过文件，直接全部封口 -> 空作业正常结束
    for order in range(3):
        service.seal_segment("app", order)
    r = service.advance("app")
    assert r.finished and r.page_no is None and r.waiting == []


def test_seal_validates_full_segment(service: MergeService, dirs):
    mount, _ = dirs
    service.register_job(_append_job(mount))
    p = _seg(mount, 0)
    _append_line(p, 5)
    _append_line(p, 3)  # 键回退，登记时文件还没出现所以没被发现
    with pytest.raises(EngineError, match="未排序"):
        service.seal_segment("app", 0)


# --------------------------------------------------------------------- #
# 4. 归并中追加：同键规则不变，只有全封口且读尽才发短页
# --------------------------------------------------------------------- #
def test_incremental_merge_keeps_key_and_order_rules(service: MergeService, dirs):
    mount, work = dirs
    # 页容量 2。未封路补读撞 EOF 即等待，因此每路预先备足多条完整行，
    # 让两次满页推进期间的所有补读都有记录可读
    service.register_job(_append_job(mount, page_size=2))
    for order in range(3):
        for k in (7, 8, 9):
            _append_line(_seg(mount, order), k, payload=f"r{order}-k{k}")
    r = service.advance("app")
    assert r.page_no == 1 and r.rows == 2
    page1 = [json.loads(line) for line in
             (work / "app" / page_filename(1)).read_text().splitlines()]
    # 同键 key=7 按路序输出前两路
    assert [x["payload"] for x in page1] == ["r0-k7", "r1-k7"]

    # 第二页仍是满页：第 3 条 key=7（路2）+ 最小的 key=8（路0）
    r2 = service.advance("app")
    assert r2.page_no == 2 and r2.rows == 2  # 满页，不允许短
    assert _published_keys(work, "app", 2) == [7, 7, 7, 8]

    # 路0/路1 封口；路2 保持未封。先把三路缓冲的记录都推进完，
    # 直到路2 成为唯一还有数据的路。每轮推进前给路2 备足完整行，
    # 避免它自己先撞 eof 等待
    service.seal_segment("app", 0)
    service.seal_segment("app", 1)
    next_key = 10
    for _ in range(8):
        for _ in range(3):  # 一次备足，本轮任意补读都有完整行
            _append_line(_seg(mount, 2), next_key)
            next_key += 1
        r = service.advance("app")
        if r.waiting:  # pragma: no cover - 数据已备足，不应进入
            raise AssertionError(r.waiting)
        st = service.get_status("app")
        if all(s.reclaimed for s in st.segments if s.order in (0, 1)):
            break
    status = service.get_status("app")
    seg0 = next(s for s in status.segments if s.order == 0)
    seg1 = next(s for s in status.segments if s.order == 1)
    seg2 = next(s for s in status.segments if s.order == 2)
    assert seg0.reclaimed and seg1.reclaimed and not seg2.sealed
    assert not _seg(mount, 0).exists() and not _seg(mount, 1).exists()
    assert _seg(mount, 2).exists()

    # 路2 已缓冲的记录还能继续发满页；等缓冲耗尽且不再追加时，
    # 补读必撞未封 EOF -> 等待，不能发短页
    saw_wait = False
    for _ in range(10):
        r = service.advance("app")
        if r.waiting:
            assert [(w.order, w.reason) for w in r.waiting] == [(2, "eof")]
            saw_wait = True
            break
        assert r.rows == status.page_size  # 等待前每一页都必须是满页
    assert saw_wait
    # 等待期间进度不再增加
    progress_at_wait = service.get_status("app").published_pages
    r_again = service.advance("app")
    assert r_again.page_no is None and r_again.waiting
    assert service.get_status("app").published_pages == progress_at_wait

    # 路2 封口后，剩余记录可以发末页短页，作业结束
    service.seal_segment("app", 2)
    run = service.run_to_end("app")
    assert run.finished
    all_keys = _published_keys(work, "app", run.status.published_pages)
    assert all_keys == sorted(all_keys)
    assert all_keys.count(7) == 3 and all_keys.count(8) == 3
    assert all_keys.count(9) == 3
    assert run.status.published_pages >= progress_at_wait


def test_mid_merge_half_line_blocks_other_runs(service: MergeService, dirs):
    """归并途中某路半行挡住下一条：已弹出的记录不发布，等补齐后重跑。"""
    mount, work = dirs
    service.register_job(_append_job(mount, page_size=4))
    _append_line(_seg(mount, 0), 1)
    _append_line(_seg(mount, 1), 2)
    _append_line(_seg(mount, 2), 3)
    # 页容量 4，弹出 3 条后按路序先补路0；路0 的下一条是半行 -> 路0 等待，
    # 另外两路即使还有完整记录也不许继续取
    _append_line(_seg(mount, 0), 4, newline=False)
    _append_line(_seg(mount, 1), 5)
    _append_line(_seg(mount, 2), 6)

    r = service.advance("app")
    assert r.page_no is None
    assert [w.order for w in r.waiting] == [0]
    assert service.get_status("app").published_pages == 0
    assert not list((work / "app").glob("page-*"))

    # 补齐半行；为让重跑能凑满整页，给每个未封路再备一条完整行
    with open(_seg(mount, 0), "ab") as f:
        f.write(b"\n")
    _append_line(_seg(mount, 0), 7)
    _append_line(_seg(mount, 1), 8)
    _append_line(_seg(mount, 2), 9)
    for order in range(3):
        service.seal_segment("app", order)
    run = service.run_to_end("app")
    assert run.finished
    assert _published_keys(work, "app", run.status.published_pages) == [
        1, 2, 3, 4, 5, 6, 7, 8, 9]


def test_inflight_order_violation_rejected_during_advance(
    service: MergeService, dirs
):
    mount, _ = dirs
    # 页容量 2：三路各备两条，第一页可无补读发布
    service.register_job(_append_job(mount, page_size=2))
    p0, p1, p2 = _seg(mount, 0), _seg(mount, 1), _seg(mount, 2)
    _append_line(p0, 10); _append_line(p0, 30)
    _append_line(p1, 11); _append_line(p1, 31)
    _append_line(p2, 12); _append_line(p2, 32)
    r0 = service.advance("app")
    assert r0.page_no == 1 and r0.rows == 2
    assert service.get_status("app").published_pages == 1

    # 写入方违约：路0 追加一个比已发布键更小的完整行，归并读取即报错；
    # 另两路给完整行保证本轮能跑到读路0 的时刻
    _append_line(p0, 9)
    _append_line(p1, 33)
    _append_line(p2, 34)
    with pytest.raises(EngineError, match="未排序"):
        service.advance("app")
    # 失败不影响已发布进度
    assert service.get_status("app").published_pages == 1


# --------------------------------------------------------------------- #
# 5. 回收：封口且记录全数发布后才回收；未封段文件始终保留
# --------------------------------------------------------------------- #
def test_reclaim_only_after_sealed_and_drained(service: MergeService, dirs):
    mount, _ = dirs
    # 页容量 2：三路各备两条，首屏即可连续成页
    service.register_job(_append_job(mount, page_size=2))
    _append_line(_seg(mount, 0), 1); _append_line(_seg(mount, 0), 4)
    _append_line(_seg(mount, 1), 2); _append_line(_seg(mount, 1), 5)
    _append_line(_seg(mount, 2), 3); _append_line(_seg(mount, 2), 6)
    r1 = service.advance("app")
    assert r1.page_no == 1 and r1.reclaimed == []
    assert _seg(mount, 0).exists()  # 未封口，读尽也不回收

    # 封口路0；下一轮补读路0 得到已封 EOF -> 耗尽并回收。
    # 两个未封路都还有第二条完整行，本轮不会先撞 eof 等待
    service.seal_segment("app", 0)
    r2 = service.advance("app")
    assert "segments/run-0.jsonl" in r2.reclaimed
    assert not _seg(mount, 0).exists()
    assert _seg(mount, 1).exists() and _seg(mount, 2).exists()


# --------------------------------------------------------------------- #
# 6. 重启续跑：封段状态、偏移、已发布进度都持久化
# --------------------------------------------------------------------- #
def test_restart_preserves_seals_and_progress(dirs):
    mount, work = dirs
    svc1 = MergeService(mount, work)
    # 页容量 2：三路各备两条，第一页发布不依赖任何未封路的 EOF
    svc1.register_job(_append_job(mount, page_size=2))
    _append_line(_seg(mount, 0), 1); _append_line(_seg(mount, 0), 7)
    _append_line(_seg(mount, 1), 2); _append_line(_seg(mount, 1), 8)
    _append_line(_seg(mount, 2), 3); _append_line(_seg(mount, 2), 9)
    svc1.advance("app")  # 发布页1（1,2）
    page1_bytes = (work / "app" / page_filename(1)).read_bytes()

    # 新进程实例：封段标记与进度都还在
    svc2 = MergeService(mount, work)
    status = svc2.get_status("app")
    assert status.published_pages == 1
    assert all(not s.sealed for s in status.segments)

    # 三路各补一条，路0 的下一条写成半行：页容量 2 弹出
    # 路2(key=3)、路0(key=7) 后首先补读路0，立刻撞半行 -> 等待
    _append_line(_seg(mount, 0), 11, newline=False)
    _append_line(_seg(mount, 1), 10)
    _append_line(_seg(mount, 2), 12)
    r = svc2.advance("app")
    assert r.page_no is None
    w0 = next(w for w in r.waiting if w.order == 0)
    assert w0.reason == "partial_line"
    assert svc2.get_status("app").published_pages == 1

    # 补齐半行 -> 封口路0（验证封段状态本身也要持久化）；全部封口后跑完
    with open(_seg(mount, 0), "ab") as f:
        f.write(b"\n")
    svc2.seal_segment("app", 0)
    # 再开一个新实例，确认封口状态重启后仍有效
    svc3 = MergeService(mount, work)
    assert next(s for s in svc3.get_status("app").segments
                if s.order == 0).sealed
    for order in range(3):
        svc3.seal_segment("app", order)
    run = svc3.run_to_end("app")
    assert run.finished
    assert (work / "app" / page_filename(1)).read_bytes() == page1_bytes
    assert _published_keys(work, "app", run.status.published_pages) == [
        1, 2, 3, 7, 8, 9, 10, 11, 12]
    assert all(s.reclaimed for s in run.status.segments)
    assert not list((mount / "segments").glob("*.jsonl"))


def test_restart_reconciles_reclaim_in_append_mode(dirs):
    """追加模式下复用两阶段回收：unlink 后崩溃，重启补做回收对账。"""
    from tests.test_engine import CrashSimulated  # 复用测试异常

    mount, work = dirs

    def hook(point: str):
        if point == "after_reclaim_unlink":
            raise CrashSimulated(point)

    svc1 = MergeService(mount, work, crash_hook=hook)
    svc1.register_job(_append_job(mount, page_size=5))
    for order in range(3):
        _append_line(_seg(mount, order), order + 1)
        svc1.seal_segment("app", order)
    with pytest.raises(CrashSimulated):
        svc1.advance("app")

    # 中间态：exhausted=True、reclaimed=False
    mid = MergeService(mount, work).get_status("app")
    assert all(s.exhausted and not s.reclaimed for s in mid.segments)

    svc2 = MergeService(mount, work)
    run = svc2.run_to_end("app")
    assert run.finished
    assert all(s.reclaimed for s in run.status.segments)
    assert not list((mount / "segments").glob("*.jsonl"))


# --------------------------------------------------------------------- #
# 7. API 层：封段端点状态码与等待态报文
# --------------------------------------------------------------------- #
def test_append_flow_via_api(client, dirs):
    mount, work = dirs
    body = _append_job(mount, page_size=2).model_dump()
    r = client.post("/jobs", json=body)
    assert r.status_code == 201
    assert r.json()["mode"] == "append"

    # 未知 order -> 404
    assert client.post("/jobs/app/segments/9/seal").status_code == 404

    # 半行封段 -> 409
    _append_line(_seg(mount, 0), 1, newline=False)
    resp = client.post("/jobs/app/segments/0/seal")
    assert resp.status_code == 409
    assert "换行" in resp.json()["detail"]

    # 补齐后封段成功；重复封段幂等
    with open(_seg(mount, 0), "ab") as f:
        f.write(b"\n")
    assert client.post("/jobs/app/segments/0/seal").status_code == 200
    again = client.post("/jobs/app/segments/0/seal").json()
    assert again["sealed_already"] is True

    # 其余两路缺失：advance 报 waiting，不发页
    adv = client.post("/jobs/app/advance").json()
    assert adv["page_no"] is None
    assert [w["order"] for w in adv["waiting"]] == [1, 2]

    # 补齐数据并封口，run 跑完
    _append_line(_seg(mount, 1), 2)
    _append_line(_seg(mount, 2), 3)
    for order in (1, 2):
        client.post(f"/jobs/app/segments/{order}/seal")
    run = client.post("/jobs/app/run").json()
    assert run["finished"] and run["waiting"] == []
    keys = []
    for no in range(1, run["status"]["published_pages"] + 1):
        keys += [x["key"] for x in
                 client.get(f"/jobs/app/pages/{no}/json").json()["records"]]
    assert keys == [1, 2, 3]


def test_append_register_idempotent(client, dirs):
    mount, _ = dirs
    body = _append_job(mount).model_dump()
    assert client.post("/jobs", json=body).status_code == 201
    assert client.post("/jobs", json=body).status_code == 201
    # mode 不一致视为冲突参数
    conflict = dict(body, mode="static")
    conflict["segments"] = [
        {"path": f"segments/run-{i}.jsonl", "order": i} for i in range(3)
    ]
    # static 缺文件先报 400（参数冲突/文件不存在），总之不是幂等成功
    assert client.post("/jobs", json=conflict).status_code in (400, 409)


def test_concurrent_advances_serialized_in_append_mode(dirs):
    """追加模式并发推进：作业锁串行化，发布页数/行数精确不重不漏。"""
    import threading

    mount, work = dirs
    # 每路 40 条有序记录，全部先写好再封口，让工作线程能连续跑到结束
    svc = MergeService(mount, work)
    svc.register_job(_append_job(mount, "appc", page_size=5))
    for order in range(3):
        p = _seg(mount, order)
        for i in range(40):
            _append_line(p, order * 100 + i)
        svc.seal_segment("appc", order)

    errors: list[Exception] = []

    def worker() -> None:
        local = MergeService(mount, work)  # 共享磁盘状态与进程内锁表
        try:
            for _ in range(30):
                r = local.advance("appc")
                if r.finished:
                    return
        except Exception as e:  # noqa: BLE001
            errors.append(e)

    threads = [threading.Thread(target=worker) for _ in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert not errors, errors
    status = MergeService(mount, work).get_status("appc")
    assert status.finished and status.total_published_rows == 120
    got = _published_keys(work, "appc", status.published_pages)
    assert got == sorted(got) and len(got) == 120


def test_openapi_documents_seal_endpoint_and_waiting_schema(client):
    schema = client.get("/openapi.json").json()
    path = "/jobs/{job_id}/segments/{order}/seal"
    assert path in schema["paths"]
    assert "post" in schema["paths"][path]
    # 等待态模型与 mode 字段都在 Schema 里，/docs 可直接交互演示
    assert "WaitingSegment" in schema["components"]["schemas"]
    job_create_props = schema["components"]["schemas"]["JobCreate"]["properties"]
    assert "mode" in job_create_props
