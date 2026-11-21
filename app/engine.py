"""归并引擎：k 路归并 + 分页发布 + 段文件回收 + 断点续跑 + 追加模式。

设计要点
--------
1. 内存占用：每一路任意时刻只保留一条待比较记录，用堆选最小
   ``(key, 路序 order, 路内行序 seq)``。整段文件不进内存，
   通过字节偏移 ``offset`` 顺序扫描。
2. 页是发布单元：先写 ``page-XXXXX.jsonl.tmp``，fsync 后原子
   ``os.replace`` 成正式页文件，再写新的 ``state.json``（同样
   tmp + fsync + replace）。任何时刻崩溃，已发布页都保持原样。
3. 回收（两阶段提交）：某路全部记录随页发布后，先提交
   ``exhausted + 偏移`` 状态，再 unlink 段文件，最后提交
   ``reclaimed`` 标记。任何一步崩溃，重启时 ``_open_job`` 都能
   依据状态对账并补做回收；“未消费但段文件缺失”不可能由本服务
   自身的崩溃产生。
4. 续跑：状态只记录各路下一条待比较记录的字节偏移和已发布页数，
   进程重启后打开文件 ``seek(offset)`` 继续，未发布记录重新参与
   归并，整批不丢不重。封段标记与已发布进度同样落在 state.json，
   重启后继续有效。
5. 追加模式（``mode="append"``）：登记时排序进程可能仍在向各路
   独占的段文件里按整数键非降序追加换行结束的 JSONL。段文件可以
   尚不存在，也允许末尾留着未写完的半行；推进时若任一**未封段**
   暂时读不到下一条完整记录（文件缺失 / 末行无换行），整轮推进
   停在等待态：不从其他路继续取，不发短页，已发布进度原样保留，
   并报告在等哪些段。只有所有段都封口（sealed）且读尽，才允许
   发末页短页并结束作业。
"""

from __future__ import annotations

import heapq
import json
import os
import threading
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Iterable

from .models import (
    AdvanceResult,
    JobCreate,
    JobStatus,
    PageMeta,
    RunResult,
    SealResult,
    SegmentState,
    WaitingSegment,
)

STATE_FILENAME = "state.json"
PAGE_PREFIX = "page-"
PAGE_SUFFIX = ".jsonl"
TMP_SUFFIX = ".tmp"

# 崩溃注入点（测试用）：
#  after_page_tmp       页临时文件写完并 fsync、尚未 rename（正式页不存在）
#  after_page_rename    页已原子发布、state.json 尚未更新
#  after_state_commit   state.json 已原子提交（tmp+rename 均完成）
#  after_reclaim_unlink 段文件已 unlink、reclaimed 标记尚未提交
CrashHook = Callable[[str], None]


def _fsync_dir(path: Path) -> None:
    """fsync 目录，保证 rename / unlink 落盘。"""
    fd = os.open(str(path), os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def atomic_write_bytes(
    dst: Path,
    data: bytes,
    crash_hook: CrashHook | None = None,
    pre_rename_hook: str | None = None,
    post_rename_hook: str | None = None,
) -> None:
    """同目录 tmp + fsync + 原子 rename，崩溃后不会出现半截正式文件。

    可选注入点分别位于 rename 前后，用于模拟两类进程中断。
    """
    dst.parent.mkdir(parents=True, exist_ok=True)
    tmp = dst.with_name(dst.name + TMP_SUFFIX)
    with open(tmp, "wb") as f:
        f.write(data)
        f.flush()
        os.fsync(f.fileno())
    if crash_hook is not None and pre_rename_hook is not None:
        crash_hook(pre_rename_hook)
    os.replace(tmp, dst)
    _fsync_dir(dst.parent)
    if crash_hook is not None and post_rename_hook is not None:
        crash_hook(post_rename_hook)


def page_filename(page_no: int) -> str:
    return f"{PAGE_PREFIX}{page_no:05d}{PAGE_SUFFIX}"


def _page_no_of(name: str) -> int:
    return int(name[len(PAGE_PREFIX) : -len(PAGE_SUFFIX)])


class EngineError(Exception):
    """引擎层错误（输入不合法、状态损坏等）。"""


class JobNotFound(EngineError):
    pass


class SegmentNotFound(EngineError):
    """作业内找不到该 order 的段。"""


class SegmentNotReady(EngineError):
    """封段前置条件不满足（末行还没写完），HTTP 层映射为 409。"""


@dataclass
class _RunReader:
    """某一路在一次 advance 内的运行态。"""

    index: int
    state: SegmentState
    f: Any | None  # 已打开的文本文件对象；等待态（文件缺失）时为 None
    seq: int  # 路内下一条记录的行序号（仅用于堆排序，不持久化）
    wait_reason: str | None = None  # None=正常；"missing"/"partial_line"/"eof"
    # 本轮在该路上已读出的最大键（含预读进堆的条目）。仅在成功发布后
    # 才回写到 state.last_key；等待中止随句柄丢弃，重开时仍以持久化
    # 的 state.last_key 为校验基准，不会把半行/未发布行算进基准
    last_key: int | None = None


@dataclass
class _HeapEntry:
    """堆条目。堆只按 (key, order, seq) 排序，三者天然唯一：
    order 区分路，seq 区分路内行序；其余字段不参与比较。"""

    key: int
    order: int
    seq: int
    run_index: int = field(compare=False)
    offset: int = field(default=0, compare=False)
    raw: bytes = field(default=b"", compare=False)
    # 该记录在路内的前一个键：校验用，随条目走，等待中止时随句柄一起丢弃，
    # 不会污染持久化的 state.last_key
    prev_key: int | None = field(default=None, compare=False)

    def __lt__(self, other: "_HeapEntry") -> bool:
        return (self.key, self.order, self.seq) < (other.key, other.order, self.seq)


class MergeService:
    """归并服务，按挂载目录管理多个作业。"""

    # 类级锁表：同进程内多个服务实例（如测试、多 app）操作同一作业也互斥。
    # key = (工作目录, job_id)，不同工作目录互不影响。
    _global_locks: dict[tuple[str, str], threading.Lock] = {}
    _global_locks_guard = threading.Lock()

    def __init__(self, mount_dir: Path, work_dir: Path, crash_hook: CrashHook | None = None):
        self.mount_dir = Path(mount_dir).resolve()
        self.work_dir = Path(work_dir).resolve()
        self.mount_dir.mkdir(parents=True, exist_ok=True)
        self.work_dir.mkdir(parents=True, exist_ok=True)
        self._crash_hook: CrashHook | None = crash_hook

    # ------------------------------------------------------------------ #
    # 路径与校验
    # ------------------------------------------------------------------ #
    def _job_dir(self, job_id: str) -> Path:
        if "/" in job_id or "\\" in job_id or ".." in job_id:
            raise EngineError(f"非法 job_id: {job_id}")
        return (self.work_dir / job_id).resolve()

    def _state_path(self, job_id: str) -> Path:
        return self._job_dir(job_id) / STATE_FILENAME

    def _segment_path(self, rel: str) -> Path:
        p = (self.mount_dir / rel).resolve()
        # 防目录穿越：段文件必须在挂载目录内
        if self.mount_dir not in p.parents and p != self.mount_dir:
            raise EngineError(f"段路径越出挂载目录: {rel}")
        return p

    def _read_state(self, job_id: str) -> JobStatus:
        path = self._state_path(job_id)
        if not path.exists():
            raise JobNotFound(f"作业不存在: {job_id}")
        try:
            return JobStatus.model_validate(json.loads(path.read_text(encoding="utf-8")))
        except (ValueError, OSError) as e:
            raise EngineError(f"状态文件损坏: {path}: {e}") from e

    def _write_state(self, job_id: str, status: JobStatus) -> None:
        data = (json.dumps(status.model_dump(), ensure_ascii=False) + "\n").encode("utf-8")
        atomic_write_bytes(
            self._state_path(job_id),
            data,
            crash_hook=self._crash_hook,
            post_rename_hook="after_state_commit",
        )

    def _get_lock(self, job_id: str) -> threading.Lock:
        key = (str(self.work_dir), job_id)
        with self._global_locks_guard:
            lock = self._global_locks.get(key)
            if lock is None:
                lock = threading.Lock()
                self._global_locks[key] = lock
            return lock

    # ------------------------------------------------------------------ #
    # 登记
    # ------------------------------------------------------------------ #
    def register_job(self, req: JobCreate) -> JobStatus:
        job_dir = self._job_dir(req.job_id)
        with self._get_lock(req.job_id):
            state_path = job_dir / STATE_FILENAME
            if state_path.exists():
                existing = self._read_state(req.job_id)
                # 幂等：登记参数一致则直接返回当前状态，便于客户端重试
                same = (
                    existing.key_field == req.key_field
                    and existing.page_size == req.page_size
                    and existing.mode == req.mode
                    and [s.path for s in existing.segments] == [s.path for s in req.segments]
                    and [s.order for s in existing.segments] == [s.order for s in req.segments]
                )
                if same:
                    return existing
                raise EngineError(f"作业 {req.job_id} 已存在且登记参数不一致")

            # 校验段文件。
            # - static：必须存在且完整、键为整数且全局非降序；
            # - append：允许文件尚不存在；存在时只校验已写完（带换行）的
            #   完整行，末尾半行留给写入方补齐后再读。
            append = req.mode == "append"
            seg_states: list[SegmentState] = []
            for seg in req.segments:
                p = self._segment_path(seg.path)
                if not p.is_file():
                    if append:
                        seg_states.append(
                            SegmentState(path=seg.path, order=seg.order, sealed=False)
                        )
                        continue
                    raise EngineError(f"段文件不存在: {seg.path}")
                last_key = self._validate_sorted_segment(
                    p, req.key_field, seg.path, allow_partial_tail=append
                )
                seg_states.append(
                    SegmentState(
                        path=seg.path,
                        order=seg.order,
                        sealed=not append,
                        # static 登记时已全量排序校验，归并阶段不再重复检查；
                        # append 只校验了当前完整行，后续追加要靠 last_key 续查
                        last_key=last_key if append else None,
                    )
                )

            job_dir.mkdir(parents=True, exist_ok=True)
            status = JobStatus(
                job_id=req.job_id,
                key_field=req.key_field,
                page_size=req.page_size,
                mode=req.mode,
                segments=seg_states,
                published_pages=0,
                total_published_rows=0,
                finished=False,
                next_page_no=1,
                page_counts=[],
            )
            self._write_state(req.job_id, status)
            return status

    def _validate_sorted_segment(
        self,
        path: Path,
        key_field: str,
        rel: str,
        allow_partial_tail: bool = False,
        partial_error: type[EngineError] = EngineError,
    ) -> int | None:
        """流式校验：每行是 JSON 对象，键为整数，且键非降序。

        ``allow_partial_tail=True``（追加模式登记）时，文件末尾未以换行
        结束的半行视为写入进行中，跳过不校验；封段时不允许半行，抛
        ``partial_error``（默认 :class:`EngineError`，封段传
        :class:`SegmentNotReady` 以映射 409）。
        返回最后一个通过校验的整数键（没有完整行时为 None）。
        """
        prev: int | None = None
        with open(path, "rb") as f:
            for lineno, raw in enumerate(f, 1):
                if not raw.strip():
                    continue
                if not raw.endswith(b"\n"):
                    if allow_partial_tail:
                        break
                    raise partial_error(
                        f"{rel}:{lineno} 末行未以换行结束，记录尚未写完"
                    )
                self._check_line(raw, key_field, rel, lineno, prev)
                prev = json.loads(raw)[key_field]
        return prev

    @staticmethod
    def _check_line(
        raw: bytes, key_field: str, rel: str, lineno: int, prev: int | None
    ) -> None:
        try:
            rec = json.loads(raw)
        except json.JSONDecodeError as e:
            raise EngineError(f"{rel}:{lineno} 不是合法 JSON: {e}") from e
        if not isinstance(rec, dict):
            raise EngineError(f"{rel}:{lineno} 不是 JSON 对象")
        key = rec.get(key_field)
        if not isinstance(key, int) or isinstance(key, bool):
            raise EngineError(f"{rel}:{lineno} 键字段 {key_field!r} 不是整数")
        if prev is not None and key < prev:
            raise EngineError(f"{rel}:{lineno} 键 {key} 小于前一键 {prev}，段未排序")

    # ------------------------------------------------------------------ #
    # 封段（append 模式）
    # ------------------------------------------------------------------ #
    def seal_segment(self, job_id: str, order: int) -> SealResult:
        """宣告某一路写完并封口。

        - 末行未写完（无换行结束）时拒绝（:class:`SegmentNotReady`）；
        - 已封口 / static 模式的段重复调用不改变任何进度，原样返回；
        - 段文件缺失视同空段，允许直接封口；
        - 封口前对整段做一次全量排序校验，写入方违约（坏 JSON / 键非
          整数 / 键回退）在这里集中暴露。
        """
        with self._get_lock(job_id):
            status = self._read_state(job_id)
            seg = next((s for s in status.segments if s.order == order), None)
            if seg is None:
                raise SegmentNotFound(f"作业 {job_id} 不存在 order={order} 的段")
            if seg.sealed:
                # 幂等：重复封段不改变进度
                return SealResult(
                    order=seg.order,
                    path=seg.path,
                    sealed=True,
                    sealed_already=True,
                    status=status,
                )
            if seg.exhausted or seg.reclaimed:
                # 防御性分支：正常流程下未封段不会先耗尽
                raise EngineError(f"段 {seg.path} 已消费完，不能再封段")

            p = self._segment_path(seg.path)
            if p.exists():
                # 全量校验：半行直接拒绝（409），不允许带半行封口。
                # 注意这里只验证、不回写 last_key：last_key 是“归并已
                # 消费到的键”，只能随发布推进；封段时文件里可能还有大量
                # 未归并的记录，提前推进会让后续读取的路内校验基准错位。
                self._validate_sorted_segment(
                    p,
                    status.key_field,
                    seg.path,
                    allow_partial_tail=False,
                    partial_error=SegmentNotReady,
                )
            # 文件从未出现视同空段；两种情况 last_key 都维持原值
            seg.sealed = True
            self._write_state(job_id, status)
            return SealResult(
                order=seg.order,
                path=seg.path,
                sealed=True,
                sealed_already=False,
                status=status,
            )

    # ------------------------------------------------------------------ #
    # 启动恢复
    # ------------------------------------------------------------------ #
    def _open_job(self, job_id: str) -> JobStatus:
        """载入作业并做崩溃对账，返回恢复后的状态。"""
        status = self._read_state(job_id)
        job_dir = self._job_dir(job_id)

        # 1) 清理所有 tmp（页 tmp / state tmp），它们从未提交
        for tmp in job_dir.glob(f"*{TMP_SUFFIX}"):
            tmp.unlink()

        # 2) 正式页只允许 1..published_pages；多余的是 rename 后、
        #    state 落盘前崩溃留下的孤儿页，删掉重新发布
        valid_pages = set(range(1, status.published_pages + 1))
        for pf in job_dir.glob(f"{PAGE_PREFIX}*{PAGE_SUFFIX}"):
            no = _page_no_of(pf.name)
            if no not in valid_pages:
                pf.unlink()

        # 3) 段文件回收对账：
        #    - reclaimed=True 但文件还在（unlink 丢失）-> 补删
        #    - exhausted=True、reclaimed=False 且文件还在
        #      （两阶段回收的阶段2/3 之间崩溃，文件尚未删或刚删完）-> 补删补标
        changed = False
        for seg in status.segments:
            if seg.exhausted and not seg.reclaimed:
                p = self._segment_path(seg.path)
                if p.exists():
                    p.unlink()
                seg.reclaimed = True
                changed = True
            elif seg.reclaimed:
                p = self._segment_path(seg.path)
                if p.exists():
                    p.unlink()
        if changed:
            self._write_state(job_id, status)

        return status

    # ------------------------------------------------------------------ #
    # 推进一页
    # ------------------------------------------------------------------ #
    def advance(self, job_id: str) -> AdvanceResult:
        with self._get_lock(job_id):
            return self._advance_locked(job_id)

    def _waiting_result(
        self, status: JobStatus, readers: dict[int, _RunReader]
    ) -> AdvanceResult:
        waiting = [
            WaitingSegment(order=r.state.order, path=r.state.path, reason=r.wait_reason)
            for r in readers.values()
            if r.wait_reason is not None
        ]
        # 关闭本轮打开的句柄；等待态不落任何状态，偏移/进度原样保留
        for r in readers.values():
            if r.f is not None:
                r.f.close()
        return AdvanceResult(
            page_no=None,
            page_size=status.page_size,
            rows=0,
            finished=False,
            reclaimed=[],
            # order 已唯一，按路序输出更稳定
            waiting=sorted(waiting, key=lambda w: w.order),
            status=status,
        )

    def _advance_locked(self, job_id: str) -> AdvanceResult:
        status = self._open_job(job_id)
        if status.finished:
            return AdvanceResult(
                page_no=None,
                page_size=status.page_size,
                rows=0,
                finished=True,
                reclaimed=[],
                waiting=[],
                status=status,
            )

        key_field = status.key_field
        page_size = status.page_size
        readers: dict[int, _RunReader] = {}
        heap: list[_HeapEntry] = []

        # 打开每一路，seek 到持久化偏移，载入第一条待比较记录。
        # 未封段可能暂时给不出完整记录，三种等待态：
        #   missing       段文件还没出现（最小键完全未知，整轮屏障）
        #   partial_line  末行是没写完的半行（下一条键未知，整轮屏障）
        #   eof           当前完整行已读完，等写入方追加下一条
        # 初始载入时只有 missing/partial_line 挡住整轮；干净 EOF 不屏障：
        # 该路 offset 之前的记录都已参与过归并，它作为堆外路参与本轮，
        # 若页面需要它补读而仍 EOF，再在归并循环里转入 eof 等待。
        for idx, seg in enumerate(status.segments):
            if seg.exhausted:
                continue
            p = self._segment_path(seg.path)
            if not p.exists():
                if not seg.sealed:
                    readers[idx] = _RunReader(
                        index=idx,
                        state=seg,
                        f=None,
                        seq=0,
                        wait_reason="missing",
                        last_key=seg.last_key,
                    )
                    continue
                if seg.last_key is None and seg.offset == 0:
                    # 封口时文件就从未出现：空段，按 EOF 处理，发布后耗尽
                    continue
                raise EngineError(
                    f"段文件 {seg.path} 已不存在但作业尚未消费完，无法续跑"
                )
            f = open(p, "rb")
            f.seek(seg.offset)
            reader = _RunReader(
                index=idx, state=seg, f=f, seq=0, last_key=seg.last_key
            )
            readers[idx] = reader
            entry = self._next_entry(reader, key_field)
            if isinstance(entry, _HeapEntry):
                heapq.heappush(heap, entry)
            elif entry == "waiting":
                # 半行：最小键未知，整轮屏障
                reader.wait_reason = "partial_line"
            else:
                # EOF。已封段=真耗尽；未封段=当前没有更多完整行，
                # 但它不构成屏障（已有记录都在 offset 之前参与过归并），
                # 作为堆外路参与本轮，后续若页面需要它补读而仍 EOF，
                # 再在归并循环里转入 eof 等待
                pass

        if any(r.wait_reason is not None for r in readers.values()):
            # 任一路暂时读不到下一条完整记录：不从其他路继续取，
            # 不发短页，已发布进度原样保留
            return self._waiting_result(status, readers)

        page_records: list[bytes] = []
        try:
            while heap and len(page_records) < page_size:
                top = heapq.heappop(heap)
                page_records.append(top.raw)
                reader = readers[top.run_index]
                nxt = self._next_entry(reader, key_field)
                if isinstance(nxt, _HeapEntry):
                    heapq.heappush(heap, nxt)
                    continue
                if nxt == "waiting":
                    # 归并途中该未封段的半行挡住了下一条：整轮停住，
                    # 已弹出的记录不发布、不落状态，等待补齐后重跑本轮
                    reader.wait_reason = "partial_line"
                    return self._waiting_result(status, readers)
                # nxt is None：
                #   未封段 -> 下一条键未知，为保全局有序不能让其他路的
                #             更大键越过它，整轮等待追加或封段
                #   已封段 -> 真 EOF，留在堆外，发布后统一标记 exhausted
                if not reader.state.sealed:
                    reader.wait_reason = "eof"
                    return self._waiting_result(status, readers)

            if not page_records:
                # 没有任何待处理记录。能走到这里说明没有等待态，
                # 即所有未回收段都已封口且 EOF：收尾结束（无新页，
                # 不改动已发布内容）
                for reader in readers.values():
                    reader.state.exhausted = True
                status.finished = True
                reclaimed = self._commit_and_reclaim(job_id, status)
                return AdvanceResult(
                    page_no=None,
                    page_size=page_size,
                    rows=0,
                    finished=True,
                    reclaimed=reclaimed,
                    waiting=[],
                    status=status,
                )

            page_no = status.next_page_no
            page_path = self._job_dir(job_id) / page_filename(page_no)

            # 1) 原子发布页（tmp -> fsync -> rename）
            payload = b"".join(page_records)
            atomic_write_bytes(
                page_path,
                payload,
                crash_hook=self._crash_hook,
                pre_rename_hook="after_page_tmp",
                post_rename_hook="after_page_rename",
            )

            # 2) 推进各路偏移 / 耗尽标记
            # 堆里还留着的路说明仍有待处理记录；不在堆里的路已 EOF。
            # 注意：堆中持有的那条记录已经从文件预读出来，因此存活路
            # 必须持久化该记录的起始偏移（entry.offset），而不是
            # f.tell()，否则重启 seek 会跳过它造成丢记录。
            alive_indexes = {e.run_index for e in heap}
            held_offsets = {e.run_index: e.offset for e in heap}
            for idx, reader in readers.items():
                seg = reader.state
                if idx not in alive_indexes:
                    # 能走到发布路径的堆外路必为已封段 EOF：未封段 EOF/
                    # 半行/缺失都已在上方转等待返回，不会走到这里
                    if not seg.sealed or reader.f is None:
                        raise EngineError(
                            f"内部错误：未封段 {seg.path} 不应在发布时耗尽"
                        )
                    seg.exhausted = True
                    seg.offset = reader.f.tell()
                else:
                    seg.offset = held_offsets[idx]
                # last_key 跟随本轮在该路上读到的最大键（含预读条目），
                # 重启后继续做路内非降序校验；等待中止时本函数不会执行，
                # reader 内未提交的 last_key 随句柄丢弃，state 保持旧值
                seg.last_key = reader.last_key

            # 3) 更新作业状态（此时先不置 reclaimed，见 _commit_and_reclaim）
            status.published_pages += 1
            status.total_published_rows += len(page_records)
            status.page_counts.append(len(page_records))
            if not heap:
                # 堆空且无等待态，意味着所有段都已封口并读尽：
                # 只有这时末页才允许短，作业结束
                if not all(s.sealed for s in status.segments):
                    raise EngineError("内部错误：堆空但仍有未封段，不应发布末页")
                status.finished = True
            status.next_page_no = status.published_pages + 1

            # 4) 先提交“耗尽 + 偏移”状态，再回收段文件，最后补提交
            #    reclaimed 标记。这样“未消费但段文件缺失”不可能由本
            #    服务自身的崩溃造成；unlink 后崩溃由启动对账补做回收。
            reclaimed_now = self._commit_and_reclaim(job_id, status)

            return AdvanceResult(
                page_no=page_no,
                page_size=page_size,
                rows=len(page_records),
                finished=status.finished,
                reclaimed=reclaimed_now,
                waiting=[],
                status=status,
            )
        finally:
            for reader in readers.values():
                if reader.f is not None and not reader.f.closed:
                    reader.f.close()

    def _next_entry(
        self, reader: _RunReader, key_field: str
    ) -> "_HeapEntry | str | None":
        """从该路读出下一条记录。

        返回：
          - ``_HeapEntry``：读到一条完整记录；
          - ``"waiting"``：未封段末尾是未写完的半行，等写入方补换行；
          - ``None``：EOF（已封段=真耗尽；未封段=暂时无完整行，由调用方
            转入等待态）。
        同时持续做路内非降序校验，跨重启以持久化的 ``last_key`` 为前键。
        """
        f = reader.f
        assert f is not None
        start = f.tell()
        line = f.readline()
        if line == b"":
            return None
        if not line.strip():
            # 容忍空行：跳过并继续
            reader.seq += 1
            return self._next_entry(reader, key_field)
        if not line.endswith(b"\n"):
            # 半行：回到行首，等写入方补齐后下次重读；已封段不可能出现。
            # 注意半行不产生任何副作用（不更新 last_key/seq），否则重读
            # 同一行会被误判为键回退。
            if not reader.state.sealed:
                f.seek(start)
                return "waiting"
            raise EngineError(
                f"{reader.state.path} 偏移 {start} 处末行未以换行结束，"
                "段已封口不应存在半行"
            )
        self._check_line(line, key_field, reader.state.path, start, reader.last_key)
        key = json.loads(line)[key_field]
        entry = _HeapEntry(
            key=key,
            order=reader.state.order,
            seq=reader.seq,
            run_index=reader.index,
            offset=start,
            raw=line,
            prev_key=reader.last_key,
        )
        reader.seq += 1
        reader.last_key = key
        return entry

    def _commit_and_reclaim(self, job_id: str, status: JobStatus) -> list[str]:
        """两阶段回收，保证崩溃后可对账：

        阶段1  先原子提交状态（段已 exhausted、偏移已落盘，reclaimed=False）。
               此后即使段文件被删，重启也知道它已消费完，不会再去读它。
        阶段2  unlink 段文件；若在这一步后、阶段3 前崩溃，启动时由
               ``_open_job`` 依据 reclaimed=False 但 exhausted=True 补做对账。
        阶段3  再次提交状态（reclaimed=True）。正常情况下每次推进至多
               一个段新耗尽，整作业只额外产生有限次数的状态写。
        """
        # 阶段1：提交耗尽/偏移
        self._write_state(job_id, status)

        # 阶段2：回收段文件
        reclaimed: list[str] = []
        for seg in status.segments:
            if seg.exhausted and not seg.reclaimed:
                p = self._segment_path(seg.path)
                if p.exists():
                    p.unlink()
                reclaimed.append(seg.path)
        if self._crash_hook is not None and reclaimed:
            self._crash_hook("after_reclaim_unlink")

        # 阶段3：提交回收标记
        for path in reclaimed:
            for seg in status.segments:
                if seg.path == path:
                    seg.reclaimed = True
        if reclaimed:
            self._write_state(job_id, status)
        return reclaimed

    # ------------------------------------------------------------------ #
    # 整批跑完
    # ------------------------------------------------------------------ #
    def run_to_end(self, job_id: str, max_pages: int | None = None) -> RunResult:
        """连续推进到作业结束（或达到 max_pages），追加模式下可能停在等待态。

        与反复调用 :meth:`advance` 等价，但只获取一次作业锁，
        因为 threading.Lock 不可重入。返回值带 ``waiting``：非空表示
        因未封段暂时给不出完整记录而停下，已发布进度保持不变。
        """
        published: list[int] = []
        with self._get_lock(job_id):
            while True:
                result = self._advance_locked(job_id)
                if result.page_no is not None:
                    published.append(result.page_no)
                if result.finished:
                    return RunResult(
                        published=published,
                        finished=True,
                        waiting=[],
                        status=result.status,
                    )
                if result.waiting:
                    return RunResult(
                        published=published,
                        finished=False,
                        waiting=result.waiting,
                        status=result.status,
                    )
                if max_pages is not None and len(published) >= max_pages:
                    return RunResult(
                        published=published,
                        finished=False,
                        waiting=[],
                        status=result.status,
                    )

    # ------------------------------------------------------------------ #
    # 查询
    # ------------------------------------------------------------------ #
    def list_jobs(self) -> list[JobStatus]:
        if not self.work_dir.exists():
            return []
        out: list[JobStatus] = []
        for child in sorted(self.work_dir.iterdir()):
            if (child / STATE_FILENAME).exists():
                try:
                    out.append(self._read_state(child.name))
                except EngineError:
                    continue
        return out

    def get_status(self, job_id: str) -> JobStatus:
        with self._get_lock(job_id):
            return self._read_state(job_id)

    def list_pages(self, job_id: str) -> list[PageMeta]:
        status = self.get_status(job_id)
        job_dir = self._job_dir(job_id)
        metas: list[PageMeta] = []
        for no in range(1, status.published_pages + 1):
            path = job_dir / page_filename(no)
            with open(path, "rb") as f:
                rows = sum(1 for line in f if line.strip())
            metas.append(PageMeta(page_no=no, rows=rows, filename=path.name))
        return metas

    def read_page_lines(self, job_id: str, page_no: int) -> tuple[PageMeta, Iterable[bytes]]:
        """流式读取一页，逐行 yield 原始 JSONL 字节，不整页入内存。"""
        status = self.get_status(job_id)
        if page_no < 1 or page_no > status.published_pages:
            raise EngineError(
                f"页 {page_no} 不存在；已发布 1..{status.published_pages}"
            )
        path = self._job_dir(job_id) / page_filename(page_no)

        def _iter() -> Iterable[bytes]:
            with open(path, "rb") as f:
                for line in f:
                    if line.strip():
                        yield line if line.endswith(b"\n") else line + b"\n"

        rows = status.page_counts[page_no - 1]
        return PageMeta(page_no=page_no, rows=rows, filename=path.name), _iter()
