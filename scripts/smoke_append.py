#!/usr/bin/env python3
"""追加模式端到端冒烟：真实 uvicorn 进程 + HTTP 驱动 + kill -9 重启续跑。

用法（在仓库根目录）::

    python scripts/smoke_append.py

脚本演示“排序进程还在往各路写数据，下游边写边读”的完整流程：
  1. 登记 mode="append" 的三路作业，段文件一开始都不存在；
  2. 各路独占自己的段文件，按整数键非降序追加换行结束的 JSONL；
  3. 推进遇到半行 / 未封 EOF / 缺文件时，服务返回 waiting，进度不变；
  4. 半行补齐后重跑，记录不丢不重；
  5. 封段：半行封段被 409 拒绝，重复封段幂等；
  6. 发布若干页后 kill -9 服务，重启验证封段状态、偏移、已发布进度续跑；
  7. 全部封口且读尽后发末页短页、回收段文件，整批有序不漏不重。

只用标准库。
"""

from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
BASE = "http://127.0.0.1:8766"


def http(method: str, path: str, body: object = None) -> tuple[int, object]:
    data = None
    headers = {"Accept": "application/json"}
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(BASE + path, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            raw = resp.read()
            ctype = resp.headers.get("Content-Type", "")
            if ctype.split(";")[0].strip() == "application/json":
                return resp.status, json.loads(raw)
            return resp.status, raw
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read())


def wait_ready(proc: subprocess.Popen) -> None:
    for _ in range(100):
        if proc.poll() is not None:
            raise RuntimeError("服务进程提前退出")
        try:
            code, _ = http("GET", "/healthz")
            if code == 200:
                return
        except OSError:
            pass
        time.sleep(0.1)
    raise RuntimeError("服务未在 10s 内就绪")


def start_server(work: Path, mount: Path) -> subprocess.Popen:
    env = os.environ.copy()
    env["MERGE_MOUNT_DIR"] = str(mount)
    env["MERGE_WORK_DIR"] = str(work)
    # 追加而不是覆盖，保留调用方已有的依赖路径
    env["PYTHONPATH"] = str(ROOT) + os.pathsep + env.get("PYTHONPATH", "")
    proc = subprocess.Popen(
        [sys.executable, "-m", "uvicorn", "app.main:app",
         "--host", "127.0.0.1", "--port", "8766", "--log-level", "warning"],
        cwd=ROOT, env=env,
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
    )
    wait_ready(proc)
    return proc


def append_line(path: Path, key: int, run: int, newline: bool = True) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    rec = json.dumps({"key": key, "run": run})
    with open(path, "ab") as f:
        f.write(rec.encode("utf-8") + (b"\n" if newline else b""))


def stop(proc: subprocess.Popen) -> None:
    if proc.poll() is None:
        proc.send_signal(signal.SIGTERM)
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()


def main() -> int:
    tmp = Path(tempfile.mkdtemp(prefix="merge-append-smoke-"))
    mount, work = tmp / "input", tmp / "work"
    mount.mkdir()
    work.mkdir()
    seg_dir = mount / "segments"
    paths = [seg_dir / f"run-{i}.jsonl" for i in range(3)]

    job = {
        "job_id": "asmoke",
        "key_field": "key",
        "page_size": 2,
        "mode": "append",
        "segments": [
            {"path": f"segments/run-{i}.jsonl", "order": i} for i in range(3)
        ],
    }
    # 三路各自的键序列（路内非降序），全程 9 条，期望归并输出 1..9
    run_keys = [[1, 4, 7], [2, 5, 8], [3, 6, 9]]

    print(f"[1] 启动服务进程 #1（mount={mount}, work={work}）")
    proc = start_server(work, mount)
    try:
        print("[2] 登记追加作业（段文件尚不存在）")
        code, status = http("POST", "/jobs", job)
        assert code == 201, status
        assert status["mode"] == "append"
        assert all(s["sealed"] is False for s in status["segments"])

        print("[3] 无任何段文件时推进 -> waiting(missing)，不发页")
        code, adv = http("POST", "/jobs/asmoke/advance")
        assert code == 200 and adv["page_no"] is None
        assert {w["reason"] for w in adv["waiting"]} == {"missing"}
        assert adv["status"]["published_pages"] == 0

        print("[4] 路0/路1 写完整行，路2 首行直接留半行 -> waiting(partial_line)")
        append_line(paths[0], run_keys[0][0], 0)
        append_line(paths[1], run_keys[1][0], 1)
        append_line(paths[2], run_keys[2][0], 2, newline=False)
        code, adv = http("POST", "/jobs/asmoke/advance")
        assert code == 200 and adv["page_no"] is None
        assert [(w["order"], w["reason"]) for w in adv["waiting"]] == [
            (2, "partial_line")], adv

        print("[5] 半行封段被 409 拒绝；补齐换行")
        code, seal = http("POST", "/jobs/asmoke/segments/2/seal")
        assert code == 409 and "换行" in seal["detail"], seal
        with open(paths[2], "ab") as f:
            f.write(b"\n")

        print("[6] 每路再补一条（缓冲≥2），推进发布第一页 [1,2]")
        for i in range(3):
            append_line(paths[i], run_keys[i][1], i)
        code, adv = http("POST", "/jobs/asmoke/advance")
        assert code == 200 and adv["page_no"] == 1 and adv["rows"] == 2, adv

        print("[7] 不追加再推进：未封段补读撞 EOF -> waiting(eof)，进度不变")
        code, adv = http("POST", "/jobs/asmoke/advance")
        assert code == 200 and adv["page_no"] is None
        assert all(w["reason"] == "eof" for w in adv["waiting"]), adv
        assert adv["status"]["published_pages"] == 1

        print("[8] 补齐第三轮，逐路封段（含重复封段幂等）")
        for i in range(3):
            append_line(paths[i], run_keys[i][2], i)
        for i in range(3):
            code, seal = http("POST", f"/jobs/asmoke/segments/{i}/seal")
            assert code == 200 and seal["sealed_already"] is False
            code, seal = http("POST", f"/jobs/asmoke/segments/{i}/seal")
            assert code == 200 and seal["sealed_already"] is True

        print("[9] 再发布一页后 kill -9 服务进程（模拟宕机）")
        code, adv = http("POST", "/jobs/asmoke/advance")
        assert code == 200 and adv["page_no"] == 2 and adv["rows"] == 2, adv
        proc.send_signal(signal.SIGKILL)
        proc.wait(timeout=10)
    finally:
        if proc.poll() is None:
            proc.kill()

    print("[10] 启动服务进程 #2：封段状态与已发布进度续跑")
    proc2 = start_server(work, mount)
    try:
        code, status = http("GET", "/jobs/asmoke")
        assert code == 200 and status["published_pages"] == 2
        assert all(s["sealed"] for s in status["segments"]), status

        print("[11] /run 跑完剩余记录（末页允许短）")
        code, run = http("POST", "/jobs/asmoke/run")
        assert code == 200 and run["finished"] is True and run["waiting"] == [], run

        all_keys: list[int] = []
        code, pages = http("GET", "/jobs/asmoke/pages")
        for meta in pages:
            code, raw = http("GET", f"/jobs/asmoke/pages/{meta['page_no']}")
            all_keys.extend(json.loads(line)["key"]
                            for line in raw.decode().splitlines())

        print("[12] 校验整批有序、不漏不重、段文件已回收")
        assert all_keys == sorted(all_keys)
        assert all_keys == [1, 2, 3, 4, 5, 6, 7, 8, 9], all_keys
        counts = [p["rows"] for p in pages]
        assert all(c == 2 for c in counts[:-1]) and counts[-1] <= 2, counts
        leftover = list(seg_dir.glob("*.jsonl"))
        assert not leftover, leftover
        code, status = http("GET", "/jobs/asmoke")
        assert status["finished"] and all(s["reclaimed"] for s in status["segments"])
    finally:
        stop(proc2)

    print("OK：半行补齐不丢记录；waiting 保留进度；封段 409/幂等；"
          "kill -9 续跑；全封口后末页短页并回收")
    print(f"    总记录 {len(all_keys)} 行，发布 {len(pages)} 页，页行数 {counts}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
