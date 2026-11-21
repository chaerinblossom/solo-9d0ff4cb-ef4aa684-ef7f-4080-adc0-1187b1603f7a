#!/usr/bin/env python3
"""生成本地样例：3 路已按 key 排序的 JSONL，刻意制造跨段同键。

输出布局（静态样例作业 job_id=demo）::

    sample/input/segments/run-000.jsonl   路序 0
    sample/input/segments/run-001.jsonl   路序 1
    sample/input/segments/run-002.jsonl   路序 2
    sample/job.demo.json                  静态登记请求体（每页 4 行）
    sample/job.append.json                追加模式登记请求体（每页 3 行）

同键分布（验证同键按路序、路内行序输出）::
    key=5  路0 / 路1 / 路2 各一条
    key=9  路1 / 路2 各一条
    key=12 路0 内两条（验证路内行序）

追加模式（mode="append"）的段文件与静态样例共用同一份内容；
``sample/job.append.json`` 只是把登记请求标成 append，配合封段端点
``POST /jobs/{id}/segments/{order}/seal`` 在 /docs 里演示边追加边归并。
"""

from __future__ import annotations

import json
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SEG_DIR = ROOT / "sample" / "input" / "segments"

# (key, payload)；每个文件内部 key 非降序
RUNS: dict[str, list[tuple[int, str]]] = {
    "run-000.jsonl": [
        (1, "alpha"), (3, "gamma"), (5, "epsilon-r0"),
        (8, "theta-r0"), (12, "mu-r0-a"), (12, "mu-r0-b"),
        (15, "xi-r0"),
    ],
    "run-001.jsonl": [
        (2, "beta-r1"), (5, "epsilon-r1"), (6, "zeta-r1"),
        (9, "iota-r1-a"), (9, "iota-r1-b"), (13, "nu-r1"),
    ],
    "run-002.jsonl": [
        (4, "delta-r2"), (5, "epsilon-r2"), (7, "eta-r2"),
        (9, "iota-r2"), (11, "lambda-r2"), (14, "xi-r2"),
    ],
}

PAGE_SIZE = 4
APPEND_PAGE_SIZE = 3
JOB_ID = "demo"
APPEND_JOB_ID = "demo-append"
KEY_FIELD = "key"


def _job_request(job_id: str, mode: str, page_size: int) -> dict:
    return {
        "job_id": job_id,
        "key_field": KEY_FIELD,
        "page_size": page_size,
        "mode": mode,
        "segments": [
            {"path": f"segments/{name}", "order": order}
            for order, name in enumerate(sorted(RUNS))
        ],
    }


def main() -> None:
    SEG_DIR.mkdir(parents=True, exist_ok=True)
    for name, rows in RUNS.items():
        keys = [k for k, _ in rows]
        assert keys == sorted(keys), f"{name} 未排序"
        path = SEG_DIR / name
        with open(path, "w", encoding="utf-8") as f:
            for i, (key, payload) in enumerate(rows):
                f.write(json.dumps(
                    {"key": key, "payload": payload, "source": name, "line": i},
                    ensure_ascii=False,
                ) + "\n")
        print(f"wrote {path.relative_to(ROOT)} ({len(rows)} rows)")

    job_req = _job_request(JOB_ID, "static", PAGE_SIZE)
    job_path = ROOT / "sample" / "job.demo.json"
    job_path.write_text(json.dumps(job_req, ensure_ascii=False, indent=2) + "\n",
                        encoding="utf-8")
    total = sum(len(v) for v in RUNS.values())
    print(f"wrote {job_path.relative_to(ROOT)} (static, total {total} rows, "
          f"page_size {PAGE_SIZE})")

    append_req = _job_request(APPEND_JOB_ID, "append", APPEND_PAGE_SIZE)
    append_path = ROOT / "sample" / "job.append.json"
    append_path.write_text(
        json.dumps(append_req, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )
    print(f"wrote {append_path.relative_to(ROOT)} (append, total {total} rows, "
          f"page_size {APPEND_PAGE_SIZE})")


if __name__ == "__main__":
    main()
