# 离线归并发布服务（FastAPI）

离线排序最后一道归并：挂载目录里的多路 JSONL 段（每路已按整数键排序），
按路序做 k 路归并，逐页发布结果；每路任意时刻只保留一条待比较记录；
同键按 **路序 → 路内原行序** 输出；每页发布后回收记录已全部发布的段文件；
进程中断后已发布页保持原样，重启续跑、补做回收，整批 **不漏不重**。

支持两种登记模式：

- **static（默认）**：登记时段文件已完整存在，登记即做一次全量排序校验；
- **append（追加模式）**：排序进程仍在向各路**独占**的段文件里按整数键
  非降序追加换行结束的 JSONL，下游可以边追加边读归并结果。写完一路调用
  封段 API 封口；未封段暂时给不出完整记录时，推进停在等待态并报告在等
  哪些段，已发布进度保持不变。

## 目录结构

```
app/
  config.py            环境变量配置（MERGE_MOUNT_DIR / MERGE_WORK_DIR）
  models.py            请求/响应模型与登记校验（mode、封段、等待态）
  engine.py            归并引擎：堆归并、原子发布、两阶段回收、崩溃对账、追加模式
  main.py              FastAPI 应用与 HTTP 端点
sample/
  input/segments/      3 路本地样例段（含跨段同键 key=5/9、路内同键 key=12）
  job.demo.json        静态模式样例登记请求体（page_size=4）
  job.append.json      追加模式样例登记请求体（page_size=3）
scripts/
  generate_sample.py   生成样例
  smoke_e2e.py         静态模式真实 uvicorn 进程端到端冒烟（含 kill -9 中断重启）
  smoke_append.py      追加模式端到端冒烟（半行补齐、封段、等待态、kill -9 续跑）
tests/                 43 项 pytest（引擎/API/边界/崩溃注入/追加模式）
Dockerfile
docker-compose.yml
requirements.txt
```

## 快速开始（Docker Compose）

```bash
# 1. 准备样例段（仓库已自带，可重新生成）
python scripts/generate_sample.py

# 2. 启动（./sample/input 挂为输入目录，命名卷保存状态与已发布页）
docker compose up --build -d

# 3. 打开交互文档
#    http://127.0.0.1:8000/docs

# 4. 登记作业（可直接贴 sample/job.demo.json 的内容）
curl -X POST http://127.0.0.1:8000/jobs \
  -H 'Content-Type: application/json' \
  --data @sample/job.demo.json

# 5. 每次推进发布一页；发布后自动回收已消费完的段文件
curl -X POST http://127.0.0.1:8000/jobs/demo/advance

# 或一次跑完
curl -X POST http://127.0.0.1:8000/jobs/demo/run

# 6. 单页读取（NDJSON 流式；/json 后缀返回 JSON 数组）
curl http://127.0.0.1:8000/jobs/demo/pages/1
curl http://127.0.0.1:8000/jobs/demo/pages/1/json
```

段文件被回收后，`sample/input/segments/` 下对应文件会消失；重新运行
`python scripts/generate_sample.py` 可还原样例。作业状态与页文件在
`merge-work` 命名卷内，`docker compose down`（不加 `-v`）后重新 `up`
即可续跑。

### 追加模式演示（/docs 里可逐步操作）

`sample/job.append.json` 是一份 `mode="append"` 的登记体。在
http://127.0.0.1:8000/docs 里：

1. `POST /jobs` 贴入 `sample/job.append.json`（作业 id `demo-append`）；
2. 先调一次 `POST /jobs/demo-append/advance`：段文件已随样例存在且都有
   完整行，可正常出页；想体验等待态，可以在宿主机往任一段末尾追加一个
   **不带换行** 的半行 JSON，再 advance，会得到
   `page_no=null` + `waiting=[{reason:"partial_line",...}]`，
   已发布页数不变；补上换行后重新 advance 即继续；
3. 一路写完后调
   `POST /jobs/demo-append/segments/{order}/seal` 封段：
   末行没写完返回 **409**；重复封段返回 `sealed_already=true` 且不改进度；
4. 所有段封口且读尽后才会发末页短页并 `finished=true`，段文件随后回收。

也可以直接跑脚本看全自动演示（真实 uvicorn 进程，含 kill -9 重启）：

```bash
python scripts/smoke_append.py
```

## 不用容器的本地运行

```bash
python -m venv .venv && .venv/bin/python -m pip install -r requirements.txt
python scripts/generate_sample.py
MERGE_MOUNT_DIR=$PWD/sample/input MERGE_WORK_DIR=$PWD/sample/work \
  .venv/bin/python -m uvicorn app.main:app --host 127.0.0.1 --port 8000
```

## HTTP 接口（/docs 可见完整 Schema）

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET  | `/healthz` | 健康检查 |
| GET  | `/mount` | 列出挂载目录内的 JSONL，登记时照抄相对路径 |
| POST | `/jobs` | 登记作业：`mode`（static/append）、`job_id`、`key_field`、`page_size`、`segments[{path,order}]` |
| GET  | `/jobs` / `/jobs/{id}` | 作业列表 / 状态（封口、偏移、耗尽、回收标记、页计数） |
| POST | `/jobs/{id}/segments/{order}/seal` | 追加模式封段；半行 409，重复封段幂等（`sealed_already=true`） |
| POST | `/jobs/{id}/advance` | 推进一轮：发布下一页并回收耗尽段；等待态/已结束时 `page_no=null` |
| POST | `/jobs/{id}/run?max_pages=` | 服务端连续推进；追加模式遇等待会停下并返回 `waiting` |
| GET  | `/jobs/{id}/pages` | 已发布页清单 |
| GET  | `/jobs/{id}/pages/{n}` | 单页读取，`application/x-ndjson` 流式输出 |
| GET  | `/jobs/{id}/pages/{n}/json` | 同页内容的 JSON 数组形式 |

分页规则：除末页外每页严格等于 `page_size`，只有末页可短。
追加模式下只有**所有段都封口且读尽**才允许发末页短页。

## 实现要点

### 1. k 路归并，每路只留一条待比较记录

- 每路打开一个文件句柄并 `seek` 到状态中记录的字节偏移，先读一条进最小堆；
- 堆元素排序键为 `(整数键 key, 路序 order, 路内行序 seq)`，同键天然按
  路序、再按路内原行序输出；
- 每弹出一条，只从同一路补读一条进堆——任意时刻每路在堆中至多一条，
  整段文件不进内存（测试 `test_heap_never_holds_more_than_one_record_per_run`
  会监控堆规模）。

### 2. 页是发布单元，原子提交

- 页先写 `page-00001.jsonl.tmp`，`fsync` 文件与目录后 `os.replace`
  原子改名；状态 `state.json` 走同样的 tmp + fsync + replace；
- 已发布的正式页永远不会被改写。崩溃只可能落在三个窗口，
  启动时 `_open_job` 逐一对账：
  1. **页 rename 前**：正式页不存在，tmp 直接清理，该页重发；
  2. **页 rename 后、state 提交前**：孤儿页号不在 `1..published_pages`
     内，删除后按状态重发；
  3. **state 提交后**：状态即事实，从记录的偏移继续。

### 3. 回收的两阶段提交

段记录全部随页发布（`exhausted`）后的回收顺序：

1. 先原子提交状态（`exhausted=True`、偏移落盘，`reclaimed=False`）；
2. `unlink` 段文件；
3. 再提交 `reclaimed=True`。

这样“作业未消费完但段文件缺失”不可能由服务自身崩溃造成（出现即报
`EngineError`，通常意味着外部误删）。若崩在 2、3 之间，重启对账发现
`exhausted && !reclaimed` 会补删补标；已标 `reclaimed` 但文件还在则补删。

### 4. 续跑

状态只持久化各路 **下一条待比较记录的起始字节偏移**。注意堆中持有的
记录是预读出来的，存活路必须存堆条目里的 `entry.offset` 而不是
`f.tell()`，否则重启会跳过该记录（该 bug 由测试先行捕获并修复）。
封段标记 `sealed` 与路内校验基准 `last_key` 同样落在 state.json，
重启后继续有效。

### 5. 追加模式（mode="append"）

**写入约定**：每一路独占自己的段文件，只能在末尾按整数键非降序追加
以换行结束的 JSONL；一条记录没写完时末尾允许暂时没有换行（半行）。
登记时段文件可以尚不存在，登记只校验当时的完整行，半行跳过。

**封段** `POST /jobs/{id}/segments/{order}/seal`：

- 末行未以换行结束 -> `409 SegmentNotReady`，状态不变；
- 封段前对整段做一次全量排序/JSON 校验，写入方违约（坏 JSON、键非
  整数、键回退）在此集中暴露；
- 重复封段（含 static 模式）幂等，返回 `sealed_already=true`，
  不改变任何进度；
- 段文件从未出现视同空段，允许直接封口。

**等待态（waiting）**：推进时若任一未封段暂时读不到下一条完整记录，
整轮停住——已弹出的记录不发布、不落状态，已发布进度原样保留，并在
`waiting` 里逐路给出原因：

- `missing`：段文件还没出现，最小键完全未知；
- `partial_line`：末行是没写完的半行（重读时回退到行首，半行不产生
  任何校验副作用，补齐换行后下次原样重读）；
- `eof`：当前完整行已读尽，等写入方追加下一条，或调封段宣告结束。

`advance` 与 `run` 都返回 `waiting`；`run` 在等待处停下，已发布的页
保持不变，追加/封段后再次调用即可继续。同键规则与 static 完全一致；
只有所有段封口且读尽才发末页短页。段文件在 **封口且记录全数发布**
后才回收，未封段文件始终保留。

## 自测

```bash
python -m pytest -q                      # 43 项单元/API/崩溃注入/追加模式测试
python scripts/smoke_e2e.py              # 静态模式真实进程 + kill -9 端到端
python scripts/smoke_append.py           # 追加模式端到端（半行/封段/等待/重启）
```

覆盖内容：

- 跨段同键按路序、路内同键按原行序；分页只有末页可短；
- 堆规模不超过路数（每路一条待比较记录）；
- 段全部发布后才回收，未消费完的保留；
- 页 rename 前 / 后两种崩溃注入，重启后不漏不重；
- unlink 后、回收标记提交前崩溃，重启补做回收；
- 多次重启后已发布页字节不变；200 行数据逐页推进并穿插重启的全量校验；
- 空段、单段、页大小大于总行数、同键跨页、空行容忍、目录穿越与登记校验；
- 追加模式：缺文件/半行/EOF 三种等待态、等待不发短页且进度不变、
  半行补齐不丢记录、封段 409 与幂等、封段/偏移/进度重启续跑、
  追加中键回退被拒、追加模式并发推进串行化。

## 余项 / 约束

- 本环境未安装 Docker，镜像构建与 `docker compose up` 未在本机实跑；
  已用 compose 同款环境变量 + uvicorn 真实进程（含 kill -9 重启）验证，
  Dockerfile/compose 仅做常规 uvicorn 封装，`/docs` 与封段端点的
  OpenAPI Schema 已实测可见。
- 状态与页文件面向单实例设计；多副本挂载同一卷不在支持范围
  （作业内有线程锁，但没有跨进程分布式锁）。
- static 模式登记时做一次全量流式排序校验，超大段的登记耗时与段大小
  线性相关；append 模式登记只校验当时的完整行，路内排序在归并读取时
  增量校验、封段时再全量复核。
- 追加模式假定写入方只在文件末尾 **追加**（O_APPEND 语义）；中途改写
  已存在的字节会破坏偏移语义，不在支持范围。
- 输出页保留输入行的原始 JSON 文本（规范化行尾），不重排字段。
