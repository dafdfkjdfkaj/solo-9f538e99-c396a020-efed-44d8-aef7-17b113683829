# NFSv3 写回演练（单文件导出）

用 FastAPI 模拟"虚拟机写 NFS 共享盘，服务端重启丢未落盘写入"的场景：
服务端以**一个本地文件**作为磁盘，客户端把 `/docs` 的内容按定长块写入，
按块号区间刷盘（COMMIT），中途模拟服务端重启，最后读回盘上内容校验。

## 实现

### 服务端模型（`app/main.py`）

| 概念 | 实现 |
| --- | --- |
| 磁盘 | 单个本地文件（`DATA_FILE`，默认 `data/export.bin`，容器内 `/data/export.bin`） |
| 块 | 定长 `BLOCK_SIZE` 字节（默认 128），块号即偏移 `block_no * BLOCK_SIZE` |
| `WRITE(UNSTABLE)` | 只进内存脏块缓存 `dirty`，返回当前写验证值（writeverf3，8 字节随机 hex） |
| `COMMIT(from,to)` | 把区间 `[from_block, to_block)` 内脏块写入文件并 `fsync`（计 1 次同步落盘），从缓存移除 |
| 重启 | `POST /admin/restart`：清空 `dirty`（未落盘写入丢失）、重新生成写验证值、`boot+1` |
| 读回 | `GET /nfs/read?from_block&to_block`：只读盘上文件，未写过的尾部补零 |
| 指标 | `GET /stats`：请求数（write/commit/read 分项）与 `syncs`（同步落盘次数），跨模拟重启保留 |

`DATA_SYNC`/`FILE_SYNC` 写也支持（直写盘并 fsync），`UNSTABLE` 是演练唯一使用的方式。

### 演练隔离模型（并发安全）

普通 NFS 流量走**共享** `NFSServer`（后端即 `DATA_FILE`）。每次 `POST /exercise/run`
则新建一个**私有** `NFSServer` 实例：

- 私有盘是与导出文件同目录的临时文件（`.exercise-*.bin`，同一卷内，结束即删，失败也删；
  进程启动时清扫上次残留），格盘/重启/刷盘全部作用在私有实例上；
- 私有实例自带独立的脏块缓存、写验证值、`boot` 和从零开始的计数；
- 演练经 ASGI 发起的内部 HTTP 调用带 `X-Exercise-Id` 头，请求依赖按头路由到对应私有实例；
  不带该头的请求永远走共享实例。未知/已结束的演练 id 返回 404。

因此：多轮演练可排队或并行，互不串数据、互不串计数；普通读写/刷盘不经过演练实例，
无需等待演练结束；演练不改普通导出的盘上数据、待刷块、写验证值和任何计数。
一轮演练中途失败后，其私有盘与实例登记都会清理，下一轮仍从空盘开始。

### 客户端演练流程（`POST /exercise/run`，经 ASGI 传输调用自身 HTTP 接口）

0. 注册一个带独立空临时盘的私有 `NFSServer`（不再调用 `/admin/reset`，因此与普通导出无关），
   后续内部调用均带 `X-Exercise-Id` 路由到该实例。
1. `GET /docs` 取 Swagger UI 页面字节，尾部补零到块长整数倍，逐块 `WRITE UNSTABLE`；
   客户端为每块记录 `{data, verifier}`（该块最后一次 WRITE 返回的验证值），未确认不释放。
2. `POST /admin/restart`：服务端丢弃全部未落盘块，写验证值变更。
3. **分两段刷盘**（区间 `[0, n/2)` 与 `[n/2, n)`），每段：
   - 先发 `COMMIT`：比较返回验证值与客户端已知验证值；
   - 区间内**待确认块**若其写入验证值已过期（≠ 当前服务端验证值），用最新内容补写（再次 `WRITE UNSTABLE`）；
   - 再发 `COMMIT`，**只释放本次确认落盘的块**（`persisted` 与待确认集合的交集），区间外的块继续挂起。
   - 第一段靠"COMMIT 验证值变了"发现重启；第二段 COMMIT 验证值已不再变化，
     但挂起块仍带着重启前的写入验证值，**仍能识别此前那次重启**并补写。
4. `GET /nfs/read` 读回全盘，与源内容逐字节比对。

回包列出：补写块号（`rewritten_blocks`，含分段明细）、服务端请求数
（`server_requests` 及 write/commit/read 分项）、同步落盘次数（`syncs`）、
重启前后验证值、释放块号、盘上内容是否匹配等。

## 运行（Docker Compose）

```bash
docker compose up -d --build
curl -X POST http://127.0.0.1:8000/exercise/run | python3 -m json.tool
./scripts/selftest.sh        # 触发演练并断言结果
docker compose down          # 数据在命名卷 nfsdata 中，down 后仍在
```

说明：`docker compose restart nfsdrill` 即一次真实重启——进程内存中的脏块丢失、
写验证值在进程启动时重新生成，与 `/admin/restart` 语义一致；卷上的导出文件保留。

本地无 Docker 时等价跑法：

```bash
python3 -m venv .venv && .venv/bin/pip install -r app/requirements.txt
DATA_FILE=data/export.bin BLOCK_SIZE=128 .venv/bin/python -m uvicorn main:app --app-dir app --port 8000 &
./scripts/selftest.sh
```

## 实测

本环境无 Docker，以下为用 uvicorn 直跑（Python 3.11.2，fastapi 0.165.1 /
uvicorn 0.55.0 / httpx 0.29.0）的真实输出；Compose 文件未在本环境执行，属待补验证。

单轮 `POST /exercise/run`（`/docs` 共 1042 字节 → 9 个 128 字节块，区间 `[0,4)`、`[4,9)`）：

```json
{
  "source_bytes": 1042, "block_size": 128, "blocks_total": 9,
  "write_verifier": {"before_restart": "09dbea00298f962b", "after_restart": "521c458364b89d57"},
  "restart": {"boot": 2, "dropped_unstable_blocks": [0,1,2,3,4,5,6,7,8]},
  "segments": [
    {"range": [0,4], "commit_verifier_changed": true,
     "rewritten": [0,1,2,3], "released": [0,1,2,3], "pending_after": [4,5,6,7,8]},
    {"range": [4,9], "commit_verifier_changed": false,
     "rewritten": [4,5,6,7,8], "released": [4,5,6,7,8], "pending_after": []}
  ],
  "rewritten_blocks": [0,1,2,3,4,5,6,7,8],
  "released_blocks": [0,1,2,3,4,5,6,7,8],
  "server_requests": 23,
  "request_breakdown": {"writes": 18, "commits": 4, "reads": 1},
  "syncs": 4,
  "disk_matches_source": true,
  "first_mismatch_offset": null,
  "client_pending_after": [], "server_dirty_after": []
}
```

要点核对：

- 重启丢弃全部 9 个 UNSTABLE 块，验证值 `f9b8…` → `bb49…`；
- 第一段刷盘发现验证值已变，补写 0–3 并仅释放 0–3（`pending_after` 仍含 4–8）；
- 第二段 COMMIT 验证值无新变化，但 4–8 的写入验证值仍是重启前的，照样补写；
- 请求数 23 = 18 写（9 初写 + 9 补写）+ 4 COMMIT + 1 读回；同步落盘 4 次（每次 COMMIT 一次 fsync）；
- 读回盘上内容与 `/docs` 逐字节一致。回包字段与改动前完全一致，计数取自本轮私有实例。

并发、隔离与失败恢复验证（`./scripts/selftest.sh` 全部断言通过）：

- **两轮并行**：用屏障同时发起两个 `/exercise/run`，均 200 完成；两轮各自回报
  `syncs=4`、各自 18 次写、各自独立的验证值，互不串数；
- **普通流量不等待、不被改**：演练进行中普通 `WRITE(UNSTABLE)`/`COMMIT`/`READ` 正常服务；
  演练前后普通 `/stats` 除自身请求外逐项不变（验证值、`boot`、待刷块、计数），
  已落盘块读回内容不变，UNSTABLE 块仍只在缓存里；
- **排队两轮**：顺序触发两轮，结果一致，每轮计数独立；
- **中途失败后重跑**：`POST /exercise/run?fail_after=restart`（测试钩子，在模拟重启后
  主动失败）返回 500，私有盘与实例登记均被清理（数据目录无 `.exercise-*` 残留），
  普通服务 `/stats` 无任何变化；随后再次触发演练，从空私有盘开始并正常通过；
- 真实进程重启（`kill` 后重起 uvicorn，等价 `docker compose restart`）：启动时清扫残留
  私有盘；重启前写入的一个 UNSTABLE 块（0xAA 填充）丢失，盘上仍是此前已 COMMIT 的
  内容（0xBB 块逐字节保留），验证值重新生成；
- 参数校验：非定长块、区间颠倒均返回 422；未知 `X-Exercise-Id` 返回 404。

## 待补项

- 本环境无 Docker，`docker compose up` 路径未实际执行，需在有 Docker 的机器上验证构建、
  卷挂载以及多 worker（`--workers >1`）下的演练登记（当前登记为进程内字典，多进程时
  ASGI 调用可能落到别的 worker，需换共享登记或固定单 worker）。
- 已覆盖演练间并发与失败恢复，但未覆盖普通客户端并发写同一块的冲突语义；COMMIT 写多块
  非原子，未模拟"写到一半掉电"的部分落盘。
- 未实现 NFSv3 的 offset/count 语义（用块号区间 `[from,to)` 近似）、文件句柄/属性、
  `GETATTR`/`FSINFO` 等真实协议面；验证值仅按重启轮换，未与稳定性级别联动。
- 客户端重试无超时/退避，网络分区、补写中途再次重启（需按块循环直到确认）未演练。
- 段数固定为 2，未参数化；`/docs` 内容随 FastAPI 版本变化，块数不固定。
- 指标为进程内计数（模拟器视角），真实重启后清零，未做持久化或 Prometheus 导出。
