# 园区广播转发服务 (Program Forwarder)

两路广播节目（UDP）→ 任意多个旧终端（UDP 单播）。

- **两个本地 UDP 入端口**：每路节目一个，收到的数据报按字节原样（只转发
  payload，不含 IP/UDP 头）转发给所有订阅该节目的终端。
- **FastAPI 控制面**：登记终端的本地 UDP 端口与最短发包间隔，可随时给单个
  终端换台，也可查询/注销终端。
- **每终端独立队列**：只保留最近收到的 N 个待发包（N 可配置，默认 100，
  环境变量 `MAX_PENDING`），按到达顺序发送。
- **终端之间互不阻塞**：每个终端有自己的发送任务与定时器，慢终端只会丢弃
  自己的旧包，其他终端照常收包。
- **换台即时生效**：换台不等待积压发包；换台返回后，发往该终端的包只可能
  是换台生效后收到的新节目包。
- **docker compose 一键启动**。

## 快速开始

```bash
docker compose up --build
```

启动后：

| 地址 | 用途 |
| --- | --- |
| `udp://<host>:50001` | 节目 1 入端口 |
| `udp://<host>:50002` | 节目 2 入端口 |
| `http://<host>:8080` | FastAPI 控制面（`/docs` 有交互文档） |

节目入端口、N、监听地址都可用环境变量覆盖（见 `docker-compose.yml`）：

| 变量 | 含义 | 默认 |
| --- | --- | --- |
| `PROGRAM_1_PORT` | 节目 1 的 UDP 端口 | `50001` |
| `PROGRAM_2_PORT` | 节目 2 的 UDP 端口 | `50002` |
| `MAX_PENDING` | 每终端保留的最近待发包数 N | `100` |
| `LISTEN_HOST` | UDP 绑定地址 | `0.0.0.0` |

## API

### 登记 / 更新终端

`POST /terminals`

```json
{
  "id": "terminal-17",
  "port": 41001,
  "interval": 0.005,
  "program": "1",
  "host": "192.168.10.17"
}
```

- `port`：终端的本地 UDP 端口（必填）。
- `interval`：发往该终端的最小间隔，单位秒，`0` 表示不节流（必填）。
- `program`：`"1"` 或 `"2"`，缺省为节目 1。
- `host`：缺省取 HTTP 请求来源地址；跨 NAT 或请求经反向代理时请显式填写。
- 同一 `id` 再次登记视为更新：改端口/间隔、同节目时保留积压；改节目等同换台。

返回终端快照（`pending`、`sent`、`dropped_overflow`、`dropped_stale`、
`failures` 等计数便于排障）。

### 换台（单个终端）

`PUT /terminals/{id}/program`

```json
{ "program": "2" }
```

立即生效：丢弃旧节目积压（不等待发送完成），之后发往该终端的包只会是换台
生效后从新节目收到的包。

### 其他

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `GET` | `/health` | 健康检查 |
| `GET` | `/programs` | 两路节目与实际绑定端口 |
| `GET` | `/terminals` | 所有终端及其积压/统计 |
| `GET` | `/terminals/{id}` | 单个终端 |
| `DELETE` | `/terminals/{id}` | 注销终端 |

## 行为细节

- **有界积压**：新包到达时若队列已满 N，丢弃最旧的包并计入
  `dropped_overflow`；因此终端最终收到的是“最近 N 个”里尚未发出的部分，
  且保持到达顺序。突发流量大于终端发送能力时天然丢旧保新，不会无界增长。
- **节流**：`interval` 只约束发往单个终端的最小间隔，不影响入端口收包。
- **换台语义**：换台在发送锁内完成状态切换；最多等待一个正在进行中的
  `sendto` 完成，随即丢弃旧队列并递增代数。发送任务在每次发送前后校验代数，
  因此旧节目在途/排队的数据报不会在换台返回后出现在该终端上。
- **隔离性**：每个终端独立任务、独立队列、独立节流；单个终端阻塞或异常只会
  增加它自己的 `failures`，不影响其他终端。
- **不解析内容**：转发只做 payload 原样复制，不重组、不校验、不修改。

## 本地开发与测试

核心转发引擎只依赖标准库，可直接测试：

```bash
python -m unittest discover -s tests -v
```

装了 FastAPI 后，`tests/test_api.py` 会用真实 UDP 套接字验证 HTTP 登记 →
入端口收包 → 终端收包 → 换台 的完整链路（未安装时自动跳过）。

手动联调：

```bash
python -m app                      # 需要 fastapi/uvicorn
python scripts/terminal.py --id t1 --port 41001 --program 1
python scripts/feed.py --program 1 --count 50 --gap 0.01
```

`scripts/terminal.py` 在终端侧绑定 UDP 端口、通过 API 登记，回车即可换台；
`scripts/feed.py` 向入端口灌包。

## 结构

```
app/
  config.py      # 环境变量 → Settings（节目、N、监听地址）
  forwarder.py   # UDP 引擎：入端口、扇出、每终端有界队列与发送任务、换台
  main.py        # FastAPI 路由与校验
  __main__.py    # 启动入口（uvicorn + UDP 引擎）
scripts/
  terminal.py    # 终端模拟器
  feed.py        # 入端口灌包工具
tests/
  test_forwarder.py  # 引擎单元/集成测试（纯标准库）
  test_api.py        # FastAPI ASGI + 真实 UDP 端到端测试
```
