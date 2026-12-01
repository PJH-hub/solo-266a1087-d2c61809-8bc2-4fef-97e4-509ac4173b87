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
- **网关重拨换址**：终端通过 API 领取一次性登记码，30 秒内用接收广播的
  同一个 UDP 套接字把码发到服务的登记端口；登记包的源 IP/端口即新地址。
  换址不等待积压、可放弃正在发送的那一个包，队列里的其余包按原顺序和间隔
  发往新地址；生效后服务不再向旧地址提交任何节目包。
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
| `udp://<host>:50003` | 登记码端口（接收一次性换址码，换址后也是该终端直播流的源端口） |
| `http://<host>:8080` | FastAPI 控制面（`/docs` 有交互文档） |

节目入端口、登记端口、N、监听地址都可用环境变量覆盖（见
`docker-compose.yml`）：

| 变量 | 含义 | 默认 |
| --- | --- | --- |
| `PROGRAM_1_PORT` | 节目 1 的 UDP 端口 | `50001` |
| `PROGRAM_2_PORT` | 节目 2 的 UDP 端口 | `50002` |
| `REGISTRATION_PORT` | 一次性换址码的 UDP 端口 | `50003` |
| `MAX_PENDING` | 每终端保留的最近待发包数 N | `100` |
| `LISTEN_HOST` | UDP 绑定地址 | `0.0.0.0` |
| `CODE_TTL` | 换址码有效期（秒） | `30` |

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

### 网关重拨后换址（一次性登记码）

`POST /terminals/{id}/codes`

终端必须已经登记。返回：

```json
{
  "code": "10fb7f3f75704af6f295aa1f731ac938",
  "ttl": 30.0,
  "registration_port": 50003,
  "registration_host": "0.0.0.0"
}
```

终端随后在 `ttl` 秒内，**从接收广播的同一个 UDP 套接字**，把 `code` 的
ASCII 文本作为数据报发到服务的 `registration_port`：

```bash
# 终端侧示例（sock 就是它平时收广播的套接字）
sock.sendto(code.encode(), (server_host, 50003))
```

服务以该数据报的**源 IP 和源端口**作为终端的新地址。语义保证：

- **生效前沿用旧地址**：码未到达或未通过校验前，直播包照旧发往旧地址。
- **换址不等积压**：可放弃正在发送的那一个包；已在队列里的包保持原顺序、
  原间隔，由新的发送任务继续发往新地址，不清空、不重排。
- **生效后旧地址静默**：换址返回后，服务不会再向旧地址提交任何节目包。
- **直播流源自收码端口**：换址后该终端的节目包从登记套接字（50003）发出，
  源端口与终端发包时看到的目的端口一致，NAT/网关上的映射可直接复用。
- **码一次性**：重复、迟到、已被取代或已过期的码一律忽略，不能改地址。
- **新码/手工改址/注销作废旧码**：再次领码、`POST /terminals` 手工改址、
  `DELETE` 注销都会使尚未生效的码立即失效。

终端快照新增字段：`rebinds`（已生效换址次数）、`code_remaining`（待生效码
剩余秒数，无则为 `null`）、`egress`（`registration` 表示直播流走登记套接字，
`default` 表示走常规发送套接字）。

### 其他

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `GET` | `/health` | 健康检查（含登记端口） |
| `GET` | `/programs` | 两路节目与实际绑定端口 |
| `GET` | `/terminals` | 所有终端及其积压/统计 |
| `GET` | `/terminals/{id}` | 单个终端 |
| `POST` | `/terminals/{id}/codes` | 领取一次性换址码 |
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
  增加它自己的 `failures`，不影响其他终端。换址只替换该终端自己的发送任务，
  其他终端的收包不受影响。
- **不解析内容**：转发只做 payload 原样复制，不重组、不校验、不修改。
- **换址实现要点**：登记端口是独立的 UDP 套接字；收到合法码后先把码摘除
  （保证一次性），再在终端的管理锁内交换地址、取消旧发送任务（最多放弃
  一个在途包）、立即创建新发送任务续发同一队列。后台清扫任务按
  `CODE_TTL/4` 的节奏清理过期码，收包路径本身也会再次校验有效期。

## 本地开发与测试

核心转发引擎只依赖标准库，可直接测试：

```bash
python -m unittest discover -s tests -v
```

装了 FastAPI 后，`tests/test_api.py` 会用真实 UDP 套接字验证 HTTP 登记 →
入端口收包 → 终端收包 → 换台、以及领码 → UDP 收码 → 换址 的完整链路
（未安装时自动跳过）。

手动联调：

```bash
python -m app                      # 需要 fastapi/uvicorn
python scripts/terminal.py --id t1 --port 41001 --program 1
python scripts/feed.py --program 1 --count 50 --gap 0.01
```

`scripts/terminal.py` 在终端侧绑定 UDP 端口、通过 API 登记，回车即可换台，
输入 `r` 回车即可从当前套接字发送换址码；`scripts/feed.py` 向入端口灌包。

一键演示换址全流程（含旧码迟到、重复码被拒、其他终端照常收包）：

```bash
# 先启动服务（docker compose up 或 python -m app），然后：
python scripts/rebind_demo.py --api http://127.0.0.1:8080
```

脚本只依赖标准库，全部不变量通过时退出码为 0。

## 结构

```
app/
  config.py      # 环境变量 → Settings（节目、登记端口、N、码有效期、监听地址）
  forwarder.py   # UDP 引擎：入端口、登记码端口、扇出、每终端队列、换台/换址
  main.py        # FastAPI 路由与校验（含 /terminals/{id}/codes）
  __main__.py    # 启动入口（uvicorn + UDP 引擎，固定 asyncio 事件循环）
scripts/
  terminal.py    # 终端模拟器（回车换台，r+回车发换址码）
  feed.py        # 入端口灌包工具
  rebind_demo.py # 换址全流程演示：领码、UDP 收码、旧码迟到、重复码
tests/
  test_forwarder.py  # 引擎单元/集成测试（纯标准库，含真实 UDP 换址）
  test_api.py        # FastAPI ASGI + 真实 UDP 端到端测试
```

> 注意：`uvicorn[standard]` 会带入 uvloop，而 UDP 引擎依赖
> `loop.sock_sendto` 与 selector 事件机制，uvloop 未实现这些接口，因此
> 启动入口通过 `loop="asyncio"` 固定使用标准库事件循环。
