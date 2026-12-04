# QPACK 指令迟到阻塞模拟台

网关上线 HTTP/3 之前，用来回答一个问题：**QPACK 编码器指令迟到时，哪些请求会被卡住？卡多久？**

用 Flask 做控制台、pylsqpack 做真实 QPACK 编解码，把“网络”抽象成逐拍（tick）推进的字节调度器：
每个拍有统一的字节发送额度，请求头块、编码器指令、解码器反馈都按 pylsqpack 实际编码出的
**真实 QPACK 字节**入队，共享每拍额度；各流内部严格保序，编码器指令流可以随时暂停/恢复。

## 功能清单

| 需求 | 实现 |
| --- | --- |
| 开场设置阻塞流上限、每拍字节数 | 初始化表单 → `Decoder(capacity, max_blocked)` + 全局 `budget` |
| 逐拍推进 | “推进一拍”按钮 / `POST /api/tick`，每拍返回实发字节与分流明细 |
| 两拍之间加入请求头 | 任意时刻 `POST /api/request`，立即用 `Encoder.encode()` 真实编码入队 |
| 暂停/恢复编码器指令流 | `POST /api/encoder/pause|resume`，暂停期间指令继续排队但不发送 |
| 真实 QPACK 字节、共享额度、流内保序 | 所有字节来自 pylsqpack；固定调度顺序（请求流 ID 升序 → 编码器流 → 解码器流），同流按队列头发送 |
| 缺表项的流显示等待 | 解码器抛 `StreamBlocked` → 流状态 `waiting`，进入阻塞列表 |
| 能独立解码的流照常交付 | RIC=0 的自包含头块不依赖动态表，直接交付 |
| 表项到齐后继续解码 | `feed_encoder()` 返回解除阻塞的流 ID，`resume_header()` 恢复，**每条流只交付一次** |
| 解码器反馈送回编码器 | Section Acknowledgement / Insert Count Increment 字节进解码器流，占后续拍额度，`feed_decoder()` 回送 |
| 各流交付拍 + 每拍实发字节 | 历史表逐拍展示：额度、实发、分流字节、本拍交付、仍在等待 |
| 阻塞复现样例 | “载入阻塞复现样例”一键编排；`examples/reproduce_blocking.py` 可脚本复现 |
| **限额试算（先算后入队）** | 第 3b 节：给待发请求设字节上限，真实编码的**头块 + 本次新增编码器指令**合计不超限才入队；后台异步试算，拒收不占流号、不留编码痕迹；等待中反馈/抢队到达则按新状态自动重算 |
| Docker Compose 启动 | `docker compose up --build`，访问 http://localhost:8000 |

另外内置 QPACK 字节解析器（`app/qpack_inspect.py`），可解析头块前缀（RIC/Base）、
Indexed/Literal 字段表示、编码器四类指令、解码器三类反馈，页面第 8 节可直接粘 HEX 解析。

## 实测得到的 ls-qpack 行为（pylsqpack 1.1.3）

模拟台不是手写状态机，所有字节交给 pylsqpack，因此能观察到真实编码器的启发式：

1. **第 1 次出现的 name+value**：只发字面量（头块 RIC=0，自包含，永不阻塞）。
2. **第 2 次完全相同出现**：生成 `Insert With Name Reference` 编码器指令，头块 RIC>0；
   指令若迟到，该流进入 `waiting`。
3. **第 3 次起**：头块直接引用动态表项，不再产生新指令，但仍依赖前面那条指令到达。
4. **风险流上限**：引用未确认表项的“风险流”数量达到协商的 `max_blocked` 后，编码器
   **主动回退为自包含字面量**（RIC=0），从源头保证不超过阻塞流上限；`max_blocked=0` 时完全不插表。
5. 编码器指令允许**分段到达**：半截指令期间流保持阻塞，补齐的当拍由 `feed_encoder` 解除。
6. 反馈字节由 `feed_header`/`resume_header` 的返回值给出（本版本 pylsqpack 无 `flush_userdata`），
   包含 Section Acknowledgement（`0x80` 前缀）与 Insert Count Increment（`0x40` 前缀）。

## 限额试算（admission control）

第 3b 节可以给一条**尚未入队**的请求设字节上限，先真实编码试算、合计不超限才入队：

* **额度口径**：pylsqpack 真实编码出的请求头块 + 本次新产生的编码器指令，两段字节合计
  （与该请求最终入队的字节完全同源），不含 SETTINGS 等既有字节。
* **试算不碰真实编码器**：pylsqpack 的 `Encoder` 没有快照/回滚接口，因此在后台工作线程里
  按 `SimState.encoder_ops` 操作流水（`apply_settings` / 每次 `encode` / 每次 `feed_decoder`
  的精确字节）重放一个**影子编码器**，在影子上编码。实测重放与真实编码器逐字节一致；
  反馈会改变后续编码（动态表淘汰/确认计数，见上文实测），所以反馈字节必须进流水，不能漏放。
* **拒收无痕**：试算全程不调用真实编码器、不推进 `next_stream_id`，被拒后后续请求的编码
  结果与没试过这条请求时逐字节相同（`tests/test_trial.py` 有基线对照断言）。
* **一次一条、异步可观察**：同一时刻只允许一条试算在途，默认约 1 秒出结果（模拟编码计算
  耗时，可经 API 的 `delay` 调整）；等待期间页面照常推进拍、加入不限额请求，并每 400ms
  轮询展示本拍试算状态。
* **过期重算**：提交时记录编码纪元 `encoder_epoch` 与当时的下一个流号。任何请求入队或
  解码器反馈送达编码器都会使纪元 +1；工作线程在影子编码完成后重新加锁核对，纪元或流号
  不一致即判定本回合过期，按最新操作流水和可用流号重放重算，直到基于当前状态得出结论。
* **页面展示**：实需字节（头块/指令拆分及 HEX）、从提交到出结果的耗时（ms）、通过时的
  入队拍与流号、每个试算回合的纪元/流号/判定与回合耗时；流状态表用“试算#N / 不限额”
  徽章区分来源。

### 限额试算 API

| 方法/路径 | 作用 |
| --- | --- |
| `POST /api/trial` `{path, byte_limit, method?, headers?, delay?}` | 提交限额试算（异步），在途时再提交返回 409 |
| `GET  /api/trial` | 查询最近一条试算与全量状态（页面轮询） |
| `POST /api/trial/cancel` | 取消仍在等待中的试算 |

试算状态机：`pending → accepted | rejected | error | cancelled`。


## 快速开始

### Docker Compose

```bash
docker compose up --build
# 浏览器打开 http://localhost:8000
```

### 本地直接运行

```bash
python3 -m pip install -r requirements.txt
python3 -m flask --app app.server run --host 0.0.0.0 --port 8000
```

### 自测

```bash
PYTHONPATH=. python3 tests/test_engine.py      # 10 项：阻塞/恢复/额度/反馈/上限回退/分片
PYTHONPATH=. python3 tests/test_trial.py       # 10 项：限额试算拒收/通过/无痕/过期重算/并发
PYTHONPATH=. python3 tests/test_inspector.py   # 6 项：三类 QPACK 字节解析
PYTHONPATH=. python3 examples/reproduce_blocking.py  # 端到端阻塞复现脚本
```

## 页面操作：手工复现一次阻塞

1. 开场填 `max_blocked=2`、`budget=24`，点“初始化会话”。
2. 加入两次完全相同的请求（`:path` 可不同，附加头相同，如 `x-trace-id: trace-demo-aaaa`）。
3. 点“暂停编码器指令流”。
4. 再加入一次带相同附加头的请求（会引用缺失表项）和一个不带自定义头的请求（自包含）。
5. 逐拍推进：引用缺失表项的流进入 **等待表项**，自包含流照常 **已交付**。
6. 点“恢复编码器指令流”继续推进：指令到齐当拍，等待中的流交付，解码器反馈随后占额度回送。
7. 历史表给出每拍实发字节与每个流的交付拍。

### 手工试一次限额试算

1. 在第 3b 节填 `byte_limit`（如 40）与附加头，点“提交限额试算”。
2. 面板出现“试算中…”徽章，等待约 1 秒（期间可继续点“推进一拍”或在第 3 节加不限额请求）。
3. 出结果后查看实需字节（头块 + 指令拆分）、提交到出结果耗时；通过则显示入队拍与流号，
   流状态表对应行带“试算#N”徽章；超限则显示拒收原因，且不占用流号。
4. 若等待期间有反馈送达或别的请求先入队，回合表会标出“过期重算”并给出新的核算结果。

## HTTP API

| 方法/路径 | 作用 |
| --- | --- |
| `POST /api/session` `{max_blocked, budget}` | 初始化会话 |
| `GET  /api/state` | 全量状态 |
| `POST /api/tick` | 推进一拍，返回本拍记录与新状态 |
| `POST /api/request` `{path, method?, headers?}` | 两拍之间加入请求（不限额；headers 支持数组或 `name: value` 多行文本） |
| `POST /api/trial` `{path, byte_limit, method?, headers?, delay?}` | 提交限额试算（异步，一次一条） |
| `GET  /api/trial` | 查询最近一条试算状态（轮询） |
| `POST /api/trial/cancel` | 取消等待中的试算 |
| `POST /api/encoder/pause` / `/resume` | 暂停/恢复编码器指令流 |
| `POST /api/budget` `{budget}` | 运行中调整每拍额度 |
| `POST /api/sample/blocking` | 一键载入阻塞复现样例 |
| `GET  /api/decode?kind=header|encoder|decoder&hex=...` | QPACK 字节解析 |

## 目录结构

```
app/
  engine.py          # 模拟引擎：会话、入队、逐拍调度、阻塞/恢复、反馈闭环、编码器操作流水/纪元
  trial.py           # 限额试算：影子编码器重放、异步试算、过期重算、通过入队/拒收
  qpack_inspect.py   # 展示用 QPACK 字节解析（无 Huffman 解码，只标注）
  server.py          # Flask 路由
  templates/index.html
  static/app.js, style.css
tests/               # 26 项自测（engine 10 + trial 10 + inspector 6）
examples/reproduce_blocking.py
Dockerfile, docker-compose.yml, requirements.txt
```

## 已知边界 / 待补项

- 单进程内存态、单会话：刷新/多用户共享同一状态；后续可加 session 隔离或持久化。
- 调度策略是固定的全局流顺序，未实现优先级帧、流级流量窗口；目标是教学可解释，不是真实网卡调度。
- 解析器不做 Huffman 解压，字符串以 hex + 长度标注（教学定位，避免再造一个完整解码器）。
- 动态表容量固定 4096 字节（`engine.TABLE_CAPACITY`），暂未在开场表单暴露。
- 未模拟连接关闭、`cancel_stream` 的 UI 入口（引擎依赖的 pylsqpack 已提供该原语，接线即可）。
- 限额试算目前一次只允许一条在途、只保留最近一条试算记录；历史试算列表、多试算排队、
  按头块/指令分别设额等更细的准入策略尚未做。
- 试算的“计算耗时”是人工 `delay`（默认 1s，仅为让异步窗口可观察），并非 pylsqpack 真实
  编码耗时；影子重放随操作流水线性增长，超长会话下重放成本会累积（当前规模无感知）。
- 沙箱环境无 Docker daemon，Dockerfile/compose 已用等价的 flask 启动命令在本地验证；
  首次 `docker compose build` 需能访问 PyPI 拉取 manylinux wheel。
