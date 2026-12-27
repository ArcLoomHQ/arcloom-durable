# arcloom-durable

用本地 SQLite 保存外部事件、运行检查点和投递记录，支持跨进程唤醒和重放。

**Python 3.9+** · [版本 0.1.7](pyproject.toml) · [源码](src/) · [ArcLoom 内核](https://github.com/ArcLoomHQ/arcloom) · [Apache-2.0](LICENSE)

## 安装

在 [ArcLoomHQ](https://github.com/ArcLoomHQ) 下检出以下依赖仓库，与本仓库放在同一级目录。安装命令包含下方示例和测试所需的本地组件。

[arcloom](https://github.com/ArcLoomHQ/arcloom)、[arcloom-shipping](https://github.com/ArcLoomHQ/arcloom-shipping)

激活虚拟环境，在本仓库根目录执行。

```shell
python -m pip install ../arcloom ../arcloom-shipping .
```

## 快速开始

构造一份带时区和业务关联编号的事件。将以下代码保存到临时目录下的 `demo.py`，用当前环境执行 `python demo.py`。

```python
from arcloom_durable import Event

event = Event("team", "carrier", "e1", "delivered", "2026-01-01T00:00:00Z", "ORD-1001")
print(event.kind, event.correlation_id)
```

预期输出

```text
delivered ORD-1001
```

## 使用说明

### 0.1.7 的版本交接

配合内核 0.1.21 使用。版本 3 检查点保存装配清单摘要与 `State.records`。恢复先检查声明与当前授权，再装配并核对工具、服务、钩子和结束检查。若动态工具换版，任务在执行策略之前停止，工作进程沿用现有的有界重试与人工核对流程。重新启用旧实现可继续处理原任务。

旧版 2 快照可读取。没有动态插件、结果钩子和并行标志的可核对任务可以直接续跑。其余在旧环境收尾，不能去掉新字段强制降级。已有历史不会被推测成执行凭据。见[版本与回执测试](tests/test_manifest_records.py)。

检查点编解码器支持带工具请求编号的 LinkedObservation。它按状态恢复原始参数，不能把数据库副本当成可分享的脱敏报告。

`arcloom_durable.archive.Archive(store)` 为应用保留额外检查点副本。put 返回内容摘要，load 先调用 permit 再校验完整性。prune 默认只列出指定时间前的未固定副本，显式 apply=True 才清理。不会改动现役任务或执行旧操作。数据库包含原始输入，访问控制与加密由部署方负责。

### 0.1.6 的检查点兼容性

配合 `arcloom 0.1.16`，未配置工具选择器的运行仍写入原来的版本 2 字段。配置 `select_tools` 的运行由[编解码器](src/arcloom_durable/codec.py)保留 `tool_selections`，包括显式空集合。旧读取器无法识别新增字段，切勿删除限制后降级。

升级时同时安装 `arcloom>=0.1.16,<0.2`。每个工作进程按需使用 `Worker(store, select_tools=selector, authorize=authorize)`。工作进程为每次尝试新建控制对象，保留队列的取消和暂停轮询。恢复时内核取原选择与当前选择的交集，授权仍需独立复查。缺少必需的选择器时恢复会失败。详见[往返测试](tests/test_tool_selections.py)。

### 本地任务管理

`arcloom_durable.commands.management(store, token, permitted)` 绑定回环网卡，要求独立令牌和任务授权函数。用 POST /tasks 发送 id 和 action，支持 status、pause、resume、cancel，默认不返回任务原文。应用负责管理令牌和用户身份。`store.backup(new_path)` 通过 SQLite 的在线备份接口复制整个数据库，只写入不存在的路径并复查完整性。备份包含所有租户的数据，应限制存放位置。恢复演练请隔离外部投递，勿让副本直接处理真实写操作。

### 持久控制与审批

Store.command(correlation_id, action) 支持 pause、resume、cancel，命令持久化，按原作用域处理。暂停等待阶段边界，resume 重新排队，cancel 对已交付的结果不生效。演示 CLI 对应 `python -m arcloom_durable --db results/alerts.sqlite pause ORD-1001`。submit 可传 0–9 级 priority，按到期时间减每级 30 秒排序，延时任务仍要到期才可领取。

`arcloom_durable.approval.Approvals` 将任务、审批人、业务版本和最终工具名与参数摘要绑定。使用 request、decide、consume 依次创建、批准或拒绝和一次性使用。handoff 可在未决状态交接审批。调用方提供已经认证的身份和最新版本，变更后须重新申请。

ArcLoom 的本地持久事件组件。使用 Python 3.9+、SQLite 和同级目录的 [ArcLoom](https://github.com/ArcLoomHQ/arcloom)。

每次应用装配明确绑定租户、事件来源和工作流。`Event` 的身份为租户、来源和外部事件 ID。相同 ID 与相同内容重复提交返回 `False`，内容冲突报错。每次领取使用独立租约，超时任务可重新领取，旧持有者失去提交资格。

### 运行一次签收提醒

使用单独的终端命令模拟三个进程。命令中的示例数据固定，建议首次在空目录执行。`submit` 从标准输入读取一条外部消息，`work` 处理到当前没有可领取的任务后返回。

```powershell
'{"tenant_id":"shop","source":"carrier","event_id":"event-1","kind":"tracking.requested","occurred_at":"2026-12-13T09:00:00Z","correlation_id":"ORD-1001"}' | python -m arcloom_durable submit
python -m arcloom_durable work
'{"tenant_id":"shop","source":"carrier","event_id":"event-2","kind":"order.delivered","occurred_at":"2026-12-13T10:00:00Z","correlation_id":"ORD-1001"}' | python -m arcloom_durable submit
python -m arcloom_durable work
python -m arcloom_durable send
python -m arcloom_durable receipts
python -m arcloom_durable status ORD-1001
```

第一次运行返回 `waiting`，第二次返回 `completed`，两次运行 ID 不同，`strategy_steps` 分别是 1 和 2。`send` 在本地 SQLite 回执表模拟独立的通知接收端，按 `message_id` 去重。所有命令接受前置选项 `--db PATH`，默认路径为 `results/alerts.sqlite`。复跑新案例请换数据库文件或同时更换事件 ID 和关联编号。

### 接入应用

```python
from pathlib import Path
from tempfile import TemporaryDirectory

from arcloom import Profile, Stage
from arcloom.contracts import Reply, Task
from arcloom_durable import Event, Store, Worker, Workflow

class Review:
    name = "review@1"

    def step(self, session, stage):
        if stage.name == "start":
            return Stage("finish", {"draft": session.task.request}, wait_for="reviewed")
        return Reply(stage.data["draft"] + session.event["payload"]["note"])

flow = Workflow(
    profile=Profile("review", strategy=Review()),
    version="1",
    start_kind="draft",
    signals=("reviewed",),
    make_task=lambda event: Task(event.correlation_id, event.payload["text"]),
)
with TemporaryDirectory() as directory:
    queue = Store(Path(directory) / "work.sqlite", "example", "editor", flow)
    queue.submit(Event("example", "editor", "a", "draft", "2026-01-01T10:00:00Z", "one", {"text": "Hi"}))
    assert Worker(queue).run_once().status == "waiting"
    queue.submit(Event("example", "editor", "b", "reviewed", "2026-01-01T11:00:00Z", "one", {"note": "!"}))
    result = Worker(queue).run_once()
    assert (result.answer, result.strategy_steps) == ("Hi!", 2)
    captured = []
    Worker(queue).deliver_once(captured.append)
    assert captured[0].answer == "Hi!"
    trace = []
    cursor = queue.replay(trace.append)
    assert any(event.kind == "run_resumed" for event in trace)
```

### 操作语义

`worker.run_once(event_id=...)` 只领取指定的可执行消息。调用方为不同请求准备不同上下文时，重发旧请求只会查看自己的事件。省略 ID 则继续按队列顺序领取。

应用要在确认收件的同一事务里记录会话轮次时，可使用 `Worker(store, result_sink=save)`。`save(db, event, result)` 接收当前 SQLite 连接、事件和运行结果，所有状态都可写入。回调只执行本地数据库写入，提交与回滚交给 Worker。回调抛错时收件确认和应用写入一起回滚，再按原策略重试。传入回调后由它接管结果投递，省略时仍写入默认发件箱。

- `Store` 对一个数据库文件中的租户、来源和 Profile 名划分工作流。`correlation_id` 唯一标识一次业务流程。重复开始、早于水位的旧消息和已结束流程的后续消息标为 `ignored`。先到的唤醒消息保留在收件箱，等开始消息和匹配的等待阶段都已提交才可领取。`occurred_at` 使用带时区的 ISO 时间，使用来源时间判断新旧。
- `submit(..., delay=30)` 将可领取时间延后 30 秒。`work --follow` 轮询可领取的任务。`run_once()` 无任务时返回 `None`。正常业务结果以运行状态为准，执行异常按指数退避重试，默认最多 5 次，单次退避上限 300 秒。默认租约 60 秒，心跳续约，过期持有者的提交被拒绝。`status ID` 检查记录，`redrive inbox 1` 或 `redrive outbox 1` 在排障后重新排入对应编号的死信。
- `Worker` 在完整的顶层步骤之间提交检查点。新尝试重建插件和资源，累计预算、阶段、任务、工具观察和反馈从数据库恢复。变更语义时更换 `Workflow.version`。不兼容的任务需先使用匹配版本处理。阶段数据支持 JSON 值、元组、内核记录和显式登记的 dataclass。组合策略传 `checkpoint_types=arcloom_compose.CHECKPOINT_TYPES`，反思策略可追加 `arcloom_reflection.Revision`。自定义循环请以分步策略接入。
- 工具可把 `invocation.operation_id` 传给下游作为幂等键。已经确认的结果按操作位置、工具版本和参数核验后复用。进程中断时结果未知的工具需要对账，可通过 `status` 查看 `unresolved`，获得可信回执后用 `store.reconcile(operation, confirmed_result)` 补记结果。仅把可安全重做的工具放入 `repeatable_tools`。未完成步骤中的模型调用等计算可能重做，已记录的调用继续计入预算。
- 任务完成、收件确认和生成发件记录在同一事务内提交。`deliver_once(send)` 在外部调用成功后确认，发送回调失败应抛出异常。若发送成功后崩溃，接收者可能再次收到同一 `message_id`，需以该键去重。稳定业务结果和发送回执分开核对。
- `replay` 按数据库游标回读已提交的 Trace，可指定 `--run-id ID` 或 `--after N`。最后一个游标写入标准错误。`Worker(store, observer=bus)` 可同时连接 arcloom-events，`store.replay(bus, after=cursor)` 可补读。`events` 导出输入日志，`rebuild NEW.sqlite` 按接收次序在新文件中重算本地示例，不投递通知。重算不复刻原始墙钟延迟和中断。
- `serve --port 8765` 在 `127.0.0.1` 接收 `POST /events`，请求体最大 64 KiB。收发双方通过 `ARCLOOM_WEBHOOK_KEY` 共享每个来源独立的签名密钥。把上面任一 `submit` 替换成 `post --port 8765` 即可签名发送。请求头 `X-ArcLoom-Signature` 是 `sha256=` 加上原始请求体的 HMAC-SHA256 十六进制摘要。返回 202 表示已落盘，200 表示相同消息已接收。收件进程和 `work --follow` 可分开重启。
- 文件包含请求、状态、回执和轨迹。服务和工作进程使用同一台主机的本地文件，使用应用自己的访问控制和保留策略。示例只产生本地通知记录。

### 任务控制与离线分支

`management(store, token, permitted, operations=("create", "signal/approved", "result", "failures"))` 按需扩展本机 `POST /tasks`。只有工作流声明的信号可用。每次分别检查凭据和 `permitted(id, action)`。创建和信号请求使用 `id`、`action`、`event_id`、带时区的 `occurred_at` 与可选 `payload`，服务端绑定租户与来源。读取答复必须单独授权 `result`。不要把本机凭据用于公网。

`archive.fork(ref, label, permit=..., readers={"lookup"})` 只接受有身份的 v2 快照。用 `read(call_id, name, arguments)` 回读已记录的唯一成功结果，每次重新鉴权。旧记录无调用 ID、读参数不同、写操作或重复 ID 都不能触发真实执行。分支存活期由调用方在 `put` 时选择 `pin=True` 保留。SQLite 的 `store.write(lease)` 在进事务和提交前两次校验，持有者过期则回滚。外部写库需独立处理租约。[验收](tests/test_boundaries.py)

## 测试与验证

在仓库根目录运行[测试用例](tests/)。

```shell
python -m unittest discover -s tests -v
```

上面的快速示例和回归测试不需要远程模型凭据。提交问题时请附上 Python 版本、最小输入和预期结果，并删去本地凭据与用户数据。

## 许可证

本项目采用 [Apache License 2.0](LICENSE)，SPDX 标识为 `Apache-2.0`。
