# arcloom-durable

ArcLoom 的本地持久事件组件。使用 Python 3.9+、SQLite 和同级目录的 [ArcLoom](https://github.com/ArcLoomHQ/arcloom)。

```shell
python -m pip install ../arcloom .
python -m unittest discover -s tests -v
```

每次应用装配明确绑定租户、事件来源和工作流。`Event` 的身份为租户、来源和外部事件 ID。相同 ID 与相同内容重复提交返回 `False`；内容冲突报错。每次领取使用独立租约，超时任务可重新领取，旧持有者失去提交资格。
