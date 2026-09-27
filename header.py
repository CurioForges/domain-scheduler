"""scheduler 域窗口 —— 任务调度(job 生命周期状态机)。

职责:响应建任务命令(来自 web/daemons),对外广播任务状态与进度;
发布产物就绪后发 publish/requested 交给 publishers 域。
"""

from __future__ import annotations

from atelier_core.core.contracts import Message

DOMAIN = "scheduler"


class JobStatusChanged(Message):
    """任务状态流转:queued|running|succeeded|failed|cancelled。"""

    job_id: str
    status: str
    task_type: str = ""


class JobProgress(Message):
    """任务阶段进度。"""

    job_id: str
    stage: str
    percent: float


class RunRequested(Message):
    """执行交接(→task):worker 取到 queued 任务、置 running 后发此消息领取执行。
    载荷含整行 job(pipeline_params 已反序列化),task 据此查注册表跑管线。
    VOLATILE:执行不可幂等/不可续跑,at-most-once,崩溃走重启对账,绝不自动重投。"""

    job_id: str
    task_type: str = ""
    row: dict = {}


class RunCancel(Message):
    """运行中协作取消(→task):running 任务被取消时发,task 置本地取消标志。
    VOLATILE:at-most-once 控制信号(丢失=本次取消不生效,用户可重发)。"""

    job_id: str


class JobPublishState(Message):
    """发布生命周期遥测(独立于任务状态):pending → published | failed | discarded。
    发布态每次变化(回流聚合/丢弃)发一次;持久事实在 jobs 行 publish_* 列。
    发布失败不改变任务 succeeded。"""

    job_id: str
    state: str
    platform: str = ""
    detail: str = ""


class JobDeleted(Message):
    """任务行已删除(持久):跨域清理的协作信号——task 域订阅后清该 job 的
    检查点行(task_job_checkpoints 归 task,写权随目录,scheduler 无权代删)。"""

    job_id: str
    task_type: str = ""


class PublishRequested(Message):
    """产物就绪,请求发布:载荷即引擎 publish_data 包(目标解析已在 scheduler
    侧完成——connection_id > channel_id 规则不变,packet.platform 定位账号)。
    一条消息 = 一个平台目标的一次投稿(多目标发多条,dedup 每平台一次)。"""

    job_id: str
    platform: str = ""                # douyin / kuaishou / xiaohongshu / shipinhao …
    packet: dict = {}                 # 引擎 publish_data 包(文件路径已转绝对)
    connection_id: str = ""
    channel_id: str = ""


PUBLISHES = {
    "scheduler/job/status_changed": JobStatusChanged,
    "scheduler/job/progress": JobProgress,
    "scheduler/job/run_requested": RunRequested,
    "scheduler/job/cancel_signal": RunCancel,
    "scheduler/job/publish_state": JobPublishState,
    "scheduler/job/deleted": JobDeleted,
    "scheduler/publish/requested": PublishRequested,
}

EPHEMERAL = {
    "scheduler/job/progress",        # 纯遥测:高频进度心跳
    "scheduler/job/publish_state",   # 遥测通知:持久事实在 jobs 行的 publish_* 列
}

VOLATILE = {                         # 易失命令(at-most-once,不落账本,但计发布/投递)
    "scheduler/job/run_requested",   # 执行交接:不可幂等/不可续跑,崩溃走重启对账
    "scheduler/job/cancel_signal",   # 运行中协作取消
}

SUBSCRIBES = {
    "web/job/requested": "on_job_requested",
    "web/job/cancel_requested": "on_job_cancel",
    "web/job/delete_requested": "on_job_delete",
    "web/job/republish_requested": "on_job_republish",
    "web/job/publish_discard_requested": "on_publish_discard",
    "web/channel/targets_edit_requested": "on_channel_targets_edit",
    "daemons/schedule/due": "on_schedule_due",
    "daemons/monitor/discovered": "on_monitor_discovered",
    "task/job/finished": "on_job_finished",
    "task/job/progress": "on_job_progress",
    "publishers/publish/finished": "on_publish_finished",
}

# ── 纪律声明(宪法铁律 4,内核 atelier_core.discipline 按 AST 读)──────────────────────
PUBLIC = ("registry",)          # 任务类型注册表 = 管线插座(管线/task 只碰注册函数与 JobCancelled)
