"""Native SDK message payload declarations; handler registration lives in domain.py."""
from pydantic import BaseModel, Field
from typing import Any
DOMAIN='scheduler'
class JobStatusChanged(BaseModel):
    """任务状态流转:queued|running|succeeded|failed|cancelled。"""
    job_id: str
    status: str
    task_type: str = ''

class JobProgress(BaseModel):
    """任务阶段进度。"""
    job_id: str
    stage: str
    percent: float

class RunRequested(BaseModel):
    """执行交接(→pipelines):worker 取到 queued 任务、置 running 后发此消息领取执行。
    载荷含整行 job(pipeline_params 已反序列化),pipelines 据此查注册表跑管线。
    Durable:由内核保存调用身份；业务失败显式重试并复用有效步骤检查点。"""
    job_id: str
    task_type: str = ''
    row: dict = {}

class RunCancel(BaseModel):
    """运行中协作取消(→pipelines):running 任务被取消时发,pipelines 置本地取消标志。
    Durable:取消请求幂等，执行槽在真实工作结束后释放。"""
    job_id: str

class JobPublishState(BaseModel):
    """发布生命周期遥测，独立于管线状态；保留 publishing/needs_human/cancelled/interrupted。
    发布态每次变化(回流聚合/丢弃)发一次;持久事实在 jobs 行 publish_* 列。
    发布失败不改变任务 succeeded。"""
    job_id: str
    state: str
    platform: str = ''
    detail: str = ''

class JobDeleted(BaseModel):
    """任务行已删除(持久):跨域清理的协作请求——pipelines 域处理后清该 job 的
    检查点行(pipelines_job_checkpoints 归 pipelines,写权随目录,scheduler 无权代删)。"""
    job_id: str
    task_type: str = ''

class PublishRequested(BaseModel):
    """产物就绪,请求发布:载荷即引擎 publish_data 包(目标解析已在 scheduler
    侧完成——connection_id > channel_id 规则不变,packet.platform 定位账号)。
    一条消息 = 一个平台目标的一次投稿(多目标发多条,dedup 每平台一次)。"""
    job_id: str
    platform: str = ''
    packet: dict = {}
    connection_id: str = ''
    channel_id: str = ''
