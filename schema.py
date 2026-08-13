"""scheduler 域存储声明 —— jobs 类型化表(一切任务的事实源)。

列结构对齐旧 jobs 表(逐列移植;时间列从 naive-UTC DateTime 改为 epoch REAL,
JSON 列以 TEXT 存 JSON 串,由服务层(反)序列化——#9 数据迁移时逐行换算)。
高频核心表,按迁移决策走类型化规格(真实列+真索引),不套信封。
"""

from __future__ import annotations

from pydantic import Field

from ..core.contracts import Record

DOMAIN = "scheduler"


class ChannelTargets(Record):
    """频道→发布目标绑定(单行=一个频道的完整目标集;编辑=整行置换)。

    归属本域而非 daemons:旧 channel_publish_targets 属发布链——监控只管"发现",
    发什么账号是调度/发布的事。connection_ids 引用 platform_adapters_connections
    行 id;发布时现读现解析,引用失效由解析处显式失败(不做账号删除级联)。"""

    channel_id: str
    connection_ids: list[str] = Field(default_factory=list)

TABLES = {
    "scheduler_jobs": {
        "columns": {
            "job_id": "TEXT NOT NULL",                       # UUID(业务主键,唯一索引)
            "video_url": "TEXT NOT NULL",
            "task_type": "TEXT NOT NULL DEFAULT 'video_translate'",
            "target_lang": "TEXT DEFAULT 'zh'",
            "domain": "TEXT DEFAULT ''",                     # 频道领域 slug(S04 术语层按域;空=通用池)
            "status": "TEXT NOT NULL DEFAULT 'idle'",        # idle|queued|running|succeeded|failed|cancelled
            "priority": "INTEGER DEFAULT 5",
            "error_msg": "TEXT DEFAULT ''",
            "publish_status": "TEXT DEFAULT 'pending'",      # pending|published|failed|discarded(人工放弃)
            "published_at": "REAL",
            "publish_error": "TEXT DEFAULT ''",
            "publish_payload": "TEXT DEFAULT ''",            # JSON 串
            "connection_id": "TEXT DEFAULT ''",
            "channel_id": "TEXT DEFAULT ''",
            "pipeline_params": "TEXT DEFAULT ''",            # JSON 串
            "subtitle_status": "TEXT DEFAULT 'pending'",
            "chapter_status": "TEXT DEFAULT 'pending'",
            "post_submit_pending": "TEXT DEFAULT ''",        # JSON 串
            "progress": "REAL DEFAULT 0",
            "progress_message": "TEXT DEFAULT ''",
            "created_at": "REAL NOT NULL",
            "updated_at": "REAL NOT NULL",
            "started_at": "REAL",                            # 首次 running 时写
            "ended_at": "REAL",                              # 进终态时写
            "video_duration_sec": "REAL",
        },
        "indexes": ["job_id", "status", "created_at", "video_url", "task_type"],
        "unique": ["job_id"],
    },
    "scheduler_channel_targets": {
        "kinds": {"targets": ChannelTargets},
        "indexes": {"channel_id": "TEXT"},
    },
}
