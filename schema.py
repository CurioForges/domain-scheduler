"""scheduler 域存储声明 —— jobs 类型化表(一切任务的事实源)。

列结构对齐旧 jobs 表(逐列移植;时间列从 naive-UTC DateTime 改为 epoch REAL,
JSON 列以 TEXT 存 JSON 串,由服务层(反)序列化——#9 数据迁移时逐行换算)。
高频核心表,按迁移决策走类型化规格(真实列+真索引),不套信封。
"""

from __future__ import annotations

from typing import Any

from pydantic import Field, model_validator

from ..core.contracts import Record

DOMAIN = "scheduler"

# 边(频道×账号)的发布设置默认值:可见性默认**私密**(最安全,杜绝误发公开),
# 声明默认 **AI 生成**(合规)。取值集对齐发布引擎各平台 VIS_TXT/DECL_TXT 归一键。
_DEFAULT_VISIBILITY = "private"       # public | friends | private
_DEFAULT_DECLARATION = "ai_generated"  # ""|ai_generated|fiction|opinion|repost|marketing


def _norm_target(t: Any) -> dict:
    """归一一条目标边:裸 id(旧)或 {connection_id, visibility, declaration}(新)→ 补全默认。

    visibility 空 → 兜底 private(安全,杜绝误发公开);declaration **仅在键缺失时**兜底
    ai_generated——显式传空串 = 用户选"无声明",保留(不强灌 AI 声明)。"""
    if isinstance(t, str):
        t = {"connection_id": t}
    t = t or {}
    decl = t.get("declaration", _DEFAULT_DECLARATION)     # 键缺失=旧行→默认;显式 ""=无声明,留
    return {
        "connection_id": str(t.get("connection_id", "")).strip(),
        "visibility": str(t.get("visibility") or _DEFAULT_VISIBILITY),
        "declaration": _DEFAULT_DECLARATION if decl is None else str(decl),
    }


class ChannelTargets(Record):
    """频道→发布目标绑定(单行=一个频道的完整目标集;编辑=整行置换)。

    归属本域而非 daemons:旧 channel_publish_targets 属发布链——监控只管"发现",
    发什么账号是调度/发布的事。**``targets`` 每项 = 一条 (频道×账号) 边**,除 connection_id
    (引用 platform_adapters_connections 行 id)外带该边专属发布设置(visibility/declaration)
    ——同账号跨频道可各配不同可见性。发布时现读现解析,引用失效由解析处显式失败(不做账号删除级联)。
    旧行的 ``connection_ids: list[str]`` 由校验器迁移为默认设置的 targets。"""

    channel_id: str
    targets: list[dict] = Field(default_factory=list)  # [{connection_id, visibility, declaration}]

    @model_validator(mode="before")
    @classmethod
    def _migrate_and_norm(cls, data: Any) -> Any:
        if not isinstance(data, dict):
            return data
        data = dict(data)
        if "targets" not in data and "connection_ids" in data:   # 旧行:id 列表 → 边对象
            data["targets"] = list(data.get("connection_ids") or [])
        data.pop("connection_ids", None)
        data["targets"] = [n for t in (data.get("targets") or [])
                           if (n := _norm_target(t))["connection_id"]]
        return data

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
