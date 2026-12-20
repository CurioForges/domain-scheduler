"""Kernel message contracts owned by the scheduler."""
from . import statistics
from .publish_state import TERMINAL_TASK_STATES
from .records import JOB_DEFAULTS

TEXT = {"type": "string"}
ID = {"type": "string", "minLength": 1}
BOOL = {"type": "boolean"}
INT = {"type": "integer"}
COUNT = {"type": "integer", "minimum": 0}
NUM = {"type": "number"}
MAP = {"type": "object"}
EMPTY = {"const": {}}
TRUE = {"const": True}
ACCEPTED = {"const": {"accepted": True}}
NULL = {"type": "null"}


def nullable(schema):
    return {"anyOf": [schema, NULL]}


def obj(properties, required=None, *, open_record=False):
    return {"type": "object", "properties": properties,
            "required": list(properties) if required is None else required,
            "additionalProperties": open_record}


def array(items):
    return {"type": "array", "items": items}


def contract(purpose, message_type, data_schema, result_schema, data, result):
    return {"purpose": purpose, "version": 1, "messages": [{
        "message_type": message_type, "params_schema": EMPTY,
        "data_schema": data_schema, "result_schema": result_schema,
        "example": {"params": {}, "data": data, "result": result},
    }]}


TIMESTAMP = {"type": "number", "minimum": 0}
STATUS = {"enum": list(statistics.JOB_STATES)}
JOB_ID = obj({"job_id": ID})
JOB_REF = {"job_id": ID, "status": STATUS}
JOB_REQUEST_FIELDS = {
    "video_url": ID, "task_type": ID, "target_lang": TEXT,
    "priority": INT, "pipeline_params": nullable(MAP),
}
SOURCE_FIELDS = {"title": nullable(TEXT), "thumbnail": nullable(TEXT), "source_duration_sec": nullable(NUM)}
SOURCE_FILE = obj({"owner": ID, "virtual_path": ID})
CREATE_FIELDS = {**JOB_REQUEST_FIELDS, **SOURCE_FIELDS, "source_file": SOURCE_FILE}
CREATE_REQUEST = {
    **obj(CREATE_FIELDS, []),
    "oneOf": [{"required": ["video_url"]}, {"required": ["source_file"]}],
}
JOB_VIEW_FIELDS = {
    **JOB_REF, **CREATE_FIELDS, "video_url": TEXT, "id": ID, "channel_id": TEXT,
    "pipeline": ID, "params": MAP, "attempt": INT, "percent": NUM,
    "progress": NUM, "progress_message": nullable(TEXT), "error": nullable(TEXT),
    "output": {"type": ["object", "array", "string", "number", "boolean", "null"]},
    "steps": array(MAP), "created_at": NUM, "updated_at": NUM,
    "started_at": nullable(NUM), "ended_at": nullable(NUM),
    "video_duration_sec": nullable(NUM), "publish_status": TEXT,
}
JOB_VIEW_REQUIRED = ["job_id", "status", "task_type", "video_url", "pipeline", "params",
                     "attempt", "percent", "error", "output", "steps"]
JOB_VIEW = obj(JOB_VIEW_FIELDS, JOB_VIEW_REQUIRED, open_record=True)
PUBLISH_LINK = {"job_id": ID, "platform": ID, "task_id": ID}
PROGRESS = obj({"job_id": ID, "attempt": INT, "percent": NUM, "message": nullable(TEXT)})
ENVELOPE_REGISTRY = obj({
    "owner_epoch": {"type": "string", "pattern": "^[1-9][0-9]*$"},
    "revision": {"type": "integer", "minimum": 1},
    "pipelines": array(obj({"id": ID, "target": TEXT, "label": TEXT,
                            "defaults": MAP, "create_spec": array(MAP)}, ["id"], open_record=True)),
    "engine_requirements": obj({"engines": array(TEXT),
                                "pipelines": {"type": "object", "additionalProperties": array(TEXT)}}),
}, ["owner_epoch", "revision", "pipelines"])
TARGET = {"anyOf": [TEXT, obj({"connection_id": ID, "visibility": nullable(TEXT),
                                "declaration": nullable(TEXT)}, ["connection_id"])]}
FILTERS = {name: ID for name in statistics.FILTER_FIELDS}
RANGE = {"from_ts": TIMESTAMP, "to_ts": TIMESTAMP}
QUERY = {**FILTERS, **RANGE}
BUCKET = {"enum": ["hour", "day"]}
GROUP = {"enum": list(statistics.FILTER_FIELDS)}
STATS_META = {
    "as_of": TIMESTAMP, "scope": {"const": "retained_jobs"}, "unit": {"const": "jobs"},
    "filters": obj(FILTERS, []),
    "time_range": obj({**RANGE, "interval": {"const": "[from_ts,to_ts)"}, "basis": TEXT}),
}
COUNTS = {"total": COUNT, "by_status": obj(dict.fromkeys(statistics.JOB_STATES, COUNT)),
          "success_rate": nullable(NUM)}
RUNNING = obj({"job_id": ID, "task_type": ID, "channel_id": nullable(TEXT),
               "target_lang": nullable(TEXT), "priority": nullable(INT), "progress": nullable(NUM),
               "progress_message": nullable(TEXT), "started_at": nullable(NUM)})
POINT = obj({"start_ts": TIMESTAMP, "end_ts": TIMESTAMP, "label": TEXT,
             "created": COUNT, "completed": COUNT, "succeeded": COUNT, "failed": COUNT,
             "cancelled": COUNT, "success_rate": nullable(NUM)})
PUBLISHED = {"total": COUNT, "by_status": obj(dict.fromkeys(statistics.PUBLISH_STATES, COUNT))}

JOB = {"job_id": "fixture-job"}
VIDEO_URL = "https://example.invalid/video.mp4"
JOB_EXAMPLE = {
    **JOB_DEFAULTS, **JOB, "id": "fixture-record", "video_url": VIDEO_URL,
    "created_at": 1893456000, "updated_at": 1893456000, "pipeline": "video_translate",
    "params": {}, "attempt": 1, "percent": 0, "error": "", "output": None, "steps": [],
}
TIMES = {"from_ts": 1893456000, "to_ts": 1893459600}
META_EXAMPLE = {"as_of": TIMES["to_ts"], "scope": "retained_jobs", "unit": "jobs", "filters": {},
                "time_range": {**TIMES, "interval": "[from_ts,to_ts)", "basis": "created_at"}}
COUNT_EXAMPLE = statistics.job_counts([])
PUBLISH_EXAMPLE = {"total": 0, "by_status": dict.fromkeys(statistics.PUBLISH_STATES, 0)}
ACCEPT_EXAMPLE = {"accepted": True}
EVENT_CONTRACTS = {
    "job_requested": contract("创建并排队指定管线任务。", "Durable", obj(JOB_REQUEST_FIELDS), ACCEPTED,
        {"video_url": VIDEO_URL, "task_type": "video_translate", "target_lang": "zh", "priority": 5,
         "pipeline_params": {}}, ACCEPT_EXAMPLE),
    "schedule_due": contract("接收排产到期通知并创建相应任务。", "Durable",
        obj({"task_type": ID, "allocation_id": ID, "planned_start_ts": NUM,
             "pipeline_params": nullable(MAP)}, ["task_type"]), ACCEPTED,
        {"task_type": "news_digest", "allocation_id": "fixture-allocation", "planned_start_ts": TIMES["from_ts"]},
        ACCEPT_EXAMPLE),
    "monitor_discovered": contract("接收监控发现并按自动任务配置排队。", "Durable",
        obj({"channel_id": ID, "video_url": ID, "title": TEXT, "platform": TEXT, "auto_job": BOOL,
             "target_lang": TEXT, "task_type": ID, "singing_detect": BOOL, "cover_generate": BOOL},
            ["channel_id", "video_url", "auto_job", "task_type", "target_lang"]), ACCEPTED,
        {"channel_id": "fixture-channel", "video_url": VIDEO_URL, "auto_job": False,
         "task_type": "video_translate", "target_lang": "zh"}, ACCEPT_EXAMPLE),
    "republish": contract("显式受理一个已成功管线任务的发布重试。", "Durable", JOB_ID, ACCEPTED, JOB, ACCEPT_EXAMPLE),
    "publish_discard": contract("标记普通失败的发布为放弃。", "Durable", JOB_ID, ACCEPTED, JOB, ACCEPT_EXAMPLE),
    "channel_targets_edit": contract("整体替换或解绑频道发布目标。", "Durable",
        obj({"channel_id": ID, "targets": array(TARGET)}), ACCEPTED,
        {"channel_id": "fixture-channel", "targets": []}, ACCEPT_EXAMPLE),
    "publish_finished": contract("接收发布任务终态通知并更新调度投影。", "Durable",
        obj({**PUBLISH_LINK, "ok": BOOL, "detail": nullable(TEXT),
             "task_status": {"enum": sorted(TERMINAL_TASK_STATES)}},
            [*PUBLISH_LINK, "ok", "task_status"]), ACCEPTED,
        {**JOB, "platform": "douyin", "task_id": "fixture-task", "ok": True,
         "detail": "已完成", "task_status": "succeeded"}, ACCEPT_EXAMPLE),
    "publish_retry_linked": contract("接收发布域的前序与后继任务关联。", "Durable",
        obj({**PUBLISH_LINK, "retry_of": ID}), ACCEPTED,
        {**JOB, "platform": "douyin", "task_id": "fixture-retry", "retry_of": "fixture-task"}, ACCEPT_EXAMPLE),
}

CONTRACTS = {
    "ping": contract("读取调度域就绪状态、执行并发和管线登记状态。", "Ephemeral", EMPTY,
        obj({"ready": BOOL, "domain": {"const": "scheduler"}, "language": {"const": "python"},
             "service": {"const": "JobSchedulerService"}, "concurrency": {"const": 1},
             "pipeline_owner_epoch": nullable(TEXT), "pipeline_revision": COUNT, "pipeline_registry_stale": BOOL}),
        {}, {"ready": True, "domain": "scheduler", "language": "python", "service": "JobSchedulerService",
             "concurrency": 1, "pipeline_owner_epoch": None, "pipeline_revision": 0, "pipeline_registry_stale": True}),
    "pipeline_registry_update": contract("接收管线域完整声明快照。", "Durable", ENVELOPE_REGISTRY,
        obj({"accepted": TRUE, "pipeline_count": COUNT}),
        {"owner_epoch": "1", "revision": 1, "pipelines": [], "engine_requirements": {"engines": [], "pipelines": {}}},
        {"accepted": True, "pipeline_count": 0}),
    "list": contract("读取持久任务、当前进度与管线执行结果。", "Ephemeral", EMPTY,
        obj({"jobs": array(JOB_VIEW), "concurrency": {"const": 1}}), {}, {"jobs": [], "concurrency": 1}),
    "get": contract("按任务 ID 查询任务及当前执行尝试。", "Ephemeral", JOB_ID, JOB_VIEW, JOB, JOB_EXAMPLE),
    "create": contract("从 URL 或 C4 文件创建待启动任务并返回去重结果。", "Durable", CREATE_REQUEST,
        obj({**JOB_REF, "deduped": BOOL}), {"video_url": VIDEO_URL}, {**JOB, "status": "idle", "deduped": False}),
    "submit": contract("从 URL 或 C4 文件创建并排队，返回任务视图和去重结果。", "Durable",
        CREATE_REQUEST,
        obj({**JOB_VIEW_FIELDS, "deduplicated": BOOL}, [*JOB_VIEW_REQUIRED, "deduplicated"], open_record=True),
        {"video_url": VIDEO_URL}, {**JOB_EXAMPLE, "status": "queued", "deduplicated": False}),
    "start": contract("将已有任务加入执行队列。", "Durable", JOB_ID,
        obj({"ok": TRUE, "job_id": ID, "queue_position": COUNT, "active_job_id": nullable(ID)}),
        JOB, {"ok": True, **JOB, "queue_position": 1, "active_job_id": None}),
    "retry": contract("重新排队失败或取消任务并递增执行尝试。", "Durable", JOB_ID, JOB_VIEW,
        JOB, {**JOB_EXAMPLE, "status": "queued", "attempt": 2, "params": {"attempt": 2}, "pipeline_params": {"attempt": 2}}),
    "cancel": contract("取消待执行任务或通知运行中的管线协作取消。", "Durable", JOB_ID,
        obj({"ok": TRUE, "status": STATUS, "cancel_requested": BOOL}, ["ok", "status"]),
        JOB, {"ok": True, "status": "cancelled"}),
    "delete": contract("删除非运行中的任务。", "Durable", JOB_ID,
        obj({"ok": TRUE, "deleted": ID}), JOB, {"ok": True, "deleted": JOB["job_id"]}),
    "progress": contract("接收该任务当前执行尝试的进度。", "Volatile", PROGRESS,
        {"oneOf": [ACCEPTED, {"const": {"ignored": True}}]},
        {**JOB, "attempt": 1, "percent": 40, "message": "处理示例输入"}, {"ignored": True}),
    "source_metadata_update": contract("更新已有任务且来源一致的展示元数据。", "Durable",
        obj({"job_id": ID, "video_url": ID, **SOURCE_FIELDS}, ["job_id", "video_url"]),
        obj({"job_id": ID, "video_url": ID, **SOURCE_FIELDS}),
        {**JOB, "video_url": VIDEO_URL, "title": "Fixture"},
        {**JOB, "video_url": VIDEO_URL, "title": "Fixture", "thumbnail": "", "source_duration_sec": None}),
    "stats": contract("统计保留任务的状态、成功率及运行任务。", "Ephemeral", obj(QUERY, []),
        obj({**STATS_META, **COUNTS, "running_jobs": array(RUNNING), "concurrency": {"const": 1}}),
        TIMES, {**META_EXAMPLE, **COUNT_EXAMPLE, "running_jobs": [], "concurrency": 1}),
    "trends": contract("按小时或日汇总创建任务及当次终态任务。", "Ephemeral",
        obj({**QUERY, "bucket": BUCKET, "timezone": TEXT}, []),
        obj({**STATS_META, "bucket": BUCKET, "timezone": TEXT, "buckets": array(POINT)}),
        {**TIMES, "bucket": "hour", "timezone": "UTC"},
        {**META_EXAMPLE, "time_range": {**META_EXAMPLE["time_range"], "basis": "created_at / current terminal ended_at"},
         "bucket": "hour", "timezone": "UTC", "buckets": [
             {"start_ts": TIMES["from_ts"], "end_ts": TIMES["to_ts"], "label": "2030-01-01T00:00:00+00:00",
              "created": 0, "completed": 0, "succeeded": 0, "failed": 0, "cancelled": 0, "success_rate": None}]}),
    "breakdown": contract("按管线、频道或目标语言分组统计。", "Ephemeral", obj({**QUERY, "group_by": GROUP}, []),
        obj({**STATS_META, "group_by": GROUP,
             "groups": array(obj({"value": TEXT, **COUNTS, "successful_video_duration_sec": NUM}))}),
        {**TIMES, "group_by": "task_type"}, {**META_EXAMPLE, "group_by": "task_type", "groups": []}),
    "publish_stats": contract("统计任务发布状态和逐平台目标状态。", "Ephemeral",
        obj({**QUERY, "platform": nullable(ID)}, []),
        obj({**STATS_META, "platform": nullable(ID), "jobs": obj(PUBLISHED), "jobs_without_resolved_targets": COUNT,
             "targets": obj({"unit": {"const": "platform_targets"}, "total": COUNT,
                             "by_platform": array(obj({"platform": ID, **PUBLISHED}))})}),
        TIMES, {**META_EXAMPLE, "platform": None, "jobs": PUBLISH_EXAMPLE, "jobs_without_resolved_targets": 0,
                "targets": {"unit": "platform_targets", "total": 0, "by_platform": []}}),
}
