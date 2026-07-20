"""任务类型注册表 —— 管线可插拔、任务类型动态自增(迁移铁律的落点)。

旧系统对应物:src/task/pipelines/__init__.py 的静态 PIPELINES dict。
升级为动态注册:管线在**组装期**自注册,内核与本表永不因新增管线而改动。

新增一种任务类型的全部动作:
    from . import registry
    registry.register("my_task", runner=my_runner)          # 组装点一行

runner 契约(在 worker 线程中执行,可以是重型同步代码):
    def runner(job: dict, ctx: RunContext) -> dict | None
      · job:scheduler_jobs 行(pipeline_params 已反序列化)
      · ctx.progress(percent, message):进度上报(落库 + EPHEMERAL 遥测)
      · ctx.should_cancel():协作式取消探针;确认取消时 raise JobCancelled
      · 返回 dict 可回写指标(如 {"video_duration_sec": 123.4})
可选钩子:
      · infer_run_mode(job) -> str:运行模式推断(video_translate 的
        publish_only 语义住在它自己的管线里,内核不懂)
      · dedup_by_video_url:True 则 create_job 按 video_url 幂等去重
        (旧规:仅视频管线去重,其它类型输入语义各异,由管线自定)
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Callable, Optional


class JobCancelled(Exception):
    """runner 确认协作式取消时抛出 → 任务置 cancelled(非 failed)。"""


class RegistryError(Exception):
    """注册表使用错误(重复注册/未注册类型)。"""


@dataclass(frozen=True)
class PipelineEntry:
    task_type: str
    runner: Callable[[dict, Any], Optional[dict]]
    infer_run_mode: Callable[[dict], str] | None = None
    dedup_by_video_url: bool = False
    # 手动创建表单规格(由管线自己声明,内核不懂字段含义,只透传给前端渲染)。
    # None=不可手动创建(仅自动调度,如纯排产任务)。字段描述见 register 文档。
    create_spec: list[dict[str, Any]] | None = None
    label: str = ""              # 任务类型的人类可读名(前端下拉展示;空=用 task_type)


_REGISTRY: dict[str, PipelineEntry] = {}


def register(task_type: str, runner: Callable[[dict, Any], Optional[dict]], *,
             infer_run_mode: Callable[[dict], str] | None = None,
             dedup_by_video_url: bool = False,
             create_spec: list[dict[str, Any]] | None = None,
             label: str = "") -> None:
    """注册一种任务类型;重复注册立即抛错(显式失败)。

    create_spec:手动创建表单的字段声明(管线自定,前端纯渲染)。每字段 dict:
      {name, label, type, required?, default?, help?, options?}
      type ∈ text | select | multiselect | date | bool | publish_targets
      - select/multiselect:options=[{value,label}] 静态候选;
      - publish_targets:候选动态(前端查 platform_adapters_connections 填充),多选可留空;
      - date:前端日期选择器,提交字符串值。
    提交时前端组装:视频类字段进顶层(video_url/target_lang),其余进 pipeline_params。
    None=该任务类型不可手动创建(不出现在创建下拉)。"""
    tt = (task_type or "").strip()
    if not tt:
        raise RegistryError("task_type 不能为空")
    if tt in _REGISTRY:
        raise RegistryError(f"任务类型 '{tt}' 已注册")
    _REGISTRY[tt] = PipelineEntry(task_type=tt, runner=runner,
                                  infer_run_mode=infer_run_mode,
                                  dedup_by_video_url=dedup_by_video_url,
                                  create_spec=create_spec, label=label)


def create_specs() -> dict[str, dict[str, Any]]:
    """可手动创建的任务类型及其表单规格(暴露给前端;不可创建的过滤掉)。"""
    return {tt: {"label": e.label or tt, "fields": e.create_spec}
            for tt, e in _REGISTRY.items() if e.create_spec is not None}


def get(task_type: str) -> PipelineEntry:
    entry = _REGISTRY.get(task_type)
    if entry is None:
        raise RegistryError(
            f"未注册的任务类型: {task_type}(可用: {sorted(_REGISTRY)})")
    return entry


def registered() -> list[str]:
    return sorted(_REGISTRY)


def unregister(task_type: str) -> None:
    """仅供测试拆卸;生产组装期只注册不注销。"""
    _REGISTRY.pop(task_type, None)
