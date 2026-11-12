"""scheduler 域发布链 —— 目标解析 + 统一 packet 构建 + 发布请求出闸。

旧 src/pipeline/publish_artifacts.py 的移植(news_digest 适用子集;
video_translate 的 B站编排/字幕/章节随 #7 迁入,B站直连路径整支弃用):
  · 目标解析优先级不变:connection_ids(publish_targets)> connection_id
    > channel_id(发布时读 scheduler_channel_targets 绑定,未绑定显式失败)
    > 全无 → 显式失败,禁静默回退;
  · 同任务同平台仅投一次(dedup,重复目标告警跳过);
  · 统一全量 packet(publish_data 结构)——主服务不挑平台不裁剪,
    publishers 各平台步骤自取所需;本地文件路径统一转绝对
    (引擎独立进程 cwd 不同,此处是 packet 出闸唯一出口);
  · 送发布 = publishers.publish Durable RPC，一条消息一个平台目标，返回受理 TaskView；
    终态由 scheduler.publish_finished 回流，按 task_id 查询公开 TaskView 确认。
"""
from __future__ import annotations
import json
import re
import time
import os
from pathlib import Path
from typing import Any
from ..schema import ChannelTargets, _norm_target
from ..records import SchedulerRecords
from ..publish_state import validate_task, RetryLinkPending
def _runtime_root() -> Path:
    raw = os.environ.get('ATELIER_ROOT', '').strip()
    return Path(raw).expanduser().resolve() if raw else Path.cwd()


def _jobs_dir() -> Path:
    return _runtime_root() / 'data' / 'pipelines' / 'jobs'

_TARGETS_TABLE = 'scheduler_channel_targets'
_YTID_PATTERNS = ('(?:youtube\\.com/watch\\?v=)([A-Za-z0-9_-]{6,})', '(?:youtu\\.be/)([A-Za-z0-9_-]{6,})', '(?:youtube\\.com/shorts/)([A-Za-z0-9_-]{6,})')

def _extract_youtube_video_id(source_url: str) -> str | None:
    """从源 URL 提取 YouTube 视频 ID(日报 digest:// 等非视频源返回 None)。"""
    s = str(source_url or '').strip()
    for p in _YTID_PATTERNS:
        m = re.search(p, s)
        if m:
            return str(m.group(1))
    return None

class PublishFailedError(RuntimeError):
    """媒体处理成功但发布环节失败(目标缺失/解析失败)。"""

class PublishService:
    """发布出闸:任务成功后按目标逐平台发 publish/requested。"""

    async def _resolve_connection(self, ref: str, accounts=None) -> tuple[str, str, str, str]:
        """只按公开 AccountView 解析账号，完整 key 优先；裸 ID 必须唯一。"""
        if accounts is None:
            accounts = (await self.sdk.request('publishers.accounts','Ephemeral',data={}))['data']
        if not isinstance(accounts,list):raise ValueError('publishers.accounts 必须返回账号数组')
        matches=[a for a in accounts if a.get('key')==ref]
        if not matches and ':' not in ref:
            matches=[a for a in accounts if a.get('account_id')==ref]
        if not matches:raise PublishFailedError(f'未找到发布账号 account={ref}(publishers.accounts)')
        if len(matches)!=1:raise PublishFailedError(f'账号引用不唯一，必须使用完整 account_key: {ref}')
        account=matches[0]
        for key in ('platform','account_id','key'):
            if not isinstance(account.get(key),str) or not account[key]:
                raise ValueError(f'AccountView 缺少 {key}')
        if account.get('lifecycle_state')!='active':
            raise PublishFailedError(f'发布账号当前不可用: {ref} ({account.get("lifecycle_state")})')
        return account['platform'],account['account_id'],account['key'],str(account.get('name') or '')

    async def tasks(self, task_id=None):
        """按公开任务接口对账；有身份时精确查询，列表满窗口时不猜测缺失。"""
        data={'kind':'publish','limit':500}
        if task_id is not None:data['task_id']=task_id
        tasks=(await self.sdk.request('publishers.tasks','Ephemeral',data=data))['data']
        if not isinstance(tasks,list):raise ValueError('publishers.tasks 必须返回任务数组')
        if task_id is None and len(tasks)>=500:
            raise RuntimeError('发布任务查询窗口已满，无法安全对账未登记 task_id 的任务')
        for task in tasks:validate_task(task)
        if task_id is not None and any(task['task_id']!=task_id for task in tasks):
            raise ValueError('publishers.tasks 返回了其他任务身份')
        return tasks

    async def task_chain(self, task_id, *, job_id, platform, account_key=None):
        """跟随发布域已持久化的显式重试链；不创建任务，不推断重试资格。"""
        cache={}
        async def fetch(key):
            if key not in cache:
                rows=await self.tasks(key)
                if len(rows)!=1:raise ValueError(f'发布链任务不存在: {key}')
                cache[key]=rows[0]
            return validate_task(cache[key],job_id=job_id,platform=platform,account_key=account_key)
        first=await fetch(task_id)
        account_key=first['account_key']
        chain=[];seen=set();current=first
        while True:
            if current['task_id'] in seen:raise ValueError('发布重试链包含循环')
            if len(chain)>=256:raise ValueError('发布重试链超过 256 跳，无法安全核验')
            seen.add(current['task_id']);chain.append(current)
            parent_id=current.get('retry_of')
            if parent_id:
                parent=await fetch(parent_id)
                if parent.get('retry_task_id')!=current['task_id']:
                    raise RetryLinkPending('发布重试链正反链接尚未一致持久化')
            successor=current.get('retry_task_id')
            if not successor:return chain
            child=await fetch(successor)
            if child.get('retry_of')!=current['task_id']:
                raise ValueError('发布重试链后继没有正确的 retry_of')
            if current['status'] not in ('failed','cancelled','interrupted','needs_human'):
                raise ValueError('活动或成功的发布任务不能带重试后继')
            current=child

    async def channel_bound(self, channel_id: str) -> bool:
        """频道是否已绑定发布目标(scheduler_channel_targets.targets 非空)。
        监控自动建任务时据此定格发布意图:未绑=translate-only(不带 publish_to_platform)。"""
        cid = str(channel_id or '').strip()
        if not cid:
            return False
        rows = await self.records.targets(channel_id=cid, limit=1)
        targets = ChannelTargets.model_validate(rows[0]['data']).targets if rows else []
        return any((str((t or {}).get('connection_id', '')).strip() for t in targets))

    async def _resolve_targets(self, job: dict[str, Any]) -> list[dict[str, str]]:
        """解析发布目标,返回去重后的边列表 [{platform, account_ref, provider, name,
        visibility, declaration}]。两个来源:任务级 publish_targets(裸 id=默认设置)、
        频道绑定(边对象=带 per-edge 设置)。"""
        pp = job.get('pipeline_params') or {}
        edges: list[dict] = [n for x in pp.get('publish_targets') or [] if (n := _norm_target(x))['connection_id']]
        if not edges and job.get('channel_id'):
            cid = str(job['channel_id'])
            rows = await self.records.targets(channel_id=cid, limit=1)
            edges = ChannelTargets.model_validate(rows[0]['data']).targets if rows else []
            edges = [e for e in edges if e.get('connection_id')]
            if not edges:
                raise PublishFailedError(f'频道未绑定发布目标 channel_id={cid}(频道监控页可绑定)')
        if not edges:
            raise PublishFailedError('发布目标缺失:未提供 publish_targets(禁静默回退)')
        out: list[dict[str, str]] = []
        seen_platforms: set[str] = set()
        accounts=(await self.sdk.request('publishers.accounts','Ephemeral',data={}))['data']
        for e in edges:
            ref = e['connection_id']
            platform, account_ref, account_key, name = await self._resolve_connection(ref,accounts)
            if platform in seen_platforms:
                self.sdk.logger.warn(('同任务命中同平台多个发布目标,跳过重复 job=%s platform=%s ref=%s' % (job['job_id'][:8], platform, ref)), layer='SCHEDULER', component='Publish')
                continue
            seen_platforms.add(platform)
            out.append({'platform': platform, 'account_ref': account_ref, 'account_key': account_key, 'name': name, 'visibility': e['visibility'], 'declaration': e['declaration']})
        return out

    async def targets_snapshot(self, job: dict[str, Any]) -> dict[str, dict[str, str]]:
        """建任务时的目标快照:按当下配置解析,定格为逐目标账本占位(pending)。

        快照只定格"预期发到哪"供展示;出闸仍现读现解析(绑定改动对已建未发
        任务即时生效),实发结果按平台覆盖本快照。解析失败向上抛,调用方决定
        是否阻塞(建任务时不阻塞——出闸处才是显式失败点)。"""
        resolved = await self._resolve_targets(job)
        return {t['platform']: {'status': 'pending', 'account': t['account_ref'], 'account_key':t['account_key'], 'account_name': t['name'], 'detail': ''} for t in resolved}

    @staticmethod
    def _abs(p: str) -> str:
        return str(Path(p).resolve()) if p else ''

    def _subtitle_tracks(self, outputs: dict[str, Any], *, target_key: str, source_key: str) -> list[list[str]]:
        """字幕轨 [[path, raw_lang], ...](引擎侧 normalize 语言码);缺文件跳过。
        raw_lang 用管线产物的 target_lang/source_lang,引擎照旧归一(旧语义不变)。"""
        target_lang = str(outputs.get('target_lang') or '').strip()
        source_lang = str(outputs.get('source_lang') or '').strip()
        tracks: list[list[str]] = []
        for key, lang in ((target_key, target_lang), (source_key, source_lang)):
            p = str(outputs.get(key) or '').strip()
            if p and Path(p).exists():
                tracks.append([self._abs(p), lang])
        return tracks

    def build_content_packet(self, *, outputs: dict[str, Any], source_url: str, is_portrait: bool) -> dict[str, Any]:
        """管线产物 → 平台无差别的内容全集(不含 platform 路由章)。"""
        title = str(outputs.get('generated_title') or '').strip() or '未命名'
        short = str(outputs.get('generated_short_title') or '').strip() or title
        covers = {'16:9': self._abs(str(outputs.get('cover_image') or '')), '4:3': self._abs(str(outputs.get('cover_image_4_3') or '')), '1:1': self._abs(str(outputs.get('cover_image_1_1') or '')), '3:4': self._abs(str(outputs.get('cover_image_3_4') or ''))}
        parts = [{'title': '主视频', 'path': self._abs(str(outputs.get('final_video') or ''))}]
        orig_video = self._abs(str(outputs.get('orig_video') or ''))
        if orig_video:
            parts.append({'title': '原版', 'path': orig_video})
        description = str(outputs.get('generated_description') or '')
        yt_id = _extract_youtube_video_id(source_url)
        if yt_id and f'原视频ID：{yt_id}' not in description:
            description = (description + f'\n\n原视频ID：{yt_id}').strip()
        return {'titles': {'short': short, 'long': title}, 'description': description, 'tags': [str(t) for t in outputs.get('generated_tags') or []], 'cover': {k: v for k, v in covers.items() if v}, 'is_portrait': is_portrait, 'parts': parts, 'chapters': list(outputs.get('generated_chapters') or []), 'subtitles': self._subtitle_tracks(outputs, target_key='target_subtitle', source_key='source_subtitle'), 'p2_subtitles': self._subtitle_tracks(outputs, target_key='orig_target_subtitle', source_key='orig_source_subtitle'), 'source_url': source_url, 'subcollection': str(outputs.get('series') or ''), 'requested_at': int(time.time() * 1000)}

    def build_packet(self, *, platform_type: str, account_ref: str, outputs: dict[str, Any], source_url: str, is_portrait: bool, visibility: str='', declaration: str='') -> dict[str, Any]:
        """内容全集 + 平台路由章 + 该目标边的发布设置(visibility/declaration)。内容对所有
        平台一致;路由章 platform_type 定位账号;发布设置来自 (频道×账号) 边,是发布参数而非
        内容裁剪(分区 tid 由引擎经 B站 predict 自决,不进包)。"""
        content = self.build_content_packet(outputs=outputs, source_url=source_url, is_portrait=is_portrait)
        packet = {'platform': {'type': platform_type, 'connection_id': account_ref}, **content}
        if visibility:
            packet['visibility'] = visibility
        if declaration:
            packet['declaration'] = declaration
        return packet

    async def _object_path(self, ref: dict[str, Any], field: str) -> str:
        """按逻辑路径解析 C4 文件对象；不可用即发布失败，不回落猜测路径。"""
        virtual_path = str((ref or {}).get('virtual_path') or '')
        if not virtual_path:
            raise PublishFailedError(f'C4 对象缺失: {field}')
        data = await self.sdk.get_object(virtual_path, (ref or {}).get('owner'))
        path = str((data or {}).get('physical_path') or '')
        if not path or not Path(path).is_file():
            raise PublishFailedError(f'C4 对象不可用: {field} {virtual_path}')
        return path

    async def _summary_outputs(self, job: dict[str, Any]) -> dict[str, Any]:
        """摘要直接存在内核数据库(pipelines_job_summaries)；老任务回落对象/文件。"""
        job_id = str(job['job_id'])
        try:
            result = await self.sdk.storage_query(
                domain='pipelines', category='pipelines_job_summaries',
                filter={'job_id': job_id}, limit=1)
            query = result.get('data') if isinstance(result, dict) and 'data' in result else result
            rows = (query or {}).get('items') or []
            if rows:
                outputs = (rows[0].get('data') or {}).get('outputs')
                if isinstance(outputs, dict):
                    return outputs
        except Exception:  # noqa: BLE001 - 查库失败继续走旧回落
            pass
        output = job.get('output') or {}
        ref = (output.get('summary') or {})
        if ref.get('virtual_path'):
            path = await self._object_path(ref, 'summary')
            return json.loads(Path(path).read_text(encoding='utf-8')).get('outputs') or {}
        summary_path = _jobs_dir() / job_id / 'pipeline_summary.json'
        if not summary_path.is_file():
            raise PublishFailedError(f'pipeline_summary.json 不存在: {summary_path}')
        return json.loads(summary_path.read_text(encoding='utf-8')).get('outputs') or {}

    async def prepare_publications(self, job: dict[str, Any]) -> list[dict]:
        """完整内容包保持原样；返回逐平台派发计划，不在此裁剪平台不消费的字段。"""
        if not (job.get('pipeline_params') or {}).get('publish_to_platform'):
            return []
        outputs = await self._summary_outputs(job)
        for field, ref in ((job.get('output') or {}).get('objects') or {}).items():
            if isinstance(ref, dict) and ref.get('virtual_path'):
                outputs[field] = await self._object_path(ref, field)
        video=str(outputs.get('final_video') or '')
        if not video or not Path(video).is_file():
            raise PublishFailedError(f"未找到可发布视频: {video or '(空)'}")
        metadata=(await self.sdk.request('engines.FfmpegTool','Durable',data={'path':video}))['data']
        targets=await self._resolve_targets(job)
        content=self.build_content_packet(outputs=outputs,source_url=str(job.get('video_url') or ''),
                                          is_portrait=metadata['height']>metadata['width']>0)
        collection=(job.get('pipeline_params') or {}).get('collection')
        if collection:content['collection']=str(collection)
        return [{**target,'packet':{'platform':{'type':target['platform'],'connection_id':target['account_key']},
                'visibility':target['visibility'],'declaration':target['declaration'],**content}}
                for target in targets]

    async def submit_publication(self, job_id, target):
        """受理不等于发布成功；返回 TaskView 并严格检查目标身份。"""
        task=(await self.sdk.request('publishers.publish','Durable',
                data={'job_id':job_id,'packet':target['packet']}))['data']
        return validate_task(task,job_id=job_id,platform=target['platform'],account_key=target['account_key'])

    def __init__(self, sdk):
        self.sdk = sdk
        self.records = SchedulerRecords(sdk)
