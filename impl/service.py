"""scheduler 域服务 —— 任务队列/状态机/worker(旧 manager.PipelineManager 的移植)。

语义逐条对齐旧实现(business logic 不变):
  · create_job → **idle**(空闲待启,不自动跑;避免重启对账误当排队任务拉起);
    仅声明了 dedup_by_video_url 的管线按 video_url 幂等去重(旧规:仅视频管线)
  · start_job → 置 queued + 入内存队列;重复入队 409 语义(此处抛 ValueError)
  · 单 worker 串行;worker 取到后**只跑仍是 queued 的任务**(取消/退出队列/删除
    的过期队列项一律跳过——兜住 asyncio 队列无法中段删除的残留元组)
  · 重启对账:遗留 running → failed(提示重新启动);遗留 queued → 按 created_at
    升序自动归队;每进程各一次
  · 状态写点:running 写 started_at,终态写 ended_at;运行前重置发布态为 pending
  · 协作式取消:queued 直接 cancelled;running 置探针由 runner 检查

新系统增量(不改业务,只加广播):
  · 状态流转同时发布 scheduler/job/status_changed(持久);进度发 job/progress(遥测)
  · 分发查任务类型注册表(registry)——管线可插拔的落点
"""
from __future__ import annotations
import asyncio
import os
import json
import math
import time
import uuid
from weakref import WeakValueDictionary
from urllib.parse import urlsplit
from typing import Any, Optional
from ..schema import ChannelTargets, _norm_target
from ..records import SchedulerRecords
from ..publish_state import validate_task, merge_task, aggregate, TERMINAL_TASK_STATES, ADMISSION_REJECTIONS, RetryLinkPending
_TABLE = 'scheduler_jobs'
_TARGETS_TABLE = 'scheduler_channel_targets'
_JSON_COLS = ('publish_payload', 'pipeline_params', 'post_submit_pending', 'checkpoint_cleanup_pending')

class JobStatus:
    IDLE = 'idle'
    QUEUED = 'queued'
    RUNNING = 'running'
    SUCCEEDED = 'succeeded'
    FAILED = 'failed'
    CANCELLED = 'cancelled'
_TERMINAL = (JobStatus.SUCCEEDED, JobStatus.FAILED, JobStatus.CANCELLED)

class JobSchedulerService:
    """任务的一生:建立(idle)→ 启动(queued)→ worker(running)→ 终态。"""

    @staticmethod
    def _decode(row: dict[str, Any]) -> dict[str, Any]:
        out = dict(row)
        for col in _JSON_COLS:
            raw = out.get(col)
            out[col] = json.loads(raw) if isinstance(raw, str) and raw else raw or None
        return out

    async def get_job(self, job_id: str) -> dict[str, Any] | None:
        rows = await self.records.jobs(job_id=job_id, limit=1)
        return self._decode(rows[0]) if rows else None

    async def find_by_video_url(self, video_url: str) -> dict[str, Any] | None:
        rows = await self.records.jobs(video_url=video_url, order_by='created_at DESC', limit=1)
        return self._decode(rows[0]) if rows else None

    async def _set_status(self, job_id: str, status: str, error_msg: str | None, task_type: str='', *, details=None) -> None:
        cols: dict[str, Any] = {'status': status, 'error_msg': error_msg or ''}
        now = time.time()
        if status == JobStatus.RUNNING:
            cols['ended_at'] = None
            row = await self.get_job(job_id)
            if row and (not row.get('started_at')):
                cols['started_at'] = now
        if status in _TERMINAL:
            cols['ended_at'] = now
        cols.update(details or {})
        await self._update(job_id, **cols)
        await self._notify('scheduler/job/status_changed', {'job_id': job_id, 'status': status, 'task_type': task_type})

    async def _report_progress(self, job_id: str, percent: float, message: str) -> None:
        await self._update(job_id, progress=percent, progress_message=message[:128])
        await self._notify('scheduler/job/progress', {'job_id': job_id, 'stage': message[:64], 'percent': percent})

    @staticmethod
    def _source_metadata(title, thumbnail, source_duration_sec):
        """源信息仅供任务展示，不替代来源探测或成片产出指标。"""
        result={}
        for key,value,maximum in (('title',title,1000),('thumbnail',thumbnail,4096)):
            if value is None:continue
            if not isinstance(value,str):raise ValueError(f'{key} 必须是字符串或 null')
            value=value.strip()
            if len(value)>maximum:raise ValueError(f'{key} 长度不能超过 {maximum}')
            if key=='thumbnail' and value:
                try:
                    parsed=urlsplit(value)
                    valid=parsed.scheme in ('http','https') and bool(parsed.hostname)
                except ValueError:
                    valid=False
                if not valid:raise ValueError('thumbnail 必须是有效的 HTTP/HTTPS 图片 URL')
            result[key]=value
        if source_duration_sec is not None:
            if isinstance(source_duration_sec,bool) or not isinstance(source_duration_sec,(int,float)):
                raise ValueError('source_duration_sec 必须是非负有限秒数或 null')
            try:valid=math.isfinite(source_duration_sec) and source_duration_sec>=0
            except OverflowError:valid=False
            if not valid:raise ValueError('source_duration_sec 必须是非负有限秒数或 null')
            result['source_duration_sec']=float(source_duration_sec)
        return result

    async def create_job(self, *, video_url: str='', source_file: dict[str, str] | None=None,
                         target_lang: str='zh', priority: int=5,
                         pipeline_params: dict | None=None, task_type: str='video_translate',
                         title: str | None=None, thumbnail: str | None=None,
                         source_duration_sec: float | None=None) -> dict[str, Any]:
        if self.pipeline_registry_stale:raise RuntimeError('管线声明缓存已过期，暂不能建立任务')
        if task_type not in self.pipeline_specs:raise ValueError(f'管线处理器不可用: {task_type}')
        entry = self.pipeline_specs[task_type]
        vu = video_url.strip()
        if not vu and source_file is None:raise ValueError('视频源不能为空')
        source_metadata=self._source_metadata(title,thumbnail,source_duration_sec)
        if vu and entry.get('dedup_by_video_url', False):
            existing = await self.find_by_video_url(vu)
            if existing is not None:
                # Explicitly supplied source facts can fill missing display fields,
                # while job identity, parameters and execution state remain intact.
                missing={key:value for key,value in source_metadata.items()
                         if existing.get(key) in (None,'') and value not in (None,'')}
                if missing:
                    await self._update(existing['job_id'],**missing)
                    await self._notify('scheduler/job/source_metadata_changed', {'job_id':existing['job_id'], **missing})
                return {'job_id': existing['job_id'], 'status': existing['status'], 'deduped': True}
        params = dict(pipeline_params or {})
        params=(await self.sdk.request('pipelines.validate','Ephemeral',data={'pipeline':task_type,'params':params}))['data']['params']
        channel_id = str(params.pop('channel_id', '') or '').strip()
        if channel_id and (not params.get('collection')):
            crows = await self.records.channels(channel_id=channel_id, limit=1)
            if crows:
                coll = str(crows[0].get('collection_name') or '').strip() or str(crows[0].get('channel_name') or '').strip()
                if coll:
                    params['collection'] = coll
        job_id = str(uuid.uuid4())
        now = time.time()
        publish_payload = ''
        if params.get('publish_to_platform') and self._publish is not None:
            try:
                snap = await self._publish.targets_snapshot({'job_id': job_id, 'pipeline_params': params, 'channel_id': channel_id})
                publish_payload = {'targets': snap}
            except Exception as exc:
                self.sdk.logger.info(('发布目标暂未定格(建任务不阻塞,出闸时现读现解析)job=%s:%s' % (job_id[:8], exc)), layer='SCHEDULER', component='Scheduler')
        source: dict[str, Any] = {'video_url': vu}
        if source_file is not None:
            source['source_file'] = source_file
        await self.records.create_job({'job_id': job_id, **source, 'task_type': task_type, 'target_lang': target_lang.strip(), 'status': JobStatus.IDLE, 'priority': priority, 'pipeline_params': params or None, 'channel_id': channel_id, 'publish_payload': publish_payload, 'created_at': now, 'updated_at': now, **source_metadata})
        await self._notify('scheduler/job/created', {'job_id':job_id, 'status':JobStatus.IDLE, 'task_type':task_type})
        self.sdk.logger.info(('任务已建立 job=%s type=%s url=%s(idle,待启动)' % (job_id[:8], task_type, vu[:60])), layer='SCHEDULER', component='Scheduler')
        return {'job_id': job_id, 'status': JobStatus.IDLE, 'deduped': False}

    async def update_source_metadata(self, *, job_id, video_url, title=None, thumbnail=None,
                                     source_duration_sec=None):
        """仅补录明确匹配来源的展示字段，不创建、排队或执行任务。"""
        if not isinstance(job_id,str) or not job_id.strip():raise ValueError('job_id 必须是非空字符串')
        if not isinstance(video_url,str) or not video_url.strip():raise ValueError('video_url 必须是非空字符串')
        values=self._source_metadata(title,thumbnail,source_duration_sec)
        if not values:raise ValueError('至少提供一个非 null 的来源展示字段')
        row=await self.get_job(job_id)
        if row is None:raise ValueError('任务不存在')
        if row['video_url']!=video_url.strip():raise ValueError('来源 URL 已变化或与任务不符，拒绝写入探测结果')
        await self._update(job_id,**values)
        current=await self.get_job(job_id)
        if current is None:raise ValueError('任务已删除')
        result={key:current.get(key) for key in ('job_id','video_url','title','thumbnail','source_duration_sec')}
        await self._notify('scheduler/job/source_metadata_changed',result)
        return result

    async def start_job(self, job_id: str) -> dict[str, Any]:
        if self.pipeline_registry_stale:raise RuntimeError('管线声明缓存已过期，暂不能启动任务')
        await self._reconcile_stale_running_once()
        await self._reconcile_orphaned_queued_once(exclude_job_id=job_id)
        row = await self.get_job(job_id)
        if row is None:
            raise ValueError(f'任务不存在: {job_id}')
        if row['status'] == JobStatus.RUNNING:
            raise ValueError('任务正在执行中')
        async with self._lock:
            if job_id in self._pending:
                raise ValueError('任务已在队列中')
            self._pending.add(job_id)
            position = len(self._pending)
        await self._set_status(job_id, JobStatus.QUEUED, None, row['task_type'])
        await self._queue.put(job_id)
        return {'ok': True, 'job_id': job_id, 'queue_position': position, 'active_job_id': self._active_job_id}

    async def cancel_job(self, job_id: str) -> dict[str, Any]:
        """queued → 直接 cancelled(worker 跳过);running → 发 cancel_signal 让 pipelines 协作取消。"""
        row = await self.get_job(job_id)
        if row is None:
            raise ValueError(f'任务不存在: {job_id}')
        if row['status'] in (JobStatus.IDLE, JobStatus.QUEUED):
            async with self._lock:
                self._pending.discard(job_id)
            await self._set_status(job_id, JobStatus.CANCELLED, None, row['task_type'])
            return {'ok': True, 'status': JobStatus.CANCELLED}
        if row['status'] == JobStatus.RUNNING:
            await self._notify('scheduler/job/cancel_signal', {'job_id': job_id})
        return {'ok': True, 'status': row['status'], 'cancel_requested': True}

    async def delete_job(self, job_id: str) -> dict[str, Any]:
        """删除任务行(从列表移除)。running 拒绝(协作取消是异步的,直接删会留下
        跑飞的 runner 写回已不存在的行);终态/queued/idle 均可删。queued 顺带出队。"""
        row = await self.get_job(job_id)
        if row is None:
            raise ValueError(f'任务不存在: {job_id}')
        if row['status'] == JobStatus.RUNNING:
            raise ValueError(f'运行中任务不可直接删除(请先取消): {job_id}')
        if row['status'] == JobStatus.QUEUED:
            async with self._lock:
                self._pending.discard(job_id)
        await self.records.delete_job(row['id'])
        await self._notify('scheduler/job/deleted', {'job_id': job_id, 'task_type': row['task_type']})
        return {'ok': True, 'deleted': job_id}

    async def _reconcile_stale_running_once(self) -> None:
        if self._running_reconciled:
            return
        self._running_reconciled = True
        rows = await self.records.jobs(status=JobStatus.RUNNING)
        for r in rows:
            await self._set_status(r['job_id'], JobStatus.FAILED, '服务重载恢复:检测到遗留 running 状态,已自动标记失败,请重新启动任务', r['task_type'])
        if rows:
            self.sdk.logger.warn(('检测到遗留 running 任务,已自动恢复为 failed count=%d' % (len(rows))), layer='SCHEDULER', component='Scheduler')

    async def _reconcile_orphaned_queued_once(self, exclude_job_id: str | None=None) -> None:
        if self._queued_reconciled:
            return
        self._queued_reconciled = True
        rows = await self.records.jobs(status=JobStatus.QUEUED, order_by='created_at ASC')
        requeued = []
        for r in rows:
            jid = r['job_id']
            if jid == exclude_job_id or jid == self._active_job_id:
                continue
            async with self._lock:
                if jid in self._pending:
                    continue
                self._pending.add(jid)
            await self._queue.put(jid)
            requeued.append(jid)
        if requeued:
            self.sdk.logger.warn(('检测到重载遗留 queued 任务,已自动归队 count=%d' % (len(requeued))), layer='SCHEDULER', component='Scheduler')

    def _publish_lock(self, job_id):
        lock=self._publish_locks.get(job_id)
        if lock is None:
            lock=asyncio.Lock()
            self._publish_locks[job_id]=lock
        return lock

    async def _save_publish_targets(self, job_id, targets):
        row=await self.get_job(job_id)
        if row is None:return
        state=aggregate(targets)
        errors='; '.join(f"{platform}: {entry.get('detail') or entry['status']}"
                        for platform,entry in targets.items()
                        if entry['status'] in ('failed','cancelled','interrupted','needs_human'))
        finished=[entry.get('finished_at') for entry in targets.values() if entry.get('finished_at')]
        # Public TaskView and scheduler job timestamps are both Unix seconds.
        published_at=(max(finished) if finished else time.time()) if state=='published' else None
        await self._update(job_id,publish_payload={**(row.get('publish_payload') or {}),'targets':targets},
                           publish_status=state,publish_error=errors[:2000],published_at=published_at)
        await self._publish_state_telemetry(job_id,state,'',errors)

    @staticmethod
    def _task_target(previous, task, job_id, platform):
        validate_task(task,job_id=job_id,platform=platform,account_key=previous.get('account_key'))
        account=previous.get('account')
        if account and account not in (task['account_key'],task['account_key'].split(':',1)[-1]):
            raise ValueError('发布任务账号与目标快照不符')
        return merge_task(previous,task)

    async def _callback_publish_chain(self, entry, task_id, job_id, platform):
        """短暂链写入竞态只做有界重查；无合法链的新身份不接纳。"""
        anchor=entry.get('task_id') or task_id
        for attempt in range(3):
            try:
                chain=await self._publish.task_chain(anchor,job_id=job_id,platform=platform,
                                                     account_key=entry.get('account_key'))
                if any(task['task_id']==task_id for task in chain):return chain
                rows=await self._publish.tasks(task_id)
                if len(rows)!=1:raise ValueError('发布回流任务不存在')
                incoming=validate_task(rows[0],job_id=job_id,platform=platform,
                                       account_key=chain[0]['account_key'])
                parent=next((task for task in chain if task['task_id']==incoming.get('retry_of')),None)
                if parent is not None:
                    if not parent.get('retry_task_id'):
                        raise RetryLinkPending('新任务已可见，等待原任务重试指针持久化')
                    raise ValueError('发布重试链出现不一致的后继分支')
                return None
            except RetryLinkPending:
                if attempt==2:raise
                # This is a bounded per-notification race check, not a health loop.
                await asyncio.sleep(0.1)

    async def on_publish_retry_linked(self, env: Any) -> None:
        """确认发布域显式重试链并跟踪后继，不创建任务或自动重试。"""
        job_id=env['job_id'];platform=env['platform'];task_id=env.get('task_id')
        parent_id=env.get('retry_of')
        if not isinstance(task_id,str) or not task_id or not isinstance(parent_id,str) or not parent_id:
            raise ValueError('重试链接通知必须含新 task_id 和 retry_of')
        async with self._publish_lock(job_id):
            row=await self.get_job(job_id)
            if row is None or row.get('publish_status')=='discarded':return
            targets=dict((row.get('publish_payload') or {}).get('targets') or {})
            entry=targets.get(platform,{})
            # Start from the predecessor when no acceptance was saved locally.
            anchor={**entry,'task_id':entry.get('task_id') or parent_id}
            chain=await self._callback_publish_chain(anchor,task_id,job_id,platform)
            if chain is None:
                # A duplicate notification for an ancestor must not move an
                # already-confirmed descendant backwards.
                prior=await self._publish.task_chain(task_id,job_id=job_id,platform=platform,
                                                      account_key=entry.get('account_key'))
                if not any(task['task_id']==entry.get('task_id') for task in prior):
                    raise ValueError('重试任务不属于当前发布任务的合法后继链')
                chain=prior
            notified=next((task for task in chain if task['task_id']==task_id),None)
            if notified is None or notified.get('retry_of')!=parent_id:
                raise ValueError('重试通知 retry_of 与公开任务记录不符')
            targets[platform]=self._task_target(entry,chain[-1],job_id,platform)
            await self._save_publish_targets(job_id,targets)

    async def _refresh_publish_targets(self, job_id, *, discover=False, snapshot=None):
        """调用方持有本 job 发布锁；优先按持久 task_id 查询，不猜测列表外任务。"""
        row=await self.get_job(job_id)
        if row is None or row.get('publish_status')=='discarded':return
        targets=dict((row.get('publish_payload') or {}).get('targets') or {})
        for platform,entry in list(targets.items()):
            if not entry.get('task_id'):continue
            chain=await self._publish.task_chain(entry['task_id'],job_id=job_id,platform=platform,
                                                 account_key=entry.get('account_key'))
            targets[platform]=self._task_target(entry,chain[-1],job_id,platform)
        if discover:
            tasks=await self._publish.tasks() if snapshot is None else snapshot
            grouped={}
            for task in tasks:
                if task['job_id']==job_id:
                    grouped.setdefault(task['platform'],[]).append(task)
            for platform,items in grouped.items():
                entry=targets.get(platform,{})
                if entry.get('task_id'):continue
                if entry.get('account_key'):
                    items=[task for task in items if task['account_key']==entry['account_key']]
                if entry.get('dispatch_state')=='requesting':
                    items=[task for task in items if task['task_id']!=entry.get('previous_task_id')]
                if items:
                    task=max(items,key=lambda item:(item.get('created_at') or 0,item['task_id']))
                    chain=await self._publish.task_chain(task['task_id'],job_id=job_id,platform=platform,
                                                         account_key=entry.get('account_key'))
                    targets[platform]=self._task_target(entry,chain[-1],job_id,platform)
        if targets:await self._save_publish_targets(job_id,targets)

    async def _reconcile_pending_publishes_once(self) -> None:
        """通过公开 TaskView 对账；查询失败保留原记录，不影响管线 worker 上岗。"""
        if self._pub_reconciled or self._publish is None:return
        rows=[self._decode(row) for row in await self.records.jobs()
              if row.get('status')==JobStatus.SUCCEEDED and row.get('publish_status')!='discarded']
        discovery=None
        complete=True
        for row in rows:
            if not (row.get('pipeline_params') or {}).get('publish_to_platform'):continue
            try:
                async with self._publish_lock(row['job_id']):
                    entries=(row.get('publish_payload') or {}).get('targets') or {}
                    missing=not entries or any(not entry.get('task_id') for entry in entries.values())
                    if missing and discovery is None:discovery=await self._publish.tasks()
                    await self._refresh_publish_targets(row['job_id'],discover=missing,snapshot=discovery)
            except Exception as error:
                complete=False
                self.sdk.logger.warn(('发布态对账未完成，保留原记录 job=%s err=%s' % (row['job_id'][:8], error)), layer='SCHEDULER', component='Scheduler')
        self._pub_reconciled=complete

    async def run_worker(self) -> None:
        """组装点 create_task 启动;启动即做一次重启对账。"""
        await self._reconcile_stale_running_once()
        await self._reconcile_orphaned_queued_once()
        await self._reconcile_pending_publishes_once()
        self.sdk.logger.info(('scheduler worker 上岗(已注册管线:%s)' % (','.join(sorted(self.pipeline_specs)) or '无')), layer='SCHEDULER', component='Scheduler')
        while True:
            job_id = await self._queue.get()
            while self.pipeline_registry_stale:
                await asyncio.sleep(1)
            async with self._lock:
                self._pending.discard(job_id)
            try:
                await self._run_one(job_id)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.sdk.logger.error(('worker 执行异常 job=%s err=%s' % (job_id[:8], exc)), layer='SCHEDULER', component='Scheduler')

    async def on_job_finished(self, env: Any) -> None:
        """消费管线业务终态结果；幂等落库，成功后确认检查点清理并触发发布。"""
        p = env
        job_id = p['job_id']
        row = await self.get_job(job_id)
        if row is None:
            return
        task_type = row.get('task_type') or ''
        if row['status'] in _TERMINAL:
            if row['status'] == JobStatus.SUCCEEDED:
                await self._cleanup_checkpoint(job_id)
            return
        if p.get('attempt', 1) != (row.get('pipeline_params') or {}).get('attempt', 1):
            return
        if p['outcome'] == 'succeeded':
            execution_id = p.get('execution_id')
            if not isinstance(execution_id, str) or not execution_id:
                raise ValueError('成功管线结果缺少执行身份，不能确认检查点清理')
            details = {'execution_id': execution_id, 'checkpoint_cleanup_pending': {
                'job_id': job_id, 'reason': 'succeeded',
                'attempt': p.get('attempt', 1), 'execution_id': execution_id}}
            if isinstance(p['result'], dict) and p['result'].get('video_duration_sec'):
                details['video_duration_sec'] = float(p['result']['video_duration_sec'])
            # Status and cleanup intent commit in the same StorageUpdate.
            await self._set_status(job_id, JobStatus.SUCCEEDED, None, task_type, details=details)
            if self._publish is not None:
                asyncio.create_task(self._publish_after_success(job_id), name=f'publish-{job_id[:8]}')
            await self._cleanup_checkpoint(job_id)
        elif p['outcome'] == 'cancelled':
            await self._set_status(job_id, JobStatus.CANCELLED, None, task_type)
            self.sdk.logger.info(('任务已取消 job=%s' % (job_id[:8])), layer='SCHEDULER', component='Scheduler')
        else:
            await self._set_status(job_id, JobStatus.FAILED, (p['error'] or '')[:2000], task_type)
            self.sdk.logger.error(('任务失败 job=%s err=%s' % (job_id[:8], p['error'])), layer='SCHEDULER', component='Scheduler')

    async def on_job_progress(self, env: Any) -> None:
        """执行进度回流(pipelines→scheduler):落 jobs.progress 并通知界面。"""
        p = env
        await self._report_progress(p['job_id'], float(p['percent']), p['message'] or '')

    async def _cleanup_checkpoint(self, job_id):
        row = await self.get_job(job_id)
        if not row or row['status'] != JobStatus.SUCCEEDED or not row.get('checkpoint_cleanup_pending'):
            return False
        pending = row['checkpoint_cleanup_pending']
        try:
            await self.sdk.request('pipelines.cleanup', 'Durable', data=pending, timeout=30)
            current = await self.get_job(job_id)
            if current and current.get('checkpoint_cleanup_pending') == pending:
                await self._update(job_id, checkpoint_cleanup_pending=None)
            return True
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self.sdk.logger.warn(('任务成功状态已保存，检查点清理待重试 job=%s err=%s' % (job_id[:8], exc)), layer='SCHEDULER', component='CheckpointCleanup')
            return False

    async def checkpoint_cleanup_loop(self):
        while True:
            try:
                for row in await self.records.jobs(status=JobStatus.SUCCEEDED):
                    if row.get('checkpoint_cleanup_pending'):
                        await self._cleanup_checkpoint(row['job_id'])
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.sdk.logger.warn(('检查点清理对账失败，保留待清理状态 err=%s' % (exc)), layer='SCHEDULER', component='CheckpointCleanup')
            await asyncio.sleep(30)

    async def _publish_state_telemetry(self, job_id: str, state: str, platform: str, detail: str) -> None:
        """发布态遥测(EPHEMERAL):契约在 header 声明多时却无发布者(孤儿契约,
        前端监听空转)——发布态每次变化在此发声;持久事实仍在 jobs 行 publish_* 列。"""
        if self.sdk is None:
            return
        await self._notify('scheduler/job/publish_state', {'job_id': job_id, 'state': state, 'platform': platform, 'detail': detail[:200]})

    async def _publish_after_success(self, job_id: str) -> None:
        # Publish accepts a short TaskView RPC, not the browser execution. Holding
        # this job lock serializes acceptance with callbacks without locking other jobs.
        async with self._publish_lock(job_id):
            row=await self.get_job(job_id)
            if row is None:return
            try:
                if row['status']!=JobStatus.SUCCEEDED:raise ValueError('管线未成功，不能发布')
                if row.get('publish_status')=='discarded':raise ValueError('发布已放弃，不能常规重试')
                entries=(row.get('publish_payload') or {}).get('targets') or {}
                discover=not entries or any(not entry.get('task_id') for entry in entries.values())
                await self._refresh_publish_targets(job_id,discover=discover)
                row=await self.get_job(job_id)
                if row is None:return
                if row.get('publish_status')=='needs_human':
                    raise ValueError('发布结果待人工核验，不能常规重试；请由发布域核验显式重试资格')
                if row.get('publish_status')=='published':return
                plans=await self._publish.prepare_publications(row)
                targets=dict((row.get('publish_payload') or {}).get('targets') or {})
                # Persist all intended targets before dispatching the first one;
                # a fast first success must not mark a multi-target job complete.
                for plan in plans:
                    if plan['platform'] not in targets:
                        targets[plan['platform']]={'account':plan['account_ref'],'account_key':plan['account_key'],
                            'account_name':plan['name'],'status':'pending','detail':''}
                if targets:await self._save_publish_targets(job_id,targets)
                for plan in plans:
                    platform=plan['platform']
                    previous=targets.get(platform,{})
                    if previous.get('status') in ('published','pending','publishing') and previous.get('task_id'):
                        continue
                    if previous.get('status')=='needs_human':
                        raise ValueError('发布目标待人工核验，不能重试')
                    targets[platform]={**previous,'account':plan['account_ref'],'account_key':plan['account_key'],
                                       'account_name':plan['name'],'status':'pending','detail':'',
                                       'task_id':None,'task_status':None,'task_updated_at':None,
                                       'previous_task_id':previous.get('task_id'),
                                       'dispatch_state':'requesting'}
                    await self._save_publish_targets(job_id,targets)
                    try:
                        task=await self._publish.submit_publication(job_id,plan)
                    except asyncio.CancelledError:
                        # A cancelled acceptance wait does not prove the publisher
                        # did not persist the task. Never invite an automatic replay.
                        targets[platform]={**targets[platform],'status':'needs_human',
                                           'detail':'发布受理等待被取消，需核对发布域任务结果'}
                        await self._save_publish_targets(job_id,targets)
                        raise
                    except Exception as error:
                        details=getattr(error,'data',None)
                        details=details if isinstance(details,dict) else {}
                        reason=details.get('message') or str(error)
                        # These explicit pre-admission rejections have no new
                        # publication side effect; they remain retryable failures.
                        if (getattr(error,'status',None) in ('target_invalid','contract_invalid')
                                or details.get('code') in ADMISSION_REJECTIONS):
                            targets[platform]={**targets[platform],'status':'failed','dispatch_state':'rejected',
                                               'detail':reason}
                            await self._save_publish_targets(job_id,targets)
                            continue
                        # Discover an acceptance whose receipt was lost. A bounded
                        # or failed query cannot prove that no task was accepted.
                        try:
                            candidates=[task for task in await self._publish.tasks()
                                        if task['job_id']==job_id and task['platform']==platform
                                        and task['account_key']==plan['account_key']
                                        and task['task_id']!=previous.get('task_id')]
                            if candidates:
                                task=max(candidates,key=lambda item:(item.get('created_at') or 0,item['task_id']))
                                targets[platform]=self._task_target(targets[platform],task,job_id,platform)
                            else:
                                targets[platform]={**targets[platform],'status':'needs_human',
                                                   'detail':f'发布受理结果未确认: {reason}'}
                        except Exception as query_error:
                            targets[platform]={**targets[platform],'status':'needs_human',
                                               'detail':f'发布受理及对账失败: {reason}; {query_error}'}
                    else:
                        targets[platform]=self._task_target(targets[platform],task,job_id,platform)
                    await self._save_publish_targets(job_id,targets)
            except asyncio.CancelledError:raise
            except Exception as error:
                current=await self.get_job(job_id)
                if current is None or current.get('publish_status')=='discarded':return
                targets=(current.get('publish_payload') or {}).get('targets') or {}
                if targets:
                    for platform,entry in list(targets.items()):
                        if not entry.get('task_id') and entry['status']=='pending':
                            targets[platform]={**entry,'status':'failed','detail':str(error)[:500]}
                    await self._save_publish_targets(job_id,targets)
                else:
                    await self._update(job_id,publish_status='failed',publish_error=str(error)[:2000])
                    await self._publish_state_telemetry(job_id,'failed','',str(error))

    async def on_job_requested(self, env: Any) -> None:
        p = env
        await self._create_and_start(video_url=p['video_url'], target_lang=p['target_lang'], priority=p['priority'], pipeline_params=p['pipeline_params'], task_type=p['task_type'])

    async def on_job_cancel(self, env: Any) -> None:
        """取消命令:任务不存在只告警不进死信(取消一个不存在的东西无需重试)。"""
        try:
            r = await self.cancel_job(env['job_id'])
            self.sdk.logger.info(('取消命令受理 job=%s → %s' % (env['job_id'][:8], r)), layer='SCHEDULER', component='Scheduler')
        except ValueError as exc:
            self.sdk.logger.warn(('取消命令忽略:%s' % (exc)), layer='SCHEDULER', component='Scheduler')

    async def on_job_delete(self, env: Any) -> None:
        """删除命令:running 拒绝(须先取消);其余从库移除。不存在只告警不进死信。"""
        job_id = env['job_id']
        try:
            r = await self.delete_job(job_id)
            self.sdk.logger.info(('删除命令受理 job=%s → %s' % (job_id[:8], r)), layer='SCHEDULER', component='Scheduler')
        except ValueError as exc:
            self.sdk.logger.warn(('删除命令忽略:%s' % (exc)), layer='SCHEDULER', component='Scheduler')

    async def on_schedule_due(self, env: Any) -> None:
        p = env
        await self._create_and_start(video_url=f"digest://{time.strftime('%Y-%m-%d')}",
            task_type=p['task_type'], pipeline_params=dict(p.get('pipeline_params') or {}))

    async def on_monitor_discovered(self, env: Any) -> None:
        p = env
        if not p['auto_job']:
            return
        params: dict[str, Any] = {'channel_id': p['channel_id']}
        params['singing_detect'] = bool(p.get('singing_detect', True))
        params['cover_generate'] = bool(p.get('cover_generate', True))
        if self._publish is not None and await self._publish.channel_bound(p['channel_id']):
            params['publish_to_platform'] = True
        await self._create_and_start(video_url=p['video_url'], task_type=p['task_type'], target_lang=p['target_lang'], pipeline_params=params)

    async def on_job_republish(self, env: Any) -> None:
        """显式重试已有成功管线的发布；待人工核验和活动任务不重新派发。"""
        job_id=str(env['job_id'])
        row=await self.get_job(job_id)
        if row is None:raise ValueError(f'任务不存在: {job_id}')
        if row['status']!=JobStatus.SUCCEEDED:raise ValueError('管线任务未成功，无可重试发布产物')
        if not (row.get('pipeline_params') or {}).get('publish_to_platform'):
            raise ValueError('任务未启用发布')
        if self._publish is None:raise ValueError('发布出闸未接线')
        async with self._publish_lock(job_id):
            # Scheduler-only uncertain dispatches cannot be cleared by a retry.
            if row.get('publish_status')=='discarded':
                raise ValueError('发布已放弃，不能常规重试')
            entries=(row.get('publish_payload') or {}).get('targets') or {}
            missing=not entries or any(not entry.get('task_id') for entry in entries.values())
            await self._refresh_publish_targets(job_id,discover=missing)
            row=await self.get_job(job_id)
            if row is None:raise ValueError('任务已删除')
            if row.get('publish_status')=='needs_human':
                raise ValueError('发布结果待人工核验，请使用发布域安全资格控制的显式重试')
            entries=(row.get('publish_payload') or {}).get('targets') or {}
            if any(entry.get('task_id') and entry['status'] in ('pending','publishing') for entry in entries.values()):
                raise ValueError('已有发布任务正在执行，不重复派发')
            if row.get('publish_status')=='published':return
        asyncio.create_task(self._publish_after_success(job_id),name=f'republish-{job_id[:8]}')

    async def on_publish_discard(self, env: Any) -> None:
        """人工放弃普通失败的发布；不清除待核验状态或其他目标的活动任务。"""
        job_id=str(env['job_id'])
        async with self._publish_lock(job_id):
            row=await self.get_job(job_id)
            if row is None:raise ValueError(f'任务不存在: {job_id}')
            if row.get('publish_status')!='failed':raise ValueError('只有 failed 发布可以放弃')
            await self._update(job_id,publish_status='discarded')
            await self._publish_state_telemetry(job_id,'discarded','','人工放弃')

    async def on_channel_targets_edit(self, env: Any) -> None:
        """频道→发布目标绑定编辑:整行置换,空=解绑(发布时现读,见 publish_service)。

        载荷 targets = 边对象列表 [{connection_id, visibility, declaration}];ChannelTargets 校验器
        归一(补全 visibility/declaration 默认)。"""
        p = env
        raw = p['targets']
        by_id: dict[str, dict] = {}
        for t in raw:
            n = _norm_target(t)
            if n['connection_id']:
                by_id[n['connection_id']] = n
        targets = list(by_id.values())
        rows = await self.records.targets(channel_id=p['channel_id'])
        if not targets:
            for r in rows:
                await self.records.delete_target(r['id'])
            self.sdk.logger.info(('频道发布目标解绑 channel_id=%s' % (p['channel_id'])), layer='SCHEDULER', component='Scheduler')
            return
        rec = ChannelTargets(channel_id=p['channel_id'], targets=targets)
        if rows:
            await self.records.save_target(rows[0]['id'], rec)
            for r in rows[1:]:
                await self.records.delete_target(r['id'])
        else:
            await self.records.save_target(None, rec)
        self.sdk.logger.info(('频道发布目标绑定 channel_id=%s targets=%d' % (p['channel_id'], len(targets))), layer='SCHEDULER', component='Scheduler')

    async def on_publish_finished(self, env: Any) -> None:
        """核对公开 TaskView 身份后投影终态；迟到旧任务不能覆盖新任务。"""
        job_id=env['job_id'];task_id=env.get('task_id');platform=env['platform']
        if not isinstance(task_id,str) or not task_id:raise ValueError('发布回流缺少 task_id')
        status=env.get('task_status')
        if status not in TERMINAL_TASK_STATES:raise ValueError('发布回流必须带明确任务终态')
        if not isinstance(env.get('ok'),bool) or env['ok']!=(status=='succeeded'):
            raise ValueError('发布回流 ok 与 task_status 不一致')
        async with self._publish_lock(job_id):
            row=await self.get_job(job_id)
            if row is None or row.get('publish_status')=='discarded':return
            targets=dict((row.get('publish_payload') or {}).get('targets') or {})
            entry=targets.get(platform,{})
            if entry.get('dispatch_state')=='requesting' and entry.get('previous_task_id')==task_id:
                return
            chain=await self._callback_publish_chain(entry,task_id,job_id,platform)
            if chain is None:
                self.sdk.logger.warn(('忽略无后继关系的旧发布任务回流 job=%s task=%s' % (job_id[:8], task_id)), layer='SCHEDULER', component='Scheduler')
                return
            finished=next(task for task in chain if task['task_id']==task_id)
            if finished['status'] not in TERMINAL_TASK_STATES:raise ValueError('发布任务尚未持久化终态')
            # The notification can belong to an ancestor; project the current
            # descendant, not that ancestor's terminal status.
            targets[platform]=self._task_target(entry,chain[-1],job_id,platform)
            await self._save_publish_targets(job_id,targets)

    async def _create_and_start(self, **kw: Any) -> None:
        async with self._create_lock:
            await self.__create_and_start_locked(**kw)

    async def __create_and_start_locked(self, **kw: Any) -> None:
        created = await self.create_job(**kw)
        if created.get('deduped'):
            if created['status'] in (JobStatus.IDLE, JobStatus.FAILED, JobStatus.CANCELLED):
                self.sdk.logger.info(('命令去重:重启既有任务 job=%s(原状态 %s)' % (created['job_id'][:8], created['status'])), layer='SCHEDULER', component='Scheduler')
                await self.start_job(created['job_id'])
            else:
                self.sdk.logger.info(('命令去重:video_url 已有任务 job=%s status=%s,跳过' % (created['job_id'][:8], created['status'])), layer='SCHEDULER', component='Scheduler')
            return
        await self.start_job(created['job_id'])

    def __init__(self, sdk, pipeline_specs, publish_service):
        self.sdk = sdk
        self.execution_timeout = float(os.environ.get('ATELIER_TASK_TIMEOUT_SECONDS', '86400'))
        self.records = SchedulerRecords(sdk)
        self.pipeline_specs = pipeline_specs
        self.pipeline_registry_stale = True
        self._publish = publish_service
        self._queue = asyncio.Queue()
        self._pending = set()
        self._active_job_id = None
        self._lock = asyncio.Lock()
        self._create_lock = asyncio.Lock()
        self._running_reconciled = False
        self._queued_reconciled = False
        self._pub_reconciled = False
        self._publish_locks = WeakValueDictionary()

    async def _update(self, job_id, **cols):
        row = await self.get_job(job_id)
        if row is None:
            raise ValueError(f'任务不存在: {job_id}')
        await self.records.patch_job(row['id'], {**cols, 'updated_at': time.time()})

    async def _pipelines_active(self) -> bool:
        """Pipelines presence comes from kernel metadata, never from a business probe message."""
        try:
            owner = (await self.sdk.query_runtime(domain='pipelines')).get('domain')
        except Exception:
            return False
        return bool(owner) and owner.get('status') == 'Active'

    async def _notify(self, topic, data):
        if topic == 'scheduler/job/deleted' and await self._pipelines_active():
            await self.sdk.request('pipelines.cleanup', 'Durable', data={**data,'reason':'deleted'})
        daemon_target = {'scheduler/job/deleted':'daemons.job_deleted',
                         'scheduler/job/status_changed':'daemons.job_status'}.get(topic)
        if daemon_target:
            registered = await self.sdk.query_handlers(target=daemon_target)
            if registered['handlers']:
                try:
                    await self.sdk.request(daemon_target, 'Durable', data=data)
                except Exception as exc:
                    self.sdk.logger.error(('任务状态已保存，监控台账回填失败: %s' % (exc)), layer='SCHEDULER', component='Scheduler')
        if topic == 'scheduler/job/cancel_signal':
            if await self._pipelines_active():
                await self.sdk.request('pipelines.cancel', 'Durable', data=data)
            return
        try:
            await self.sdk.request('web.event', 'Ephemeral', data={'type': 'job.changed', 'topic': topic, **data}, timeout=3)
        except Exception as exc:
            self.sdk.logger.warn(('状态已落库，Web 通知失败: %s' % (exc)), layer='SCHEDULER', component='Scheduler')

    async def _cancel_and_drain(self, job_id, message_id):
        await self.sdk.request('pipelines.cancel','Durable',data={'job_id':job_id})
        # Cancellation is cooperative. Do not start another job while a real worker remains.
        await self.sdk.wait_result(message_id,timeout=self.execution_timeout)

    async def _execute_pipeline(self, row):
        job_id=row['job_id']
        attempt=(row.get('pipeline_params') or {}).get('attempt',1)
        message_id=await self.sdk.send(f"pipelines.{row['task_type']}",'Durable',data={
            'job_id':job_id,'attempt':attempt,'row':row,
            'params':dict(row.get('pipeline_params') or {})},timeout=30)
        try:
            try:
                frame=await self.sdk.wait_result(message_id,timeout=self.execution_timeout)
            except BaseException as exc:
                if isinstance(exc,(asyncio.CancelledError,TimeoutError)) or getattr(exc,'status',None)=='timeout':
                    drain=asyncio.create_task(self._cancel_and_drain(job_id,message_id))
                    while not drain.done():
                        try:await asyncio.shield(drain)
                        except asyncio.CancelledError:continue
                    drain.result()
                raise
            result=frame['data']
            if (not isinstance(result,dict) or result.get('job_id')!=job_id
                    or result.get('attempt')!=attempt
                    or result.get('execution_id')!=message_id
                    or result.get('outcome') not in ('succeeded','failed','cancelled')
                    or not isinstance(result.get('result'),dict)
                    or not isinstance(result.get('error'),str)):
                raise ValueError('管线执行结果契约不合法')
            return result
        finally:self.sdk.forget_result(message_id)

    async def _run_one(self, job_id):
        row = await self.get_job(job_id)
        if not row or row['status'] != JobStatus.QUEUED:
            return
        await self._update(job_id, publish_status='pending', publish_error='', published_at=None)
        await self._set_status(job_id, JobStatus.RUNNING, None, row['task_type'])
        self._active_job_id = job_id
        try:
            await self.on_job_finished(await self._execute_pipeline(row))
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            current = await self.get_job(job_id)
            if current and current['status'] == JobStatus.SUCCEEDED:
                self.sdk.logger.error(('成功终态已落库，后续处理失败 job=%s err=%s' % (job_id[:8], exc)), layer='SCHEDULER', component='Scheduler')
            else:
                await self._set_status(job_id, JobStatus.FAILED, f'任务执行或进程中断: {exc}', row['task_type'])
        finally:
            self._active_job_id = None
