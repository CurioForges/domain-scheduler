"""Native scheduler domain: original scheduling service, SDK storage and message contracts."""
import asyncio
import copy
import logging
import signal
from atelier_sdk import AtelierDomain
from .impl.service import JobSchedulerService
from .impl.publish_service import PublishService
from . import statistics

_UPSTREAM_PROBE_INTERVAL_SEC=30
_UPSTREAM_FAILURE_LIMIT=4


class SchedulerDomain:
    def __init__(self):
        self.sdk=AtelierDomain(domain='scheduler')
        self.ready=False
        self._startup_complete=asyncio.Event()
        self._startup_error=None
        self.pipeline_owner_epoch=None
        self.pipeline_revision=0
        self.pipeline_stale=True
        self.consumer_epoch=None
        self.pipeline_watch=None
        self.commands=asyncio.Lock()
        self.service=JobSchedulerService(self.sdk,{},PublishService(self.sdk))
        self.worker=None
        self.checkpoint_cleaner=None
        for name in ('ping','pipeline_registry_update','list','get','submit','retry','cancel','progress','create','start','delete',
                     'stats','trends','breakdown','publish_stats','source_metadata_update'):
            self.sdk.handler(name)(getattr(self,'list_jobs' if name=='list' else name))
        for name,method in {'job_requested':'on_job_requested','schedule_due':'on_schedule_due',
                            'monitor_discovered':'on_monitor_discovered','republish':'on_job_republish',
                            'publish_discard':'on_publish_discard','channel_targets_edit':'on_channel_targets_edit',
                            'publish_finished':'on_publish_finished',
                            'publish_retry_linked':'on_publish_retry_linked'}.items():
            self.register_event(name,method)

    def register_event(self,name,method):
        fn=getattr(self.service,method)
        async def handler(msg):
            if not self.ready:raise RuntimeError('scheduler 启动中')
            async with self.commands:
                await fn(msg.data)
            return {'accepted':True}
        handler.__doc__=fn.__doc__ or f'调度域业务命令 {name}。'
        self.sdk.handler(name)(handler)

    def ping(self,msg):
        """查询调度域就绪状态、原生服务与业务执行并发。"""
        return {'ready':self.ready,'domain':'scheduler','language':'python',
                'service':'JobSchedulerService','concurrency':1,
                'pipeline_owner_epoch':self.pipeline_owner_epoch,'pipeline_revision':self.pipeline_revision,
                'pipeline_registry_stale':self.pipeline_stale}

    async def _has_pipeline_handler(self,task_type):
        if not isinstance(task_type,str) or not task_type or '.' in task_type:
            return False
        target=f'pipelines.{task_type}'
        result=await self.sdk.query_handlers(target=target)
        return target in result.get('routes',[]) or any(
            item.get('target')==target for item in result.get('handlers',[]) if isinstance(item,dict))

    async def _ensure_pipeline(self,task_type):
        if not await self._has_pipeline_handler(task_type):
            raise ValueError(f'管线处理器不可用: {task_type}')
        if (self.pipeline_stale or self.service.pipeline_registry_stale
                or task_type not in self.service.pipeline_specs):
            await self.sdk.request('pipelines.consumer_ready','Durable',
                                   data={'consumer_epoch':self.consumer_epoch},timeout=10)
        if task_type not in self.service.pipeline_specs:
            raise ValueError(f'管线处理器缺少有效声明: {task_type}')

    @staticmethod
    def _epoch_number(value,field):
        if not isinstance(value,str) or not value.isdigit() or int(value)<1:
            raise ValueError(f'{field} 必须是正整数 Runtime instance_id 字符串')
        return int(value)

    async def _runtime_epoch(self):
        info=(await self.sdk.query_runtime(domain='scheduler')).get('domain')
        if not info or info.get('status')!='Active':raise RuntimeError('Kernel Runtime 未确认 scheduler 域 Active')
        return str(self._epoch_number(str(info.get('instance_id')),'instance_id'))

    async def pipeline_registry_update(self,msg):
        """接收 pipelines 推送的 Durable 完整声明快照并原子替换调度缓存。"""
        data=msg.data
        if not isinstance(data,dict):raise ValueError('管线声明快照必须为对象')
        owner_epoch=data.get('owner_epoch');epoch=self._epoch_number(owner_epoch,'owner_epoch')
        revision=data.get('revision')
        if not isinstance(revision,int) or isinstance(revision,bool) or revision<1:
            raise ValueError('管线声明 revision 必须为正整数')
        pipelines=data.get('pipelines')
        if not isinstance(pipelines,list) or not all(isinstance(item,dict) and isinstance(item.get('id'),str) for item in pipelines):
            raise ValueError('pipelines 必须是含 id 的完整声明数组')
        current_epoch=self._epoch_number(self.pipeline_owner_epoch,'cached owner_epoch') if self.pipeline_owner_epoch else 0
        if epoch<current_epoch or (epoch==current_epoch and revision<self.pipeline_revision):
            return {'accepted':False,'stale':True}
        incoming=copy.deepcopy(pipelines)
        if epoch==current_epoch and revision==self.pipeline_revision:
            if incoming!=list(self.service.pipeline_specs.values()):
                raise ValueError('同一 owner_epoch/revision 不得对应不同管线声明')
            self.pipeline_stale=False
            self.service.pipeline_registry_stale=False
            return {'accepted':True,'unchanged':True}
        self.pipeline_owner_epoch=owner_epoch
        self.pipeline_revision=revision
        self.service.pipeline_specs={item['id']:item for item in incoming}
        self.service.pipeline_registry_stale=False
        self.pipeline_stale=False
        return {'accepted':True,'unchanged':False,'pipeline_count':len(incoming)}

    async def normalize(self,row,*,audit=None):
        job=self.service._decode(row);params=job.get('pipeline_params') or {}
        if audit is not None:
            run=audit
        else:
            data=await self.sdk.storage_query(domain='pipelines',category='pipelines_execution_runs',
                filter={'job_id':job['job_id'],'attempt':params.get('attempt',1)},limit=10000)
            if len(data['items'])>=10000:raise RuntimeError('任务执行审计查询窗口已满')
            runs=[item['data'] for item in data['items']]
            if runs:
                run=max(runs,key=lambda item:item.get('created_at',0))
            else:
                run={}
        return {**job,'pipeline':job['task_type'],'params':params,'attempt':params.get('attempt',1),
                'percent':job['progress'],'error':job['error_msg'],'output':run.get('output'),'steps':run.get('steps',[])}

    async def one(self,job_id):
        job=await self.service.get_job(job_id)
        if not job:raise ValueError('任务不存在')
        return await self.normalize(job)

    async def list_jobs(self,msg):
        """列出持久任务、当前进度、业务结果与步骤状态。"""
        if not self.ready:raise RuntimeError('scheduler 启动中')
        rows=await self.service.records.jobs(order_by='created_at DESC')
        if not rows:return {'jobs':[],'concurrency':1}
        current=await self.sdk.storage_query(domain='pipelines',category='pipelines_execution_runs',limit=10000)
        if len(current['items'])>=10000:
            raise RuntimeError('任务执行审计查询窗口已满')
        audits={}
        for item in current['items']:
            run=item['data'];key=(run['job_id'],run.get('attempt',1))
            if key not in audits or run.get('created_at',0)>audits[key].get('created_at',0):
                audits[key]=run
        jobs=[]
        for row in rows:
            job=self.service._decode(row)
            key=(job['job_id'],(job.get('pipeline_params') or {}).get('attempt',1))
            jobs.append(await self.normalize(row,audit=audits.get(key,{})))
        return {'jobs':jobs,'concurrency':1}

    async def get(self,msg):
        """按 job_id 查询任务及当前 attempt 的管线执行结果。"""
        return await self.one(msg.data['job_id'])

    async def _statistics(self, msg, kind):
        # Handler registration precedes boot/reconciliation. Share one completion
        # signal so early read requests wait without polling or blocking boot.
        await self._startup_complete.wait()
        if self._startup_error is not None:
            reason=str(self._startup_error) or type(self._startup_error).__name__
            raise RuntimeError(f'scheduler 启动失败: {reason}') from self._startup_error
        if not self.ready:raise RuntimeError('scheduler 已停止，无法读取统计')
        query=statistics.StatisticsQuery(msg.data,kind)
        rows=[self.service._decode(row) for row in await self.service.records.jobs(**query.filters)]
        if kind!='trends':
            rows=[row for row in rows if query.contains(row.get('created_at'))]
        return getattr(statistics,kind)(rows,query)

    async def stats(self,msg):
        """任务概览：按创建时间筛选，统计各状态、成功率及运行任务摘要。"""
        return await self._statistics(msg,'stats')

    async def trends(self,msg):
        """任务趋势：按小时或天统计新建任务及当前终态任务，不累计历次重试。"""
        return await self._statistics(msg,'trends')

    async def breakdown(self,msg):
        """按管线类型、频道或目标语言分组统计任务状态、成功率与产出时长。"""
        return await self._statistics(msg,'breakdown')

    async def publish_stats(self,msg):
        """仅统计启用发布的任务，区分任务发布状态与逐平台目标状态。"""
        return await self._statistics(msg,'publish_stats')

    async def create(self,msg):
        """建立 idle 任务；可选顶层 title、thumbnail、source_duration_sec 保存源信息，去重不变。"""
        if not self.ready:raise RuntimeError('scheduler 域尚未就绪')
        await self._ensure_pipeline(msg.data.get('task_type','video_translate'))
        async with self.commands:return await self.service.create_job(**msg.data)

    async def source_metadata_update(self,msg):
        """仅更新已有任务源信息。data: job_id、原 video_url；可选 title、thumbnail、source_duration_sec。不创建或重跑任务。"""
        if not self.ready:raise RuntimeError('scheduler 域尚未就绪')
        async with self.commands:
            return await self.service.update_source_metadata(**msg.data)

    async def start(self,msg):
        """将已有任务排队，拒绝运行中或重复排队。"""
        if not self.ready:raise RuntimeError('scheduler 域尚未就绪')
        row=await self.service.get_job(msg.data['job_id'])
        if row is not None:await self._ensure_pipeline(row['task_type'])
        async with self.commands:return await self.service.start_job(msg.data['job_id'])

    async def delete(self,msg):
        """删除非运行中任务；运行中任务必须先取消。"""
        async with self.commands:return await self.service.delete_job(msg.data['job_id'])

    async def submit(self,msg):
        """创建并排队；可选顶层 title、thumbnail、source_duration_sec，复用创建入口去重规则。"""
        if not self.ready:raise RuntimeError('scheduler 域尚未就绪')
        await self._ensure_pipeline(msg.data.get('task_type','video_translate'))
        async with self.commands:
            created=await self.service.create_job(**msg.data)
            if created['status']=='idle':
                await self.service.start_job(created['job_id'])
            return {**await self.one(created['job_id']),'deduplicated':created['deduped']}

    async def retry(self,msg):
        """重试失败或取消任务；递增 attempt，保留可复用的成功检查点。"""
        if not self.ready:raise RuntimeError('scheduler 域尚未就绪')
        async with self.commands:
            job=await self.service.get_job(msg.data['job_id'])
            if not job or job['status'] not in ('failed','cancelled'):raise ValueError('只有失败或取消任务可以重试')
            await self._ensure_pipeline(job['task_type'])
            params=dict(job['pipeline_params'] or {});params['attempt']=params.get('attempt',1)+1
            await self.service._update(job['job_id'],pipeline_params=params)
            await self.service.start_job(job['job_id'])
            return await self.one(job['job_id'])

    async def cancel(self,msg):
        """取消 queued 任务，或向 task 发送运行中协作取消命令。"""
        async with self.commands:return await self.service.cancel_job(msg.data['job_id'])

    async def progress(self,msg):
        """接收管线当前 attempt 的进度；丢弃旧 attempt 的迟到更新。"""
        job=await self.service.get_job(msg.data['job_id'])
        if not job or job['status']!='running' or msg.data['attempt']!=(job['pipeline_params'] or {}).get('attempt',1):return {'ignored':True}
        await self.service.on_job_progress(msg.data)
        return {'accepted':True}

    async def boot(self):
        try:
            self.consumer_epoch=await self._runtime_epoch()
            await self.service._reconcile_stale_running_once()
            await self.service._reconcile_orphaned_queued_once()
            self.ready=True
            self.pipeline_watch=asyncio.create_task(self._pipeline_health_loop(),name='pipeline-health-watch')
            self.worker=asyncio.create_task(self.service.run_worker())
            self.checkpoint_cleaner=asyncio.create_task(self.service.checkpoint_cleanup_loop(),name='checkpoint-cleanup')
            self.sdk.logger.info('scheduler 原生域装配就绪',layer='SCHEDULER',component='Assembly')
        except BaseException as error:
            # Includes cancellation: every waiter must leave the startup wait.
            self.ready=False
            self._startup_error=error
            raise
        finally:
            self._startup_complete.set()

    async def _pipeline_health_loop(self):
        misses=0
        while True:
            try:
                try:
                    owner=(await self.sdk.query_runtime(domain='pipelines')).get('domain')
                except asyncio.CancelledError:
                    raise
                except Exception:
                    owner=None
                if not owner or owner.get('status')!='Active':
                    # Pipelines is not running: skip the business probe so each cycle does not
                    # produce a target_invalid; cached declarations are simply treated as stale.
                    self.pipeline_stale=True
                    misses=0
                    await asyncio.sleep(_UPSTREAM_PROBE_INTERVAL_SEC)
                    continue
                ping=(await self.sdk.request('pipelines.ping','Ephemeral',timeout=5))['data']
                if not ping.get('ready'):raise RuntimeError('pipelines ping 返回未就绪')
                owner_epoch=ping.get('owner_epoch');epoch=self._epoch_number(owner_epoch,'pipeline ping owner_epoch')
                revision=ping.get('revision')
                if not isinstance(revision,int) or isinstance(revision,bool) or revision<1:
                    raise ValueError('pipeline ping revision 无效')
                if (misses>=_UPSTREAM_FAILURE_LIMIT or owner_epoch!=self.pipeline_owner_epoch
                        or revision!=self.pipeline_revision):
                    await self.sdk.request('pipelines.consumer_ready','Durable',
                                           data={'consumer_epoch':self.consumer_epoch},timeout=10)
                misses=0
                self.pipeline_stale=self.pipeline_owner_epoch is None
                self.service.pipeline_registry_stale=self.pipeline_stale
            except asyncio.CancelledError:raise
            except Exception as error:
                misses+=1
                if misses>=_UPSTREAM_FAILURE_LIMIT:
                    self.pipeline_stale=True
                    self.service.pipeline_registry_stale=True
                    self.sdk.logger.warn('pipelines 连续探测失败，scheduler 声明缓存已过期: %s' % error,
                                            layer='SCHEDULER',component='Registry')
            await asyncio.sleep(_UPSTREAM_PROBE_INTERVAL_SEC)

    async def close(self):
        self.ready=False
        if not self._startup_complete.is_set():
            self._startup_error=RuntimeError('启动完成前 scheduler 已关闭')
            self._startup_complete.set()
        if self.checkpoint_cleaner:
            self.checkpoint_cleaner.cancel()
            await asyncio.gather(self.checkpoint_cleaner,return_exceptions=True)
        if self.pipeline_watch:
            self.pipeline_watch.cancel()
            await asyncio.gather(self.pipeline_watch,return_exceptions=True)
        if self.worker:
            self.worker.cancel()
            await asyncio.gather(self.worker,return_exceptions=True)

    async def serve(self):
        loop=asyncio.get_running_loop()
        async def stop():
            await self.close()
            await self.sdk.shutdown()
        def request_stop():
            asyncio.create_task(stop())
        for sig in (signal.SIGTERM, signal.SIGINT):
            try:
                loop.add_signal_handler(sig, request_stop)
            except NotImplementedError:
                signal.signal(sig, lambda signum, frame: loop.call_soon_threadsafe(request_stop))
        await self.sdk.run_async(on_start=self.boot,on_close=self.close)

async def main():await SchedulerDomain().serve()
