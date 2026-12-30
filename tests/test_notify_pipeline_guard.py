"""状态通知只在 pipelines 真的在运行时才发业务消息，存在性一律查内核元数据。"""
import asyncio
import unittest
from unittest.mock import AsyncMock

from domains.scheduler.impl.service import JobSchedulerService


class _NullLogger:
    def debug(self, *args, **kwargs): pass
    def info(self, *args, **kwargs): pass
    def warn(self, *args, **kwargs): pass
    def error(self, *args, **kwargs): pass


def _service(status):
    sdk = AsyncMock()
    sdk.logger = _NullLogger()
    sdk.query_runtime = AsyncMock(return_value={'domain': {'domain_id': 'pipelines', 'status': status}})
    sdk.query_handlers = AsyncMock(return_value={'handlers': []})
    sdk.request = AsyncMock(return_value={'data': {}})
    service = object.__new__(JobSchedulerService)
    service.sdk = sdk
    return service, sdk


def _targets(sdk):
    return [call.args[0] for call in sdk.request.await_args_list]


class NotifyPipelineGuardTests(unittest.TestCase):
    def test_job_deleted_skips_pipeline_cleanup_when_pipelines_is_down(self):
        service, sdk = _service('Stopped')
        asyncio.run(service._notify('scheduler/job/deleted', {'job_id': 'j1'}))
        self.assertNotIn('pipelines.cleanup', _targets(sdk))
        self.assertEqual(sdk.query_handlers.await_count, 1, '仍应查询 daemons 处理器是否登记')

    def test_job_deleted_cleans_up_when_pipelines_is_active(self):
        service, sdk = _service('Active')
        asyncio.run(service._notify('scheduler/job/deleted', {'job_id': 'j1'}))
        self.assertIn('pipelines.cleanup', _targets(sdk))

    def test_cancel_signal_skips_pipeline_cancel_when_pipelines_is_down(self):
        service, sdk = _service('Stopped')
        asyncio.run(service._notify('scheduler/job/cancel_signal', {'job_id': 'j1'}))
        self.assertNotIn('pipelines.cancel', _targets(sdk))

    def test_cancel_signal_forwards_when_pipelines_is_active(self):
        service, sdk = _service('Active')
        asyncio.run(service._notify('scheduler/job/cancel_signal', {'job_id': 'j1'}))
        self.assertIn('pipelines.cancel', _targets(sdk))

    def _creation_service(self, *, dedup=False):
        service,sdk=_service('Active')
        service.pipeline_registry_stale=False
        service.pipeline_specs={'video_translate':{'dedup_by_video_url':dedup}}
        service.records=AsyncMock()
        service._publish=None
        service._update=AsyncMock()
        service.find_by_video_url=AsyncMock(return_value=None)
        sdk.request=AsyncMock(return_value={'data':{'params':{}}})
        return service,sdk

    def test_creation_notifies_only_after_persistence(self):
        service,sdk=self._creation_service()
        order=[]
        async def save(row):order.append(('persist',row['job_id']))
        async def request(target,*args,**kwargs):
            if target=='pipelines.validate':return {'data':{'params':{}}}
            order.append(('notify',kwargs['data']['job_id']))
            self.assertEqual(kwargs['data']['topic'],'scheduler/job/created')
            self.assertEqual(kwargs['data']['status'],'idle')
            return {'data':{}}
        service.records.create_job.side_effect=save
        sdk.request.side_effect=request
        result=asyncio.run(service.create_job(video_url='https://example.invalid/test'))
        self.assertEqual(order,[('persist',result['job_id']),('notify',result['job_id'])])
        self.assertEqual(result['status'],'idle')

    def test_failed_creation_emits_no_change(self):
        service,sdk=self._creation_service()
        service.records.create_job.side_effect=RuntimeError('write failed')
        with self.assertRaisesRegex(RuntimeError,'write failed'):
            asyncio.run(service.create_job(video_url='https://example.invalid/test'))
        self.assertNotIn('web.event',_targets(sdk))

    def test_dedup_only_notifies_after_actual_metadata_update(self):
        service,sdk=self._creation_service(dedup=True)
        service.find_by_video_url.return_value={'job_id':'existing','status':'idle','title':''}
        result=asyncio.run(service.create_job(video_url='https://example.invalid/test'))
        self.assertTrue(result['deduped'])
        self.assertNotIn('web.event',_targets(sdk))
        result=asyncio.run(service.create_job(video_url='https://example.invalid/test',title='new source title'))
        service._update.assert_awaited_once_with('existing',title='new source title')
        self.assertEqual(sdk.request.await_args.kwargs['data'], {'type':'job.changed','topic':'scheduler/job/source_metadata_changed','job_id':'existing','title':'new source title'})

    def test_metadata_failure_is_treated_as_absent(self):
        service, sdk = _service('Active')
        sdk.query_runtime = AsyncMock(side_effect=RuntimeError('kernel busy'))
        asyncio.run(service._notify('scheduler/job/cancel_signal', {'job_id': 'j1'}))
        self.assertNotIn('pipelines.cancel', _targets(sdk))


if __name__ == '__main__':
    unittest.main()
