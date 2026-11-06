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

    def test_metadata_failure_is_treated_as_absent(self):
        service, sdk = _service('Active')
        sdk.query_runtime = AsyncMock(side_effect=RuntimeError('kernel busy'))
        asyncio.run(service._notify('scheduler/job/cancel_signal', {'job_id': 'j1'}))
        self.assertNotIn('pipelines.cancel', _targets(sdk))


if __name__ == '__main__':
    unittest.main()
