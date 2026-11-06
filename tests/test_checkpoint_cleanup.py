import copy
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

from domains.scheduler.impl.service import JobSchedulerService


class CleanupTests(unittest.IsolatedAsyncioTestCase):
    def service(self):
        service = object.__new__(JobSchedulerService)
        self.row = {'job_id':'job','id':'id','status':'running','task_type':'video',
                    'pipeline_params':{},'checkpoint_cleanup_pending':None}
        self.updates = []
        async def get_job(job_id):
            return copy.deepcopy(self.row)
        async def update(job_id, **values):
            self.updates.append(copy.deepcopy(values))
            self.row.update(copy.deepcopy(values))
        async def cleanup(*args, **kwargs):
            self.assertEqual(self.row['status'], 'succeeded')
            self.assertIsNotNone(self.row['checkpoint_cleanup_pending'])
            return {'data':{'deleted_checkpoints':1}}
        service.get_job = get_job
        service._update = update
        service._notify = AsyncMock()
        service._publish = None
        service.sdk = SimpleNamespace(request=AsyncMock(side_effect=cleanup), logger=MagicMock())
        return service

    def result(self):
        return {'job_id':'job','attempt':1,'execution_id':'execution',
                'outcome':'succeeded','result':{'video_duration_sec':3},'error':''}

    async def test_success_and_pending_are_atomic_before_cleanup(self):
        service = self.service()
        await service.on_job_finished(self.result())
        self.assertEqual(self.updates[0]['status'], 'succeeded')
        self.assertEqual(self.updates[0]['checkpoint_cleanup_pending']['execution_id'], 'execution')
        self.assertEqual(self.row['status'], 'succeeded')
        self.assertIsNone(self.row['checkpoint_cleanup_pending'])
        self.assertEqual(service.sdk.request.call_args.args[:2], ('pipelines.cleanup','Durable'))

    async def test_cleanup_failure_keeps_success_and_persistent_retry_intent(self):
        service = self.service()
        service.sdk.request.side_effect = RuntimeError('unavailable')
        await service.on_job_finished(self.result())
        self.assertEqual(self.row['status'], 'succeeded')
        self.assertIsNotNone(self.row['checkpoint_cleanup_pending'])
        service.sdk.request.side_effect = None
        service.sdk.request.return_value = {'data':{'deleted_checkpoints':0}}
        # Existing succeeded state still processes pending cleanup, without rerunning work.
        await service.on_job_finished(self.result())
        self.assertIsNone(self.row['checkpoint_cleanup_pending'])

    async def test_failed_or_cancelled_terminal_never_cleans(self):
        for outcome in ('failed','cancelled'):
            service = self.service()
            result = self.result()
            result['outcome'] = outcome
            await service.on_job_finished(result)
            service.sdk.request.assert_not_awaited()

    async def test_terminal_storage_failure_prevents_cleanup(self):
        service = self.service()
        service._update = AsyncMock(side_effect=RuntimeError('database failed'))
        with self.assertRaisesRegex(RuntimeError, 'database failed'):
            await service.on_job_finished(self.result())
        service.sdk.request.assert_not_awaited()
