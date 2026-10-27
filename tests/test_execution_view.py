import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock

from domains.scheduler.domain import SchedulerDomain


class ExecutionViewTests(unittest.IsolatedAsyncioTestCase):
    def domain(self, runs):
        domain=object.__new__(SchedulerDomain)
        domain.service=SimpleNamespace(_decode=lambda row:row)
        async def query(**kwargs):
            filters=kwargs['filter']
            return {'items':[{'data':run} for run in runs
                             if run.get('attempt',1)==filters['attempt']]} if kwargs['domain']=='pipelines' else {'items':[]}
        domain.sdk=SimpleNamespace(storage_query_async=AsyncMock(side_effect=query))
        return domain

    def job(self):
        return {'job_id':'job','task_type':'video','pipeline_params':{'attempt':2},
                'progress':100,'error_msg':''}

    async def test_current_attempt_uses_latest_pipeline_output(self):
        domain=self.domain([
            {'attempt':1,'created_at':9,'output':{'old':True}},
            {'attempt':2,'created_at':1,'output':{}},
            {'attempt':2,'created_at':2,'output':{'video_duration_sec':16}}])
        row=await domain.normalize(self.job())
        self.assertEqual(row['output'],{'video_duration_sec':16})
        domain.sdk.storage_query_async.assert_awaited_once()
        self.assertEqual(domain.sdk.storage_query_async.call_args.kwargs['domain'],'pipelines')

    async def test_missing_current_attempt_has_no_output_or_legacy_read(self):
        domain=self.domain([{'attempt':1,'created_at':9,'output':{'wrong':True}}])
        self.assertIsNone((await domain.normalize(self.job()))['output'])
        domain.sdk.storage_query_async.assert_awaited_once()

    async def test_query_failure_is_explicit(self):
        domain=self.domain([])
        domain.sdk.storage_query_async.side_effect=RuntimeError('unavailable')
        with self.assertRaisesRegex(RuntimeError,'unavailable'):
            await domain.normalize(self.job())
        domain.sdk.storage_query_async.assert_awaited_once()

    async def test_list_batches_reads_and_keeps_order_and_attempt_isolation(self):
        domain=self.domain([])
        domain.ready=True
        rows=[dict(self.job(),job_id=str(i)) for i in range(20)]
        domain.service.records=SimpleNamespace(jobs=AsyncMock(return_value=rows))
        domain.sdk.storage_query_async.side_effect=[{'items':[
            {'data':{'job_id':'0','attempt':2,'created_at':1,'output':{'current':1}}},
            {'data':{'job_id':'0','attempt':2,'created_at':2,'output':{'current':2}}},
            {'data':{'job_id':'1','attempt':1,'created_at':3,'output':{'wrong':True}}}]}]
        result=await domain.list_jobs(None)
        self.assertEqual([job['job_id'] for job in result['jobs']],[str(i) for i in range(20)])
        self.assertEqual(result['jobs'][0]['output'],{'current':2})
        self.assertIsNone(result['jobs'][1]['output'])
        self.assertIsNone(result['jobs'][2]['output'])
        self.assertEqual(domain.sdk.storage_query_async.await_count,1)
        self.assertEqual(result['concurrency'],1)

    async def test_full_audit_window_fails_explicitly(self):
        domain=self.domain([])
        domain.ready=True
        domain.service.records=SimpleNamespace(jobs=AsyncMock(return_value=[self.job()]))
        domain.sdk.storage_query_async.side_effect=[{'items':[{}]*10000}]
        with self.assertRaisesRegex(RuntimeError,'窗口已满'):
            await domain.list_jobs(None)
