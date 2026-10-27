import asyncio
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock,Mock

from domains.scheduler.impl.service import JobSchedulerService


class PipelineExecutionTests(unittest.IsolatedAsyncioTestCase):
    def service(self):
        service=object.__new__(JobSchedulerService)
        service.execution_timeout=3
        self.result={'job_id':'job','attempt':2,'execution_id':'message',
                     'outcome':'succeeded','error':'','result':{'value':1}}
        service.sdk=SimpleNamespace(send=AsyncMock(return_value='message'),
            wait_result=AsyncMock(return_value={'data':self.result}),
            request=AsyncMock(return_value={'data':{'cancel_requested':True}}),forget_result=Mock())
        return service

    def row(self):
        return {'job_id':'job','task_type':'dynamic_pipeline','pipeline_params':{'attempt':2}}

    async def test_direct_dynamic_route_and_result_identity(self):
        service=self.service()
        self.assertEqual(await service._execute_pipeline(self.row()),self.result)
        self.assertEqual(service.sdk.send.call_args.args,('pipelines.dynamic_pipeline','Durable'))
        self.assertEqual(service.sdk.send.call_args.kwargs['data']['attempt'],2)
        service.sdk.forget_result.assert_called_once_with('message')

    async def test_invalid_result_contract_is_explicit(self):
        for field,value in [('job_id','other'),('attempt',1),('execution_id','other'),
                            ('outcome','unknown'),('error',None),('result',[] )]:
            service=self.service();self.result[field]=value
            with self.assertRaisesRegex(ValueError,'结果契约不合法'):
                await service._execute_pipeline(self.row())
            service.sdk.forget_result.assert_called_once()

    async def test_timeout_cancels_and_waits_for_completion(self):
        service=self.service()
        service.sdk.wait_result.side_effect=[TimeoutError('deadline'),{'data':self.result}]
        with self.assertRaises(TimeoutError):await service._execute_pipeline(self.row())
        self.assertEqual(service.sdk.wait_result.await_count,2)
        self.assertEqual(service.sdk.request.call_args.args,('pipelines.cancel','Durable'))
        service.sdk.forget_result.assert_called_once()

    async def test_shutdown_waits_for_cooperative_drain_even_after_repeated_cancel(self):
        service=self.service();entered=asyncio.Event();draining=asyncio.Event();release=asyncio.Event()
        calls=0
        async def wait(*args,**kwargs):
            nonlocal calls
            calls+=1
            if calls==1:
                entered.set();await asyncio.Event().wait()
            draining.set();await release.wait()
            return {'data':self.result}
        service.sdk.wait_result.side_effect=wait
        work=asyncio.create_task(service._execute_pipeline(self.row()))
        await entered.wait();work.cancel();await draining.wait();work.cancel()
        await asyncio.sleep(0)
        self.assertFalse(work.done())
        service.sdk.forget_result.assert_not_called()
        release.set()
        with self.assertRaises(asyncio.CancelledError):await work
        service.sdk.forget_result.assert_called_once()
