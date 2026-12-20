import copy
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

from domains.scheduler.domain import SchedulerDomain


class TaskSourceTests(unittest.IsolatedAsyncioTestCase):
    source_file = {'owner': 'web', 'virtual_path': 'imports/selected clip.mp4'}
    video_url = 'https://example.invalid/video'
    metadata = {'title': 'A source title', 'thumbnail': 'https://example.invalid/cover.png',
                'source_duration_sec': 12.5}

    def setUp(self):
        self.rows = {}
        self.domain = self.make_domain()

    def make_domain(self):
        self.handlers = {}

        def handler(name, contract):
            def register(func):
                self.handlers[name] = func
                return func
            return register

        self.sdk = SimpleNamespace(
            handler=handler, logger=Mock(),
            storage_insert=AsyncMock(side_effect=self.insert),
            storage_query=AsyncMock(side_effect=self.query),
            storage_update=AsyncMock(side_effect=self.update),
            query_handlers=AsyncMock(side_effect=lambda target: {'routes': [target], 'handlers': []}),
            request=AsyncMock(side_effect=self.request),
            send=AsyncMock(return_value='execution'),
            wait_result=AsyncMock(side_effect=self.execution_result), forget_result=Mock(),
            get_object=AsyncMock(),
        )
        with patch('domains.scheduler.domain.AtelierDomain', return_value=self.sdk):
            domain = SchedulerDomain()
        domain.ready = True
        domain.service.pipeline_registry_stale = False
        domain.service.pipeline_specs = {'video_translate': {'dedup_by_video_url': True}, 'news_digest': {}}
        return domain

    async def insert(self, record_id, category, data):
        self.assertEqual(category, 'scheduler_jobs')
        self.rows[record_id] = copy.deepcopy(data)

    async def query(self, *, domain, category, limit, filter=None):
        if (domain, category) != ('scheduler', 'scheduler_jobs'):
            return {'items': []}
        matches = [{'record_id': key, 'data': copy.deepcopy(row)}
                   for key, row in self.rows.items()
                   if all(row.get(name) == value for name, value in (filter or {}).items())]
        return {'items': matches[:limit]}

    async def update(self, record_id, values, *, patch):
        self.assertTrue(patch)
        self.rows[record_id].update(copy.deepcopy(values))

    async def request(self, target, message_type, *, data, timeout=None):
        if target == 'pipelines.validate':
            self.assertNotIn('source_file', data['params'])
            return {'data': {'params': data['params']}}
        self.assertEqual(target, 'web.event')
        return {'data': {}}

    async def execution_result(self, message_id, *, timeout):
        payload = self.sdk.send.call_args.kwargs['data']
        return {'data': {'job_id': payload['job_id'], 'attempt': payload['attempt'],
                         'execution_id': message_id, 'outcome': 'failed', 'error': 'test retry', 'result': {}}}

    async def invoke(self, handler, **data):
        return await self.handlers[handler](SimpleNamespace(data=data))

    async def run_and_assert_payload(self, job_id, *, attempt, source):
        row = await self.domain.service.get_job(job_id)
        await self.domain.service._run_one(job_id)
        self.sdk.send.assert_awaited_with('pipelines.video_translate', 'Durable', timeout=30, data={
            'job_id': job_id, 'attempt': attempt, 'row': row, 'params': row['pipeline_params'] or {},
        })
        sent = self.sdk.send.call_args.kwargs['data']['row']
        self.assertEqual({key: sent[key] for key in ('video_url', 'source_file') if key in sent}, source)
        self.sdk.get_object.assert_not_awaited()

    async def test_local_create_start_and_retry_preserve_ref_and_metadata(self):
        created = await self.invoke('create', source_file=self.source_file, **self.metadata)
        self.assertEqual(created['status'], 'idle')
        job_id = created['job_id']
        source = {'video_url': '', 'source_file': self.source_file}
        view = await self.invoke('get', job_id=job_id)
        for key, value in {**source, **self.metadata}.items():
            self.assertEqual(view[key], value)
        self.assertEqual((await self.invoke('list'))['jobs'], [view])
        await self.invoke('start', job_id=job_id)
        await self.run_and_assert_payload(job_id, attempt=1, source=source)

        self.domain = self.make_domain()
        retried = await self.invoke('retry', job_id=job_id)
        self.assertEqual((retried['status'], retried['attempt']), ('queued', 2))
        for key, value in {**source, **self.metadata}.items():
            self.assertEqual(retried[key], value)
        await self.run_and_assert_payload(job_id, attempt=2, source=source)

    async def test_local_submit_queues_and_does_not_use_url_dedup(self):
        first = await self.invoke('submit', source_file=self.source_file)
        second = await self.invoke('submit', source_file=self.source_file, **self.metadata)
        self.assertNotEqual(first['job_id'], second['job_id'])
        self.assertEqual(second['status'], 'queued')
        self.assertFalse(second['deduplicated'])
        self.assertEqual(second['title'], self.metadata['title'])
        await self.run_and_assert_payload(second['job_id'], attempt=1,
                                          source={'video_url': '', 'source_file': self.source_file})

    async def test_url_submit_retained_dedup_and_retry(self):
        submitted = await self.invoke('submit', video_url=self.video_url, **self.metadata)
        job_id = submitted['job_id']
        source = {'video_url': self.video_url}
        self.assertEqual(submitted['status'], 'queued')
        self.assertNotIn('source_file', submitted)
        await self.run_and_assert_payload(job_id, attempt=1, source=source)

        self.domain = self.make_domain()
        duplicate = await self.invoke('submit', video_url=self.video_url, title='Replacement')
        self.assertEqual((duplicate['job_id'], duplicate['status']), (job_id, 'failed'))
        self.assertTrue(duplicate['deduplicated'])
        self.assertEqual(duplicate['title'], self.metadata['title'])
        retried = await self.invoke('retry', job_id=job_id)
        self.assertNotIn('source_file', retried)
        await self.run_and_assert_payload(job_id, attempt=2, source=source)

    async def test_url_event_and_digest_identifier_remain_unchanged(self):
        await self.invoke('job_requested', video_url=self.video_url, task_type='video_translate',
                          target_lang='zh', priority=5, pipeline_params={})
        monitor_url = 'https://example.invalid/monitor'
        await self.invoke('monitor_discovered', video_url=monitor_url, task_type='video_translate',
                          target_lang='zh', channel_id='channel', auto_job=True)
        with patch('domains.scheduler.impl.service.time.strftime', return_value='2026-12-20'):
            await self.invoke('schedule_due', task_type='news_digest')
        jobs = {job['video_url']: job for job in (await self.invoke('list'))['jobs']}
        self.assertEqual(set(jobs), {self.video_url, monitor_url, 'digest://2026-12-20'})
        self.assertEqual(jobs[monitor_url]['channel_id'], 'channel')
        for job in jobs.values():
            self.assertNotIn('source_file', job)
            self.assertEqual(job['status'], 'queued')
