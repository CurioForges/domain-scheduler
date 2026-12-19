import asyncio
import copy
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

from atelier_sdk import DomainRequestError
from domains.scheduler.domain import SchedulerDomain


class PublicationTests(unittest.IsolatedAsyncioTestCase):
    cover_fields = {'16:9': 'cover_image', '4:3': 'cover_image_4_3',
                    '1:1': 'cover_image_1_1', '3:4': 'cover_image_3_4'}
    media_fields = (*cover_fields.values(), 'final_video', 'orig_video',
                    'target_subtitle', 'source_subtitle', 'orig_target_subtitle', 'orig_source_subtitle')
    source_url = 'https://www.youtube.com/watch?v=example123'
    physical_path = r'G:\runtime\data\pipelines\0123456789abcdef'

    def setUp(self):
        self.row = {'id': 'row', 'job_id': 'job', 'status': 'idle', 'task_type': 'video',
                    'video_url': self.source_url, 'progress': 0, 'error_msg': '',
                    'pipeline_params': {'attempt': 2, 'publish_to_platform': True,
                                        'publish_targets': ['bilibili:account'], 'collection': 'Collection'}}
        self.result = {'job_id': 'job', 'attempt': 2, 'execution_id': 'current',
                       'outcome': 'succeeded', 'error': '',
                       'result': {'video_duration_sec': 16, 'objects': self.objects('current')}}
        self.runs = [self.run_record('old', 1), self.run_record('other', 2)]
        self.summary = {
            'generated_title': 'Long title', 'generated_short_title': 'Short title',
            'generated_description': 'Description', 'generated_tags': ['one', 'two'],
            'generated_chapters': [{'title': 'Opening', 'from': 0}],
            'target_lang': 'zh-CN', 'source_lang': 'en', 'series': 'Series',
            **{field: r'G:\runtime\data\engines\legacy' for field in self.media_fields},
            'objects': self.objects('summary'),
        }
        self.packets = []
        self.task_view = None
        self.reject = False
        self.cleaned = asyncio.Event()
        self.domain = self.make_domain()

    def objects(self, execution_id):
        return {field: {**self.ref(execution_id, field), 'physical_path': self.physical_path,
                        'legacy_path': r'G:\runtime\data\engines\legacy'}
                for field in self.media_fields}

    @staticmethod
    def ref(execution_id, field):
        return {'owner': 'pipelines', 'virtual_path': f'jobs/job/{execution_id}/{field}'}

    def run_record(self, execution_id, attempt):
        return {'job_id': 'job', 'execution_id': execution_id, 'attempt': attempt,
                'status': 'succeeded', 'created_at': 20 if execution_id != 'current' else 10,
                'output': {'objects': self.objects(execution_id)}}

    def make_domain(self):
        self.handlers = {}

        def handler(name, contract):
            def register(func):
                self.handlers[name] = func
                return func
            return register

        self.sdk = SimpleNamespace(
            handler=handler, logger=Mock(), request=AsyncMock(side_effect=self.request),
            storage_query=AsyncMock(side_effect=self.query), storage_update=AsyncMock(side_effect=self.update),
            query_handlers=AsyncMock(side_effect=lambda target: {
                'routes': ['pipelines.video'] if target == 'pipelines.video' else [], 'handlers': []}),
            get_object=AsyncMock(return_value={'physical_path': self.physical_path}),
            send=AsyncMock(return_value='current'), wait_result=AsyncMock(return_value={'data': self.result}),
            forget_result=Mock(),
        )
        with patch('domains.scheduler.domain.AtelierDomain', return_value=self.sdk):
            domain = SchedulerDomain()
        domain.ready = True
        domain.service.pipeline_registry_stale = False
        domain.service.pipeline_specs = {'video': {}}
        return domain

    async def query(self, *, domain, category, filter, limit):
        rows = {
            ('scheduler', 'scheduler_jobs'): [self.row],
            ('pipelines', 'pipelines_execution_runs'): self.runs,
            ('pipelines', 'pipelines_job_summaries'): [{'job_id': 'job', 'outputs': self.summary}],
        }[domain, category]
        matches = [row for row in rows if all(row.get(k) == v for k, v in (filter or {}).items())]
        return {'items': [{'record_id': row.get('id', 'upstream'), 'data': copy.deepcopy(row)}
                          for row in matches[:limit]]}

    async def update(self, record_id, values, *, patch):
        self.assertEqual(record_id, self.row['id'])
        self.assertTrue(patch)
        self.row.update(copy.deepcopy(values))

    async def request(self, target, message_type, *, data, timeout=None):
        if target == 'publishers.publish':
            self.assertEqual((message_type, data['job_id']), ('Durable', 'job'))
            self.packets.append(copy.deepcopy(data['packet']))
            if self.reject:
                raise DomainRequestError('execution_failed', {'code': 'QUEUE_FULL', 'message': 'Queue full'})
            self.task_view = {'kind': 'publish', 'job_id': 'job', 'platform': 'bilibili',
                              'account_key': 'bilibili:account', 'task_id': 'publication', 'status': 'queued'}
            return {'data': self.task_view}
        if target == 'publishers.tasks':
            return {'data': [self.task_view] if self.task_view else []}
        if target == 'publishers.accounts':
            return {'data': [{'platform': 'bilibili', 'account_id': 'account', 'key': 'bilibili:account',
                              'lifecycle_state': 'active'}]}
        if target == 'engines.FfmpegTool':
            self.assertEqual((message_type, data), ('Durable', {'path': self.physical_path}))
            return {'data': {'width': 720, 'height': 1280}}
        if target == 'pipelines.cleanup':
            self.assertEqual(data, {'job_id': 'job', 'reason': 'succeeded',
                                    'attempt': 2, 'execution_id': 'current'})
            self.cleaned.set()
            return {'data': {}}
        self.assertEqual(target, 'web.event')
        return {'data': {}}

    async def wait_for_publication(self, name):
        for task in asyncio.all_tasks():
            if task.get_name() == name:
                await asyncio.wait_for(task, 3)
                break

    async def start(self, *, audited=True):
        if audited:
            self.runs.append(self.run_record('current', 2))
        await self.handlers['start'](SimpleNamespace(data={'job_id': 'job'}))
        self.domain.worker = asyncio.create_task(self.domain.service.run_worker())
        await asyncio.wait_for(self.cleaned.wait(), 3)
        await self.wait_for_publication('publish-job')
        self.domain.worker.cancel()
        await asyncio.gather(self.domain.worker, return_exceptions=True)

    async def republish(self):
        result = await self.handlers['republish'](SimpleNamespace(data={'job_id': 'job'}))
        self.assertEqual(result, {'accepted': True})
        await self.wait_for_publication('republish-job')

    def assert_content(self, packet):
        def ref(field):
            return self.ref('current', field)

        self.assertEqual(packet['cover'], {ratio: ref(field) for ratio, field in self.cover_fields.items()})
        self.assertEqual(packet['parts'], [{'title': '主视频', 'path': ref('final_video')},
                                           {'title': '原版', 'path': ref('orig_video')}])
        self.assertEqual(packet['subtitles'], [[ref('target_subtitle'), 'zh-CN'], [ref('source_subtitle'), 'en']])
        self.assertEqual(packet['p2_subtitles'], [[ref('orig_target_subtitle'), 'zh-CN'],
                                                 [ref('orig_source_subtitle'), 'en']])
        self.assertEqual(packet['platform'], {'type': 'bilibili', 'connection_id': 'bilibili:account'})
        self.assertEqual(packet['titles'], {'long': 'Long title', 'short': 'Short title'})
        self.assertEqual(packet['description'], 'Description\n\n原视频ID：example123')
        self.assertEqual(packet['tags'], ['one', 'two'])
        self.assertEqual(packet['chapters'], self.summary['generated_chapters'])
        self.assertEqual(packet['collection'], 'Collection')
        self.assertEqual(packet['subcollection'], 'Series')
        self.assertEqual(packet['source_url'], self.source_url)
        self.assertTrue(packet['is_portrait'])

    async def test_first_publication_uses_successful_execution_c4_refs(self):
        await self.start()
        self.assertEqual(len(self.packets), 1)
        self.assert_content(self.packets[0])
        self.sdk.get_object.assert_awaited_once_with(self.ref('current', 'final_video')['virtual_path'], 'pipelines')
        self.assertEqual(self.row['status'], 'succeeded')
        self.assertIsNone(self.row['checkpoint_cleanup_pending'])
        self.assertEqual(self.row['publish_status'], 'pending')
        self.task_view.update(status='succeeded', finished_at=123)
        result = await self.handlers['publish_finished'](SimpleNamespace(data={
            'job_id': 'job', 'platform': 'bilibili', 'task_id': 'publication',
            'task_status': 'succeeded', 'ok': True,
        }))
        self.assertEqual(result, {'accepted': True})
        self.assertEqual(self.row['publish_status'], 'published')
        self.assertEqual(self.row['published_at'], 123)

    async def test_republish_uses_persisted_execution_after_restart(self):
        self.reject = True
        await self.start()
        self.assertEqual(self.row['publish_status'], 'failed')
        self.assertEqual(self.row['execution_id'], 'current')

        self.reject = False
        self.domain = self.make_domain()
        await self.republish()
        self.assertEqual(len(self.packets), 2)
        self.assert_content(self.packets[1])
        self.sdk.send.assert_not_awaited()
        self.sdk.get_object.assert_awaited_once_with(self.ref('current', 'final_video')['virtual_path'], 'pipelines')
        self.assertEqual(self.row['publish_payload']['targets']['bilibili']['task_id'], 'publication')

    async def test_missing_execution_excludes_stale_attempt_and_other_execution(self):
        await self.start(audited=False)
        self.assertEqual(self.row['status'], 'succeeded')
        self.assertEqual(self.row['publish_status'], 'failed')
        self.assertIn('当前成功管线执行结果', self.row['publish_error'])
        self.assertEqual(self.packets, [])
        self.sdk.get_object.assert_not_awaited()

    async def test_republish_existing_job_uses_only_its_current_attempt(self):
        self.row['status'] = 'succeeded'
        self.runs = [self.run_record('old', 1), self.run_record('current', 2)]
        await self.republish()
        self.assertEqual(len(self.packets), 1)
        self.assert_content(self.packets[0])
