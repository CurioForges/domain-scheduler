import unittest
from types import SimpleNamespace

from domains.scheduler.domain import SchedulerDomain


class SchedulerRegistryTests(unittest.IsolatedAsyncioTestCase):
    def make_domain(self):
        domain = object.__new__(SchedulerDomain)
        domain.pipeline_owner_epoch = None
        domain.pipeline_revision = 0
        domain.pipeline_stale = True
        domain.service = SimpleNamespace(pipeline_specs={}, pipeline_registry_stale=True)
        return domain

    async def test_snapshot_replaces_cache_and_rejects_stale_owner_version(self):
        domain = self.make_domain()
        snapshot = {'owner_epoch': '7', 'revision': 2,
                    'pipelines': [{'id': 'video_translate', 'dedup_by_video_url': True}]}

        accepted = await domain.pipeline_registry_update(SimpleNamespace(source_domain='pipelines', data=snapshot))
        stale = await domain.pipeline_registry_update(SimpleNamespace(source_domain='pipelines', data={
            'owner_epoch': '6', 'revision': 99, 'pipelines': []}))

        self.assertEqual(accepted['pipeline_count'], 1)
        self.assertTrue(stale['stale'])
        self.assertFalse(domain.pipeline_stale)
        self.assertFalse(domain.service.pipeline_registry_stale)
        self.assertIn('video_translate', domain.service.pipeline_specs)


if __name__ == '__main__':
    unittest.main()
