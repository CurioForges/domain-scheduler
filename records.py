"""Scheduler-owned JSON records, using the native SDK storage API (no SQL/old hub interface)."""
import uuid

JOB_DEFAULTS={'task_type':'video_translate','target_lang':'zh','status':'idle','priority':5,
              'title':'','thumbnail':'','source_duration_sec':None,
              'error_msg':'','publish_status':'pending','published_at':None,'publish_error':'',
              'publish_payload':None,'channel_id':'','pipeline_params':None,'subtitle_status':'pending',
              'chapter_status':'pending','post_submit_pending':None,'progress':0,'progress_message':'',
              'started_at':None,'ended_at':None,'video_duration_sec':None,'checkpoint_cleanup_pending':None}


class SchedulerRecords:
    def __init__(self,sdk):self.sdk=sdk

    async def _query(self,domain,category,filters,order_by=None,limit=None):
        result=await self.sdk.storage_query_async(domain=domain,category=category,filter=filters or None,limit=10000)
        if len(result['items'])>=10000:raise RuntimeError('调度存储查询窗口已满，需分页后继续读取')
        rows=[{**item['data'],'id':item['record_id']} for item in result['items']]
        if order_by:
            key,direction=order_by.split()
            rows.sort(key=lambda row:(row.get(key) is not None,row.get(key)),reverse=direction=='DESC')
        return rows[:limit] if limit is not None else rows

    async def jobs(self,order_by=None,limit=None,**filters):
        return await self._query('scheduler','scheduler_jobs',filters,order_by,limit)

    async def targets(self,limit=None,**filters):
        return await self._query('scheduler','scheduler_channel_targets',filters,limit=limit)

    async def channels(self,limit=None,**filters):
        return await self._query('daemons','daemons_channels',filters,limit=limit)

    async def create_job(self,values):
        record_id=uuid.uuid4().hex
        await self.sdk.storage_insert_async(record_id,'scheduler_jobs',{**JOB_DEFAULTS,**values,'id':record_id})
        return record_id

    async def patch_job(self,record_id,values):
        await self.sdk.storage_update_async(record_id,values,patch=True)

    async def delete_job(self,record_id):await self.sdk.storage_delete_async(record_id=record_id)
    async def delete_target(self,record_id):await self.sdk.storage_delete_async(record_id=record_id)

    async def save_target(self,record_id,value):
        record_id=record_id or uuid.uuid4().hex
        data=value.model_dump()
        await self.sdk.storage_insert_async(record_id,'scheduler_channel_targets',
                                            {'id':record_id,'kind':'targets','channel_id':data['channel_id'],'data':data})
