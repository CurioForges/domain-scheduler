"""Read-only aggregates over scheduler-owned job records."""
import math
import time
from collections import Counter
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError


JOB_STATES = ('idle', 'queued', 'running', 'succeeded', 'failed', 'cancelled')
PUBLISH_STATES = ('waiting_pipeline', 'blocked_pipeline', 'pending', 'publishing',
                  'published', 'failed', 'discarded', 'needs_human', 'cancelled', 'interrupted')
FILTER_FIELDS = ('task_type', 'channel_id', 'target_lang')


def _timestamp(value, name):
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f'{name} 必须是 Unix 秒时间戳')
    if not math.isfinite(value) or value < 0:
        raise ValueError(f'{name} 必须是有限的非负 Unix 秒时间戳')
    try:
        datetime.fromtimestamp(value, timezone.utc)
    except (OverflowError, OSError, ValueError) as error:
        raise ValueError(f'{name} 超出日期范围') from error
    return float(value)


class StatisticsQuery:
    def __init__(self, data, kind):
        if not isinstance(data, dict):
            raise ValueError('统计参数必须是对象')
        allowed = {*FILTER_FIELDS, 'from_ts', 'to_ts'}
        if kind == 'trends':
            allowed.update(('bucket', 'timezone'))
        if kind == 'breakdown':
            allowed.add('group_by')
        if kind == 'publish_stats':
            allowed.add('platform')
        unknown = set(data) - allowed
        if unknown:
            raise ValueError(f'未知统计参数: {", ".join(sorted(unknown))}')
        self.as_of = time.time()
        self.filters = {}
        for field in FILTER_FIELDS:
            if field in data:
                if not isinstance(data[field], str) or not data[field].strip():
                    raise ValueError(f'{field} 必须是非空字符串')
                self.filters[field] = data[field].strip()
        self.zone_name = data.get('timezone', 'Asia/Shanghai')
        if not isinstance(self.zone_name, str):
            raise ValueError('timezone 必须是 IANA 时区名')
        try:
            self.zone = ZoneInfo(self.zone_name)
        except (ZoneInfoNotFoundError, ValueError) as error:
            raise ValueError('timezone 必须是有效的 IANA 时区名') from error
        self.bucket = data.get('bucket', 'day')
        if self.bucket not in ('hour', 'day'):
            raise ValueError('bucket 必须是 hour 或 day')
        self.group_by = data.get('group_by', 'task_type')
        if self.group_by not in FILTER_FIELDS:
            raise ValueError('group_by 必须是 task_type、channel_id 或 target_lang')
        self.platform = data.get('platform')
        if self.platform is not None:
            if not isinstance(self.platform, str) or not self.platform.strip():
                raise ValueError('platform 必须是非空字符串')
            self.platform = self.platform.strip()
        default_start = 0
        if kind == 'trends':
            today = datetime.fromtimestamp(self.as_of, self.zone).replace(
                hour=0, minute=0, second=0, microsecond=0)
            default_start = (today - timedelta(days=6)).timestamp()
        self.start = _timestamp(data.get('from_ts', default_start), 'from_ts')
        self.end = _timestamp(data.get('to_ts', self.as_of), 'to_ts')
        if self.start >= self.end:
            raise ValueError('from_ts 必须小于 to_ts')
        # Bound empty bucket expansion before reading storage.
        if kind == 'trends':
            seconds = 3600 if self.bucket == 'hour' else 86400
            if (self.end - self.start) / seconds > 1000:
                raise ValueError('趋势时间范围最多允许 1000 个桶')

    def contains(self, value):
        return value is not None and self.start <= value < self.end

    def metadata(self, time_basis='created_at'):
        return {'as_of': self.as_of, 'scope': 'retained_jobs', 'unit': 'jobs',
                'filters': self.filters,
                'time_range': {'from_ts': self.start, 'to_ts': self.end,
                               'interval': '[from_ts,to_ts)', 'basis': time_basis}}


def job_counts(rows):
    counts = Counter(row['status'] for row in rows)
    unknown = set(counts) - set(JOB_STATES)
    if unknown:
        raise ValueError(f'任务记录包含未知状态: {sorted(unknown)}')
    finished = counts['succeeded'] + counts['failed']
    return {'total': len(rows), 'by_status': {key: counts[key] for key in JOB_STATES},
            'success_rate': counts['succeeded'] / finished if finished else None}


def stats(rows, query):
    active = [{key: row.get(key) for key in
               ('job_id', 'task_type', 'channel_id', 'target_lang', 'priority',
                'progress', 'progress_message', 'started_at')}
              for row in rows if row['status'] == 'running']
    return {**query.metadata(), **job_counts(rows), 'running_jobs': active,
            'concurrency': 1}


def breakdown(rows, query):
    groups = {}
    for row in rows:
        key = row.get(query.group_by) or ''
        groups.setdefault(key, []).append(row)
    items = []
    for key, jobs in sorted(groups.items()):
        duration = sum(float(row.get('video_duration_sec') or 0)
                       for row in jobs if row['status'] == 'succeeded')
        items.append({'value': key, **job_counts(jobs),
                      'successful_video_duration_sec': duration})
    return {**query.metadata(), 'group_by': query.group_by, 'groups': items}


def trends(rows, query):
    # Step in UTC so repeated/missing local hours at DST boundaries are unambiguous.
    local = datetime.fromtimestamp(query.start, query.zone)
    local = local.replace(minute=0, second=0, microsecond=0)
    if query.bucket == 'day':
        local = local.replace(hour=0)
    cursor = local.astimezone(timezone.utc)
    buckets = []
    while cursor.timestamp() < query.end:
        if len(buckets) >= 1000:
            raise ValueError('趋势时间范围最多允许 1000 个桶')
        if query.bucket == 'day':
            next_cursor = (cursor.astimezone(query.zone) + timedelta(days=1)).astimezone(timezone.utc)
        else:
            next_cursor = cursor + timedelta(hours=1)
        buckets.append({'start_ts': max(cursor.timestamp(), query.start),
                        'end_ts': min(next_cursor.timestamp(), query.end),
                        'label': cursor.astimezone(query.zone).isoformat(),
                        'created': 0, 'completed': 0, 'succeeded': 0,
                        'failed': 0, 'cancelled': 0})
        cursor = next_cursor
    from bisect import bisect_right
    starts = [bucket['start_ts'] for bucket in buckets]
    for row in rows:
        created = row.get('created_at')
        if query.contains(created):
            buckets[bisect_right(starts, created) - 1]['created'] += 1
        ended = row.get('ended_at')
        if row['status'] in ('succeeded', 'failed', 'cancelled') and query.contains(ended):
            bucket = buckets[bisect_right(starts, ended) - 1]
            bucket['completed'] += 1
            bucket[row['status']] += 1
    for bucket in buckets:
        denominator = bucket['succeeded'] + bucket['failed']
        bucket['success_rate'] = bucket['succeeded'] / denominator if denominator else None
    return {**query.metadata('created_at / current terminal ended_at'),
            'bucket': query.bucket, 'timezone': query.zone_name, 'buckets': buckets}


def _publish_state(status, job):
    if status not in PUBLISH_STATES[2:]:
        raise ValueError(f'任务记录包含未知发布状态: {status}')
    if status == 'pending' and job['status'] != 'succeeded':
        return 'blocked_pipeline' if job['status'] in ('failed', 'cancelled') else 'waiting_pipeline'
    return status


def publish_stats(rows, query):
    jobs = Counter()
    platforms = {}
    unresolved = 0
    for row in rows:
        if not (row.get('pipeline_params') or {}).get('publish_to_platform'):
            continue
        targets = (row.get('publish_payload') or {}).get('targets') or {}
        if query.platform is not None and query.platform not in targets:
            continue
        jobs[_publish_state(row.get('publish_status') or 'pending', row)] += 1
        if not targets:
            unresolved += 1
        for platform, target in targets.items():
            if query.platform is not None and platform != query.platform:
                continue
            state = _publish_state(target.get('status') or 'pending', row)
            # Discard is currently persisted at job level, not on each target.
            if row.get('publish_status') == 'discarded' and state != 'published':
                state = 'discarded'
            platforms.setdefault(platform, Counter())[state] += 1
    def totals(counter):
        return {'total': sum(counter.values()),
                'by_status': {state: counter[state] for state in PUBLISH_STATES}}
    return {**query.metadata(), 'platform': query.platform,
            'jobs': totals(jobs), 'jobs_without_resolved_targets': unresolved,
            'targets': {'unit': 'platform_targets',
                        'total': sum(sum(counts.values()) for counts in platforms.values()),
                        'by_platform': [{'platform': platform, **totals(counts)}
                                        for platform, counts in sorted(platforms.items())]}}
