"""Scheduler projection of the public publishers TaskView contract."""
TASK_STATES = {'queued': 'pending', 'running': 'publishing', 'succeeded': 'published',
               'failed': 'failed', 'cancelled': 'cancelled', 'interrupted': 'interrupted',
               'needs_human': 'needs_human'}
TERMINAL_TASK_STATES = frozenset(TASK_STATES) - {'queued', 'running'}
TARGET_PRIORITY = ('needs_human', 'publishing', 'pending', 'failed', 'interrupted', 'cancelled', 'published')
# Public publisher rejections confirmed to occur before task persistence. Other
# failures may follow acceptance and must be reconciled through TaskView first.
ADMISSION_REJECTIONS = frozenset({
    'DOMAIN_STARTING', 'ACCOUNT_BUSY', 'ACCOUNT_NOT_FOUND', 'ACCOUNT_DELETING',
    'INVALID_INPUT', 'QUEUE_FULL', 'PACKET_INVALID', 'PACKET_MODE_UNSUPPORTED',
    'PLATFORM_INVALID', 'PLATFORM_TITLE_LIMIT', 'PLATFORM_VISIBILITY_UNSUPPORTED',
})


class RetryLinkPending(ValueError):
    """A persisted retry child is visible before its parent's forward link."""


def validate_task(task, *, job_id=None, platform=None, account_key=None):
    if not isinstance(task, dict) or task.get('kind') != 'publish':
        raise ValueError('发布任务必须是 publish 类型的 TaskView')
    for key in ('task_id', 'job_id', 'platform', 'account_key'):
        if not isinstance(task.get(key), str) or not task[key]:
            raise ValueError(f'发布 TaskView 缺少有效 {key}')
    if task.get('status') not in TASK_STATES:
        raise ValueError(f'未知发布任务状态: {task.get("status")}')
    for key in ('retry_of','retry_task_id'):
        if task.get(key) is not None and (not isinstance(task[key],str) or not task[key]):
            raise ValueError(f'TaskView {key} 必须是非空字符串或 null')
    for key, expected in (('job_id', job_id), ('platform', platform), ('account_key', account_key)):
        if expected is not None and task[key] != expected:
            raise ValueError(f'发布 TaskView {key} 与派发身份不符')
    return task


def merge_task(previous, task):
    validate_task(task)
    if previous.get('task_id') == task['task_id']:
        if previous.get('task_status') in TERMINAL_TASK_STATES and task['status'] not in TERMINAL_TASK_STATES:
            return previous
        if float(previous.get('task_updated_at') or 0) > float(task.get('updated_at') or 0):
            return previous
    return {**previous, 'task_id': task['task_id'], 'task_status': task['status'],
            'dispatch_state': 'confirmed',
            'status': TASK_STATES[task['status']], 'account_key': task['account_key'],
            'account_name': task.get('account_name') or previous.get('account_name', ''),
            'task_updated_at': task.get('updated_at'), 'finished_at': task.get('finished_at'),
            'retry_of':task.get('retry_of'),'retry_task_id':task.get('retry_task_id'),
            'retry':task.get('retry'),
            'result': task.get('result'), 'detail': str(task.get('message') or '')[:500]}


def aggregate(targets):
    states = {target['status'] for target in targets.values()}
    unknown = states - set(TARGET_PRIORITY)
    if unknown:
        raise ValueError(f'未知发布目标状态: {sorted(unknown)}')
    return next((state for state in TARGET_PRIORITY if state in states), 'pending')
