# scheduler 原生域

入口：`python -m domains.scheduler`，直接使用 AtelierDomain SDK。

本域拥有任务队列、状态机、业务重试、URL 去重、恢复及发布状态。通过本域 `scheduler.pipeline_registry_update` 接收管线拥有方的 Durable 完整声明，按 owner_epoch/revision 原子替换；上游恢复通过 `pipelines.consumer_ready` 重放。

## 任务来源及展示信息

`scheduler.create` 和 `scheduler.submit` 的顶层来源字段二选一：
`video_url` 或 `source_file: {owner, virtual_path}`。调用方传入已导入文件的 C4 引用。
本地任务的记录和任务视图使用空字符串作为 `video_url`，并保留原 `source_file`。
首次执行和重试均通过 `pipelines.<task_type>` 的 `row` 透传该引用。去重继续按管线声明匹配 URL。

三个可选的顶层展示字段：

| 字段 | 校验与规范化 | 含义 |
| --- | --- | --- |
| `title` | string/null，去首尾空白，最多 1000 字符 | 探测到的源视频标题 |
| `thumbnail` | string/null，去首尾空白，空串或有效 HTTP/HTTPS URL，最多 4096 字符 | 源封面链接，不接收任意本地文件路径 |
| `source_duration_sec` | number/null，有限非负秒数，拒绝 bool，存为浮点数 | 源视频时长 |

未提供／null 不写入覆盖；新记录默认 title/thumbnail 为空串，source_duration_sec 为 null。
这些值随 scheduler_jobs 通过内核 SDK 持久化，`scheduler.list` / `scheduler.get` / submit 返回的任务对象
直接在顶层携带；不存在单独 Web 缓存。它们只供来源展示，不替代有效性探测，不改变发布内容标题。
`video_duration_sec` 保持原有含义：管线成功产出的成片时长，不用源时长预填。

URL 去重命中时仍返回原 job_id/status，不改执行参数和运行状态；仅用本次明确提供的源信息
补齐原记录缺失的展示字段，不覆盖已有非空标题、封面或已知源时长，不自动重跑任务。
已有任务不会在本次代码改造中批量回填；若需回填应由明确的用户操作提供真实探测数据。
参数校验失败通过 SDK 的 execution_failed（handler_exception + reason）明确返回。

已有任务补录使用 Durable `scheduler.source_metadata_update`，输入为
`{job_id, video_url, title?, thumbnail?, source_duration_sec?}`。
video_url 必须与该任务原 URL 精确匹配（去首尾空白后比较），防止异步探测结果写到错误来源。
三个字段沿用上述校验；至少提供一个非 null 字段，非 null 字段按本次提供值更新。
只写这三个展示字段和 updated_at，不改变 status、attempt、执行参数、发布信息或执行记录，
不创建任务、不加入队列、不调用管线或模型，也不将补录当作 submit/retry。
返回 `{job_id,video_url,title,thumbnail,source_duration_sec}`，同时发送现有 job.changed SSE 通知。
调用方应使用真实来源探测结果；本入口本身不执行来源探测。

创建/提交直接调用 `pipelines.validate`。worker 经 `pipelines.<task_type>` 发起执行，显式传入 job_id、attempt、row、params。返回 `{job_id,attempt,execution_id,outcome,error,result}` 必须匹配本次任务和内核调用 message_id。处理器不按来源域设置白名单，保留业务状态、参数、版本、身份及幂等校验。

取消直接调用 `pipelines.cancel`。超时及关闭时请求协作取消并等待原消息终态后再释放等待资源；pipeline 内部只有实际线程退出后才交接全局执行槽。`ATELIER_TASK_TIMEOUT_SECONDS` 为现有执行超时配置名，默认 86400 秒，不代表存在 task 域。

成功状态、结果指标及 checkpoint_cleanup_pending 同次持久化后，调用 `pipelines.cleanup(reason=succeeded,execution_id=...)`。清理失败独立重试，不改变成功终态；失败与取消保留检查点。任务删除调用 `pipelines.cleanup(reason=deleted)`。进度由管线直接调用 `scheduler.progress`，拒绝旧 attempt 和非 running 状态。

任务详情只经 Kernel StorageQuery 读取 pipelines_execution_runs，取当前 attempt 最新执行。列表批量读取一次审计并按 job_id/attempt 聚合，保持排序，窗口达到 10000 条时显式失败。没有旧 task 审计或日报设置的读取兼容分支。日报排产参数由 schedule_due 的 pipeline_params 显式传入。

发布目标解析、内容包构建、逐目标去重与发布结果聚合仍属于本域；跨域只通过内核消息和 SDK 存储契约，不导入管线或其他域实现。

账号通过 `publishers.accounts` 的公开 AccountView 解析，不读取发布域私有账号分类。
派发 `publishers.publish({job_id,packet})` 后消费 TaskView，在本任务 `publish_payload.targets[platform]`
记录 task_id、task_status、account_key、task_updated_at、finished_at、result 和 detail；
保留已有 account/account_name 字段供展示。TaskView 时间与任务 published_at 均为 Unix 秒。
受理返回与终态回流按 job_id/platform/account_key/task_id 核验，按 job 串行合并状态，
避免迟到的受理响应覆盖终态。不同 job 的发布受理互不占用这把锁。

回流 `scheduler.publish_finished` 必须包含 job_id、platform、task_id、task_status、ok、detail；
ok 必须与 task_status=succeeded 一致。scheduler 按 task_id 查询公开 TaskView 后记账，
旧 task_id 的迟到结果不会覆盖已经登记的新任务。重启对账同样优先精确查询已保存的 task_id。
没有 task_id 时才查询公开 tasks 列表发现遗漏受理记录；500 条窗口已满则明确报告无法安全对账，
不把列表中没出现当作任务不存在，不直接重发。查询失败保留原状态，并记录对账未完成。

queued/running/succeeded 映射为 pending/publishing/published，
failed/cancelled/interrupted/needs_human 保留原状态。
多目标聚合顺序为 needs_human、publishing、pending、failed、interrupted、cancelled、published。
needs_human 不接受 scheduler 常规重试或更换 job_id 绕过去重。
发布域可以在其安全资格允许时，通过显式 `publishers.publish_retry` 创建后继；
scheduler 只跟踪已核验的后继，不调用此重试入口，也不改变旧任务终态。
新消息可以显式重试 failed/cancelled/interrupted 目标；成功与已受理的活动目标不重发。
受理回执丢失时先查询发布任务确认；仍无法确定时保留 needs_human，避免不明确的重复投稿。
完整内容包不按平台裁剪，具体上传哪些文件与字段由 publishers 域消费。

### 显式发布重试链

TaskView 的 retry_of/retry_task_id 为字符串或 null，retry={allowed,reason} 由发布域维护。
本域在目标投影中保留这些字段，精确查询已绑定任务后沿 retry_task_id 跟随后继，
核验每跳 job_id、platform、account_key 以及 child.retry_of=parent.task_id 的正反链接。
循环、身份不符、缺失记录或超过 256 跳会明确报错，不截断后冒充已确认结果。
完整 packet/mode 不变由发布域创建链时保证，scheduler 不读取其私有存储。

新增 Durable `scheduler.publish_retry_linked`，业务数据为
`{job_id,platform,task_id:新任务ID,retry_of:原任务ID}`。
发布域在新旧链接持久化后发送；失败由发布域补发该通知，不重复新建任务。
本入口核验公开 TaskView 后更新到当前后继并发出原有 job.changed 通知，不创建任务或重试。
新任务终态仍走原 publish_finished；若它先于链接通知到达，也必须核验完整后继关系后接纳。
链接写入短暂不一致仅做最多三次、间隔 0.1 秒的通知内核验，仍失败明确报错供补发，
不新增周期轮询。重复祖先通知和迟到旧回流不会覆盖已跟踪的新任务。

## 只读统计处理器

四个入口直接读取 scheduler 自有 `scheduler_jobs`，共用 `statistics.py` 的聚合逻辑。
不调用任务列表、不读取管线步骤或输出、不修改任务、不新增统计持久表。
调用方使用原生 SDK `request('scheduler.stats', 'Ephemeral', data={})` 等方式查询。
处理器不按消息来源设置白名单。

四个统计入口共用启动完成信号：若请求在处理器注册后、boot/reconcile 完成前到达，
会异步等待本次启动完成后再读存储，不将短暂启动窗口作为统计读取失败。
启动异常、取消或完成前关闭会释放等待方并明确报错；请求超时／取消仍沿用 SDK 契约，
单个统计请求的取消不会取消共享启动流程。停止后的统计请求明确失败。
其他命令的 ready 检查保持原样；不增加状态轮询或业务 ready 通知入口。

| 处理器 | 专用参数 | 返回内容 |
| --- | --- | --- |
| `scheduler.stats` | 无 | `total`、`by_status`、`success_rate`、`running_jobs`、`concurrency=1` |
| `scheduler.trends` | `bucket: hour\|day`，默认 day；`timezone`，默认 Asia/Shanghai | `buckets`：时间边界、带时区 label、新建数、完成数、成功/失败/取消数及成功率；缺数据的桶补零 |
| `scheduler.breakdown` | `group_by: task_type\|channel_id\|target_lang`，默认 task_type | `groups`：分组值、任务数、各状态数量、成功率、成功任务的 `successful_video_duration_sec` |
| `scheduler.publish_stats` | 可选 `platform`，只匹配已解析目标的平台键 | `jobs` 任务发布统计、`jobs_without_resolved_targets`、`targets.total` 与 `targets.by_platform` 逐目标统计 |

公共参数：可选精确匹配的 `task_type`、`channel_id`、`target_lang`；
可选 Unix 秒时间戳 `from_ts`、`to_ts`，采用左闭右开区间 `[from_ts,to_ts)`。
不接受未知参数、空字符串过滤条件、非法时间范围、非法分组或时区。
`trends` 默认从本地今天零点前六天到查询时刻，其余默认从 Unix 起点到查询时刻。
趋势最多返回 1000 个桶；小时按真实经过的小时切分，天按所选时区的自然日切分。
范围的首尾桶可能不满一小时／天，以 `start_ts/end_ts` 为准。

所有结果包含 `as_of`（请求开始时间，并非跨请求事务快照）、`scope: retained_jobs`、
`unit: jobs`、`filters`、`time_range`。除趋势外，时间筛选均基于任务 `created_at`；
运行任务摘要也遵循当前筛选范围。缺少频道等分组值用空字符串表示。
`by_status` 固定包含 idle/queued/running/succeeded/failed/cancelled 六项。
成功率为 `[0,1]` 小数：`succeeded / (succeeded + failed)`，无有效分母返回 null。

趋势中 `created` 按 `created_at` 计数；`completed` 按当前终态的 `ended_at` 计数，
且等于 succeeded + failed + cancelled。两者独立入桶，完成计数不要求创建时间也在范围内。
每个 job_id 只算一个任务，不累计旧 attempt 的成功／失败事件；
重试会更新当前状态，因此趋势反映当前保留记录，而非不可变的历史事件序列。
删除任务会减少相关统计。第一版不提供平均排队时间或单次执行耗时。

发布统计只纳入 `pipeline_params.publish_to_platform` 为真的任务。
任务发布状态与各平台目标分别计数；多个平台目标可属于同一个任务。
发布状态固定包含：

- `waiting_pipeline`：pending 且管线仍待启动／排队／运行；
- `blocked_pipeline`：pending 且管线失败／取消；
- `pending`：管线成功，发布仍 pending；当前记录无法进一步区分尚未投递与已投递等待处理；
- `publishing`：只有存储明确标记 publishing 才计入，不从 pending 推断；
- `published`、`failed`、`discarded`：对应已记录的发布终态。
- `needs_human`：外部结果不明／需要人工核验，禁止常规重试；
- `cancelled`、`interrupted`：发布取消／进程中断，可通过正式发布重试入口显式重试。

任务级 discarded 会把尚未发布成功的目标按 discarded 展示，保留已 published 目标。
没有解析到目标的发布任务只计入任务统计，不凭空生成平台目标。
按 platform 筛选后，`jobs` 为包含该平台目标的任务数，其状态仍为任务整体聚合状态；
`targets` 仅统计指定平台，因此两者状态可能不同。

示例：`scheduler.stats` 使用 `{}` 返回当前所有保留任务的概览。
`scheduler.trends` 使用以下参数返回最近七个自然日范围内的视频管线任务趋势：

```json
{"bucket":"day","timezone":"Asia/Shanghai","task_type":"video_translate"}
```

存储查询仍通过 Kernel SDK，沿用现有 10000 条安全窗口：达到窗口时显式报错，
不会把截断数据当作全量统计。尚未增加分页能力或跨请求缓存。
