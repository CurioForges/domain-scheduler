# Node 发布域契约对齐

## 约束

完整发布内容包保持原样：主视频、原版、字幕、分 P 字幕、封面、章节等均保留。
平台实际消费范围由 publishers 域处理。scheduler 不按平台裁剪内容，不直读发布域私有分类。
本轮不重启服务、不实际投稿、不自动重试已有失败任务。

## 改造清单

1. 账号解析经 `publishers.accounts`，使用公开 AccountView，拒绝不明确的裸账号匹配。
2. 发布仍调用 `publishers.publish({job_id,packet})`，消费返回 TaskView 并持久化 task_id。
3. 对目标逐个记账；以 task_id、job_id、platform、account_key 核对回流身份。
4. 受理返回与终态回流共用状态合并规则，防止回流被迟到的 pending 写入覆盖。
5. 对账优先按已保存 task_id 查询 `publishers.tasks`，不把有限列表中未出现当作任务不存在。
6. 保留 needs_human/cancelled/interrupted；待人工核验禁止常规重试。
7. 显式重试仅派发未成功、未活动且无需人工核验的目标；已有成功目标保持成功。
8. 发布统计和前端同步新增状态；管线成功与发布结果仍分离。

## 状态映射

queued → pending；running → publishing；succeeded → published；
failed/cancelled/interrupted/needs_human 原样保留。
needs_human 不能走 scheduler 常规重发，也不能换 job_id 绕过发布域幂等。
发布域显式 publish_retry 可以按 retry.allowed 安全资格创建后继；
scheduler 仅通过公开 TaskView 的双向链跟踪该后继，不触发重试、不解除旧任务终态。

明确回执的业务 data.code 为受理前拒绝（例如 QUEUE_FULL、ACCOUNT_DELETING、
PACKET_INVALID、PACKET_MODE_UNSUPPORTED、PLATFORM_INVALID、PLATFORM_TITLE_LIMIT、
PLATFORM_VISIBILITY_UNSUPPORTED）时，记为 failed，修正条件后由用户手动重试。
不根据异常文本推测错误码；DOMAIN_CLOSING、STORE_LIMIT、存储与传输故障等不能据此证明未受理，
仍先查询 TaskView，无法确认则保留待核验状态。

按目标记录发布 TaskView 的 task_id、task_status、account_key、时间及结果。
同目标旧任务的迟到回流不得覆盖已登记的新任务；同任务旧快照不得覆盖较新终态。
多目标聚合优先级为 needs_human、publishing、pending、failed、interrupted、cancelled、published。

Durable scheduler.publish_retry_linked 接收 {job_id,platform,task_id,retry_of}，
发布域在双向链持久化后通知，失败补发通知。按原任务精确查询并跟随 retry_task_id，
核验同 job/platform/account_key 与反向 retry_of；缺失、循环、非法分支明确拒绝。
先到的新终态回流同样核验链再接纳，不因 task_id 变化直接丢弃合法后继。

## 验收边界

先完成源码与接口对齐、语法和宪法检查；不把这些检查称为真实平台发布验收。
加载前确认任务状态并协调服务操作。实际投稿须遵循用户后续指令。
