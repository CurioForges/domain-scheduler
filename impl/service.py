"""scheduler 域服务 —— 任务队列/状态机/worker(旧 manager.PipelineManager 的移植)。

语义逐条对齐旧实现(business logic 不变):
  · create_job → **idle**(空闲待启,不自动跑;避免重启对账误当排队任务拉起);
    仅声明了 dedup_by_video_url 的管线按 video_url 幂等去重(旧规:仅视频管线)
  · start_job → 置 queued + 入内存队列;重复入队 409 语义(此处抛 ValueError)
  · 单 worker 串行;worker 取到后**只跑仍是 queued 的任务**(取消/退出队列/删除
    的过期队列项一律跳过——兜住 asyncio 队列无法中段删除的残留元组)
  · 重启对账:遗留 running → failed(提示重新启动);遗留 queued → 按 created_at
    升序自动归队;每进程各一次
  · 状态写点:running 写 started_at,终态写 ended_at;运行前重置发布态为 pending
  · 协作式取消:queued 直接 cancelled;running 置探针由 runner 检查

新系统增量(不改业务,只加广播):
  · 状态流转同时发布 scheduler/job/status_changed(持久);进度发 job/progress(遥测)
  · 分发查任务类型注册表(registry)——管线可插拔的落点
"""

from __future__ import annotations

import asyncio
import json
import time
import uuid
from typing import Any, Optional

from atelier_core.core import logger
from atelier_core.core import Window
from atelier_core.core.storage import StorageHub, StoreWindow
from .. import registry
from ..header import (JobDeleted, JobProgress, JobPublishState, JobStatusChanged,
                      RunCancel, RunRequested)
from ..schema import ChannelTargets, _norm_target

_TABLE = "scheduler_jobs"
_TARGETS_TABLE = "scheduler_channel_targets"
_JSON_COLS = ("publish_payload", "pipeline_params", "post_submit_pending")


class JobStatus:
    IDLE = "idle"
    QUEUED = "queued"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    CANCELLED = "cancelled"

_TERMINAL = (JobStatus.SUCCEEDED, JobStatus.FAILED, JobStatus.CANCELLED)


class JobSchedulerService:
    """任务的一生:建立(idle)→ 启动(queued)→ worker(running)→ 终态。"""

    def __init__(self, bus_win: Window, hub: StorageHub, store_win: StoreWindow,
                 publish_service: Any = None, task_process: Any = None) -> None:
        self._bus = bus_win
        self._hub = hub
        self._store = store_win
        self._publish = publish_service   # 发布出闸(publish_service,可空=不发布)
        self._queue: asyncio.Queue[str] = asyncio.Queue()
        self._pending: set[str] = set()
        self._active_job_id: str | None = None
        self._lock = asyncio.Lock()
        self._create_lock = asyncio.Lock()   # 建任务串行化:并发同 URL 命令的 dedup 不races
        # 执行交接期物:_run_one 发 run_requested 后 await 此处期物,on_job_finished 落
        # 终态并置结果放行 worker(单串行 worker 任意时刻至多一个在等)
        self._finished: dict[str, asyncio.Future] = {}
        self._running_reconciled = False
        self._queued_reconciled = False
        self._pub_reconciled = False
        # task 执行进程起停(组装点注入鸭子型控制器:async ensure()/stop();None=本地
        # 线程池形态,零起停)。起停归 scheduler(队列语义拥有者)——派发前 ensure 懒
        # 拉起,批尾队列排空即 stop 回收(README「task 执行进程」节)。
        self._task_proc = task_process
        self._idle_task: asyncio.Task | None = None

    # ── 行访问(JSON 列自动(反)序列化)────────────────────────────────────────

    @staticmethod
    def _decode(row: dict[str, Any]) -> dict[str, Any]:
        out = dict(row)
        for col in _JSON_COLS:
            raw = out.get(col)
            out[col] = json.loads(raw) if raw else None
        return out

    async def get_job(self, job_id: str) -> dict[str, Any] | None:
        rows = await self._hub.read(_TABLE, where="job_id = ?", params=(job_id,), limit=1)
        return self._decode(rows[0]) if rows else None

    async def find_by_video_url(self, video_url: str) -> dict[str, Any] | None:
        rows = await self._hub.read(_TABLE, where="video_url = ?", params=(video_url,),
                                    order_by="created_at DESC", limit=1)
        return self._decode(rows[0]) if rows else None

    async def _update(self, job_id: str, **cols: Any) -> None:
        for c in _JSON_COLS:
            if c in cols and not isinstance(cols[c], str):
                cols[c] = json.dumps(cols[c], ensure_ascii=False) if cols[c] else ""
        cols["updated_at"] = time.time()
        rows = await self._hub.read(_TABLE, where="job_id = ?", params=(job_id,), limit=1)
        if not rows:
            raise ValueError(f"任务不存在: {job_id}")
        await self._store.update_row(_TABLE, rows[0]["id"], cols)

    # ── 状态写点(与旧 update_job_status 语义一致 + 总线广播)─────────────────

    async def _set_status(self, job_id: str, status: str, error_msg: str | None,
                          task_type: str = "") -> None:
        cols: dict[str, Any] = {"status": status, "error_msg": error_msg or ""}
        now = time.time()
        if status == JobStatus.RUNNING:
            row = await self.get_job(job_id)
            if row and not row.get("started_at"):
                cols["started_at"] = now
        if status in _TERMINAL:
            cols["ended_at"] = now
        await self._update(job_id, **cols)
        await self._bus.publish("scheduler/job/status_changed", JobStatusChanged(
            job_id=job_id, status=status, task_type=task_type))

    async def _report_progress(self, job_id: str, percent: float, message: str) -> None:
        await self._update(job_id, progress=percent, progress_message=message[:128])
        await self._bus.publish("scheduler/job/progress", JobProgress(
            job_id=job_id, stage=message[:64], percent=percent))

    # ── 建立与启动(旧 create_job / start_pipeline 语义)──────────────────────

    async def create_job(self, *, video_url: str, target_lang: str = "zh",
                         priority: int = 5, pipeline_params: dict | None = None,
                         task_type: str = "video_translate") -> dict[str, Any]:
        entry = registry.get(task_type)              # 未注册类型:立即显式失败
        vu = video_url.strip()
        if entry.dedup_by_video_url:
            existing = await self.find_by_video_url(vu)
            if existing is not None:
                return {"job_id": existing["job_id"], "status": existing["status"],
                        "deduped": True}
        params = dict(pipeline_params or {})
        channel_id = str(params.pop("channel_id", "") or "").strip()
        # 发布合集**父级**定格进 pp(自动+手动统一在此处;后续改频道名不影响已建任务):
        # 频道 collection_name 覆盖 | 频道名。子级 subcollection(源视频 series)在发布时由内容包携带。
        # 视频自带的源分组只作子级、不覆盖父级。已显式带 collection 的(如手动指定)不覆盖。
        if channel_id and not params.get("collection"):
            crows = await self._hub.read("daemons_channels", where="channel_id = ?",
                                         params=(channel_id,), limit=1)
            if crows:
                coll = (str(crows[0].get("collection_name") or "").strip()
                        or str(crows[0].get("channel_name") or "").strip())
                if coll:
                    params["collection"] = coll
        job_id = str(uuid.uuid4())
        now = time.time()
        # 建任务时定格发布目标快照(publish_payload.targets,pending 占位):前端
        # 从建立起就能看到"将发到哪";出闸仍现读现解析并以实发覆盖。解析不到
        # (如频道尚未绑定)不阻塞建任务——出闸处才显式失败,这里只留空。
        publish_payload = ""
        if params.get("publish_to_platform") and self._publish is not None:
            try:
                snap = await self._publish.targets_snapshot({
                    "job_id": job_id, "pipeline_params": params,
                    "channel_id": channel_id})
                publish_payload = json.dumps({"targets": snap}, ensure_ascii=False)
            except Exception as exc:  # noqa: BLE001 — 快照失败不阻塞建任务
                # 建任务时的目标快照只是"将发到哪"的预览;定格不了(如频道未绑定=
                # 预期态)不是告警事件——出闸处现读现解析才是真失败点。故记 INFO。
                logger.info("发布目标暂未定格(建任务不阻塞,出闸时现读现解析)"
                            "job=%s:%s", job_id[:8], exc,
                            layer="SCHEDULER", component="Scheduler")
        await self._store.insert_row(_TABLE, {
            "job_id": job_id, "video_url": vu, "task_type": task_type,
            "target_lang": target_lang.strip(),
            "status": JobStatus.IDLE,
            "priority": priority,
            "pipeline_params": json.dumps(params, ensure_ascii=False) if params else "",
            "channel_id": channel_id,
            "publish_payload": publish_payload,
            "created_at": now, "updated_at": now,
        })
        logger.info("任务已建立 job=%s type=%s url=%s(idle,待启动)",
                    job_id[:8], task_type, vu[:60],
                    layer="SCHEDULER", component="Scheduler")
        return {"job_id": job_id, "status": JobStatus.IDLE, "deduped": False}

    async def start_job(self, job_id: str) -> dict[str, Any]:
        await self._reconcile_stale_running_once()
        await self._reconcile_orphaned_queued_once(exclude_job_id=job_id)
        row = await self.get_job(job_id)
        if row is None:
            raise ValueError(f"任务不存在: {job_id}")
        if row["status"] == JobStatus.RUNNING:
            raise ValueError("任务正在执行中")
        async with self._lock:
            if job_id in self._pending:
                raise ValueError("任务已在队列中")
            self._pending.add(job_id)
            position = len(self._pending)
        await self._set_status(job_id, JobStatus.QUEUED, None, row["task_type"])
        await self._queue.put(job_id)
        return {"ok": True, "job_id": job_id, "queue_position": position,
                "active_job_id": self._active_job_id}

    async def cancel_job(self, job_id: str) -> dict[str, Any]:
        """queued → 直接 cancelled(worker 跳过);running → 发 cancel_signal 让 task 协作取消。"""
        row = await self.get_job(job_id)
        if row is None:
            raise ValueError(f"任务不存在: {job_id}")
        if row["status"] == JobStatus.QUEUED:
            async with self._lock:
                self._pending.discard(job_id)
            await self._set_status(job_id, JobStatus.CANCELLED, None, row["task_type"])
            return {"ok": True, "status": JobStatus.CANCELLED}
        if row["status"] == JobStatus.RUNNING:
            # 执行在 task 域:发信号,task 置本地取消标志,runner 探针命中即抛 JobCancelled
            await self._bus.publish("scheduler/job/cancel_signal", RunCancel(job_id=job_id))
        return {"ok": True, "status": row["status"], "cancel_requested": True}

    async def delete_job(self, job_id: str) -> dict[str, Any]:
        """删除任务行(从列表移除)。running 拒绝(协作取消是异步的,直接删会留下
        跑飞的 runner 写回已不存在的行);终态/queued/idle 均可删。queued 顺带出队。"""
        row = await self.get_job(job_id)
        if row is None:
            raise ValueError(f"任务不存在: {job_id}")
        if row["status"] == JobStatus.RUNNING:
            raise ValueError(f"运行中任务不可直接删除(请先取消): {job_id}")
        if row["status"] == JobStatus.QUEUED:
            async with self._lock:
                self._pending.discard(job_id)
        await self._store.delete(_TABLE, row["id"])
        # 跨域清理走消息(写权随目录):task 域订阅后清该 job 的检查点行
        await self._bus.publish("scheduler/job/deleted", JobDeleted(
            job_id=job_id, task_type=row["task_type"]))
        return {"ok": True, "deleted": job_id}

    # ── 重启对账(旧语义逐条保留)─────────────────────────────────────────────

    async def _reconcile_stale_running_once(self) -> None:
        if self._running_reconciled:
            return
        self._running_reconciled = True
        rows = await self._hub.read(_TABLE, where="status = ?",
                                    params=(JobStatus.RUNNING,))
        for r in rows:
            await self._set_status(
                r["job_id"], JobStatus.FAILED,
                "服务重载恢复:检测到遗留 running 状态,已自动标记失败,请重新启动任务",
                r["task_type"])
        if rows:
            logger.warning("检测到遗留 running 任务,已自动恢复为 failed count=%d",
                           len(rows), layer="SCHEDULER", component="Scheduler")

    async def _reconcile_orphaned_queued_once(self, exclude_job_id: str | None = None) -> None:
        if self._queued_reconciled:
            return
        self._queued_reconciled = True
        rows = await self._hub.read(_TABLE, where="status = ?",
                                    params=(JobStatus.QUEUED,),
                                    order_by="created_at ASC")
        requeued = []
        for r in rows:
            jid = r["job_id"]
            if jid == exclude_job_id or jid == self._active_job_id:
                continue
            async with self._lock:
                if jid in self._pending:
                    continue
                self._pending.add(jid)
            await self._queue.put(jid)
            requeued.append(jid)
        if requeued:
            logger.warning("检测到重载遗留 queued 任务,已自动归队 count=%d",
                           len(requeued), layer="SCHEDULER", component="Scheduler")

    async def _reconcile_pending_publishes_once(self) -> None:
        """发布态对账:publish_status 仍 pending 的 job,按 publishers_tasks(持久表)补齐终态。

        为什么需要:发布终态经 publishers/publish/finished 回流;若那条事件在子进程断连/重启
        窗口丢失(历史曾是 VOLATILE)、或曾被 republish 卡死,job 会永久停在 pending。
        publishers_tasks 是每个发布任务终态(done/failed)的**持久真相**,以它兜底补账。
        跨域**只读**(hub.read 全局开放,不违认知隔离);只在启动跑一次,不扰在途任务
        (在途=publishers_tasks 里是 running,不在 done/failed 集,故其目标维持 pending 不动)。"""
        if self._pub_reconciled:
            return
        self._pub_reconciled = True
        pend = await self._hub.read(_TABLE, where="publish_status = ?", params=("pending",))
        if not pend:
            return
        try:   # publishers 域的终态任务(跨域只读);status 是可滤列
            prows = await self._hub.read("publishers_tasks", kind="task",
                                         where="status IN (?, ?)", params=("done", "failed"))
        except Exception as exc:  # noqa: BLE001 — 表不存在/读失败不阻塞 worker 启动
            logger.warning("发布态对账:读 publishers_tasks 失败,跳过 err=%s", exc,
                           layer="SCHEDULER", component="Scheduler")
            return
        # job_id → {platform: (created_at, ok)},每平台取最新终态(两段式接力=last-writer,与运行时一致)
        by_job: dict[str, dict[str, tuple[float, bool]]] = {}
        for r in prows:
            d = r.get("data") or {}
            if d.get("kind") != "publish":
                continue
            jid, plat = str(d.get("job_id") or ""), str(d.get("platform") or "")
            if not jid or not plat:
                continue
            ct, ok = float(d.get("created_at") or 0), d.get("status") == "done"
            cur = by_job.setdefault(jid, {}).get(plat)
            if cur is None or ct >= cur[0]:
                by_job[jid][plat] = (ct, ok)
        healed = 0
        for job in pend:
            jid = job["job_id"]
            jrow = self._decode(job)
            payload = dict(jrow.get("publish_payload") or {})
            targets = dict(payload.get("targets") or {})
            for plat, (ct, ok) in (by_job.get(jid) or {}).items():
                ent = dict(targets.get(plat) or {})
                if ent.get("status") in ("published", "failed"):
                    continue   # 已有终态账(回流已落)→ 尊重,不覆盖
                ent["status"] = "published" if ok else "failed"
                targets[plat] = ent
            if not targets:
                continue
            statuses = [str(t.get("status") or "") for t in targets.values()]
            agg = ("pending" if "pending" in statuses
                   else "failed" if "failed" in statuses else "published")
            if agg == "pending":
                continue   # 仍有在途目标,保持 pending 不动
            cols: dict[str, Any] = {"publish_payload": {**payload, "targets": targets},
                                    "publish_status": agg}
            if agg == "published":
                cols["published_at"] = time.time()
            await self._update(jid, **cols)
            healed += 1
        if healed:
            logger.warning("发布态对账:%d 个 job 曾丢失/卡住终态,已按 publishers_tasks 补齐",
                           healed, layer="SCHEDULER", component="Scheduler")

    # ── worker(单例串行;分发查注册表)────────────────────────────────────────

    async def run_worker(self) -> None:
        """组装点 create_task 启动;启动即做一次重启对账。"""
        await self._reconcile_stale_running_once()
        await self._reconcile_orphaned_queued_once()
        await self._reconcile_pending_publishes_once()
        logger.info("scheduler worker 上岗(已注册管线:%s)",
                    ",".join(registry.registered()) or "无",
                    layer="SCHEDULER", component="Scheduler")
        while True:
            job_id = await self._queue.get()
            async with self._lock:
                self._pending.discard(job_id)
            try:
                await self._run_one(job_id)
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 — worker 永不因单任务而死
                logger.error("worker 执行异常 job=%s err=%s", job_id[:8], exc,
                             layer="SCHEDULER", component="Scheduler")

    async def _run_one(self, job_id: str) -> None:
        row = await self.get_job(job_id)
        if row is None or row["status"] != JobStatus.QUEUED:
            return                                    # 过期队列项(取消/退出/删除)跳过
        task_type = row["task_type"]
        # 运行前重置发布态(旧 worker 语义)
        await self._update(job_id, publish_status="pending", publish_error="",
                           published_at=None)
        await self._set_status(job_id, JobStatus.RUNNING, None, task_type)
        self._active_job_id = job_id
        # 执行交接:发 run_requested 给 task 域领取,await finished 期物(on_job_finished
        # 落终态后置结果)。串行不变——未回 finished 绝不取下一个。
        fut: asyncio.Future = asyncio.get_running_loop().create_future()
        self._finished[job_id] = fut
        try:
            await self._ensure_task_process()   # 远程形态:派发前懒拉起执行进程
            await self._bus.publish("scheduler/job/run_requested", RunRequested(
                job_id=job_id, task_type=task_type, row=row))
        except Exception as exc:  # noqa: BLE001 — 派发失败即任务失败(不 await 悬空期物)
            self._finished.pop(job_id, None)
            self._active_job_id = None
            await self._set_status(job_id, JobStatus.FAILED,
                                   f"执行派发失败: {exc}"[:2000], task_type)
            logger.error("任务派发失败 job=%s err=%s", job_id[:8], exc,
                         layer="SCHEDULER", component="Scheduler")
            return
        try:
            await fut
        finally:
            self._finished.pop(job_id, None)
            self._active_job_id = None
            self._arm_idle_stop()               # 批尾:队列空则起空闲回收计时

    # ── task 执行进程起停(远程形态专用;本地形态 _task_proc=None 全为 no-op)────

    async def _ensure_task_process(self) -> None:
        """派发前懒拉起执行进程(幂等);顺带取消空闲回收计时(又有活了)。"""
        if self._idle_task is not None:
            self._idle_task.cancel()
            self._idle_task = None
        if self._task_proc is not None:
            await self._task_proc.ensure()

    def _arm_idle_stop(self) -> None:
        """批尾队列已空即停执行进程(完美回收显存/内存)——排空即退,无计时。"""
        if self._task_proc is None or not self._queue.empty():
            return
        if self._idle_task is not None:
            self._idle_task.cancel()
        self._idle_task = asyncio.create_task(self._idle_stop_now(),
                                              name="task-proc-stop")

    async def _idle_stop_now(self) -> None:
        await asyncio.sleep(0)                  # 让位一拍:同刻入队的新任务先取消本停
        if not self._queue.empty() or self._active_job_id is not None:
            return                              # 复查:又有活了,放弃
        try:
            await self._task_proc.stop()
            logger.info("task 队列排空,执行进程已停止回收资源",
                        layer="SCHEDULER", component="Scheduler")
        except Exception as exc:  # noqa: BLE001 — 停不掉只告警,下批批尾再试
            logger.warning("task 执行进程停止失败:%s", exc,
                           layer="SCHEDULER", component="Scheduler")

    async def on_task_process_exit(self, rc: Any) -> None:
        """执行进程意外退出(监督器退出监听→组装点接线):把在跑任务落 failed +
        解期物放行串行队列——故障隔离的收拾半边;配合网关"VOLATILE 断线放弃",
        旧 run_requested 不会在新进程上复活。"""
        job_id = self._active_job_id
        if job_id is None or job_id not in self._finished:
            logger.warning("task 执行进程意外退出 rc=%s(无在跑任务)", rc,
                           layer="SCHEDULER", component="Scheduler")
            return
        logger.error("task 执行进程意外退出 rc=%s,在跑任务置失败 job=%s", rc,
                     job_id[:8], layer="SCHEDULER", component="Scheduler")
        try:
            row = await self.get_job(job_id)
            if row is not None and row["status"] not in _TERMINAL:
                await self._set_status(job_id, JobStatus.FAILED,
                                       f"任务进程异常退出 rc={rc}",
                                       row.get("task_type") or "")
        except Exception as exc:  # noqa: BLE001 — 落库失败也必放行,遗留态重启对账
            logger.error("崩溃收拾落库失败 job=%s err=%s", job_id[:8], exc,
                         layer="SCHEDULER", component="Scheduler")
        finally:
            self._resolve(job_id)

    async def on_job_finished(self, env: Any) -> None:
        """执行终态回流(task→scheduler):落终态 + succeeded 触发发布出闸 + 放行 worker。

        at-most-once(finished 声明 EPHEMERAL):此 handler **有副作用**(succeeded 触发
        发布出闸),不可幂等重放——故不走重试。worker 的放行靠 `finally._resolve` 兜底:
        即便落终态中途抛错也必放行(遗留态由重启对账收敛),与旧内联 worker 的容错等价
        (异常不吞掉后续任务),绝不让一次落库失败把整条串行队列钉死。"""
        p = env.payload
        job_id = p.job_id
        try:
            row = await self.get_job(job_id)
            if row is None:
                return
            task_type = row.get("task_type") or ""
            if row["status"] in _TERMINAL:
                return                       # 已终态(乱序/重复)——不重复落终态/重复出闸
            if p.outcome == "succeeded":
                if isinstance(p.result, dict) and p.result.get("video_duration_sec"):
                    await self._update(
                        job_id, video_duration_sec=float(p.result["video_duration_sec"]))
                await self._set_status(job_id, JobStatus.SUCCEEDED, None, task_type)
                if self._publish is not None:
                    # 发布出闸独立于任务终态(旧语义:发布失败不改 succeeded)
                    asyncio.create_task(self._publish_after_success(job_id),
                                        name=f"publish-{job_id[:8]}")
            elif p.outcome == "cancelled":
                await self._set_status(job_id, JobStatus.CANCELLED, None, task_type)
                logger.info("任务已取消 job=%s", job_id[:8],
                            layer="SCHEDULER", component="Scheduler")
            else:
                await self._set_status(job_id, JobStatus.FAILED,
                                       (p.error or "")[:2000], task_type)
                logger.error("任务失败 job=%s err=%s", job_id[:8], p.error,
                             layer="SCHEDULER", component="Scheduler")
        except Exception as exc:  # noqa: BLE001 — 落终态失败也必放行 worker,不拖死串行队列
            logger.error("终态回流处理异常 job=%s err=%s(worker 已放行,遗留态待重启对账)",
                         job_id[:8], exc, layer="SCHEDULER", component="Scheduler")
        finally:
            self._resolve(job_id)

    async def on_job_progress(self, env: Any) -> None:
        """执行进度回流(task→scheduler):落 jobs.progress 并转发 scheduler/job/progress。"""
        p = env.payload
        await self._report_progress(p.job_id, float(p.percent), p.message or "")

    def _resolve(self, job_id: str) -> None:
        fut = self._finished.get(job_id)
        if fut is not None and not fut.done():
            fut.set_result(True)

    async def _publish_state_telemetry(self, job_id: str, state: str,
                                       platform: str, detail: str) -> None:
        """发布态遥测(EPHEMERAL):契约在 header 声明多时却无发布者(孤儿契约,
        前端监听空转)——发布态每次变化在此发声;持久事实仍在 jobs 行 publish_* 列。"""
        if self._bus is None:      # 局部装配(单测)无总线窗口
            return
        await self._bus.publish("scheduler/job/publish_state", JobPublishState(
            job_id=job_id, state=state, platform=platform, detail=detail[:200]))

    async def _publish_after_success(self, job_id: str) -> None:
        row = await self.get_job(job_id)
        if row is None:
            return
        try:
            sent = await self._publish.maybe_publish(row)
        except Exception as exc:  # noqa: BLE001 — 出闸失败=发布态失败,任务终态不动
            await self._update(job_id, publish_status="failed",
                               publish_error=str(exc)[:500])
            return
        # 逐目标占位:sent 的目标置 pending(在途),已 published/failed 的既有目标原样保留。
        # 结构性修正:状态从任务级单槽升级为 publish_payload.targets 逐目标账本,多目标不再
        # "后到覆盖"、重试不再全量重发。发布态 = **全目标聚合**(有 pending→pending;否则有
        # failed→failed;否则 published)——不再无条件置 pending,故"重试时目标已全 published、
        # sent 为空"会正确聚合出 published,不再永久卡 pending(见 on_job_republish)。
        payload = dict(row.get("publish_payload") or {})
        targets = dict(payload.get("targets") or {})
        for platform, account, name in sent:
            targets[platform] = {"status": "pending", "account": account,
                                 "account_name": name, "detail": ""}
        if not targets:
            return   # 无目标(无发布意图/未绑定):不动发布态
        statuses = [str(t.get("status") or "") for t in targets.values()]
        agg = ("pending" if "pending" in statuses
               else "failed" if "failed" in statuses else "published")
        cols: dict[str, Any] = {"publish_payload": {**payload, "targets": targets},
                                "publish_status": agg}
        if agg == "published":
            cols["published_at"] = time.time()
        if agg != "failed":
            cols["publish_error"] = ""
        await self._update(job_id, **cols)

    # ── 总线订阅处理器(轻量律:只建任务入队,毫秒级)─────────────────────────

    async def on_job_requested(self, env: Any) -> None:
        p = env.payload
        await self._create_and_start(
            video_url=p.video_url, target_lang=p.target_lang,
            priority=p.priority, pipeline_params=p.pipeline_params,
            task_type=p.task_type)

    async def on_job_cancel(self, env: Any) -> None:
        """取消命令:任务不存在只告警不进死信(取消一个不存在的东西无需重试)。"""
        try:
            r = await self.cancel_job(env.payload.job_id)
            logger.info("取消命令受理 job=%s → %s", env.payload.job_id[:8], r,
                        layer="SCHEDULER", component="Scheduler")
        except ValueError as exc:
            logger.warning("取消命令忽略:%s", exc, layer="SCHEDULER", component="Scheduler")

    async def on_job_delete(self, env: Any) -> None:
        """删除命令:running 拒绝(须先取消);其余从库移除。不存在只告警不进死信。"""
        job_id = env.payload.job_id
        try:
            r = await self.delete_job(job_id)
            logger.info("删除命令受理 job=%s → %s", job_id[:8], r,
                        layer="SCHEDULER", component="Scheduler")
        except ValueError as exc:
            logger.warning("删除命令忽略:%s", exc, layer="SCHEDULER", component="Scheduler")

    async def on_schedule_due(self, env: Any) -> None:
        p = env.payload
        # 日报持久发布目标(旧 scheduler 语义:出刊时刻快照进 pipeline_params)
        pp = None
        if p.task_type == "news_digest":
            rows = await self._hub.read("task_digest_settings", kind="settings", limit=1)
            targets = [str(x).strip() for x in
                       ((rows[0]["data"].get("publish_targets") if rows else None) or [])
                       if str(x).strip()]
            if targets:
                pp = {"publish_to_platform": True, "publish_targets": targets}
        await self._create_and_start(
            video_url=f"digest://{time.strftime('%Y-%m-%d')}",
            task_type=p.task_type, pipeline_params=pp)

    async def on_monitor_discovered(self, env: Any) -> None:
        p = env.payload
        if not p.auto_job:          # 仅发现记录(频道未开 auto_job / 首轮 / 超时长)
            return
        # 发布意图按频道绑定定格:已绑发布目标才带 publish_to_platform(出闸真发);
        # 未绑=translate-only(纯翻译,不做发布意图)——未绑是中性态,不再让出闸报
        # "发布失败"。注:意图建时定格,发现时未绑则该条不自动发(之后绑了要发走手动/republish)。
        params: dict[str, Any] = {"channel_id": p.channel_id}
        # 频道绑定的每任务开关继承进自动任务(唱检/封面产出)——与手动新建同一 pipeline_params 面。
        params["singing_detect"] = bool(getattr(p, "singing_detect", True))
        params["cover_generate"] = bool(getattr(p, "cover_generate", True))
        if self._publish is not None and await self._publish.channel_bound(p.channel_id):
            params["publish_to_platform"] = True
        await self._create_and_start(
            video_url=p.video_url, task_type=p.task_type,   # 频道绑定的任务类型
            target_lang=p.target_lang, pipeline_params=params)

    async def on_job_republish(self, env: Any) -> None:
        """重试发布:只重走发布出闸,不重跑管线(产物在盘上,maybe_publish 自足)。

        前提显式校验:任务存在且 succeeded、带发布意图;不满足即错误日志(命令已销账)。
        重置发布态为 pending 后派发出闸(轻量律:handler 毫秒返回)。"""
        job_id = str(env.payload.job_id)
        row = await self.get_job(job_id)
        if row is None:
            logger.error("重试发布:任务不存在 job=%s", job_id[:8],
                         layer="SCHEDULER", component="Scheduler")
            return
        if row.get("status") != JobStatus.SUCCEEDED:
            logger.error("重试发布:任务未成功(status=%s),无产物可发 job=%s",
                         row.get("status"), job_id[:8],
                         layer="SCHEDULER", component="Scheduler")
            return
        pp = row.get("pipeline_params") or {}
        if not pp.get("publish_to_platform"):
            logger.error("重试发布:任务无发布意图(publish_to_platform 未置)job=%s",
                         job_id[:8], layer="SCHEDULER", component="Scheduler")
            return
        if self._publish is None:
            logger.error("重试发布:发布出闸未接线 job=%s", job_id[:8],
                         layer="SCHEDULER", component="Scheduler")
            return
        # 不在此无条件置 pending——发布态由 _publish_after_success 按实际 sent 的目标聚合决定
        # (全已发布被幂等跳过时 sent 为空,聚合出 published,不再卡死 pending;见该方法)。
        logger.info("重试发布 job=%s(产物直发,不重跑管线)", job_id[:8],
                    layer="SCHEDULER", component="Scheduler")
        asyncio.create_task(self._publish_after_success(job_id),
                            name=f"republish-{job_id[:8]}")

    async def on_publish_discard(self, env: Any) -> None:
        """丢弃失败的发布(人工确认不再重试):publish_status → discarded(终态)。
        仅 failed 可丢弃(显式校验);publish_error/逐目标账本保留作审计,任务行不动。"""
        job_id = str(env.payload.job_id)
        row = await self.get_job(job_id)
        if row is None:
            logger.error("丢弃发布:任务不存在 job=%s", job_id[:8],
                         layer="SCHEDULER", component="Scheduler")
            return
        if row.get("publish_status") != "failed":
            logger.error("丢弃发布:仅 failed 可丢弃(现为 %s)job=%s",
                         row.get("publish_status"), job_id[:8],
                         layer="SCHEDULER", component="Scheduler")
            return
        await self._update(job_id, publish_status="discarded")
        await self._publish_state_telemetry(job_id, "discarded", "", "人工放弃")
        logger.info("发布已丢弃(人工放弃,不再重试)job=%s", job_id[:8],
                    layer="SCHEDULER", component="Scheduler")

    async def on_channel_targets_edit(self, env: Any) -> None:
        """频道→发布目标绑定编辑:整行置换,空=解绑(发布时现读,见 publish_service)。

        载荷 targets = 边对象列表 [{connection_id, visibility, declaration}];ChannelTargets 校验器
        归一(补全 visibility/declaration 默认)。"""
        p = env.payload
        raw = p.targets
        # 按 connection_id 去重保序(前端混型/重复提交的最后防线)
        by_id: dict[str, dict] = {}
        for t in raw:
            n = _norm_target(t)
            if n["connection_id"]:
                by_id[n["connection_id"]] = n
        targets = list(by_id.values())
        rows = await self._hub.read(_TARGETS_TABLE, where="channel_id = ?",
                                    params=(p.channel_id,))
        if not targets:
            for r in rows:
                await self._store.delete(_TARGETS_TABLE, r["id"])
            logger.info("频道发布目标解绑 channel_id=%s", p.channel_id,
                        layer="SCHEDULER", component="Scheduler")
            return
        rec = ChannelTargets(channel_id=p.channel_id, targets=targets)
        if rows:
            await self._store.update(_TARGETS_TABLE, rows[0]["id"], rec)
            for r in rows[1:]:      # 历史脏数据兜底:同频道只留一行
                await self._store.delete(_TARGETS_TABLE, r["id"])
        else:
            await self._store.insert(_TARGETS_TABLE, "targets", rec)
        logger.info("频道发布目标绑定 channel_id=%s targets=%d", p.channel_id, len(targets),
                    layer="SCHEDULER", component="Scheduler")

    async def on_publish_finished(self, env: Any) -> None:
        """发布结果回流:逐目标记账 + 聚合(发布失败不改任务状态——旧语义)。

        结构性修正:多目标各自回流,此前任务级单槽是"后到覆盖"(失败可能被后到的
        成功掩盖)。现按 publish_payload.targets 逐平台记状态,任务级发布态是聚合:
        有 pending → pending(等全部回流);否则有 failed → failed;否则 published。"""
        p = env.payload
        row = await self.get_job(p.job_id)
        if row is None:
            logger.warning("发布回流:任务不存在 job=%s", p.job_id[:8],
                           layer="SCHEDULER", component="Scheduler")
            return
        payload = dict(row.get("publish_payload") or {})
        targets = dict(payload.get("targets") or {})
        ent = dict(targets.get(p.platform) or {})    # 无占位(旧任务)也能落账
        ent.update({"status": "published" if p.ok else "failed",
                    "detail": (p.detail or "")[:300]})
        targets[p.platform] = ent

        statuses = [str(t.get("status") or "") for t in targets.values()]
        if "pending" in statuses:
            agg = "pending"
        elif "failed" in statuses:
            agg = "failed"
        else:
            agg = "published"
        cols: dict[str, Any] = {
            "publish_payload": {**payload, "targets": targets},
            "publish_status": agg,
            "publish_error": "; ".join(
                f"{k}: {t.get('detail') or '(无详情)'}"
                for k, t in targets.items() if t.get("status") == "failed")[:500],
        }
        if agg == "published":
            cols["published_at"] = time.time()
        await self._update(p.job_id, **cols)
        await self._publish_state_telemetry(p.job_id, agg, p.platform,
                                            p.detail if not p.ok else "")

    async def _create_and_start(self, **kw: Any) -> None:
        # 建+起整体串行:否则并发同 URL 命令(前端双击/持久消息重投交错)会各自 dedup 查空、
        # 各自建行各自启动 → 同一视频双跑,腐化 data/jobs 产物(实测复现:concurrent→2 行 2 跑)。
        async with self._create_lock:
            await self.__create_and_start_locked(**kw)

    async def __create_and_start_locked(self, **kw: Any) -> None:
        created = await self.create_job(**kw)
        if created.get("deduped"):
            # 旧调度器语义:已有任务且非 failed/cancelled/idle → 视为已出刊/在途,跳过;
            # 终态失败或空闲的同键任务 → 重启同一行(不另起新行)
            if created["status"] in (JobStatus.IDLE, JobStatus.FAILED, JobStatus.CANCELLED):
                logger.info("命令去重:重启既有任务 job=%s(原状态 %s)",
                            created["job_id"][:8], created["status"],
                            layer="SCHEDULER", component="Scheduler")
                await self.start_job(created["job_id"])
            else:
                logger.info("命令去重:video_url 已有任务 job=%s status=%s,跳过",
                            created["job_id"][:8], created["status"],
                            layer="SCHEDULER", component="Scheduler")
            return
        await self.start_job(created["job_id"])
