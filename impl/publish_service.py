"""scheduler 域发布链 —— 目标解析 + 统一 packet 构建 + 发布请求出闸。

旧 src/pipeline/publish_artifacts.py 的移植(news_digest 适用子集;
video_translate 的 B站编排/字幕/章节随 #7 迁入,B站直连路径整支弃用):
  · 目标解析优先级不变:connection_ids(publish_targets)> connection_id
    > channel_id(发布时读 scheduler_channel_targets 绑定,未绑定显式失败)
    > 全无 → 显式失败,禁静默回退;
  · 同任务同平台仅投一次(dedup,重复目标告警跳过);
  · 统一全量 packet(publish_data 结构)——主服务不挑平台不裁剪,
    引擎各平台 publish_steps 自取所需;本地文件路径统一转绝对
    (引擎独立进程 cwd 不同,此处是 packet 出闸唯一出口);
  · 送发布 = 发 scheduler/publish/requested(持久投递,一条消息=一个平台目标);
    结果由 publishers/publish/finished 回流(on_publish_finished 已有),
    取代旧 fire-and-forget HTTP + 回调。
"""

from __future__ import annotations

import asyncio
import json
import re
import time
from pathlib import Path
from typing import Any

from atelier_core.core import logger
from atelier_core.core import Window
from atelier_core.core.storage import StorageHub
from ..header import PublishRequested
from ..schema import ChannelTargets, _norm_target

_JOBS_DIR = Path("data/jobs")
_ACCOUNTS_TABLE = "publishers_accounts"          # 发布账号真源(publishers 进程域直写枢纽)
_TARGETS_TABLE = "scheduler_channel_targets"

_YTID_PATTERNS = (
    r"(?:youtube\.com/watch\?v=)([A-Za-z0-9_-]{6,})",
    r"(?:youtu\.be/)([A-Za-z0-9_-]{6,})",
    r"(?:youtube\.com/shorts/)([A-Za-z0-9_-]{6,})",
)


def _extract_youtube_video_id(source_url: str) -> str | None:
    """从源 URL 提取 YouTube 视频 ID(日报 digest:// 等非视频源返回 None)。"""
    s = str(source_url or "").strip()
    for p in _YTID_PATTERNS:
        m = re.search(p, s)
        if m:
            return str(m.group(1))
    return None


class PublishFailedError(RuntimeError):
    """媒体处理成功但发布环节失败(目标缺失/解析失败)。"""


class PublishService:
    """发布出闸:任务成功后按目标逐平台发 publish/requested。"""

    def __init__(self, bus_win: Window, hub: StorageHub) -> None:
        self._bus = bus_win
        self._hub = hub

    # ── 目标解析(旧 _publish_to_targets 的优先级与去重语义)──────────────────

    async def _resolve_connection(self, ref: str) -> tuple[str, str, str, str]:
        """账号引用 → (platform_type, account_ref, provider, account_name)。

        **单一真源 = publishers_accounts**(publishers 进程域直写枢纽;已去掉旧
        platform_adapters engine_ 镜像双存)。ref = account_key("douyin:uid",绑定/
        publish_targets 存的身份);兼容裸 uid(设置页手填)。解析不到显式报错。
        provider 保留 "engine_<platform>" 形态(发布账本/前端沿用),account_ref=uid。"""
        rows = await self._hub.read(_ACCOUNTS_TABLE, kind="account",
                                    where="key = ?", params=(ref,), limit=1)
        row = rows[0] if rows else None
        if row is None:                                   # 兼容:ref 为裸 uid → 匹配 account_id
            allrows = await self._hub.read(_ACCOUNTS_TABLE, kind="account", limit=500)
            row = next((r for r in allrows
                        if str(r["data"].get("account_id")) == str(ref)), None)
        if row is None:
            raise PublishFailedError(f"未找到发布账号 account={ref}(publishers_accounts)")
        d = row["data"]
        platform = str(d.get("platform") or "")
        account_ref = str(d.get("account_id") or "")
        name = str(d.get("name") or "").strip()
        return (platform, account_ref, f"engine_{platform}", name)

    async def channel_bound(self, channel_id: str) -> bool:
        """频道是否已绑定发布目标(scheduler_channel_targets.targets 非空)。
        监控自动建任务时据此定格发布意图:未绑=translate-only(不带 publish_to_platform)。"""
        cid = str(channel_id or "").strip()
        if not cid:
            return False
        rows = await self._hub.read(_TARGETS_TABLE, kind="targets",
                                    where="channel_id = ?", params=(cid,), limit=1)
        # 经 ChannelTargets 模型读(迁移旧 connection_ids → targets 边对象);直接读原始
        # data["targets"] 会漏掉边对象化之前存的旧行(只有 connection_ids)→ 误判未绑定。
        targets = ChannelTargets.model_validate(rows[0]["data"]).targets if rows else []
        return any(str((t or {}).get("connection_id", "")).strip() for t in targets)

    async def _resolve_targets(self, job: dict[str, Any]) -> list[dict[str, str]]:
        """解析发布目标,返回去重后的边列表 [{platform, account_ref, provider, name,
        visibility, declaration}]。两个来源:任务级 publish_targets(裸 id=默认设置)、
        频道绑定(边对象=带 per-edge 设置)。"""
        pp = job.get("pipeline_params") or {}
        # 来源1:任务级 publish_targets(手动建任务带 per-edge 设置 / 日报裸 id)——_norm_target
        # 同时吃边对象与裸 id;按 connection_id 过滤空项。
        edges: list[dict] = [n for x in (pp.get("publish_targets") or [])
                             if (n := _norm_target(x))["connection_id"]]
        # 来源2:频道绑定——现读 scheduler_channel_targets(绑定改动对已建未发任务即时生效)
        if not edges and job.get("channel_id"):
            cid = str(job["channel_id"])
            rows = await self._hub.read(_TARGETS_TABLE, kind="targets",
                                        where="channel_id = ?", params=(cid,), limit=1)
            # 经模型读:迁移旧 connection_ids 行 + 归一;直接读原始 targets 会漏旧行(见 channel_bound)
            edges = ChannelTargets.model_validate(rows[0]["data"]).targets if rows else []
            edges = [e for e in edges if e.get("connection_id")]
            if not edges:
                raise PublishFailedError(
                    f"频道未绑定发布目标 channel_id={cid}(频道监控页可绑定)")
        if not edges:
            raise PublishFailedError(
                "发布目标缺失:未提供 publish_targets(禁静默回退)")

        out: list[dict[str, str]] = []
        seen_platforms: set[str] = set()
        for e in edges:
            ref = e["connection_id"]
            platform, account_ref, provider, name = await self._resolve_connection(ref)
            if platform in seen_platforms:      # 同任务同平台仅投一次(旧语义)
                logger.warning("同任务命中同平台多个发布目标,跳过重复 job=%s platform=%s ref=%s",
                               job["job_id"][:8], platform, ref,
                               layer="SCHEDULER", component="Publish")
                continue
            seen_platforms.add(platform)
            out.append({"platform": platform, "account_ref": account_ref,
                        "provider": provider, "name": name,
                        "visibility": e["visibility"], "declaration": e["declaration"]})
        return out

    async def targets_snapshot(self, job: dict[str, Any]) -> dict[str, dict[str, str]]:
        """建任务时的目标快照:按当下配置解析,定格为逐目标账本占位(pending)。

        快照只定格"预期发到哪"供展示;出闸仍现读现解析(绑定改动对已建未发
        任务即时生效),实发结果按平台覆盖本快照。解析失败向上抛,调用方决定
        是否阻塞(建任务时不阻塞——出闸处才是显式失败点)。"""
        resolved = await self._resolve_targets(job)
        return {t["platform"]: {"status": "pending", "account": t["account_ref"],
                                "account_name": t["name"], "detail": ""}
                for t in resolved}

    # ── 统一 packet(内容全集 + 平台路由章;平台无差别)──────────────────────
    #
    # 平台无差别铁律:内容包对所有平台**字节相同**,零 `if platform ==`。调用方
    # 送管线产物全集(四比例封面 / 长短标题 / 标签 / 章节 / 字幕),各平台在引擎
    # 侧的 publisher 自取所需(封面比例 pick_cover 按偏好挑、标题长短各选、话题数
    # 各定、章节字幕 B站取其它忽略)。平台专属知识全在引擎,调用方连"哪个平台要
    # 什么"都不需要知道——每目标只在通用内容上盖一枚路由章 {type, connection_id}。

    @staticmethod
    def _abs(p: str) -> str:
        return str(Path(p).resolve()) if p else ""

    def _subtitle_tracks(self, outputs: dict[str, Any], *,
                         target_key: str, source_key: str) -> list[list[str]]:
        """字幕轨 [[path, raw_lang], ...](引擎侧 normalize 语言码);缺文件跳过。
        raw_lang 用管线产物的 target_lang/source_lang,引擎照旧归一(旧语义不变)。"""
        target_lang = str(outputs.get("target_lang") or "").strip()
        source_lang = str(outputs.get("source_lang") or "").strip()
        tracks: list[list[str]] = []
        for key, lang in ((target_key, target_lang), (source_key, source_lang)):
            p = str(outputs.get(key) or "").strip()
            if p and Path(p).exists():
                tracks.append([self._abs(p), lang])
        return tracks

    def build_content_packet(self, *, outputs: dict[str, Any], source_url: str,
                             is_portrait: bool) -> dict[str, Any]:
        """管线产物 → 平台无差别的内容全集(不含 platform 路由章)。"""
        title = str(outputs.get("generated_title") or "").strip() or "未命名"
        short = str(outputs.get("generated_short_title") or "").strip() or title
        # 四比例封面全给,引擎各平台 pick_cover 按自身偏好挑(竖版平台要 3:4/1:1,
        # 只送 16:9 会让竖版平台退回横图——旧漏送 bug 在此根治)
        covers = {
            "16:9": self._abs(str(outputs.get("cover_image") or "")),
            "4:3": self._abs(str(outputs.get("cover_image_4_3") or "")),
            "1:1": self._abs(str(outputs.get("cover_image_1_1") or "")),
            "3:4": self._abs(str(outputs.get("cover_image_3_4") or "")),
        }
        # 分P:主视频固定 parts[0];B站 2P 原版(仅管线产出原版视频时)作 parts[1]
        # ——引擎 api_submit 从 parts[1:] 取额外分P上传(不读顶层 extra_parts),
        # 上传后产出 extra_part_cids,post_submit 接力时 p2_subtitles 据此配 cid。
        parts = [{"title": "主视频",
                  "path": self._abs(str(outputs.get("final_video") or ""))}]
        orig_video = self._abs(str(outputs.get("orig_video") or ""))
        if orig_video:
            parts.append({"title": "原版", "path": orig_video})
        # 原视频出处:只附 ID(YouTube 全链接属站外外链,B站审核敏感);翻译视频专属
        # ——源为 digest:// 等非 YouTube(日报)时提取不到 ID,自然不追加。
        description = str(outputs.get("generated_description") or "")
        yt_id = _extract_youtube_video_id(source_url)
        if yt_id and f"原视频ID：{yt_id}" not in description:
            description = (description + f"\n\n原视频ID：{yt_id}").strip()
        return {
            "titles": {"short": short, "long": title},
            "description": description,
            "tags": [str(t) for t in (outputs.get("generated_tags") or [])],
            "cover": {k: v for k, v in covers.items() if v},
            "is_portrait": is_portrait,
            "parts": parts,
            # 章节/字幕顶层字段:引擎 post_submit(审核后)读取;引擎自链接力时,
            # followup 包继承原包这几个顶层字段(见 BilibiliPublisher.chained_followup)
            "chapters": list(outputs.get("generated_chapters") or []),
            "subtitles": self._subtitle_tracks(
                outputs, target_key="target_subtitle", source_key="source_subtitle"),
            "p2_subtitles": self._subtitle_tracks(
                outputs, target_key="orig_target_subtitle",
                source_key="orig_source_subtitle"),
            "source_url": source_url,
            # 合集子级:源视频所属系列(yt-dlp series;空=无)。父级 collection 在 build_packet 按发布目标补。
            # 平台无差别:引擎各平台自取——支持子合集的追加,扁平的忽略(通用层零 if platform==)。
            "subcollection": str(outputs.get("series") or ""),
            "requested_at": int(time.time() * 1000),
        }

    def build_packet(self, *, platform_type: str, account_ref: str,
                     outputs: dict[str, Any], source_url: str, is_portrait: bool,
                     visibility: str = "", declaration: str = "") -> dict[str, Any]:
        """内容全集 + 平台路由章 + 该目标边的发布设置(visibility/declaration)。内容对所有
        平台一致;路由章 platform_type 定位账号;发布设置来自 (频道×账号) 边,是发布参数而非
        内容裁剪(分区 tid 由引擎经 B站 predict 自决,不进包)。"""
        content = self.build_content_packet(
            outputs=outputs, source_url=source_url, is_portrait=is_portrait)
        packet = {"platform": {"type": platform_type, "connection_id": account_ref}, **content}
        if visibility:
            packet["visibility"] = visibility
        if declaration:
            packet["declaration"] = declaration
        return packet

    # ── 出闸(worker 成功后调用;失败只写发布态,不改任务终态)────────────────

    async def maybe_publish(self, job: dict[str, Any]) -> list[tuple[str, str, str]]:
        """有发布意图则解析目标并逐个发 publish/requested,返回实发的 (platform, account, account_name) 清单。

        逐目标幂等:job.publish_payload.targets 里已 published 的平台**跳过不重发**
        ——重试发布(republish)只补失败/未回流目标,已成功平台绝不重复投稿
        (结构性修正:此前状态是任务级单槽,重试=全目标重发)。
        发布环节的失败写 publish_status=failed,任务 succeeded 不受影响(旧语义)。"""
        pp = job.get("pipeline_params") or {}
        if not pp.get("publish_to_platform"):
            return []
        job_id = str(job["job_id"])
        try:
            summary_path = _JOBS_DIR / job_id / "pipeline_summary.json"
            if not summary_path.exists():
                raise PublishFailedError(f"pipeline_summary.json 不存在: {summary_path}")
            summary = json.loads(summary_path.read_text(encoding="utf-8"))
            outputs = summary.get("outputs") or {}
            video = str(outputs.get("final_video") or "")
            if not video or not Path(video).exists():
                raise PublishFailedError(f"未找到可发布视频: {video or '(空)'}")

            from ...engines.media.ffmpeg_tool import FfmpegTool
            w, h = await asyncio.to_thread(FfmpegTool.get_video_dimensions, video)
            targets = await self._resolve_targets(job)

            # 内容全集组装一次(平台无差别):各目标只盖路由章 {type, connection_id}
            content = self.build_content_packet(
                outputs=outputs, source_url=str(job.get("video_url") or ""),
                is_portrait=h > w > 0)
            if pp.get("collection"):                          # 发布合集父级(create_job 已定格进 pp;各边同)
                content["collection"] = str(pp["collection"])
            prior = ((job.get("publish_payload") or {}).get("targets") or {})
            sent: list[tuple[str, str, str]] = []
            for t in targets:
                platform, account_ref, provider, name = (
                    t["platform"], t["account_ref"], t["provider"], t["name"])
                if (prior.get(platform) or {}).get("status") == "published":
                    logger.info("跳过已发布平台 job=%s platform=%s(逐目标幂等,防重复投稿)",
                                job_id[:8], platform,
                                layer="SCHEDULER", component="Publish")
                    continue
                # 该目标边的发布设置注入 packet(内容全集平台无差别,发布设置逐边而异)
                packet = {"platform": {"type": platform, "connection_id": account_ref},
                          "visibility": t["visibility"], "declaration": t["declaration"],
                          **content}
                await self._bus.publish("scheduler/publish/requested", PublishRequested(
                    job_id=job_id, platform=platform, packet=packet))
                logger.info("发布请求出闸 job=%s → %s(账号 %s,可见性=%s 声明=%s)",
                            job_id[:8], provider, account_ref, t["visibility"], t["declaration"],
                            layer="SCHEDULER", component="Publish")
                sent.append((platform, account_ref, name))
            return sent
        except Exception as exc:  # noqa: BLE001 — 发布环节失败不改任务终态
            logger.error("发布出闸失败 job=%s err=%s", job_id[:8], exc,
                         layer="SCHEDULER", component="Publish")
            raise
