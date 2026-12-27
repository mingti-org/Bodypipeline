"""Human ratings, separate from Doctor scores and bound to dataset/episode codes."""

from __future__ import annotations

import asyncio
import hashlib
import os
import time
from contextlib import nullcontext
from urllib.parse import urlsplit

from fastapi import Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field, StrictInt

from pipeline.shared.core import DomainError

from .datasets import require_mutable_dataset
from .delivery_ratings import delivery_lock, publish_delivery, writable_delivery
from .delivery_validation import read_json
from .rating_drafts import apply_rating_rebase, prepare_rating_rebase
from .rating_metadata import read_metadata, stage_ratings


class RatingWrite(BaseModel):
    model_config = ConfigDict(extra="forbid")
    score: StrictInt | None = Field(ge=0, le=4)
    revision: StrictInt = Field(ge=0)
    generation: StrictInt = Field(ge=0)


def _can_write_ratings(path, shards, *, delivery):
    if delivery:
        return writable_delivery(path, shards)
    return all(os.access(shard.parent, os.W_OK) for shard in shards)


class EpisodeRatings:
    def __init__(self, store, recycle, lock=None):
        self.store, self.recycle = store, recycle
        if lock is None:
            import fcntl
            from functools import partial

            from .recycle import _dataset_file_lock

            lock = partial(
                _dataset_file_lock, operation=fcntl.LOCK_EX, wait_seconds=1.0
            )
        self.lock = lock

    def _load(self, dataset, generation):
        key = hashlib.sha256(dataset.encode()).hexdigest()
        try:
            return self.store.get("episode_rating", key)
        except DomainError as exc:
            if exc.code != 404:
                raise
        return {
            "id": key,
            "dataset_id": dataset,
            "generation": generation,
            "episodes": {},
            "retired": [],
        }

    def _migrate(self, row, recycle):
        target = recycle.get("cleanup_generation", 0)
        changed = row["generation"] != target
        if changed and row.get("storage") == "pending":
            raise DomainError("评分同步未完成且 Episode 编号已变化，请核对数据集", 409)
        while row["generation"] < target:
            step = next(
                (
                    h
                    for h in recycle.get("cleanup_history", [])
                    if h["from"] == row["generation"]
                ),
                None,
            )
            if step is None or step["to"] != row["generation"] + 1:
                raise DomainError("评分编号迁移记录不完整，请管理员核对后恢复", 409)
            mapped = {}
            for episode, rating in row["episodes"].items():
                new = step["mapping"].get(episode)
                if new is None:
                    row["retired"].append({**rating, "retired_generation": step["to"]})
                else:
                    code = f"{row['dataset_id']}/episode_{new}"
                    mapped[str(new)] = {**rating, "episode": new, "code": code}
            row["episodes"] = mapped
            row["generation"] = step["to"]
        if row["generation"] != target:
            raise DomainError("评分版本与数据集不一致，请管理员核对", 409)
        if changed and not self.recycle.settings.read_only:
            self.store.put("episode_rating", row["id"], row)

    def _publish(self, path, row, shards, scores, episode, *, delivery):
        updates = {episode: row["episodes"][str(episode)]["score"]}
        try:
            require_mutable_dataset(self.recycle.settings, path, store=self.store)
        except DomainError as exc:
            if exc.code != 403:
                raise
            if delivery and publish_delivery(
                self.recycle.settings, self.store, path, row, shards, updates
            ):
                scores.update(updates)
                return
            row["storage"] = "server_only"
            self.store.put("episode_rating", row["id"], row)
            return
        if not _can_write_ratings(path, shards, delivery=delivery):
            if row.get("storage") == "pending":
                raise DomainError("数据集暂不可写，待同步的评分未修改", 409)
            row["storage"] = "server_only"
            self.store.put("episode_rating", row["id"], row)
            return
        plan = row.get("pending_rating_rebase")
        if not isinstance(plan, dict) or not plan.get("source_signature"):
            plan = prepare_rating_rebase(self.store, path)
        with stage_ratings(shards, updates) as changed_paths:
            if plan:
                files = sorted(
                    set(plan.get("changed_files") or ())
                    | {item.relative_to(path).as_posix() for item in changed_paths}
                )
                plan = {**plan, "changed_files": files}
                row["pending_rating_rebase"] = plan
            row["storage"] = "pending"
            row["pending_episode"] = episode
            self.store.put("episode_rating", row["id"], row)
        if plan:
            apply_rating_rebase(
                self.store,
                path,
                plan,
                changed_files=plan.get("changed_files") or (),
            )
            row.pop("pending_rating_rebase", None)
        scores.update(updates)
        row["episodes"][str(episode)]["synced"] = True
        row["storage"] = "lerobot"
        row.pop("pending_episode", None)
        self.store.put("episode_rating", row["id"], row)

    def access(self, dataset, episode=None, body=None, actor="trusted-network"):
        if body is not None and self.recycle.settings.read_only:
            raise DomainError("只读验证角色禁止写入评分", 403)
        self.store._component(dataset)
        repo = f"bp/{dataset}"
        key, path = self.recycle.resolve(repo)
        delivery = path.name == "lerobot" and any(
            path.is_relative_to(source["root"])
            for source in self.recycle.settings.delivery_sources
        )
        guard = (
            delivery_lock(
                self.store, path.parent, dataset_locked=True, recover=body is not None
            )
            if delivery
            else nullcontext()
        )
        with self.lock(self.store, key), guard:
            if self.recycle.resolve(repo) != (key, path):
                raise DomainError("预览已关闭或数据集正在删除", 409)
            recycle = self.recycle._load(key, path)
            if not self.recycle.settings.read_only:
                recycle = self.recycle._recover(recycle)
            if (recycle.get("operation") or {}).get("state") in {"running", "pending"}:
                raise DomainError("正在清理数据集，请完成后刷新评分", 409)
            generation = recycle.get("cleanup_generation", 0)
            info = self.recycle._info(path)
            total = int(info["total_episodes"])
            row = self._load(dataset, generation)
            self._migrate(row, recycle)
            if episode is not None and not 0 <= episode < total:
                raise DomainError("Episode 编号不存在", 404)
            try:
                shards, scores = read_metadata(path, info)
            except (OSError, ValueError) as exc:
                raise DomainError(
                    "LeRobot 评分元数据读取失败，请核对数据集", 409
                ) from exc
            if body is not None:
                if str(episode) in recycle.get("entries", {}):
                    raise DomainError("Episode 已在回收站，恢复后才能评分", 409)
                if body.generation != generation:
                    raise DomainError("Episode 编号已更新，请刷新页面后重新评分", 409)
                previous = row["episodes"].get(str(episode), {})
                if body.revision != previous.get("revision", 0):
                    raise DomainError("评分已被更新，请读取最新评分后重试", 409)
                if (
                    row.get("storage") == "pending"
                    and row.get("pending_episode") != episode
                ):
                    raise DomainError("上次评分尚未同步，请先重试对应 Episode", 409)
                code, stamp = f"{dataset}/episode_{episode}", time.time()
                event = {
                    "code": code,
                    "score": body.score,
                    "updated_at": stamp,
                    "updated_by": actor,
                    "generation": generation,
                }
                if delivery:
                    manifest = read_json(
                        path.parent / "delivery.json",
                        self.recycle.settings.max_manifest_bytes,
                    )
                    ids = manifest.get("episode_ids")
                    if not isinstance(ids, list) or len(ids) != total:
                        raise DomainError("交付清单与 Episode 数量不一致", 409)
                    if previous.get("episode_id", ids[episode]) != ids[episode]:
                        raise DomainError(
                            "评分对应的 episode_id 已变化，请核对数据集", 409
                        )
                    event["episode_id"] = ids[episode]
                if (
                    row.get("storage") != "pending"
                    or previous.get("score") != body.score
                ):
                    row["episodes"][str(episode)] = {
                        **event,
                        "episode": episode,
                        "revision": body.revision + 1,
                        "history": previous.get("history", []) + [event],
                    }

                try:
                    self._publish(path, row, shards, scores, episode, delivery=delivery)
                except (OSError, ValueError) as exc:
                    raise DomainError(
                        "LeRobot 评分同步失败，请刷新后重试", 500
                    ) from exc

            def public(ep):
                rating = row["episodes"].get(str(ep), {})
                score = scores.get(ep, rating.get("score"))
                storage = "lerobot" if ep in scores else None
                if rating and not rating.get("synced"):
                    score = rating["score"]
                    storage = (
                        "pending" if row.get("pending_episode") == ep else "server_only"
                    )
                elif rating and ep not in scores:
                    storage = "server_only"
                return {
                    "episode": ep,
                    "storage": storage,
                    "code": f"{dataset}/episode_{ep}",
                    "score": score,
                    "revision": rating.get("revision", 0),
                    "updated_at": rating.get("updated_at"),
                    "updated_by": rating.get("updated_by"),
                }

            result = {
                "dataset_id": dataset,
                "generation": generation,
                "total_episodes": total,
                "storage": row.get(
                    "storage", "server_only" if row["episodes"] else None
                ),
            }
            if episode is None:
                indices = {int(index) for index in row["episodes"]}
                indices.update(
                    index for index, score in scores.items() if score is not None
                )
                result["ratings"] = [public(index) for index in sorted(indices)]
                locations = {item["storage"] for item in result["ratings"]}
                result["storage"] = (
                    next(iter(locations)) if len(locations) == 1 else None
                )
            else:
                result["rating"] = public(episode)
                result["storage"] = result["rating"]["storage"]
            return result


def register_rating_routes(app, transport):
    ratings = EpisodeRatings(transport.store, transport.recycle)
    app.state.episode_ratings = ratings

    @app.get("/api/episode-ratings/{dataset_id}")
    async def list_ratings(dataset_id: str):
        result = await asyncio.to_thread(ratings.access, dataset_id)
        return JSONResponse(result, headers={"Cache-Control": "no-store"})

    @app.get("/api/episode-ratings/{dataset_id}/{episode}")
    async def get_rating(dataset_id: str, episode: int):
        result = await asyncio.to_thread(ratings.access, dataset_id, episode)
        return JSONResponse(result, headers={"Cache-Control": "no-store"})

    @app.put("/api/episode-ratings/{dataset_id}/{episode}")
    async def put_rating(
        request: Request, dataset_id: str, episode: int, body: RatingWrite
    ):
        principal = getattr(request.state, "principal", None)
        origin = request.headers.get("origin")
        if origin:
            parsed = urlsplit(origin)
            if (parsed.scheme, parsed.netloc) != (
                request.url.scheme,
                request.url.netloc,
            ):
                raise DomainError("拒绝跨站评分请求", 403)
        elif getattr(principal, "auth_method", "") != "service-token":
            raise DomainError("评分请求缺少同源信息", 403)
        actor = getattr(principal, "username", None) or "trusted-network"
        result = await asyncio.to_thread(
            ratings.access, dataset_id, episode, body, actor
        )
        return JSONResponse(result, headers={"Cache-Control": "no-store"})
