"""Human ratings, separate from Doctor scores and bound to dataset/episode codes."""

from __future__ import annotations

import asyncio
import hashlib
import time
from urllib.parse import urlsplit

from fastapi import Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field, StrictInt

from pipeline.shared.core import DomainError


class RatingWrite(BaseModel):
    model_config = ConfigDict(extra="forbid")
    score: StrictInt | None = Field(ge=0, le=4)
    revision: StrictInt = Field(ge=0)
    generation: StrictInt = Field(ge=0)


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
        if changed:
            self.store.put("episode_rating", row["id"], row)

    def access(self, dataset, episode=None, body=None, actor="trusted-network"):
        self.store._component(dataset)
        repo = f"bp/{dataset}"
        key, path = self.recycle.resolve(repo)
        with self.lock(self.store, key):
            if self.recycle.registry.lookup(repo) is None:
                raise DomainError("预览已关闭或数据集正在删除", 409)
            recycle = self.recycle._recover(self.recycle._load(key, path))
            if (recycle.get("operation") or {}).get("state") in {"running", "pending"}:
                raise DomainError("正在清理数据集，请完成后刷新评分", 409)
            generation = recycle.get("cleanup_generation", 0)
            total = int(self.recycle._info(path)["total_episodes"])
            row = self._load(dataset, generation)
            self._migrate(row, recycle)
            if episode is not None and not 0 <= episode < total:
                raise DomainError("Episode 编号不存在", 404)
            if body is not None:
                if str(episode) in recycle.get("entries", {}):
                    raise DomainError("Episode 已在回收站，恢复后才能评分", 409)
                if body.generation != generation:
                    raise DomainError("Episode 编号已更新，请刷新页面后重新评分", 409)
                previous = row["episodes"].get(str(episode), {})
                if body.revision != previous.get("revision", 0):
                    raise DomainError("评分已被更新，请读取最新评分后重试", 409)
                code, stamp = f"{dataset}/episode_{episode}", time.time()
                event = {
                    "code": code,
                    "score": body.score,
                    "updated_at": stamp,
                    "updated_by": actor,
                    "generation": generation,
                }
                row["episodes"][str(episode)] = {
                    **event,
                    "episode": episode,
                    "revision": body.revision + 1,
                    "history": previous.get("history", []) + [event],
                }
                self.store.put("episode_rating", row["id"], row)

            def public(ep):
                rating = row["episodes"].get(str(ep), {})
                return {
                    "episode": ep,
                    "code": f"{dataset}/episode_{ep}",
                    "score": rating.get("score"),
                    "revision": rating.get("revision", 0),
                    "updated_at": rating.get("updated_at"),
                    "updated_by": rating.get("updated_by"),
                }

            result = {
                "dataset_id": dataset,
                "generation": generation,
                "total_episodes": total,
            }
            if episode is None:
                result["ratings"] = [public(int(ep)) for ep in row["episodes"]]
            else:
                result["rating"] = public(episode)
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
