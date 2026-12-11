"""Validate H800 identities through Atlas; keep Arclient sessions independent."""
from __future__ import annotations

import asyncio
import hashlib
import re
import secrets
import threading
import time

import httpx

from .core import DomainError

ATLAS_ORIGIN = "https://atlas.int.mintibot.com"
LOGIN_NODES = tuple(f"h800-node{i}" for i in range(11, 17))
SESSION_AGE = 24 * 3600


class AtlasAuth:
    def __init__(self):
        self.sessions = {}
        self.lock = threading.Lock()
        self.slots = asyncio.Semaphore(4)

    @staticmethod
    def digest(token):
        return hashlib.sha256((token or "").encode()).hexdigest()

    def resolve(self, token):
        with self.lock:
            key = self.digest(token)
            session = self.sessions.get(key)
            if session and session["deadline"] > time.monotonic():
                return {k: session[k] for k in ("username", "node")}
            self.sessions.pop(key, None)
        return None

    def revoke(self, token):
        with self.lock:
            self.sessions.pop(self.digest(token), None)

    def issue(self, identity, previous=None):
        with self.lock:
            now = time.monotonic()
            self.sessions = {k: v for k, v in self.sessions.items() if v["deadline"] > now}
            if len(self.sessions) >= 1000:
                raise DomainError("登录会话已满，请稍后重试", 503)
            token = secrets.token_urlsafe(32)
            self.sessions[self.digest(token)] = {**identity, "deadline": now + SESSION_AGE}
            self.sessions.pop(self.digest(previous), None)
            return token

    async def authenticate(self, body):
        if not isinstance(body, dict):
            raise DomainError("请输入有效的 H800 用户名和密码", 400)
        username, password, node = body.get("username"), body.get("password"), body.get("node")
        if (not isinstance(username, str)
                or not re.fullmatch(r"[a-zA-Z0-9_][a-zA-Z0-9_.-]{0,63}", username)
                or not isinstance(password, str) or not 0 < len(password) <= 512
                or any(c in password for c in "\x00\r\n")):
            raise DomainError("请输入有效的 H800 用户名和密码", 400)
        if node not in LOGIN_NODES:
            raise DomainError("请选择列表中的登录节点", 400)
        try:
            await asyncio.wait_for(self.slots.acquire(), timeout=1)
        except asyncio.TimeoutError:
            raise DomainError("登录繁忙，请稍后重试", 429)
        try:
            # Fixed, certificate-verified HTTPS destination. No redirects or env proxy.
            async with httpx.AsyncClient(timeout=22, trust_env=False, follow_redirects=False) as client:
                response = await client.post(
                    ATLAS_ORIGIN + "/auth/login",
                    headers={"Origin": ATLAS_ORIGIN, "X-Atlas-Action": "login"},
                    json={"username": username, "password": password, "node": node},
                )
                if response.status_code == 401:
                    raise DomainError("H800 用户名或密码错误", 401)
                if response.status_code == 429:
                    raise DomainError("登录尝试过多或节点繁忙，请稍后重试", 429)
                if response.status_code != 200:
                    raise DomainError("H800 登录服务暂时不可用，请稍后重试或选择其他节点", 503)
                try:
                    valid = response.json().get("user") == username and bool(client.cookies.get("__Host-h800atlas_session"))
                except (ValueError, AttributeError):
                    valid = False
                finally:
                    # Atlas creates a worker while checking SSH. Release that temporary
                    # worker; never retain the upstream cookie or password in Arclient.
                    try:
                        await client.post(ATLAS_ORIGIN + "/auth/logout", timeout=5,
                                          headers={"Origin": ATLAS_ORIGIN, "X-Atlas-Action": "logout"})
                    except httpx.HTTPError:
                        pass
                if not valid:
                    raise DomainError("H800 登录服务返回无效身份，请稍后重试", 503)
        except httpx.HTTPError:
            raise DomainError("无法连接 H800 登录服务，请稍后重试", 503)
        finally:
            self.slots.release()
        return {"username": username, "node": node}
