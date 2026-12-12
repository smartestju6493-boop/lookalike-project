"""
백엔드 보안 회귀 테스트 공통 설정.
- 실제 DB/Redis 없이 실행되도록 Redis만 fakeredis로 대체 (DB 접근 API는 인증 통과 여부만 검증).
- 설정(lru_cache)이 import 시점에 고정되므로 앱 import 전에 환경변수를 주입.
"""
import asyncio
import os
import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(REPO_ROOT))

os.environ.update(
    APP_ENV="test",
    ADMIN_USERNAME="admin_test",
    ADMIN_PASSWORD="pw-test-123",
    GOOGLE_CLIENT_ID="test-google-id",
    GOOGLE_CLIENT_SECRET="test-google-secret",
)

import fakeredis  # noqa: E402
import httpx  # noqa: E402

import web.backend.app.routers.auth as auth_module  # noqa: E402
from web.backend.app.main import app  # noqa: E402

# 테스트에서 앱 쪽 httpx.AsyncClient를 막아도 테스트 클라이언트는 영향받지 않도록 원본 보관
_ASYNC_CLIENT = httpx.AsyncClient
_ASGI_TRANSPORT = httpx.ASGITransport


@pytest.fixture
def redis_stub(monkeypatch: pytest.MonkeyPatch) -> fakeredis.FakeRedis:
    """테스트마다 비어 있는 Redis로 교체 (세션·state·로그인 실패 카운터 격리)."""
    stub = fakeredis.FakeRedis(decode_responses=True)
    monkeypatch.setattr(auth_module, "get_redis", lambda: stub)
    return stub


def call(
    method: str,
    url: str,
    cookies: dict | None = None,
    headers: dict | None = None,
    json: dict | None = None,
) -> httpx.Response:
    """
    lifespan(DB 초기화) 없이 ASGI 앱에 직접 요청.
    - httpx 0.28과 호환되지 않는 TestClient 대신 ASGITransport 사용.
    """

    async def _send() -> httpx.Response:
        transport = _ASGI_TRANSPORT(app=app)
        async with _ASYNC_CLIENT(
            transport=transport, base_url="http://testserver", cookies=cookies or {}
        ) as client:
            return await client.request(method, url, headers=headers, json=json)

    return asyncio.run(_send())
