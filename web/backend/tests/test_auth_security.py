"""
인증·권한 회귀 테스트.
- 관리자 전용 API 보호, IDOR 차단, 관리자 로그인 제한, OAuth state 검증, 쿠키 secure 플래그.
- DB가 없으므로 인증을 통과한 요청은 500이 될 수 있음 → "401/403이 아닌지"로 통과 여부만 판단.
"""
import json

import pytest
from fastapi.routing import APIRoute
from starlette.requests import Request

from conftest import app, auth_module, call

ADMIN_PREFIXES = ("/api/logs", "/api/admin", "/api/metrics")
ADMIN_ONLY = [
    ("GET", "/api/logs/dashboard"),
    ("DELETE", "/api/logs/purge"),
    ("POST", "/api/logs/alerts/config"),
    ("POST", "/api/logs/recovery/config"),
    ("GET", "/api/admin/system/status"),
    ("GET", "/api/admin/docker/containers"),
    ("GET", "/api/metrics/stats"),
    ("GET", "/api/metrics/realtime"),
    ("POST", "/api/products"),
    ("DELETE", "/api/products/123"),
]
PRODUCT_BODY = {
    "model_code": "x", "prod_name": "x", "base_price": 1,
    "category_code": "x", "img_hdfs_path": "x",
}
AUTH_FAIL = (401, 403)


def _admin_login(headers: dict | None = None):
    return call(
        "POST", "/api/auth/admin/login", headers=headers,
        json={"username": "admin_test", "password": "pw-test-123"},
    )


# ── 관리자 전용 API ──────────────────────────────

def test_every_admin_route_has_require_admin():
    routes = [r for r in app.routes if isinstance(r, APIRoute) and r.path.startswith(ADMIN_PREFIXES)]
    missing = [
        r.path for r in routes
        if not any(d.call is auth_module.require_admin for d in r.dependant.dependencies)
    ]
    assert routes, "관리자 라우트를 찾지 못함"
    assert missing == []


@pytest.mark.parametrize("method,path", ADMIN_ONLY)
def test_admin_api_rejects_anonymous(redis_stub, method, path):
    assert call(method, path, json=PRODUCT_BODY).status_code == 401


@pytest.mark.parametrize("method,path", ADMIN_ONLY)
def test_admin_api_rejects_regular_user(redis_stub, method, path):
    redis_stub.set("session:alice-tok", json.dumps({"user_id": "alice"}))
    resp = call(method, path, cookies={"session_token": "alice-tok"}, json=PRODUCT_BODY)
    assert resp.status_code == 401


def test_admin_login_grants_access(redis_stub):
    login = _admin_login()
    assert login.status_code == 200
    token = login.cookies.get("admin_session_token")
    assert token
    resp = call("GET", "/api/admin/system/status", cookies={"admin_session_token": token})
    assert resp.status_code not in AUTH_FAIL


# ── IDOR ────────────────────────────────────────

def test_user_lookup_only_self_or_admin(redis_stub):
    redis_stub.set("session:alice-tok", json.dumps({"user_id": "alice"}))
    redis_stub.set("session:bob-tok", json.dumps({"user_id": "bob"}))

    assert call("GET", "/api/auth/users/alice").status_code == 403
    assert call("GET", "/api/auth/users/alice", cookies={"session_token": "bob-tok"}).status_code == 403
    assert call("GET", "/api/auth/users/alice", cookies={"session_token": "alice-tok"}).status_code not in AUTH_FAIL

    admin_token = _admin_login().cookies.get("admin_session_token")
    resp = call("GET", "/api/auth/users/alice", cookies={"admin_session_token": admin_token})
    assert resp.status_code not in AUTH_FAIL


def test_legacy_search_log_endpoint_removed(redis_stub):
    assert call("GET", "/api/search/logs/alice").status_code in (404, 405)


# ── 관리자 로그인 보강 ──────────────────────────

def test_admin_login_rate_limited_after_repeated_failures(redis_stub):
    for _ in range(auth_module.ADMIN_LOGIN_MAX_FAILS):
        bad = call("POST", "/api/auth/admin/login", json={"username": "admin_test", "password": "wrong"})
        assert bad.status_code == 403
    # 한도 초과 후에는 올바른 비밀번호도 차단
    assert _admin_login().status_code == 429


def test_admin_login_success_resets_fail_counter(redis_stub):
    for _ in range(2):
        call("POST", "/api/auth/admin/login", json={"username": "admin_test", "password": "wrong"})
    assert _admin_login().status_code == 200
    assert not any(k.startswith("admin_login_fail:") for k in redis_stub.keys("*"))


def test_session_cookie_secure_only_behind_https(redis_stub):
    https = _admin_login(headers={"x-forwarded-proto": "https"})
    plain = _admin_login()
    assert "secure" in https.headers["set-cookie"].lower()
    assert "secure" not in plain.headers["set-cookie"].lower()


# ── OAuth state ─────────────────────────────────

def test_oauth_start_binds_state_to_cookie_and_redis(redis_stub):
    resp = call("GET", "/api/auth/oauth/google")
    assert resp.status_code in (302, 307)
    state = resp.cookies.get("oauth_state")
    assert state and f"state={state}" in resp.headers["location"]
    assert redis_stub.get(f"oauth_state:{state}") == "google"


def test_oauth_callback_rejects_state_without_matching_cookie(redis_stub, monkeypatch):
    # state 검증 실패 시 제공자와의 토큰 교환(외부 호출) 자체가 일어나면 안 됨
    def _no_token_exchange(*args, **kwargs):
        raise AssertionError("state 검증 전에 토큰 교환이 시도됨")

    monkeypatch.setattr(auth_module.httpx, "AsyncClient", _no_token_exchange)
    redis_stub.set("oauth_state:attacker-state", "google")
    resp = call("GET", "/api/auth/oauth/google/callback?code=c&state=attacker-state")
    assert resp.status_code in (302, 307)
    assert resp.headers["location"] == "/?error=oauth_failed"


def _request_with_cookie(state: str) -> Request:
    return Request({
        "type": "http", "method": "GET", "path": "/", "query_string": b"",
        "headers": [(b"cookie", f"oauth_state={state}".encode())],
    })


def test_oauth_state_is_single_use_and_provider_bound(redis_stub):
    redis_stub.set("oauth_state:s1", "google")
    assert auth_module._consume_oauth_state(_request_with_cookie("s1"), "google", "s1") is True
    assert auth_module._consume_oauth_state(_request_with_cookie("s1"), "google", "s1") is False  # 재사용

    redis_stub.set("oauth_state:s2", "google")
    assert auth_module._consume_oauth_state(_request_with_cookie("s2"), "naver", "s2") is False


# ── 공개 API는 그대로 ──────────────────────────

def test_public_endpoints_need_no_login(redis_stub):
    assert call("GET", "/api/auth/oauth/providers").status_code == 200
    assert call("GET", "/api/products").status_code not in AUTH_FAIL


# ── 업로드 파싱 (python-multipart 버전 회귀 방지) ──

def test_image_search_parses_multipart_and_rejects_non_image(redis_stub):
    import asyncio
    import httpx
    from conftest import _ASGI_TRANSPORT, _ASYNC_CLIENT

    async def _post() -> httpx.Response:
        async with _ASYNC_CLIENT(transport=_ASGI_TRANSPORT(app=app), base_url="http://testserver") as c:
            return await c.post(
                "/api/search/by-image",
                files={"image": ("note.txt", b"plain text", "text/plain")},
                data={"search_text": "검정 자켓"},
            )

    resp = asyncio.run(_post())
    assert resp.status_code == 400  # 422(폼 파싱 실패)가 아니라 확장자 검증에서 거부
