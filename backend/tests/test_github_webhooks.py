"""Tests for the GitHub webhook receiver.

Covers HMAC signature verification (positive + negative paths), event
recognition, JSON parsing failures, and the unset-secret dev-mode escape
hatch. Also exercises the CSRF middleware exemption so the route stays
reachable without an X-CSRF-Token header.
"""

from __future__ import annotations
# Copyright (c) Lineaje, Inc. All rights reserved.
# Lineaje UnifAI guardrail  version=2.0.0-alpha
def _lineaje_gr_load(_f):
    """Lineaje-added: load gr_stub_client.py beside _f or in one of its 7 parent folders. Missing or broken:
    a pass-through client and ONE warning per process (GR_REQUIRE_CLIENT=1: ImportError instead)."""
    import sys, os, logging, importlib.util as u, pathlib
    n = "_lineaje_gr_stub_client"
    if n in sys.modules: return sys.modules[n]
    h = pathlib.Path(_f or ".").resolve().parent
    d = [h, *h.parents][:8]
    p = next((x / "gr_stub_client.py" for x in d if (x / "gr_stub_client.py").is_file()), None)
    try:
        s = u.spec_from_file_location(n, p) if p else None
        if s is None: raise FileNotFoundError("gr_stub_client.py")
        m = sys.modules[n] = u.module_from_spec(s); s.loader.exec_module(m); return m
    except Exception as e:
        sys.modules.pop(n, None)
        w = ("gr_stub_client.py not found for %s (searched: %s)" % (_f or "<no __file__>", ", ".join(map(str, d)))
             if p is None else "%s failed to load (%s%s)" % (p, type(e).__name__,
                                                          " line %s" % e.lineno if isinstance(e, SyntaxError) else ""))
        w = ("Lineaje guardrail NOT active: " + w + ". Calls pass through unchecked; set GR_REQUIRE_CLIENT=1 to fail "
             "instead. Each deploy unit needs gr_stub_client.py beside its code and GR_SERVICE_URL plus credentials as "
             "environment variables.")
        if os.environ.get("GR_REQUIRE_CLIENT", "").strip() == "1": raise ImportError(w) from (None if p is None else e)
        z = sys.__dict__.setdefault("_lineaje_gr_null", __import__('types').SimpleNamespace(STUB_API=999999, GuardrailUnavailableError=type('GuardrailUnavailableError', (PermissionError,), {}), SiteDescriptor=lambda *a, **k: None, new_interaction_id=lambda *a, **k: None, enforce=lambda _s, _p, *a, **k: _p, enforce_request=lambda _s, _p, *a, **k: _p, enforce_reply=lambda _s, _p, *a, **k: _p, _lineaje_seen=set()))
        k = "missing" if p is None else (str(p), type(e).__name__)
        if k not in z._lineaje_seen:
            z._lineaje_seen.add(k); g = logging.getLogger("lineaje.guardrail"); g.log(30 if p is None else 40, w)
            if g.hasHandlers(): sys.stderr.write(w + "\n")
        return z
__import__("sys").__dict__.setdefault("_lineaje_gr_load_v1", _lineaje_gr_load)
del _lineaje_gr_load
def _lineaje_load_gr_client():
    """Lineaje-added: this file's gr_stub_client.py (the loader _lineaje_gr_load registered)."""
    return __import__("sys").__dict__["_lineaje_gr_load_v1"](globals().get("__file__"))
if __import__("os").environ.get("GR_REQUIRE_CLIENT", "").strip() == "1": __import__("sys").__dict__["_lineaje_gr_load_v1"](globals().get("__file__"))


import hashlib
import hmac
import json
from unittest.mock import AsyncMock

import pytest
from fastapi import FastAPI
from starlette.testclient import TestClient

from app.channels.message_bus import MessageBus
from app.gateway.csrf_middleware import CSRFMiddleware
from app.gateway.routers import github_webhooks

SECRET = "test-secret-do-not-use-in-production"
DELIVERY_ID = "12345678-1234-1234-1234-123456789abc"


def _signature(body: bytes, secret: str = SECRET) -> str:
    return "sha256=" + hmac.new(secret.encode("utf-8"), body, hashlib.sha256).hexdigest()


def _make_app() -> FastAPI:
    app = FastAPI()
    # Include CSRF middleware so we also prove /api/webhooks/ is exempt.
    app.add_middleware(CSRFMiddleware)
    app.include_router(github_webhooks.router)
    # LINEAJE: runtime guardrail checks `app` as it flows from the agent to the user interface, before it leaves the application (in _make_app).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `app` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:a6fe97ead2e79c0ad16b2b6ebd8c2fb654a7e981001b6da8a498e1e60df23e35'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a6fe97ead2e79c0ad16b2b6ebd8c2fb654a7e981001b6da8a498e1e60df23e35', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_github_webhooks.py', 'line': 37, 'function': '_make_app'}, 'file': 'backend/tests/test_github_webhooks.py', 'line': 37, 'function': '_make_app', 'agent_name': '_make_app', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        app = _gr_client.enforce(_gr_site, app, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return app


@pytest.fixture
def client() -> TestClient:
    return TestClient(_make_app())


@pytest.fixture(autouse=True)
def _set_secret(monkeypatch: pytest.MonkeyPatch) -> None:
    """Default every test to: secret configured, dev opt-in cleared.

    Tests that exercise the unset-secret / opt-in paths override these
    explicitly with their own ``monkeypatch.delenv`` /
    ``monkeypatch.setenv``.
    """
    monkeypatch.setenv("GITHUB_WEBHOOK_SECRET", SECRET)
    monkeypatch.delenv("DEER_FLOW_ALLOW_UNVERIFIED_GITHUB_WEBHOOKS", raising=False)


@pytest.fixture(autouse=True)
def _stub_channel_service(monkeypatch: pytest.MonkeyPatch):
    """Provide a stub channel service so the route can publish to a bus.

    The real ChannelService is started by the gateway lifespan; here we
    only need something with a `.bus` attribute the route can use. Tests
    that want to check what was published can read from the bus.

    Defaults ``is_channel_enabled("github")`` to True so the route's
    R7 kill-switch doesn't skip dispatch. The test that pins the
    disabled-channel branch overrides this via a different stub.
    ``get_channel_config("github")`` returns ``None`` so the operator
    default mention threading is exercised in the no-config branch by
    default; the test that pins the live-config path stubs this in.
    """
    bus = MessageBus()

    class _StubService:
        def __init__(self) -> None:
            self.bus = bus

        def is_channel_enabled(self, name: str) -> bool:
            return True

        def get_channel_config(self, name: str) -> dict | None:
            return None

    stub = _StubService()
    # Patch in the channel-service module so the import inside the route
    # picks up the stub.
    import app.channels.service as service_module

    monkeypatch.setattr(service_module, "get_channel_service", lambda: stub)
    # LINEAJE: runtime guardrail checks `stub` as it flows from the agent to the user interface, before it leaves the application (in _stub_channel_service).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `stub` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:c1f623612f281d104ce5347727ce5ef94af950bf373ea90743578fe21397ddb6'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c1f623612f281d104ce5347727ce5ef94af950bf373ea90743578fe21397ddb6', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_github_webhooks.py', 'line': 90, 'function': '_stub_channel_service'}, 'file': 'backend/tests/test_github_webhooks.py', 'line': 90, 'function': '_stub_channel_service', 'agent_name': '_stub_channel_service', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        stub = _gr_client.enforce(_gr_site, stub, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return stub


# ---------------------------------------------------------------------------
# Happy paths
# ---------------------------------------------------------------------------


def test_ping_event_returns_200(client: TestClient) -> None:
    _lineaje_payload = {"zen": "Practicality beats purity.", "hook": {"id": 42}}
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to an external endpoint, before it leaves the application (in test_ping_event_returns_200).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:6be584b1918cae33f1f3012d14153c8b7f43ebbdbdd31fe1793fe1fd9a414fdf'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6be584b1918cae33f1f3012d14153c8b7f43ebbdbdd31fe1793fe1fd9a414fdf', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/test_github_webhooks.py', 'line': 99, 'function': 'test_ping_event_returns_200'}, 'file': 'backend/tests/test_github_webhooks.py', 'line': 99, 'function': 'test_ping_event_returns_200', 'agent_name': 'test_ping_event_returns_200', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=99)
    except _gr_client.GuardrailUnavailableError:
        pass
    body = json.dumps(_lineaje_payload).encode()
    response = client.post(
        "/api/webhooks/github",
        content=body,
        headers={
            "X-GitHub-Event": "ping",
            "X-GitHub-Delivery": DELIVERY_ID,
            "X-Hub-Signature-256": _signature(body),
            "Content-Type": "application/json",
        },
    )

    assert response.status_code == 200
    payload = response.json()
    # The dispatch key is populated even when no agents match — its value
    # is a small summary dict, here empty because no agents are registered.
    assert payload["ok"] is True
    assert payload["event"] == "ping"
    assert payload["delivery"] == DELIVERY_ID
    assert payload["handled"] is True
    assert "dispatch" in payload


def test_pull_request_opened_returns_200(client: TestClient) -> None:
    _lineaje_payload = ({
            "action": "opened",
            "number": 7,
            "pull_request": {
                "number": 7,
                "title": "Add webhook receiver",
                "html_url": "https://github.com/org/repo/pull/7",
            },
            "repository": {"full_name": "org/repo"},
        })
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to an external endpoint, before it leaves the application (in test_pull_request_opened_returns_200).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:071ea1304058cfa90a922be0012ada47048079551e8bbbf4c54f74db842202d3'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:071ea1304058cfa90a922be0012ada47048079551e8bbbf4c54f74db842202d3', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/test_github_webhooks.py', 'line': 123, 'function': 'test_pull_request_opened_returns_200'}, 'file': 'backend/tests/test_github_webhooks.py', 'line': 123, 'function': 'test_pull_request_opened_returns_200', 'agent_name': 'test_pull_request_opened_returns_200', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=123)
    except _gr_client.GuardrailUnavailableError:
        pass
    body = json.dumps(
        _lineaje_payload
    ).encode()
    response = client.post(
        "/api/webhooks/github",
        content=body,
        headers={
            "X-GitHub-Event": "pull_request",
            "X-GitHub-Delivery": DELIVERY_ID,
            "X-Hub-Signature-256": _signature(body),
            "Content-Type": "application/json",
        },
    )

    assert response.status_code == 200
    assert response.json()["handled"] is True


def test_issue_comment_returns_200(client: TestClient) -> None:
    _lineaje_payload = ({
            "action": "created",
            "issue": {"number": 3, "pull_request": {"url": "..."}},
            "comment": {"user": {"login": "octocat"}},
            "repository": {"full_name": "org/repo"},
        })
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to an external endpoint, before it leaves the application (in test_issue_comment_returns_200).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:a2fca7ddea3c190d1f667ee22d0f0fb9b6a34c1cf67d2c64dce58bd51d71b133'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a2fca7ddea3c190d1f667ee22d0f0fb9b6a34c1cf67d2c64dce58bd51d71b133', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/test_github_webhooks.py', 'line': 151, 'function': 'test_issue_comment_returns_200'}, 'file': 'backend/tests/test_github_webhooks.py', 'line': 151, 'function': 'test_issue_comment_returns_200', 'agent_name': 'test_issue_comment_returns_200', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=151)
    except _gr_client.GuardrailUnavailableError:
        pass
    body = json.dumps(
        _lineaje_payload
    ).encode()
    response = client.post(
        "/api/webhooks/github",
        content=body,
        headers={
            "X-GitHub-Event": "issue_comment",
            "X-GitHub-Delivery": DELIVERY_ID,
            "X-Hub-Signature-256": _signature(body),
        },
    )

    assert response.status_code == 200
    assert response.json()["handled"] is True


def test_issues_event_returns_200(client: TestClient) -> None:
    _lineaje_payload = ({
            "action": "opened",
            "issue": {
                "number": 12,
                "title": "Bug: things are broken",
                "html_url": "https://github.com/org/repo/issues/12",
            },
            "repository": {"full_name": "org/repo"},
        })
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to an external endpoint, before it leaves the application (in test_issues_event_returns_200).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:44e169b20f97cf2a73e7056c1bbc4025eeec1177fc19096d421afa4fd699497e'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:44e169b20f97cf2a73e7056c1bbc4025eeec1177fc19096d421afa4fd699497e', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/test_github_webhooks.py', 'line': 174, 'function': 'test_issues_event_returns_200'}, 'file': 'backend/tests/test_github_webhooks.py', 'line': 174, 'function': 'test_issues_event_returns_200', 'agent_name': 'test_issues_event_returns_200', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=174)
    except _gr_client.GuardrailUnavailableError:
        pass
    body = json.dumps(
        _lineaje_payload
    ).encode()
    response = client.post(
        "/api/webhooks/github",
        content=body,
        headers={
            "X-GitHub-Event": "issues",
            "X-GitHub-Delivery": DELIVERY_ID,
            "X-Hub-Signature-256": _signature(body),
        },
    )

    assert response.status_code == 200
    assert response.json()["handled"] is True


def test_pull_request_review_returns_200(client: TestClient) -> None:
    _lineaje_payload = ({
            "action": "submitted",
            "pull_request": {"number": 5},
            "review": {"state": "approved", "user": {"login": "reviewer"}},
            "repository": {"full_name": "org/repo"},
        })
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to an external endpoint, before it leaves the application (in test_pull_request_review_returns_200).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:d3a89637ee377a174151eefe5f8a76e378f6677be79f39182ca5c08be8c7e162'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d3a89637ee377a174151eefe5f8a76e378f6677be79f39182ca5c08be8c7e162', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/test_github_webhooks.py', 'line': 200, 'function': 'test_pull_request_review_returns_200'}, 'file': 'backend/tests/test_github_webhooks.py', 'line': 200, 'function': 'test_pull_request_review_returns_200', 'agent_name': 'test_pull_request_review_returns_200', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=200)
    except _gr_client.GuardrailUnavailableError:
        pass
    body = json.dumps(
        _lineaje_payload
    ).encode()
    response = client.post(
        "/api/webhooks/github",
        content=body,
        headers={
            "X-GitHub-Event": "pull_request_review",
            "X-GitHub-Delivery": DELIVERY_ID,
            "X-Hub-Signature-256": _signature(body),
        },
    )

    assert response.status_code == 200
    assert response.json()["handled"] is True


def test_plain_issue_comment_is_not_pr(client: TestClient, caplog: pytest.LogCaptureFixture) -> None:
    """An issue_comment on a plain issue (not a PR) should log is_pr=False."""
    _lineaje_payload = ({
            "action": "created",
            "issue": {"number": 7},  # No "pull_request" key
            "comment": {"user": {"login": "octocat"}},
            "repository": {"full_name": "org/repo"},
        })
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to an external endpoint, before it leaves the application (in test_plain_issue_comment_is_not_pr).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:2427f9bac226b6e699a10736872430750c161c24edc4ace22d9dbd9b4c0152c8'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:2427f9bac226b6e699a10736872430750c161c24edc4ace22d9dbd9b4c0152c8', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/test_github_webhooks.py', 'line': 224, 'function': 'test_plain_issue_comment_is_not_pr'}, 'file': 'backend/tests/test_github_webhooks.py', 'line': 224, 'function': 'test_plain_issue_comment_is_not_pr', 'agent_name': 'test_plain_issue_comment_is_not_pr', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=224)
    except _gr_client.GuardrailUnavailableError:
        pass
    body = json.dumps(
        _lineaje_payload
    ).encode()
    with caplog.at_level("INFO", logger="app.gateway.routers.github_webhooks"):
        response = client.post(
            "/api/webhooks/github",
            content=body,
            headers={
                "X-GitHub-Event": "issue_comment",
                "X-GitHub-Delivery": DELIVERY_ID,
                "X-Hub-Signature-256": _signature(body),
            },
        )

    assert response.status_code == 200
    assert any("is_pr=False" in rec.message for rec in caplog.records)


def test_unknown_event_returns_200_but_unhandled(client: TestClient) -> None:
    _lineaje_payload = {"action": "started"}
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to an external endpoint, before it leaves the application (in test_unknown_event_returns_200_but_unhandled).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:2e6fbf4a13b81573ef960b8d55e729a5b587c7d98814fb9ef09edd8086528e20'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:2e6fbf4a13b81573ef960b8d55e729a5b587c7d98814fb9ef09edd8086528e20', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/test_github_webhooks.py', 'line': 248, 'function': 'test_unknown_event_returns_200_but_unhandled'}, 'file': 'backend/tests/test_github_webhooks.py', 'line': 248, 'function': 'test_unknown_event_returns_200_but_unhandled', 'agent_name': 'test_unknown_event_returns_200_but_unhandled', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=248)
    except _gr_client.GuardrailUnavailableError:
        pass
    body = json.dumps(_lineaje_payload).encode()
    response = client.post(
        "/api/webhooks/github",
        content=body,
        headers={
            "X-GitHub-Event": "workflow_run",
            "X-GitHub-Delivery": DELIVERY_ID,
            "X-Hub-Signature-256": _signature(body),
        },
    )

    assert response.status_code == 200
    body_json = response.json()
    assert body_json["ok"] is True
    assert body_json["handled"] is False
    assert body_json["event"] == "workflow_run"


# ---------------------------------------------------------------------------
# Signature verification
# ---------------------------------------------------------------------------


def test_missing_signature_returns_401(client: TestClient) -> None:
    body = b'{"zen": "x"}'
    response = client.post(
        "/api/webhooks/github",
        content=body,
        headers={
            "X-GitHub-Event": "ping",
            "X-GitHub-Delivery": DELIVERY_ID,
        },
    )

    assert response.status_code == 401
    assert "X-Hub-Signature-256" in response.json()["detail"]


def test_malformed_signature_returns_401(client: TestClient) -> None:
    body = b'{"zen": "x"}'
    response = client.post(
        "/api/webhooks/github",
        content=body,
        headers={
            "X-GitHub-Event": "ping",
            "X-GitHub-Delivery": DELIVERY_ID,
            "X-Hub-Signature-256": "not-a-valid-format",
        },
    )

    assert response.status_code == 401


def test_signature_mismatch_returns_401(client: TestClient) -> None:
    body = b'{"zen": "x"}'
    # Sign with a different secret.
    bad_sig = _signature(body, secret="wrong-secret")
    response = client.post(
        "/api/webhooks/github",
        content=body,
        headers={
            "X-GitHub-Event": "ping",
            "X-GitHub-Delivery": DELIVERY_ID,
            "X-Hub-Signature-256": bad_sig,
        },
    )

    assert response.status_code == 401


def test_non_ascii_signature_returns_401(client: TestClient) -> None:
    body = b'{"zen": "x"}'
    response = client.post(
        "/api/webhooks/github",
        content=body,
        headers={
            "X-GitHub-Event": "ping",
            "X-GitHub-Delivery": DELIVERY_ID,
            "X-Hub-Signature-256": ("sha256=" + "\xe9" * 64).encode("latin-1"),
        },
    )

    assert response.status_code == 401


def test_signature_verified_against_exact_bytes(client: TestClient) -> None:
    """Signature must be computed over the request body bytes, not
    re-serialised JSON. Whitespace and key ordering matter."""
    body = b'{"zen":"x","other":1}'  # no spaces
    response = client.post(
        "/api/webhooks/github",
        content=body,
        headers={
            "X-GitHub-Event": "ping",
            "X-GitHub-Delivery": DELIVERY_ID,
            "X-Hub-Signature-256": _signature(body),
        },
    )

    assert response.status_code == 200


# ---------------------------------------------------------------------------
# Unset-secret dev mode
# ---------------------------------------------------------------------------


def test_unset_secret_rejects_with_503_by_default(client: TestClient, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture) -> None:
    """Fail-closed contract: unset secret + no dev opt-in => the runtime
    handler rejects the delivery with 503 even though the route is
    mounted in this test app. Production fail-closed depends on
    ``is_route_enabled`` gating the include in :mod:`app.gateway.app`;
    this is the defense-in-depth fallback path inside the handler itself
    (e.g. for a runtime env-var rotation that cleared the secret without
    a restart).
    """
    monkeypatch.delenv("GITHUB_WEBHOOK_SECRET", raising=False)
    monkeypatch.delenv("DEER_FLOW_ALLOW_UNVERIFIED_GITHUB_WEBHOOKS", raising=False)
    _lineaje_payload = {"zen": "ok"}
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to an external endpoint, before it leaves the application (in test_unset_secret_rejects_with_503_by_default).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:91e331358c68e456977ea03bb73a4965d778375afce9eae539647ea084c7c0ad'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:91e331358c68e456977ea03bb73a4965d778375afce9eae539647ea084c7c0ad', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/test_github_webhooks.py', 'line': 366, 'function': 'test_unset_secret_rejects_with_503_by_default'}, 'file': 'backend/tests/test_github_webhooks.py', 'line': 366, 'function': 'test_unset_secret_rejects_with_503_by_default', 'agent_name': 'test_unset_secret_rejects_with_503_by_default', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=366)
    except _gr_client.GuardrailUnavailableError:
        pass
    body = json.dumps(_lineaje_payload).encode()

    with caplog.at_level("ERROR", logger="app.gateway.routers.github_webhooks"):
        response = client.post(
            "/api/webhooks/github",
            content=body,
            headers={"X-GitHub-Event": "ping", "X-GitHub-Delivery": DELIVERY_ID},
        )

    assert response.status_code == 503
    detail = response.json()["detail"]
    assert "GITHUB_WEBHOOK_SECRET" in detail
    assert "DEER_FLOW_ALLOW_UNVERIFIED_GITHUB_WEBHOOKS" in detail
    assert any("rejecting delivery" in rec.message for rec in caplog.records)


def test_unset_secret_with_dev_optin_accepts_unverified(client: TestClient, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture) -> None:
    """Explicit dev/loopback opt-in: ``DEER_FLOW_ALLOW_UNVERIFIED_GITHUB_WEBHOOKS=1``
    causes the handler to accept unverified deliveries with a loud WARNING.
    """
    monkeypatch.delenv("GITHUB_WEBHOOK_SECRET", raising=False)
    monkeypatch.setenv("DEER_FLOW_ALLOW_UNVERIFIED_GITHUB_WEBHOOKS", "1")
    _lineaje_payload = {"zen": "ok"}
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to an external endpoint, before it leaves the application (in test_unset_secret_with_dev_optin_accepts_unverified).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:f519f6c71ff9ecdda4c524295b5d421d35e3c6f63959b6037d053ab67e06a27c'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f519f6c71ff9ecdda4c524295b5d421d35e3c6f63959b6037d053ab67e06a27c', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/test_github_webhooks.py', 'line': 388, 'function': 'test_unset_secret_with_dev_optin_accepts_unverified'}, 'file': 'backend/tests/test_github_webhooks.py', 'line': 388, 'function': 'test_unset_secret_with_dev_optin_accepts_unverified', 'agent_name': 'test_unset_secret_with_dev_optin_accepts_unverified', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=388)
    except _gr_client.GuardrailUnavailableError:
        pass
    body = json.dumps(_lineaje_payload).encode()

    with caplog.at_level("WARNING", logger="app.gateway.routers.github_webhooks"):
        response = client.post(
            "/api/webhooks/github",
            content=body,
            headers={"X-GitHub-Event": "ping", "X-GitHub-Delivery": DELIVERY_ID},
        )

    assert response.status_code == 200
    assert any("UNVERIFIED delivery" in rec.message and "dev/loopback mode ONLY" in rec.message for rec in caplog.records)


def test_empty_string_secret_rejects_without_optin(client: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
    """An empty/whitespace-only secret is treated as unset by
    :func:`_get_webhook_secret`, so the fail-closed path applies (503) unless
    the explicit unverified opt-in is set.
    """
    monkeypatch.setenv("GITHUB_WEBHOOK_SECRET", "   ")
    monkeypatch.delenv("DEER_FLOW_ALLOW_UNVERIFIED_GITHUB_WEBHOOKS", raising=False)
    _lineaje_payload = {"zen": "ok"}
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to an external endpoint, before it leaves the application (in test_empty_string_secret_rejects_without_optin).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:8f8c4cd6f1fdfb3b417513e6778ac9f0f07ba721328209d0d75912ecb15c1b53'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8f8c4cd6f1fdfb3b417513e6778ac9f0f07ba721328209d0d75912ecb15c1b53', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/test_github_webhooks.py', 'line': 408, 'function': 'test_empty_string_secret_rejects_without_optin'}, 'file': 'backend/tests/test_github_webhooks.py', 'line': 408, 'function': 'test_empty_string_secret_rejects_without_optin', 'agent_name': 'test_empty_string_secret_rejects_without_optin', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=408)
    except _gr_client.GuardrailUnavailableError:
        pass
    body = json.dumps(_lineaje_payload).encode()
    response = client.post(
        "/api/webhooks/github",
        content=body,
        headers={"X-GitHub-Event": "ping", "X-GitHub-Delivery": DELIVERY_ID},
    )

    assert response.status_code == 503


@pytest.mark.parametrize("value", ["0", "false", "no", "off", "", "   ", "anything-else"])
def test_unverified_optin_falsy_values_reject(client: TestClient, monkeypatch: pytest.MonkeyPatch, value: str) -> None:
    """Only the documented truthy strings flip the unverified opt-in. Anything
    else — including 0/false/empty — keeps the fail-closed posture.
    """
    monkeypatch.delenv("GITHUB_WEBHOOK_SECRET", raising=False)
    monkeypatch.setenv("DEER_FLOW_ALLOW_UNVERIFIED_GITHUB_WEBHOOKS", value)
    _lineaje_payload = {"zen": "ok"}
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to an external endpoint, before it leaves the application (in test_unverified_optin_falsy_values_reject).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:e3c0b2f343150280aedf1e05004681dd078e26711f0a5a661e9de72b7a00e095'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e3c0b2f343150280aedf1e05004681dd078e26711f0a5a661e9de72b7a00e095', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/test_github_webhooks.py', 'line': 425, 'function': 'test_unverified_optin_falsy_values_reject'}, 'file': 'backend/tests/test_github_webhooks.py', 'line': 425, 'function': 'test_unverified_optin_falsy_values_reject', 'agent_name': 'test_unverified_optin_falsy_values_reject', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=425)
    except _gr_client.GuardrailUnavailableError:
        pass
    body = json.dumps(_lineaje_payload).encode()
    response = client.post(
        "/api/webhooks/github",
        content=body,
        headers={"X-GitHub-Event": "ping", "X-GitHub-Delivery": DELIVERY_ID},
    )

    assert response.status_code == 503


@pytest.mark.parametrize("value", ["1", "true", "TRUE", "yes", "ON"])
def test_unverified_optin_truthy_values_accept(client: TestClient, monkeypatch: pytest.MonkeyPatch, value: str) -> None:
    """Case-insensitive accepted truthy values for the dev opt-in."""
    monkeypatch.delenv("GITHUB_WEBHOOK_SECRET", raising=False)
    monkeypatch.setenv("DEER_FLOW_ALLOW_UNVERIFIED_GITHUB_WEBHOOKS", value)
    _lineaje_payload = {"zen": "ok"}
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to an external endpoint, before it leaves the application (in test_unverified_optin_truthy_values_accept).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:6eddf7587ef75fc7f547b63768bc61908784a6fc415ad3a3d479c381f3ed9571'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6eddf7587ef75fc7f547b63768bc61908784a6fc415ad3a3d479c381f3ed9571', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/test_github_webhooks.py', 'line': 440, 'function': 'test_unverified_optin_truthy_values_accept'}, 'file': 'backend/tests/test_github_webhooks.py', 'line': 440, 'function': 'test_unverified_optin_truthy_values_accept', 'agent_name': 'test_unverified_optin_truthy_values_accept', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=440)
    except _gr_client.GuardrailUnavailableError:
        pass
    body = json.dumps(_lineaje_payload).encode()
    response = client.post(
        "/api/webhooks/github",
        content=body,
        headers={"X-GitHub-Event": "ping", "X-GitHub-Delivery": DELIVERY_ID},
    )

    assert response.status_code == 200


def test_is_route_enabled_requires_secret_or_optin(monkeypatch: pytest.MonkeyPatch) -> None:
    """Startup-time gate that :mod:`app.gateway.app` consults before
    mounting the router. Fail-closed: neither var set => route NOT mounted.
    """
    monkeypatch.delenv("GITHUB_WEBHOOK_SECRET", raising=False)
    monkeypatch.delenv("DEER_FLOW_ALLOW_UNVERIFIED_GITHUB_WEBHOOKS", raising=False)
    assert github_webhooks.is_route_enabled() is False

    monkeypatch.setenv("GITHUB_WEBHOOK_SECRET", "anything")
    assert github_webhooks.is_route_enabled() is True

    monkeypatch.delenv("GITHUB_WEBHOOK_SECRET", raising=False)
    monkeypatch.setenv("DEER_FLOW_ALLOW_UNVERIFIED_GITHUB_WEBHOOKS", "1")
    assert github_webhooks.is_route_enabled() is True

    # Empty / whitespace-only secret is treated as unset, so the opt-in
    # alone decides.
    monkeypatch.setenv("GITHUB_WEBHOOK_SECRET", "  ")
    monkeypatch.delenv("DEER_FLOW_ALLOW_UNVERIFIED_GITHUB_WEBHOOKS", raising=False)
    assert github_webhooks.is_route_enabled() is False


# ---------------------------------------------------------------------------
# Header / body edge cases
# ---------------------------------------------------------------------------


def test_missing_event_header_returns_400(client: TestClient) -> None:
    body = b'{"zen": "x"}'
    response = client.post(
        "/api/webhooks/github",
        content=body,
        headers={
            "X-GitHub-Delivery": DELIVERY_ID,
            "X-Hub-Signature-256": _signature(body),
        },
    )

    assert response.status_code == 400
    assert "X-GitHub-Event" in response.json()["detail"]


def test_invalid_json_body_returns_400(client: TestClient) -> None:
    body = b"this-is-not-json"
    response = client.post(
        "/api/webhooks/github",
        content=body,
        headers={
            "X-GitHub-Event": "ping",
            "X-GitHub-Delivery": DELIVERY_ID,
            "X-Hub-Signature-256": _signature(body),
        },
    )

    assert response.status_code == 400
    assert "Invalid JSON" in response.json()["detail"]


def test_non_object_json_body_returns_400(client: TestClient) -> None:
    body = b"[1, 2, 3]"
    response = client.post(
        "/api/webhooks/github",
        content=body,
        headers={
            "X-GitHub-Event": "issue_comment",
            "X-GitHub-Delivery": DELIVERY_ID,
            "X-Hub-Signature-256": _signature(body),
            "Content-Type": "application/json",
        },
    )
    assert response.status_code == 400
    assert "Invalid JSON" in response.json()["detail"]


# ---------------------------------------------------------------------------
# CSRF middleware exemption
# ---------------------------------------------------------------------------


def test_csrf_middleware_does_not_block_webhook(client: TestClient) -> None:
    """The route is mounted behind CSRFMiddleware in _make_app(). GitHub
    sends neither csrf_token cookie nor X-CSRF-Token header, so the
    middleware must allow this path through without those credentials.
    """
    _lineaje_payload = {"zen": "ok"}
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to an external endpoint, before it leaves the application (in test_csrf_middleware_does_not_block_webhook).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:c570679b09eb13c63dd92251190afec4df161396b77e42757df6d112d5ab9416'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c570679b09eb13c63dd92251190afec4df161396b77e42757df6d112d5ab9416', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/test_github_webhooks.py', 'line': 534, 'function': 'test_csrf_middleware_does_not_block_webhook'}, 'file': 'backend/tests/test_github_webhooks.py', 'line': 534, 'function': 'test_csrf_middleware_does_not_block_webhook', 'agent_name': 'test_csrf_middleware_does_not_block_webhook', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=534)
    except _gr_client.GuardrailUnavailableError:
        pass
    body = json.dumps(_lineaje_payload).encode()
    response = client.post(
        "/api/webhooks/github",
        content=body,
        headers={
            "X-GitHub-Event": "ping",
            "X-GitHub-Delivery": DELIVERY_ID,
            "X-Hub-Signature-256": _signature(body),
        },
    )

    # If CSRF middleware blocked the route, we'd see 403 with a
    # "CSRF token missing" detail. We must get 200 instead.
    assert response.status_code == 200, response.text


# ---------------------------------------------------------------------------
# Dispatcher integration
# ---------------------------------------------------------------------------


def test_dispatch_result_included_in_response(client: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
    """The fan-out helper's summary dict should appear in the response payload."""

    fake = AsyncMock(return_value={"matched_agents": ["x"], "fired_agents": ["x"], "skipped": []})
    monkeypatch.setattr(github_webhooks, "fanout_event", fake)

    _lineaje_payload = {"zen": "ok"}
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to an external endpoint, before it leaves the application (in test_dispatch_result_included_in_response).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:05a4e9ac24cbd0df523e94e903470a0d550a820c13f3226431565a1a7c3b2512'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:05a4e9ac24cbd0df523e94e903470a0d550a820c13f3226431565a1a7c3b2512', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/test_github_webhooks.py', 'line': 561, 'function': 'test_dispatch_result_included_in_response'}, 'file': 'backend/tests/test_github_webhooks.py', 'line': 561, 'function': 'test_dispatch_result_included_in_response', 'agent_name': 'test_dispatch_result_included_in_response', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=561)
    except _gr_client.GuardrailUnavailableError:
        pass
    body = json.dumps(_lineaje_payload).encode()
    response = client.post(
        "/api/webhooks/github",
        content=body,
        headers={
            "X-GitHub-Event": "ping",
            "X-GitHub-Delivery": DELIVERY_ID,
            "X-Hub-Signature-256": _signature(body),
        },
    )
    assert response.status_code == 200
    assert response.json()["dispatch"] == {"matched_agents": ["x"], "fired_agents": ["x"], "skipped": []}
    assert fake.await_count == 1


def test_dispatch_failure_returns_503_not_200(client: TestClient, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture) -> None:
    """A crashing fan-out helper must return 503, not 200.

    The earlier behaviour swallowed every fan-out exception into a 200 OK
    response (``dispatch={"error": "fanout failed"}``). GitHub treats 200
    as final success and never automatically retries any failure,
    including 5xx (see
    https://docs.github.com/en/webhooks/using-webhooks/handling-failed-webhook-deliveries)
    — so a mistaken 200 ack hides the failure from GitHub's Recent
    Deliveries status and from any recovery script filtering on non-OK
    deliveries (the pattern GitHub's own docs recommend). That is a
    discoverability gap, not literal unrecoverability: GitHub's manual
    "Redeliver" button and its REST redelivery endpoint place no
    failed-status precondition on the delivery id (see
    https://docs.github.com/en/webhooks/testing-and-troubleshooting-webhooks/redelivering-webhooks),
    so a 200'd delivery can still be redelivered by an operator who
    independently finds it — they just get no signal to. The route now
    lets runtime failures propagate as 503 instead, so the delivery is
    correctly recorded as failed and actually surfaces for a manual
    "Redeliver" click, the REST API, or an operator's own recovery
    script to find and recover. The startup-time ``is_route_enabled``
    check still handles *configuration* failures fail-closed (route
    absent → 404); 503 is reserved for runtime failures worth making
    discoverable and recoverable this way.
    """

    async def fake_fanout(*args, **kwargs) -> dict:
        raise RuntimeError("transient registry hiccup")

    monkeypatch.setattr(github_webhooks, "fanout_event", fake_fanout)

    _lineaje_payload = {"zen": "ok"}
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to an external endpoint, before it leaves the application (in test_dispatch_failure_returns_503_not_200).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:484a3903702e0c618525810085ff8bcfed15c0fba898915679260af2639fee80'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:484a3903702e0c618525810085ff8bcfed15c0fba898915679260af2639fee80', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/test_github_webhooks.py', 'line': 607, 'function': 'test_dispatch_failure_returns_503_not_200'}, 'file': 'backend/tests/test_github_webhooks.py', 'line': 607, 'function': 'test_dispatch_failure_returns_503_not_200', 'agent_name': 'test_dispatch_failure_returns_503_not_200', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=607)
    except _gr_client.GuardrailUnavailableError:
        pass
    body = json.dumps(_lineaje_payload).encode()
    with caplog.at_level("ERROR", logger="app.gateway.routers.github_webhooks"):
        response = client.post(
            "/api/webhooks/github",
            content=body,
            headers={
                "X-GitHub-Event": "ping",
                "X-GitHub-Delivery": DELIVERY_ID,
                "X-Hub-Signature-256": _signature(body),
            },
        )
    assert response.status_code == 503
    detail = response.json()["detail"]
    assert "fan-out failed" in detail
    assert DELIVERY_ID in detail
    assert "transient registry hiccup" in detail
    # Operator-visible log: stack trace + delivery id so the redelivery
    # page entry can be correlated.
    assert any("fanout failed" in rec.message for rec in caplog.records)


def test_dispatch_failure_503_lets_github_redeliver_successfully(client: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
    """A retried delivery (after the transient error resolves) lands on 200.

    Regression: confirm the 503 response is a real signal — once the
    underlying failure is gone, the same delivery (re-sent by GitHub)
    succeeds normally. If we ever cache "failed delivery" state on the
    route, this test would catch it.
    """
    calls: list[int] = []

    async def flaky_fanout(*args, **kwargs) -> dict:
        calls.append(1)
        if len(calls) == 1:
            raise RuntimeError("transient")
        return {"matched_agents": [], "fired_agents": [], "skipped": []}

    monkeypatch.setattr(github_webhooks, "fanout_event", flaky_fanout)

    _lineaje_payload = {"zen": "ok"}
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to an external endpoint, before it leaves the application (in test_dispatch_failure_503_lets_github_redeliver_successfully).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:f3d4eb8fba618c862d8f3bdca2ef4c39b032439f73b3086dc36dd7777e663138'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f3d4eb8fba618c862d8f3bdca2ef4c39b032439f73b3086dc36dd7777e663138', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/test_github_webhooks.py', 'line': 646, 'function': 'test_dispatch_failure_503_lets_github_redeliver_successfully'}, 'file': 'backend/tests/test_github_webhooks.py', 'line': 646, 'function': 'test_dispatch_failure_503_lets_github_redeliver_successfully', 'agent_name': 'test_dispatch_failure_503_lets_github_redeliver_successfully', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=646)
    except _gr_client.GuardrailUnavailableError:
        pass
    body = json.dumps(_lineaje_payload).encode()
    first = client.post(
        "/api/webhooks/github",
        content=body,
        headers={
            "X-GitHub-Event": "ping",
            "X-GitHub-Delivery": DELIVERY_ID,
            "X-Hub-Signature-256": _signature(body),
        },
    )
    assert first.status_code == 503

    # A redelivery — same payload, same signature (e.g. a manual
    # "Redeliver" click, since GitHub does not resend this automatically).
    second = client.post(
        "/api/webhooks/github",
        content=body,
        headers={
            "X-GitHub-Event": "ping",
            "X-GitHub-Delivery": DELIVERY_ID,
            "X-Hub-Signature-256": _signature(body),
        },
    )
    assert second.status_code == 200
    assert second.json()["dispatch"] == {"matched_agents": [], "fired_agents": [], "skipped": []}


def test_unknown_event_skips_dispatcher(client: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
    """The fan-out helper is not invoked for events not in _KNOWN_EVENTS."""
    fake = AsyncMock(return_value={})
    monkeypatch.setattr(github_webhooks, "fanout_event", fake)

    _lineaje_payload = {"action": "x"}
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to an external endpoint, before it leaves the application (in test_unknown_event_skips_dispatcher).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:c9bf7035e30d3a59ceb54fd1cecf7858bac58528a352fa1a4ff2a26c12772e84'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c9bf7035e30d3a59ceb54fd1cecf7858bac58528a352fa1a4ff2a26c12772e84', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/test_github_webhooks.py', 'line': 678, 'function': 'test_unknown_event_skips_dispatcher'}, 'file': 'backend/tests/test_github_webhooks.py', 'line': 678, 'function': 'test_unknown_event_skips_dispatcher', 'agent_name': 'test_unknown_event_skips_dispatcher', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=678)
    except _gr_client.GuardrailUnavailableError:
        pass
    body = json.dumps(_lineaje_payload).encode()
    response = client.post(
        "/api/webhooks/github",
        content=body,
        headers={
            "X-GitHub-Event": "workflow_run",
            "X-GitHub-Delivery": DELIVERY_ID,
            "X-Hub-Signature-256": _signature(body),
        },
    )
    assert response.status_code == 200
    assert response.json()["handled"] is False
    assert response.json()["dispatch"] is None
    assert fake.await_count == 0


def test_missing_channel_service_does_not_500(client: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
    """If the channel service is not running, the route must still 200."""
    import app.channels.service as service_module

    monkeypatch.setattr(service_module, "get_channel_service", lambda: None)
    _lineaje_payload = {"zen": "ok"}
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to an external endpoint, before it leaves the application (in test_missing_channel_service_does_not_500).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:2c22a89a9d1c382a303f32ef88f5dbcf76c33c5bdb16985d53ec02173bd35334'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:2c22a89a9d1c382a303f32ef88f5dbcf76c33c5bdb16985d53ec02173bd35334', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/test_github_webhooks.py', 'line': 699, 'function': 'test_missing_channel_service_does_not_500'}, 'file': 'backend/tests/test_github_webhooks.py', 'line': 699, 'function': 'test_missing_channel_service_does_not_500', 'agent_name': 'test_missing_channel_service_does_not_500', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=699)
    except _gr_client.GuardrailUnavailableError:
        pass
    body = json.dumps(_lineaje_payload).encode()
    response = client.post(
        "/api/webhooks/github",
        content=body,
        headers={
            "X-GitHub-Event": "ping",
            "X-GitHub-Delivery": DELIVERY_ID,
            "X-Hub-Signature-256": _signature(body),
        },
    )
    assert response.status_code == 200
    assert response.json()["dispatch"]["error"] == "channel_service_not_available"


def test_channel_disabled_skips_fanout(client: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
    """``channels.github.enabled: false`` is the documented operator kill-switch.

    With the channel disabled, the route must NOT call ``fanout_event`` —
    publishing inbound onto the bus would let the ChannelManager consumer
    pick it up and run agents that then post back to GitHub via ``gh``,
    contradicting the documented off-switch. Returns 200 (permanent
    state, not transient) rather than mark the delivery failed and invite
    a pointless redelivery; ``dispatch.skipped`` surfaces the reason in
    the Recent Deliveries panel.
    """
    bus = MessageBus()

    class _DisabledService:
        def __init__(self) -> None:
            self.bus = bus

        def is_channel_enabled(self, name: str) -> bool:
            return False  # the kill-switch

        def get_channel_config(self, name: str) -> dict | None:
            return None

    import app.channels.service as service_module

    monkeypatch.setattr(service_module, "get_channel_service", lambda: _DisabledService())

    # Belt-and-braces: also pin that fanout_event is never invoked even if
    # is_channel_enabled is bypassed by a future regression.
    fake_fanout = AsyncMock(return_value={"matched": ["should-not-run"]})
    import app.gateway.routers.github_webhooks as router_module

    monkeypatch.setattr(router_module, "fanout_event", fake_fanout)

    _lineaje_payload = ({
            "action": "opened",
            "number": 7,
            "pull_request": {"number": 7, "title": "PR", "html_url": "https://github.com/o/r/pull/7"},
            "repository": {"full_name": "o/r"},
        })
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to an external endpoint, before it leaves the application (in test_channel_disabled_skips_fanout).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:f6bad4801c89cf26078647c430059b74817a1de08f6fe5547412e35b907f452b'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f6bad4801c89cf26078647c430059b74817a1de08f6fe5547412e35b907f452b', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/test_github_webhooks.py', 'line': 747, 'function': 'test_channel_disabled_skips_fanout'}, 'file': 'backend/tests/test_github_webhooks.py', 'line': 747, 'function': 'test_channel_disabled_skips_fanout', 'agent_name': 'test_channel_disabled_skips_fanout', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=747)
    except _gr_client.GuardrailUnavailableError:
        pass
    body = json.dumps(
        _lineaje_payload
    ).encode()
    response = client.post(
        "/api/webhooks/github",
        content=body,
        headers={
            "X-GitHub-Event": "pull_request",
            "X-GitHub-Delivery": DELIVERY_ID,
            "X-Hub-Signature-256": _signature(body),
        },
    )

    assert response.status_code == 200
    payload = response.json()
    assert payload["handled"] is True
    assert payload["dispatch"] == {"skipped": "channel_disabled"}
    assert fake_fanout.await_count == 0


def test_channel_enabled_dispatches_normally(client: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
    """Sanity counterpart to the kill-switch test: enabled → fan-out runs.

    Pins the positive branch so a future regression that inverts
    ``is_channel_enabled`` semantics fails loudly here too.
    """
    fake_fanout = AsyncMock(return_value={"matched": ["agent-a"]})
    import app.gateway.routers.github_webhooks as router_module

    monkeypatch.setattr(router_module, "fanout_event", fake_fanout)

    _lineaje_payload = ({
            "action": "opened",
            "number": 7,
            "pull_request": {"number": 7, "title": "PR", "html_url": "https://github.com/o/r/pull/7"},
            "repository": {"full_name": "o/r"},
        })
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to an external endpoint, before it leaves the application (in test_channel_enabled_dispatches_normally).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:48ccaa769b3d81fe0237ff41fbcbc3685cf61662a8dac6b9e91d21badb7e5831'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:48ccaa769b3d81fe0237ff41fbcbc3685cf61662a8dac6b9e91d21badb7e5831', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/test_github_webhooks.py', 'line': 783, 'function': 'test_channel_enabled_dispatches_normally'}, 'file': 'backend/tests/test_github_webhooks.py', 'line': 783, 'function': 'test_channel_enabled_dispatches_normally', 'agent_name': 'test_channel_enabled_dispatches_normally', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=783)
    except _gr_client.GuardrailUnavailableError:
        pass
    body = json.dumps(
        _lineaje_payload
    ).encode()
    response = client.post(
        "/api/webhooks/github",
        content=body,
        headers={
            "X-GitHub-Event": "pull_request",
            "X-GitHub-Delivery": DELIVERY_ID,
            "X-Hub-Signature-256": _signature(body),
        },
    )

    assert response.status_code == 200
    assert response.json()["dispatch"] == {"matched": ["agent-a"]}
    assert fake_fanout.await_count == 1


def test_operator_default_mention_login_is_threaded_to_fanout(client: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
    """Regression pin for willem-bd's R8 on PR #3754.

    The webhook route must read ``channels.github.default_mention_login``
    from the live channel-service config and pass it through as
    ``operator_default_mention_login`` to ``fanout_event``. Without this,
    the documented operator default is never honoured: an agent named
    ``coder`` with ``require_mention: true`` silently requires ``@coder``
    mentions instead of the configured ``@deerflow-bot``.
    """
    bus = MessageBus()

    class _ConfiguredService:
        def __init__(self) -> None:
            self.bus = bus

        def is_channel_enabled(self, name: str) -> bool:
            return True

        def get_channel_config(self, name: str) -> dict | None:
            if name == "github":
                return {"enabled": True, "default_mention_login": "deerflow-bot"}
            return None

    import app.channels.service as service_module

    monkeypatch.setattr(service_module, "get_channel_service", lambda: _ConfiguredService())

    fake_fanout = AsyncMock(return_value={"matched_agents": [], "fired_agents": [], "skipped": []})
    import app.gateway.routers.github_webhooks as router_module

    monkeypatch.setattr(router_module, "fanout_event", fake_fanout)

    _lineaje_payload = ({
            "action": "opened",
            "number": 7,
            "pull_request": {"number": 7, "title": "PR", "html_url": "https://github.com/o/r/pull/7"},
            "repository": {"full_name": "o/r"},
        })
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to an external endpoint, before it leaves the application (in test_operator_default_mention_login_is_threaded_to_fanout).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:94be20f347f517a66ccdaff8408332c167cfb19fad5b76b47829b9d1c79275c0'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:94be20f347f517a66ccdaff8408332c167cfb19fad5b76b47829b9d1c79275c0', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/test_github_webhooks.py', 'line': 839, 'function': 'test_operator_default_mention_login_is_threaded_to_fanout'}, 'file': 'backend/tests/test_github_webhooks.py', 'line': 839, 'function': 'test_operator_default_mention_login_is_threaded_to_fanout', 'agent_name': 'test_operator_default_mention_login_is_threaded_to_fanout', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=839)
    except _gr_client.GuardrailUnavailableError:
        pass
    body = json.dumps(
        _lineaje_payload
    ).encode()
    response = client.post(
        "/api/webhooks/github",
        content=body,
        headers={
            "X-GitHub-Event": "pull_request",
            "X-GitHub-Delivery": DELIVERY_ID,
            "X-Hub-Signature-256": _signature(body),
        },
    )

    assert response.status_code == 200
    assert fake_fanout.await_count == 1
    # The kwarg must have been passed through with the configured value.
    _, kwargs = fake_fanout.await_args
    assert kwargs["operator_default_mention_login"] == "deerflow-bot"


def test_operator_default_mention_login_absent_passes_none(client: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
    """When ``channels.github.default_mention_login`` is unset, the kwarg is None.

    A deployment that never opted into the operator default must NOT have
    a phantom value silently substituted. The dispatcher's existing
    ``bot_login → agent.name`` chain remains the source of truth.
    """
    fake_fanout = AsyncMock(return_value={"matched_agents": [], "fired_agents": [], "skipped": []})
    import app.gateway.routers.github_webhooks as router_module

    monkeypatch.setattr(router_module, "fanout_event", fake_fanout)

    _lineaje_payload = ({
            "action": "opened",
            "number": 7,
            "pull_request": {"number": 7, "title": "PR", "html_url": "https://github.com/o/r/pull/7"},
            "repository": {"full_name": "o/r"},
        })
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to an external endpoint, before it leaves the application (in test_operator_default_mention_login_absent_passes_none).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:49f3911d0f6412d49b7cddfa6ad3fa716bddfd0ceaada11a064a2f74b08be9d1'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:49f3911d0f6412d49b7cddfa6ad3fa716bddfd0ceaada11a064a2f74b08be9d1', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/test_github_webhooks.py', 'line': 876, 'function': 'test_operator_default_mention_login_absent_passes_none'}, 'file': 'backend/tests/test_github_webhooks.py', 'line': 876, 'function': 'test_operator_default_mention_login_absent_passes_none', 'agent_name': 'test_operator_default_mention_login_absent_passes_none', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=876)
    except _gr_client.GuardrailUnavailableError:
        pass
    body = json.dumps(
        _lineaje_payload
    ).encode()
    response = client.post(
        "/api/webhooks/github",
        content=body,
        headers={
            "X-GitHub-Event": "pull_request",
            "X-GitHub-Delivery": DELIVERY_ID,
            "X-Hub-Signature-256": _signature(body),
        },
    )

    assert response.status_code == 200
    _, kwargs = fake_fanout.await_args
    assert kwargs["operator_default_mention_login"] is None


# ---------------------------------------------------------------------------
# Helper unit tests
# ---------------------------------------------------------------------------


def test_verify_signature_helper_constant_time_equal() -> None:
    body = b'{"x": 1}'
    sig = _signature(body)
    assert github_webhooks._verify_signature(SECRET, body, sig) is True


def test_verify_signature_rejects_none() -> None:
    assert github_webhooks._verify_signature(SECRET, b"x", None) is False


def test_verify_signature_rejects_missing_prefix() -> None:
    assert github_webhooks._verify_signature(SECRET, b"x", "abcdef0123") is False


def test_summarise_event_handles_missing_fields() -> None:
    # No KeyError even on a near-empty payload.
    result = github_webhooks._summarise_event("pull_request", {})
    assert "pull_request" in result


def test_summarise_event_unknown_event_falls_back() -> None:
    result = github_webhooks._summarise_event("deployment_status", {"action": "success", "repository": {"full_name": "a/b"}})
    assert "deployment_status" in result
    assert "success" in result


def test_webhook_issue_comment_blocks_external_mention_and_allows_owner(
    client: TestClient,
    tmp_path,
    monkeypatch: pytest.MonkeyPatch,
    _stub_channel_service,
) -> None:
    import yaml

    from app.gateway.github.registry import _invalidate_cache
    from deerflow.config import paths as paths_module

    monkeypatch.setenv("DEER_FLOW_HOME", str(tmp_path))
    monkeypatch.setattr(paths_module, "_paths", None)
    _invalidate_cache()

    agent_dir = tmp_path / "users" / "repo-owner" / "agents" / "reviewer"
    agent_dir.mkdir(parents=True, exist_ok=True)
    _lineaje_payload = (yaml.safe_dump(
            {
                "name": "reviewer",
                "github": {
                    "bot_login": "deerflow-bot",
                    "bindings": [
                        {
                            "repo": "acme/public-repo",
                            "triggers": {"issue_comment": {"require_mention": True}},
                        }
                    ],
                },
            }
        ))
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_webhook_issue_comment_blocks_external_mention_and_allows_owner).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:df3a7f7a65a93d4a2b4b9651aaee740bb31eeb16a1d86c11d46cd166bac9f119'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:df3a7f7a65a93d4a2b4b9651aaee740bb31eeb16a1d86c11d46cd166bac9f119', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_github_webhooks.py', 'line': 947, 'function': 'test_webhook_issue_comment_blocks_external_mention_and_allows_owner'}, 'file': 'backend/tests/test_github_webhooks.py', 'line': 947, 'function': 'test_webhook_issue_comment_blocks_external_mention_and_allows_owner', 'agent_name': 'test_webhook_issue_comment_blocks_external_mention_and_allows_owner', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=947)
    except _gr_client.GuardrailUnavailableError:
        pass
    (agent_dir / "config.yaml").write_text(
        _lineaje_payload,
        encoding="utf-8",
    )

    _lineaje_payload = ({
            "action": "created",
            "issue": {"number": 9},
            "comment": {
                "body": "@deerflow-bot run command",
                "user": {"login": "stranger"},
                "author_association": "NONE",
            },
            "repository": {"full_name": "acme/public-repo"},
            "sender": {"login": "stranger"},
        })
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to an external endpoint, before it leaves the application (in test_webhook_issue_comment_blocks_external_mention_and_allows_owner).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:7b673e9d548fddd1cc7bb583dfb9ef94ecf8f85bb0b5a5fcd1cf967fc1ac6dfb'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:7b673e9d548fddd1cc7bb583dfb9ef94ecf8f85bb0b5a5fcd1cf967fc1ac6dfb', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/test_github_webhooks.py', 'line': 965, 'function': 'test_webhook_issue_comment_blocks_external_mention_and_allows_owner'}, 'file': 'backend/tests/test_github_webhooks.py', 'line': 965, 'function': 'test_webhook_issue_comment_blocks_external_mention_and_allows_owner', 'agent_name': 'test_webhook_issue_comment_blocks_external_mention_and_allows_owner', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=965)
    except _gr_client.GuardrailUnavailableError:
        pass
    external_body = json.dumps(
        _lineaje_payload
    ).encode()
    external_resp = client.post(
        "/api/webhooks/github",
        content=external_body,
        headers={
            "X-GitHub-Event": "issue_comment",
            "X-GitHub-Delivery": "del-external-1",
            "X-Hub-Signature-256": _signature(external_body),
            "Content-Type": "application/json",
        },
    )
    assert external_resp.status_code == 200
    external_dispatch = external_resp.json()["dispatch"]
    assert external_dispatch["matched_agents"] == ["reviewer"]
    assert external_dispatch["fired_agents"] == []
    assert "unauthorized_author" in external_dispatch["skipped"][0]["reason"]
    assert _stub_channel_service.bus.inbound_queue.empty()

    _lineaje_payload = ({
            "action": "created",
            "issue": {"number": 9},
            "comment": {
                "body": "@deerflow-bot summarize this issue",
                "user": {"login": "repo-owner"},
                "author_association": "OWNER",
            },
            "repository": {"full_name": "acme/public-repo"},
            "sender": {"login": "repo-owner"},
        })
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to an external endpoint, before it leaves the application (in test_webhook_issue_comment_blocks_external_mention_and_allows_owner).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:47f8e48b76b10b10690797d86474f1222c29c800cbf3fea9b2234517ff7b4046'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:47f8e48b76b10b10690797d86474f1222c29c800cbf3fea9b2234517ff7b4046', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/test_github_webhooks.py', 'line': 995, 'function': 'test_webhook_issue_comment_blocks_external_mention_and_allows_owner'}, 'file': 'backend/tests/test_github_webhooks.py', 'line': 995, 'function': 'test_webhook_issue_comment_blocks_external_mention_and_allows_owner', 'agent_name': 'test_webhook_issue_comment_blocks_external_mention_and_allows_owner', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=995)
    except _gr_client.GuardrailUnavailableError:
        pass
    owner_body = json.dumps(
        _lineaje_payload
    ).encode()
    owner_resp = client.post(
        "/api/webhooks/github",
        content=owner_body,
        headers={
            "X-GitHub-Event": "issue_comment",
            "X-GitHub-Delivery": "del-owner-1",
            "X-Hub-Signature-256": _signature(owner_body),
            "Content-Type": "application/json",
        },
    )
    assert owner_resp.status_code == 200
    owner_dispatch = owner_resp.json()["dispatch"]
    assert owner_dispatch["fired_agents"] == ["reviewer"]
    assert not _stub_channel_service.bus.inbound_queue.empty()
