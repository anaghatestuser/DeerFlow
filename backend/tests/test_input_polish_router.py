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

import asyncio
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest
from fastapi import HTTPException
from langchain_core.language_models.fake_chat_models import FakeMessagesListChatModel
from langchain_core.messages import AIMessage

from app.gateway.routers import input_polish
from deerflow.config.app_config import AppConfig
from deerflow.config.model_config import ModelConfig
from deerflow.config.sandbox_config import SandboxConfig
from deerflow.utils import oneshot_llm


@pytest.fixture(autouse=True)
def _bypass_route_model_auth_for_unit_tests(request, monkeypatch):
    # Direct __wrapped__ unit tests pass request=None to focus on text cleaning
    # and validation; TestInputPolishModelAuthorization exercises real HTTP auth.
    if request.cls is TestInputPolishModelAuthorization:
        return
    monkeypatch.setattr(input_polish, "get_current_user_from_request", AsyncMock(return_value=SimpleNamespace()))
    monkeypatch.setattr(input_polish, "authorize_model_use", lambda *_args, **_kwargs: None)


def _config(
    *,
    enabled: bool = True,
    max_chars: int = 4000,
    model_name: str | None = None,
):
    return SimpleNamespace(
        input_polish=SimpleNamespace(
            enabled=enabled,
            max_chars=max_chars,
            model_name=model_name,
        ),
    )


def test_clean_rewritten_text_removes_think_and_fence():
    text = "<think>reasoning</think>\n```text\nrewrite this\n```"
    assert input_polish._clean_rewritten_text(text) == "rewrite this"


def test_clean_rewritten_text_keeps_literal_think_tag():
    # A polished draft may legitimately mention the <think> tag. The cleaner
    # must not truncate at the dangling open tag (which would drop the rest of
    # the rewrite and can surface as a spurious 503).
    text = "Explain what the <think> tag does in reasoning models."
    assert input_polish._clean_rewritten_text(text) == "Explain what the <think> tag does in reasoning models."


def test_polish_input_uses_config_model_and_preserves_response(monkeypatch):
    request = input_polish.InputPolishRequest(
        text="/web-dev 做一个页面",
        locale="zh-CN",
        thread_id="thread-1",
    )
    fake_model = MagicMock()
    fake_model.ainvoke = AsyncMock(return_value=MagicMock(content="/web-dev 请设计并实现一个视觉精致的页面。"))

    create_chat_model = MagicMock(return_value=fake_model)
    monkeypatch.setattr(oneshot_llm, "create_chat_model", create_chat_model)
    config = _config(model_name="polish-model")

    result = asyncio.run(
        input_polish.polish_input.__wrapped__(
            request,
            request=None,
            config=config,
        ),
    )

    assert result.rewritten_text == "/web-dev 请设计并实现一个视觉精致的页面。"
    assert result.changed is True
    create_chat_model.assert_called_once_with(
        name="polish-model",
        thinking_enabled=False,
        app_config=config,
    )
    fake_model.ainvoke.assert_awaited_once()
    assert fake_model.ainvoke.await_args.kwargs["config"]["run_name"] == "input_polish"


def test_polish_input_uses_default_model_when_config_model_is_missing(monkeypatch):
    request = input_polish.InputPolishRequest(text="make this clearer")
    fake_model = MagicMock()
    fake_model.ainvoke = AsyncMock(return_value=MagicMock(content="Make this clearer."))

    create_chat_model = MagicMock(return_value=fake_model)
    monkeypatch.setattr(oneshot_llm, "create_chat_model", create_chat_model)

    result = asyncio.run(
        input_polish.polish_input.__wrapped__(
            request,
            request=None,
            config=_config(model_name=None),
        ),
    )

    assert result.rewritten_text == "Make this clearer."
    create_chat_model.assert_called_once()
    assert create_chat_model.call_args.kwargs["name"] is None


def test_polish_input_preserves_unicode_separators_in_fenced_json():
    _lineaje_payload = {"text": "first\u0085second\u2028third\u2029last"}
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to an external endpoint, before it leaves the application (in test_polish_input_preserves_unicode_separators_in_fenced_json).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:3639a51c55f3b76996b2ab7bcff4eea30f2c68028d61d50ec38a532ffc371d8b'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3639a51c55f3b76996b2ab7bcff4eea30f2c68028d61d50ec38a532ffc371d8b', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/test_input_polish_router.py', 'line': 111, 'function': 'test_polish_input_preserves_unicode_separators_in_fenced_json'}, 'file': 'backend/tests/test_input_polish_router.py', 'line': 111, 'function': 'test_polish_input_preserves_unicode_separators_in_fenced_json', 'agent_name': 'test_polish_input_preserves_unicode_separators_in_fenced_json', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=111)
    except _gr_client.GuardrailUnavailableError:
        pass
    draft = json.dumps(_lineaje_payload, ensure_ascii=False)
    content = f"```json\n{draft}\n```"
    requests = []

    def respond(request):
        requests.append(json.loads(request.content))
        return httpx.Response(
            200,
            json={
                "id": "chatcmpl-polish",
                "object": "chat.completion",
                "created": 0,
                "model": "offline-model",
                "choices": [{"index": 0, "message": {"role": "assistant", "content": content}, "finish_reason": "stop"}],
            },
        )

    async def polish():
        async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
            config = AppConfig(
                models=[
                    ModelConfig(
                        name="offline-model",
                        use="langchain_openai:ChatOpenAI",
                        model="offline-model",
                        base_url="https://model.invalid/v1",
                        api_key="test-key",
                        http_async_client=client,
                        use_responses_api=False,
                    )
                ],
                sandbox=SandboxConfig(use="deerflow.sandbox.local:LocalSandboxProvider"),
            )
            return await input_polish.polish_input.__wrapped__(input_polish.InputPolishRequest(text=draft), request=None, config=config)

    result = asyncio.run(polish())

    assert len(requests) == 1
    assert requests[0]["model"] == "offline-model"
    assert draft in requests[0]["messages"][-1]["content"]
    assert result.rewritten_text == draft
    assert json.loads(result.rewritten_text) == json.loads(draft)
    assert result.changed is False


def test_polish_input_returns_404_when_disabled(monkeypatch):
    request = input_polish.InputPolishRequest(text="hello")
    fake_model = MagicMock()
    monkeypatch.setattr(oneshot_llm, "create_chat_model", fake_model)

    with pytest.raises(HTTPException) as exc_info:
        asyncio.run(
            input_polish.polish_input.__wrapped__(
                request,
                request=None,
                config=_config(enabled=False),
            ),
        )

    assert exc_info.value.status_code == 404
    fake_model.assert_not_called()


def test_polish_input_rejects_empty_or_too_long_input(monkeypatch):
    fake_model = MagicMock()
    monkeypatch.setattr(oneshot_llm, "create_chat_model", fake_model)

    with pytest.raises(HTTPException) as empty_exc:
        asyncio.run(
            input_polish.polish_input.__wrapped__(
                input_polish.InputPolishRequest(text="  "),
                request=None,
                config=_config(),
            ),
        )
    assert empty_exc.value.status_code == 400

    with pytest.raises(HTTPException) as long_exc:
        asyncio.run(
            input_polish.polish_input.__wrapped__(
                input_polish.InputPolishRequest(text="hello"),
                request=None,
                config=_config(max_chars=4),
            ),
        )
    assert long_exc.value.status_code == 400
    fake_model.assert_not_called()


def test_polish_input_returns_503_on_model_error(monkeypatch):
    request = input_polish.InputPolishRequest(text="hello")
    fake_model = MagicMock()
    fake_model.ainvoke = AsyncMock(side_effect=RuntimeError("boom"))
    monkeypatch.setattr(oneshot_llm, "create_chat_model", MagicMock(return_value=fake_model))

    with pytest.raises(HTTPException) as exc_info:
        asyncio.run(
            input_polish.polish_input.__wrapped__(
                request,
                request=None,
                config=_config(),
            ),
        )

    assert exc_info.value.status_code == 503


def test_polish_input_rejects_whitespace_only_draft(monkeypatch):
    # A padded draft that is empty after normalization is rejected as empty,
    # matching the normalized view used for the model input.
    fake_model = MagicMock()
    monkeypatch.setattr(oneshot_llm, "create_chat_model", fake_model)

    with pytest.raises(HTTPException) as exc_info:
        asyncio.run(
            input_polish.polish_input.__wrapped__(
                input_polish.InputPolishRequest(text="   \n\t  "),
                request=None,
                config=_config(),
            ),
        )

    assert exc_info.value.status_code == 400
    fake_model.assert_not_called()


def test_polish_input_validates_and_sends_normalized_text(monkeypatch):
    # The length boundary and the model input must agree on one normalized view:
    # a draft whose raw length exceeds max_chars only due to padding is accepted
    # (strip fits), and the model receives the stripped text, not the padding.
    raw_draft = "   summarize report   "  # 22 chars raw, 16 chars stripped
    fake_model = MagicMock()
    fake_model.ainvoke = AsyncMock(return_value=MagicMock(content="Please summarize the report clearly."))
    monkeypatch.setattr(oneshot_llm, "create_chat_model", MagicMock(return_value=fake_model))

    result = asyncio.run(
        input_polish.polish_input.__wrapped__(
            input_polish.InputPolishRequest(text=raw_draft),
            request=None,
            config=_config(max_chars=len(raw_draft.strip())),
        ),
    )

    assert result.rewritten_text == "Please summarize the report clearly."
    messages = fake_model.ainvoke.await_args.args[0]
    human_content = messages[-1].content
    assert "summarize report" in human_content
    assert "   summarize report   " not in human_content


@pytest.mark.parametrize("block_type", [[], {}])
def test_polish_input_ignores_invalid_block_types(monkeypatch, block_type: object) -> None:
    response = AIMessage(
        content=[
            {"type": block_type, "text": "ignored"},
            {"type": "text", "text": "Please summarize the report."},
        ],
    )
    model = FakeMessagesListChatModel(responses=[response])
    monkeypatch.setattr(oneshot_llm, "create_chat_model", lambda **kwargs: model)

    result = asyncio.run(
        input_polish.polish_input.__wrapped__(
            input_polish.InputPolishRequest(text="summarize report"),
            request=None,
            config=_config(),
        ),
    )

    assert result.rewritten_text == "Please summarize the report."
    assert result.changed is True


class TestInputPolishModelAuthorization:
    """POST /api/input-polish must enforce the shared model:use authorization policy."""

    @pytest.fixture
    def route_env(self, monkeypatch):
        from fastapi import FastAPI, Request
        from fastapi.testclient import TestClient

        from app.gateway import authz
        from app.gateway.deps import get_config
        from app.gateway.routers import models
        from deerflow.authz.rbac import RbacAuthorizationProvider
        from deerflow.config.authorization_config import AuthorizationConfig

        user = SimpleNamespace(id="user-123", system_role="user", oauth_provider=None, oauth_id=None)
        config = AppConfig(
            models=[ModelConfig(name=name, model=name, use="langchain_openai:ChatOpenAI") for name in ["restricted", "allowed"]],
            sandbox=SandboxConfig(use="deerflow.sandbox.local:LocalSandboxProvider"),
            authorization=AuthorizationConfig(enabled=True, fail_closed=True),
        )
        provider = RbacAuthorizationProvider(roles={"user": {"models": {"allow": ["allowed"]}}})
        monkeypatch.setattr(authz, "_get_route_authorization_config", lambda: config.authorization)
        monkeypatch.setattr(authz, "_get_cached_route_provider", lambda _config: provider)
        monkeypatch.setattr(models, "get_optional_user_from_request", AsyncMock(return_value=user))

        invoked: list[str] = []
        fake_model = SimpleNamespace(ainvoke=AsyncMock(return_value=SimpleNamespace(content="Please summarize the report clearly.")))

        def create_model(**kwargs):
            invoked.append(kwargs["name"] if kwargs["name"] is not None else config.models[0].name)
            return fake_model

        monkeypatch.setattr(oneshot_llm, "create_chat_model", create_model)

        app = FastAPI()

        @app.middleware("http")
        async def authenticate(request: Request, call_next):
            request.state.user = user
            request.state.auth_source = "session"
            request.state.auth = authz.AuthContext(user, ["runs:create"])
            return await call_next(request)

        app.dependency_overrides[get_config] = lambda: config
        app.include_router(models.router)
        app.include_router(input_polish.router)
        with TestClient(app) as client:
            yield SimpleNamespace(client=client, config=config, provider=provider, invoked=invoked, model=fake_model)

    @pytest.mark.parametrize("configured_model", [None, "restricted"])
    def test_denied_default_and_configured_models_return_403_without_invoking_llm(self, route_env, configured_model):
        route_env.config.input_polish.model_name = configured_model
        assert route_env.client.get("/api/models/restricted").status_code == 403

        response = route_env.client.post("/api/input-polish", json={"text": "make this clearer"})

        assert response.status_code == 403
        assert route_env.invoked == []
        route_env.model.ainvoke.assert_not_awaited()

    @pytest.mark.parametrize("configured_model", [None, "allowed"])
    def test_allowed_default_and_configured_models_polish_successfully(self, route_env, configured_model):
        if configured_model is None:
            route_env.config.models.reverse()
        route_env.config.input_polish.model_name = configured_model

        response = route_env.client.post("/api/input-polish", json={"text": "make this clearer"})

        assert response.status_code == 200
        assert response.json()["rewritten_text"] == "Please summarize the report clearly."
        assert route_env.invoked == ["allowed"]
        route_env.model.ainvoke.assert_awaited_once()

    def test_disabled_authorization_preserves_existing_behavior(self, route_env):
        route_env.config.authorization.enabled = False

        response = route_env.client.post("/api/input-polish", json={"text": "make this clearer"})

        assert response.status_code == 200
        assert route_env.invoked == ["restricted"]

    @pytest.mark.parametrize("fail_closed", [False, True])
    def test_provider_failure_honors_fail_closed_policy(self, route_env, monkeypatch, fail_closed):
        route_env.config.authorization.fail_closed = fail_closed
        route_env.config.input_polish.model_name = "allowed"

        def broken(*_args, **_kwargs):
            raise RuntimeError("provider unavailable")

        monkeypatch.setattr(route_env.provider, "authorize", broken)

        response = route_env.client.post("/api/input-polish", json={"text": "make this clearer"})

        assert response.status_code == (403 if fail_closed else 200)
        assert route_env.invoked == ([] if fail_closed else ["allowed"])

    def test_explicit_deny_is_not_bypassed_when_fail_open(self, route_env):
        route_env.config.authorization.fail_closed = False

        response = route_env.client.post("/api/input-polish", json={"text": "make this clearer"})

        assert response.status_code == 403
        assert route_env.invoked == []
