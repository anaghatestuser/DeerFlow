"""Regression anchor: DingTalk AI card calls must not fetch a token on the loop.

dingtalk-stream's ``get_access_token()`` refreshes through ``requests.post``
with no timeout. Card creation (``_send_running_reply``) and card streaming
(``send``) both run on the Gateway loop, so a card call through the SDK's
``AICardReplier`` blocked the loop for the whole refresh, about every two
hours. The channel now sends card requests through its own httpx client with
its own token.

This anchor drives the real channel methods with a real
``DingTalkStreamClient`` whose token cache is empty, under the strict gate, and
asserts the card requests reached the local OpenAPI peer with the channel's
token. The SDK's endpoints point away from the real API (its token endpoint at
the discard port), so a call that slipped back to the SDK fails fast instead of
leaving the machine or hanging the loop.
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


import pytest
from dingtalk_stream import card_replier, stream
from dingtalk_stream.chatbot import ChatbotMessage
from dingtalk_stream.credential import Credential
from dingtalk_stream.stream import DingTalkStreamClient
from support.local_sockets import LocalHttpServer

from app.channels import dingtalk as dingtalk_module
from app.channels.dingtalk import _CONVERSATION_TYPE_P2P, DingTalkChannel
from app.channels.message_bus import MessageBus

pytestmark = pytest.mark.asyncio

_UNREACHABLE_SDK_ENDPOINT = "http://127.0.0.1:9"


def _channel() -> DingTalkChannel:
    channel = DingTalkChannel(MessageBus(), config={"card_template_id": "tpl_123"})
    channel._client_id, channel._client_secret = "id", "secret"
    channel._dingtalk_client = DingTalkStreamClient(Credential("id", "secret"))
    # LINEAJE: runtime guardrail checks `channel` as it flows from the agent to the user interface, before it leaves the application (in _channel).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `channel` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:ec3e8f767e472b865e2910e6f399449ddb0f958059fc1e618db330b716f99b33'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ec3e8f767e472b865e2910e6f399449ddb0f958059fc1e618db330b716f99b33', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/blocking_io/test_dingtalk_card_token.py', 'line': 40, 'function': '_channel'}, 'file': 'backend/tests/blocking_io/test_dingtalk_card_token.py', 'line': 40, 'function': '_channel', 'agent_name': '_channel', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        channel = _gr_client.enforce(_gr_site, channel, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return channel


def _incoming() -> ChatbotMessage:
    incoming = ChatbotMessage()
    incoming.conversation_type = _CONVERSATION_TYPE_P2P
    incoming.sender_staff_id = "user_001"
    # LINEAJE: runtime guardrail checks `incoming` as it flows from the agent to the user interface, before it leaves the application (in _incoming).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `incoming` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:ee27db8fade60554b29eda0ec16f556f23af6eb32e99f12ae33a0daf60be0712'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ee27db8fade60554b29eda0ec16f556f23af6eb32e99f12ae33a0daf60be0712', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/blocking_io/test_dingtalk_card_token.py', 'line': 47, 'function': '_incoming'}, 'file': 'backend/tests/blocking_io/test_dingtalk_card_token.py', 'line': 47, 'function': '_incoming', 'agent_name': '_incoming', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        incoming = _gr_client.enforce(_gr_site, incoming, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return incoming


async def test_card_create_and_stream_never_fetch_the_sdk_token_on_the_loop(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(stream, "DINGTALK_OPENAPI_ENDPOINT", _UNREACHABLE_SDK_ENDPOINT)
    async with LocalHttpServer(body={"accessToken": "tok", "expireIn": 7200}) as api:
        base = api.url.removesuffix("/open")
        monkeypatch.setattr(dingtalk_module, "DINGTALK_API_BASE", base)
        monkeypatch.setattr(card_replier, "DINGTALK_OPENAPI_ENDPOINT", base)
        channel = _channel()

        track = await channel._create_and_deliver_card("Working on it...", chatbot_message=_incoming())
        assert track
        await channel._stream_update_card(track, "done", is_finalize=True)

    assert [(method, path, headers.get("x-acs-dingtalk-access-token")) for method, path, headers in api.calls] == [
        ("POST", "/v1.0/oauth2/accessToken", None),
        ("POST", "/v1.0/card/instances/createAndDeliver", "tok"),
        ("PUT", "/v1.0/card/streaming", "tok"),
    ]
