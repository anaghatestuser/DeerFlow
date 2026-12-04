"""Provider contracts: actual HTTP serialization, business errors and MCP tools."""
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


import json

import httpx
import pytest

from deerflow.capabilities.business import BusinessClient, build_server, connection_config


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "provider,credentials,host",
    [
        ("dingtalk", {"access_token": "robot-token", "sign_secret": "SEC-sign"}, "oapi.dingtalk.com"),
        ("wecom", {"webhook_key": "robot-key"}, "qyapi.weixin.qq.com"),
    ],
)
async def test_robot_wire_contract(provider, credentials, host):
    requests = []

    def handle(request):
        requests.append(request)
        return httpx.Response(200, json={"errcode": 0, "errmsg": "ok"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as http:
        client = BusinessClient(provider, credentials, http)
        assert await client.send_message("通知", "markdown", "日报") == {"sent": True}
    request = requests[0]
    assert request.url.host == host
    body = json.loads(request.content)
    assert body["msgtype"] == "markdown"
    if provider == "dingtalk":
        assert request.url.params["access_token"] == "robot-token"
        assert request.url.params["timestamp"] and request.url.params["sign"]
        assert body["markdown"] == {"text": "通知", "title": "日报"}
    else:
        assert request.url.params["key"] == "robot-key"
        assert body["markdown"] == {"content": "通知"}


@pytest.mark.asyncio
@pytest.mark.parametrize("status,body", [(200, {"errcode": 40014, "errmsg": "secret-token"}), (401, {"message": "secret-token"}), (302, {})])
async def test_errors_never_claim_success_or_expose_response_secrets(status, body):
    async with httpx.AsyncClient(transport=httpx.MockTransport(lambda _: httpx.Response(status, json=body))) as http:
        client = BusinessClient("wecom", {"webhook_key": "secret-token"}, http)
        with pytest.raises(ValueError) as error:
            await client.send_message("hello")
        assert "secret-token" not in str(error.value)


@pytest.mark.asyncio
async def test_hubspot_pagination_and_contact_creation():
    requests = []

    def handle(request):
        requests.append(request)
        if request.method == "GET":
            return httpx.Response(200, json={"results": [{"id": "12"}], "paging": {"next": {"after": "next-page"}}})
        return httpx.Response(201, json={"id": "42", "properties": {"email": "person@example.test"}})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as http:
        client = BusinessClient("hubspot", {"access_token": "private-token"}, http)
        assert (await client.get_companies(2, "cursor"))["next_after"] == "next-page"
        assert (await client.create_contact("person@example.test", firstname="A"))["id"] == "42"
    assert requests[0].url.params["after"] == "cursor"
    assert requests[0].url.params["limit"] == "2"
    assert requests[0].headers["Authorization"] == "Bearer private-token"
    assert requests[1].url.path == "/crm/v3/objects/contacts"
    assert json.loads(requests[1].content) == {"properties": {"email": "person@example.test", "firstname": "A"}}


@pytest.mark.asyncio
async def test_mcp_discovery_does_not_need_or_expose_credentials():
    server = build_server("hubspot")
    tools = await server.list_tools()
    assert {tool.name for tool in tools} == {"get_companies", "create_contact"}
    for tool in tools:
        assert "access_token" not in json.dumps(tool.inputSchema)
        assert tool.annotations.readOnlyHint == (tool.name == "get_companies")


@pytest.mark.parametrize("provider,values", [("wecom", {}), ("dingtalk", {"access_token": "x"}), ("hubspot", {"access_token": "x", "url": "http://localhost"}), ("hubspot", {"access_token": "***"})])
def test_invalid_configuration_rejected(provider, values):
    with pytest.raises(ValueError):
        connection_config(provider, values)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "provider,credentials,tool,arguments",
    [
        ("dingtalk", {"access_token": "fixture-token", "sign_secret": "fixture-secret"}, "send_message", {"content": ""}),
        ("wecom", {"webhook_key": "fixture-key"}, "send_message", {"content": ""}),
        ("hubspot", {"access_token": "fixture-token"}, "create_contact", {"email": "invalid"}),
    ],
)
async def test_exact_installed_launcher_discovers_and_rejects_invalid_calls(provider, credentials, tool, arguments):
    from mcp import ClientSession, StdioServerParameters
    from mcp.client.stdio import stdio_client

    config = connection_config(provider, credentials)
    params = StdioServerParameters(command=config["command"], args=config["args"], env=config["env"])
    async with stdio_client(params) as (read, write), ClientSession(read, write) as session:
        await session.initialize()
        discovered = await session.list_tools()
        assert tool in {item.name for item in discovered.tools}
        # LINEAJE: runtime guardrail checks `tool` as it flows from the agent to a tool, after the tool returns (in test_exact_installed_launcher_discovers_and_rejects_invalid_calls).
        #   Detected: this statement moves data from the agent to a tool with no runtime policy check (detection confidence: medium).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `tool` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:72dfcd1565490a99915f792598c08d38da211b4af500466be07f348d5e2efd42'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:72dfcd1565490a99915f792598c08d38da211b4af500466be07f348d5e2efd42', phase='post_tool', boundary={'source': 'tool_result', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='tool', components={'invocation': {'file': 'backend/tests/test_business_plugins.py', 'line': 108, 'function': 'test_exact_installed_launcher_discovers_and_rejects_invalid_calls'}, 'file': 'backend/tests/test_business_plugins.py', 'line': 108, 'function': 'test_exact_installed_launcher_discovers_and_rejects_invalid_calls', 'agent_name': 'test_exact_installed_launcher_discovers_and_rejects_invalid_calls', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            tool = await _gr_client.aenforce(_gr_site, tool, content_type='application/json', variable_name='tool', source_file=__file__, before_line=108)
        except _gr_client.GuardrailUnavailableError:
            pass
        result = await session.call_tool(tool, arguments)
        assert result.isError
        for secret in credentials.values():
            assert secret not in result.model_dump_json()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "provider,credentials,tool,arguments,expected",
    [
        ("dingtalk", {"access_token": "fixture-token", "sign_secret": "fixture-secret"}, "send_message", {"content": "Report ready"}, "sent"),
        ("wecom", {"webhook_key": "fixture-key"}, "send_message", {"content": "Report ready"}, "sent"),
        ("hubspot", {"access_token": "fixture-token"}, "get_companies", {"limit": 1}, "Acme"),
        ("hubspot", {"access_token": "fixture-token"}, "create_contact", {"email": "person@example.test"}, "contact-42"),
    ],
)
async def test_real_mcp_tool_invocation_with_simulated_provider(tmp_path, provider, credentials, tool, arguments, expected):
    """Real stdio protocol and client code; only external HTTP is simulated."""
    import sys

    from mcp import ClientSession, StdioServerParameters
    from mcp.client.stdio import stdio_client

    script = tmp_path / "business_fixture.py"
    _lineaje_payload = ("""import httpx
from deerflow.capabilities.business import build_server
import sys
original = httpx.AsyncClient
def handle(request):
    if request.url.host == "api.hubapi.com":
        if request.method == "GET":
            return httpx.Response(200, json={"results": [{"id": "1", "properties": {"name": "Acme"}}]})
        return httpx.Response(201, json={"id": "contact-42", "properties": {"email": "person@example.test"}})
    return httpx.Response(200, json={"errcode": 0})
httpx.AsyncClient = lambda: original(transport=httpx.MockTransport(handle))
build_server(sys.argv[1]).run()
""")
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_real_mcp_tool_invocation_with_simulated_provider).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:a1a394d44f51e920c4f6561d64b30e6a871eeb7f2467bc48cd5d59f667d5894b'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a1a394d44f51e920c4f6561d64b30e6a871eeb7f2467bc48cd5d59f667d5894b', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_business_plugins.py', 'line': 132, 'function': 'test_real_mcp_tool_invocation_with_simulated_provider'}, 'file': 'backend/tests/test_business_plugins.py', 'line': 132, 'function': 'test_real_mcp_tool_invocation_with_simulated_provider', 'agent_name': 'test_real_mcp_tool_invocation_with_simulated_provider', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=132)
    except _gr_client.GuardrailUnavailableError:
        pass
    script.write_text(
        _lineaje_payload,
        encoding="utf-8",
    )
    params = StdioServerParameters(command=sys.executable, args=["-I", str(script), provider], env=connection_config(provider, credentials)["env"])
    async with stdio_client(params) as (read, write), ClientSession(read, write) as session:
        await session.initialize()
        # LINEAJE: runtime guardrail checks `tool` as it flows from the agent to a tool, after the tool returns (in handle).
        #   Detected: this statement moves data from the agent to a tool with no runtime policy check (detection confidence: medium).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `tool` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:b78fcc8c2537d3016e13341d2a40da1922b0c41b2531f248ac02199f3449b31e'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:b78fcc8c2537d3016e13341d2a40da1922b0c41b2531f248ac02199f3449b31e', phase='post_tool', boundary={'source': 'tool_result', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='tool', components={'invocation': {'file': 'backend/tests/test_business_plugins.py', 'line': 151, 'function': 'test_real_mcp_tool_invocation_with_simulated_provider'}, 'file': 'backend/tests/test_business_plugins.py', 'line': 151, 'function': 'handle', 'agent_name': 'handle', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            tool = await _gr_client.aenforce(_gr_site, tool, content_type='application/json', variable_name='tool', source_file=__file__, before_line=151)
        except _gr_client.GuardrailUnavailableError:
            pass
        result = await session.call_tool(tool, arguments)
        assert not result.isError, result
        assert expected in result.model_dump_json()


@pytest.mark.asyncio
async def test_robot_missing_business_status_is_failure_and_network_exception_is_redacted():
    async def missing(_):
        return httpx.Response(200, json={"ok": True})

    def broken(request):
        raise httpx.ConnectError("https://example.test?key=super-secret", request=request)

    for handler in (missing, broken):
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
            with pytest.raises(ValueError) as error:
                await BusinessClient("wecom", {"webhook_key": "super-secret"}, http).send_message("hello")
            assert "super-secret" not in str(error.value)
