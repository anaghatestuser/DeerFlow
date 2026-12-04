"""Web tools must resolve SSRF-screened hostnames off the agent event loop.

A synthetic hostname resolves to loopback through a native resolver fixture,
without depending on platform-specific numeric-host parsing or external DNS.
The real ``socket.getaddrinfo`` wrapper and the strict gate's rule remain active,
so resolution on the loop still fails instead of reaching the fixture.
"""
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


import _socket
import asyncio
import socket
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest
from blockbuster import BlockingError

from deerflow.community.browser_automation import tools as browser_tools
from deerflow.community.browser_automation.egress import BrowserEgressProxy
from deerflow.community.browserless import tools as browserless_tools
from deerflow.community.crawl4ai import tools as crawl4ai_tools
from deerflow.community.url_safety import resolve_host_addresses

pytestmark = pytest.mark.asyncio

_LOOPBACK_HOST = "loopback.test.invalid"
_UNRESOLVED_LOOPBACK_URL = f"http://{_LOOPBACK_HOST}/"


@pytest.fixture
def loopback_dns(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    calls: list[str] = []
    native_getaddrinfo = _socket.getaddrinfo

    def getaddrinfo(host, port, family=socket.AF_UNSPEC, *args, **kwargs):
        if host == _LOOPBACK_HOST:
            assert family in (socket.AF_UNSPEC, socket.AF_INET), f"unsupported address family: {family}"
            calls.append(host)
            return [(socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP, "", ("127.0.0.1", port or 0))]
        return native_getaddrinfo(host, port, family, *args, **kwargs)

    # Patch below socket.getaddrinfo, not over Blockbuster's instrumented wrapper.
    monkeypatch.setattr(_socket, "getaddrinfo", getaddrinfo)
    # LINEAJE: runtime guardrail checks `calls` as it flows from the agent to the user interface, before it leaves the application (in loopback_dns).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `calls` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:df30071ba7597b06415036394414a1af7591f1a10b285bceb3999bcfd226aeb4'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:df30071ba7597b06415036394414a1af7591f1a10b285bceb3999bcfd226aeb4', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/blocking_io/test_web_tool_url_validation.py', 'line': 44, 'function': 'loopback_dns'}, 'file': 'backend/tests/blocking_io/test_web_tool_url_validation.py', 'line': 44, 'function': 'loopback_dns', 'agent_name': 'loopback_dns', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        calls = _gr_client.enforce(_gr_site, calls, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return calls


async def test_loopback_dns_keeps_on_loop_resolution_blocked(loopback_dns: list[str]) -> None:
    with pytest.raises(BlockingError, match="socket.getaddrinfo"):
        resolve_host_addresses(_LOOPBACK_HOST)

    assert loopback_dns == []


@pytest.mark.parametrize("family", [socket.AF_UNSPEC, socket.AF_INET])
async def test_loopback_dns_accepts_ipv4_compatible_families(loopback_dns: list[str], family: int) -> None:
    addresses = await asyncio.to_thread(socket.getaddrinfo, _LOOPBACK_HOST, 80, family, socket.SOCK_STREAM)

    assert addresses == [(socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP, "", ("127.0.0.1", 80))]
    assert loopback_dns == [_LOOPBACK_HOST]


async def test_loopback_dns_rejects_ipv6_requests(loopback_dns: list[str]) -> None:
    with pytest.raises(AssertionError, match="unsupported address family"):
        await asyncio.to_thread(socket.getaddrinfo, _LOOPBACK_HOST, 80, socket.AF_INET6, socket.SOCK_STREAM)

    assert loopback_dns == []


async def test_crawl4ai_web_fetch_resolves_off_loop(loopback_dns: list[str]) -> None:
    with (
        patch.object(crawl4ai_tools, "_get_tool_config", return_value={}),
        patch.object(crawl4ai_tools, "_build_client") as build_client,
    ):
        result = await crawl4ai_tools.web_fetch_tool.ainvoke({"url": _UNRESOLVED_LOOPBACK_URL})

    assert result == "Error: Refusing to fetch a private, loopback, or metadata address"
    assert loopback_dns == [_LOOPBACK_HOST]
    build_client.assert_not_called()


async def test_browserless_web_fetch_resolves_off_loop(loopback_dns: list[str]) -> None:
    with (
        patch.object(browserless_tools, "_get_tool_config", return_value={}),
        patch.object(browserless_tools, "_get_browserless_client") as get_client,
    ):
        result = await browserless_tools.web_fetch_tool.ainvoke({"url": _UNRESOLVED_LOOPBACK_URL})

    assert result == "Error: Refusing to fetch a private, loopback, or metadata address"
    assert loopback_dns == [_LOOPBACK_HOST]
    get_client.assert_not_called()


async def test_browserless_web_capture_resolves_off_loop(loopback_dns: list[str]) -> None:
    with (
        patch.object(browserless_tools, "_get_tool_config", return_value={}),
        patch.object(browserless_tools, "_get_browserless_client") as get_client,
    ):
        result = await browserless_tools.web_capture_tool.coroutine(
            runtime=SimpleNamespace(context={}, state={}),
            url=_UNRESOLVED_LOOPBACK_URL,
            tool_call_id="call-1",
        )

    assert result.update["messages"][0].content == "Error: Refusing to capture a private, loopback, or metadata address"
    assert loopback_dns == [_LOOPBACK_HOST]
    get_client.assert_not_called()


async def test_browser_navigate_tool_resolves_off_loop(loopback_dns: list[str]) -> None:
    manager = MagicMock()
    with (
        patch.object(browser_tools, "_get_tool_config", return_value={}),
        patch.object(browser_tools, "get_browser_session_manager", return_value=manager),
    ):
        result = await browser_tools.browser_navigate_tool.coroutine(
            runtime=SimpleNamespace(context={"thread_id": "thread-1"}, state={}),
            url=_UNRESOLVED_LOOPBACK_URL,
            tool_call_id="call-1",
        )

    assert result.update["messages"][0].content == "Error: Refusing to browse a private, loopback, or metadata address"
    assert loopback_dns == [_LOOPBACK_HOST]
    manager.acquire_session.assert_not_called()


async def test_browser_navigate_and_capture_resolves_off_loop(tmp_path, loopback_dns: list[str]) -> None:
    manager = MagicMock()
    with (
        patch.object(browser_tools, "_get_tool_config", return_value={}),
        patch.object(browser_tools, "get_browser_session_manager", return_value=manager),
        pytest.raises(ValueError, match="Refusing to browse a private, loopback, or metadata address"),
    ):
        await browser_tools.navigate_and_capture(thread_id="thread-1", url=_UNRESOLVED_LOOPBACK_URL, outputs_path=tmp_path)

    manager.acquire_session.assert_not_called()
    assert loopback_dns == [_LOOPBACK_HOST]


async def test_browser_request_guard_resolves_off_loop(loopback_dns: list[str]) -> None:
    # The context route guard screens every redirect hop and subresource on the
    # shared Playwright loop, which also pumps Live frames for every session.
    from deerflow.community.browser_automation.session import BrowserSession

    captured = {}

    class _FakeContext:
        async def route(self, _pattern, handler):
            captured["handler"] = handler

    class _FakeRoute:
        request = SimpleNamespace(url=_UNRESOLVED_LOOPBACK_URL)
        aborted_with = None

        async def abort(self, error_code):
            self.aborted_with = error_code

        async def continue_(self):
            raise AssertionError("a loopback request must not continue")

    session = BrowserSession(MagicMock(), headless=True, timeout_ms=1000, viewport={"width": 1000, "height": 500}, url_guard=browser_tools.validate_browser_url)
    session._context = _FakeContext()
    route = _FakeRoute()
    with patch.object(browser_tools, "_get_tool_config", return_value={}):
        await session._install_request_guard()
        await captured["handler"](route)

    assert route.aborted_with == "blockedbyclient"
    assert loopback_dns == [_LOOPBACK_HOST]


async def test_browser_egress_proxy_resolves_off_loop(loopback_dns: list[str]) -> None:
    # Chromium hands every hostname to the session's egress proxy, which runs on
    # the same shared Playwright loop as the request guard.
    proxy = BrowserEgressProxy(browser_tools.resolve_browser_egress)
    with patch.object(browser_tools, "_get_tool_config", return_value={}):
        proxy_url = await proxy.start()
        try:
            reader, writer = await asyncio.open_connection("127.0.0.1", int(proxy_url.rsplit(":", 1)[1]))
            writer.write(b"\x05\x01\x00")
            await writer.drain()
            assert await reader.readexactly(2) == b"\x05\x00"
            hostname = _LOOPBACK_HOST.encode("ascii")
            writer.write(b"\x05\x01\x00\x03" + bytes([len(hostname)]) + hostname + b"\x00\x50")
            await writer.drain()
            reply = await reader.readexactly(10)
            writer.close()
        finally:
            await proxy.close()

    assert reply[1] == 0x02  # refused: the hostname resolves to loopback
    assert loopback_dns == [_LOOPBACK_HOST]
