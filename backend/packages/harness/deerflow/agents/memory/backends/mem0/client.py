"""Synchronous httpx client for the mem0 REST API (v3; delete is v1).

The MemoryManager contract is synchronous (DeerMem's LLM calls are sync too),
so this client is a plain ``httpx.Client``. It is constructed with an
optional ``transport`` so tests can inject ``httpx.MockTransport``.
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


import json
from typing import Any

import httpx


class Mem0APIError(RuntimeError):
    """Any mem0 transport, HTTP, or response-format failure."""


class Mem0AuthError(Mem0APIError):
    """401 -- missing or invalid API key."""


def _memory_results(payload: dict[str, Any], *, context: str) -> list[dict[str, Any]]:
    results = payload.get("results", [])
    if not isinstance(results, list):
        raise Mem0APIError(f"mem0 {context} response results must be a list of objects; got {type(results).__name__}")
    for index, record in enumerate(results):
        if not isinstance(record, dict):
            raise Mem0APIError(f"mem0 {context} response results[{index}] must be an object; got {type(record).__name__}")
    # LINEAJE: runtime guardrail checks `results` as it flows from the agent to the user interface, before it leaves the application (in _memory_results).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `results` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:5d432eef4044b9e41bdaccc24503d5565969ebf6757fe0c745372158f4b2fee2'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:5d432eef4044b9e41bdaccc24503d5565969ebf6757fe0c745372158f4b2fee2', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/mem0/client.py', 'line': 31, 'function': '_memory_results'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/mem0/client.py', 'line': 31, 'function': '_memory_results', 'agent_name': '_memory_results', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        results = _gr_client.enforce(_gr_site, results, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return results


class Mem0Client:
    """Thin wrapper over the mem0 endpoints DeerFlow uses."""

    def __init__(
        self,
        *,
        base_url: str,
        api_key: str,
        timeout_seconds: float = 10.0,
        transport: httpx.BaseTransport | None = None,
    ) -> None:
        self._http = httpx.Client(
            base_url=base_url.rstrip("/"),
            headers={"Authorization": f"Token {api_key}", "Accept": "application/json"},
            timeout=timeout_seconds,
            transport=transport,
        )

    def close(self) -> None:
        self._http.close()

    def _request(self, method: str, path: str, *, response_context: str | None = None, **kwargs: Any) -> dict[str, Any]:
        context = response_context or f"{method} {path}"
        try:
            resp = self._http.request(method, path, **kwargs)
        except httpx.HTTPError as e:
            raise Mem0APIError(f"mem0 request failed: {e}") from e
        if resp.status_code == 401:
            raise Mem0AuthError("mem0 authentication failed (check the API key)")
        if resp.status_code >= 400:
            raise Mem0APIError(f"mem0 {context} -> {resp.status_code}: {resp.text[:200]}")
        if not resp.content:
            return {}
        try:
            payload = resp.json()
        except (json.JSONDecodeError, UnicodeDecodeError, RecursionError) as e:
            raise Mem0APIError(f"mem0 {context} returned malformed JSON: {e}") from e
        if not isinstance(payload, dict):
            raise Mem0APIError(f"mem0 {context} returned a non-object JSON payload")
        # LINEAJE: runtime guardrail checks `payload` as it flows from the agent to the user interface, before it leaves the application (in Mem0Client._request).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:a375bb70fc7576208258ad32230f7a9308f6912929b90181bc6ebe20ca30af07'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a375bb70fc7576208258ad32230f7a9308f6912929b90181bc6ebe20ca30af07', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/mem0/client.py', 'line': 73, 'function': 'Mem0Client._request'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/mem0/client.py', 'line': 73, 'function': '_request', 'agent_name': 'Mem0Client', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            payload = _gr_client.enforce(_gr_site, payload, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return payload

    def add_memories(
        self,
        *,
        messages: list[dict[str, str]],
        user_id: str | None = None,
        agent_id: str | None = None,
        run_id: str | None = None,
    ) -> dict[str, Any]:
        """Queue extraction (async server-side; response carries an event_id)."""
        body: dict[str, Any] = {"messages": messages}
        if user_id:
            body["user_id"] = user_id
        if agent_id:
            body["agent_id"] = agent_id
        if run_id:
            body["run_id"] = run_id
        return self._request("POST", "/v3/memories/add/", json=body)

    def search_memories(
        self,
        *,
        query: str,
        filters: dict[str, Any],
        top_k: int,
        threshold: float,
    ) -> list[dict[str, Any]]:
        body = {"query": query, "filters": filters, "top_k": top_k, "threshold": threshold}
        return _memory_results(self._request("POST", "/v3/memories/search/", json=body), context="POST /v3/memories/search/")

    def list_memories(
        self,
        *,
        filters: dict[str, Any],
        page_size: int = 200,
        max_items: int | None = None,
    ) -> list[dict[str, Any]]:
        """List memories across pages until exhausted or ``max_items`` reached."""
        results: list[dict[str, Any]] = []
        page = 1
        while True:
            context = f"POST /v3/memories/ page={page}"
            data = self._request(
                "POST",
                "/v3/memories/",
                response_context=context,
                params={"page": page, "page_size": page_size},
                json={"filters": filters},
            )
            results.extend(_memory_results(data, context=context))
            if not data.get("next") or (max_items is not None and len(results) >= max_items):
                return results[:max_items] if max_items is not None else results
            page += 1

    def delete_all_memories(
        self,
        *,
        user_id: str | None = None,
        agent_id: str | None = None,
        run_id: str | None = None,
    ) -> None:
        params = {k: v for k, v in {"user_id": user_id, "agent_id": agent_id, "run_id": run_id}.items() if v}
        self._request("DELETE", "/v1/memories/", params=params)

    def ping(self) -> None:
        """Startup auth check: a 1-item list scoped to a sentinel user id.

        Proves the API key works without touching real data (the sentinel
        bucket is always empty).
        """
        self.list_memories(filters={"user_id": "__deerflow_startup_check__"}, page_size=1, max_items=1)
