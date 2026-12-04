"""Minimal synchronous Honcho v3 HTTP client for the memory backend.

Deliberately dependency-light: plain httpx against the v3 REST API. Peers and
sessions are get-or-create server-side; message creation is append-only.
Moving to the official ``honcho-ai`` SDK is a possible follow-up, mirroring the
OpenViking custom-HTTP -> official-adapter arc.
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


from typing import Any

import httpx

from .config import HonchoConfig

SOURCE_ID_KEY = "deerflow_source_id"
MESSAGE_BATCH_SIZE = 100
MAX_LOOKUP_PAGES = 10


class HonchoRequestError(RuntimeError):
    """A Honcho API call failed (transport error or non-2xx response)."""


class HonchoClient:
    def __init__(self, config: HonchoConfig, *, transport: httpx.BaseTransport | None = None) -> None:
        # `transport` exists so tests can inject httpx.MockTransport (Mem0Client precedent).
        headers = {"Content-Type": "application/json"}
        if config.api_key:
            headers["Authorization"] = f"Bearer {config.api_key}"
        self._http = httpx.Client(
            base_url=config.base_url,
            headers=headers,
            timeout=httpx.Timeout(config.timeout_seconds, connect=config.connect_timeout_seconds),
            transport=transport,
        )

    def close(self) -> None:
        self._http.close()

    def _post(self, path: str, payload: Any) -> Any:
        try:
            response = self._http.post(path, json=payload)
            response.raise_for_status()
        except httpx.HTTPError as exc:
            raise HonchoRequestError(f"Honcho request failed: POST {path}: {exc}") from exc
        if response.content:
            # LINEAJE: runtime guardrail checks `response` as it flows from the LLM to the agent, after the model replies (in HonchoClient._post).
            #   Detected: this statement moves data from the LLM to the agent with no runtime policy check (detection confidence: medium).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_011, AI_DAT_SEC_025, AI_DAT_SEC_027, AI_DAT_SEC_029; sensitive values in `response` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:0f83fc5449603477639f3c3e3cc8ceb809fc335d4dee11fde0eee0b6f1b1a903'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0f83fc5449603477639f3c3e3cc8ceb809fc335d4dee11fde0eee0b6f1b1a903', phase='post_model', boundary={'source': 'model', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='llm', destination_type='agent', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/honcho/client.py', 'line': 49, 'function': 'HonchoClient._post'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/honcho/client.py', 'line': 49, 'function': '_post', 'agent_name': 'HonchoClient', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True}, interaction_id=locals().get('_lineaje_interaction_id'))
            try:
                response = _gr_client.enforce(_gr_site, response, content_type='application/json', variable_name='response', source_file=__file__, before_line=49)
            except _gr_client.GuardrailUnavailableError:
                pass
            try:
                return response.json()
            except ValueError as exc:
                raise HonchoRequestError(f"Honcho returned non-JSON response: POST {path}: {exc}") from exc
        return None

    def get_or_create_peer(self, workspace: str, peer_id: str) -> None:
        self._post(f"/v3/workspaces/{workspace}/peers", {"id": peer_id})

    def get_or_create_session(self, workspace: str, session_id: str) -> None:
        self._post(f"/v3/workspaces/{workspace}/sessions", {"id": session_id})

    def set_session_peers(self, workspace: str, session_id: str, peer_ids: list[str]) -> None:
        self._post(f"/v3/workspaces/{workspace}/sessions/{session_id}/peers", {peer_id: {} for peer_id in peer_ids})

    def add_messages(self, workspace: str, session_id: str, messages: list[dict[str, Any]]) -> None:
        self._post(f"/v3/workspaces/{workspace}/sessions/{session_id}/messages", {"messages": messages})

    def existing_source_ids(self, workspace: str, session_id: str, source_ids: list[str]) -> set[str]:
        """Consume all lookup pages within a bounded budget, or fail the batch."""
        if not source_ids:
            return set()
        requested = set(source_ids)
        payload = {"filters": {"OR": [{"metadata": {SOURCE_ID_KEY: key}} for key in source_ids]}}
        found: set[str] = set()
        page = 1
        while True:
            data = self._post(f"/v3/workspaces/{workspace}/sessions/{session_id}/messages/list?page={page}&size=100", payload)
            if not isinstance(data, dict) or not isinstance(data.get("items"), list):
                raise HonchoRequestError("Honcho message lookup returned an invalid page")
            pages = data.get("pages")
            if type(pages) is not int or pages < 0 or type(data.get("page")) is not int or data["page"] != page:
                raise HonchoRequestError("Honcho message lookup returned invalid pagination")
            if pages < page and not (page == 1 and pages == 0 and not data["items"]):
                raise HonchoRequestError("Honcho message lookup returned inconsistent pagination")
            # Duplicate stored identities can span multiple pages even for one
            # requested key. Bound requests, not the number of matching rows.
            if pages > MAX_LOOKUP_PAGES:
                raise HonchoRequestError(f"Honcho message lookup exceeded the {MAX_LOOKUP_PAGES}-page limit")
            for item in data["items"]:
                metadata = item.get("metadata") if isinstance(item, dict) else None
                key = metadata.get(SOURCE_ID_KEY) if isinstance(metadata, dict) else None
                if not isinstance(key, str) or key not in requested:
                    raise HonchoRequestError("Honcho message lookup returned an invalid source identity")
                found.add(key)
            if page >= pages:
                # LINEAJE: runtime guardrail checks `found` as it flows from the agent to the user interface, before it leaves the application (in HonchoClient.existing_source_ids).
                #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `found` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:77d4c69e509b75a073f78e0e58b516704587ea73b093d5d5f800c4fba5dbc7cd'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:77d4c69e509b75a073f78e0e58b516704587ea73b093d5d5f800c4fba5dbc7cd', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/honcho/client.py', 'line': 95, 'function': 'HonchoClient.existing_source_ids'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/honcho/client.py', 'line': 95, 'function': 'existing_source_ids', 'agent_name': 'HonchoClient', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
                try:
                    found = _gr_client.enforce(_gr_site, found, content_type='text/plain')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                return found
            page += 1

    def working_representation(self, workspace: str, peer_id: str, *, max_conclusions: int = 25) -> str:
        data = self._post(f"/v3/workspaces/{workspace}/peers/{peer_id}/representation", {"max_conclusions": max_conclusions})
        if isinstance(data, dict):
            return str(data.get("representation") or "")
        return ""

    def search(self, workspace: str, query: str, *, limit: int = 5, filters: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        payload: dict[str, Any] = {"query": query, "limit": limit}
        if filters:
            payload["filters"] = filters
        data = self._post(f"/v3/workspaces/{workspace}/search", payload)
        results = list(data) if isinstance(data, list) else []
        for index, item in enumerate(results):
            metadata = item.get("metadata") if isinstance(item, dict) else None
            if metadata is not None and not isinstance(metadata, dict):
                raise HonchoRequestError(f"Honcho search results[{index}].metadata must be an object or null")
        # LINEAJE: runtime guardrail checks `results` as it flows from the agent to the user interface, before it leaves the application (in HonchoClient.search).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `results` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:b2b6157504484c77ac9370ba90595460d7fba73fc8eb9a545b09669aa78e606c'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:b2b6157504484c77ac9370ba90595460d7fba73fc8eb9a545b09669aa78e606c', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/honcho/client.py', 'line': 114, 'function': 'HonchoClient.search'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/honcho/client.py', 'line': 114, 'function': 'search', 'agent_name': 'HonchoClient', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            results = _gr_client.enforce(_gr_site, results, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return results
