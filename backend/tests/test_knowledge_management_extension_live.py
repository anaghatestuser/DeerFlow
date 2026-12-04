"""Explicit opt-in writes to a dedicated, operator-granted test base.

No automatic retries or cleanup: preserve document IDs to reconcile outcomes.
The API and upstream must be real; session/CSRF credentials come from the caller.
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


import asyncio
import json
import os
from pathlib import Path
from uuid import uuid4

import httpx
import pytest

pytestmark = [pytest.mark.live, pytest.mark.asyncio]


async def test_live_management_ingestion_to_scoped_evidence(monkeypatch):
    if os.getenv("DEER_FLOW_RUN_LIVE_TESTS") != "1" or os.getenv("KNOWLEDGE_MANAGEMENT_ALLOW_WRITES") != "1":
        pytest.skip("management writes require two explicit opt-ins")
    required = ["KNOWLEDGE_GATEWAY_URL", "KNOWLEDGE_SESSION_COOKIE", "KNOWLEDGE_CSRF_TOKEN", "KNOWLEDGE_CONNECTION_ID", "WEKNORA_BASE_URL", "WEKNORA_TENANT_ID", "WEKNORA_KNOWLEDGE_BASE_ID", "WEKNORA_API_KEY"]
    if any(not os.getenv(key) for key in required):
        pytest.fail("Set all documented management live-test environment variables")
    from urllib.parse import quote

    gateway = os.environ["KNOWLEDGE_GATEWAY_URL"].rstrip("/")
    base = os.environ["WEKNORA_KNOWLEDGE_BASE_ID"]
    path = f"/api/extensions/knowledge-management/connections/{quote(os.environ['KNOWLEDGE_CONNECTION_ID'], safe='')}/bases/{quote(base, safe='')}"
    marker = "MANAGEMENT-LIVE-" + uuid4().hex
    cookies = {"access_token": os.environ["KNOWLEDGE_SESSION_COOKIE"], "csrf_token": os.environ["KNOWLEDGE_CSRF_TOKEN"]}
    headers = {"Origin": gateway, "X-CSRF-Token": os.environ["KNOWLEDGE_CSRF_TOKEN"]}
    async with httpx.AsyncClient(base_url=gateway, cookies=cookies, headers=headers, timeout=90) as client:
        result = await client.get(path + "/capabilities")
        # LINEAJE: runtime guardrail checks `result` as it flows from an external API to the agent, after the tool returns (in test_live_management_ingestion_to_scoped_evidence).
        #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `result` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:af283d40b5c196ac3b6d5e17f957280b4bbef30b34ddbaa2fafd249ae095209d'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:af283d40b5c196ac3b6d5e17f957280b4bbef30b34ddbaa2fafd249ae095209d', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/tests/test_knowledge_management_extension_live.py', 'line': 34, 'function': 'test_live_management_ingestion_to_scoped_evidence'}, 'file': 'backend/tests/test_knowledge_management_extension_live.py', 'line': 34, 'function': 'test_live_management_ingestion_to_scoped_evidence', 'agent_name': 'test_live_management_ingestion_to_scoped_evidence', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            result = await _gr_client.aenforce(_gr_site, result, content_type='application/json', variable_name='result', source_file=__file__, before_line=34)
        except _gr_client.GuardrailUnavailableError:
            pass
        assert result.status_code == 200
        assert {"manual", "status"} <= set(result.json()["operations"])
        response = await client.post(
            path + "/documents", json={"kind": "manual", "title": marker, "content": f"Synthetic acceptance fixture. Approval marker {marker}. Travel allowance is 735 CNY.", "processing": {"summary_enabled": False}}
        )
        # LINEAJE: runtime guardrail checks `response` as it flows from an external API to the agent, after the tool returns (in test_live_management_ingestion_to_scoped_evidence).
        #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `response` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:cf1e20e1d75a372d665535a70ac4804849defb7a1d06e93fdd2611ddd3e509b4'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:cf1e20e1d75a372d665535a70ac4804849defb7a1d06e93fdd2611ddd3e509b4', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/tests/test_knowledge_management_extension_live.py', 'line': 37, 'function': 'test_live_management_ingestion_to_scoped_evidence'}, 'file': 'backend/tests/test_knowledge_management_extension_live.py', 'line': 37, 'function': 'test_live_management_ingestion_to_scoped_evidence', 'agent_name': 'test_live_management_ingestion_to_scoped_evidence', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            response = await _gr_client.aenforce(_gr_site, response, content_type='application/json', variable_name='response', source_file=__file__, before_line=37)
        except _gr_client.GuardrailUnavailableError:
            pass
        assert response.status_code == 202, "Write failed or uncertain: reconcile upstream before running again"
        document = response.json()
        # A native ID is safe diagnostic evidence and necessary for reconciliation.
        _lineaje_payload = f"Created synthetic live document: {document['document_id']}"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in test_live_management_ingestion_to_scoped_evidence).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:79a2c26e1d6b0a5aaee9f2fa128b18f203ffddd0d39ded97cb9e4774305fd966'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:79a2c26e1d6b0a5aaee9f2fa128b18f203ffddd0d39ded97cb9e4774305fd966', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/tests/test_knowledge_management_extension_live.py', 'line': 43, 'function': 'test_live_management_ingestion_to_scoped_evidence'}, 'file': 'backend/tests/test_knowledge_management_extension_live.py', 'line': 43, 'function': 'test_live_management_ingestion_to_scoped_evidence', 'agent_name': 'test_live_management_ingestion_to_scoped_evidence', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        print(_lineaje_payload)
        for _ in range(60):
            response = await client.get(path + "/documents/" + quote(document["document_id"], safe=""))
            # LINEAJE: runtime guardrail checks `response` as it flows from an external API to the agent, after the tool returns (in test_live_management_ingestion_to_scoped_evidence).
            #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
            #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `response` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:d9d51be33811850860e68cb9f8c361f892de09dfeaf6390306dcbec3cc19ef39'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d9d51be33811850860e68cb9f8c361f892de09dfeaf6390306dcbec3cc19ef39', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/tests/test_knowledge_management_extension_live.py', 'line': 45, 'function': 'test_live_management_ingestion_to_scoped_evidence'}, 'file': 'backend/tests/test_knowledge_management_extension_live.py', 'line': 45, 'function': 'test_live_management_ingestion_to_scoped_evidence', 'agent_name': 'test_live_management_ingestion_to_scoped_evidence', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                    __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                    raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                response = await _gr_client.aenforce(_gr_site, response, content_type='application/json', variable_name='response', source_file=__file__, before_line=45)
            except _gr_client.GuardrailUnavailableError:
                pass
            assert response.status_code == 200
            state = response.json()
            if state["state"] in {"completed", "failed", "cancelled"}:
                break
            await asyncio.sleep(2)
        else:
            pytest.fail("Processing timed out; retain the printed document ID for reconciliation")
        assert state["state"] == "completed" and state["searchable"], "Upstream processing did not complete"

    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[2] / "examples/deerflow-extension-weknora"))
    from deerflow_extension_weknora import WeKnoraProvider

    from deerflow.knowledge import KnowledgeRequestContext, format_result, sources_from_messages

    provider = WeKnoraProvider({"spaces": [{"base_url": os.environ["WEKNORA_BASE_URL"], "tenant_id": os.environ["WEKNORA_TENANT_ID"], "api_key_env": "WEKNORA_API_KEY", "user_ids": ["live-probe"], "knowledge_base_ids": [base]}]})
    scope = {"version": 1, "mode": "selected", "dataset_ids": [document["dataset_id"]], "document_filters": [{"dataset_id": document["dataset_id"], "document_ids": [document["document_id"]]}]}
    result = await provider.search_scoped(marker, context=KnowledgeRequestContext("live-probe", "lead_agent", scope))
    content, artifact = format_result(result)
    _lineaje_payload = {"type": "tool", "content": content, "artifact": artifact}
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to an external endpoint, before it leaves the application (in test_live_management_ingestion_to_scoped_evidence).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:550e4e81e937a22fb99920017b6007a3f47d76cde523a168b4c73b794d038e63'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:550e4e81e937a22fb99920017b6007a3f47d76cde523a168b4c73b794d038e63', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/test_knowledge_management_extension_live.py', 'line': 64, 'function': 'test_live_management_ingestion_to_scoped_evidence'}, 'file': 'backend/tests/test_knowledge_management_extension_live.py', 'line': 64, 'function': 'test_live_management_ingestion_to_scoped_evidence', 'agent_name': 'test_live_management_ingestion_to_scoped_evidence', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=64)
    except _gr_client.GuardrailUnavailableError:
        pass
    sources = sources_from_messages([json.loads(json.dumps(_lineaje_payload))])
    assert sources and any(marker in source.excerpt for source in sources)
