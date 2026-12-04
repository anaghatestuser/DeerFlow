"""OpenAI-compatible answer provider configured only through named environment variables.

Credentials and the endpoint are resolved from the environment variable names
recorded in the versioned config; they are never read from files, logged, or
persisted. Error messages name the missing variables, never their values.
Responses are reduced to the prediction text and non-secret metadata — response
headers and complete payloads are never returned to callers.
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
import json
import os
import time
from dataclasses import dataclass

import httpx

from .config import QAConfig

RETRY_BACKOFF_SECONDS = 2.0


class ProviderConfigurationError(RuntimeError):
    pass


class ProviderCallError(RuntimeError):
    pass


@dataclass(frozen=True)
class ProviderSettings:
    base_url: str
    api_key: str


@dataclass(frozen=True)
class AnswerCall:
    prediction: str
    attempts: int
    request_fingerprint: str
    response_model: str | None
    usage: dict[str, int]


def resolve_provider_settings(qa: QAConfig) -> ProviderSettings:
    base_url = os.environ.get(qa.base_url_env, "").strip()
    api_key = os.environ.get(qa.api_key_env, "").strip()
    missing = [name for name, value in ((qa.base_url_env, base_url), (qa.api_key_env, api_key)) if not value]
    if missing:
        raise ProviderConfigurationError(f"missing provider environment variables: {', '.join(missing)}")
    return ProviderSettings(base_url=base_url, api_key=api_key)


def build_client(settings: ProviderSettings, qa: QAConfig) -> httpx.Client:
    return httpx.Client(base_url=settings.base_url, headers={"Authorization": f"Bearer {settings.api_key}"}, timeout=qa.timeout_seconds)


def _is_retryable_status(status_code: int) -> bool:
    return status_code == 429 or status_code >= 500


def request_payload(qa: QAConfig, messages: tuple[dict[str, str], ...]) -> dict[str, object]:
    return {"model": qa.model, "temperature": qa.temperature, "max_tokens": qa.max_tokens, "stream": qa.stream, "messages": list(messages)}


def request_fingerprint(qa: QAConfig, messages: tuple[dict[str, str], ...]) -> str:
    return hashlib.sha256(json.dumps(request_payload(qa, messages), ensure_ascii=False, sort_keys=True).encode()).hexdigest()


def request_answer(client: httpx.Client, qa: QAConfig, messages: tuple[dict[str, str], ...], *, backoff_seconds: float = RETRY_BACKOFF_SECONDS) -> AnswerCall:
    payload = request_payload(qa, messages)
    fingerprint = request_fingerprint(qa, messages)
    last_error = "no attempt was made"
    for attempt in range(1, qa.max_attempts + 1):
        if attempt > 1 and backoff_seconds > 0:
            time.sleep(backoff_seconds)
        try:
            # LINEAJE: runtime guardrail checks `payload` as it flows from the agent to the LLM, before it is sent to the model (in request_answer).
            #   Detected: this statement moves data from the agent to the LLM with no runtime policy check (detection confidence: medium).
            #   Decision: the Guardrail evaluates AI_AGENT_ACTIVITY_LOG, AI_APP_SEC_006, AI_APP_SEC_028, AI_APP_SEC_070 (+2 more); sensitive values in `payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:45b8599d4e692992265f0c36532e8d2e251cf1d1f362584b76b10177466ec1fa'
            _gr_client = _lineaje_load_gr_client()
            _lineaje_interaction_id = _gr_client.new_interaction_id()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:45b8599d4e692992265f0c36532e8d2e251cf1d1f362584b76b10177466ec1fa', phase='pre_model', boundary={'source': 'agent_message', 'sink': 'model'}, fail_mode='BLOCK', source_type='agent', destination_type='llm', components={'invocation': {'file': 'backend/scripts/benchmark/deermem_eviction/provider.py', 'function': 'request_answer', 'line': 81}, 'file': 'backend/scripts/benchmark/deermem_eviction/provider.py', 'line': 81, 'function': 'request_answer', 'agent_name': 'request_answer', 'agent_name_source': 'inferred_from_function', 'boundary_id': 'bnd:6f518b261f1cb202'}, interaction_id=_lineaje_interaction_id)
            try:
                if not hasattr(_gr_client, 'enforce_request'):
                    __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates enforce_request (STUB_API 2): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                    raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no enforce_request")
                payload = _gr_client.enforce_request(_gr_site, payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                raise
            response = client.post("/chat/completions", json=payload)
            # LINEAJE: runtime guardrail checks `response` as it flows from the LLM to the agent, after the model replies (in request_answer).
            #   Detected: this statement moves data from the LLM to the agent with no runtime policy check (detection confidence: medium).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_011, AI_DAT_SEC_025, AI_DAT_SEC_027, AI_DAT_SEC_029; sensitive values in `response` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:7a3bff13dcbd25689fae185563759bed5467cc8939b810f1d8312654552993fb'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:7a3bff13dcbd25689fae185563759bed5467cc8939b810f1d8312654552993fb', phase='post_model', boundary={'source': 'model', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='llm', destination_type='agent', components={'invocation': {'file': 'backend/scripts/benchmark/deermem_eviction/provider.py', 'function': 'request_answer', 'line': 81}, 'file': 'backend/scripts/benchmark/deermem_eviction/provider.py', 'line': 81, 'function': 'request_answer', 'agent_name': 'request_answer', 'agent_name_source': 'inferred_from_function', 'boundary_id': 'bnd:6f518b261f1cb202'}, interaction_id=locals().get('_lineaje_interaction_id'))
            try:
                if not hasattr(_gr_client, 'enforce_reply'):
                    __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates enforce_reply (STUB_API 2): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                    raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no enforce_reply")
                response = _gr_client.enforce_reply(_gr_site, response, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
        except httpx.HTTPError as error:
            last_error = f"network error: {type(error).__name__}"
            continue
        if _is_retryable_status(response.status_code):
            last_error = f"retryable status {response.status_code}"
            continue
        if response.status_code != 200:
            raise ProviderCallError(f"provider returned non-retryable status {response.status_code}")
        try:
            body = response.json()
            message = body["choices"][0]["message"]
            prediction = message["content"]
        except (ValueError, KeyError, IndexError, TypeError) as error:
            raise ProviderCallError("provider response is missing choices[0].message.content") from error
        if not isinstance(prediction, str):
            raise ProviderCallError("provider prediction is not a string")
        raw_usage = body.get("usage")
        usage = {key: value for key, value in raw_usage.items() if isinstance(value, int)} if isinstance(raw_usage, dict) else {}
        response_model = body.get("model") if isinstance(body.get("model"), str) else None
        return AnswerCall(prediction=prediction, attempts=attempt, request_fingerprint=fingerprint, response_model=response_model, usage=usage)
    raise ProviderCallError(f"provider call failed after {qa.max_attempts} attempts: {last_error}")
