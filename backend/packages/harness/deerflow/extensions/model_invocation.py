"""Host-owned model construction, bounded invocation and neutral projection."""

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


import asyncio
import json
import logging
import math
import subprocess
import sys
import threading
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

from deerflow_extension_api import (
    ModelInvocationError,
    ModelInvocationFailed,
    ModelInvocationRequest,
    ModelInvocationResult,
    ModelInvocationUnauthorized,
    ModelInvocationUnavailable,
    ModelMessage,
    ModelOutputValidationError,
    ModelUsage,
)
from langchain_core.messages import AIMessage, HumanMessage, SystemMessage

from deerflow.models import create_chat_model

logger = logging.getLogger(__name__)
_MESSAGE_TYPES = {"system": SystemMessage, "user": HumanMessage, "assistant": AIMessage}


@dataclass
class _Invocation:
    acquired: bool = False
    abandoned: bool = False
    provider: asyncio.Task | None = None


async def _schema_validator(schema_json, content=None):
    """Run CPU-bound JSON Schema work outside the Gateway process/GIL.

    A dedicated pipe-I/O thread also works with Windows' selector loop and cannot
    be starved by sync providers occupying asyncio's default executor. Admission
    bounds both these threads and child processes. Cancellation kills and reaps
    the child before this call releases its slot.
    """
    loop = asyncio.get_running_loop()
    finished = loop.create_future()
    cancelled = threading.Event()
    payload = schema_json + "\n"
    if content is not None:
        # LINEAJE: runtime guardrail checks `content` as it flows from the agent to an external endpoint, before it leaves the application (in _schema_validator).
        #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `content` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:06cacea80fadd83354c403314cf9fdd5e1940ca89805f2690702a6a1310b8896'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:06cacea80fadd83354c403314cf9fdd5e1940ca89805f2690702a6a1310b8896', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/packages/harness/deerflow/extensions/model_invocation.py', 'line': 55, 'function': '_schema_validator'}, 'file': 'backend/packages/harness/deerflow/extensions/model_invocation.py', 'line': 55, 'function': '_schema_validator', 'agent_name': '_schema_validator', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            content = await _gr_client.aenforce(_gr_site, content, content_type='application/json', variable_name='content', source_file=__file__, before_line=55)
        except _gr_client.GuardrailUnavailableError:
            pass
        payload += json.dumps(content) + "\n"

    def work():
        status = b""
        try:
            options = {"creationflags": subprocess.CREATE_NO_WINDOW} if sys.platform == "win32" else {}
            with subprocess.Popen(
                [sys.executable, "-I", str(Path(__file__).with_name("model_schema_worker.py"))],
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
                **options,
            ) as process:
                try:
                    data = payload.encode("utf-8")
                    while not cancelled.is_set():
                        try:
                            status, _ = process.communicate(data, timeout=0.05)
                            break
                        except subprocess.TimeoutExpired:
                            data = None  # communicate retains pending input for the next poll.
                finally:
                    if process.poll() is None:
                        process.kill()
                    process.communicate()
        except Exception:
            pass  # Only fixed validation status crosses the public error boundary.
        finally:
            loop.call_soon_threadsafe(finished.set_result, status.split())

    threading.Thread(target=work, name="extension-schema-validation", daemon=True).start()
    interrupted = False
    while not finished.done():
        try:
            await asyncio.shield(finished)
        except asyncio.CancelledError:
            interrupted = True
            cancelled.set()
    if interrupted:
        raise asyncio.CancelledError
    status = finished.result()
    if content is None:
        if status != [b"ready"]:
            raise ModelInvocationFailed("response_schema must be a valid inline Draft 2020-12 object schema")
    elif status != [b"ready", b"valid"]:
        raise ModelOutputValidationError("Model output did not match response_schema")


def _usage(metadata):
    if not isinstance(metadata, Mapping):
        return None

    def token_count(key):
        value = metadata.get(key)
        return value if type(value) is int and value >= 0 else None

    return ModelUsage(token_count("input_tokens"), token_count("output_tokens"), token_count("total_tokens"))


class HostModelInvoker:
    def __init__(self, source, grant, budget, app_config):
        self._source = source
        self._grant = grant
        self._budget = budget
        self._app_config = app_config
        self._loop = asyncio.get_running_loop()
        self._closed = False
        self._tasks = set()

    def close(self):
        """Revoke handles and cancel callers; running providers retain their slots."""
        self._closed = True
        for task in tuple(self._tasks):
            task.cancel()

    async def invoke(self, request: ModelInvocationRequest) -> ModelInvocationResult:
        if self._closed:
            raise ModelInvocationUnavailable("Model invocation capability has stopped")
        if asyncio.get_running_loop() is not self._loop:
            raise ModelInvocationUnavailable("Model invocation requires the service event loop")
        if self._budget.admitted >= self._budget.capacity:
            raise ModelInvocationFailed("Model invocation capacity exceeded")
        self._budget.admitted += 1
        call = _Invocation()
        deadline = None
        task = asyncio.current_task()
        cancellation_count = task.cancelling()
        self._tasks.add(task)
        try:
            if not isinstance(request, ModelInvocationRequest):
                raise ModelInvocationFailed("Expected ModelInvocationRequest")
            timeout = request.timeout_seconds
            if timeout is not None and (type(timeout) not in (int, float) or not math.isfinite(timeout) or timeout <= 0):
                raise ModelInvocationFailed("timeout_seconds must be finite and positive")
            timeout = min(timeout, self._grant.timeout_seconds) if timeout is not None else self._grant.timeout_seconds
            deadline = asyncio.timeout(timeout)
            async with deadline:
                await self._budget.semaphore.acquire()
                call.acquired = True
                return await self._invoke(request, call)
        except asyncio.CancelledError:
            # shield also raises when only the provider task is cancelled. A
            # previously handled caller cancellation must not mask that failure.
            if task.cancelling() > cancellation_count or call.provider is None or not call.provider.cancelled():
                raise
            failure = ModelInvocationFailed("Model provider cancelled")
        except ModelInvocationError as exc:
            # Copy only our normalized text. In particular, do not pass a JSON,
            # schema or provider exception through __context__ to extensions.
            failure = type(exc)(str(exc))
        except TimeoutError:
            failure = ModelInvocationFailed("Model invocation timed out" if deadline is not None and deadline.expired() else "Model provider timed out")
        except Exception as exc:
            _lineaje_payload = "Extension model invocation failed for %s (%s)"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in HostModelInvoker.invoke).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:0cdab27076eee2dd64002324aaaaed36f0f23a81421d8f31ecf743a452faf5d5'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0cdab27076eee2dd64002324aaaaed36f0f23a81421d8f31ecf743a452faf5d5', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/extensions/model_invocation.py', 'line': 168, 'function': 'HostModelInvoker.invoke'}, 'file': 'backend/packages/harness/deerflow/extensions/model_invocation.py', 'line': 168, 'function': 'invoke', 'agent_name': 'HostModelInvoker', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                    __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                    raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.warning(_lineaje_payload, self._source, type(exc).__name__)
            failure = ModelInvocationFailed("Model invocation failed")
        finally:
            self._tasks.discard(task)
            call.abandoned = True

            def release(_=None):
                self._budget.admitted -= 1
                if call.acquired:
                    self._budget.semaphore.release()

            if call.provider is not None and not call.provider.done():
                call.provider.add_done_callback(release)
            else:
                release()
        raise failure from None

    async def _provider_call(self, name, messages, role, purpose, call):
        # Neither to_thread construction nor a sync-backed ainvoke is cancellable.
        # The caller may leave, but the real work keeps its admission/slot until done.
        model = await asyncio.to_thread(create_chat_model, name, app_config=self._app_config)
        if self._closed or call.abandoned:
            raise ModelInvocationUnavailable("Model invocation capability has stopped")
        # LINEAJE: runtime guardrail checks `messages` as it flows from the agent to the LLM, before it is sent to the model (in HostModelInvoker._provider_call).
        #   Detected: this statement moves data from the agent to the LLM with no runtime policy check (detection confidence: medium).
        #   Decision: the Guardrail evaluates AI_AGENT_ACTIVITY_LOG, AI_APP_SEC_006, AI_APP_SEC_028, AI_APP_SEC_070 (+2 more); sensitive values in `messages` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:b55e761832fa5ea935ec17074aee533fe456a8ccb1f9d68cd38992424e862c43'
        _gr_client = _lineaje_load_gr_client()
        _lineaje_interaction_id = _gr_client.new_interaction_id()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:b55e761832fa5ea935ec17074aee533fe456a8ccb1f9d68cd38992424e862c43', phase='pre_model', boundary={'source': 'agent_message', 'sink': 'model'}, fail_mode='BLOCK', source_type='agent', destination_type='llm', components={'invocation': {'file': 'backend/packages/harness/deerflow/extensions/model_invocation.py', 'line': 191, 'function': 'HostModelInvoker._provider_call'}, 'file': 'backend/packages/harness/deerflow/extensions/model_invocation.py', 'line': 191, 'function': '_provider_call', 'agent_name': 'HostModelInvoker', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True}, interaction_id=_lineaje_interaction_id)
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            messages = await _gr_client.aenforce(_gr_site, messages, content_type='application/json', variable_name='messages', source_file=__file__, before_line=191)
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            raise
        return await model.ainvoke(
            messages,
            config={"run_name": "extension_model_invocation", "metadata": {"extension_source": self._source, "extension_model_role": role, "extension_purpose": purpose}},
        )

    async def _invoke(self, request, call):
        role = request.model_role if request.model_role is not None else "default"
        if not isinstance(role, str) or role not in self._grant.roles:
            raise ModelInvocationUnauthorized("Model role is not granted to this extension")
        name = self._grant.roles[role]
        if self._app_config.get_model_config(name) is None:
            raise ModelInvocationUnavailable("Configured model is unavailable")
        if request.purpose is not None and (not isinstance(request.purpose, str) or not 1 <= len(request.purpose) <= 128):
            raise ModelInvocationFailed("purpose must contain 1 to 128 characters")
        if not request.messages or len(request.messages) > 256:
            raise ModelInvocationFailed("Expected 1 to 256 text messages")
        messages = []
        input_chars = 0
        for message in request.messages:
            if not isinstance(message, ModelMessage) or not isinstance(message.role, str) or message.role not in _MESSAGE_TYPES or not isinstance(message.content, str):
                raise ModelInvocationFailed("Only system, user and assistant text messages are supported")
            input_chars += len(message.content)
            if input_chars > self._grant.max_input_chars:
                raise ModelInvocationFailed("Model input exceeds host limit")
            messages.append(_MESSAGE_TYPES[message.role](content=message.content))

        schema_json = None
        if request.response_schema is not None:
            if not isinstance(request.response_schema, Mapping):
                raise ModelInvocationFailed("response_schema must be an object schema")
            # Snapshot the schema before validation crosses the process boundary.
            _lineaje_payload = dict(request.response_schema)
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to an external endpoint, before it leaves the application (in HostModelInvoker._invoke).
            #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:58af287e38173689b0e06457c1bec500f4359eb4eb797a306070d1b05ce618f9'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:58af287e38173689b0e06457c1bec500f4359eb4eb797a306070d1b05ce618f9', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/packages/harness/deerflow/extensions/model_invocation.py', 'line': 222, 'function': 'HostModelInvoker._invoke'}, 'file': 'backend/packages/harness/deerflow/extensions/model_invocation.py', 'line': 222, 'function': '_invoke', 'agent_name': 'HostModelInvoker', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                    __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                    raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=222)
            except _gr_client.GuardrailUnavailableError:
                pass
            schema_json = json.dumps(_lineaje_payload, allow_nan=False)
            instruction = "Return only a JSON object matching the supplied response schema (no Markdown)."
            schema_data = "Required response schema (JSON data):\n" + schema_json
            if input_chars + len(instruction) + len(schema_data) > self._grant.max_input_chars:
                raise ModelInvocationFailed("Model input including schema exceeds host limit")
            messages.insert(0, SystemMessage(content=instruction))
            # Schema descriptions may contain extension-owned input. Keep them
            # out of the host's fixed system instruction.
            messages.append(HumanMessage(content=schema_data))
            await _schema_validator(schema_json)

        if self._closed:
            raise ModelInvocationUnavailable("Model invocation capability has stopped")
        call.provider = asyncio.create_task(self._provider_call(name, messages, role, request.purpose, call))
        self._budget.retain(call.provider)
        response = await asyncio.shield(call.provider)

        if self._closed:
            raise ModelInvocationUnavailable("Model invocation capability has stopped")

        if getattr(response, "tool_calls", None) or getattr(response, "invalid_tool_calls", None):
            raise ModelInvocationFailed("Tool-call responses are not supported")
        content = response.content
        # LINEAJE: runtime guardrail checks `content` as it flows from the LLM to the agent, after the model replies (in HostModelInvoker._invoke).
        #   Detected: this statement moves data from the LLM to the agent with no runtime policy check (detection confidence: medium).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_011, AI_DAT_SEC_025, AI_DAT_SEC_027, AI_DAT_SEC_029; sensitive values in `content` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:531d2b71836d56e9911b371c652c8228fd608fe657a77d137fa192acc56d9de7'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:531d2b71836d56e9911b371c652c8228fd608fe657a77d137fa192acc56d9de7', phase='post_model', boundary={'source': 'model', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='llm', destination_type='agent', components={'invocation': {'file': 'backend/packages/harness/deerflow/extensions/model_invocation.py', 'line': 244, 'function': 'HostModelInvoker._invoke'}, 'file': 'backend/packages/harness/deerflow/extensions/model_invocation.py', 'line': 244, 'function': '_invoke', 'agent_name': 'HostModelInvoker', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True}, interaction_id=locals().get('_lineaje_interaction_id'))
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            content = await _gr_client.aenforce(_gr_site, content, content_type='application/json', variable_name='content', source_file=__file__, before_line=244)
        except _gr_client.GuardrailUnavailableError:
            pass
        if isinstance(content, list):
            parts = []
            for block in content:
                if isinstance(block, str):
                    parts.append(block)
                elif isinstance(block, dict) and block.get("type") == "text" and isinstance(block.get("text"), str):
                    parts.append(block["text"])
                else:
                    raise ModelInvocationFailed("Model returned non-text content")
            content = "".join(parts)
        if not isinstance(content, str):
            raise ModelInvocationFailed("Model returned non-text content")
        if len(content) > self._grant.max_output_chars:
            raise ModelInvocationFailed("Model output exceeds host limit")
        structured = None
        if schema_json is not None:
            await _schema_validator(schema_json, content)
            structured = json.loads(content)
        return ModelInvocationResult(content, structured, name, _usage(getattr(response, "usage_metadata", None)))
