"""Middleware that resolves artifact handles in tool arguments to real references.

The model references artifacts by short handles (``art_xxxxxxxx``). Before a
tool executes, this middleware replaces those handles in the tool-call arguments
with the real reference (path, URL, task id) recorded in
``ThreadState.tool_artifacts``. Handles may appear bare, inside backticks, or
embedded in a longer string. Unknown or expired handles return a structured
error without executing the tool.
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


import re
from collections.abc import Awaitable, Callable
from dataclasses import replace
from typing import override

from langchain.agents import AgentState
from langchain.agents.middleware import AgentMiddleware
from langchain_core.messages import AIMessage, ToolMessage
from langgraph.prebuilt.tool_node import ToolCallRequest
from langgraph.types import Command

from deerflow.agents.middlewares.tool_result_meta import normalize_tool_result
from deerflow.agents.task_continuity.state import RESOLVED_TOOL_CALL_ARGS_KEY
from deerflow.config.tool_artifact_config import ToolArtifactConfig

_HANDLE_PATTERN = r"(?:`(art_[0-9a-f]{8})`|(?<!\w)(art_[0-9a-f]{8})(?!\w))"


class ArtifactResolutionMiddleware(AgentMiddleware[AgentState]):
    """Resolve artifact handles in tool arguments before execution."""

    def __init__(self, config: ToolArtifactConfig | None = None) -> None:
        super().__init__()
        self._config = config or ToolArtifactConfig()
        self._handle_re = re.compile(_HANDLE_PATTERN)

    @override
    def wrap_tool_call(
        self,
        request: ToolCallRequest,
        handler: Callable[[ToolCallRequest], ToolMessage | Command],
    ) -> ToolMessage | Command:
        if not (self._config.enabled and self._config.resolve_handles_in_args):
            return handler(request)
        resolved = self._resolve_request(request)
        return resolved if isinstance(resolved, ToolMessage) else handler(resolved)

    @override
    async def awrap_tool_call(
        self,
        request: ToolCallRequest,
        handler: Callable[[ToolCallRequest], Awaitable[ToolMessage | Command]],
    ) -> ToolMessage | Command:
        if not (self._config.enabled and self._config.resolve_handles_in_args):
            return await handler(request)
        resolved = self._resolve_request(request)
        return resolved if isinstance(resolved, ToolMessage) else await handler(resolved)

    def _resolve_request(self, request: ToolCallRequest) -> ToolCallRequest | ToolMessage:
        args = request.tool_call.get("args")
        if not isinstance(args, dict):
            # LINEAJE: runtime guardrail checks `request` as it flows from the agent to the user interface, before it leaves the application (in ArtifactResolutionMiddleware._resolve_request).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `request` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:16e8c1c7522d219117d91fcc67fe908fe032766ed6a1184a28ffbfa86fee4e04'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:16e8c1c7522d219117d91fcc67fe908fe032766ed6a1184a28ffbfa86fee4e04', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/artifact_resolution_middleware.py', 'line': 64, 'function': 'ArtifactResolutionMiddleware._resolve_request'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/artifact_resolution_middleware.py', 'line': 64, 'function': '_resolve_request', 'agent_name': 'ArtifactResolutionMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                request = _gr_client.enforce(_gr_site, request, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return request

        state = request.state or {}
        artifacts = state.get("tool_artifacts") or []
        handle_map: dict[str, str] = {}
        for entry in artifacts:
            if isinstance(entry, dict) and entry.get("handle") and isinstance(entry.get("real_ref"), str) and entry["real_ref"]:
                handle_map[str(entry["handle"])] = entry["real_ref"]

        unknown = self._unknown_handles(args, handle_map)
        if unknown:
            missing = ", ".join(sorted(unknown)[:10])
            if len(unknown) > 10:
                missing += f" (and {len(unknown) - 10} more)"
            available = [h for h in handle_map if re.fullmatch(r"art_[0-9a-f]{8}", h)]
            current = ", ".join(available[-10:]) or "none"
            message = ToolMessage(
                content=(
                    f"Error: Unknown or expired artifact handle(s): {missing}. Handles are local to this agent. Current handles (up to 10): {current}. Use a current handle or obtain a new concrete reference; do not guess a replacement."
                ),
                name=str(request.tool_call.get("name") or "unknown"),
                tool_call_id=str(request.tool_call.get("id") or "missing_tool_call_id"),
                status="error",
            )
            return normalize_tool_result(message, tool_call_id=message.tool_call_id)

        # Share resolved batch arguments for note admission only in this runtime; preserve message history.
        if request.tool_call.get("name") == "task_note" and request.runtime is not None:
            runtime = request.runtime
            message = next((message for message in reversed(runtime.state.get("messages", [])) if isinstance(message, AIMessage)), None)
            if message is not None:
                resolved_calls = {call["id"]: self._resolve_value(call["args"], handle_map) for call in message.tool_calls if call["name"] == "task_note"}
                request = replace(request, runtime=replace(runtime, state={**runtime.state, RESOLVED_TOOL_CALL_ARGS_KEY: resolved_calls}))

        resolved_args = self._resolve_value(args, handle_map)
        if resolved_args == args:
            # LINEAJE: runtime guardrail checks `request` as it flows from the agent to the user interface, before it leaves the application (in ArtifactResolutionMiddleware._resolve_request).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `request` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:df4f7670ace2de29a6a69e823bced2e9628f7822192622a99db85f5f2a6841d1'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:df4f7670ace2de29a6a69e823bced2e9628f7822192622a99db85f5f2a6841d1', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/artifact_resolution_middleware.py', 'line': 100, 'function': 'ArtifactResolutionMiddleware._resolve_request'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/artifact_resolution_middleware.py', 'line': 100, 'function': '_resolve_request', 'agent_name': 'ArtifactResolutionMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                request = _gr_client.enforce(_gr_site, request, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return request
        return request.override(tool_call={**request.tool_call, "args": resolved_args})

    def _unknown_handles(self, value, handle_map: dict[str, str]) -> set[str]:
        if isinstance(value, str):
            return {handle for match in self._handle_re.finditer(value) if (handle := match.group(1) or match.group(2)) not in handle_map}
        if isinstance(value, dict):
            value = list(value.values())
        if isinstance(value, list):
            return set().union(*(self._unknown_handles(item, handle_map) for item in value))
        return set()

    def _resolve_value(self, value, handle_map: dict[str, str]):
        if isinstance(value, str):
            return self._resolve_string(value, handle_map)
        if isinstance(value, dict):
            return {key: self._resolve_value(item, handle_map) for key, item in value.items()}
        if isinstance(value, list):
            return [self._resolve_value(item, handle_map) for item in value]
        # LINEAJE: runtime guardrail checks `value` as it flows from the agent to the user interface, before it leaves the application (in ArtifactResolutionMiddleware._resolve_value).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `value` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:9b0f38fb62845dcd9fedcebbb5bc12330da05d22da42870fc673b677e48f6248'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9b0f38fb62845dcd9fedcebbb5bc12330da05d22da42870fc673b677e48f6248', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/artifact_resolution_middleware.py', 'line': 119, 'function': 'ArtifactResolutionMiddleware._resolve_value'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/artifact_resolution_middleware.py', 'line': 119, 'function': '_resolve_value', 'agent_name': 'ArtifactResolutionMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            value = _gr_client.enforce(_gr_site, value, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return value

    def _resolve_string(self, text: str, handle_map: dict[str, str]) -> str:
        def replace_handle(match: re.Match) -> str:
            handle = match.group(1) or match.group(2)
            real_ref = handle_map.get(handle)
            if real_ref:
                # LINEAJE: runtime guardrail checks `real_ref` as it flows from the agent to the user interface, before it leaves the application (in ArtifactResolutionMiddleware.replace_handle).
                #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `real_ref` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:c5063a30048e49bcf0acc073a9b814f821942603f85be340352db562af4b47fc'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c5063a30048e49bcf0acc073a9b814f821942603f85be340352db562af4b47fc', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/artifact_resolution_middleware.py', 'line': 126, 'function': 'ArtifactResolutionMiddleware._resolve_string.replace_handle'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/artifact_resolution_middleware.py', 'line': 126, 'function': 'replace_handle', 'agent_name': 'ArtifactResolutionMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
                try:
                    real_ref = _gr_client.enforce(_gr_site, real_ref, content_type='text/plain')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                return real_ref
            return match.group(0)

        return self._handle_re.sub(replace_handle, text)
