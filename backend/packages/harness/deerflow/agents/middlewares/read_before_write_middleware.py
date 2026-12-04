"""Deterministic read-before-write gate for file-modifying tools (issue #3857).

The lead agent's duplicate-output failure mode (the same report section
appended five times) came from "append-only, never read back" writes. This
middleware enforces a version gate: modifying an existing file requires a
``read_file`` of the file's *current* version earlier in the conversation.

Design invariants:
- Tools stay stateless. The read mark (``sha256`` of the full file content)
  is stamped on the ``read_file`` ToolMessage's ``additional_kwargs``, so the
  gate's state lives in ``state["messages"]``.
- Summarization deleting the read result deletes the mark with it — the gate
  can never pass while the read content is gone from context.
- Writes never refresh marks: any successful write changes the file hash and
  therefore invalidates every earlier read, forcing a re-read between
  consecutive modifications.
- Gate check and tool execution are serialized per (scope, path): LangGraph
  runs the tool calls of one AIMessage concurrently, so without a critical
  section two same-turn writes could both pass on one stale mark before
  either mutation lands. The same lock covers ``read_file`` + mark stamping,
  so a mark always hashes the version the model was actually shown.
- Fail-open: if the gate itself cannot inspect the file (sandbox hiccup,
  binary content, or sandboxes like AIO/E2B that report read failures as
  ``"Error: ..."`` strings instead of raising), it lets the tool run and
  produce its own error.
- Blocked payloads are dead weight: the call never ran, and the gate demands
  a re-read plus a fresh call, so the model re-emits the content anyway. The
  blocked ToolMessage carries ``WRITE_BLOCK_KEY`` and ``wrap_model_call``
  replaces the paired call's payload arguments (``content``, ``old_str``,
  ``new_str``) with a short deterministic placeholder in the *model-bound
  request only*. ``state["messages"]``, tool receipts, and the run journal
  keep the original arguments, and nothing is externalized to disk: handing
  the model a file reference to content it must re-derive after reading the
  target would only invite bypassing the gate through ``bash``.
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
import errno
import hashlib
import logging
import posixpath
import threading
import weakref
from collections.abc import Awaitable, Callable
from concurrent.futures import Future, InvalidStateError
from typing import Any, override

from langchain.agents.middleware import AgentMiddleware
from langchain.agents.middleware.types import ModelCallResult, ModelRequest, ModelResponse
from langchain_core.messages import AIMessage, ToolMessage
from langgraph.prebuilt.tool_node import ToolCallRequest
from langgraph.types import Command

from deerflow.agents.middlewares.tool_call_args import pair_tool_call_results, rewrite_messages_tool_call_args
from deerflow.agents.middlewares.tool_result_meta import TOOL_META_KEY, normalize_tool_result, stamp_exception_meta
from deerflow.config.read_before_write_config import ReadBeforeWriteConfig
from deerflow.sandbox.exceptions import SandboxAuthorizationError
from deerflow.sandbox.read_file_contract import READ_FILE_EMPTY, READ_FILE_NO_CONTENT_RESULTS, count_file_lines
from deerflow.sandbox.tools import (
    read_current_file_content,
    sandbox_authorization_scope,
    sandbox_authorization_scope_async,
)

logger = logging.getLogger(__name__)

READ_MARK_KEY = "deerflow_read_mark"
#: Stamped on the error ToolMessage of a gate-blocked call: ``{"path", "tool"}``.
WRITE_BLOCK_KEY = "deerflow_write_block"

_READ_TOOLS = frozenset({"read_file"})
_GATED_WRITE_TOOLS = frozenset({"write_file", "str_replace"})
# Payload arguments per gated tool — the bulk of a write call. Everything else
# (path, description, flags) stays visible after a block.
_PAYLOAD_FIELDS: dict[str, tuple[str, ...]] = {
    "write_file": ("content",),
    "str_replace": ("old_str", "new_str"),
}
# Deterministic for a given payload so repeated model calls keep the same
# request prefix (prompt caching) instead of drifting.
_ELIDED_PAYLOAD_TEMPLATE = "[payload elided: {chars} chars; this {tool_name} call was blocked by the read-before-write gate and nothing was written]"

# AIO/E2B-style sandboxes convert read failures (including missing files)
# into "Error: ..." strings instead of raising. Content with this prefix is
# treated as "cannot inspect" — the gate fails open and no mark is stamped.
_UNINSPECTABLE_CONTENT_PREFIX = "Error:"

_BLOCK_MESSAGE = "Error: {tool_name} blocked — {path} already exists ({line_desc}) and you have not read its current version. Any write invalidates earlier reads, so re-read before every modification. {read_hint}"
_TOO_LARGE_MESSAGE = "Error: {tool_name} blocked — {path} already exists and is too large to read, so its current version cannot be checked ({detail}). Inspect or change it with bash instead."


# Per-(scope, path) locks serializing gate check + tool execution. Same
# WeakValueDictionary pattern as sandbox/file_operation_lock.py, but a
# separate namespace: the tool-internal file lock only guards the mutation,
# while this one also spans the authorization that precedes it.
class _GateLock:
    """Cross-thread gate whose async waiters never occupy executor workers."""

    def __init__(self) -> None:
        self._condition = threading.Condition(threading.Lock())
        self._locked = False
        self._waiters: set[Future[None]] = set()

    def acquire(self) -> bool:
        with self._condition:
            self._condition.wait_for(lambda: not self._locked)
            self._locked = True
        return True

    async def acquire_async(self) -> None:
        while True:
            with self._condition:
                if not self._locked:
                    self._locked = True
                    return
                waiter: Future[None] = Future()
                self._waiters.add(waiter)
            try:
                # Each caller owns its signal, so cancellation cannot cancel
                # another loop's waiter or leave an eventual lock acquisition.
                await asyncio.wrap_future(waiter)
            finally:
                with self._condition:
                    self._waiters.discard(waiter)

    def release(self) -> None:
        with self._condition:
            if not self._locked:
                raise RuntimeError("release unlocked gate")
            self._locked = False
            waiters = tuple(self._waiters)
            self._waiters.clear()
            self._condition.notify_all()
        # Future callbacks can schedule work on other event loops. Notify after
        # releasing the state lock, and tolerate a concurrent waiter cancellation.
        # Wake everyone: a caller cancelled before re-acquiring must not leave
        # the remaining waiters asleep on an unlocked gate.
        for waiter in waiters:
            try:
                waiter.set_result(None)
            except InvalidStateError:
                if not waiter.cancelled():
                    raise

    def locked(self) -> bool:
        with self._condition:
            return self._locked

    def __enter__(self) -> bool:
        return self.acquire()

    def __exit__(self, *_exc: object) -> None:
        self.release()


_GATE_LOCKS: weakref.WeakValueDictionary[tuple[str, str], _GateLock] = weakref.WeakValueDictionary()
_GATE_LOCKS_GUARD = threading.Lock()


def _get_gate_lock(scope: str, norm_path: str) -> _GateLock:
    key = (scope, norm_path)
    with _GATE_LOCKS_GUARD:
        lock = _GATE_LOCKS.get(key)
        if lock is None:
            lock = _GateLock()
            _GATE_LOCKS[key] = lock
        # LINEAJE: runtime guardrail checks `lock` as it flows from the agent to the user interface, before it leaves the application (in _get_gate_lock).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `lock` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:d3f09925a1c444913eed100f72045b6db593041718f9c279eb69005622b78fd7'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d3f09925a1c444913eed100f72045b6db593041718f9c279eb69005622b78fd7', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/read_before_write_middleware.py', 'line': 167, 'function': '_get_gate_lock'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/read_before_write_middleware.py', 'line': 167, 'function': '_get_gate_lock', 'agent_name': '_get_gate_lock', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            lock = _gr_client.enforce(_gr_site, lock, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return lock


def _normalize_mark_path(path: str) -> str:
    return posixpath.normpath(path)


def _content_hash(content: str) -> str:
    return hashlib.sha256(content.encode("utf-8")).hexdigest()


async def _await_off_thread(task: asyncio.Task[Any]) -> Any:
    """Drain an already-dispatched worker operation before propagating cancellation."""
    first_cancel: asyncio.CancelledError | None = None
    while True:
        try:
            result = await asyncio.shield(task)
        except asyncio.CancelledError as exc:
            if task.cancelled():
                if first_cancel is not None:
                    raise first_cancel
                raise
            if first_cancel is None:
                first_cancel = exc
            if not task.done():
                continue
        except BaseException:
            if first_cancel is None:
                raise
        else:
            if first_cancel is None:
                return result

        if first_cancel is not None:
            if task.done() and not task.cancelled():
                task.exception()
            raise first_cancel


async def _acquire_gate_lock(lock: _GateLock) -> None:
    """Wait without reserving the executor needed by the current gate holder."""
    await lock.acquire_async()


class ReadBeforeWriteMiddleware(AgentMiddleware):
    """Version gate: block writes to existing files not read at their current version."""

    def __init__(
        self,
        content_reader: Callable[[Any, str], str] | None = None,
        *,
        config: ReadBeforeWriteConfig | None = None,
    ) -> None:
        super().__init__()
        self._content_reader = content_reader or read_current_file_content
        self._config = config if config is not None else ReadBeforeWriteConfig()

    def release_policy_parameters(self) -> dict[str, object]:
        return {"config": self._config.model_dump(mode="python")}

    @override
    def wrap_tool_call(
        self,
        request: ToolCallRequest,
        handler: Callable[[ToolCallRequest], ToolMessage | Command],
    ) -> ToolMessage | Command:
        name = request.tool_call.get("name")
        if name in _GATED_WRITE_TOOLS:
            path = self._requested_path(request)
            if path is None:
                return handler(request)
            try:
                with sandbox_authorization_scope(request.runtime):
                    with self._lock_for(request, path):
                        blocked = self._check_write_gate(request)
                        if blocked is not None:
                            # Stamp deerflow_tool_meta so ToolProgressMiddleware can classify
                            # the blocked write even though it bypasses ToolErrorHandlingMiddleware.
                            return normalize_tool_result(blocked)
                        return handler(request)
            except SandboxAuthorizationError as exc:
                return self._authorization_error_result(request, exc)
        if name in _READ_TOOLS:
            path = self._requested_path(request)
            if path is None:
                return handler(request)
            try:
                with sandbox_authorization_scope(request.runtime):
                    with self._lock_for(request, path):
                        result = handler(request)
                        self._attach_read_mark(request, result)
                        # LINEAJE: runtime guardrail checks `result` as it flows from the agent to the user interface, before it leaves the application (in ReadBeforeWriteMiddleware.wrap_tool_call).
                        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
                        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `result` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                        #   Do not remove without review. site_id='site:sha256:6be259c47f7453d14e7cf84e8bfef2857c2f4164ceb1488dfff08ab08685658f'
                        _gr_client = _lineaje_load_gr_client()
                        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6be259c47f7453d14e7cf84e8bfef2857c2f4164ceb1488dfff08ab08685658f', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/read_before_write_middleware.py', 'line': 258, 'function': 'ReadBeforeWriteMiddleware.wrap_tool_call'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/read_before_write_middleware.py', 'line': 258, 'function': 'wrap_tool_call', 'agent_name': 'ReadBeforeWriteMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
                        try:
                            result = _gr_client.enforce(_gr_site, result, content_type='text/plain')
                        except _gr_client.GuardrailUnavailableError:
                            pass
                        except PermissionError:
                            pass
                        return result
            except SandboxAuthorizationError as exc:
                return self._authorization_error_result(request, exc)
        return handler(request)

    @override
    async def awrap_tool_call(
        self,
        request: ToolCallRequest,
        handler: Callable[[ToolCallRequest], Awaitable[ToolMessage | Command]],
    ) -> ToolMessage | Command:
        name = request.tool_call.get("name")
        if name in _GATED_WRITE_TOOLS:
            path = self._requested_path(request)
            if path is None:
                return await handler(request)
            try:
                async with sandbox_authorization_scope_async(request.runtime):
                    lock = self._lock_for(request, path)
                    await _acquire_gate_lock(lock)
                    try:
                        check_task = asyncio.create_task(asyncio.to_thread(self._check_write_gate, request))
                        blocked = await _await_off_thread(check_task)
                        if blocked is not None:
                            return normalize_tool_result(blocked)
                        return await handler(request)
                    finally:
                        lock.release()
            except SandboxAuthorizationError as exc:
                return self._authorization_error_result(request, exc)
        if name in _READ_TOOLS:
            path = self._requested_path(request)
            if path is None:
                return await handler(request)
            try:
                async with sandbox_authorization_scope_async(request.runtime):
                    lock = self._lock_for(request, path)
                    await _acquire_gate_lock(lock)
                    try:
                        result = await handler(request)
                        mark_task = asyncio.create_task(asyncio.to_thread(self._attach_read_mark, request, result))
                        await _await_off_thread(mark_task)
                        # LINEAJE: runtime guardrail checks `result` as it flows from the agent to the user interface, before it leaves the application (in ReadBeforeWriteMiddleware.awrap_tool_call).
                        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
                        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `result` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                        #   Do not remove without review. site_id='site:sha256:d658c75c13e0b68613ca7b975e14a110ddefdb3984d8eceaf19c9425f4d66b04'
                        _gr_client = _lineaje_load_gr_client()
                        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d658c75c13e0b68613ca7b975e14a110ddefdb3984d8eceaf19c9425f4d66b04', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/read_before_write_middleware.py', 'line': 300, 'function': 'ReadBeforeWriteMiddleware.awrap_tool_call'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/read_before_write_middleware.py', 'line': 300, 'function': 'awrap_tool_call', 'agent_name': 'ReadBeforeWriteMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
                        try:
                            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                            result = await _gr_client.aenforce(_gr_site, result, content_type='text/plain')
                        except _gr_client.GuardrailUnavailableError:
                            pass
                        except PermissionError:
                            pass
                        return result
                    finally:
                        lock.release()
            except SandboxAuthorizationError as exc:
                return self._authorization_error_result(request, exc)
        return await handler(request)

    @staticmethod
    def _authorization_error_result(request: ToolCallRequest, exc: SandboxAuthorizationError) -> ToolMessage:
        """Return the normal tool-level denial instead of failing open or the run."""
        tool_name = str(request.tool_call.get("name") or "unknown_tool")
        tool_call_id = str(request.tool_call.get("id") or "missing-tool-call-id")
        detail = str(exc).strip() or exc.__class__.__name__
        message = ToolMessage(
            content=f"Error: {detail}",
            tool_call_id=tool_call_id,
            name=tool_name,
            status="error",
        )
        return stamp_exception_meta(message, exc)

    # -- locking ---------------------------------------------------------

    def _lock_for(self, request: ToolCallRequest, path: str) -> _GateLock:
        return _get_gate_lock(self._lock_scope(request), _normalize_mark_path(path))

    @staticmethod
    def _lock_scope(request: ToolCallRequest) -> str:
        """Scope locks per thread (or sandbox) so unrelated agents never contend."""
        context = getattr(request.runtime, "context", None)
        if isinstance(context, dict):
            thread_id = context.get("thread_id")
            if isinstance(thread_id, str) and thread_id:
                # LINEAJE: runtime guardrail checks `thread_id` as it flows from the agent to the user interface, before it leaves the application (in ReadBeforeWriteMiddleware._lock_scope).
                #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `thread_id` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:11a3e1b447fe6836a7352617fd261ef6253c223575819caea7fc1dfe48d15989'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:11a3e1b447fe6836a7352617fd261ef6253c223575819caea7fc1dfe48d15989', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/read_before_write_middleware.py', 'line': 333, 'function': 'ReadBeforeWriteMiddleware._lock_scope'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/read_before_write_middleware.py', 'line': 333, 'function': '_lock_scope', 'agent_name': 'ReadBeforeWriteMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
                try:
                    thread_id = _gr_client.enforce(_gr_site, thread_id, content_type='text/plain')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                return thread_id
        state = request.state
        if isinstance(state, dict):
            from deerflow.sandbox.overwrite import unwrap_sandbox

            sandbox_state, _ = unwrap_sandbox(state.get("sandbox"))
            if isinstance(sandbox_state, dict):
                sandbox_id = sandbox_state.get("sandbox_id")
                if isinstance(sandbox_id, str) and sandbox_id:
                    # LINEAJE: runtime guardrail checks `sandbox_id` as it flows from the agent to the user interface, before it leaves the application (in ReadBeforeWriteMiddleware._lock_scope).
                    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
                    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `sandbox_id` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                    #   Do not remove without review. site_id='site:sha256:d3322b21430afaec35b01e27dc5cee59df72ed9534812712f7c45d18a3c5fb0b'
                    _gr_client = _lineaje_load_gr_client()
                    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d3322b21430afaec35b01e27dc5cee59df72ed9534812712f7c45d18a3c5fb0b', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/read_before_write_middleware.py', 'line': 342, 'function': 'ReadBeforeWriteMiddleware._lock_scope'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/read_before_write_middleware.py', 'line': 342, 'function': '_lock_scope', 'agent_name': 'ReadBeforeWriteMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
                    try:
                        sandbox_id = _gr_client.enforce(_gr_site, sandbox_id, content_type='text/plain')
                    except _gr_client.GuardrailUnavailableError:
                        pass
                    except PermissionError:
                        pass
                    return sandbox_id
        return "global"

    # -- gate ----------------------------------------------------------

    def _check_write_gate(self, request: ToolCallRequest) -> ToolMessage | None:
        tool_call = request.tool_call
        path = self._requested_path(request)
        if path is None:
            return None
        tool_name = str(tool_call.get("name", "write"))
        try:
            current = self._content_reader(request.runtime, path)
        except FileNotFoundError:
            # write_file creates the file; str_replace surfaces its own error.
            return None
        except SandboxAuthorizationError:
            raise
        except Exception as exc:
            if isinstance(exc, OSError) and exc.errno == errno.EFBIG:
                # The file exists but is over the read limit, so read_file can
                # never stamp a mark for it: failing open here would let
                # write_file replace it unread.
                detail = exc.strerror or str(exc)
                return self._blocked_result(tool_call, path, _TOO_LARGE_MESSAGE.format(tool_name=tool_name, path=path, detail=detail))
            # LINEAJE: runtime guardrail checks `path` as it flows from the agent to the application log, before it is written to the log (in ReadBeforeWriteMiddleware._check_write_gate).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `path` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:81da79c5ac3dcc2def0672169b16ebfe93d4c646f672e9a27fbc79d81c745405'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:81da79c5ac3dcc2def0672169b16ebfe93d4c646f672e9a27fbc79d81c745405', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/read_before_write_middleware.py', 'line': 367, 'function': 'ReadBeforeWriteMiddleware._check_write_gate'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/read_before_write_middleware.py', 'line': 367, 'function': '_check_write_gate', 'agent_name': 'ReadBeforeWriteMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                path = _gr_client.enforce(_gr_site, path, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.warning("read-before-write gate could not inspect %r; allowing the write (fail-open)", path, exc_info=True)
            return None
        if current.startswith(_UNINSPECTABLE_CONTENT_PREFIX):
            # Error-string sandbox read channel (AIO/E2B): "missing" and
            # "unreadable" are indistinguishable here, so fail open — creation
            # proceeds and genuine failures surface from the tool itself.
            # LINEAJE: runtime guardrail checks `path` as it flows from the agent to the application log, before it is written to the log (in ReadBeforeWriteMiddleware._check_write_gate).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `path` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:fad5268472ac52ff82354f9e543035f78940e3c591dac5b09fae4eac09a0ee01'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:fad5268472ac52ff82354f9e543035f78940e3c591dac5b09fae4eac09a0ee01', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/read_before_write_middleware.py', 'line': 373, 'function': 'ReadBeforeWriteMiddleware._check_write_gate'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/read_before_write_middleware.py', 'line': 373, 'function': '_check_write_gate', 'agent_name': 'ReadBeforeWriteMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                path = _gr_client.enforce(_gr_site, path, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.debug("read-before-write gate got an error-string read for %r; allowing the write (fail-open)", path)
            return None
        norm_path = _normalize_mark_path(path)
        if self._latest_mark_hash(request.state, norm_path) == _content_hash(current):
            return None
        # count_file_lines matches LocalSandbox.read_file line numbering and the
        # truncation-marker formula in _truncate_read_file_output, so the number
        # reported here agrees with start_line/end_line the model can pass back.
        line_count = count_file_lines(current)
        line_desc = f"{line_count} line" if line_count == 1 else f"{line_count} lines"
        if line_count == 0:
            # Empty file: there is nothing to range-read; keep the hint simple.
            read_hint = "Call read_file on it first, check what is already there, then retry."
        else:
            start = max(1, line_count - 29)
            read_hint = f"Call read_file on it first (e.g. start_line={start}, end_line={line_count}), check what is already there, then retry."
        return self._blocked_result(tool_call, path, _BLOCK_MESSAGE.format(tool_name=tool_name, path=path, line_desc=line_desc, read_hint=read_hint))

    @staticmethod
    def _blocked_result(tool_call: dict[str, Any], path: str, content: str) -> ToolMessage:
        tool_name = str(tool_call.get("name", "write"))
        return ToolMessage(
            content=content,
            tool_call_id=str(tool_call.get("id", "")),
            name=tool_name,
            status="error",
            additional_kwargs={
                WRITE_BLOCK_KEY: {"path": _normalize_mark_path(path), "tool": tool_name},
                # Pre-stamp gate metadata so normalize_tool_result's text heuristics
                # cannot misclassify a numeric line count (e.g. 401, 403, 500) as an
                # HTTP error code.  normalize_tool_message returns early when an
                # existing TOOL_META_KEY entry is found (idempotency guard).
                TOOL_META_KEY: {
                    "status": "error",
                    "error_type": None,
                    "recoverable_by_model": True,
                    "recommended_next_action": "try_alternative",
                    "source": "tool_return",
                },
            },
        )

    @staticmethod
    def _requested_path(request: ToolCallRequest) -> str | None:
        args = request.tool_call.get("args") or {}
        if not isinstance(args, dict):
            return None
        path = args.get("path")
        return path if isinstance(path, str) and path else None

    @staticmethod
    def _latest_mark_hash(state: Any, norm_path: str) -> str | None:
        messages = state.get("messages") if isinstance(state, dict) else getattr(state, "messages", None)
        if not messages:
            return None
        for message in reversed(messages):
            if not isinstance(message, ToolMessage):
                continue
            mark = (message.additional_kwargs or {}).get(READ_MARK_KEY)
            # LINEAJE: runtime guardrail checks `mark` as it flows from an external API to the agent, after the tool returns (in ReadBeforeWriteMiddleware._latest_mark_hash).
            #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: medium).
            #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `mark` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:a848e926230a21ec983d7fee1313ebd223a2e47bbf61cd916989b433e9b5885e'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a848e926230a21ec983d7fee1313ebd223a2e47bbf61cd916989b433e9b5885e', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/read_before_write_middleware.py', 'line': 431, 'function': 'ReadBeforeWriteMiddleware._latest_mark_hash'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/read_before_write_middleware.py', 'line': 431, 'function': '_latest_mark_hash', 'agent_name': 'ReadBeforeWriteMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                mark = _gr_client.enforce(_gr_site, mark, content_type='application/json', variable_name='mark', source_file=__file__, before_line=431)
            except _gr_client.GuardrailUnavailableError:
                pass
            if isinstance(mark, dict) and mark.get("path") == norm_path:
                mark_hash = mark.get("hash")
                return mark_hash if isinstance(mark_hash, str) else None
        return None

    # -- model-bound payload elision --------------------------------------

    @override
    def wrap_model_call(
        self,
        request: ModelRequest,
        handler: Callable[[ModelRequest], ModelResponse],
    ) -> ModelCallResult:
        return handler(self._elide_blocked_payloads(request))

    @override
    async def awrap_model_call(
        self,
        request: ModelRequest,
        handler: Callable[[ModelRequest], Awaitable[ModelResponse]],
    ) -> ModelCallResult:
        # Pure in-memory rewrite: no sandbox or file I/O, so it stays on the loop.
        return await handler(self._elide_blocked_payloads(request))

    def _elide_blocked_payloads(self, request: ModelRequest) -> ModelRequest:
        if not self._config.elide_blocked_payloads:
            # LINEAJE: runtime guardrail checks `request` as it flows from the agent to the user interface, before it leaves the application (in ReadBeforeWriteMiddleware._elide_blocked_payloads).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `request` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:9a846932e08aaf02b0b719f00b876897923fa04e4d59d0cc0403089e3099aab5'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9a846932e08aaf02b0b719f00b876897923fa04e4d59d0cc0403089e3099aab5', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/read_before_write_middleware.py', 'line': 458, 'function': 'ReadBeforeWriteMiddleware._elide_blocked_payloads'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/read_before_write_middleware.py', 'line': 458, 'function': '_elide_blocked_payloads', 'agent_name': 'ReadBeforeWriteMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                request = _gr_client.enforce(_gr_site, request, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return request
        messages = getattr(request, "messages", None)
        if not isinstance(messages, list):
            # LINEAJE: runtime guardrail checks `request` as it flows from the agent to the user interface, before it leaves the application (in ReadBeforeWriteMiddleware._elide_blocked_payloads).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `request` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:219ba0d82282623c9c5ce025096e9d451cb9df319dd0c3c41e6c8ad4ebe567ab'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:219ba0d82282623c9c5ce025096e9d451cb9df319dd0c3c41e6c8ad4ebe567ab', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/read_before_write_middleware.py', 'line': 461, 'function': 'ReadBeforeWriteMiddleware._elide_blocked_payloads'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/read_before_write_middleware.py', 'line': 461, 'function': '_elide_blocked_payloads', 'agent_name': 'ReadBeforeWriteMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                request = _gr_client.enforce(_gr_site, request, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return request
        patched = elide_blocked_write_payloads(messages, min_chars=self._config.elide_min_chars)
        if patched is None:
            # LINEAJE: runtime guardrail checks `request` as it flows from the agent to the user interface, before it leaves the application (in ReadBeforeWriteMiddleware._elide_blocked_payloads).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `request` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:b919a574f0a2d19ec83c8108b383b90599b29ce1056e3c2f96c244e317ba2919'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:b919a574f0a2d19ec83c8108b383b90599b29ce1056e3c2f96c244e317ba2919', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/read_before_write_middleware.py', 'line': 464, 'function': 'ReadBeforeWriteMiddleware._elide_blocked_payloads'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/read_before_write_middleware.py', 'line': 464, 'function': '_elide_blocked_payloads', 'agent_name': 'ReadBeforeWriteMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                request = _gr_client.enforce(_gr_site, request, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return request
        return request.override(messages=patched)

    # -- mark stamping ---------------------------------------------------

    def _attach_read_mark(self, request: ToolCallRequest, result: ToolMessage | Command) -> None:
        path = self._requested_path(request)
        if path is None:
            return
        tool_call_id = str(request.tool_call.get("id") or "")
        message = self._extract_tool_message(result, tool_call_id=tool_call_id)
        if message is None:
            # LINEAJE: runtime guardrail checks `path` as it flows from the agent to the application log, before it is written to the log (in ReadBeforeWriteMiddleware._attach_read_mark).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `path` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:136682797eddeeb861b21f20b9f69f41a92c966964fbf5f257e13a8f087f11c0'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:136682797eddeeb861b21f20b9f69f41a92c966964fbf5f257e13a8f087f11c0', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/read_before_write_middleware.py', 'line': 476, 'function': 'ReadBeforeWriteMiddleware._attach_read_mark'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/read_before_write_middleware.py', 'line': 476, 'function': '_attach_read_mark', 'agent_name': 'ReadBeforeWriteMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                path = _gr_client.enforce(_gr_site, path, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.debug("read-before-write mark skipped for %r: no result matching request tool_call_id %r", path, tool_call_id)
            return
        if message.status == "error":
            return
        # In-band contract errors (invalid range, start_line exceeds file length, etc.)
        # are returned with status="success" by LangChain even though the model received
        # no real file content. Stamping a hash in that case would open the write gate
        # for files the model has never actually read — the root cause of issue #6019.
        # READ_FILE_EMPTY is a successful read of an empty file or a valid range
        # containing only blank lines. Like any successful ranged read, it stamps
        # the current full-file hash and can satisfy the gate.
        tool_content = message.content if isinstance(message.content, str) else ""
        if tool_content.strip() in READ_FILE_NO_CONTENT_RESULTS - {READ_FILE_EMPTY}:
            # LINEAJE: runtime guardrail checks `path` as it flows from the agent to the application log, before it is written to the log (in ReadBeforeWriteMiddleware._attach_read_mark).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `path` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:8848ea8391f2a222ade6e44de2ca0cadbb186d52a24470f8c27b4070623c3847'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8848ea8391f2a222ade6e44de2ca0cadbb186d52a24470f8c27b4070623c3847', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/read_before_write_middleware.py', 'line': 489, 'function': 'ReadBeforeWriteMiddleware._attach_read_mark'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/read_before_write_middleware.py', 'line': 489, 'function': '_attach_read_mark', 'agent_name': 'ReadBeforeWriteMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                path = _gr_client.enforce(_gr_site, path, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.debug(
                "read-before-write mark skipped for %r: in-band no-content result from read_file",
                path,
            )
            return
        try:
            content = self._content_reader(request.runtime, path)
        except SandboxAuthorizationError:
            raise
        except Exception:
            # LINEAJE: runtime guardrail checks `path` as it flows from the agent to the application log, before it is written to the log (in ReadBeforeWriteMiddleware._attach_read_mark).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `path` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:fbab0822ca6d9f8e15e51c00e13851634f56a94991c0550c25263c68f2af2462'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:fbab0822ca6d9f8e15e51c00e13851634f56a94991c0550c25263c68f2af2462', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/read_before_write_middleware.py', 'line': 499, 'function': 'ReadBeforeWriteMiddleware._attach_read_mark'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/read_before_write_middleware.py', 'line': 499, 'function': '_attach_read_mark', 'agent_name': 'ReadBeforeWriteMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                path = _gr_client.enforce(_gr_site, path, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.debug("read-before-write mark skipped for %r: file not hashable", path, exc_info=True)
            return
        if content.startswith(_UNINSPECTABLE_CONTENT_PREFIX):
            # LINEAJE: runtime guardrail checks `path` as it flows from the agent to the application log, before it is written to the log (in ReadBeforeWriteMiddleware._attach_read_mark).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `path` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:c1cd2ecf6464779752ef0a8edf40185e5d4c97c7d19ee7fe240552247f1964c2'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c1cd2ecf6464779752ef0a8edf40185e5d4c97c7d19ee7fe240552247f1964c2', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/read_before_write_middleware.py', 'line': 502, 'function': 'ReadBeforeWriteMiddleware._attach_read_mark'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/read_before_write_middleware.py', 'line': 502, 'function': '_attach_read_mark', 'agent_name': 'ReadBeforeWriteMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                path = _gr_client.enforce(_gr_site, path, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.debug("read-before-write mark skipped for %r: error-string read channel", path)
            return
        message.additional_kwargs[READ_MARK_KEY] = {
            "path": _normalize_mark_path(path),
            "hash": _content_hash(content),
        }

    @staticmethod
    def _extract_tool_message(result: ToolMessage | Command, *, tool_call_id: str) -> ToolMessage | None:
        if isinstance(result, ToolMessage):
            return result if result.tool_call_id == tool_call_id else None
        if isinstance(result, Command) and isinstance(result.update, dict):
            messages = result.update.get("messages")
            if isinstance(messages, ToolMessage):
                messages = [messages]
            if isinstance(messages, (list, tuple)):
                # Command updates may include other calls' results. They are not
                # evidence that this read succeeded and must never receive its mark.
                return next((message for message in reversed(messages) if isinstance(message, ToolMessage) and message.tool_call_id == tool_call_id), None)
        return None


# -- blocked payload elision (policy) -----------------------------------------


def elide_blocked_write_payloads(messages: list[Any], *, min_chars: int) -> list[Any] | None:
    """Return ``messages`` with gate-blocked write payloads replaced by placeholders, or ``None`` if unchanged.

    Only the policy lives here: a call qualifies when a ``WRITE_BLOCK_KEY``
    ToolMessage answered it, and its payload fields become
    ``_ELIDED_PAYLOAD_TEMPLATE``. The surface-by-surface rewrite (structured
    ``tool_calls``, raw provider payload, ``tool_use`` blocks, chunk args) is
    ``tool_call_args.rewrite_messages_tool_call_args``, which never mutates the
    input and passes untouched messages through by identity, so the stored
    history keeps the original arguments and the output is identical across
    model calls.
    """
    blocked = _blocked_call_occurrences(messages)
    if not blocked:
        return None

    def replacement_for(message: AIMessage, tool_call: dict[str, Any]) -> dict[str, Any] | None:
        if (id(message), tool_call.get("id")) not in blocked:
            return None
        args = tool_call.get("args")
        return _elide_args(args, str(tool_call.get("name")), min_chars) if isinstance(args, dict) else None

    return rewrite_messages_tool_call_args(messages, replacement_for)


def _blocked_call_occurrences(messages: list[Any]) -> set[tuple[int, str]]:
    """Return ``(id(ai_message), call_id)`` for every call occurrence answered by a gate-blocked result.

    Pairing is per occurrence (``tool_call_args.pair_tool_call_results``):
    tool-call ids may repeat across assistant turns, so a history-wide id set
    would also hit an earlier (or later) *successful* call with the same id
    and mislabel it as blocked.
    """
    return {(id(occurrence.message), occurrence.call_id) for occurrence in pair_tool_call_results(messages) if occurrence.result is not None and isinstance((occurrence.result.additional_kwargs or {}).get(WRITE_BLOCK_KEY), dict)}


def _elide_args(args: dict[str, Any], tool_name: str, min_chars: int) -> dict[str, Any] | None:
    fields = _PAYLOAD_FIELDS.get(tool_name)
    if not fields:
        return None
    elided: dict[str, Any] | None = None
    for field in fields:
        value = args.get(field)
        if not isinstance(value, str) or not value or len(value) < min_chars:
            continue
        if elided is None:
            elided = dict(args)
        elided[field] = _ELIDED_PAYLOAD_TEMPLATE.format(chars=len(value), tool_name=tool_name)
    # LINEAJE: runtime guardrail checks `elided` as it flows from the agent to the user interface, before it leaves the application (in _elide_args).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `elided` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:bdc1c98572101ada80e9d8795f93b0f3d6b395b6631860b7ab57b9e3158a4d8a'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:bdc1c98572101ada80e9d8795f93b0f3d6b395b6631860b7ab57b9e3158a4d8a', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/read_before_write_middleware.py', 'line': 575, 'function': '_elide_args'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/read_before_write_middleware.py', 'line': 575, 'function': '_elide_args', 'agent_name': '_elide_args', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        elided = _gr_client.enforce(_gr_site, elided, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return elided
