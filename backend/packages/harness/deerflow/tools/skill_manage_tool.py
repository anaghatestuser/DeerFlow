"""Tool for creating and evolving custom skills."""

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
import shutil
import tempfile
import threading
from collections import deque
from collections.abc import Awaitable, Callable
from concurrent.futures import Future
from pathlib import Path
from typing import Any, NoReturn
from weakref import WeakValueDictionary

from langchain.tools import tool

from deerflow.agents.lead_agent.prompt import SkillCacheResetPublishError, publish_skills_cache_reset, refresh_user_skills_system_prompt_cache_async
from deerflow.runtime.user_context import resolve_runtime_user_id
from deerflow.skills.mutation_lock import custom_skill_mutation
from deerflow.skills.package_files import is_code_file
from deerflow.skills.security_scanner import scan_skill_content
from deerflow.skills.security_static_scanner import (
    StaticFinding,
    StaticScanBlockedError,
    StaticScannerError,
    enforce_static_scan,
)
from deerflow.skills.storage import get_or_new_user_skill_storage
from deerflow.skills.storage.skill_storage import SkillStorage
from deerflow.skills.types import SKILL_MD_FILE
from deerflow.tools.sync import make_sync_tool_wrapper
from deerflow.tools.types import Runtime
from deerflow.utils.file_io import await_drained

logger = logging.getLogger(__name__)


class _SkillLock:
    """Per-(user, skill) lock shared by every event loop that runs this tool.

    The sync wrapper gives each call its own ``asyncio.run`` loop; an
    ``asyncio.Lock`` binds to one of them and strands waiters on the others
    (#5846). Each waiter here parks on its own future, woken on its own loop,
    so waiting holds no executor thread. Like ``asyncio.Lock``, release hands
    the lock straight to the oldest waiter, so a later call cannot overtake it.
    """

    def __init__(self) -> None:
        self._state = threading.Lock()
        self._locked = False
        self._waiters: deque[tuple[Future[None], asyncio.AbstractEventLoop]] = deque()

    def locked(self) -> bool:
        with self._state:
            return self._locked

    async def __aenter__(self) -> None:
        with self._state:
            if not self._locked:
                self._locked = True
                return
            waiter: Future[None] = Future()
            self._waiters.append((waiter, asyncio.get_running_loop()))
        try:
            await asyncio.wrap_future(waiter)
        except BaseException:
            # cancel() fails only once release has handed us the lock: pass it
            # on, or the callers queued behind us would wait forever.
            if not waiter.cancel():
                self._release()
            raise

    async def __aexit__(self, *_exc: object) -> None:
        self._release()

    def _release(self) -> None:
        with self._state:
            if not self._locked:
                raise RuntimeError("release unlocked skill lock")
            while self._waiters:
                waiter, loop = self._waiters.popleft()
                # Claiming the future makes a racing cancellation a no-op, so
                # the lock is either handed over here or skipped to the next.
                if not loop.is_closed() and waiter.set_running_or_notify_cancel():
                    break
            else:
                self._locked = False
                return
        # Outside the state lock: the result callback schedules the waiter's
        # wakeup on its own loop.
        waiter.set_result(None)


# Lock granularity: (user_id, skill_name) to avoid cross-user blocking.
_skill_locks: WeakValueDictionary[tuple[str, str], _SkillLock] = WeakValueDictionary()
_skill_locks_guard = threading.Lock()


def _get_lock(user_id: str, name: str) -> _SkillLock:
    key = (user_id, name)
    with _skill_locks_guard:
        lock = _skill_locks.get(key)
        if lock is None:
            lock = _SkillLock()
            _skill_locks[key] = lock
        # LINEAJE: runtime guardrail checks `lock` as it flows from the agent to the user interface, before it leaves the application (in _get_lock).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `lock` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:69e84d135a07ffd8e16a65904c922c21b03b0f79dfc93ff187bd5a8484de8028'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:69e84d135a07ffd8e16a65904c922c21b03b0f79dfc93ff187bd5a8484de8028', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/tools/skill_manage_tool.py', 'line': 109, 'function': '_get_lock'}, 'file': 'backend/packages/harness/deerflow/tools/skill_manage_tool.py', 'line': 109, 'function': '_get_lock', 'agent_name': '_get_lock', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            lock = _gr_client.enforce(_gr_site, lock, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return lock


def _get_thread_id(runtime: Runtime | None) -> str | None:
    if runtime is None:
        return None
    if runtime.context and runtime.context.get("thread_id"):
        return runtime.context.get("thread_id")
    return runtime.config.get("configurable", {}).get("thread_id")


def _history_record(*, action: str, file_path: str, prev_content: str | None, new_content: str | None, thread_id: str | None, scanner: dict[str, Any]) -> dict[str, Any]:
    return {
        "action": action,
        "author": "agent",
        "thread_id": thread_id,
        "file_path": file_path,
        "prev_content": prev_content,
        "new_content": new_content,
        "scanner": scanner,
    }


async def _scan_or_raise(content: str, *, executable: bool, location: str, static_findings: list[StaticFinding] | None = None) -> dict[str, Any]:
    # In-graph: the graph root already attached tracing (see the INVARIANT in
    # agents/lead_agent/agent.py), so the scan model must not attach it again.
    result = await scan_skill_content(content, executable=executable, location=location, static_findings=static_findings or [], attach_tracing=False)
    if result.decision == "block":
        raise ValueError(f"Security scan blocked the write: {result.reason}")
    if executable and result.decision != "allow":
        raise ValueError(f"Security scan rejected executable content: {result.reason}")
    return {"decision": result.decision, "reason": result.reason}


def _raise_static_block(error: StaticScanBlockedError) -> NoReturn:
    payload = {
        "skill_name": error.skill_name,
        "findings": error.findings,
    }
    # LINEAJE: runtime guardrail checks `payload` as it flows from the agent to an external endpoint, before it leaves the application (in _raise_static_block).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:a7239e9390b7ea30e45522d9b798e33c8af91398dcec414c03944b280790b45a'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a7239e9390b7ea30e45522d9b798e33c8af91398dcec414c03944b280790b45a', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/packages/harness/deerflow/tools/skill_manage_tool.py', 'line': 148, 'function': '_raise_static_block'}, 'file': 'backend/packages/harness/deerflow/tools/skill_manage_tool.py', 'line': 148, 'function': '_raise_static_block', 'agent_name': '_raise_static_block', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        payload = _gr_client.enforce(_gr_site, payload, content_type='application/json', variable_name='payload', source_file=__file__, before_line=148)
    except _gr_client.GuardrailUnavailableError:
        pass
    raise ValueError(f"{error} Findings: {json.dumps(payload, ensure_ascii=False)}") from error


def _raise_static_scan_failure(name: str, error: StaticScannerError) -> NoReturn:
    raise ValueError(f"Static security scan failed for skill '{name}': {error}") from error


async def _scan_static_candidate_or_raise(name: str, updates: dict[str, str], skill_storage: SkillStorage | None = None) -> list[StaticFinding]:
    def _scan_candidate() -> list[StaticFinding]:
        with tempfile.TemporaryDirectory() as tmp:
            skill_dir = Path(tmp) / name
            if skill_storage is None:
                skill_dir.mkdir(parents=True)
            else:
                from deerflow.skills.mutations.guard import managed_read

                with managed_read(skill_storage):
                    shutil.copytree(skill_storage.get_custom_skill_dir(name), skill_dir)
            for relative_path, content in updates.items():
                target = skill_dir / relative_path
                target.parent.mkdir(parents=True, exist_ok=True)
                # Match the bytes skill storage publishes, including on Windows.
                # Default text mode would rewrite LF before the scanner reads it.
                # LINEAJE: runtime guardrail checks `content` as it flows from the agent to a file, before it is written to disk (in _SkillLock._scan_candidate).
                #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `content` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:2c461e30a8ddd697aef90dbec49e3c16ea04b1ea90f31519a6bbf473d4b9edf1'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:2c461e30a8ddd697aef90dbec49e3c16ea04b1ea90f31519a6bbf473d4b9edf1', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/packages/harness/deerflow/tools/skill_manage_tool.py', 'line': 171, 'function': '_scan_static_candidate_or_raise._scan_candidate'}, 'file': 'backend/packages/harness/deerflow/tools/skill_manage_tool.py', 'line': 171, 'function': '_scan_candidate', 'agent_name': '_SkillLock', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
                try:
                    content = _gr_client.enforce(_gr_site, content, content_type='application/json', variable_name='content', source_file=__file__, before_line=171)
                except _gr_client.GuardrailUnavailableError:
                    pass
                target.write_text(content, encoding="utf-8", newline="")
            return enforce_static_scan(skill_dir, skill_name=name)

    try:
        return await _to_thread(_scan_candidate)
    except StaticScanBlockedError as e:
        _raise_static_block(e)
    except StaticScannerError as e:
        _raise_static_scan_failure(name, e)


async def _to_thread(func, /, *args, **kwargs):
    return await asyncio.to_thread(func, *args, **kwargs)


async def _locked_mutation(skill_storage: SkillStorage, mutate: Callable[[], None]) -> None:
    """Run ``mutate`` in one worker thread under the owner's custom-skill mutation lock.

    The Gateway skill routes hold the same lock around their read → write →
    history sequence, in this process and in peer Gateway processes. It is
    taken after the scans, so a slow scan does not queue the owner's other
    skill mutations. ``mutate`` re-reads whatever the scans assumed about the
    stored skill.
    """

    def _run() -> None:
        with custom_skill_mutation(skill_storage):
            mutate()

    await _to_thread(_run)


def _write_and_record(skill_storage: SkillStorage, name: str, relative_path: str, content: str, record: dict[str, Any]) -> None:
    skill_storage.write_custom_skill(name, relative_path, content)
    skill_storage.append_history(name, record)


async def _settle_skill_mutation(user_id: str, name: str, persist: Callable[[], Awaitable[object]]) -> None:
    """Apply a skill change and propagate it to every Gateway process sharing the home volume.

    The write, its history record, this process's prompt-cache refresh and the
    shared skills cache reset marker settle as one drained unit, like the
    mutation tails of the Gateway skill routes: cancelling ``asyncio.to_thread``
    abandons the await, not the worker, so a cancelled run would otherwise
    unwind with the write landed and this process and its peers still serving
    the previous skill list. The marker write is filesystem IO and runs off the
    event loop.
    """

    async def _tail() -> None:
        await persist()
        await refresh_user_skills_system_prompt_cache_async(user_id)
        try:
            await _to_thread(publish_skills_cache_reset, user_id=user_id)
        except SkillCacheResetPublishError as exc:
            # Logged here because a cancelled run never sees the raise below.
            logger.error("Custom skill %r changed, but the shared skills cache reset could not be published", name, exc_info=True)
            # The change is durable; say so, or the model reads a failed write and retries it.
            raise SkillCacheResetPublishError(f"The change to custom skill '{name}' was applied, but other Gateway processes were not notified and may keep serving the previous skill list: {exc}") from exc

    await await_drained(_tail())


async def _skill_manage_impl(
    runtime: Runtime,
    action: str,
    name: str,
    content: str | None = None,
    path: str | None = None,
    find: str | None = None,
    replace: str | None = None,
    expected_count: int | None = None,
) -> str:
    """Manage custom skills under skills/custom/.

    Args:
        action: One of create, patch, edit, delete, write_file, remove_file.
        name: Skill name in hyphen-case.
        content: New file content for create, edit, or write_file.
        path: Supporting file path for write_file or remove_file.
        find: Existing text to replace for patch.
        replace: Replacement text for patch.
        expected_count: Optional expected number of replacements for patch.
    """
    # ``create`` also refuses a name that cannot become a directory component
    # (Windows reserved device names); edits and deletes stay permissive so a
    # skill an older release created still works.
    name = SkillStorage.validate_skill_name(name, for_creation=action == "create")
    user_id = resolve_runtime_user_id(runtime)
    lock = _get_lock(user_id, name)
    thread_id = _get_thread_id(runtime)
    # The lookup resolves the app config (a config.yaml stat on every call)
    # and, on a cold cache, the project root: blocking filesystem IO.
    skill_storage = await _to_thread(get_or_new_user_skill_storage, user_id)

    async with lock:
        if action == "create":
            if await _to_thread(skill_storage.custom_skill_exists, name):
                raise ValueError(f"Custom skill '{name}' already exists.")
            if content is None:
                raise ValueError("content is required for create.")
            await _to_thread(skill_storage.validate_skill_markdown_content, name, content)
            static_findings = await _scan_static_candidate_or_raise(name, {SKILL_MD_FILE: content})
            scan = await _scan_or_raise(content, executable=False, location=f"{name}/{SKILL_MD_FILE}", static_findings=static_findings)
            # LINEAJE: runtime guardrail checks `scan` as it flows from skill to the LLM, before it is sent to the model (in _skill_manage_impl).
            #   Detected: this statement moves data from skill to the LLM with no runtime policy check (detection confidence: medium).
            #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `scan` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:ad2e712b0015482011c964a07bd847b94dd4e9b18c04aee84a062a0d2db387ea'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ad2e712b0015482011c964a07bd847b94dd4e9b18c04aee84a062a0d2db387ea', phase='pre_model', boundary={'source': 'skill_content', 'sink': 'model'}, fail_mode='ALLOW_WITH_AUDIT', source_type='skill', destination_type='llm', components={'invocation': {'file': 'backend/packages/harness/deerflow/tools/skill_manage_tool.py', 'line': 274, 'function': '_skill_manage_impl'}, 'file': 'backend/packages/harness/deerflow/tools/skill_manage_tool.py', 'line': 274, 'function': '_skill_manage_impl', 'agent_name': '_skill_manage_impl', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                    __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                    raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                scan = await _gr_client.aenforce(_gr_site, scan, content_type='application/json', variable_name='scan', source_file=__file__, before_line=274)
            except _gr_client.GuardrailUnavailableError:
                pass
            scan["static_findings"] = static_findings
            record = _history_record(action="create", file_path=SKILL_MD_FILE, prev_content=None, new_content=content, thread_id=thread_id, scanner=scan)

            def _create() -> None:
                # A route or a peer process may have created it during the scans.
                if skill_storage.custom_skill_exists(name):
                    raise ValueError(f"Custom skill '{name}' already exists.")
                _write_and_record(skill_storage, name, SKILL_MD_FILE, content, record)

            await _settle_skill_mutation(user_id, name, lambda: _locked_mutation(skill_storage, _create))
            return f"Created custom skill '{name}'."
        if action == "edit":
            await _to_thread(skill_storage.ensure_custom_skill_is_editable, name)
            if content is None:
                raise ValueError("content is required for edit.")
            await _to_thread(skill_storage.validate_skill_markdown_content, name, content)
            static_findings = await _scan_static_candidate_or_raise(name, {SKILL_MD_FILE: content})
            scan = await _scan_or_raise(content, executable=False, location=f"{name}/{SKILL_MD_FILE}", static_findings=static_findings)
            # LINEAJE: runtime guardrail checks `scan` as it flows from skill to the LLM, before it is sent to the model (in _skill_manage_impl).
            #   Detected: this statement moves data from skill to the LLM with no runtime policy check (detection confidence: medium).
            #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `scan` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:90cb8986cb5bb652c3ef7f3400fbe2da1023347d7b3c293a2842c987db87050e'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:90cb8986cb5bb652c3ef7f3400fbe2da1023347d7b3c293a2842c987db87050e', phase='pre_model', boundary={'source': 'skill_content', 'sink': 'model'}, fail_mode='ALLOW_WITH_AUDIT', source_type='skill', destination_type='llm', components={'invocation': {'file': 'backend/packages/harness/deerflow/tools/skill_manage_tool.py', 'line': 292, 'function': '_skill_manage_impl'}, 'file': 'backend/packages/harness/deerflow/tools/skill_manage_tool.py', 'line': 292, 'function': '_skill_manage_impl', 'agent_name': '_skill_manage_impl', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                    __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                    raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                scan = await _gr_client.aenforce(_gr_site, scan, content_type='application/json', variable_name='scan', source_file=__file__, before_line=292)
            except _gr_client.GuardrailUnavailableError:
                pass
            scan["static_findings"] = static_findings

            def _edit() -> None:
                # The edit replaces the whole file, so it records what it
                # actually overwrites, read under the lock.
                prev_content = skill_storage.read_custom_skill(name)
                record = _history_record(action="edit", file_path=SKILL_MD_FILE, prev_content=prev_content, new_content=content, thread_id=thread_id, scanner=scan)
                _write_and_record(skill_storage, name, SKILL_MD_FILE, content, record)

            await _settle_skill_mutation(user_id, name, lambda: _locked_mutation(skill_storage, _edit))
            return f"Updated custom skill '{name}'."

        if action == "patch":
            await _to_thread(skill_storage.ensure_custom_skill_is_editable, name)
            if find is None or replace is None:
                raise ValueError("find and replace are required for patch.")
            prev_content = await _to_thread(skill_storage.read_custom_skill, name)
            occurrences = prev_content.count(find)
            if occurrences == 0:
                raise ValueError("Patch target not found in SKILL.md.")
            if expected_count is not None and occurrences != expected_count:
                raise ValueError(f"Expected {expected_count} replacements but found {occurrences}.")
            replacement_count = expected_count if expected_count is not None else 1
            new_content = prev_content.replace(find, replace, replacement_count)
            await _to_thread(skill_storage.validate_skill_markdown_content, name, new_content)
            static_findings = await _scan_static_candidate_or_raise(name, {SKILL_MD_FILE: new_content})
            scan = await _scan_or_raise(new_content, executable=False, location=f"{name}/{SKILL_MD_FILE}", static_findings=static_findings)
            # LINEAJE: runtime guardrail checks `scan` as it flows from skill to the LLM, before it is sent to the model (in _skill_manage_impl).
            #   Detected: this statement moves data from skill to the LLM with no runtime policy check (detection confidence: medium).
            #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `scan` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:0136bb8a2c44d24f09764354a2db2ca467e5e4766e329bf444cb9bf9f3156da2'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0136bb8a2c44d24f09764354a2db2ca467e5e4766e329bf444cb9bf9f3156da2', phase='pre_model', boundary={'source': 'skill_content', 'sink': 'model'}, fail_mode='ALLOW_WITH_AUDIT', source_type='skill', destination_type='llm', components={'invocation': {'file': 'backend/packages/harness/deerflow/tools/skill_manage_tool.py', 'line': 319, 'function': '_skill_manage_impl'}, 'file': 'backend/packages/harness/deerflow/tools/skill_manage_tool.py', 'line': 319, 'function': '_skill_manage_impl', 'agent_name': '_skill_manage_impl', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                    __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                    raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                scan = await _gr_client.aenforce(_gr_site, scan, content_type='application/json', variable_name='scan', source_file=__file__, before_line=319)
            except _gr_client.GuardrailUnavailableError:
                pass
            scan["static_findings"] = static_findings
            record = _history_record(action="patch", file_path=SKILL_MD_FILE, prev_content=prev_content, new_content=new_content, thread_id=thread_id, scanner=scan)

            def _patch() -> None:
                # The patched content was derived from, and scanned as, a
                # change to prev_content. Writing it over a newer revision
                # would silently revert that revision.
                if skill_storage.read_custom_skill(name) != prev_content:
                    raise ValueError(f"SKILL.md of custom skill '{name}' changed while this patch was being checked. Nothing was written; read the skill again and retry the patch.")
                _write_and_record(skill_storage, name, SKILL_MD_FILE, new_content, record)

            await _settle_skill_mutation(user_id, name, lambda: _locked_mutation(skill_storage, _patch))
            return f"Patched custom skill '{name}' ({replacement_count} replacement(s) applied, {occurrences} match(es) found)."

        if action == "delete":
            record = _history_record(
                action="delete",
                file_path=SKILL_MD_FILE,
                prev_content=None,
                new_content=None,
                thread_id=thread_id,
                scanner={"decision": "allow", "reason": "Deletion requested."},
            )
            await _settle_skill_mutation(user_id, name, lambda: _locked_mutation(skill_storage, lambda: skill_storage.delete_custom_skill(name, history_meta=record)))
            return f"Deleted custom skill '{name}'."

        if action == "write_file":
            await _to_thread(skill_storage.ensure_custom_skill_is_editable, name)
            if path is None or content is None:
                raise ValueError("path and content are required for write_file.")
            target = await _to_thread(skill_storage.ensure_safe_support_path, name, path)
            if await _to_thread(target.is_dir):
                raise ValueError(f"Supporting file path '{path}' is a directory, not a file.")
            # Executable content is whatever the shared package-file rule classifies
            # as code: a file under the top-level ``scripts/`` directory, a code-suffix
            # file anywhere in the package, or an extensionless file that starts with
            # a shebang. Classify with that shared rule instead of re-deriving it; a
            # substring test here also caught static support files such as
            # references/scripts/overview.md and templates/my-scripts/setup.md, while
            # the ``scripts/``-member rule alone would downgrade runnable files such as
            # references/scripts/helper.py or assets/my-scripts/tool.js to static.
            executable = is_code_file(path, content[:8].encode("utf-8", "surrogatepass"))
            static_findings = await _scan_static_candidate_or_raise(name, {path: content}, skill_storage)
            scan = await _scan_or_raise(content, executable=executable, location=f"{name}/{path}", static_findings=static_findings)
            scan["static_findings"] = static_findings

            def _write_file() -> None:
                from deerflow.skills.mutations.guard import read_optional_text

                # A skill deleted during the scans must not come back as a
                # package with this one file and no SKILL.md.
                if not skill_storage.custom_skill_exists(name):
                    raise FileNotFoundError(f"Custom skill '{name}' not found.")
                prev_content = read_optional_text(skill_storage, target)
                record = _history_record(action="write_file", file_path=path, prev_content=prev_content, new_content=content, thread_id=thread_id, scanner=scan)
                _write_and_record(skill_storage, name, path, content, record)

            await _settle_skill_mutation(user_id, name, lambda: _locked_mutation(skill_storage, _write_file))
            return f"Wrote '{path}' for custom skill '{name}'."

        if action == "remove_file":
            await _to_thread(skill_storage.ensure_custom_skill_is_editable, name)
            if path is None:
                raise ValueError("path is required for remove_file.")

            def _remove_and_record() -> None:
                prev_content = skill_storage.remove_custom_skill_file(name, path)
                skill_storage.append_history(
                    name,
                    _history_record(action="remove_file", file_path=path, prev_content=prev_content, new_content=None, thread_id=thread_id, scanner={"decision": "allow", "reason": "Deletion requested."}),
                )

            await _settle_skill_mutation(user_id, name, lambda: _locked_mutation(skill_storage, _remove_and_record))
            return f"Removed '{path}' from custom skill '{name}'."

        if await _to_thread(skill_storage.public_skill_exists, name):
            # public_skill_exists covers both built-in (PUBLIC) and legacy (LEGACY)
            # skills; the UserScopedSkillStorage override distinguishes them in
            # ensure_custom_skill_is_editable with category-specific messages.
            raise ValueError(f"'{name}' is a read-only skill (built-in or legacy shared). To customise it, create your own version with the same name.")
        raise ValueError(f"Unsupported action '{action}'.")


@tool("skill_manage", parse_docstring=True)
async def skill_manage_tool(
    runtime: Runtime,
    action: str,
    name: str,
    content: str | None = None,
    path: str | None = None,
    find: str | None = None,
    replace: str | None = None,
    expected_count: int | None = None,
) -> str:
    """Manage custom skills under skills/custom/.

    Args:
        action: One of create, patch, edit, delete, write_file, remove_file.
        name: Skill name in hyphen-case.
        content: New file content for create, edit, or write_file.
        path: Supporting file path for write_file or remove_file.
        find: Existing text to replace for patch.
        replace: Replacement text for patch.
        expected_count: Optional expected number of replacements for patch.
    """
    return await _skill_manage_impl(
        runtime=runtime,
        action=action,
        name=name,
        content=content,
        path=path,
        find=find,
        replace=replace,
        expected_count=expected_count,
    )


skill_manage_tool.func = make_sync_tool_wrapper(_skill_manage_impl, "skill_manage")
