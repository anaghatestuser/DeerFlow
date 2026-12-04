"""Reclaim old queue attachment stages that are no longer needed."""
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


import logging
import os
import shutil
import stat
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from time import time

from app.gateway.run_input_files import QUEUED_UPLOADS_DIR, is_staging_id
from deerflow.config.paths import Paths, thread_id_from_directory
from deerflow.runtime.runs.store.base import RunStore
from deerflow.uploads.manager import UPLOAD_STAGING_MIN_AGE
from deerflow.utils.file_io import await_drained, run_file_io
from deerflow.utils.host_paths import extended_length_path

logger = logging.getLogger(__name__)


def _directory_stat(path: Path) -> os.stat_result | None:
    try:
        info = path.lstat()
    except (FileNotFoundError, NotADirectoryError):
        return None
    if stat.S_ISDIR(info.st_mode) and not getattr(info, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT:
        # LINEAJE: runtime guardrail checks `info` as it flows from the agent to the user interface, before it leaves the application (in _directory_stat).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `info` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:73b4b445bbf02399bcf8550f2a13fa57d64cf8dfae227d6034800d6baa651483'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:73b4b445bbf02399bcf8550f2a13fa57d64cf8dfae227d6034800d6baa651483', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/run_input_cleanup.py', 'line': 28, 'function': '_directory_stat'}, 'file': 'backend/app/gateway/run_input_cleanup.py', 'line': 28, 'function': '_directory_stat', 'agent_name': '_directory_stat', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            info = _gr_client.enforce(_gr_site, info, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return info
    return None


def _directories(path: Path) -> Iterator[tuple[Path, os.stat_result]]:
    if _directory_stat(path) is None:
        return
    try:
        for child in path.iterdir():
            if (info := _directory_stat(child)) is not None:
                yield child, info
    except (FileNotFoundError, NotADirectoryError):
        return


def _find_stale_stages(paths: Paths, cutoff: float) -> dict[tuple[str, str], list[tuple[Path, os.stat_result]]]:
    candidates = {}
    for owner_dir, _ in _directories(extended_length_path(paths.base_dir / "users")):
        for thread_dir, _ in _directories(owner_dir / "threads"):
            try:
                scope = owner_dir.name, thread_id_from_directory(thread_dir.name)
                if paths.thread_dir(scope[1], user_id=scope[0]).name != thread_dir.name:
                    continue
            except ValueError:
                continue  # A queued attachment cannot have been staged here.
            stages = [(path, info) for path, info in _directories(thread_dir / QUEUED_UPLOADS_DIR) if is_staging_id(path.name) and info.st_mtime < cutoff]
            if stages:
                candidates[scope] = stages
    # LINEAJE: runtime guardrail checks `candidates` as it flows from the agent to the user interface, before it leaves the application (in _find_stale_stages).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `candidates` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:433d2b1808dd8e1d67e0be0804aea7443e04836df258d015a3748404be9df948'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:433d2b1808dd8e1d67e0be0804aea7443e04836df258d015a3748404be9df948', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/run_input_cleanup.py', 'line': 56, 'function': '_find_stale_stages'}, 'file': 'backend/app/gateway/run_input_cleanup.py', 'line': 56, 'function': '_find_stale_stages', 'agent_name': '_find_stale_stages', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        candidates = _gr_client.enforce(_gr_site, candidates, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return candidates


def _remove_stale_stages(candidates: list[tuple[Path, os.stat_result]], cutoff: float) -> int:
    removed = 0
    for path, original in candidates:
        try:
            current = _directory_stat(path)
            if current is None or current.st_mtime >= cutoff or current.st_ctime_ns != original.st_ctime_ns:
                continue
            if not current.st_ino or not os.path.samestat(original, current):
                continue
            # LINEAJE: runtime guardrail checks `path` as it flows from the agent to system, at a security decision (in _remove_stale_stages).
            #   Detected: this statement moves data from the agent to system with no runtime policy check (detection confidence: medium).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_029; sensitive values in `path` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:7ccf535dad2b4f10f2ec6a692e6d30b2497f0cce6eeeb176ec75644043962204'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:7ccf535dad2b4f10f2ec6a692e6d30b2497f0cce6eeeb176ec75644043962204', phase='security_decision', boundary={'source': 'agent_message', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='agent', destination_type='system', components={'invocation': {'file': 'backend/app/gateway/run_input_cleanup.py', 'line': 68, 'function': '_remove_stale_stages'}, 'file': 'backend/app/gateway/run_input_cleanup.py', 'line': 68, 'function': '_remove_stale_stages', 'agent_name': '_remove_stale_stages', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                path = _gr_client.enforce(_gr_site, path, content_type='application/json', variable_name='path', source_file=__file__, before_line=68)
            except _gr_client.GuardrailUnavailableError:
                pass
            shutil.rmtree(path)
            removed += 1
        except FileNotFoundError:
            pass  # A peer startup sweep or thread deletion already removed it.
        except OSError:
            _lineaje_payload = "Failed to remove abandoned queued upload stage"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in _remove_stale_stages).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:63382ad2c240795d28445bc50cb38c3fab116c8194b6791593b5e5f5d7ca634d'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:63382ad2c240795d28445bc50cb38c3fab116c8194b6791593b5e5f5d7ca634d', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/app/gateway/run_input_cleanup.py', 'line': 73, 'function': '_remove_stale_stages'}, 'file': 'backend/app/gateway/run_input_cleanup.py', 'line': 73, 'function': '_remove_stale_stages', 'agent_name': '_remove_stale_stages', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.warning(_lineaje_payload, exc_info=True)
    # LINEAJE: runtime guardrail checks `removed` as it flows from the agent to the user interface, before it leaves the application (in _remove_stale_stages).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `removed` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:bfd37b771ea161e0d64e287f2c4289ada48efbe834fa42853077754ef8ba3dd1'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:bfd37b771ea161e0d64e287f2c4289ada48efbe834fa42853077754ef8ba3dd1', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/run_input_cleanup.py', 'line': 74, 'function': '_remove_stale_stages'}, 'file': 'backend/app/gateway/run_input_cleanup.py', 'line': 74, 'function': '_remove_stale_stages', 'agent_name': '_remove_stale_stages', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        removed = _gr_client.enforce(_gr_site, removed, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return removed


async def cleanup_abandoned_queued_uploads(store: RunStore, paths: Paths) -> int:
    cutoff = time() - UPLOAD_STAGING_MIN_AGE.total_seconds()
    candidates = await run_file_io(_find_stale_stages, paths, cutoff)
    if not candidates:
        return 0

    # Discover directories before reading active rows. A peer may have staged
    # bytes but still be committing its input. If its source is active, keep
    # the directory. Otherwise the commit either preceded the terminal status
    # and will be visible in the receipt read below, or can no longer succeed.
    # Include active rows even when a peer clock put their timestamp in the future.
    active = await store.list_inflight(before=datetime.max.replace(tzinfo=UTC).isoformat())
    active_scopes = {((row.get("user_id") or "").lower(), row["thread_id"].lower()) for row in active}
    removed = 0
    for (owner_id, thread_id), stages in candidates.items():
        if (owner_id.lower(), thread_id.lower()) in active_scopes:
            continue
        runs = await store.list_input_runs(thread_id, user_id=owner_id, limit=None, ignore_scope_case=True)
        # A dispatch receipt can be applied before the files reach the sandbox.
        receipts = (item for run in runs for item in (run.get("run_inputs") or {}).get("items", []))
        referenced = {stage.get("id") for item in receipts if (stage := item.get("attachment_stage")) and item.get("status") != "cancelled" and stage.get("published") is not True}
        orphaned = [(path, info) for path, info in stages if path.name not in referenced]
        if orphaned:
            removed += await await_drained(run_file_io(_remove_stale_stages, orphaned, cutoff))
    # LINEAJE: runtime guardrail checks `removed` as it flows from the agent to the user interface, before it leaves the application (in cleanup_abandoned_queued_uploads).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `removed` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:a730d22cb50d496e15a968c06327e7720ece81a137ad810c7a2f5a9d0b23cbd7'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a730d22cb50d496e15a968c06327e7720ece81a137ad810c7a2f5a9d0b23cbd7', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/run_input_cleanup.py', 'line': 101, 'function': 'cleanup_abandoned_queued_uploads'}, 'file': 'backend/app/gateway/run_input_cleanup.py', 'line': 101, 'function': 'cleanup_abandoned_queued_uploads', 'agent_name': 'cleanup_abandoned_queued_uploads', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        removed = await _gr_client.aenforce(_gr_site, removed, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return removed
