"""Server-owned ownership records for converted upload Markdown files.

Records live beside ``user-data``, outside the sandbox mount. A matching
basename in the writable uploads directory is never evidence of ownership.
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
import logging
import os
import tempfile
from contextlib import suppress
from pathlib import Path

from deerflow.utils.atomic_write import cleanup_failed_atomic_write

logger = logging.getLogger(__name__)


def _records_dir(uploads_dir: Path) -> Path:
    # Production layout is <thread>/user-data/uploads. Tests and embedded
    # callers may use a flat <thread>/uploads layout.
    thread_dir = uploads_dir.parent.parent if uploads_dir.parent.name == "user-data" else uploads_dir.parent
    return thread_dir / "upload-companions"


def _record_path(uploads_dir: Path, filename: str) -> Path:
    digest = hashlib.sha256(filename.encode("utf-8")).hexdigest()
    return _records_dir(uploads_dir) / f"{digest}.json"


def register_companion(original: Path, markdown: Path) -> None:
    """Atomically associate a successfully converted file with its source."""
    if original.parent != markdown.parent or original.suffix.lower() == ".md" or markdown.suffix.lower() != ".md":
        raise ValueError("Companion and source must be in the same uploads directory")
    records_dir = _records_dir(original.parent)
    records_dir.mkdir(parents=True, exist_ok=True)
    record = _record_path(original.parent, original.name)
    source_stat = original.stat(follow_symlinks=False)
    markdown_stat = markdown.stat(follow_symlinks=False)
    fd, staged = tempfile.mkstemp(prefix=".companion-", dir=records_dir)
    staged_path = Path(staged)
    try:
        output = os.fdopen(fd, "w", encoding="utf-8")
        fd = None  # The file object now owns the descriptor.
        with output:
            # LINEAJE: runtime guardrail checks `output` as it flows from the agent to a file, before it is written to disk (in register_companion).
            #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `output` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:59bfbbbdce4626840e22d78656bb3c9a26612ce1958f9851130aa44777fbd32f'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:59bfbbbdce4626840e22d78656bb3c9a26612ce1958f9851130aa44777fbd32f', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/packages/harness/deerflow/uploads/companions.py', 'line': 49, 'function': 'register_companion'}, 'file': 'backend/packages/harness/deerflow/uploads/companions.py', 'line': 49, 'function': 'register_companion', 'agent_name': 'register_companion', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                output = _gr_client.enforce(_gr_site, output, content_type='application/json', variable_name='output', source_file=__file__, before_line=49)
            except _gr_client.GuardrailUnavailableError:
                pass
            json.dump(
                {
                    "original": original.name,
                    "markdown": markdown.name,
                    "source_identity": [source_stat.st_dev, source_stat.st_ino, source_stat.st_size, source_stat.st_mtime_ns, source_stat.st_ctime_ns],
                    "markdown_identity": [markdown_stat.st_dev, markdown_stat.st_ino, markdown_stat.st_size, markdown_stat.st_mtime_ns, markdown_stat.st_ctime_ns],
                },
                output,
            )
        os.replace(staged_path, record)
    except BaseException:
        cleanup_failed_atomic_write(staged_path, fd)
        raise


def _warn_record_removal_failed(target: Path, *, exc_info: bool) -> None:
    """Report a record we could not remove without adding a new failure.

    Diagnostics are best-effort, exactly like ``cleanup_failed_atomic_write``:
    a logging handler that raises must not become the caller's error.
    """
    with suppress(Exception):
        # LINEAJE: runtime guardrail checks `target` as it flows from the agent to the application log, before it is written to the log (in _warn_record_removal_failed).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `target` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:70325620108abb4b03419bf122b2af1ef18c749ca10f561c7ac1ccb98eede042'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:70325620108abb4b03419bf122b2af1ef18c749ca10f561c7ac1ccb98eede042', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/uploads/companions.py', 'line': 71, 'function': '_warn_record_removal_failed'}, 'file': 'backend/packages/harness/deerflow/uploads/companions.py', 'line': 71, 'function': '_warn_record_removal_failed', 'agent_name': '_warn_record_removal_failed', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            target = _gr_client.enforce(_gr_site, target, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.warning("Failed to remove upload companion record for %s", target, exc_info=exc_info)


def unregister_companion(original: Path) -> None:
    """Forget the ownership record for ``original``, best-effort.

    Callers run this on paths whose real outcome is already decided: an upload
    that has just been published, or a rejected request being cleaned up. A
    record that cannot be removed (a Windows handle still open, a read-only
    mount) must not turn that outcome into an error. Dropping the removal is
    safe rather than merely convenient: ``resolve_companion`` validates the
    recorded source identity, so a leftover record fails validation instead of
    resolving to the wrong companion.
    """
    try:
        _record_path(original.parent, original.name).unlink(missing_ok=True)
    except OSError:
        _warn_record_removal_failed(original, exc_info=True)


def invalidate_overwritten_upload(path: Path) -> None:
    """Forget any relationship involving a file independently re-uploaded in place."""
    unregister_companion(path)
    if path.suffix.lower() != ".md":
        return
    records_dir = _records_dir(path.parent)
    if not records_dir.is_dir():
        return
    for record in records_dir.glob("*.json"):
        try:
            if record.is_symlink():
                continue
            if json.loads(record.read_text(encoding="utf-8")).get("markdown") == path.name:
                try:
                    record.unlink(missing_ok=True)
                except OSError:
                    # The upload already succeeded; report the orphan instead of
                    # replacing that outcome, as ``unregister_companion`` does.
                    _warn_record_removal_failed(record, exc_info=True)
        except (OSError, ValueError, AttributeError):
            continue


def resolve_companion(original: Path) -> Path | None:
    """Return only the Markdown named by a valid server-owned record."""
    if original.suffix.lower() == ".md" or not original.is_file() or original.is_symlink():
        return None
    try:
        record = _record_path(original.parent, original.name)
        if record.is_symlink():
            return None
        data = json.loads(record.read_text(encoding="utf-8"))
        name = data["markdown"]
        if data["original"] != original.name or not isinstance(name, str) or Path(name).name != name or Path(name).suffix.lower() != ".md":
            return None
        source_stat = original.stat(follow_symlinks=False)
        # Legacy three-field records cannot establish whether an equal-size
        # source edit happened. Reject them rather than backfilling timestamps.
        if data.get("source_identity") != [source_stat.st_dev, source_stat.st_ino, source_stat.st_size, source_stat.st_mtime_ns, source_stat.st_ctime_ns]:
            source_identity = data.get("source_identity")
            if isinstance(source_identity, list) and len(source_identity) == 3:
                _lineaje_payload = "Rejected upload companion for %r: legacy source identity lacks version timestamps"
                # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in resolve_companion).
                #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:d3808bc8fb6109d939d56152101a0f58e3cad19e06850af8abd3cc14556efa4b'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d3808bc8fb6109d939d56152101a0f58e3cad19e06850af8abd3cc14556efa4b', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/uploads/companions.py', 'line': 132, 'function': 'resolve_companion'}, 'file': 'backend/packages/harness/deerflow/uploads/companions.py', 'line': 132, 'function': 'resolve_companion', 'agent_name': 'resolve_companion', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
                try:
                    _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                logger.debug(_lineaje_payload, original.name)
            else:
                _lineaje_payload = "Rejected upload companion for %r: source identity or version timestamps do not match"
                # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in resolve_companion).
                #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:9a54d0e20594134578b05fad1a4a301ddc3ad15ee67f31e34d1f2b08a48e077f'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9a54d0e20594134578b05fad1a4a301ddc3ad15ee67f31e34d1f2b08a48e077f', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/uploads/companions.py', 'line': 134, 'function': 'resolve_companion'}, 'file': 'backend/packages/harness/deerflow/uploads/companions.py', 'line': 134, 'function': 'resolve_companion', 'agent_name': 'resolve_companion', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
                try:
                    _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                logger.debug(_lineaje_payload, original.name)
            return None
        markdown = original.parent / name
        if not markdown.is_file() or markdown.is_symlink():
            return None
        markdown_stat = markdown.stat(follow_symlinks=False)
        if data.get("markdown_identity") != [markdown_stat.st_dev, markdown_stat.st_ino, markdown_stat.st_size, markdown_stat.st_mtime_ns, markdown_stat.st_ctime_ns]:
            markdown_identity = data.get("markdown_identity")
            if isinstance(markdown_identity, list) and len(markdown_identity) == 4:
                _lineaje_payload = "Rejected upload companion for %r: legacy Markdown identity lacks modification timestamp; re-register companion"
                # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in resolve_companion).
                #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:3e2a380eafb27a455c18965b2720cf8025c34605eac04243cd1d075a9d13bc64'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3e2a380eafb27a455c18965b2720cf8025c34605eac04243cd1d075a9d13bc64', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/uploads/companions.py', 'line': 143, 'function': 'resolve_companion'}, 'file': 'backend/packages/harness/deerflow/uploads/companions.py', 'line': 143, 'function': 'resolve_companion', 'agent_name': 'resolve_companion', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
                try:
                    _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                logger.debug(_lineaje_payload, original.name)
            else:
                _lineaje_payload = "Rejected upload companion for %r: Markdown identity or version timestamp does not match"
                # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in resolve_companion).
                #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:1e42bd163d41ff662cd7375bb1697ea64fc28a3a71a7d1ac7a60dd3410554c8e'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1e42bd163d41ff662cd7375bb1697ea64fc28a3a71a7d1ac7a60dd3410554c8e', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/uploads/companions.py', 'line': 145, 'function': 'resolve_companion'}, 'file': 'backend/packages/harness/deerflow/uploads/companions.py', 'line': 145, 'function': 'resolve_companion', 'agent_name': 'resolve_companion', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
                try:
                    _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                logger.debug(_lineaje_payload, original.name)
            return None
        # LINEAJE: runtime guardrail checks `markdown` as it flows from the agent to the user interface, before it leaves the application (in resolve_companion).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `markdown` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:87ac7ec2840e3c0ce33638b7ff7081eff94d64da82f9cd5813c4c67745e1b9e6'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:87ac7ec2840e3c0ce33638b7ff7081eff94d64da82f9cd5813c4c67745e1b9e6', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/uploads/companions.py', 'line': 147, 'function': 'resolve_companion'}, 'file': 'backend/packages/harness/deerflow/uploads/companions.py', 'line': 147, 'function': 'resolve_companion', 'agent_name': 'resolve_companion', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            markdown = _gr_client.enforce(_gr_site, markdown, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return markdown
    except (OSError, ValueError, KeyError, TypeError):
        return None


def companion_names(uploads_dir: Path) -> set[str]:
    """Names of present, explicitly owned derived Markdown files."""
    return {markdown.name for original in uploads_dir.iterdir() if original.is_file() and (markdown := resolve_companion(original)) is not None}
