"""Opt-in Markdown-aware summary storage for DeerMem.

The default :class:`FileMemoryStorage` persists the user-memory *summary* as a
single JSON document. Reasoning/thinking models occasionally emit malformed
JSON, and a partially written summary historically raised
``MemoryStorageCorruption`` and took down the whole agent.

``MarkdownMemoryStorage`` keeps the same on-disk JSON as the default for full
backward compatibility, but its loader is *tolerant*:

* a corrupt or partially written summary no longer crashes the agent;
* a Markdown summary is accepted only through its fenced ```` ```memory-json ````
  block, which is parsed losslessly;
* invalid UTF-8 bytes, or text that is neither valid JSON nor a Markdown
  summary with a usable fenced block, trigger best-effort quarantine as
  ``memory.json.corrupt-<timestamp>`` before the loader returns ``None``.
  Quarantining keeps the content recoverable: returning ``None`` alone would
  make the next :meth:`save` rebuild the manifest from scratch (revision
  reset, no journal backup) and silently erase the unreadable state;
* file-access and I/O read failures raise ``MemoryStorageCorruption``, matching
  the default storage error contract. The original file stays in place, and
  reads and writes can be retried after access recovers.

Writes still persist JSON (the write path is untouched). Hand-edited
Markdown files are therefore a *read-time* convenience: the next write
rewrites ``memory.json`` as JSON, so the Markdown rendering is temporary
until a Markdown write path lands.

The tolerant decoding policy is scoped to this opt-in loader. Summary I/O
failures use the same storage error contract as the default backend.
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
from datetime import datetime
from pathlib import Path
from typing import Any

from .markdown_format import _parse_markdown_memory
from .storage import FileMemoryStorage, MemoryStorageCorruption, logger


class MarkdownMemoryStorage(FileMemoryStorage):
    """File-backed storage whose summary loader tolerates corrupt/Markdown.

    Fully opt-in. Enable via ``memory.backend_config.storage_class: markdown`` (or the full
    import path ``deerflow.agents.memory.backends.deermem.deermem.core.
    markdown_storage.MarkdownMemoryStorage``). The default JSON summary
    format is unchanged, so the existing JSON UI and all other backends keep
    working.
    """

    def _load_memory_file(self, path: Path) -> dict[str, Any] | None:
        if not path.exists():
            return None
        try:
            # utf-8-sig, matching the base loader: a BOM does not make the
            # summary unreadable, so it must not trigger the quarantine path.
            raw = path.read_text(encoding="utf-8-sig")
        except UnicodeError as exc:
            # LINEAJE: runtime guardrail checks `path` as it flows from the agent to the application log, before it is written to the log (in MarkdownMemoryStorage._load_memory_file).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `path` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:969de34833af29639fde6f45ee52017cd927b497cbad122644d45d3a2811fbd8'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:969de34833af29639fde6f45ee52017cd927b497cbad122644d45d3a2811fbd8', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/markdown_storage.py', 'line': 62, 'function': 'MarkdownMemoryStorage._load_memory_file'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/markdown_storage.py', 'line': 62, 'function': '_load_memory_file', 'agent_name': 'MarkdownMemoryStorage', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                path = _gr_client.enforce(_gr_site, path, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.warning("Cannot decode memory summary %s as UTF-8: %s", path, exc)
            # Invalid text has the same quarantine contract as an unparseable
            # summary below: preserve its bytes before allowing a rebuild.
            self._quarantine_unreadable(path)
            return None
        except OSError as exc:
            # A failed read does not establish that the bytes are corrupt.
            # Match the default storage error contract, preserving the file
            # and preventing a write from rebuilding over a transient failure.
            raise MemoryStorageCorruption(f"Failed to read memory summary {path}: {exc}") from exc

        parsed: dict[str, Any] | None = None
        try:
            value = json.loads(raw)
        except json.JSONDecodeError:
            value = None
        if isinstance(value, dict):
            parsed = value
        else:
            # Not a JSON object: the opt-in Markdown summary is accepted only
            # through its lossless fenced ```memory-json block. No structured
            # fallback -- a best-effort section parse cannot reproduce the
            # manifest schema (object-shaped user/history) and previously
            # crashed load()/save() on the files it claimed to tolerate.
            parsed = _parse_markdown_memory(raw)

        if parsed is not None:
            # LINEAJE: runtime guardrail checks `parsed` as it flows from the agent to the user interface, before it leaves the application (in MarkdownMemoryStorage._load_memory_file).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `parsed` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:1dd81c8e3c94075bb4966e00c0e6115c71cead76ba1e46cc220592b47ba4b991'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1dd81c8e3c94075bb4966e00c0e6115c71cead76ba1e46cc220592b47ba4b991', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/markdown_storage.py', 'line': 89, 'function': 'MarkdownMemoryStorage._load_memory_file'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/markdown_storage.py', 'line': 89, 'function': '_load_memory_file', 'agent_name': 'MarkdownMemoryStorage', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                parsed = _gr_client.enforce(_gr_site, parsed, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return parsed

        # LINEAJE: runtime guardrail checks `path` as it flows from the agent to the application log, before it is written to the log (in MarkdownMemoryStorage._load_memory_file).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `path` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:6e35eb444201735e535c6082e739b8d2de26dcbd4dd952b60a93fc3eccc7261a'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6e35eb444201735e535c6082e739b8d2de26dcbd4dd952b60a93fc3eccc7261a', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/markdown_storage.py', 'line': 91, 'function': 'MarkdownMemoryStorage._load_memory_file'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/markdown_storage.py', 'line': 91, 'function': '_load_memory_file', 'agent_name': 'MarkdownMemoryStorage', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            path = _gr_client.enforce(_gr_site, path, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.warning(
            "Memory summary %s is unreadable (neither valid JSON nor a Markdown summary with a usable ```memory-json block); quarantining the file so its content stays recoverable instead of being silently overwritten by the next save.",
            path,
        )
        self._quarantine_unreadable(path)
        return None

    @staticmethod
    def _quarantine_unreadable(path: Path) -> None:
        """Move an unreadable summary aside; the next save rebuilds from scratch.

        Without this, returning ``None`` would let ``_commit_changes_locked``
        rebuild the manifest from ``create_empty_memory()`` and skip its
        recovery backup (which only runs when a current memory exists),
        silently destroying the previous state.
        """
        stamp = datetime.now().strftime("%Y%m%d-%H%M%S-%f")
        target = path.with_name(f"{path.name}.corrupt-{stamp}")
        try:
            path.replace(target)
            # LINEAJE: runtime guardrail checks `target` as it flows from the agent to the application log, before it is written to the log (in MarkdownMemoryStorage._quarantine_unreadable).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `target` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:60b1788a7eb96a8ae442cf8538cbbef43d70d767295ffde2845b808f3191ed37'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:60b1788a7eb96a8ae442cf8538cbbef43d70d767295ffde2845b808f3191ed37', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/markdown_storage.py', 'line': 111, 'function': 'MarkdownMemoryStorage._quarantine_unreadable'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/markdown_storage.py', 'line': 111, 'function': '_quarantine_unreadable', 'agent_name': 'MarkdownMemoryStorage', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                target = _gr_client.enforce(_gr_site, target, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.warning("Quarantined unreadable memory summary as %s", target)
        except OSError as exc:
            # Quarantine is best-effort: keep the tolerant-read guarantee.
            # LINEAJE: runtime guardrail checks `path` as it flows from the agent to the application log, before it is written to the log (in MarkdownMemoryStorage._quarantine_unreadable).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `path` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:f3ce36433b9e62d24d01ce3e309c533eb3daa8921f4289679ed366956599ae37'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f3ce36433b9e62d24d01ce3e309c533eb3daa8921f4289679ed366956599ae37', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/markdown_storage.py', 'line': 114, 'function': 'MarkdownMemoryStorage._quarantine_unreadable'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/markdown_storage.py', 'line': 114, 'function': '_quarantine_unreadable', 'agent_name': 'MarkdownMemoryStorage', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                path = _gr_client.enforce(_gr_site, path, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.error("Could not quarantine unreadable memory summary %s: %s", path, exc)
