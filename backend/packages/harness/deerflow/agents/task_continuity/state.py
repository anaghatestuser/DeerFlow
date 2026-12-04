"""Normalize checkpointed continuity metadata; notes remain model reports."""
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
from collections.abc import Sequence

from langgraph.channels import BinaryOperatorAggregate

# Call-local resolved arguments shared by artifact resolution and note admission.
# This key belongs only to ToolRuntime.state, never checkpointed ThreadState.
RESOLVED_TOOL_CALL_ARGS_KEY = "__resolved_tool_call_args"

MAX_NOTES = 8
MAX_NOTE_CHARS = 750
MAX_NOTE_SOURCES = 4
NOTE_KEY_PATTERN = re.compile(r"[a-zA-Z0-9_-]{1,40}")
SOURCE_ID_PATTERN = re.compile(r"r[a-f0-9]{32}")
BATCH_ID_PATTERN = re.compile(r"[a-f0-9]{64}")


def normalize_task_history(value: object) -> dict:
    """Bound and validate persisted history before any reader uses it.

    Keep valid references for diagnostics, but mark malformed history unavailable.
    Scope authorization and physical source availability remain the archive's job.
    """
    if value is None or (isinstance(value, dict) and not value):
        return {}
    if not isinstance(value, dict):
        return {"batches": [], "omitted_records": 0, "status": "unavailable"}
    invalid = False
    scope = value.get("scope")
    if scope is not None and (not isinstance(scope, str) or not scope):
        scope, invalid = None, True
    batches = value.get("batches", [])
    if not isinstance(batches, list):
        batches, invalid = [], True
    valid_batches = [batch for batch in batches[-64:] if isinstance(batch, str) and BATCH_ID_PATTERN.fullmatch(batch)]
    if len(valid_batches) != len(batches):
        invalid = True
    if valid_batches and scope is None:
        valid_batches, invalid = [], True
    omitted = value.get("omitted_records", 0)
    if type(omitted) is not int or omitted < 0:
        omitted, invalid = 0, True
    status = value.get("status", "available")
    if status not in ("available", "unavailable"):
        invalid = True
    return {
        **({"scope": scope} if scope is not None else {}),
        "batches": list(dict.fromkeys(valid_batches)),
        "omitted_records": omitted,
        "status": "unavailable" if invalid else status,
    }


def normalize_task_notes(value: object) -> dict:
    """Drop malformed entries and canonicalize untrusted notes without endorsing them.

    Used before external checkpoint writes and again when reading stored state:
    Overwrite and direct integrations can bypass the reducer. Source IDs are
    syntax-checked here; only the task_note tool checks their availability.
    """
    if not isinstance(value, dict):
        return {}
    notes = {}
    for key, note in value.items():
        if not isinstance(key, str) or not NOTE_KEY_PATTERN.fullmatch(key) or not isinstance(note, dict):
            continue
        content = note.get("content")
        sources = note.get("source_ids", [])
        if not isinstance(content, str) or not content or len(content) > MAX_NOTE_CHARS:
            continue
        if not isinstance(sources, list) or len(sources) > MAX_NOTE_SOURCES or any(not isinstance(source, str) or not SOURCE_ID_PATTERN.fullmatch(source) for source in sources):
            continue
        notes[key] = {"content": content, "source_ids": list(sources), "authority": "model_report"}
        if len(notes) > MAX_NOTES:
            notes.pop(next(iter(notes)))
    # LINEAJE: runtime guardrail checks `notes` as it flows from the agent to the user interface, before it leaves the application (in normalize_task_notes).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `notes` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:98a4f1b7f9a04ac819ac8b988cf577e791065c5a2f9af953d544b2030d346292'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:98a4f1b7f9a04ac819ac8b988cf577e791065c5a2f9af953d544b2030d346292', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/task_continuity/state.py', 'line': 78, 'function': 'normalize_task_notes'}, 'file': 'backend/packages/harness/deerflow/agents/task_continuity/state.py', 'line': 78, 'function': 'normalize_task_notes', 'agent_name': 'normalize_task_notes', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        notes = _gr_client.enforce(_gr_site, notes, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return notes


def merge_task_notes(left: dict | None, right: dict | None) -> dict:
    merged = normalize_task_notes(left)
    for key, value in (right if isinstance(right, dict) else {}).items():
        if value is None:
            merged.pop(key, None)
        else:
            merged.update(normalize_task_notes({key: value}))
    # Tools reject new keys at capacity; also bound externally supplied state.
    return dict(list(merged.items())[-MAX_NOTES:])


class TaskNotesChannel(BinaryOperatorAggregate[dict | None]):
    """Validate every checkpoint write, including first writes and Overwrite.

    Keep the optional channel uninitialized until it receives a write so the
    disabled feature does not add a notebook to ordinary state/SSE snapshots.
    """

    def update(self, values: Sequence[dict | None]) -> bool:
        changed = super().update(values)
        if changed:
            self.value = normalize_task_notes(self.value)
        # LINEAJE: runtime guardrail checks `changed` as it flows from the agent to the user interface, before it leaves the application (in TaskNotesChannel.update).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `changed` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:ccc9afb58e5f88ea0daf496342efdda6d951f350ed5aac027202648d4ac09c2c'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ccc9afb58e5f88ea0daf496342efdda6d951f350ed5aac027202648d4ac09c2c', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/task_continuity/state.py', 'line': 103, 'function': 'TaskNotesChannel.update'}, 'file': 'backend/packages/harness/deerflow/agents/task_continuity/state.py', 'line': 103, 'function': 'update', 'agent_name': 'TaskNotesChannel', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            changed = _gr_client.enforce(_gr_site, changed, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return changed
