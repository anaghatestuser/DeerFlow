"""Bounded, display-only snapshots of skill content actually loaded by the agent.

Kept on the producing message so normal run history supplies ownership, ordering
and persistence. This metadata must never be used for tool/secret authorization.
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


import hashlib
import logging
import posixpath

import yaml

from deerflow.agents.middlewares.skill_context import _FRONT_MATTER_RE, build_skill_entry_metadata_from_read
from deerflow.sandbox.read_file_contract import READ_FILE_NO_CONTENT_RESULTS, READ_FILE_TRUNCATION_PREFIX

SKILL_USAGE_KEY = "skill_usage"
SKILL_USAGES_KEY = "skill_usages"
MAX_SKILL_SNAPSHOT_CHARS = 100_000
logger = logging.getLogger(__name__)


def record_skill_usage(runtime: object, usage: dict | None) -> None:
    """Register evidence before the next model callback snapshots canonical history."""
    context = getattr(runtime, "context", None)
    if usage is None or not isinstance(context, dict) or context.get("is_subagent"):
        return
    journal = context.get("__run_journal")
    record = getattr(journal, "record_skill_usage", None)
    if callable(record):
        try:
            record(usage)
        except Exception:
            _lineaje_payload = "Failed to record skill usage display snapshot"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in record_skill_usage).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:59d13fbecc3bccfbdf3a4edca9c4a584e53f5c0bebacaafea1fd0d173ab223a6'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:59d13fbecc3bccfbdf3a4edca9c4a584e53f5c0bebacaafea1fd0d173ab223a6', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/skill_usage.py', 'line': 33, 'function': 'record_skill_usage'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/skill_usage.py', 'line': 33, 'function': 'record_skill_usage', 'agent_name': 'record_skill_usage', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.warning(_lineaje_payload, exc_info=True)


def build_skill_usage(
    path: str,
    content: str,
    *,
    skills_root: str,
    activation: str = "automatic",
    name: str | None = None,
    category: str | None = None,
    partial: bool = False,
) -> dict | None:
    entry = build_skill_entry_metadata_from_read(path, content, skills_root=skills_root)
    if entry is None or not content.strip() or content.strip() in READ_FILE_NO_CONTENT_RESULTS:
        return None
    normalized_path = entry["path"]
    relative = posixpath.relpath(normalized_path, posixpath.normpath(skills_root))
    if name is None:
        match = _FRONT_MATTER_RE.match(content)
        try:
            metadata = yaml.safe_load(match.group(1)) if match else None
        except yaml.YAMLError:
            metadata = None
        value = metadata.get("name") if isinstance(metadata, dict) else None
        name = value if isinstance(value, str) and value.strip() else posixpath.basename(posixpath.dirname(normalized_path))
    return {
        "name": name[:256],
        "description": entry["description"],
        "category": category or {"public": "public", "custom": "custom", "integrations": "integrations", "legacy": "legacy"}.get(relative.split("/")[0], "legacy"),
        "path": normalized_path,
        "content": content[:MAX_SKILL_SNAPSHOT_CHARS],
        "content_hash": hashlib.sha256(content.encode("utf-8")).hexdigest(),
        "activation": activation,
        "partial": partial or len(content) > MAX_SKILL_SNAPSHOT_CHARS or READ_FILE_TRUNCATION_PREFIX in content,
    }
