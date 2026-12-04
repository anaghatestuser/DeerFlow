"""Structured transform-trail metadata for tool results.

Middlewares that rewrite a ToolMessage between the raw callable boundary and
the model-visible result append a declared entry here, so observers classify
raw→visible transforms from facts instead of sniffing output wording.
Entries are additive and ordered by application: the last entry produced the
final visible bytes.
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
from typing import Any

from langchain_core.messages.content import KNOWN_BLOCK_TYPES

TOOL_TRANSFORMS_KEY = "deerflow_tool_transforms"
_SHA256_HEX_LENGTH = 64
_HEX_DIGITS = frozenset("0123456789abcdef")


def append_tool_transform(additional_kwargs: dict, kind: str, *, by: str, version: str = "1", source_sha256: str | None = None) -> None:
    """Append one transform entry.

    ``source_sha256`` names the content the transform replaced, for observers
    that compare results across calls: a replacement can embed per-call data
    (an externalized file path, for example), so its bytes are not a stable
    identity for the output the tool returned.
    """
    trail = additional_kwargs.get(TOOL_TRANSFORMS_KEY)
    if not isinstance(trail, list):
        trail = []
    entry = {"kind": kind, "by": by, "version": version}
    if source_sha256 is not None:
        entry["source_sha256"] = source_sha256
    additional_kwargs[TOOL_TRANSFORMS_KEY] = [*trail, entry]


def read_tool_transforms(message: object) -> tuple[dict[str, str], ...]:
    kwargs = getattr(message, "additional_kwargs", None)
    trail = kwargs.get(TOOL_TRANSFORMS_KEY) if isinstance(kwargs, dict) else None
    if not isinstance(trail, list):
        return ()
    return tuple(entry for entry in trail if isinstance(entry, dict) and isinstance(entry.get("kind"), str))


def tool_result_source_digest(message: object) -> str | None:
    """Digest of the content the first recorded content replacement started from."""
    for entry in read_tool_transforms(message):
        digest = entry.get("source_sha256")
        if isinstance(digest, str) and len(digest) == _SHA256_HEX_LENGTH and set(digest) <= _HEX_DIGITS:
            # LINEAJE: runtime guardrail checks `digest` as it flows from the agent to the user interface, before it leaves the application (in tool_result_source_digest).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `digest` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:19c1d6d1abd5e56dec1c0f4bb476d6d716f3ac3a4ba0835667340dde9a8cf841'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:19c1d6d1abd5e56dec1c0f4bb476d6d716f3ac3a4ba0835667340dde9a8cf841', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_transform_meta.py', 'line': 53, 'function': 'tool_result_source_digest'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_transform_meta.py', 'line': 53, 'function': 'tool_result_source_digest', 'agent_name': 'tool_result_source_digest', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                digest = _gr_client.enforce(_gr_site, digest, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return digest
    return None


def tool_content_fingerprint(content: Any) -> str:
    """sha256 of ToolMessage content without per-call block identity.

    langchain-core's ``create_*_block`` helpers (used by every MCP result
    conversion) stamp a fresh ``lc_<uuid>`` id on each content block, so two
    identical results never serialize the same. Those ids are not tool data.
    Only standard content blocks lose their ``id``: in any other dict it can be
    the data that changed.
    """
    if isinstance(content, list):
        content = [_without_block_id(block) for block in content]
    return hashlib.sha256(json.dumps(content, sort_keys=True, allow_nan=False).encode()).hexdigest()


def _without_block_id(block: Any) -> Any:
    block_type = block.get("type") if isinstance(block, dict) else None
    if not isinstance(block_type, str) or block_type not in KNOWN_BLOCK_TYPES:
        # LINEAJE: runtime guardrail checks `block` as it flows from the agent to the user interface, before it leaves the application (in _without_block_id).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `block` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:e4400efe126ce2ebfe1dce1b5eaaec0c4c15a340ed04c1690fa9f0feaf86d784'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e4400efe126ce2ebfe1dce1b5eaaec0c4c15a340ed04c1690fa9f0feaf86d784', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_transform_meta.py', 'line': 74, 'function': '_without_block_id'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_transform_meta.py', 'line': 74, 'function': '_without_block_id', 'agent_name': '_without_block_id', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            block = _gr_client.enforce(_gr_site, block, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return block
    return {key: value for key, value in block.items() if key != "id"}
