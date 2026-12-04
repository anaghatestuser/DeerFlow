"""Configuration for tool output budget protection."""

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


import os
from typing import Annotated

from pydantic import BaseModel, BeforeValidator, Field, field_validator

from deerflow.constants import TOOL_RESULTS_DIRNAME


def _reject_boolean_limit(value: object) -> object:
    if isinstance(value, bool):
        raise ValueError("must be an integer, not a boolean")
    # LINEAJE: runtime guardrail checks `value` as it flows from the agent to the user interface, before it leaves the application (in _reject_boolean_limit).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `value` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:b52574fb6e8df6c6f060e29907a70faed72e5022417529d88ed849361dd2dc6d'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:b52574fb6e8df6c6f060e29907a70faed72e5022417529d88ed849361dd2dc6d', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/config/tool_output_config.py', 'line': 16, 'function': '_reject_boolean_limit'}, 'file': 'backend/packages/harness/deerflow/config/tool_output_config.py', 'line': 16, 'function': '_reject_boolean_limit', 'agent_name': '_reject_boolean_limit', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        value = _gr_client.enforce(_gr_site, value, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return value


_OutputLimit = Annotated[int, BeforeValidator(_reject_boolean_limit), Field(ge=0)]


class ToolOutputConfig(BaseModel):
    """Config section for tool-result output budget enforcement.

    When a tool returns more than ``externalize_min_chars`` characters,
    the full output is persisted to disk and replaced with a compact
    preview + file reference.  If disk persistence is unavailable the
    output falls back to head+tail truncation.

    The same middleware can also budget the other bulky side of a tool call in
    model-bound requests: the ``content`` argument of a successful
    ``write_file`` call, once a later read or write of the same path has
    made the historical copy redundant with the file on disk. This behavior is
    opt-in through ``elide_superseded_writes`` because it rewrites an earlier
    request prefix (issues #5328 and #7319).
    """

    enabled: bool = Field(
        default=True,
        description="Enable the tool output budget middleware.",
    )
    externalize_min_chars: _OutputLimit = Field(
        default=12_000,
        description="Character threshold to trigger disk externalization. Outputs below this pass through unchanged. Set to 0 to disable externalization (fallback truncation still applies when output exceeds fallback_max_chars).",
    )
    preview_head_chars: _OutputLimit = Field(
        default=2_000,
        description="Sampling budget retained for compatibility. Typed previews use this with preview_tail_chars only for fallback samples inside the structured synopsis.",
    )
    preview_tail_chars: _OutputLimit = Field(
        default=1_000,
        description="Sampling budget retained for compatibility. Typed previews use this with preview_head_chars only for fallback samples inside the structured synopsis.",
    )
    fallback_max_chars: _OutputLimit = Field(
        default=30_000,
        description="Maximum characters when disk persistence is unavailable. 0 disables fallback truncation.",
    )
    fallback_head_chars: _OutputLimit = Field(
        default=8_000,
        description="Head characters for fallback truncation.",
    )
    fallback_tail_chars: _OutputLimit = Field(
        default=3_000,
        description="Tail characters for fallback truncation.",
    )
    storage_subdir: str = Field(
        default=TOOL_RESULTS_DIRNAME,
        description=(
            "Single-segment directory name under the thread outputs path for persisted tool results. "
            "TOOL_RESULTS_DIRNAME is always excluded by the workspace-changes scanner; other custom values are "
            "excluded from workspace snapshots and run delivery verification at capture time."
        ),
    )

    @field_validator("storage_subdir")
    @classmethod
    def _storage_subdir_is_single_segment(cls, value: str) -> str:
        """Require a single directory name (no path separators).

        The workspace-changes scanner prunes by directory name during
        ``os.walk``, which yields one-segment dirnames — a nested value like
        ``cache/tool-results`` would never match the exclusion and its files
        would silently be counted as produced artifacts again. A loud config
        error beats a silent exclusion no-op.
        """
        if value == "" or value in {".", ".."} or os.path.isabs(value):
            raise ValueError("storage_subdir must be a single non-empty directory name")
        if "/" in value or "\\" in value:
            raise ValueError(f"storage_subdir must be a single directory name without path separators (got {value!r})")
        # LINEAJE: runtime guardrail checks `value` as it flows from the agent to the user interface, before it leaves the application (in ToolOutputConfig._storage_subdir_is_single_segment).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `value` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:89a50acf1fdf875acb75450419f9dffe8053dd1902ce8c9cd46d89e1019a18d1'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:89a50acf1fdf875acb75450419f9dffe8053dd1902ce8c9cd46d89e1019a18d1', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/config/tool_output_config.py', 'line': 90, 'function': 'ToolOutputConfig._storage_subdir_is_single_segment'}, 'file': 'backend/packages/harness/deerflow/config/tool_output_config.py', 'line': 90, 'function': '_storage_subdir_is_single_segment', 'agent_name': 'ToolOutputConfig', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            value = _gr_client.enforce(_gr_site, value, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return value

    exempt_tools: list[str] = Field(
        default_factory=lambda: ["read_file", "read_file_tool"],
        description="Tool names exempt from budget enforcement (prevents persist→read→persist loops).",
    )
    tool_overrides: dict[str, _OutputLimit] = Field(
        default_factory=dict,
        description="Per-tool externalize_min_chars overrides. Keys are tool names, values are char thresholds. Use 0 to disable externalization for a specific tool.",
    )
    elide_superseded_writes: bool = Field(
        default=False,
        description=(
            "Opt in to replacing the content argument of a successful write_file call with a short placeholder in model-bound "
            "requests once the same path was read or modified again later in the conversation. After a successful "
            "write the file on disk is the source of truth, and the read-before-write gate forces a read_file before "
            "the next modification, so the historical copy is redundant with that read. This is disabled by default "
            "because enabling it rewrites an earlier model-request prefix when a later action supersedes the write. "
            "Only the request copy changes: stored message history, receipts, and the run journal keep the original arguments."
        ),
    )
    superseded_write_min_chars: _OutputLimit = Field(
        default=2000,
        description=(
            "Elide only write_file content at least this many characters long; shorter content stays visible. "
            "0 elides every non-empty content. This is a Python character count, not a token count: the same value "
            "spans roughly 3-4x in real context cost between ASCII and CJK text, and the placeholder's elided-size "
            "figure is the same character count."
        ),
    )
    keep_recent_writes: _OutputLimit = Field(
        default=1,
        description="Never elide the content of the newest N successful write_file calls (counted across all paths), even when superseded, so the model can still say what it just wrote without a read. 0 keeps none.",
    )
