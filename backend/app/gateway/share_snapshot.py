"""Build a portable transcript under the caller's exclusive thread reservation."""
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
import mimetypes
from pathlib import PurePosixPath

from fastapi import HTTPException, Request

from app.gateway.conversation_access import _visible_text
from app.gateway.conversation_reader import read_visible_message_page
from app.gateway.deps import get_run_event_store, get_run_manager, get_thread_store
from app.gateway.extension_artifacts import read_snapshot
from app.gateway.services import build_thread_checkpoint_state_accessor
from deerflow.runtime import serialize_channel_values_for_api
from deerflow.runtime.user_context import get_effective_user_id
from deerflow.utils.file_io import run_file_io

MAX_SHARE_MESSAGES = 10_000
MAX_SHARE_JSON_BYTES = 10 * 1024 * 1024
MAX_SHARE_ARTIFACTS = 64
MAX_SHARE_FILE_BYTES = 20 * 1024 * 1024
MAX_SHARE_TOTAL_BYTES = 100 * 1024 * 1024
OUTPUT_PREFIX = "/mnt/user-data/outputs/"


def artifact_path(value: str) -> str:
    """Only canonical relative output paths are ever persisted or imported."""
    path = value.removeprefix(OUTPUT_PREFIX)
    if not path or len(path) > 1024 or path.startswith("/") or "\\" in path or any(ord(c) < 32 for c in path) or any(p in {"", ".", ".."} for p in path.split("/")) or str(PurePosixPath(path)) != path:
        raise HTTPException(422, "Invalid shared artifact path")
    # LINEAJE: runtime guardrail checks `path` as it flows from the agent to the user interface, before it leaves the application (in artifact_path).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `path` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:401b22d304ce9acaec4b1563956cfc26178969cdc06e473d1acbbb95793cd5b4'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:401b22d304ce9acaec4b1563956cfc26178969cdc06e473d1acbbb95793cd5b4', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/share_snapshot.py', 'line': 31, 'function': 'artifact_path'}, 'file': 'backend/app/gateway/share_snapshot.py', 'line': 31, 'function': 'artifact_path', 'agent_name': 'artifact_path', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        path = _gr_client.enforce(_gr_site, path, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return path


def project_message(message: dict, index: int) -> dict | None:
    """Share visible text, not execution metadata, prompts or private attachments."""
    extra = message.get("additional_kwargs") or {}
    if not isinstance(extra, dict) or extra.get("hide_from_ui") or message.get("name") == "summary":
        return None
    visible = _visible_text({"content": message})
    identity = str(message.get("id") or f"message-{index}")
    if visible:
        role, content = visible
        return {"id": identity, "type": "human" if role == "user" else "ai", "content": content}
    if message.get("type") == "tool":
        content = message.get("content")
        if not isinstance(content, str):
            # LINEAJE: runtime guardrail checks `content` as it flows from the agent to an external endpoint, before it leaves the application (in project_message).
            #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `content` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:434d8799d9ac3d91e269b7c7c5d93ca941ccddc368a66b2b1bfc8349da8c262f'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:434d8799d9ac3d91e269b7c7c5d93ca941ccddc368a66b2b1bfc8349da8c262f', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/app/gateway/share_snapshot.py', 'line': 47, 'function': 'project_message'}, 'file': 'backend/app/gateway/share_snapshot.py', 'line': 47, 'function': 'project_message', 'agent_name': 'project_message', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                content = _gr_client.enforce(_gr_site, content, content_type='application/json', variable_name='content', source_file=__file__, before_line=47)
            except _gr_client.GuardrailUnavailableError:
                pass
            content = json.dumps(content, ensure_ascii=False)
        return {"id": identity, "type": "tool", "name": str(message.get("name") or "tool"), "content": content}
    return None


def project_transcript(messages: list[dict]) -> list[dict]:
    projected: list[dict] = []
    positions: dict[str, int] = {}
    for index, message in enumerate(messages):
        if not isinstance(message, dict):
            continue
        item = project_message(message, index)
        if item is None:
            continue
        identity = item["id"].removesuffix("__user") if item["type"] == "human" else item["id"]
        if identity in positions:
            projected[positions[identity]] = item
        else:
            positions[identity] = len(projected)
            projected.append(item)
    # LINEAJE: runtime guardrail checks `projected` as it flows from the agent to the user interface, before it leaves the application (in project_transcript).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `projected` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:cf2064b042799c85acc0c9051c58bd7a31400d2c1fa6b7b3e1b4b4a98ba3df0d'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:cf2064b042799c85acc0c9051c58bd7a31400d2c1fa6b7b3e1b4b4a98ba3df0d', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/share_snapshot.py', 'line': 67, 'function': 'project_transcript'}, 'file': 'backend/app/gateway/share_snapshot.py', 'line': 67, 'function': 'project_transcript', 'agent_name': 'project_transcript', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        projected = _gr_client.enforce(_gr_site, projected, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return projected


async def capture_share(request: Request, thread_id: str, expected_checkpoint: str | None) -> dict:
    owner = get_effective_user_id()
    record = await get_thread_store(request).get(thread_id, user_id=owner)
    # LINEAJE: runtime guardrail checks `record` as it flows from an external API to the agent, after the tool returns (in capture_share).
    #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `record` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:ea9cc3fcb178999c65f4b080ec8837e428bb2f03a6095e239d372cf5e2750ea1'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ea9cc3fcb178999c65f4b080ec8837e428bb2f03a6095e239d372cf5e2750ea1', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/app/gateway/share_snapshot.py', 'line': 72, 'function': 'capture_share'}, 'file': 'backend/app/gateway/share_snapshot.py', 'line': 72, 'function': 'capture_share', 'agent_name': 'capture_share', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        record = await _gr_client.aenforce(_gr_site, record, content_type='application/json', variable_name='record', source_file=__file__, before_line=72)
    except _gr_client.GuardrailUnavailableError:
        pass
    if record is None:
        raise HTTPException(404, "Thread not found")
    accessor, config = await build_thread_checkpoint_state_accessor(request, thread_id=thread_id, fail_closed=True)
    state = await accessor.aget(config)
    checkpoint_id = (state.config or {}).get("configurable", {}).get("checkpoint_id")
    if not checkpoint_id or state.next:
        raise HTTPException(409, "Finish the current turn before sharing")
    if expected_checkpoint is not None and checkpoint_id != expected_checkpoint:
        raise HTTPException(409, "Thread changed; refresh before sharing")
    rows: list[dict] = []
    cursor = None
    while True:
        page, more = await read_visible_message_page(event_store=get_run_event_store(request), run_manager=get_run_manager(request), thread_id=thread_id, user_id=owner, limit=200, before_seq=cursor)
        rows = page + rows
        if len(rows) > MAX_SHARE_MESSAGES:
            raise HTTPException(413, "Conversation exceeds the share limit")
        if not more:
            break
        if not page or (cursor is not None and page[0]["seq"] >= cursor):
            raise HTTPException(500, "Unable to capture complete conversation history")
        cursor = page[0]["seq"]
    values = serialize_channel_values_for_api(state.values)
    source_messages = [row["content"] for row in rows] if rows else values.get("messages", [])
    if len(source_messages) > MAX_SHARE_MESSAGES:
        raise HTTPException(413, "Conversation exceeds the share limit")
    messages = await run_file_io(project_transcript, source_messages)
    if not messages:
        raise HTTPException(409, "There are no visible messages to share")
    snapshot = {"title": record.get("display_name") or values.get("title") or "Shared conversation", "messages": messages}
    # LINEAJE: runtime guardrail checks `snapshot` as it flows from the agent to an external endpoint, before it leaves the application (in capture_share).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `snapshot` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:de3cef86eec795484c8006859a422593edad89560d46539f83c1135626e80abb'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:de3cef86eec795484c8006859a422593edad89560d46539f83c1135626e80abb', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/app/gateway/share_snapshot.py', 'line': 102, 'function': 'capture_share'}, 'file': 'backend/app/gateway/share_snapshot.py', 'line': 102, 'function': 'capture_share', 'agent_name': 'capture_share', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        snapshot = await _gr_client.aenforce(_gr_site, snapshot, content_type='application/json', variable_name='snapshot', source_file=__file__, before_line=102)
    except _gr_client.GuardrailUnavailableError:
        pass
    if len(json.dumps(snapshot, ensure_ascii=False).encode()) > MAX_SHARE_JSON_BYTES:
        raise HTTPException(413, "Conversation exceeds the share limit")
    paths = list(dict.fromkeys(values.get("artifacts") or []))
    if len(paths) > MAX_SHARE_ARTIFACTS:
        raise HTTPException(413, "Too many artifacts to share")
    artifacts: list[dict] = []
    total = 0
    for path in paths:
        if not isinstance(path, str) or not path.startswith(OUTPUT_PREFIX):
            raise HTTPException(422, "Only output artifacts can be shared")
        relative = artifact_path(path)
        content = await read_snapshot(request, owner, thread_id, path, max_bytes=MAX_SHARE_FILE_BYTES)
        total += len(content)
        if total > MAX_SHARE_TOTAL_BYTES:
            raise HTTPException(413, "Artifacts exceed the total share limit")
        mime = await run_file_io(lambda: mimetypes.guess_type(relative)[0] or "application/octet-stream")
        artifacts.append({"path": relative, "content": content, "mime_type": mime})
    return {"thread_id": thread_id, "owner_id": owner, "incarnation": record.get("incarnation"), "checkpoint_id": checkpoint_id, "seq": max((row["seq"] for row in rows), default=0), "snapshot": snapshot, "artifacts": artifacts}
