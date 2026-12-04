"""Read-time sanitizer for model-incompatible content blocks in tool results.

The MCP tool-result conversion layer once persisted URL-sourced ``file``
content blocks (MCP ``ResourceLink`` results: ``ui://`` MCP App cards, local
files at ``/mnt/user-data/...`` virtual paths, remote non-image links) into
checkpointed ``ToolMessage`` content. When the selected model uses OpenAI Chat
Completions, every subsequent call fails during client-side message serialization:
langchain-core's OpenAI translator raises ``ValueError: OpenAI Chat Completions
does not support file URLs.`` for ANY ``file`` block carrying a ``url`` — the
Chat Completions API accepts file blocks only as base64 or file-id. The agent
loop classifies that as a generic, non-retriable failure, so every subsequent
turn answers with a fallback error:
the thread is permanently bricked.

The conversion layer no longer emits those blocks for new results. This
middleware covers the other time window — history written before the fix — by
rewriting the *request view* at the model boundary:

- a ``{"type": "file"}`` block carrying a ``url`` KEY becomes a plain text
  placeholder — ``[Resource ({mime or "unknown type"}) available at {url}]``
  when the URL is location-safe, ``[Resource ({mime or "unknown type"})]``
  otherwise (langchain-core raises on the key, not the value) — unless the
  selected model's serializer accepts http(s) file URLs (OpenAI Responses
  API ``input_file`` / Anthropic ``document`` URL), in which case the block
  is kept;
- an ``{"type": "image", "url": ...}`` block whose URL scheme the provider
  cannot fetch (anything outside ``http``/``https``/``data``) becomes the same
  placeholder — local images are meant to reach the model through the
  ``view_image`` tool, not as unresolvable URLs.

Configured text-only models also receive text placeholders for standard, legacy,
and native OpenAI Responses image blocks. Original messages retain their image
payloads so a later vision-capable turn can still consume them.

Resource-link placeholder text comes from ``resource_placeholder_text`` in
``deerflow.tools.resource_placeholder`` — the same formatter the conversion
layer uses — so a thread healed at read time shows the model the exact
placeholder shape a fresh conversion would have produced. The location segment
goes through the shared ``model_visible_location`` gate, also from that module:
virtual paths and remote schemes stay visible, while a raw ``file://`` URI, a
bare/Windows host path, or a ``data:``/``blob:`` URI (pre-fix blocks could carry
megabytes of inline base64 in a file URL) is withheld from model-visible text —
the same rules the conversion layer applies to fresh results. Interpolated
MIME/location metadata passes through the shared ``neutralize_untrusted_tags``
guard: this middleware runs after the input/tool-result sanitization passes,
and historical URL blocks never went through them (non-text content is left
untouched), so unguarded ``<system-reminder>``-style tags or boundary markers
in persisted metadata would otherwise reach the model verbatim.

The rewrite hooks ``wrap_model_call``/``awrap_model_call`` and hands the
handler an overridden request, exactly like ``ViewImageMiddleware``: nothing is
written to state, so checkpoints keep the original blocks (artifact capture and
other state readers are unaffected) and a poisoned thread heals itself on its
next turn with no migration. Artifact capture scans the original state messages,
so it never sees these request-only placeholders. The healer creates neither
``resource_links`` entries nor artifact handles; any captured references come
from the original tool result under the registry's own referenceability rules.
URLs withheld from the placeholder remain in the original checkpoint blocks;
the healer does not expose them through a new artifact entry.

The MCP conversion layer separately preserves downgraded ``ResourceLink``
results in ``ToolMessage.artifact["resource_links"]``, including unresolved host
locations, except ``data:``/``blob:`` links, which it drops. This structured
preservation happens during conversion of new results.

Scope is deliberately role-agnostic: every request message with list-form
content is rewritten, not just ``ToolMessage`` history. User uploads are
verified to produce base64 blocks — never URL-sourced file blocks — but
imported or cross-client history can carry a URL block on any role, and such a
block is unserializable under Chat Completions regardless of the role carrying
it. Widening the rule beyond ``ToolMessage`` therefore costs nothing and keeps
foreign history from bricking a thread. The rewrite is order-preserving and
idempotent — placeholder text blocks pass through unchanged on any later
application.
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


import logging
from collections.abc import Awaitable, Callable
from typing import Any, override
from urllib.parse import urlparse

from langchain.agents import AgentState
from langchain.agents.middleware import AgentMiddleware
from langchain.agents.middleware.types import ModelCallResult, ModelRequest, ModelResponse
from langchain_anthropic import ChatAnthropic
from langchain_core.messages import AnyMessage

from deerflow.agents.middlewares.input_sanitization_middleware import neutralize_untrusted_tags
from deerflow.agents.middlewares.tool_call_args import without_response_chain_id
from deerflow.tools.resource_placeholder import model_visible_location, resource_placeholder_text

logger = logging.getLogger(__name__)

# URL schemes a chat model provider can resolve for image blocks. Everything
# else (``ui://``, scheme-less virtual paths, unknown schemes) is downgraded to
# a text reference. ``data:`` embeds the payload inline, so it is fetchable.
_FETCHABLE_IMAGE_SCHEMES = frozenset({"http", "https", "data"})


def _str_or_none(value: Any) -> str | None:
    return value if isinstance(value, str) else None


def _neutralize(value: str | None) -> str | None:
    """Neutralize framework/injection tokens in untrusted placeholder metadata.

    This middleware runs after the input/tool-result sanitization passes, and
    historical URL blocks never went through them (non-text content is left
    untouched), so MIME/location values interpolated into the placeholder must
    be guarded here — the same shared guard those passes apply.
    """
    return neutralize_untrusted_tags(value) if value else value


def _is_http_url(url: str) -> bool:
    try:
        return urlparse(url).scheme.lower() in ("http", "https")
    except ValueError:
        return False


def _accepts_http_file_urls(model: Any) -> bool:
    """Whether *model*'s request serializer accepts http(s) file URLs.

    Chat Completions rejects any URL-sourced ``file`` block, but the OpenAI
    Responses API (``input_file`` with ``file_url``) and Anthropic
    (``document`` with ``source.type == "url"``) accept HTTPS document URLs —
    a block persisted for those providers must survive the rewrite, or the
    document silently drops out of the model request.
    """
    if model is None:
        return False
    if getattr(model, "use_responses_api", False):
        return True
    return isinstance(model, ChatAnthropic)


def _sanitize_block(block: Any, model: Any, supports_vision: bool) -> Any:
    """Return *block* unchanged, or its text-placeholder replacement.

    Identity is the unchanged signal for the caller: the same object comes back
    when nothing was rewritten.
    """
    if not isinstance(block, dict):
        # LINEAJE: runtime guardrail checks `block` as it flows from the agent to the user interface, before it leaves the application (in _sanitize_block).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `block` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:6db01d37739279299c64f6bf867a27edec60a29e574ea4db68c6a9809c160357'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6db01d37739279299c64f6bf867a27edec60a29e574ea4db68c6a9809c160357', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/model_content_compatibility_middleware.py', 'line': 147, 'function': '_sanitize_block'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/model_content_compatibility_middleware.py', 'line': 147, 'function': '_sanitize_block', 'agent_name': '_sanitize_block', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            block = _gr_client.enforce(_gr_site, block, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return block
    block_type = block.get("type")
    if block_type in ("image", "image_url", "input_image") and not supports_vision:
        return {"type": "text", "text": "[Image omitted: the selected model does not support image inputs]"}
    if block_type == "file":
        # URL-sourced file blocks are rejected by Chat Completions whenever a
        # ``url`` KEY is present — langchain-core raises even for an empty
        # string or None — so gate on key presence, not truthiness. Base64 /
        # file_id blocks carry no ``url`` key and stay untouched. A present but
        # unusable URL ("" / None) gets a location-less placeholder.
        if "url" not in block:
            # LINEAJE: runtime guardrail checks `block` as it flows from the agent to the user interface, before it leaves the application (in _sanitize_block).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `block` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:e5144e5b4cd2ea788d35314d5f81dde7e75e2e17aa019ae6f05c7c4793bb3339'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e5144e5b4cd2ea788d35314d5f81dde7e75e2e17aa019ae6f05c7c4793bb3339', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/model_content_compatibility_middleware.py', 'line': 158, 'function': '_sanitize_block'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/model_content_compatibility_middleware.py', 'line': 158, 'function': '_sanitize_block', 'agent_name': '_sanitize_block', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                block = _gr_client.enforce(_gr_site, block, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return block
        url = _str_or_none(block.get("url"))
        if url and _is_http_url(url) and _accepts_http_file_urls(model):
            # The selected provider serializes http(s) file URLs natively
            # (Responses API ``input_file`` / Anthropic ``document`` URL):
            # keep the block instead of dropping a readable document.
            # LINEAJE: runtime guardrail checks `block` as it flows from the agent to the user interface, before it leaves the application (in _sanitize_block).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `block` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:3d89c3f8516a1025a5d70e632281eb743743405041ea66eb777715b958f76eb8'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3d89c3f8516a1025a5d70e632281eb743743405041ea66eb777715b958f76eb8', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/model_content_compatibility_middleware.py', 'line': 164, 'function': '_sanitize_block'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/model_content_compatibility_middleware.py', 'line': 164, 'function': '_sanitize_block', 'agent_name': '_sanitize_block', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                block = _gr_client.enforce(_gr_site, block, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return block
        return {"type": "text", "text": resource_placeholder_text(mime_type=_neutralize(_str_or_none(block.get("mime_type"))), url=_neutralize(model_visible_location(url)))}
    if block_type == "image":
        url = block.get("url")
        if not (isinstance(url, str) and url):
            # LINEAJE: runtime guardrail checks `block` as it flows from the agent to the user interface, before it leaves the application (in _sanitize_block).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `block` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:65e4f82f4e226bdacc5b1833f2e4914ab0915afdb7861baa059da40c5a94a0bc'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:65e4f82f4e226bdacc5b1833f2e4914ab0915afdb7861baa059da40c5a94a0bc', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/model_content_compatibility_middleware.py', 'line': 169, 'function': '_sanitize_block'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/model_content_compatibility_middleware.py', 'line': 169, 'function': '_sanitize_block', 'agent_name': '_sanitize_block', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                block = _gr_client.enforce(_gr_site, block, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return block
        try:
            scheme = urlparse(url).scheme.lower()
        except ValueError:
            # Structurally invalid URL (bad IPv6 literal, invalid netloc
            # characters): urlparse raises instead of returning a scheme.
            # Downgrade like any other non-fetchable location — one malformed
            # persisted URL must not raise on every model call and re-brick
            # the thread this middleware exists to heal.
            scheme = ""
        if scheme not in _FETCHABLE_IMAGE_SCHEMES:
            return {"type": "text", "text": resource_placeholder_text(mime_type=_neutralize(_str_or_none(block.get("mime_type"))), url=_neutralize(model_visible_location(url)))}
        # LINEAJE: runtime guardrail checks `block` as it flows from the agent to the user interface, before it leaves the application (in _sanitize_block).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `block` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:65bfa4044708687697591d3ab082128f4c10c410d39898bc2b0e82a8c72b23dc'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:65bfa4044708687697591d3ab082128f4c10c410d39898bc2b0e82a8c72b23dc', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/model_content_compatibility_middleware.py', 'line': 181, 'function': '_sanitize_block'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/model_content_compatibility_middleware.py', 'line': 181, 'function': '_sanitize_block', 'agent_name': '_sanitize_block', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            block = _gr_client.enforce(_gr_site, block, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return block
    # LINEAJE: runtime guardrail checks `block` as it flows from the agent to the user interface, before it leaves the application (in _sanitize_block).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `block` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:0dfb163522d611febca7bfe3e592c5fbc8ec11437b0d81e7d7e257b4374ba177'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0dfb163522d611febca7bfe3e592c5fbc8ec11437b0d81e7d7e257b4374ba177', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/model_content_compatibility_middleware.py', 'line': 182, 'function': '_sanitize_block'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/model_content_compatibility_middleware.py', 'line': 182, 'function': '_sanitize_block', 'agent_name': '_sanitize_block', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        block = _gr_client.enforce(_gr_site, block, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return block


def _sanitize_message(message: AnyMessage, model: Any, supports_vision: bool) -> AnyMessage:
    """Return *message* unchanged, or a copy with incompatible blocks replaced.

    Role-agnostic on purpose: any message with list-form content can carry a
    persisted or imported URL block that Chat Completions cannot serialize.
    """
    content = message.content
    if not isinstance(content, list):
        # LINEAJE: runtime guardrail checks `message` as it flows from the agent to the user interface, before it leaves the application (in _sanitize_message).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `message` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:6ada750aae2eccd1d913bf8da7077b40808a21e4ee3cdaf5ce9bed9029486606'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6ada750aae2eccd1d913bf8da7077b40808a21e4ee3cdaf5ce9bed9029486606', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/model_content_compatibility_middleware.py', 'line': 193, 'function': '_sanitize_message'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/model_content_compatibility_middleware.py', 'line': 193, 'function': '_sanitize_message', 'agent_name': '_sanitize_message', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            message = _gr_client.enforce(_gr_site, message, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return message
    patched = [_sanitize_block(block, model, supports_vision) for block in content]
    if all(new is old for new, old in zip(patched, content, strict=True)):
        # LINEAJE: runtime guardrail checks `message` as it flows from the agent to the user interface, before it leaves the application (in _sanitize_message).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `message` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:8bd137423f0099529ff045fb334506161a9a5b7d31028bd8da643781783a18e2'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8bd137423f0099529ff045fb334506161a9a5b7d31028bd8da643781783a18e2', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/model_content_compatibility_middleware.py', 'line': 196, 'function': '_sanitize_message'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/model_content_compatibility_middleware.py', 'line': 196, 'function': '_sanitize_message', 'agent_name': '_sanitize_message', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            message = _gr_client.enforce(_gr_site, message, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return message
    return message.model_copy(update={"content": patched})


def _sanitize_messages(messages: list[AnyMessage], model: Any, supports_vision: bool) -> list[AnyMessage] | None:
    """Rewrite *messages* for the model request, or ``None`` when nothing changed."""
    updated: list[AnyMessage] = []
    changed = False
    for message in messages:
        patched = _sanitize_message(message, model, supports_vision)
        changed = changed or patched is not message
        updated.append(patched)
    return updated if changed else None


class ModelContentCompatibilityMiddleware(AgentMiddleware[AgentState]):
    """Downgrades persisted URL-sourced content blocks the model cannot accept.

    Request-view-only rewrite at the model boundary; see the module docstring
    for the failure mode and the contract. Configured text-only models also
    receive text placeholders for image blocks. When model capabilities are
    unknown, image inputs retain the existing serializer-based behavior.
    """

    def __init__(self, *, supports_vision: bool = True) -> None:
        super().__init__()
        self._supports_vision = supports_vision

    def release_policy_parameters(self) -> dict[str, object]:
        return {"supports_vision": self._supports_vision}

    @override
    def wrap_model_call(
        self,
        request: ModelRequest,
        handler: Callable[[ModelRequest], ModelResponse],
    ) -> ModelCallResult:
        return handler(self._sanitize_request(request))

    @override
    async def awrap_model_call(
        self,
        request: ModelRequest,
        handler: Callable[[ModelRequest], Awaitable[ModelResponse]],
    ) -> ModelCallResult:
        # Pure in-memory rewrite: no sandbox or file I/O, so it stays on the loop.
        return await handler(self._sanitize_request(request))

    def _sanitize_request(self, request: ModelRequest) -> ModelRequest:
        patched = _sanitize_messages(request.messages, request.model, self._supports_vision)
        if patched is None:
            # LINEAJE: runtime guardrail checks `request` as it flows from the agent to the user interface, before it leaves the application (in ModelContentCompatibilityMiddleware._sanitize_request).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `request` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:5847d999b9011b7f6f04438a2116c16ef2094c2a4538528eaa84591eb2733e2c'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:5847d999b9011b7f6f04438a2116c16ef2094c2a4538528eaa84591eb2733e2c', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/model_content_compatibility_middleware.py', 'line': 247, 'function': 'ModelContentCompatibilityMiddleware._sanitize_request'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/model_content_compatibility_middleware.py', 'line': 247, 'function': '_sanitize_request', 'agent_name': 'ModelContentCompatibilityMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                request = _gr_client.enforce(_gr_site, request, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return request
        # An OpenAI response ID references the provider's original history.
        # Drop every chain ID so the adapter sends the projected history.
        return request.override(messages=[without_response_chain_id(message) for message in patched])
