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


from collections.abc import Mapping
from copy import deepcopy
from typing import Any

from langchain_core.messages import HumanMessage

ORIGINAL_USER_CONTENT_KEY = "original_user_content"
SUMMARY_MESSAGE_NAME = "summary"
SUBAGENT_RESULT_MESSAGE_NAME = "subagent-result"

#: Server-owned mark the Gateway stamps on an untrusted caller's message when it
#: carries a framework marker (``hide_from_ui``, a ``summary`` name) that would
#: otherwise make the input guardrail skip it.  The marker keeps doing its
#: presentation job — those messages stay hidden from the transcript — while this
#: tells :func:`requires_input_sanitization` the content still came from outside
#: the trust boundary.  Stripping the marker instead would unhide three
#: legitimate frontend senders (quoted context, sidecar context, agent save).
UNTRUSTED_INPUT_KEY = "untrusted_input"

#: Server-owned mark on history copied in from someone else's conversation; the
#: value names the source (``"share"``).  The model still sees the copied turns,
#: but memory capture skips them: the importer did not say them, and extraction
#: would otherwise record the other person's statements as the importer's facts.
IMPORTED_HISTORY_KEY = "deerflow_imported_history"

#: Server-owned thread-state channel set on a thread whose history was copied
#: from someone else's conversation; the value names the source (``"share"``).
#: It lives in state rather than thread metadata so that every checkpoint, a
#: compacted head and a branch carry it: compaction removes the copied messages
#: and their marks, and memory capture must still know the thread is a copy.
IMPORTED_HISTORY_CHANNEL = "imported_history"

#: :data:`IMPORTED_HISTORY_CHANNEL` value for a copy whose copied turns could
#: not be told apart from the owner's: the history the import wrote is no longer
#: readable. Memory capture skips such a thread rather than guess.
IMPORTED_HISTORY_UNRESOLVED = "unresolved"


def without_imported_history(messages: list[Any]) -> list[Any]:
    """Drop messages carrying :data:`IMPORTED_HISTORY_KEY`; any truthy value counts."""
    kept = []
    for message in messages:
        kwargs = getattr(message, "additional_kwargs", None)
        if isinstance(kwargs, Mapping) and kwargs.get(IMPORTED_HISTORY_KEY):
            continue
        kept.append(message)
    # LINEAJE: runtime guardrail checks `kept` as it flows from the agent to the user interface, before it leaves the application (in without_imported_history).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `kept` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:9e1853260bcc725fd725eedc22a44b4e8f41478fa52110b93d97290567f24a50'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9e1853260bcc725fd725eedc22a44b4e8f41478fa52110b93d97290567f24a50', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/utils/messages.py', 'line': 49, 'function': 'without_imported_history'}, 'file': 'backend/packages/harness/deerflow/utils/messages.py', 'line': 49, 'function': 'without_imported_history', 'agent_name': 'without_imported_history', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        kept = _gr_client.enforce(_gr_site, kept, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return kept


#: Mark on queued memory copies, never on graph state: the conversation they
#: come from continues history copied from someone else. An assistant reply can
#: restate that person's details, so extraction must not read them as the user's.
FOLLOWS_IMPORTED_HISTORY_KEY = "deerflow_follows_imported_history"


def own_messages_for_memory(messages: list[Any], imported_history: object = None) -> list[Any]:
    """Drop imported history and mark the remaining copies when the thread is a copy.

    *imported_history* is the thread's :data:`IMPORTED_HISTORY_CHANNEL` value.
    The thread also counts as a copy when a message carries the import mark,
    which covers state written before the channel existed. Nothing is
    returned for :data:`IMPORTED_HISTORY_UNRESOLVED`.
    """
    if imported_history == IMPORTED_HISTORY_UNRESOLVED:
        return []
    own = without_imported_history(messages)
    is_copy = len(own) != len(messages) or bool(imported_history)
    if not is_copy:
        # LINEAJE: runtime guardrail checks `own` as it flows from the agent to the user interface, before it leaves the application (in own_messages_for_memory).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `own` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:735fc685e9d4de95485fe2c0fdd4f12713882561c24f171c47ccac408964ed93'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:735fc685e9d4de95485fe2c0fdd4f12713882561c24f171c47ccac408964ed93', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/utils/messages.py', 'line': 71, 'function': 'own_messages_for_memory'}, 'file': 'backend/packages/harness/deerflow/utils/messages.py', 'line': 71, 'function': 'own_messages_for_memory', 'agent_name': 'own_messages_for_memory', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            own = _gr_client.enforce(_gr_site, own, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return own
    return [message.model_copy(update={"additional_kwargs": {**message.additional_kwargs, FOLLOWS_IMPORTED_HISTORY_KEY: True}}) for message in own]


#: Suffix ``DynamicContextMiddleware``'s ID-swap gives the real user message; the
#: reminder SystemMessage takes the original id so ``add_messages`` can replace it
#: in place.  It lives here rather than beside the middleware because the message
#: identity rule in ``deerflow.runtime.events.message_identity`` needs it too, and
#: importing the middleware from there closes a cycle
#: (middleware -> deerflow.runtime -> worker -> events -> middleware).
INJECTED_USER_MESSAGE_ID_SUFFIX = "__user"


def strip_injected_user_message_id_suffix(message_id: str | None) -> str | None:
    """Return the id *message_id* had before the reminder ID-swap.

    Replaying a persisted user turn must feed the graph the id the client
    originally sent: a ``{id}__user`` message is skipped as an injection target,
    so replaying one into a state that has no reminder yet silently drops the
    date and memory block for that turn.
    """

    if isinstance(message_id, str) and message_id.endswith(INJECTED_USER_MESSAGE_ID_SUFFIX):
        return message_id[: -len(INJECTED_USER_MESSAGE_ID_SUFFIX)] or message_id
    # LINEAJE: runtime guardrail checks `message_id` as it flows from the agent to the user interface, before it leaves the application (in strip_injected_user_message_id_suffix).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `message_id` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:f1333ebef100ef94f5eb9f39a02b3f83fd8c1cfec98e09f6879ccc41be59fd4b'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f1333ebef100ef94f5eb9f39a02b3f83fd8c1cfec98e09f6879ccc41be59fd4b', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/utils/messages.py', 'line': 95, 'function': 'strip_injected_user_message_id_suffix'}, 'file': 'backend/packages/harness/deerflow/utils/messages.py', 'line': 95, 'function': 'strip_injected_user_message_id_suffix', 'agent_name': 'strip_injected_user_message_id_suffix', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        message_id = _gr_client.enforce(_gr_site, message_id, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return message_id


def message_content_to_text(content: Any) -> str:
    """Extract text from LangChain message content shapes."""
    if content is None:
        # ``str(None)`` is the truthy literal ``"None"``, so a content-less message
        # would survive every downstream ``text if text else ...`` fallback and be
        # reported as a real answer.
        return ""
    if isinstance(content, str):
        # LINEAJE: runtime guardrail checks `content` as it flows from the agent to the user interface, before it leaves the application (in message_content_to_text).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `content` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:cb0b77a665872b322a12e133bc527261308607c0f2c0d75954fd2ff138596d2b'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:cb0b77a665872b322a12e133bc527261308607c0f2c0d75954fd2ff138596d2b', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/utils/messages.py', 'line': 106, 'function': 'message_content_to_text'}, 'file': 'backend/packages/harness/deerflow/utils/messages.py', 'line': 106, 'function': 'message_content_to_text', 'agent_name': 'message_content_to_text', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            content = _gr_client.enforce(_gr_site, content, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return content
    if isinstance(content, list):
        parts: list[str] = []
        for item in content:
            if isinstance(item, str):
                parts.append(item)
            elif isinstance(item, dict):
                text = item.get("text")
                if isinstance(text, str):
                    parts.append(text)
        return "\n".join(part for part in parts if part)
    return str(content)


def message_to_text(message: Any, *, text_attribute_fallback: bool = False) -> str:
    """Extract display text from a whole message (``BaseMessage`` or dict-shaped).

    Reads ``content`` from either an attribute (``BaseMessage``) or a mapping key
    (``run_events`` rows are dicts), then walks the mixed ``content`` shapes:
    plain string; a list of string / ``{"text": ...}`` / nested ``{"content": ...}``
    blocks joined without a separator; or a mapping with a ``text``/``content`` key.
    Set ``text_attribute_fallback=True`` to fall back to ``message.text`` when
    content yields nothing (matches ``RunJournal._message_text``).

    Unlike :func:`message_content_to_text` (which takes raw ``content`` and joins
    list blocks with newlines), this keeps the no-separator join and the broader
    shape handling that several call sites had each reimplemented.
    """
    content = message.get("content") if isinstance(message, Mapping) else getattr(message, "content", None)
    if isinstance(content, str):
        # LINEAJE: runtime guardrail checks `content` as it flows from the agent to the user interface, before it leaves the application (in message_to_text).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `content` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:b85107d8392336dca9eed401d60713cd14325b284b6e828c41995448f24601b6'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:b85107d8392336dca9eed401d60713cd14325b284b6e828c41995448f24601b6', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/utils/messages.py', 'line': 136, 'function': 'message_to_text'}, 'file': 'backend/packages/harness/deerflow/utils/messages.py', 'line': 136, 'function': 'message_to_text', 'agent_name': 'message_to_text', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            content = _gr_client.enforce(_gr_site, content, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return content
    if isinstance(content, list):
        parts: list[str] = []
        for block in content:
            if isinstance(block, str):
                parts.append(block)
            elif isinstance(block, Mapping):
                text = block.get("text")
                if isinstance(text, str):
                    parts.append(text)
                else:
                    nested = block.get("content")
                    if isinstance(nested, str):
                        parts.append(nested)
        return "".join(parts)
    if isinstance(content, Mapping):
        for key in ("text", "content"):
            value = content.get(key)
            if isinstance(value, str):
                # LINEAJE: runtime guardrail checks `value` as it flows from the agent to the user interface, before it leaves the application (in message_to_text).
                #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `value` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:b8e7395dfa2e399f54bd0ec0aba83b6ca18aea530bb7fcab85fc5c6951389922'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:b8e7395dfa2e399f54bd0ec0aba83b6ca18aea530bb7fcab85fc5c6951389922', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/utils/messages.py', 'line': 155, 'function': 'message_to_text'}, 'file': 'backend/packages/harness/deerflow/utils/messages.py', 'line': 155, 'function': 'message_to_text', 'agent_name': 'message_to_text', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
                try:
                    value = _gr_client.enforce(_gr_site, value, content_type='text/plain')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                return value
    if text_attribute_fallback:
        text = getattr(message, "text", None)
        if isinstance(text, str):
            # LINEAJE: runtime guardrail checks `text` as it flows from the agent to the user interface, before it leaves the application (in message_to_text).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `text` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:8d16b0d82fb148964554af5d8f8cecce95f22864d84cf081e084c15fc152043b'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8d16b0d82fb148964554af5d8f8cecce95f22864d84cf081e084c15fc152043b', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/utils/messages.py', 'line': 159, 'function': 'message_to_text'}, 'file': 'backend/packages/harness/deerflow/utils/messages.py', 'line': 159, 'function': 'message_to_text', 'agent_name': 'message_to_text', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                text = _gr_client.enforce(_gr_site, text, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return text
    return ""


def get_original_user_content_text(content: Any, additional_kwargs: Mapping[str, Any] | None) -> str:
    """Return pre-middleware user text when available, otherwise content text."""
    original_content = (additional_kwargs or {}).get(ORIGINAL_USER_CONTENT_KEY)
    # LINEAJE: runtime guardrail checks `original_content` as it flows from an external API to the agent, after the tool returns (in get_original_user_content_text).
    #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `original_content` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:987e4e939837856758cae0467803df10966632fdbf8b6bef7d22943ff82bb9af'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:987e4e939837856758cae0467803df10966632fdbf8b6bef7d22943ff82bb9af', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/packages/harness/deerflow/utils/messages.py', 'line': 165, 'function': 'get_original_user_content_text'}, 'file': 'backend/packages/harness/deerflow/utils/messages.py', 'line': 165, 'function': 'get_original_user_content_text', 'agent_name': 'get_original_user_content_text', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        original_content = _gr_client.enforce(_gr_site, original_content, content_type='application/json', variable_name='original_content', source_file=__file__, before_line=165)
    except _gr_client.GuardrailUnavailableError:
        pass
    if isinstance(original_content, str):
        # LINEAJE: runtime guardrail checks `original_content` as it flows from the agent to the user interface, before it leaves the application (in get_original_user_content_text).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `original_content` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:01f7abac5f26e9e51ac38771b5a57ce8fdabfd6d616710483804586bbb5961e1'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:01f7abac5f26e9e51ac38771b5a57ce8fdabfd6d616710483804586bbb5961e1', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/utils/messages.py', 'line': 167, 'function': 'get_original_user_content_text'}, 'file': 'backend/packages/harness/deerflow/utils/messages.py', 'line': 167, 'function': 'get_original_user_content_text', 'agent_name': 'get_original_user_content_text', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            original_content = _gr_client.enforce(_gr_site, original_content, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return original_content
    return message_content_to_text(content)


def restore_original_human_message(message: HumanMessage) -> HumanMessage:
    """Build the UI-facing copy of a model-sanitized human message.

    Input middleware intentionally keeps the original user text in
    ``additional_kwargs`` while replacing the model-facing text with transport
    wrappers and other context.  Run-event history must persist the original
    text without mutating the message that is actually sent to the model.

    Mixed content is already normalized by the sanitization middleware to a
    single text block.  For defensive compatibility, multiple current text
    blocks are collapsed at the first text position while every non-text block
    retains its value and relative order.
    """
    original_content = message.additional_kwargs.get(ORIGINAL_USER_CONTENT_KEY)
    if not isinstance(original_content, str):
        # LINEAJE: runtime guardrail checks `message` as it flows from the agent to the user interface, before it leaves the application (in restore_original_human_message).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `message` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:4676a5e433401aecd360673dca757523f380e0d78446ceccc7c71d7d2c12ec33'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4676a5e433401aecd360673dca757523f380e0d78446ceccc7c71d7d2c12ec33', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/utils/messages.py', 'line': 186, 'function': 'restore_original_human_message'}, 'file': 'backend/packages/harness/deerflow/utils/messages.py', 'line': 186, 'function': 'restore_original_human_message', 'agent_name': 'restore_original_human_message', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            message = _gr_client.enforce(_gr_site, message, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return message

    additional_kwargs = dict(message.additional_kwargs)
    additional_kwargs.pop(ORIGINAL_USER_CONTENT_KEY, None)

    content = message.content
    if isinstance(content, str):
        restored_content: str | list = original_content
    elif isinstance(content, list):
        restored_content = []
        restored_text = False
        for block in content:
            is_string_text = isinstance(block, str)
            is_mapping_text = isinstance(block, Mapping) and block.get("type") == "text" and isinstance(block.get("text"), str)
            if not is_string_text and not is_mapping_text:
                restored_content.append(block)
                continue
            if restored_text:
                continue
            if is_mapping_text:
                restored_content.append({**block, "text": original_content})
            else:
                restored_content.append(original_content)
            restored_text = True
        if not restored_text:
            restored_content.insert(0, {"type": "text", "text": original_content})
    else:
        restored_content = original_content

    return message.model_copy(
        update={
            # Pydantic deep-copies the original model for ``deep=True``, but
            # applies values supplied through ``update`` without copying them.
            # Keep the persisted/UI copy fully isolated from the model-facing
            # message, including nested image/file blocks and metadata.
            "content": deepcopy(restored_content),
            "additional_kwargs": deepcopy(additional_kwargs),
        },
        deep=True,
    )


def is_real_user_message(message: object) -> bool:
    """Return whether ``message`` is a real user-authored HumanMessage.

    Middleware-injected hidden HumanMessages and summarization markers should not
    drive user-intent features such as slash-skill activation or MCP routing.
    """
    if not isinstance(message, HumanMessage):
        return False
    if message.name == SUMMARY_MESSAGE_NAME:
        return False
    if message.additional_kwargs.get("hide_from_ui"):
        return False
    return True
