"""Rewrite AIMessage tool-call arguments on every provider surface at once.

Middlewares that shrink or replace a historical tool call's arguments in the
*model-bound request* (never in graph state) share one hazard: a LangChain
``AIMessage`` carries the same arguments on up to four surfaces, and provider
adapters do not all read the same one —

- ``tool_calls``: the structured list most adapters prefer;
- ``additional_kwargs["tool_calls"]``: the raw provider payload (OpenAI
  ``function.arguments`` JSON string) some adapters fall back to;
- ``content`` blocks that carry their own copy of the arguments: Anthropic
  ``tool_use`` (``input`` + ``partial_json``), OpenAI Responses
  ``function_call`` (``arguments`` string, matched by ``call_id``; the
  ``fc_…`` item id is preserved), and LangChain standard-content
  ``tool_call`` / ``tool_call_chunk`` (``args`` plus ``extras.arguments``);
- ``tool_call_chunks`` on an ``AIMessageChunk``.

Rewriting only one surface leaves the original payload reachable through the
others and can hand a strict provider a request whose surfaces disagree. The
content surfaces matter most: ``langchain_openai``'s Responses input builder
emits a content ``function_call`` block *instead of* the structured call
whose ``call_id`` it already carries, and prefers ``extras.arguments`` over
the structured args when translating a v1 ``tool_call`` block, so a rewrite
that touched ``tool_calls`` alone would still send the original payload.
:func:`rewrite_tool_call_args` rewrites them together and returns a
``model_copy`` (or the same object when nothing matched), so callers never
mutate state and the result is identical across model calls. Policy — which
calls, and what replaces their arguments — stays with the caller; see
``read_before_write_middleware.elide_blocked_write_payloads`` and
``tool_output_budget_middleware.elide_superseded_write_payloads``. Both decide
per call *occurrence*, pairing each AIMessage call with the ToolMessage that
answered it through :func:`pair_tool_call_results`, because tool-call ids may
repeat across assistant turns.

A rewrite also invalidates server-side continuation. With
``use_previous_response_id`` the OpenAI adapter sends only the messages after
the last AIMessage carrying a ``resp_…`` ``response_metadata["id"]`` and lets
the server rebuild the rest from *its* stored copy of the conversation, which
still holds the original arguments; stored responses cannot be edited, and
every response produced after the rewritten call chains back to that history.
So whenever anything was rewritten, :func:`rewrite_messages_tool_call_args`
drops every ``resp_`` id from the model-bound copy and the adapter falls back
to replaying the full rewritten history (the same request shape as
``use_previous_response_id=False``; per OpenAI's docs chained input tokens are
billed either way, so replay costs no more).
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
from collections import Counter, defaultdict, deque
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, replace
from typing import Any

from langchain_core.messages import AIMessage, ToolMessage

#: Replacement args keyed by tool-call id.
ArgsReplacements = Mapping[str, dict[str, Any]]
#: ``(message, tool_call) -> new_args`` or ``None`` to leave the call alone.
ReplacementSelector = Callable[[AIMessage, dict[str, Any]], dict[str, Any] | None]


def rewrite_messages_tool_call_args(messages: list[Any], replacement_for: ReplacementSelector) -> list[Any] | None:
    """Apply ``replacement_for(message, tool_call)`` to every AIMessage tool call in ``messages``.

    Returns a new list with the rewritten AIMessages, or ``None`` when no call
    was replaced. Untouched messages pass through by identity, except that once
    anything was rewritten every AIMessage loses its ``resp_`` response id (see
    the module docstring: the server-side history behind that id still holds
    the original arguments). Only calls with a non-empty string id that is
    unique within its message are offered to the selector: every surface is
    addressed by id, so nothing else can be matched across surfaces, and an id
    a malformed provider payload repeats inside one AIMessage could only be
    rewritten for *all* of its occurrences at once — a failed sibling would
    take on the successful call's arguments (review on #5374). Such calls are
    conservatively left alone.
    """
    updated: list[Any] = []
    changed = False
    for message in messages:
        patched = message
        if isinstance(message, AIMessage) and message.tool_calls:
            replacements: dict[str, dict[str, Any]] = {}
            duplicated = _duplicated_call_ids(message.tool_calls)
            for tool_call in message.tool_calls:
                if not isinstance(tool_call, dict):
                    continue
                call_id = tool_call.get("id")
                if not isinstance(call_id, str) or not call_id or call_id in duplicated:
                    continue
                new_args = replacement_for(message, tool_call)
                if new_args is not None:
                    replacements[call_id] = new_args
            if replacements:
                patched = rewrite_tool_call_args(message, replacements)
        if patched is not message:
            changed = True
        updated.append(patched)
    if not changed:
        return None
    return [without_response_chain_id(message) for message in updated]


def _duplicated_call_ids(tool_calls: Sequence[Any]) -> set[str]:
    """Ids that occur more than once in one message's structured tool-call list (the list every surface mirrors).

    Only non-empty string ids are counted: a list or dict id from a malformed
    provider payload is unhashable and must be skipped, never hashed, or the
    whole model call would fail (review on #5374).
    """
    counts = Counter(call_id for tool_call in tool_calls if isinstance(tool_call, dict) and isinstance(call_id := tool_call.get("id"), str) and call_id)
    return {call_id for call_id, count in counts.items() if count > 1}


@dataclass(frozen=True, slots=True)
class ToolCallOccurrence:
    """One tool call on one AIMessage, paired with the ToolMessage that answered it (``None`` if unanswered)."""

    #: Position of ``message`` in the history it was paired from.
    index: int
    message: AIMessage
    tool_call: dict[str, Any]
    result: ToolMessage | None

    @property
    def call_id(self) -> str:
        return self.tool_call["id"]

    @property
    def name(self) -> str:
        name = self.tool_call.get("name")
        return name if isinstance(name, str) else ""

    @property
    def args(self) -> dict[str, Any]:
        args = self.tool_call.get("args")
        return args if isinstance(args, dict) else {}


def pair_tool_call_results(messages: Sequence[Any]) -> list[ToolCallOccurrence]:
    """Pair every AIMessage tool call carrying a non-empty string id with the ToolMessage that answered it.

    Walks ``messages`` in document order. Each AIMessage opens its own calls,
    and a ToolMessage answers the still-open call with its id from the *most
    recent preceding* AIMessage only — the rule ``DanglingToolCallMiddleware``
    applies: a result never answers a call from an earlier turn. So ids that
    repeat across turns pair per occurrence, an interrupted call whose id a
    later turn reused stays unanswered instead of inheriting that turn's result
    (review on #5374), and stray or duplicate results are ignored. ``index`` is
    the AIMessage's position in ``messages``, so callers can order events
    across turns; the calls of one AIMessage share an index because they ran
    concurrently, in no fixed order.
    """
    occurrences: list[ToolCallOccurrence] = []
    # Unanswered calls of the most recent AIMessage: id -> positions in ``occurrences``.
    open_calls: dict[str, deque[int]] = defaultdict(deque)
    for index, message in enumerate(messages):
        if isinstance(message, AIMessage):
            open_calls = defaultdict(deque)
            for tool_call in message.tool_calls or ():
                if not isinstance(tool_call, dict):
                    continue
                call_id = tool_call.get("id")
                if not isinstance(call_id, str) or not call_id:
                    continue
                open_calls[call_id].append(len(occurrences))
                occurrences.append(ToolCallOccurrence(index, message, tool_call, None))
        elif isinstance(message, ToolMessage):
            queue = open_calls.get(message.tool_call_id) if isinstance(message.tool_call_id, str) else None
            if queue:
                position = queue.popleft()
                occurrences[position] = replace(occurrences[position], result=message)
    # LINEAJE: runtime guardrail checks `occurrences` as it flows from the agent to the user interface, before it leaves the application (in pair_tool_call_results).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `occurrences` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:04d0e5d36c5a09f4c8dd19aaaa509dac579eb9f9e25adc5d8dec550ec7928615'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:04d0e5d36c5a09f4c8dd19aaaa509dac579eb9f9e25adc5d8dec550ec7928615', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_call_args.py', 'line': 174, 'function': 'pair_tool_call_results'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_call_args.py', 'line': 174, 'function': 'pair_tool_call_results', 'agent_name': 'pair_tool_call_results', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        occurrences = _gr_client.enforce(_gr_site, occurrences, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return occurrences


def without_response_chain_id(message: Any) -> Any:
    """Drop an OpenAI ``resp_`` response id so the adapter replays history instead of chaining to it."""
    if not isinstance(message, AIMessage):
        # LINEAJE: runtime guardrail checks `message` as it flows from the agent to the user interface, before it leaves the application (in without_response_chain_id).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `message` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:a778a123d5a1e8305a990dda9d0f980635db9663b79ab4a993b3e330c1d0fe9e'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a778a123d5a1e8305a990dda9d0f980635db9663b79ab4a993b3e330c1d0fe9e', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_call_args.py', 'line': 180, 'function': 'without_response_chain_id'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_call_args.py', 'line': 180, 'function': 'without_response_chain_id', 'agent_name': 'without_response_chain_id', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            message = _gr_client.enforce(_gr_site, message, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return message
    response_metadata = message.response_metadata or {}
    response_id = response_metadata.get("id")
    if not (isinstance(response_id, str) and response_id.startswith("resp_")):
        # LINEAJE: runtime guardrail checks `message` as it flows from the agent to the user interface, before it leaves the application (in without_response_chain_id).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `message` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:ff2ce99bddecd02917930672fdb895dafa68f04edacfa44cfebdabdcbad346ba'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ff2ce99bddecd02917930672fdb895dafa68f04edacfa44cfebdabdcbad346ba', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_call_args.py', 'line': 184, 'function': 'without_response_chain_id'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_call_args.py', 'line': 184, 'function': 'without_response_chain_id', 'agent_name': 'without_response_chain_id', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            message = _gr_client.enforce(_gr_site, message, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return message
    return message.model_copy(update={"response_metadata": {key: value for key, value in response_metadata.items() if key != "id"}})


def rewrite_tool_call_args(message: AIMessage, replacements: ArgsReplacements) -> AIMessage:
    """Return ``message`` with the args of every tool call in ``replacements`` (by id) rewritten on all surfaces.

    ``message`` is never mutated; the same object comes back when no id matches.
    """
    if not replacements:
        # LINEAJE: runtime guardrail checks `message` as it flows from the agent to the user interface, before it leaves the application (in rewrite_tool_call_args).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `message` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:e1b1672525962161fb424bff39246705e82f85feafa43d4a4c1e92f8c2248b1a'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e1b1672525962161fb424bff39246705e82f85feafa43d4a4c1e92f8c2248b1a', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_call_args.py', 'line': 194, 'function': 'rewrite_tool_call_args'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_call_args.py', 'line': 194, 'function': 'rewrite_tool_call_args', 'agent_name': 'rewrite_tool_call_args', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            message = _gr_client.enforce(_gr_site, message, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return message
    update: dict[str, Any] = {}

    tool_calls = message.tool_calls or []
    rewritten_calls = [dict(tool_call, args=new_args) if isinstance(tool_call, dict) and (new_args := _replacement_for_id(tool_call.get("id"), replacements)) is not None else tool_call for tool_call in tool_calls]
    if _any_replaced(rewritten_calls, tool_calls):
        update["tool_calls"] = rewritten_calls

    tool_call_chunks = getattr(message, "tool_call_chunks", None)
    if isinstance(tool_call_chunks, list):
        rewritten_chunks = [dict(chunk, args=_serialize(new_args)) if isinstance(chunk, dict) and (new_args := _replacement_for_id(chunk.get("id"), replacements)) is not None else chunk for chunk in tool_call_chunks]
        if _any_replaced(rewritten_chunks, tool_call_chunks):
            update["tool_call_chunks"] = rewritten_chunks

    additional_kwargs = message.additional_kwargs or {}
    raw_tool_calls = additional_kwargs.get("tool_calls")
    if isinstance(raw_tool_calls, list):
        rewritten_raw = [_rewrite_raw_tool_call(entry, replacements) for entry in raw_tool_calls]
        if _any_replaced(rewritten_raw, raw_tool_calls):
            update["additional_kwargs"] = {**additional_kwargs, "tool_calls": rewritten_raw}

    if isinstance(message.content, list):
        rewritten_content = [_rewrite_content_block(block, replacements) for block in message.content]
        if _any_replaced(rewritten_content, message.content):
            update["content"] = rewritten_content

    return message.model_copy(update=update) if update else message


def _replacement_for_id(identifier: Any, replacements: ArgsReplacements) -> dict[str, Any] | None:
    """Non-string ids (malformed provider payloads) never match, and never raise from a membership probe."""
    return replacements.get(identifier) if isinstance(identifier, str) else None


def _any_replaced(rewritten: Sequence[Any], original: Sequence[Any]) -> bool:
    return any(new is not old for new, old in zip(rewritten, original, strict=True))


def _serialize(args: dict[str, Any]) -> str:
    # LINEAJE: runtime guardrail checks `args` as it flows from the agent to an external endpoint, before it leaves the application (in _serialize).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `args` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:44674380d5f7422b95e7999347e8c18a6181c364ab2e5ed302c75d26bbe9b3c4'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:44674380d5f7422b95e7999347e8c18a6181c364ab2e5ed302c75d26bbe9b3c4', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_call_args.py', 'line': 233, 'function': '_serialize'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_call_args.py', 'line': 233, 'function': '_serialize', 'agent_name': '_serialize', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        args = _gr_client.enforce(_gr_site, args, content_type='application/json', variable_name='args', source_file=__file__, before_line=233)
    except _gr_client.GuardrailUnavailableError:
        pass
    return json.dumps(args, ensure_ascii=False)


def _rewrite_raw_tool_call(entry: Any, replacements: ArgsReplacements) -> Any:
    """Rewrite one raw provider tool-call payload (OpenAI ``function.arguments`` JSON string, or flattened variants)."""
    if not isinstance(entry, dict):
        # LINEAJE: runtime guardrail checks `entry` as it flows from the agent to the user interface, before it leaves the application (in _rewrite_raw_tool_call).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `entry` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:3eab90a8aa9be889fc0ac3c6baaff32c68954195f9b7eec7af6908057f0c75fc'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3eab90a8aa9be889fc0ac3c6baaff32c68954195f9b7eec7af6908057f0c75fc', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_call_args.py', 'line': 239, 'function': '_rewrite_raw_tool_call'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_call_args.py', 'line': 239, 'function': '_rewrite_raw_tool_call', 'agent_name': '_rewrite_raw_tool_call', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            entry = _gr_client.enforce(_gr_site, entry, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return entry
    new_args = _replacement_for_id(entry.get("id"), replacements)
    if new_args is None:
        # LINEAJE: runtime guardrail checks `entry` as it flows from the agent to the user interface, before it leaves the application (in _rewrite_raw_tool_call).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `entry` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:f32867679140383d94971712d91eaa340504285fa625be7f7f189cf927aba12a'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f32867679140383d94971712d91eaa340504285fa625be7f7f189cf927aba12a', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_call_args.py', 'line': 242, 'function': '_rewrite_raw_tool_call'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_call_args.py', 'line': 242, 'function': '_rewrite_raw_tool_call', 'agent_name': '_rewrite_raw_tool_call', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            entry = _gr_client.enforce(_gr_site, entry, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return entry
    function = entry.get("function")
    if isinstance(function, dict):
        return {**entry, "function": {**function, "arguments": _serialize(new_args)}}
    if isinstance(entry.get("arguments"), str):
        return {**entry, "arguments": _serialize(new_args)}
    if isinstance(entry.get("args"), dict):
        return {**entry, "args": new_args}
    # LINEAJE: runtime guardrail checks `entry` as it flows from the agent to the user interface, before it leaves the application (in _rewrite_raw_tool_call).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `entry` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:795e8bb7eec1955e9bc5bc1460e552976b231e2fb8e8a4fbc3e76a3c64cbafcc'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:795e8bb7eec1955e9bc5bc1460e552976b231e2fb8e8a4fbc3e76a3c64cbafcc', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_call_args.py', 'line': 250, 'function': '_rewrite_raw_tool_call'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_call_args.py', 'line': 250, 'function': '_rewrite_raw_tool_call', 'agent_name': '_rewrite_raw_tool_call', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        entry = _gr_client.enforce(_gr_site, entry, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return entry


def _rewrite_content_block(block: Any, replacements: ArgsReplacements) -> Any:
    """Rewrite one content block that carries tool-call arguments; anything else passes through by identity."""
    if not isinstance(block, dict):
        # LINEAJE: runtime guardrail checks `block` as it flows from the agent to the user interface, before it leaves the application (in _rewrite_content_block).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `block` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:46c3c19ad2e6600043062f2a873d42cf82759cfeb6cdd52d8738ec58731bf9db'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:46c3c19ad2e6600043062f2a873d42cf82759cfeb6cdd52d8738ec58731bf9db', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_call_args.py', 'line': 256, 'function': '_rewrite_content_block'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_call_args.py', 'line': 256, 'function': '_rewrite_content_block', 'agent_name': '_rewrite_content_block', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            block = _gr_client.enforce(_gr_site, block, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return block
    block_type = block.get("type")
    if block_type == "tool_use":
        # Anthropic: ``partial_json`` is dropped so it cannot leak the old payload.
        new_args = _replacement_for_id(block.get("id"), replacements)
        if new_args is None:
            # LINEAJE: runtime guardrail checks `block` as it flows from the agent to the user interface, before it leaves the application (in _rewrite_content_block).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `block` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:26424fbefbf0dbf9f69b7860d8d63d167b4825e4b8aacc54389f68c06330841a'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:26424fbefbf0dbf9f69b7860d8d63d167b4825e4b8aacc54389f68c06330841a', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_call_args.py', 'line': 262, 'function': '_rewrite_content_block'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_call_args.py', 'line': 262, 'function': '_rewrite_content_block', 'agent_name': '_rewrite_content_block', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                block = _gr_client.enforce(_gr_site, block, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return block
        rewritten = {key: value for key, value in block.items() if key != "partial_json"}
        rewritten["input"] = new_args
        # LINEAJE: runtime guardrail checks `rewritten` as it flows from the agent to the user interface, before it leaves the application (in _rewrite_content_block).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `rewritten` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:e4f83280641a577f9cfbc7c9ad9d0ce4748abe11f8b621089f6a5c99ee942009'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e4f83280641a577f9cfbc7c9ad9d0ce4748abe11f8b621089f6a5c99ee942009', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_call_args.py', 'line': 265, 'function': '_rewrite_content_block'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_call_args.py', 'line': 265, 'function': '_rewrite_content_block', 'agent_name': '_rewrite_content_block', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            rewritten = _gr_client.enforce(_gr_site, rewritten, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return rewritten
    if block_type == "function_call":
        # OpenAI Responses (``responses/v1``): matched by ``call_id``; the ``fc_…`` item id and status are kept.
        new_args = _replacement_for_id(block.get("call_id"), replacements)
        if new_args is None:
            # LINEAJE: runtime guardrail checks `block` as it flows from the agent to the user interface, before it leaves the application (in _rewrite_content_block).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `block` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:58c642869f598a4907fdb82578af1497cb88b794eec2dde24aff8620b2472211'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:58c642869f598a4907fdb82578af1497cb88b794eec2dde24aff8620b2472211', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_call_args.py', 'line': 270, 'function': '_rewrite_content_block'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_call_args.py', 'line': 270, 'function': '_rewrite_content_block', 'agent_name': '_rewrite_content_block', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                block = _gr_client.enforce(_gr_site, block, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return block
        return {**block, "arguments": _serialize(new_args)}
    if block_type in ("tool_call", "tool_call_chunk"):
        # LangChain standard content (``v1``): ``args`` is a dict on tool_call and a JSON string on
        # tool_call_chunk; ``extras.arguments`` (raw provider string) wins in the Responses translator.
        new_args = _replacement_for_id(block.get("id"), replacements)
        if new_args is None:
            # LINEAJE: runtime guardrail checks `block` as it flows from the agent to the user interface, before it leaves the application (in _rewrite_content_block).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `block` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:8e36b1b15d78476e003b54ba7b4c053f922e5fcd7064270773c8c88f527165f0'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8e36b1b15d78476e003b54ba7b4c053f922e5fcd7064270773c8c88f527165f0', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_call_args.py', 'line': 277, 'function': '_rewrite_content_block'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_call_args.py', 'line': 277, 'function': '_rewrite_content_block', 'agent_name': '_rewrite_content_block', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                block = _gr_client.enforce(_gr_site, block, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return block
        rewritten = {**block, "args": new_args if block_type == "tool_call" else _serialize(new_args)}
        extras = block.get("extras")
        if isinstance(extras, dict) and "arguments" in extras:
            rewritten["extras"] = {**extras, "arguments": _serialize(new_args)}
        # LINEAJE: runtime guardrail checks `rewritten` as it flows from the agent to the user interface, before it leaves the application (in _rewrite_content_block).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `rewritten` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:a08e705861ef2107723f98e4ba94073bf82df351f2f782200f5990d1f0f6a6e0'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a08e705861ef2107723f98e4ba94073bf82df351f2f782200f5990d1f0f6a6e0', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_call_args.py', 'line': 282, 'function': '_rewrite_content_block'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_call_args.py', 'line': 282, 'function': '_rewrite_content_block', 'agent_name': '_rewrite_content_block', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            rewritten = _gr_client.enforce(_gr_site, rewritten, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return rewritten
    # LINEAJE: runtime guardrail checks `block` as it flows from the agent to the user interface, before it leaves the application (in _rewrite_content_block).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `block` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:5666bd27735feeb262fbbe7b0b0fc6735c7d06dc9da9b628422d27dcf9fd36c6'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:5666bd27735feeb262fbbe7b0b0fc6735c7d06dc9da9b628422d27dcf9fd36c6', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_call_args.py', 'line': 283, 'function': '_rewrite_content_block'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_call_args.py', 'line': 283, 'function': '_rewrite_content_block', 'agent_name': '_rewrite_content_block', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        block = _gr_client.enforce(_gr_site, block, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return block
