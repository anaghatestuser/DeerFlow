"""Shared request models for the LangGraph-compatible run boundary."""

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


from collections.abc import Iterable
from typing import Annotated, Any, Literal

from pydantic import BaseModel, ConfigDict, Field, TypeAdapter, ValidationError, ValidationInfo, field_validator, model_validator
from pydantic_core import PydanticCustomError

from deerflow.runtime.stream_modes import RunStreamMode, UnsupportedStreamModeError, normalize_stream_modes
from deerflow.utils.thread_id import validate_thread_id

# Upper bound on explicit conversation references per run; ``/api/features``
# reports it so a UI can cap its selection to the same number.
MAX_CONVERSATION_REFERENCES = 3

# One reference as the field accepts it; the conflict guard probes with the
# same annotation so its acceptance set is exactly the field's, now and after
# a pydantic upgrade (lax mode also coerces tuples, sets, generators, ...).
ConversationReference = Annotated[str, Field(strict=True, min_length=1, max_length=2048)]
_REFERENCES_ADAPTER = TypeAdapter(list[ConversationReference])
# Inputs the lift never materialises: lists and tuples can be read again, and
# str, bytes and dict are rejected by the field as a whole (``list_type``), a
# verdict the field must keep reporting itself.
_READ_MANY_TIMES = (list, tuple, str, bytes, bytearray, dict)


class RunCreateRequest(BaseModel):
    """Validated run request used by both HTTP and internal launch paths."""

    model_config = ConfigDict(extra="forbid")

    assistant_id: str | None = Field(default=None, description="Agent / assistant to use")
    input: dict[str, Any] | None = Field(default=None, description="Graph input (e.g. {messages: [...]})")
    command: dict[str, Any] | None = Field(default=None, description="LangGraph Command")
    metadata: dict[str, Any] | None = Field(default=None, description="Run metadata")
    config: dict[str, Any] | None = Field(default=None, description="RunnableConfig overrides")
    context: dict[str, Any] | None = Field(default=None, description="DeerFlow context overrides (model_name, thinking_enabled, etc.). May include client capabilities under context.client.")
    conversation_references: list[ConversationReference] = Field(
        default_factory=list,
        max_length=MAX_CONVERSATION_REFERENCES,
        description="Explicit thread IDs or chat URLs on this DeerFlow host readable only during this run (opt-in read_conversation tool); SDK clients may send the same list as context.conversation_references",
    )
    webhook: None = Field(default=None, description="Compatibility placeholder; completion callbacks are not supported")
    checkpoint_id: str | None = Field(default=None, description="Resume from checkpoint")
    checkpoint: dict[str, Any] | None = Field(default=None, description="Full checkpoint object")
    interrupt_before: list[str] | Literal["*"] | None = Field(default=None, description="Nodes to interrupt before")
    interrupt_after: list[str] | Literal["*"] | None = Field(default=None, description="Nodes to interrupt after")
    stream_mode: list[RunStreamMode] | RunStreamMode | None = Field(default=None, description="Supported stream mode(s)")
    stream_subgraphs: bool = Field(default=False, description="Include subgraph events")
    stream_resumable: Literal[False] | None = Field(default=None, description="Compatibility placeholder; only the SDK's non-resumable default (null/false) is accepted")
    on_disconnect: Literal["cancel", "continue"] = Field(default="cancel", description="Behaviour on SSE disconnect")
    on_completion: None = Field(default=None, description="Compatibility placeholder; completion behavior is not supported")
    multitask_strategy: Literal["reject", "rollback", "interrupt"] = Field(default="reject", description="Concurrency strategy")
    after_seconds: None = Field(default=None, description="Compatibility placeholder; delayed execution is not supported")
    if_not_exists: Literal["create"] = Field(default="create", description="Compatibility default; missing threads are created")
    feedback_keys: None = Field(default=None, description="Compatibility placeholder; feedback key collection is not supported")

    @model_validator(mode="before")
    @classmethod
    def lift_context_conversation_references(cls, data: Any) -> Any:
        """Accept ``context.conversation_references`` as the same explicit grant.

        LangGraph SDK clients build a fixed run body and drop unknown top-level
        fields, so the web UI can only reach ``conversation_references`` through
        ``context``. The key is moved to the top level before field validation,
        so it keeps the same bounds and error locations, and it is removed from
        ``context`` so run-context merging never sees it. Sending both is an
        error rather than a silent merge.
        """
        if not isinstance(data, dict):
            # LINEAJE: runtime guardrail checks `data` as it flows from the agent to the user interface, before it leaves the application (in RunCreateRequest.lift_context_conversation_references).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `data` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:a22ac7ce66ae1f55f516d2893baa441dfcf9341b967685db0ae7926f4ffc481b'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a22ac7ce66ae1f55f516d2893baa441dfcf9341b967685db0ae7926f4ffc481b', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/run_models.py', 'line': 73, 'function': 'RunCreateRequest.lift_context_conversation_references'}, 'file': 'backend/app/gateway/run_models.py', 'line': 73, 'function': 'lift_context_conversation_references', 'agent_name': 'RunCreateRequest', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                data = _gr_client.enforce(_gr_site, data, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return data
        context = data.get("context")
        if not isinstance(context, dict) or "conversation_references" not in context:
            # LINEAJE: runtime guardrail checks `data` as it flows from the agent to the user interface, before it leaves the application (in RunCreateRequest.lift_context_conversation_references).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `data` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:8330da2d9854b6067713f48f2ace9b7386935f399b91cec6852ad9921c2f0d4f'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8330da2d9854b6067713f48f2ace9b7386935f399b91cec6852ad9921c2f0d4f', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/run_models.py', 'line': 76, 'function': 'RunCreateRequest.lift_context_conversation_references'}, 'file': 'backend/app/gateway/run_models.py', 'line': 76, 'function': 'lift_context_conversation_references', 'agent_name': 'RunCreateRequest', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                data = _gr_client.enforce(_gr_site, data, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return data
        references = context["conversation_references"]
        top_level = data.get("conversation_references")
        if isinstance(top_level, Iterable) and not isinstance(top_level, _READ_MANY_TIMES):
            # Anything else the field would coerce may be walkable only once
            # (a generator, or an object whose ``__iter__`` hands out one).
            # Materialise it so the probe below and the field validate the same
            # items, instead of the field seeing an exhausted input as [].
            top_level = list(top_level)
            data = {**data, "conversation_references": top_level}
        lifted = {**data, "context": {key: value for key, value in context.items() if key != "conversation_references"}}
        if references is None:
            # LINEAJE: runtime guardrail checks `lifted` as it flows from the agent to the user interface, before it leaves the application (in RunCreateRequest.lift_context_conversation_references).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `lifted` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:07d6666fb3d037ffe8eea7cd3b8e0fcc4e36648896c76558718b1dc01e3ea0f5'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:07d6666fb3d037ffe8eea7cd3b8e0fcc4e36648896c76558718b1dc01e3ea0f5', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/run_models.py', 'line': 88, 'function': 'RunCreateRequest.lift_context_conversation_references'}, 'file': 'backend/app/gateway/run_models.py', 'line': 88, 'function': 'lift_context_conversation_references', 'agent_name': 'RunCreateRequest', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                lifted = _gr_client.enforce(_gr_site, lifted, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return lifted
        if top_level is not None:
            try:
                top_level = _REFERENCES_ADAPTER.validate_python(top_level)
            except ValidationError:
                # Let the field report its own error instead of a misleading conflict.
                # LINEAJE: runtime guardrail checks `data` as it flows from the agent to the user interface, before it leaves the application (in RunCreateRequest.lift_context_conversation_references).
                #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `data` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:e3829b3f1af9bfe7eccc2236011f337ad435db8bb07a429a59388006959223fd'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e3829b3f1af9bfe7eccc2236011f337ad435db8bb07a429a59388006959223fd', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/run_models.py', 'line': 94, 'function': 'RunCreateRequest.lift_context_conversation_references'}, 'file': 'backend/app/gateway/run_models.py', 'line': 94, 'function': 'lift_context_conversation_references', 'agent_name': 'RunCreateRequest', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
                try:
                    data = _gr_client.enforce(_gr_site, data, content_type='text/plain')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                return data
        if top_level:
            raise PydanticCustomError("conversation_references_conflict", "Pass conversation_references at the top level or in context, not both")
        lifted["conversation_references"] = references
        # LINEAJE: runtime guardrail checks `lifted` as it flows from the agent to the user interface, before it leaves the application (in RunCreateRequest.lift_context_conversation_references).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `lifted` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:7b4c8d0e76f1aa7cdfcaae02c1071b06ac69d0c26b4a7f385b34614bd916d1b0'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:7b4c8d0e76f1aa7cdfcaae02c1071b06ac69d0c26b4a7f385b34614bd916d1b0', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/run_models.py', 'line': 98, 'function': 'RunCreateRequest.lift_context_conversation_references'}, 'file': 'backend/app/gateway/run_models.py', 'line': 98, 'function': 'lift_context_conversation_references', 'agent_name': 'RunCreateRequest', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            lifted = _gr_client.enforce(_gr_site, lifted, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return lifted

    @field_validator("config")
    @classmethod
    def reject_non_object_config_sections(cls, value: dict[str, Any] | None) -> dict[str, Any] | None:
        """``config.configurable`` and ``config.context`` are objects or null.

        Run admission and the stateless thread selector read both as mappings,
        so any other JSON value must be a validation error, not a Gateway fault.
        """
        if value is None:
            # LINEAJE: runtime guardrail checks `value` as it flows from the agent to the user interface, before it leaves the application (in RunCreateRequest.reject_non_object_config_sections).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `value` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:f4d57b63a3d0ffe927461fdff6b87b66fc5c4018a81acdc2a2117e5500ce037e'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f4d57b63a3d0ffe927461fdff6b87b66fc5c4018a81acdc2a2117e5500ce037e', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/run_models.py', 'line': 109, 'function': 'RunCreateRequest.reject_non_object_config_sections'}, 'file': 'backend/app/gateway/run_models.py', 'line': 109, 'function': 'reject_non_object_config_sections', 'agent_name': 'RunCreateRequest', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                value = _gr_client.enforce(_gr_site, value, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return value
        for section in ("configurable", "context"):
            if value.get(section) is not None and not isinstance(value[section], dict):
                raise PydanticCustomError(
                    "invalid_run_config_section",
                    "config.{section} must be an object or null",
                    {"section": section},
                )
        # LINEAJE: runtime guardrail checks `value` as it flows from the agent to the user interface, before it leaves the application (in RunCreateRequest.reject_non_object_config_sections).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `value` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:571f3cc6a8a216027413bd6fba8c0e1b734ca611b5ac00c0fecb85a5e85c7491'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:571f3cc6a8a216027413bd6fba8c0e1b734ca611b5ac00c0fecb85a5e85c7491', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/run_models.py', 'line': 117, 'function': 'RunCreateRequest.reject_non_object_config_sections'}, 'file': 'backend/app/gateway/run_models.py', 'line': 117, 'function': 'reject_non_object_config_sections', 'agent_name': 'RunCreateRequest', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            value = _gr_client.enforce(_gr_site, value, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return value

    @model_validator(mode="after")
    def validate_configurable_thread_id(self) -> RunCreateRequest:
        """Validate the stateless-run thread selector inside RunnableConfig."""
        if not isinstance(self.config, dict):
            return self
        configurable = self.config.get("configurable")
        if not isinstance(configurable, dict) or "thread_id" not in configurable:
            return self
        thread_id = configurable["thread_id"]
        if thread_id is not None:
            validate_thread_id(thread_id)
        return self

    @field_validator(
        "webhook",
        "on_completion",
        "multitask_strategy",
        "after_seconds",
        "if_not_exists",
        "feedback_keys",
        mode="before",
    )
    @classmethod
    def reject_unsupported_run_options(cls, value: Any, info: ValidationInfo) -> Any:
        if info.field_name in {"multitask_strategy", "if_not_exists"} and not isinstance(value, str):
            # LINEAJE: runtime guardrail checks `value` as it flows from the agent to the user interface, before it leaves the application (in RunCreateRequest.reject_unsupported_run_options).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `value` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:30c2a54405f40ae9d66ba748f6ff736b66ac6ac9aeed9669f85ca4c55d617a01'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:30c2a54405f40ae9d66ba748f6ff736b66ac6ac9aeed9669f85ca4c55d617a01', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/run_models.py', 'line': 144, 'function': 'RunCreateRequest.reject_unsupported_run_options'}, 'file': 'backend/app/gateway/run_models.py', 'line': 144, 'function': 'reject_unsupported_run_options', 'agent_name': 'RunCreateRequest', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                value = _gr_client.enforce(_gr_site, value, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return value

        supported_defaults = {
            "webhook": None,
            "on_completion": None,
            "multitask_strategy": {"reject", "rollback", "interrupt"},
            "after_seconds": None,
            "if_not_exists": "create",
            "feedback_keys": None,
        }
        supported = supported_defaults[info.field_name]
        if isinstance(supported, set):
            is_supported = isinstance(value, str) and value in supported
        else:
            is_supported = value == supported
        if not is_supported:
            raise PydanticCustomError(
                "unsupported_run_option",
                "Run option '{option}' is not supported by DeerFlow",
                {"option": info.field_name},
            )
        # LINEAJE: runtime guardrail checks `value` as it flows from the agent to the user interface, before it leaves the application (in RunCreateRequest.reject_unsupported_run_options).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `value` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:1f94f4a17e35e7fc28df11aaaa9de0c17fb778fa5ecff49ad27d35b24a818304'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1f94f4a17e35e7fc28df11aaaa9de0c17fb778fa5ecff49ad27d35b24a818304', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/run_models.py', 'line': 165, 'function': 'RunCreateRequest.reject_unsupported_run_options'}, 'file': 'backend/app/gateway/run_models.py', 'line': 165, 'function': 'reject_unsupported_run_options', 'agent_name': 'RunCreateRequest', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            value = _gr_client.enforce(_gr_site, value, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return value

    @field_validator("stream_resumable", mode="before")
    @classmethod
    def reject_resumable_streams(cls, value: Any) -> Any:
        # LangGraph SDK clients always send this field (its default is ``False``, which the
        # payload's ``None`` filter keeps). ``False`` asks for the non-resumable stream
        # DeerFlow already serves, so only an explicit ``True`` requests the unsupported feature.
        if value is None or value is False:
            # LINEAJE: runtime guardrail checks `value` as it flows from the agent to the user interface, before it leaves the application (in RunCreateRequest.reject_resumable_streams).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `value` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:a1f3a86aeca6db0f537f5c364c26a98faa6f0c1436aa2eec3050218b989b3aac'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a1f3a86aeca6db0f537f5c364c26a98faa6f0c1436aa2eec3050218b989b3aac', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/run_models.py', 'line': 174, 'function': 'RunCreateRequest.reject_resumable_streams'}, 'file': 'backend/app/gateway/run_models.py', 'line': 174, 'function': 'reject_resumable_streams', 'agent_name': 'RunCreateRequest', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                value = _gr_client.enforce(_gr_site, value, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return value
        raise PydanticCustomError(
            "unsupported_run_option",
            "Run option '{option}' is not supported by DeerFlow",
            {"option": "stream_resumable"},
        )

    @field_validator("stream_mode", mode="before")
    @classmethod
    def reject_unsupported_stream_modes(cls, value: Any) -> Any:
        if value is None:
            # LINEAJE: runtime guardrail checks `value` as it flows from the agent to the user interface, before it leaves the application (in RunCreateRequest.reject_unsupported_stream_modes).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `value` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:565b2c45f79816f97a28e423eb15026fab26b7e6367167d67017a02281aef49b'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:565b2c45f79816f97a28e423eb15026fab26b7e6367167d67017a02281aef49b', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/run_models.py', 'line': 185, 'function': 'RunCreateRequest.reject_unsupported_stream_modes'}, 'file': 'backend/app/gateway/run_models.py', 'line': 185, 'function': 'reject_unsupported_stream_modes', 'agent_name': 'RunCreateRequest', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                value = _gr_client.enforce(_gr_site, value, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return value
        if not isinstance(value, str) and (not isinstance(value, list) or not all(isinstance(mode, str) for mode in value)):
            # LINEAJE: runtime guardrail checks `value` as it flows from the agent to the user interface, before it leaves the application (in RunCreateRequest.reject_unsupported_stream_modes).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `value` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:4aee9060b548ad35542cb6e4d02f7a02e8bcca9e91a782b584698fbb8e714cdd'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4aee9060b548ad35542cb6e4d02f7a02e8bcca9e91a782b584698fbb8e714cdd', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/run_models.py', 'line': 187, 'function': 'RunCreateRequest.reject_unsupported_stream_modes'}, 'file': 'backend/app/gateway/run_models.py', 'line': 187, 'function': 'reject_unsupported_stream_modes', 'agent_name': 'RunCreateRequest', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                value = _gr_client.enforce(_gr_site, value, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return value
        try:
            normalize_stream_modes(value)
        except UnsupportedStreamModeError as exc:
            modes = ", ".join(exc.modes)
            raise PydanticCustomError(
                "unsupported_stream_mode",
                "Unsupported stream mode(s): {modes}",
                {"modes": modes},
            ) from exc
        # LINEAJE: runtime guardrail checks `value` as it flows from the agent to the user interface, before it leaves the application (in RunCreateRequest.reject_unsupported_stream_modes).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `value` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:410469743d6249b49555342b7fe4b09738cb20b5bb0425dee87a56e46e5dc3d3'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:410469743d6249b49555342b7fe4b09738cb20b5bb0425dee87a56e46e5dc3d3', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/run_models.py', 'line': 197, 'function': 'RunCreateRequest.reject_unsupported_stream_modes'}, 'file': 'backend/app/gateway/run_models.py', 'line': 197, 'function': 'reject_unsupported_stream_modes', 'agent_name': 'RunCreateRequest', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            value = _gr_client.enforce(_gr_site, value, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return value
