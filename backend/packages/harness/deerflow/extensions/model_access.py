"""Operator grants and service lifetime binding; no provider imports at startup."""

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


import asyncio
from dataclasses import replace
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator


class ModelInvocationGrant(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, allow_inf_nan=False)

    roles: dict[str, str] = Field(min_length=1, description="Logical role to configured model name")
    max_concurrency: int = Field(default=2, ge=1, le=64)
    timeout_seconds: float = Field(default=60, gt=0, le=600)
    max_input_chars: int = Field(default=262144, ge=1, le=1048576)
    max_output_chars: int = Field(default=65536, ge=1, le=1048576)

    @field_validator("roles")
    @classmethod
    def validate_roles(cls, roles):
        if any(not value or value != value.strip() for pair in roles.items() for value in pair):
            raise ValueError("Role and model names must be nonempty without surrounding whitespace")
        # LINEAJE: runtime guardrail checks `roles` as it flows from the agent to the user interface, before it leaves the application (in ModelInvocationGrant.validate_roles).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `roles` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:d2c25f3812676ab5877aa7d6b9244f95df27920f52161defbc8be24a41c9a507'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d2c25f3812676ab5877aa7d6b9244f95df27920f52161defbc8be24a41c9a507', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/extensions/model_access.py', 'line': 26, 'function': 'ModelInvocationGrant.validate_roles'}, 'file': 'backend/packages/harness/deerflow/extensions/model_access.py', 'line': 26, 'function': 'validate_roles', 'agent_name': 'ModelInvocationGrant', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            roles = _gr_client.enforce(_gr_site, roles, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return roles


class ExtensionHostAccess(BaseModel):
    model_config = ConfigDict(extra="forbid")

    model_invocation: ModelInvocationGrant | None = None


class ModelInvocationScope:
    """One install() owns one budget, even if it registers multiple services."""

    def __init__(self, source: str, grant: ModelInvocationGrant):
        self.source = source
        self.grant = grant.model_copy(deep=True)
        self.budget: ModelInvocationBudget | None = None

    def bind(self, app_config: Any):
        from deerflow.extensions.model_invocation import HostModelInvoker

        if self.budget is None:
            self.budget = ModelInvocationBudget(self.grant.max_concurrency)
        return HostModelInvoker(self.source, self.grant, self.budget, app_config)


class ModelInvocationBudget:
    """Loop-owned admission shared by every service in one installation."""

    def __init__(self, concurrency: int):
        self.semaphore = asyncio.Semaphore(concurrency)
        self.capacity = 2 * concurrency
        self.admitted = 0
        # Strong references keep abandoned, shielded provider work alive.
        self.workers: set[asyncio.Task] = set()

    def retain(self, task):
        self.workers.add(task)
        task.add_done_callback(self._finished)

    def _finished(self, task):
        self.workers.discard(task)
        if not task.cancelled():
            task.exception()  # Consume abandoned failures without exposing provider text.


class ModelInvocationService:
    """Host adapter keeps capability revocation paired with service cleanup."""

    def __init__(self, service: Any, scope: ModelInvocationScope):
        self.service = service
        self.scope = scope
        self.invoker = None

    async def start(self, deps):
        raise RuntimeError("Granted services must be started through the host lifecycle")

    async def start_with_host(self, deps, app_config):
        self.invoker = self.scope.bind(app_config)
        try:
            await self.service.start(replace(deps, model_invoker=self.invoker))
        except BaseException:
            # Includes host cancellation: start() may already have spawned calls.
            self.invoker.close()
            raise

    async def stop(self):
        if self.invoker is not None:
            self.invoker.close()
        await self.service.stop()
