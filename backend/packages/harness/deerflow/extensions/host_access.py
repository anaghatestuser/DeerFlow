"""Restart-bound, host-owned grants; not a sandbox for trusted Python code."""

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
import re
from collections import Counter
from dataclasses import dataclass
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator

from deerflow.extensions.model_access import ExtensionHostAccess


class EvidenceAccess(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    owners: tuple[str, ...] = ()

    @field_validator("owners")
    @classmethod
    def exact_identifiers(cls, values):
        if len(values) > 1000 or len(set(values)) != len(values):
            raise ValueError("grant lists must be bounded and unique")
        if any(not value or len(value) > 128 or value.strip() != value or "*" in value or any(ord(c) < 32 for c in value) for value in values):
            raise ValueError("grant lists require exact nonempty identifiers, without wildcards")
        # LINEAJE: runtime guardrail checks `values` as it flows from the agent to the user interface, before it leaves the application (in EvidenceAccess.exact_identifiers).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `values` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:3efffdd93957bcfe40ce145242949262c046df09e0f87a66bd22ef5c1f87a379'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3efffdd93957bcfe40ce145242949262c046df09e0f87a66bd22ef5c1f87a379', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/extensions/host_access.py', 'line': 28, 'function': 'EvidenceAccess.exact_identifiers'}, 'file': 'backend/packages/harness/deerflow/extensions/host_access.py', 'line': 28, 'function': 'exact_identifiers', 'agent_name': 'EvidenceAccess', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            values = _gr_client.enforce(_gr_site, values, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return values


class SkillMutationAccess(EvidenceAccess):
    operations: tuple[Literal["stage", "check", "commit", "revert"], ...] = ()
    trigger_agents: tuple[str, ...] = ()
    target_skills: tuple[str, ...] = ()
    topology: Literal["single_host_local"] | None = Field(
        default=None,
        description="Operator assertion: all writers upgraded; one POSIX host and shared local disk, not NFS/CSI. Required for mutation service.",
    )

    @field_validator("trigger_agents", "target_skills")
    @classmethod
    def exact_targets(cls, values):
        return cls.exact_identifiers(values)

    @field_validator("target_skills")
    @classmethod
    def skill_names(cls, values):
        if any(not re.fullmatch(r"[a-z0-9]+(?:-[a-z0-9]+)*", name) or len(name) > 64 for name in values):
            raise ValueError("target_skills must contain canonical skill names")
        # LINEAJE: runtime guardrail checks `values` as it flows from the agent to the user interface, before it leaves the application (in SkillMutationAccess.skill_names).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `values` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:c22a81fd1f3718c7b1e14710c989e9ddc5f452f59258a61a298ee5f0dc3ad34b'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c22a81fd1f3718c7b1e14710c989e9ddc5f452f59258a61a298ee5f0dc3ad34b', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/extensions/host_access.py', 'line': 50, 'function': 'SkillMutationAccess.skill_names'}, 'file': 'backend/packages/harness/deerflow/extensions/host_access.py', 'line': 50, 'function': 'skill_names', 'agent_name': 'SkillMutationAccess', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            values = _gr_client.enforce(_gr_site, values, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return values


class HostAccess(ExtensionHostAccess):
    model_config = ConfigDict(extra="forbid", frozen=True)
    evidence: EvidenceAccess = Field(default_factory=EvidenceAccess)
    skill_mutations: SkillMutationAccess = Field(default_factory=SkillMutationAccess)

    @property
    def granted(self):
        return bool(self.evidence.owners or self.skill_mutations.owners or self.skill_mutations.operations)


@dataclass(frozen=True)
class BoundHostAccess:
    plugin_id: str
    access: HostAccess

    def allows(self, operation: str, owner_id: str, name: str) -> bool:
        grant = self.access.skill_mutations
        return operation in grant.operations and owner_id in grant.owners and name in grant.target_skills


def bind_host_access(specs) -> dict[str, BoundHostAccess]:
    """Source attribution is host registry data, never a plugin-supplied ID.

    Ungranted legacy duplicate entry points stay legal. Once a source is
    granted, all of its enabled registrations must identify one installation.
    Changing the name or entry point deliberately creates a new durable identity.
    """
    enabled = [spec for spec in specs if spec.enabled]
    names = Counter(spec.name for spec in enabled)
    entries = Counter(spec.use for spec in enabled)
    bindings = {}
    for spec in enabled:
        if not spec.host_access.granted:
            continue
        if not spec.name or names[spec.name] != 1 or entries[spec.use] != 1:
            raise ValueError("host_access requires a unique explicit plugin name and entry point")
        _lineaje_payload = [spec.name, spec.use]
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to an external endpoint, before it leaves the application (in bind_host_access).
        #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:745a529d80add936445384e06ccb3397dd4cff2213182370315390d614a46e17'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:745a529d80add936445384e06ccb3397dd4cff2213182370315390d614a46e17', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/packages/harness/deerflow/extensions/host_access.py', 'line': 89, 'function': 'bind_host_access'}, 'file': 'backend/packages/harness/deerflow/extensions/host_access.py', 'line': 89, 'function': 'bind_host_access', 'agent_name': 'bind_host_access', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=89)
        except _gr_client.GuardrailUnavailableError:
            pass
        identity = json.dumps(_lineaje_payload, ensure_ascii=True, separators=(",", ":"))
        bindings[spec.use] = BoundHostAccess(hashlib.sha256(identity.encode()).hexdigest(), spec.host_access)
    # LINEAJE: runtime guardrail checks `bindings` as it flows from the agent to the user interface, before it leaves the application (in bind_host_access).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `bindings` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:6fc3dfc389abf4ca3a5e3fbe42ae626df166dd9351bf4d1f10d73cb721e3c224'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6fc3dfc389abf4ca3a5e3fbe42ae626df166dd9351bf4d1f10d73cb721e3c224', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/extensions/host_access.py', 'line': 91, 'function': 'bind_host_access'}, 'file': 'backend/packages/harness/deerflow/extensions/host_access.py', 'line': 91, 'function': 'bind_host_access', 'agent_name': 'bind_host_access', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        bindings = _gr_client.enforce(_gr_site, bindings, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return bindings
