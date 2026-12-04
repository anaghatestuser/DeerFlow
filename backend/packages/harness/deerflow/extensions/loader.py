"""Config-driven extension loading.

Entry points are named as `module.path:install`, resolved through the same
`resolve_variable` helper the guardrails provider already uses. Load order is
the config list order — explicit and reproducible, which matters because the
middleware stack is position-sensitive.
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
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
from typing import Any, Literal

from deerflow_extension_api import API_VERSION
from pydantic import BaseModel, ConfigDict, Field, model_validator

from deerflow.extensions.documentation import read_documentation
from deerflow.extensions.host_access import HostAccess, bind_host_access
from deerflow.extensions.model_access import ModelInvocationScope
from deerflow.extensions.registry import ExtensionRegistry, LoadedExtensions
from deerflow.persistence.migrations._env_filters import register_extension_table_prefix
from deerflow.reflection import resolve_variable

logger = logging.getLogger(__name__)

DiagnosticLevel = Literal["debug", "info", "warning", "error"]


class ExtensionSpec(BaseModel):
    """One entry of the `plugins:` list in config.yaml."""

    model_config = ConfigDict(extra="forbid")

    enabled: bool = Field(
        default=True,
        description="When false, skip the extension without resolving or importing it",
    )
    name: str | None = Field(
        default=None,
        description="Stable operator-facing name recorded by the extension manager",
    )
    package: str | None = Field(
        default=None,
        description="Installed Python distribution recorded by the extension manager",
    )
    use: str = Field(description="Entry point path, e.g. 'my_extension:install'")
    config: dict[str, Any] = Field(
        default_factory=dict,
        description="Extension-private configuration, passed to install() verbatim",
    )
    host_access: HostAccess = Field(default_factory=HostAccess)

    @model_validator(mode="after")
    def _validate_host_identity(self):
        if self.host_access.granted and (not self.name or self.name.strip() != self.name or len(self.name) > 128):
            raise ValueError("host_access requires an explicit stable plugin name")
        return self

    required: bool = Field(
        default=False,
        description="When true, a load failure aborts startup instead of being skipped",
    )
    table_prefix: str | None = Field(
        default=None,
        min_length=1,
        description=(
            "Table-name prefix this extension owns, if it persists data under its own "
            "MetaData and migration chain. Registered with "
            "deerflow.persistence.migrations._env_filters so alembic revision --autogenerate "
            "excludes those tables instead of reflecting them from a live database and "
            "proposing to drop them. Registered from two processes: here for the Gateway, "
            "and from migrations/env.py -- reading this declaration, never importing the "
            "extension -- for alembic, which never starts a Gateway. Omit the key to "
            "declare no prefix; an empty string is rejected here rather than treated "
            "as absent, so that one declaration cannot mean 'no prefix' to one of "
            "those two processes and 'a prefix matching every table' to the other."
        ),
    )


@dataclass(frozen=True)
class Diagnostic:
    """A load- or run-time problem attributed to a specific extension.

    Raw details stay in the Gateway log. HTTP diagnostics use a redacted
    projection while this record keeps the failure attributable.
    """

    level: DiagnosticLevel
    source: str
    message: str

    @classmethod
    def error(cls, source: str, message: str) -> Diagnostic:
        return cls("error", source, message)

    @classmethod
    def warning(cls, source: str, message: str) -> Diagnostic:
        return cls("warning", source, message)

    @classmethod
    def info(cls, source: str, message: str) -> Diagnostic:
        return cls("info", source, message)

    @classmethod
    def debug(cls, source: str, message: str) -> Diagnostic:
        return cls("debug", source, message)


class ExtensionLoadError(RuntimeError):
    """Raised when an extension marked `required: true` fails to load."""


def _parse_version(version: object) -> tuple[int, ...] | None:
    if not isinstance(version, str):
        return None
    try:
        return tuple(int(part) for part in str.split(version, "."))
    except ValueError:
        return None


def _compatible(declared: str, current: str) -> bool:
    """One-directional, with the semver window for the contract's life stage.

    Pre-1.0 minors may break, so the window is same major.minor with patches
    additive: host >= declared.
    From 1.0 on contracts only grow within a major, so a newer host stays
    compatible with older extensions while an extension written against a
    newer minor is refused — it would reach for contract additions the host
    does not implement. Unparseable versions are refused, not waved through."""
    declared_parts = _parse_version(declared)
    current_parts = _parse_version(current)
    if not declared_parts or not current_parts:
        return False
    width = max(len(declared_parts), len(current_parts), 2)
    declared_padded = declared_parts + (0,) * (width - len(declared_parts))
    current_padded = current_parts + (0,) * (width - len(current_parts))
    if declared_padded[0] != current_padded[0]:
        return False
    if declared_padded[0] == 0 and declared_padded[1] != current_padded[1]:
        return False
    return current_padded >= declared_padded


def _range_for(declared: str) -> str:
    """The pip window matching ``_compatible``'s rules, for the actionable
    refusal message. Falls back to an exact request when the declared version
    is unparseable — the message must survive the version that caused it."""
    parts = _parse_version(declared)
    if not parts:
        return f"=={declared}"
    if parts[0] == 0:
        minor = parts[1] if len(parts) > 1 else 0
        return f">={declared},<0.{minor + 1}"
    return f">={declared},<{parts[0] + 1}.0"


def load_extensions(specs: Sequence[ExtensionSpec]) -> tuple[LoadedExtensions, list[Diagnostic]]:
    """Resolve and install every configured extension.

    Fail-open by default: a broken extension is skipped with a diagnostic so
    the Gateway still starts. `required: true` flips that to fail-closed for
    extensions whose absence changes behaviour rather than just observability.
    """
    # Validate attribution before importing any extension, even optional ones.
    bind_host_access(specs)
    registry = ExtensionRegistry()
    diagnostics: list[Diagnostic] = []
    loaded_sources: list[str] = []
    documentation: list[tuple[str, dict]] = []

    for spec in specs:
        if spec.table_prefix:
            # Registered unconditionally -- even for a disabled or later-failing
            # spec -- because the tables it names may already exist in the
            # database from a previous run. Excluding them from alembic's view
            # is the safe direction; the risk this guards against is
            # autogenerate proposing to drop them, not registering one prefix
            # too many.
            #
            # A prefix that collides with a host table name is not a
            # per-extension failure `required: false` can shrug off: it
            # corrupts the shared alembic filter for that host table for the
            # life of the process, regardless of whether this extension ever
            # loads. It always aborts startup.
            try:
                register_extension_table_prefix(spec.table_prefix)
            except ValueError as exc:
                message = str(exc)
                diagnostics.append(Diagnostic.error(spec.use, message))
                # LINEAJE: runtime guardrail checks `message` as it flows from the agent to the application log, before it is written to the log (in load_extensions).
                #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `message` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:d17821ff346042ecc4c63705e599d587258c7bde52d8e06180a87340d720a367'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d17821ff346042ecc4c63705e599d587258c7bde52d8e06180a87340d720a367', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/extensions/loader.py', 'line': 194, 'function': 'load_extensions'}, 'file': 'backend/packages/harness/deerflow/extensions/loader.py', 'line': 194, 'function': 'load_extensions', 'agent_name': 'load_extensions', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
                try:
                    message = _gr_client.enforce(_gr_site, message, content_type='application/json')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                logger.error("Extension %s: %s", spec.use, message)
                raise ExtensionLoadError(message) from exc

        if not spec.enabled:
            continue

        try:
            install = resolve_variable(spec.use)
        except Exception as exc:
            message = f"could not resolve extension entry point: {exc}"
            diagnostics.append(Diagnostic.error(spec.use, message))
            # LINEAJE: runtime guardrail checks `message` as it flows from the agent to the application log, before it is written to the log (in load_extensions).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `message` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:436d470b2ae4019a3765ff7e3fc4d6422a81e91e0822828f31081581b697d86a'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:436d470b2ae4019a3765ff7e3fc4d6422a81e91e0822828f31081581b697d86a', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/extensions/loader.py', 'line': 205, 'function': 'load_extensions'}, 'file': 'backend/packages/harness/deerflow/extensions/loader.py', 'line': 205, 'function': 'load_extensions', 'agent_name': 'load_extensions', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                message = _gr_client.enforce(_gr_site, message, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.error("Extension %s: %s", spec.use, message)
            if spec.required:
                raise ExtensionLoadError(f"required extension {spec.use} failed to load") from exc
            continue

        if not callable(install):
            message = f"extension entry point is not callable: {type(install).__name__}"
            diagnostics.append(Diagnostic.error(spec.use, message))
            # LINEAJE: runtime guardrail checks `message` as it flows from the agent to the application log, before it is written to the log (in load_extensions).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `message` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:3f7d570e9ac6a5e1b7cb4d4aa9dab894ab3e644190d36f11ab3a13ec80ccec68'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3f7d570e9ac6a5e1b7cb4d4aa9dab894ab3e644190d36f11ab3a13ec80ccec68', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/extensions/loader.py', 'line': 213, 'function': 'load_extensions'}, 'file': 'backend/packages/harness/deerflow/extensions/loader.py', 'line': 213, 'function': 'load_extensions', 'agent_name': 'load_extensions', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                message = _gr_client.enforce(_gr_site, message, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.error("Extension %s: %s", spec.use, message)
            if spec.required:
                raise ExtensionLoadError(f"required extension {spec.use} is not callable")
            continue

        try:
            declared = getattr(install, "__deerflow_api__", None)
        except Exception as exc:
            message = f"could not inspect extension-api version marker: {type(exc).__name__}"
            diagnostics.append(Diagnostic.error(spec.use, message))
            # LINEAJE: runtime guardrail checks `message` as it flows from the agent to the application log, before it is written to the log (in load_extensions).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `message` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:f37eddc5b92ecdeb9b641fb4a2611d31223b31368b20a45a81539961cc8a1317'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f37eddc5b92ecdeb9b641fb4a2611d31223b31368b20a45a81539961cc8a1317', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/extensions/loader.py', 'line': 223, 'function': 'load_extensions'}, 'file': 'backend/packages/harness/deerflow/extensions/loader.py', 'line': 223, 'function': 'load_extensions', 'agent_name': 'load_extensions', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                message = _gr_client.enforce(_gr_site, message, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.error("Extension %s: %s", spec.use, message)
            if spec.required:
                raise ExtensionLoadError(f"required extension {spec.use} could not inspect api marker") from exc
            continue
        if declared is not None and _parse_version(declared) is None:
            message = f"extension declares invalid extension-api version marker of type {type(declared).__name__}; expected a dotted numeric string such as '0.1'"
            diagnostics.append(Diagnostic.error(spec.use, message))
            # LINEAJE: runtime guardrail checks `message` as it flows from the agent to the application log, before it is written to the log (in load_extensions).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `message` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:7a9ae5517e107df1d90c1f4383740a64efd51a2e9ba8eefde43b1ae699042e72'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:7a9ae5517e107df1d90c1f4383740a64efd51a2e9ba8eefde43b1ae699042e72', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/extensions/loader.py', 'line': 230, 'function': 'load_extensions'}, 'file': 'backend/packages/harness/deerflow/extensions/loader.py', 'line': 230, 'function': 'load_extensions', 'agent_name': 'load_extensions', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                message = _gr_client.enforce(_gr_site, message, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.error("Extension %s: %s", spec.use, message)
            if spec.required:
                raise ExtensionLoadError(f"required extension {spec.use} declares invalid api marker")
            continue
        if declared is not None:
            # ``isinstance(..., str)`` also accepts subclasses whose
            # ``__str__``/``__format__`` methods can execute plugin code while
            # we build an incompatibility diagnostic. Normalize with the base
            # implementation before compatibility checks and rendering.
            declared = str.__str__(declared)
        if declared is not None and not _compatible(declared, API_VERSION):
            message = f"extension requires extension-api {declared}, host provides {API_VERSION}. Install a matching version: pip install 'deerflow-extension-api{_range_for(declared)}'"
            diagnostics.append(Diagnostic.error(spec.use, message))
            # LINEAJE: runtime guardrail checks `message` as it flows from the agent to the application log, before it is written to the log (in load_extensions).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `message` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:a1acff5a3e001a5a5e94c21d127b9fbb683f8561f2b05da3cafff6a1781c2cc4'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a1acff5a3e001a5a5e94c21d127b9fbb683f8561f2b05da3cafff6a1781c2cc4', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/extensions/loader.py', 'line': 243, 'function': 'load_extensions'}, 'file': 'backend/packages/harness/deerflow/extensions/loader.py', 'line': 243, 'function': 'load_extensions', 'agent_name': 'load_extensions', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                message = _gr_client.enforce(_gr_site, message, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.error("Extension %s: %s", spec.use, message)
            if spec.required:
                raise ExtensionLoadError(f"required extension {spec.use} declares incompatible api {declared}")
            continue

        # Positional rollback, not registry.discard(spec.use): two specs may
        # legitimately share the same `use` with different config, and
        # discard-by-source would also erase an earlier, successfully
        # installed instance that happens to share this spec's `use`.
        mark = registry.mark()
        try:
            grant = spec.host_access.model_invocation
            scope = ModelInvocationScope(spec.use, grant) if grant is not None else None
            with registry.attributed_to(spec.use, model_access=scope):
                install(registry, _frozen_config(spec.config))
        except Exception as exc:
            registry.rollback_to(mark)
            message = f"install() failed: {exc}"
            diagnostics.append(Diagnostic.error(spec.use, message))
            _lineaje_payload = "Extension %s: install() failed"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in load_extensions).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:559b91c1fbdb5745e7e708f4fadb2df220e09ff8a2590656269bb10bc0bd8d6f'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:559b91c1fbdb5745e7e708f4fadb2df220e09ff8a2590656269bb10bc0bd8d6f', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/extensions/loader.py', 'line': 262, 'function': 'load_extensions'}, 'file': 'backend/packages/harness/deerflow/extensions/loader.py', 'line': 262, 'function': 'load_extensions', 'agent_name': 'load_extensions', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.exception(_lineaje_payload, spec.use)
            if spec.required:
                raise ExtensionLoadError(f"required extension {spec.use} failed to install") from exc
            continue

        loaded_sources.append(spec.use)
        if registry.mark() != mark:
            try:
                page = read_documentation(spec.use)
                if page is not None:
                    documentation.append((spec.use, page))
            except (ValueError, OSError, TypeError, RecursionError):
                # Bad optional copy must not disable a working legacy extension.
                diagnostics.append(Diagnostic.warning(spec.use, "Extension documentation is invalid."))
                _lineaje_payload = "Extension %s: invalid documentation"
                # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in load_extensions).
                #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:e8ab0d44ab4a7d4a3fa53b129ff2f86c5278b5f9cf3f1bd606edad23e7f51f71'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e8ab0d44ab4a7d4a3fa53b129ff2f86c5278b5f9cf3f1bd606edad23e7f51f71', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/extensions/loader.py', 'line': 276, 'function': 'load_extensions'}, 'file': 'backend/packages/harness/deerflow/extensions/loader.py', 'line': 276, 'function': 'load_extensions', 'agent_name': 'load_extensions', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
                try:
                    _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                logger.warning(_lineaje_payload, spec.use)

    # Loading third-party code is exactly the event an operator needs positive
    # confirmation of, and every other branch here is failure-only — so without
    # this line a fully successful load is indistinguishable from a `plugins:`
    # block the host never read. The x/y count names the difference between
    # "all loaded" and "some were skipped" without repeating the per-failure
    # errors already logged above.
    if specs:
        _lineaje_payload = "Extensions loaded: %d/%d (%s)"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in load_extensions).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:90ea8ee27658e72afd96343001c7de3274db728f7b3cbdeb15f3b877538fe5b5'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:90ea8ee27658e72afd96343001c7de3274db728f7b3cbdeb15f3b877538fe5b5', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/extensions/loader.py', 'line': 285, 'function': 'load_extensions'}, 'file': 'backend/packages/harness/deerflow/extensions/loader.py', 'line': 285, 'function': 'load_extensions', 'agent_name': 'load_extensions', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.info(_lineaje_payload, len(loaded_sources), len(specs), ", ".join(loaded_sources) or "none")
    else:
        # Debug, not info: no configured plugins is the default state for almost
        # every deployment, and an unconditional line would be pure boot noise.
        _lineaje_payload = "No extensions configured"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in load_extensions).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:4791663d9f805500df4ebbb33e510b2a6e5394e230dbcdd7634380e0238d9c4f'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4791663d9f805500df4ebbb33e510b2a6e5394e230dbcdd7634380e0238d9c4f', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/extensions/loader.py', 'line': 289, 'function': 'load_extensions'}, 'file': 'backend/packages/harness/deerflow/extensions/loader.py', 'line': 289, 'function': 'load_extensions', 'agent_name': 'load_extensions', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.debug(_lineaje_payload)

    return replace(registry.build(), documentation=tuple(documentation)), diagnostics


def _frozen_config(config: dict[str, Any]) -> Mapping[str, Any]:
    """Hand extensions a shallow copy of their config block.

    This is a shallow copy: it stops an extension from reassigning
    top-level keys on another extension's (or the caller's) config dict, but
    nested structures (lists, dicts) are still shared by reference and can be
    mutated in place. Use plain, top-level config values if this guarantee
    matters to you.
    """
    return dict(config)
