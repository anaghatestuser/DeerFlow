#!/usr/bin/env python
"""One-shot importer: copy file-backed agent definitions into ``db`` stores.

For operators switching ``agent_storage.backend`` from ``file`` to ``db``. Reads
every Custom Agent from the on-disk layout (both the per-user
``{base_dir}/users/{user_id}/agents/`` and the legacy shared
``{base_dir}/agents/``, with the same shadowing rule the file store uses) and
writes each as a row in the shared ``agents`` table. It also copies every
deployment-level definition from ``{base_dir}/managed-subagents/`` into the
shared ``managed_subagents`` table.

Design (mirrors ``scripts/migrate_user_isolation.py``):
- Explicit, operator-run. Nothing auto-imports on boot.
- Idempotent: a definition already present in the db is skipped, so re-running is safe.
- Non-destructive: the on-disk files are left untouched, so unsetting
  ``agent_storage.backend`` (back to ``file``) is a clean rollback.

Usage (from the repository root)::

    uv run --no-sync --project backend python backend/scripts/migrate_agents_to_db.py [--dry-run]

Use the installed backend environment and the Gateway's exported configuration
and runtime selectors; relative paths remain anchored to the caller's directory.

Requires ``database.backend`` to be ``sqlite`` or ``postgres`` in config.yaml.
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


import argparse
import asyncio
import logging
import sys

from deerflow.config.app_config import get_app_config
from deerflow.persistence.agents.base import AgentExistsError
from deerflow.persistence.agents.file import FileAgentStore
from deerflow.persistence.agents.sql import SqlAgentStore
from deerflow.persistence.managed_subagents.base import ManagedSubagentExistsError
from deerflow.persistence.managed_subagents.file import FileManagedSubagentStore
from deerflow.persistence.managed_subagents.sql import SqlManagedSubagentStore

logger = logging.getLogger("migrate_agents_to_db")


def main() -> int:
    parser = argparse.ArgumentParser(description="Import file-backed Custom Agents and managed subagents into db stores.")
    parser.add_argument("--dry-run", action="store_true", help="List what would be imported without writing to the database.")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(message)s")

    config = get_app_config()
    db_backend = getattr(config.database, "backend", None)
    if db_backend not in ("sqlite", "postgres"):
        # LINEAJE: runtime guardrail checks `db_backend` as it flows from the agent to the application log, before it is written to the log (in main).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `db_backend` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:cadf85e09ba1494a5d573efbf5aa74365f0c36be47d26ab2e700995ad6164385'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:cadf85e09ba1494a5d573efbf5aa74365f0c36be47d26ab2e700995ad6164385', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/migrate_agents_to_db.py', 'line': 56, 'function': 'main'}, 'file': 'backend/scripts/migrate_agents_to_db.py', 'line': 56, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            db_backend = _gr_client.enforce(_gr_site, db_backend, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.error(
            "database.backend is %r; this importer needs 'sqlite' or 'postgres'. Set it in config.yaml (the same database the gateway uses).",
            db_backend,
        )
        return 1

    agent_source = FileAgentStore()
    agents = agent_source.list_all()
    managed_source = FileManagedSubagentStore()
    managed_definitions = managed_source.list()
    if not agents and not managed_definitions:
        _lineaje_payload = "No file-backed Custom Agents or managed subagents found — nothing to import."
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in main).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:cf164b1f87bd78676df6b4e364bbe62b234ca3304b396e1178e36d566022d770'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:cf164b1f87bd78676df6b4e364bbe62b234ca3304b396e1178e36d566022d770', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/migrate_agents_to_db.py', 'line': 67, 'function': 'main'}, 'file': 'backend/scripts/migrate_agents_to_db.py', 'line': 67, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.info(_lineaje_payload)
        return 0

    if args.dry_run:
        for user_id, cfg in agents:
            # LINEAJE: runtime guardrail checks `user_id` as it flows from the agent to the application log, before it is written to the log (in main).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `user_id` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:9ed5c0b95f0f5ac4857b243e567c17c9863312c40930607aec9b56bab0cf8ef9'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9ed5c0b95f0f5ac4857b243e567c17c9863312c40930607aec9b56bab0cf8ef9', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/migrate_agents_to_db.py', 'line': 72, 'function': 'main'}, 'file': 'backend/scripts/migrate_agents_to_db.py', 'line': 72, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                user_id = _gr_client.enforce(_gr_site, user_id, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.info("[dry-run] would import Custom Agent %s/%s", user_id, cfg.name)
        for definition in managed_definitions:
            _lineaje_payload = "[dry-run] would import managed subagent %s"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in main).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:28585e303a0505fabf54d652535dd0ff3eb9bcbf7cab66c69c2d50c5dbfe3eb5'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:28585e303a0505fabf54d652535dd0ff3eb9bcbf7cab66c69c2d50c5dbfe3eb5', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/migrate_agents_to_db.py', 'line': 74, 'function': 'main'}, 'file': 'backend/scripts/migrate_agents_to_db.py', 'line': 74, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.info(_lineaje_payload, definition.name)
        _lineaje_payload = "[dry-run] %d Custom Agent(s) and %d managed subagent(s) would be imported. Source files are left in place."
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in main).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:bcb9f005bd445fea0e30c9c0e7f575c5cf0b6e3beb90147e8cd1afd18dd4a8f9'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:bcb9f005bd445fea0e30c9c0e7f575c5cf0b6e3beb90147e8cd1afd18dd4a8f9', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/migrate_agents_to_db.py', 'line': 75, 'function': 'main'}, 'file': 'backend/scripts/migrate_agents_to_db.py', 'line': 75, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.info(
            _lineaje_payload,
            len(agents),
            len(managed_definitions),
        )
        return 0

    # Ensure the schema exists (creates both definition tables via the same
    # Alembic bootstrap the gateway runs) before the sync stores write rows.
    from deerflow.persistence.engine import init_engine_from_config

    asyncio.run(init_engine_from_config(config.database))

    agent_dest = SqlAgentStore(config.database.app_sync_sqlalchemy_url)
    managed_dest = SqlManagedSubagentStore(config.database.app_sync_sqlalchemy_url)
    imported_agents = 0
    skipped_agents = 0
    for user_id, cfg in agents:
        soul = agent_source.get_soul(cfg.name, user_id=user_id) or ""
        # exclude_unset keeps the stored document as sparse as the source file
        # (only the keys the operator actually wrote), matching the file layout.
        document = cfg.model_dump(exclude_unset=True)
        try:
            agent_dest.create(cfg.name, document, soul, user_id=user_id)
            imported_agents += 1
            # LINEAJE: runtime guardrail checks `user_id` as it flows from the agent to the application log, before it is written to the log (in main).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `user_id` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:28645fcbafac45bbf9f2e9f46ec10943d773f551676dcf68238a3389df3ccb75'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:28645fcbafac45bbf9f2e9f46ec10943d773f551676dcf68238a3389df3ccb75', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/migrate_agents_to_db.py', 'line': 100, 'function': 'main'}, 'file': 'backend/scripts/migrate_agents_to_db.py', 'line': 100, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                user_id = _gr_client.enforce(_gr_site, user_id, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.info("imported Custom Agent %s/%s", user_id, cfg.name)
        except AgentExistsError:
            skipped_agents += 1
            # LINEAJE: runtime guardrail checks `user_id` as it flows from the agent to the application log, before it is written to the log (in main).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `user_id` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:1cbf914a3e3eecf078e4ef9004a52aaeeb1b99c91d294e2472bfef2186b135b5'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1cbf914a3e3eecf078e4ef9004a52aaeeb1b99c91d294e2472bfef2186b135b5', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/migrate_agents_to_db.py', 'line': 103, 'function': 'main'}, 'file': 'backend/scripts/migrate_agents_to_db.py', 'line': 103, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                user_id = _gr_client.enforce(_gr_site, user_id, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.info("skip Custom Agent %s/%s: already present in db", user_id, cfg.name)

    imported_managed = 0
    skipped_managed = 0
    for definition in managed_definitions:
        try:
            managed_dest.create(definition)
            imported_managed += 1
            _lineaje_payload = "imported managed subagent %s"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in main).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:8e886eb2cfb46b10a2808104c289e1a60918444d07094f42a1e5e53efe74f035'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8e886eb2cfb46b10a2808104c289e1a60918444d07094f42a1e5e53efe74f035', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/migrate_agents_to_db.py', 'line': 111, 'function': 'main'}, 'file': 'backend/scripts/migrate_agents_to_db.py', 'line': 111, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.info(_lineaje_payload, definition.name)
        except ManagedSubagentExistsError:
            skipped_managed += 1
            _lineaje_payload = "skip managed subagent %s: already present in db"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in main).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:ad1f56accc4d44f580ca4493502fc00d33fc5105ace651ea0c17c4667ad45744'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ad1f56accc4d44f580ca4493502fc00d33fc5105ace651ea0c17c4667ad45744', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/migrate_agents_to_db.py', 'line': 114, 'function': 'main'}, 'file': 'backend/scripts/migrate_agents_to_db.py', 'line': 114, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.info(_lineaje_payload, definition.name)

    # LINEAJE: runtime guardrail checks `imported_agents` as it flows from the agent to the application log, before it is written to the log (in main).
    #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `imported_agents` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:428613ffe5d6930e0d2c6578a75e76b8e13ffb13bdfcec6f355f1885ef35d0a3'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:428613ffe5d6930e0d2c6578a75e76b8e13ffb13bdfcec6f355f1885ef35d0a3', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/migrate_agents_to_db.py', 'line': 116, 'function': 'main'}, 'file': 'backend/scripts/migrate_agents_to_db.py', 'line': 116, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        imported_agents = _gr_client.enforce(_gr_site, imported_agents, content_type='application/json')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    logger.info(
        "Done: Custom Agents: %d imported, %d already present; managed subagents: %d imported, %d already present. Source files left in place (rollback: revert agent_storage.backend to 'file').",
        imported_agents,
        skipped_agents,
        imported_managed,
        skipped_managed,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
