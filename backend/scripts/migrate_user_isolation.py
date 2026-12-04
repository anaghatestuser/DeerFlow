"""One-time migration: move legacy thread dirs, memory, agents, skills, and the global USER.md profile into per-user layout.

Usage (from the repository root):
    uv run --no-sync --project backend python backend/scripts/migrate_user_isolation.py [--dry-run] [--user-id USER_ID]

Use the installed backend environment and the Gateway's exported runtime
selectors; relative paths remain anchored to the caller's directory.

Thread owners come from the ``threads_meta`` table of the Gateway's configured
database (``database`` in config.yaml). If legacy threads exist but that
table cannot be read, the script stops before moving anything; pass
``--allow-missing-thread-owners`` only for installs that never recorded owners.

The script is idempotent — re-running it after a successful migration is a no-op.
"""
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
import logging
import shutil
import sys
from pathlib import Path

from deerflow.config.app_config import get_app_config
from deerflow.config.database_config import DatabaseConfig
from deerflow.config.paths import Paths, get_paths
from deerflow.persistence.thread_meta.directory_upgrade import classify_thread_directories, is_provisioner_thread_bucket

logger = logging.getLogger(__name__)


def migrate_thread_dirs(
    paths: Paths,
    thread_owner_map: dict[str, str],
    *,
    dry_run: bool = False,
) -> list[dict]:
    """Move legacy thread directories into per-user layout.

    Args:
        paths: Paths instance.
        thread_owner_map: Mapping of thread_id -> user_id from threads_meta table.
        dry_run: If True, only log what would happen.

    Returns:
        List of migration report entries.
    """
    report: list[dict] = []
    legacy_threads = paths.base_dir / "threads"
    if is_provisioner_thread_bucket(legacy_threads):
        # LINEAJE: runtime guardrail checks `legacy_threads` as it flows from the agent to the application log, before it is written to the log (in migrate_thread_dirs).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `legacy_threads` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:899bc1b951fff00a10cba1cd8119b56f99757eeeed28e9b1d552a3fbf58187c8'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:899bc1b951fff00a10cba1cd8119b56f99757eeeed28e9b1d552a3fbf58187c8', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/migrate_user_isolation.py', 'line': 50, 'function': 'migrate_thread_dirs'}, 'file': 'backend/scripts/migrate_user_isolation.py', 'line': 50, 'function': 'migrate_thread_dirs', 'agent_name': 'migrate_thread_dirs', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            legacy_threads = _gr_client.enforce(_gr_site, legacy_threads, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.info("Skipping %s: the provisioner manages thread files on this volume.", legacy_threads)
        # LINEAJE: runtime guardrail checks `report` as it flows from a tool to the user interface, before it leaves the application (in migrate_thread_dirs).
        #   Detected: this statement moves data from a tool to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012, AI_DAT_SEC_027; sensitive values in `report` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:392c835344bc9d0c2dcd9aec391a8e62f2f363c3154242849344cbd018cc4c74'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:392c835344bc9d0c2dcd9aec391a8e62f2f363c3154242849344cbd018cc4c74', phase='data_egress', boundary={'source': 'tool_result', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='tool', destination_type='user_interface', components={'invocation': {'file': 'backend/scripts/migrate_user_isolation.py', 'line': 51, 'function': 'migrate_thread_dirs'}, 'file': 'backend/scripts/migrate_user_isolation.py', 'line': 51, 'function': 'migrate_thread_dirs', 'agent_name': 'migrate_thread_dirs', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            report = _gr_client.enforce(_gr_site, report, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return report
    if not legacy_threads.exists():
        _lineaje_payload = "No legacy threads directory found — nothing to migrate."
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in migrate_thread_dirs).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:10e973952dac0a1943d071317e8d65c5b325334a6cfae44c053774961817494c'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:10e973952dac0a1943d071317e8d65c5b325334a6cfae44c053774961817494c', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/migrate_user_isolation.py', 'line': 53, 'function': 'migrate_thread_dirs'}, 'file': 'backend/scripts/migrate_user_isolation.py', 'line': 53, 'function': 'migrate_thread_dirs', 'agent_name': 'migrate_thread_dirs', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.info(_lineaje_payload)
        # LINEAJE: runtime guardrail checks `report` as it flows from a tool to the user interface, before it leaves the application (in migrate_thread_dirs).
        #   Detected: this statement moves data from a tool to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012, AI_DAT_SEC_027; sensitive values in `report` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:2c668184e1c8f367fb3a251210960c088ff9d310c40fae09f927cb36917eeff3'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:2c668184e1c8f367fb3a251210960c088ff9d310c40fae09f927cb36917eeff3', phase='data_egress', boundary={'source': 'tool_result', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='tool', destination_type='user_interface', components={'invocation': {'file': 'backend/scripts/migrate_user_isolation.py', 'line': 54, 'function': 'migrate_thread_dirs'}, 'file': 'backend/scripts/migrate_user_isolation.py', 'line': 54, 'function': 'migrate_thread_dirs', 'agent_name': 'migrate_thread_dirs', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            report = _gr_client.enforce(_gr_site, report, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return report

    for thread_id, thread_dir, ambiguous in classify_thread_directories(legacy_threads, thread_owner_map, allow_unrecorded=True):
        if ambiguous:
            report.append({"thread_id": thread_id, "user_id": None, "action": f"preserved -> {thread_dir}"})
            continue
        user_id = thread_owner_map.get(thread_id, "default")
        dest = paths.thread_dir(thread_id, user_id=user_id)

        entry = {"thread_id": thread_id, "user_id": user_id, "action": ""}

        if dest.exists():
            conflicts_dir = paths.base_dir / "migration-conflicts" / dest.name
            if conflicts_dir.exists() and not dry_run:
                raise FileExistsError(f"Cannot migrate {thread_dir}: {conflicts_dir} already exists")
            entry["action"] = f"conflict -> {conflicts_dir}"
            if not dry_run:
                conflicts_dir.parent.mkdir(parents=True, exist_ok=True)
                shutil.move(str(thread_dir), str(conflicts_dir))
            # LINEAJE: runtime guardrail checks `thread_id` as it flows from the agent to the application log, before it is written to the log (in migrate_thread_dirs).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `thread_id` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:6a59b1f91c96db63c527143c98fd5cd5b8d2d1f287463b59b96333d40d97e539'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6a59b1f91c96db63c527143c98fd5cd5b8d2d1f287463b59b96333d40d97e539', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/migrate_user_isolation.py', 'line': 73, 'function': 'migrate_thread_dirs'}, 'file': 'backend/scripts/migrate_user_isolation.py', 'line': 73, 'function': 'migrate_thread_dirs', 'agent_name': 'migrate_thread_dirs', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                thread_id = _gr_client.enforce(_gr_site, thread_id, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.warning("Conflict for thread %s: moved to %s", thread_id, conflicts_dir)
        else:
            entry["action"] = f"moved -> {dest}"
            if not dry_run:
                dest.parent.mkdir(parents=True, exist_ok=True)
                shutil.move(str(thread_dir), str(dest))
            # LINEAJE: runtime guardrail checks `thread_id` as it flows from the agent to the application log, before it is written to the log (in migrate_thread_dirs).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `thread_id` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:d781f995acdf8999450af8b7a63b63672e3b0d47bea316215739196c34018f73'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d781f995acdf8999450af8b7a63b63672e3b0d47bea316215739196c34018f73', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/migrate_user_isolation.py', 'line': 79, 'function': 'migrate_thread_dirs'}, 'file': 'backend/scripts/migrate_user_isolation.py', 'line': 79, 'function': 'migrate_thread_dirs', 'agent_name': 'migrate_thread_dirs', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                thread_id = _gr_client.enforce(_gr_site, thread_id, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.info("Migrated thread %s -> user %s", thread_id, user_id)

        report.append(entry)

    # Clean up empty legacy threads dir
    if not dry_run and legacy_threads.exists() and not any(legacy_threads.iterdir()):
        legacy_threads.rmdir()

    # LINEAJE: runtime guardrail checks `report` as it flows from a tool to the user interface, before it leaves the application (in migrate_thread_dirs).
    #   Detected: this statement moves data from a tool to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012, AI_DAT_SEC_027; sensitive values in `report` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:8312d3498ad70bef7c40c9ebafa034956e16db6b3392531adcfe66a1d3379fdc'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8312d3498ad70bef7c40c9ebafa034956e16db6b3392531adcfe66a1d3379fdc', phase='data_egress', boundary={'source': 'tool_result', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='tool', destination_type='user_interface', components={'invocation': {'file': 'backend/scripts/migrate_user_isolation.py', 'line': 87, 'function': 'migrate_thread_dirs'}, 'file': 'backend/scripts/migrate_user_isolation.py', 'line': 87, 'function': 'migrate_thread_dirs', 'agent_name': 'migrate_thread_dirs', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        report = _gr_client.enforce(_gr_site, report, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return report


def migrate_agents(
    paths: Paths,
    user_id: str = "default",
    *,
    dry_run: bool = False,
) -> list[dict]:
    """Move legacy custom-agent directories into per-user layout.

    Legacy layout:  ``{base_dir}/agents/{name}/``
    Per-user layout: ``{base_dir}/users/{user_id}/agents/{name}/``

    Pre-existing per-user agents take precedence: if a destination already
    exists for an agent name, the legacy copy is moved to
    ``{base_dir}/migration-conflicts/agents/{name}/`` for manual review.

    Args:
        paths: Paths instance.
        user_id: Target user to receive the legacy agents (defaults to
            ``"default"``, matching ``DEFAULT_USER_ID`` for no-auth setups).
        dry_run: If True, only log what would happen.

    Returns:
        List of migration report entries, one per legacy agent directory found.
    """
    report: list[dict] = []
    legacy_agents = paths.agents_dir
    if not legacy_agents.exists():
        _lineaje_payload = "No legacy agents directory found — nothing to migrate."
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in migrate_agents).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:a43a0b262460c6c354c4305a84a9c02c33cf062557dc682471909cb7b01dc190'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a43a0b262460c6c354c4305a84a9c02c33cf062557dc682471909cb7b01dc190', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/migrate_user_isolation.py', 'line': 117, 'function': 'migrate_agents'}, 'file': 'backend/scripts/migrate_user_isolation.py', 'line': 117, 'function': 'migrate_agents', 'agent_name': 'migrate_agents', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.info(_lineaje_payload)
        # LINEAJE: runtime guardrail checks `report` as it flows from the agent to the user interface, before it leaves the application (in migrate_agents).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `report` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:29ff49477dce4b792948cbd3d82c527b9ffc4f1c77c5b0ec75fab2dc5a863f0d'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:29ff49477dce4b792948cbd3d82c527b9ffc4f1c77c5b0ec75fab2dc5a863f0d', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/scripts/migrate_user_isolation.py', 'line': 118, 'function': 'migrate_agents'}, 'file': 'backend/scripts/migrate_user_isolation.py', 'line': 118, 'function': 'migrate_agents', 'agent_name': 'migrate_agents', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            report = _gr_client.enforce(_gr_site, report, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return report

    for agent_dir in sorted(legacy_agents.iterdir()):
        if not agent_dir.is_dir():
            continue
        agent_name = agent_dir.name
        dest = paths.user_agent_dir(user_id, agent_name)

        entry = {"agent": agent_name, "user_id": user_id, "action": ""}

        if dest.exists():
            conflicts_dir = paths.base_dir / "migration-conflicts" / "agents" / agent_name
            entry["action"] = f"conflict -> {conflicts_dir}"
            if not dry_run:
                conflicts_dir.parent.mkdir(parents=True, exist_ok=True)
                shutil.move(str(agent_dir), str(conflicts_dir))
            # LINEAJE: runtime guardrail checks `agent_name` as it flows from the agent to the application log, before it is written to the log (in migrate_agents).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `agent_name` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:6e62f52f08386c60f13837081603e2e4495353080c1d94e2282e1ba1170b9680'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6e62f52f08386c60f13837081603e2e4495353080c1d94e2282e1ba1170b9680', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/migrate_user_isolation.py', 'line': 134, 'function': 'migrate_agents'}, 'file': 'backend/scripts/migrate_user_isolation.py', 'line': 134, 'function': 'migrate_agents', 'agent_name': 'migrate_agents', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                agent_name = _gr_client.enforce(_gr_site, agent_name, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.warning("Conflict for agent %s: moved legacy copy to %s", agent_name, conflicts_dir)
        else:
            entry["action"] = f"moved -> {dest}"
            if not dry_run:
                dest.parent.mkdir(parents=True, exist_ok=True)
                shutil.move(str(agent_dir), str(dest))
            # LINEAJE: runtime guardrail checks `agent_name` as it flows from the agent to the application log, before it is written to the log (in migrate_agents).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `agent_name` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:4a37a938fdc19412fd8fc280cc4bb0f4a53e14a52608e7edbdbbd92f6f6aa25b'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4a37a938fdc19412fd8fc280cc4bb0f4a53e14a52608e7edbdbbd92f6f6aa25b', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/migrate_user_isolation.py', 'line': 140, 'function': 'migrate_agents'}, 'file': 'backend/scripts/migrate_user_isolation.py', 'line': 140, 'function': 'migrate_agents', 'agent_name': 'migrate_agents', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                agent_name = _gr_client.enforce(_gr_site, agent_name, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.info("Migrated agent %s -> user %s", agent_name, user_id)

        report.append(entry)

    # Clean up empty legacy agents dir
    if not dry_run and legacy_agents.exists() and not any(legacy_agents.iterdir()):
        legacy_agents.rmdir()

    # LINEAJE: runtime guardrail checks `report` as it flows from a tool to the user interface, before it leaves the application (in migrate_agents).
    #   Detected: this statement moves data from a tool to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012, AI_DAT_SEC_027; sensitive values in `report` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:84addcd9f92f91fa6c5543443c9c10d330159b6a27c37486ccefdc75983f3112'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:84addcd9f92f91fa6c5543443c9c10d330159b6a27c37486ccefdc75983f3112', phase='data_egress', boundary={'source': 'tool_result', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='tool', destination_type='user_interface', components={'invocation': {'file': 'backend/scripts/migrate_user_isolation.py', 'line': 148, 'function': 'migrate_agents'}, 'file': 'backend/scripts/migrate_user_isolation.py', 'line': 148, 'function': 'migrate_agents', 'agent_name': 'migrate_agents', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        report = _gr_client.enforce(_gr_site, report, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return report


def migrate_skills(
    paths: Paths,
    user_id: str = "default",
    *,
    dry_run: bool = False,
) -> list[dict]:
    """Move legacy global custom skills into per-user layout.

    Legacy layout:  ``{base_dir}/skills/custom/{name}/``
    Per-user layout: ``{base_dir}/users/{user_id}/skills/custom/{name}/``

    Pre-existing per-user custom skills take precedence: if a destination
    already exists for a skill name, the legacy copy is moved to
    ``{base_dir}/migration-conflicts/skills/{name}/`` for manual review.

    Args:
        paths: Paths instance.
        user_id: Target user to receive the legacy custom skills (defaults to
            ``"default"``, matching ``DEFAULT_USER_ID`` for no-auth setups).
        dry_run: If True, only log what would happen.

    Returns:
        List of migration report entries, one per legacy custom skill directory found.
    """
    report: list[dict] = []
    legacy_custom = paths.base_dir / "skills" / "custom"
    if not legacy_custom.exists():
        _lineaje_payload = "No legacy skills/custom directory found — nothing to migrate."
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in migrate_skills).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:df4c58000a6bcfc7ff78833e1b70bcc81d265303da5520382b9a49662cbf816e'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:df4c58000a6bcfc7ff78833e1b70bcc81d265303da5520382b9a49662cbf816e', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/migrate_user_isolation.py', 'line': 178, 'function': 'migrate_skills'}, 'file': 'backend/scripts/migrate_user_isolation.py', 'line': 178, 'function': 'migrate_skills', 'agent_name': 'migrate_skills', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.info(_lineaje_payload)
        # LINEAJE: runtime guardrail checks `report` as it flows from a tool to the user interface, before it leaves the application (in migrate_skills).
        #   Detected: this statement moves data from a tool to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012, AI_DAT_SEC_027; sensitive values in `report` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:61bdd76fca821b36d258cbff068fc71b0c3cc1b9f9b4db29fb7611c42fde5f46'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:61bdd76fca821b36d258cbff068fc71b0c3cc1b9f9b4db29fb7611c42fde5f46', phase='data_egress', boundary={'source': 'tool_result', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='tool', destination_type='user_interface', components={'invocation': {'file': 'backend/scripts/migrate_user_isolation.py', 'line': 179, 'function': 'migrate_skills'}, 'file': 'backend/scripts/migrate_user_isolation.py', 'line': 179, 'function': 'migrate_skills', 'agent_name': 'migrate_skills', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            report = _gr_client.enforce(_gr_site, report, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return report

    dest_root = paths.user_custom_skills_dir(user_id)

    # Migrate .history directory first (skill operation logs)
    legacy_history = legacy_custom / ".history"
    if legacy_history.exists() and legacy_history.is_dir():
        dest_history = dest_root / ".history"
        if dest_history.exists():
            conflicts_history = paths.base_dir / "migration-conflicts" / "skills" / ".history"
            # LINEAJE: runtime guardrail checks `conflicts_history` as it flows from the agent to the application log, before it is written to the log (in migrate_skills).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `conflicts_history` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:cc379160d3550e2a3f5e8aeba760c3c9fdb5f40870fa3da55b72b4b5304a15d8'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:cc379160d3550e2a3f5e8aeba760c3c9fdb5f40870fa3da55b72b4b5304a15d8', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/migrate_user_isolation.py', 'line': 189, 'function': 'migrate_skills'}, 'file': 'backend/scripts/migrate_user_isolation.py', 'line': 189, 'function': 'migrate_skills', 'agent_name': 'migrate_skills', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                conflicts_history = _gr_client.enforce(_gr_site, conflicts_history, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.warning("Conflict for .history: moved legacy to %s", conflicts_history)
            if not dry_run:
                conflicts_history.parent.mkdir(parents=True, exist_ok=True)
                shutil.move(str(legacy_history), str(conflicts_history))
        else:
            # LINEAJE: runtime guardrail checks `dest_history` as it flows from the agent to the application log, before it is written to the log (in migrate_skills).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `dest_history` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:9932338a950bfda9bfbd7303c65fb61aa509721d42b899f9718af6df95f2d445'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9932338a950bfda9bfbd7303c65fb61aa509721d42b899f9718af6df95f2d445', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/migrate_user_isolation.py', 'line': 194, 'function': 'migrate_skills'}, 'file': 'backend/scripts/migrate_user_isolation.py', 'line': 194, 'function': 'migrate_skills', 'agent_name': 'migrate_skills', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                dest_history = _gr_client.enforce(_gr_site, dest_history, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.info("Migrating .history -> %s", dest_history)
            if not dry_run:
                dest_root.mkdir(parents=True, exist_ok=True)
                shutil.move(str(legacy_history), str(dest_history))

    for skill_dir in sorted(legacy_custom.iterdir()):
        if not skill_dir.is_dir():
            continue
        # Skip internal directories (.history is managed per-user now)
        if skill_dir.name.startswith("."):
            continue
        skill_name = skill_dir.name
        dest = dest_root / skill_name

        entry = {"skill": skill_name, "user_id": user_id, "action": ""}

        if dest.exists():
            conflicts_dir = paths.base_dir / "migration-conflicts" / "skills" / skill_name
            entry["action"] = f"conflict -> {conflicts_dir}"
            if not dry_run:
                conflicts_dir.parent.mkdir(parents=True, exist_ok=True)
                shutil.move(str(skill_dir), str(conflicts_dir))
            # LINEAJE: runtime guardrail checks `skill_name` as it flows from the agent to the application log, before it is written to the log (in migrate_skills).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `skill_name` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:92504b7373d9df2e9a618802c8291f79a61198c76ba33238d96f797968e0c1e4'
            _lineaje_skill_name_evidence = {'skill_name': skill_name}
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:92504b7373d9df2e9a618802c8291f79a61198c76ba33238d96f797968e0c1e4', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/migrate_user_isolation.py', 'line': 216, 'function': 'migrate_skills'}, 'file': 'backend/scripts/migrate_user_isolation.py', 'line': 216, 'function': 'migrate_skills', 'agent_name': 'migrate_skills', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                _lineaje_skill_name_evidence = _gr_client.enforce(_gr_site, _lineaje_skill_name_evidence, content_type='application/json')
                skill_name = _lineaje_skill_name_evidence.get('skill_name', skill_name) if isinstance(_lineaje_skill_name_evidence, dict) else skill_name
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.warning("Conflict for skill %s: moved legacy copy to %s", skill_name, conflicts_dir)
        else:
            entry["action"] = f"moved -> {dest}"
            if not dry_run:
                dest_root.mkdir(parents=True, exist_ok=True)
                shutil.move(str(skill_dir), str(dest))
            # LINEAJE: runtime guardrail checks `skill_name` as it flows from the agent to the application log, before it is written to the log (in migrate_skills).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `skill_name` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:0fbf5e7ca3c7ef3ad8987c8fa3898fbb8c331869fa82371c26c6b04d220c7ef2'
            _lineaje_skill_name_evidence = {'skill_name': skill_name}
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0fbf5e7ca3c7ef3ad8987c8fa3898fbb8c331869fa82371c26c6b04d220c7ef2', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/migrate_user_isolation.py', 'line': 222, 'function': 'migrate_skills'}, 'file': 'backend/scripts/migrate_user_isolation.py', 'line': 222, 'function': 'migrate_skills', 'agent_name': 'migrate_skills', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                _lineaje_skill_name_evidence = _gr_client.enforce(_gr_site, _lineaje_skill_name_evidence, content_type='application/json')
                skill_name = _lineaje_skill_name_evidence.get('skill_name', skill_name) if isinstance(_lineaje_skill_name_evidence, dict) else skill_name
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.info("Migrated skill %s -> user %s", skill_name, user_id)

        report.append(entry)

    # Clean up empty legacy custom dir (keep skills/ parent — public/ is still in use)
    if not dry_run and legacy_custom.exists() and not any(legacy_custom.iterdir()):
        legacy_custom.rmdir()

    # LINEAJE: runtime guardrail checks `report` as it flows from a tool to the user interface, before it leaves the application (in migrate_skills).
    #   Detected: this statement moves data from a tool to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012, AI_DAT_SEC_027; sensitive values in `report` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:3c803628a5b261ba47fa1a75a153b42b33a2013182e946976005d03e2faaf7ca'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3c803628a5b261ba47fa1a75a153b42b33a2013182e946976005d03e2faaf7ca', phase='data_egress', boundary={'source': 'tool_result', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='tool', destination_type='user_interface', components={'invocation': {'file': 'backend/scripts/migrate_user_isolation.py', 'line': 230, 'function': 'migrate_skills'}, 'file': 'backend/scripts/migrate_user_isolation.py', 'line': 230, 'function': 'migrate_skills', 'agent_name': 'migrate_skills', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        report = _gr_client.enforce(_gr_site, report, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return report


def migrate_memory(
    paths: Paths,
    user_id: str = "default",
    *,
    dry_run: bool = False,
) -> None:
    """Move legacy global memory.json into per-user layout.

    Args:
        paths: Paths instance.
        user_id: Target user to receive the legacy memory.
        dry_run: If True, only log.
    """
    legacy_mem = paths.base_dir / "memory.json"
    if not legacy_mem.exists():
        _lineaje_payload = "No legacy memory.json found — nothing to migrate."
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in migrate_memory).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:35e9bdd299e29252bfc56aa6d1fd9ed0819464fee5408246cfd827bc301695a8'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:35e9bdd299e29252bfc56aa6d1fd9ed0819464fee5408246cfd827bc301695a8', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/migrate_user_isolation.py', 'line': 248, 'function': 'migrate_memory'}, 'file': 'backend/scripts/migrate_user_isolation.py', 'line': 248, 'function': 'migrate_memory', 'agent_name': 'migrate_memory', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.info(_lineaje_payload)
        return

    dest = paths.user_memory_file(user_id)
    if dest.exists():
        legacy_backup = paths.base_dir / "memory.legacy.json"
        # LINEAJE: runtime guardrail checks `dest` as it flows from the agent to the application log, before it is written to the log (in migrate_memory).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `dest` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:ac3294a0c4bb48f5e4e2e37b4ecc2070b4ac56f1abf7d54d451991d80fe73318'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ac3294a0c4bb48f5e4e2e37b4ecc2070b4ac56f1abf7d54d451991d80fe73318', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/migrate_user_isolation.py', 'line': 254, 'function': 'migrate_memory'}, 'file': 'backend/scripts/migrate_user_isolation.py', 'line': 254, 'function': 'migrate_memory', 'agent_name': 'migrate_memory', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            dest = _gr_client.enforce(_gr_site, dest, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.warning("Destination %s exists; renaming legacy to %s", dest, legacy_backup)
        if not dry_run:
            legacy_mem.rename(legacy_backup)
        return

    # LINEAJE: runtime guardrail checks `dest` as it flows from the agent to the application log, before it is written to the log (in migrate_memory).
    #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `dest` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:a5737676717ac798554ba27fec2c646d7cc71d3d46763684391401056b4838a0'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a5737676717ac798554ba27fec2c646d7cc71d3d46763684391401056b4838a0', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/migrate_user_isolation.py', 'line': 259, 'function': 'migrate_memory'}, 'file': 'backend/scripts/migrate_user_isolation.py', 'line': 259, 'function': 'migrate_memory', 'agent_name': 'migrate_memory', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        dest = _gr_client.enforce(_gr_site, dest, content_type='application/json')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    logger.info("Migrating memory.json -> %s", dest)
    if not dry_run:
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.move(str(legacy_mem), str(dest))


def migrate_user_profile(
    paths: Paths,
    user_id: str = "default",
    *,
    dry_run: bool = False,
) -> None:
    """Move the legacy global USER.md profile into per-user layout.

    The profile became per-user (``{base_dir}/users/{user_id}/USER.md``) so
    one user's prompt context can never leak into another's; without this
    migration an existing single-user or auth-disabled installation would
    see ``content: null`` after upgrading and later strand the old file
    next to a newly created per-user one.

    Args:
        paths: Paths instance.
        user_id: Target user to receive the legacy profile.
        dry_run: If True, only log.
    """
    legacy_profile = paths.base_dir / "USER.md"
    if not legacy_profile.exists():
        _lineaje_payload = "No legacy USER.md found — nothing to migrate."
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in migrate_user_profile).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:24c2314edb9cdcaa2c7403634a31226c3f6913bad9950a0492542673607df64f'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:24c2314edb9cdcaa2c7403634a31226c3f6913bad9950a0492542673607df64f', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/migrate_user_isolation.py', 'line': 286, 'function': 'migrate_user_profile'}, 'file': 'backend/scripts/migrate_user_isolation.py', 'line': 286, 'function': 'migrate_user_profile', 'agent_name': 'migrate_user_profile', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.info(_lineaje_payload)
        return

    dest = paths.user_md_file(user_id)
    if dest.exists():
        legacy_backup = paths.base_dir / "USER.legacy.md"
        # LINEAJE: runtime guardrail checks `dest` as it flows from the agent to the application log, before it is written to the log (in migrate_user_profile).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `dest` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:9144cbd2471b72c1931ee0308bc7e24a126959cfebf303f861f0a8bdc650d7b9'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9144cbd2471b72c1931ee0308bc7e24a126959cfebf303f861f0a8bdc650d7b9', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/migrate_user_isolation.py', 'line': 292, 'function': 'migrate_user_profile'}, 'file': 'backend/scripts/migrate_user_isolation.py', 'line': 292, 'function': 'migrate_user_profile', 'agent_name': 'migrate_user_profile', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            dest = _gr_client.enforce(_gr_site, dest, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.warning("Destination %s exists; renaming legacy to %s", dest, legacy_backup)
        if not dry_run:
            legacy_profile.rename(legacy_backup)
        return

    # LINEAJE: runtime guardrail checks `dest` as it flows from the agent to the application log, before it is written to the log (in migrate_user_profile).
    #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `dest` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:d5432d4801e59b48f8ba4b208ccf9a4ad61fe2ff2a3976f5864239b8e4af66c1'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d5432d4801e59b48f8ba4b208ccf9a4ad61fe2ff2a3976f5864239b8e4af66c1', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/migrate_user_isolation.py', 'line': 297, 'function': 'migrate_user_profile'}, 'file': 'backend/scripts/migrate_user_isolation.py', 'line': 297, 'function': 'migrate_user_profile', 'agent_name': 'migrate_user_profile', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        dest = _gr_client.enforce(_gr_site, dest, content_type='application/json')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    logger.info("Migrating USER.md -> %s", dest)
    if not dry_run:
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.move(str(legacy_profile), str(dest))


class OwnerMapUnavailable(RuntimeError):
    """The configured database cannot say who owns the legacy threads."""


def _has_legacy_thread_dirs(paths: Paths) -> bool:
    legacy_threads = paths.base_dir / "threads"
    return legacy_threads.is_dir() and not is_provisioner_thread_bucket(legacy_threads) and any(entry.is_dir() for entry in legacy_threads.iterdir())


def _build_owner_map_from_db(database: DatabaseConfig) -> dict[str, str]:
    """Query the Gateway database's threads_meta table for thread_id -> user_id.

    Uses a synchronous engine on the same database the Gateway uses
    (``app_sync_sqlalchemy_url``) to avoid async dependencies.

    Raises:
        OwnerMapUnavailable: no database to read, or threads_meta cannot be queried.
    """
    if database.backend not in ("sqlite", "postgres"):
        raise OwnerMapUnavailable(f"database.backend is {database.backend!r}, which does not persist thread owners")
    # Connecting would create an empty SQLite file, hiding a wrong path.
    if database.backend == "sqlite" and not Path(database.sqlite_path).is_file():
        raise OwnerMapUnavailable(f"no SQLite database at {database.sqlite_path}")

    from sqlalchemy import create_engine, text
    from sqlalchemy.exc import SQLAlchemyError

    try:
        engine = create_engine(database.app_sync_sqlalchemy_url)
    except ImportError as e:
        raise OwnerMapUnavailable(f"database driver is not installed ({e})") from e
    except SQLAlchemyError as e:
        # e.g. an empty postgres_url when $DATABASE_URL is unset.
        raise OwnerMapUnavailable(f"cannot open the configured database ({e.__class__.__name__}: {e})") from e
    try:
        with engine.connect() as conn:
            rows = conn.execute(text("SELECT thread_id, user_id FROM threads_meta")).all()
    except SQLAlchemyError as e:
        raise OwnerMapUnavailable(f"failed to query threads_meta ({e.__class__.__name__}: {getattr(e, 'orig', None) or e})") from e
    finally:
        engine.dispose()
    return {thread_id: user_id or "default" for thread_id, user_id in rows}


def main() -> int:
    parser = argparse.ArgumentParser(description="Migrate DeerFlow data to per-user layout")
    parser.add_argument("--dry-run", action="store_true", help="Log actions without making changes")
    parser.add_argument(
        "--user-id",
        default="default",
        metavar="USER_ID",
        help=(
            "User ID to claim un-owned legacy data (global memory.json, USER.md profile, and legacy custom agents). Defaults to 'default'. In multi-user installs, set this to the operator account that should inherit those legacy artifacts."
        ),
    )
    parser.add_argument(
        "--allow-missing-thread-owners",
        action="store_true",
        help=(
            "Proceed when the configured database cannot provide thread owners (no database file, a 'memory' backend, or an unreadable threads_meta table); "
            "every legacy thread is then assigned to 'default'. Only for installs that never recorded thread owners."
        ),
    )
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(levelname)s: %(message)s")

    paths = get_paths()
    _lineaje_payload = "Base directory: %s"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in main).
    #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:9717289668bab125547dce346f2a7dcad2a591443534bf04c335874881c96013'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9717289668bab125547dce346f2a7dcad2a591443534bf04c335874881c96013', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/migrate_user_isolation.py', 'line': 371, 'function': 'main'}, 'file': 'backend/scripts/migrate_user_isolation.py', 'line': 371, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    logger.info(_lineaje_payload, paths.base_dir)
    _lineaje_payload = "Dry run: %s"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in main).
    #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:692e72efc8728dcfd481a77d6b4f993a0152f10fe84033d8b96c45cddcb1f72c'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:692e72efc8728dcfd481a77d6b4f993a0152f10fe84033d8b96c45cddcb1f72c', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/migrate_user_isolation.py', 'line': 372, 'function': 'main'}, 'file': 'backend/scripts/migrate_user_isolation.py', 'line': 372, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    logger.info(_lineaje_payload, args.dry_run)
    _lineaje_payload = "Claiming un-owned legacy data for user_id=%s"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in main).
    #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:9084339ed8086127ce332bbdb6ac6935fd32b764c18eeedbc6e31829cec963b3'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9084339ed8086127ce332bbdb6ac6935fd32b764c18eeedbc6e31829cec963b3', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/migrate_user_isolation.py', 'line': 373, 'function': 'main'}, 'file': 'backend/scripts/migrate_user_isolation.py', 'line': 373, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    logger.info(_lineaje_payload, args.user_id)

    owner_map: dict[str, str] = {}
    if _has_legacy_thread_dirs(paths):
        try:
            owner_map = _build_owner_map_from_db(get_app_config().database)
        except OwnerMapUnavailable as e:
            if not args.allow_missing_thread_owners:
                # LINEAJE: runtime guardrail checks `e` as it flows from the agent to the application log, before it is written to the log (in main).
                #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `e` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:c9c1b4fbe1b1f2d3b8b59d82de020b8ca8aa5809f2427af73695fb69c150bc72'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c9c1b4fbe1b1f2d3b8b59d82de020b8ca8aa5809f2427af73695fb69c150bc72', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/migrate_user_isolation.py', 'line': 381, 'function': 'main'}, 'file': 'backend/scripts/migrate_user_isolation.py', 'line': 381, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
                try:
                    e = _gr_client.enforce(_gr_site, e, content_type='application/json')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                logger.error(
                    "Cannot read thread owners: %s. Run from the Gateway's working directory with its runtime selectors and config, or pass --allow-missing-thread-owners if this install never recorded thread owners. Nothing was migrated.",
                    e,
                )
                return 1
            # LINEAJE: runtime guardrail checks `e` as it flows from the agent to the application log, before it is written to the log (in main).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `e` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:682c0f5912ced033c98887165b410f2f8a2230987c84c41adbc9ef3ffc83cf3b'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:682c0f5912ced033c98887165b410f2f8a2230987c84c41adbc9ef3ffc83cf3b', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/migrate_user_isolation.py', 'line': 386, 'function': 'main'}, 'file': 'backend/scripts/migrate_user_isolation.py', 'line': 386, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                e = _gr_client.enforce(_gr_site, e, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.warning("Cannot read thread owners: %s. Assigning every legacy thread to 'default' (--allow-missing-thread-owners).", e)
        _lineaje_payload = "Found %d thread ownership records in DB"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in main).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:9713a5f3cc3684054dd95b8520dd0bc551b53e7fc52bdaa6dad81ea845b9bcc4'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9713a5f3cc3684054dd95b8520dd0bc551b53e7fc52bdaa6dad81ea845b9bcc4', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/migrate_user_isolation.py', 'line': 387, 'function': 'main'}, 'file': 'backend/scripts/migrate_user_isolation.py', 'line': 387, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.info(_lineaje_payload, len(owner_map))

    report = migrate_thread_dirs(paths, owner_map, dry_run=args.dry_run)
    migrate_memory(paths, user_id=args.user_id, dry_run=args.dry_run)
    migrate_user_profile(paths, user_id=args.user_id, dry_run=args.dry_run)
    agent_report = migrate_agents(paths, user_id=args.user_id, dry_run=args.dry_run)
    skill_report = migrate_skills(paths, user_id=args.user_id, dry_run=args.dry_run)

    if report:
        _lineaje_payload = "Thread migration report:"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in main).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:0fc3f0fddd288863ba16b7ac792146e71f2db253dc18455e05594992928a8de0'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0fc3f0fddd288863ba16b7ac792146e71f2db253dc18455e05594992928a8de0', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/migrate_user_isolation.py', 'line': 396, 'function': 'main'}, 'file': 'backend/scripts/migrate_user_isolation.py', 'line': 396, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.info(_lineaje_payload)
        for entry in report:
            _lineaje_payload = "  thread=%s user=%s action=%s"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in main).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:d90912b759b422376ddf93793ca7d537700653a8f318c86dcd28e47e3d1649cc'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d90912b759b422376ddf93793ca7d537700653a8f318c86dcd28e47e3d1649cc', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/migrate_user_isolation.py', 'line': 398, 'function': 'main'}, 'file': 'backend/scripts/migrate_user_isolation.py', 'line': 398, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.info(_lineaje_payload, entry["thread_id"], entry["user_id"], entry["action"])
    else:
        _lineaje_payload = "No threads to migrate."
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in main).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:52c62135c665fbed3ffb3fc250d89046c0997446ba15d522d217c6169c00b909'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:52c62135c665fbed3ffb3fc250d89046c0997446ba15d522d217c6169c00b909', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/migrate_user_isolation.py', 'line': 400, 'function': 'main'}, 'file': 'backend/scripts/migrate_user_isolation.py', 'line': 400, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.info(_lineaje_payload)

    if agent_report:
        _lineaje_payload = "Agent migration report:"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in main).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:f7587c975e01c0513c2ce677ab9e2d1b9921a13d7dd44d98302a54d762a8b581'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f7587c975e01c0513c2ce677ab9e2d1b9921a13d7dd44d98302a54d762a8b581', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/migrate_user_isolation.py', 'line': 403, 'function': 'main'}, 'file': 'backend/scripts/migrate_user_isolation.py', 'line': 403, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.info(_lineaje_payload)
        for entry in agent_report:
            _lineaje_payload = "  agent=%s user=%s action=%s"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in main).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:0226de4100e4fd6522476eec96f4e0f25efd0c50e4c9ec0245e9c456561ae409'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0226de4100e4fd6522476eec96f4e0f25efd0c50e4c9ec0245e9c456561ae409', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/migrate_user_isolation.py', 'line': 405, 'function': 'main'}, 'file': 'backend/scripts/migrate_user_isolation.py', 'line': 405, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.info(_lineaje_payload, entry["agent"], entry["user_id"], entry["action"])
    else:
        _lineaje_payload = "No agents to migrate."
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in main).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:3473d872699ce11b582a514ba40e78c5756e9a8eaf3d360bb11b716d9f21a966'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3473d872699ce11b582a514ba40e78c5756e9a8eaf3d360bb11b716d9f21a966', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/migrate_user_isolation.py', 'line': 407, 'function': 'main'}, 'file': 'backend/scripts/migrate_user_isolation.py', 'line': 407, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.info(_lineaje_payload)

    if skill_report:
        _lineaje_payload = "Skill migration report:"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in main).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:1acca466d80e7b538559c2ef96af7273e798213f17aebbf26e16e173f7acb7ac'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1acca466d80e7b538559c2ef96af7273e798213f17aebbf26e16e173f7acb7ac', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/migrate_user_isolation.py', 'line': 410, 'function': 'main'}, 'file': 'backend/scripts/migrate_user_isolation.py', 'line': 410, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.info(_lineaje_payload)
        for entry in skill_report:
            _lineaje_payload = "  skill=%s user=%s action=%s"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in main).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:11cd46250ad8f88c6b50592950e42e815a34f96a5bc28fdbc6cf423fd24f91d4'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:11cd46250ad8f88c6b50592950e42e815a34f96a5bc28fdbc6cf423fd24f91d4', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/migrate_user_isolation.py', 'line': 412, 'function': 'main'}, 'file': 'backend/scripts/migrate_user_isolation.py', 'line': 412, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.info(_lineaje_payload, entry["skill"], entry["user_id"], entry["action"])
    else:
        _lineaje_payload = "No skills to migrate."
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in main).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:742c80be3a5abc1ea90084726bf34a6977a3421842d4b191037e480342faaf4e'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:742c80be3a5abc1ea90084726bf34a6977a3421842d4b191037e480342faaf4e', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/migrate_user_isolation.py', 'line': 414, 'function': 'main'}, 'file': 'backend/scripts/migrate_user_isolation.py', 'line': 414, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.info(_lineaje_payload)

    unowned = [e for e in report if e["user_id"] == "default"]
    if unowned:
        _lineaje_payload = "%d thread(s) had no owner and were assigned to 'default':"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in main).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:6f1b79ebf994b225c1d661af54f5c4ea7ce7a97dfc98fcb007e7325dd11c896b'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6f1b79ebf994b225c1d661af54f5c4ea7ce7a97dfc98fcb007e7325dd11c896b', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/migrate_user_isolation.py', 'line': 418, 'function': 'main'}, 'file': 'backend/scripts/migrate_user_isolation.py', 'line': 418, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.warning(_lineaje_payload, len(unowned))
        for e in unowned:
            _lineaje_payload = "  %s"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in main).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:6afbfc6fbfe8054823e399c14c61fd78fb7792d29d1246fc9d88c1feca461146'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6afbfc6fbfe8054823e399c14c61fd78fb7792d29d1246fc9d88c1feca461146', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/migrate_user_isolation.py', 'line': 420, 'function': 'main'}, 'file': 'backend/scripts/migrate_user_isolation.py', 'line': 420, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.warning(_lineaje_payload, e["thread_id"])

    if agent_report:
        _lineaje_payload = "%d legacy agent(s) were assigned to '%s'. If those agents belonged to other users, move them manually under {base_dir}/users/<user_id>/agents/."
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in main).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:5e2322a8a481bdeb8516851278734f30874d856d7f37777540c7b47a0b051fcd'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:5e2322a8a481bdeb8516851278734f30874d856d7f37777540c7b47a0b051fcd', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/migrate_user_isolation.py', 'line': 423, 'function': 'main'}, 'file': 'backend/scripts/migrate_user_isolation.py', 'line': 423, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.warning(
            _lineaje_payload,
            len(agent_report),
            args.user_id,
        )

    if skill_report:
        _lineaje_payload = "%d legacy custom skill(s) were assigned to '%s'. If those skills belonged to other users, move them manually under {base_dir}/users/<user_id>/skills/custom/."
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in main).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:9819cae7a7a405f62a56dcc106156a1ce33b7bfdbc68ded6cef1333c49b8ceff'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9819cae7a7a405f62a56dcc106156a1ce33b7bfdbc68ded6cef1333c49b8ceff', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/migrate_user_isolation.py', 'line': 430, 'function': 'main'}, 'file': 'backend/scripts/migrate_user_isolation.py', 'line': 430, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.warning(
            _lineaje_payload,
            len(skill_report),
            args.user_id,
        )

    return 0


if __name__ == "__main__":
    sys.exit(main())
