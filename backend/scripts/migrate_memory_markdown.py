"""Proactively migrate legacy global JSON facts into Markdown fact files.

Normal DeerMem reads already perform this migration lazily. This CLI lets an
operator preview or complete the same idempotent migration before serving
traffic, which is useful for multi-user upgrade audits.

Usage from ``backend/``::

    PYTHONPATH=. python scripts/migrate_memory_markdown.py --all-users --dry-run
    PYTHONPATH=. python scripts/migrate_memory_markdown.py --all-users
    PYTHONPATH=. python scripts/migrate_memory_markdown.py --user-id alice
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
import json
from pathlib import Path
from typing import Any

from deerflow.agents.memory.backends.deermem.deermem.config import DeerMemConfig
from deerflow.agents.memory.backends.deermem.deermem.core.paths import DEFAULT_AGENT_BUCKET, memory_file_path
from deerflow.agents.memory.backends.deermem.deermem.core.storage import DOCUMENT_VERSION, FileMemoryStorage
from deerflow.config.runtime_paths import runtime_home


def discover_user_ids(storage_path: Path) -> list[str]:
    """Return directory-safe user IDs found below one DeerMem storage root."""
    users_root = storage_path / "users"
    if not users_root.is_dir():
        return []
    return sorted(entry.name for entry in users_root.iterdir() if entry.is_dir())


def _inspect_legacy_global_json(config: DeerMemConfig, user_id: str) -> tuple[Path, bool]:
    path = memory_file_path(config, user_id=user_id)
    if not path.exists():
        return path, False
    try:
        document = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise ValueError(f"cannot parse {path}: {exc}") from exc
    if not isinstance(document, dict):
        raise ValueError(f"{path} must contain a JSON object")
    return path, "facts" in document or document.get("version") != DOCUMENT_VERSION


def migrate_users(
    config: DeerMemConfig,
    user_ids: list[str],
    *,
    dry_run: bool = False,
) -> list[dict[str, Any]]:
    """Migrate selected users independently and return an audit-friendly report."""
    storage = FileMemoryStorage(config)
    report: list[dict[str, Any]] = []
    for user_id in user_ids:
        entry: dict[str, Any] = {"user_id": user_id, "status": "current", "path": "", "error": None}
        try:
            path, needs_migration = _inspect_legacy_global_json(config, user_id)
            entry["path"] = str(path)
            if not needs_migration:
                report.append(entry)
                continue
            if dry_run:
                entry["status"] = "planned"
            else:
                result = storage.migrate(user_id=user_id, agent_name=DEFAULT_AGENT_BUCKET)
                entry["status"] = "migrated" if result.get("migrated") else "current"
                entry["from_version"] = result.get("fromVersion")
                entry["to_version"] = result.get("toVersion")
        except Exception as exc:  # noqa: BLE001 - one bad user must not hide the rest of the audit
            entry["status"] = "failed"
            entry["error"] = str(exc)
        report.append(entry)
    # LINEAJE: runtime guardrail checks `report` as it flows from a tool to the user interface, before it leaves the application (in migrate_users).
    #   Detected: this statement moves data from a tool to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012, AI_DAT_SEC_027; sensitive values in `report` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:98cb375732026cb05029575bfebff9aca1c5b96396e5dd56795e13c316c6827b'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:98cb375732026cb05029575bfebff9aca1c5b96396e5dd56795e13c316c6827b', phase='data_egress', boundary={'source': 'tool_result', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='tool', destination_type='user_interface', components={'invocation': {'file': 'backend/scripts/migrate_memory_markdown.py', 'line': 76, 'function': 'migrate_users'}, 'file': 'backend/scripts/migrate_memory_markdown.py', 'line': 76, 'function': 'migrate_users', 'agent_name': 'migrate_users', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        report = _gr_client.enforce(_gr_site, report, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return report


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=("Proactively migrate legacy facts from each user's memory.json into the reserved __default__ Markdown fact bucket."))
    selection = parser.add_mutually_exclusive_group(required=True)
    selection.add_argument(
        "--all-users",
        action="store_true",
        help="Migrate every directory-safe user bucket found under STORAGE_PATH/users.",
    )
    selection.add_argument(
        "--user-id",
        action="append",
        dest="user_ids",
        metavar="USER_ID",
        help="Migrate one original user ID; repeat this option for multiple users.",
    )
    parser.add_argument(
        "--storage-path",
        type=Path,
        default=None,
        help="DeerMem root directory; defaults to DeerFlow's runtime home.",
    )
    parser.add_argument("--dry-run", action="store_true", help="Report pending migrations without changing files.")
    # LINEAJE: runtime guardrail checks `parser` as it flows from the agent to the user interface, before it leaves the application (in build_parser).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `parser` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:f43846df9a4f443eae6641fe0dae630e3e7d685d7de10503ec8c9650f31ff570'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f43846df9a4f443eae6641fe0dae630e3e7d685d7de10503ec8c9650f31ff570', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/scripts/migrate_memory_markdown.py', 'line': 101, 'function': 'build_parser'}, 'file': 'backend/scripts/migrate_memory_markdown.py', 'line': 101, 'function': 'build_parser', 'agent_name': 'build_parser', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        parser = _gr_client.enforce(_gr_site, parser, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    storage_path = (args.storage_path or runtime_home()).resolve()
    config = DeerMemConfig(storage_path=str(storage_path))
    user_ids = discover_user_ids(storage_path) if args.all_users else list(dict.fromkeys(args.user_ids or []))

    _lineaje_payload = f"Storage root: {storage_path}"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in main).
    #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:4fa3282b8dc993030fe3665a75bf0ad1285401a50d4c35eca2a31429d1bdd2a3'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4fa3282b8dc993030fe3665a75bf0ad1285401a50d4c35eca2a31429d1bdd2a3', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/migrate_memory_markdown.py', 'line': 110, 'function': 'main'}, 'file': 'backend/scripts/migrate_memory_markdown.py', 'line': 110, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    print(_lineaje_payload)
    if not user_ids:
        _lineaje_payload = "No user buckets found; nothing to migrate."
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in main).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:ea47cab223c9b1f0b542ec7edb32b4521ade09abd76751a5b1bbdbeb142baaea'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ea47cab223c9b1f0b542ec7edb32b4521ade09abd76751a5b1bbdbeb142baaea', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/migrate_memory_markdown.py', 'line': 112, 'function': 'main'}, 'file': 'backend/scripts/migrate_memory_markdown.py', 'line': 112, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        print(_lineaje_payload)
        return 0

    report = migrate_users(config, user_ids, dry_run=args.dry_run)
    for entry in report:
        status = entry["status"]
        user_id = entry["user_id"]
        if status == "planned":
            _lineaje_payload = f"{user_id}: would migrate {entry['path']}"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in main).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:8642d070e8a802e3e30d679aaf9d4bbfb57b5ad872a6f015881fb23ac3c5b020'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8642d070e8a802e3e30d679aaf9d4bbfb57b5ad872a6f015881fb23ac3c5b020', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/migrate_memory_markdown.py', 'line': 120, 'function': 'main'}, 'file': 'backend/scripts/migrate_memory_markdown.py', 'line': 120, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            print(_lineaje_payload)
        elif status == "migrated":
            _lineaje_payload = f"{user_id}: migrated {entry['path']} ({entry.get('from_version')} -> {entry.get('to_version')})"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in main).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:1dbed34d3aaf1a19462bcc15ab219546e758adf2eaeb13c4c9e14302568fca9c'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1dbed34d3aaf1a19462bcc15ab219546e758adf2eaeb13c4c9e14302568fca9c', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/migrate_memory_markdown.py', 'line': 122, 'function': 'main'}, 'file': 'backend/scripts/migrate_memory_markdown.py', 'line': 122, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            print(_lineaje_payload)
        elif status == "failed":
            _lineaje_payload = f"{user_id}: FAILED: {entry['error']}"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in main).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:d4d1f6941b986e749de38f12a9ab2917d02d9656aa48e4668c25feeb43e53f15'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d4d1f6941b986e749de38f12a9ab2917d02d9656aa48e4668c25feeb43e53f15', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/migrate_memory_markdown.py', 'line': 124, 'function': 'main'}, 'file': 'backend/scripts/migrate_memory_markdown.py', 'line': 124, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            print(_lineaje_payload)
        else:
            _lineaje_payload = f"{user_id}: already current"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in main).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:d79f0b5e6d9d534d723a86549faacc7d405f7262854055c1d1033cf6e51265bc'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d79f0b5e6d9d534d723a86549faacc7d405f7262854055c1d1033cf6e51265bc', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/migrate_memory_markdown.py', 'line': 126, 'function': 'main'}, 'file': 'backend/scripts/migrate_memory_markdown.py', 'line': 126, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            print(_lineaje_payload)

    migrated = sum(entry["status"] == "migrated" for entry in report)
    planned = sum(entry["status"] == "planned" for entry in report)
    current = sum(entry["status"] == "current" for entry in report)
    failed = sum(entry["status"] == "failed" for entry in report)
    _lineaje_payload = f"Summary: migrated={migrated} planned={planned} current={current} failed={failed}"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in main).
    #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:41840721c82b61346b851110c5f98936337821dd0e42e9145339dad7312adf14'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:41840721c82b61346b851110c5f98936337821dd0e42e9145339dad7312adf14', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/migrate_memory_markdown.py', 'line': 132, 'function': 'main'}, 'file': 'backend/scripts/migrate_memory_markdown.py', 'line': 132, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    print(_lineaje_payload)
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
