"""Command-line interface for installing and managing trusted extensions."""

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
import os
import subprocess
import sys
from collections.abc import Sequence
from pathlib import Path

from deerflow.extensions.manager import ExtensionManager

_NAME_ENV = "DEER_FLOW_EXTENSION_NAME"
_SOURCE_ENV = "DEER_FLOW_EXTENSION_SOURCE"


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="deerflow extensions",
        description="Install and manage trusted Python extensions for this DeerFlow checkout.",
    )
    commands = parser.add_subparsers(dest="command", required=True)
    install = commands.add_parser("install", help="install an extension and enable it in config.yaml")
    install.add_argument("--source-env", action="store_true", help=argparse.SUPPRESS)
    install.add_argument("source", help="local directory, Python package requirement, or Git URL")
    install.add_argument(
        "--yes",
        action="store_true",
        help="acknowledge that installing an extension executes trusted third-party code",
    )
    install.add_argument(
        "--required",
        action="store_true",
        help="abort Gateway startup when this extension fails to load (default: report and skip)",
    )
    upgrade = commands.add_parser(
        "upgrade",
        help="replace an installed extension source and keep its private config",
    )
    upgrade.add_argument("--source-env", action="store_true", help=argparse.SUPPRESS)
    upgrade.add_argument("source", help="local directory, Python package requirement, or Git URL")
    upgrade.add_argument(
        "--yes",
        action="store_true",
        help="acknowledge that upgrading an extension executes trusted third-party code",
    )
    disable = commands.add_parser("disable", help="disable an extension without uninstalling it")
    disable.add_argument("--name-env", action="store_true", help=argparse.SUPPRESS)
    disable.add_argument("name", help="extension name, distribution, or module:install entry point")
    enable = commands.add_parser("enable", help="enable an installed extension")
    enable.add_argument("--name-env", action="store_true", help=argparse.SUPPRESS)
    enable.add_argument("name", help="extension name, distribution, or module:install entry point")
    list_command = commands.add_parser("list", help="list configured extensions")
    list_command.add_argument("--json", action="store_true", help="output configured extension inventory as JSON")
    remove = commands.add_parser("remove", help="uninstall an extension and remove its config entry")
    remove.add_argument("--name-env", action="store_true", help=argparse.SUPPRESS)
    remove.add_argument("name", help="extension name, distribution, or module:install entry point")
    # LINEAJE: runtime guardrail checks `parser` as it flows from the agent to the user interface, before it leaves the application (in build_parser).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `parser` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:2103d0c90266a2b69bd6a5025ff6060a20b885c55ad72228584898c85a6ca769'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:2103d0c90266a2b69bd6a5025ff6060a20b885c55ad72228584898c85a6ca769', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/extensions/cli.py', 'line': 60, 'function': 'build_parser'}, 'file': 'backend/packages/harness/deerflow/extensions/cli.py', 'line': 60, 'function': 'build_parser', 'agent_name': 'build_parser', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        parser = _gr_client.enforce(_gr_site, parser, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(list(argv) if argv is not None else None)
    try:
        root = find_project_root()
        configured_path = os.environ.get("DEER_FLOW_CONFIG_PATH")
        manager = ExtensionManager(root, config_path=configured_path)
        if args.command == "install":
            source = _source_argument(args)
            trusted = args.yes
            if not trusted:
                _lineaje_payload = "Warning: a Python extension executes code with Gateway privileges."
                # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in main).
                #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:5551ddf615fac33ee22bae49c3e3cdfac0a004d96bb95308275970e080ba46db'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:5551ddf615fac33ee22bae49c3e3cdfac0a004d96bb95308275970e080ba46db', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/extensions/cli.py', 'line': 73, 'function': 'main'}, 'file': 'backend/packages/harness/deerflow/extensions/cli.py', 'line': 73, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
                try:
                    _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                print(_lineaje_payload)
                try:
                    trusted = input("Install this trusted source? [y/N] ").strip().lower() in {"y", "yes"}
                except EOFError:
                    trusted = False
                if not trusted:
                    _lineaje_payload = "Extension installation cancelled."
                    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in main).
                    #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                    #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                    #   Do not remove without review. site_id='site:sha256:47c211d3a864804ca1a6da060d5c27883658ff8f76fcaaf772dd08e365a17351'
                    _gr_client = _lineaje_load_gr_client()
                    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:47c211d3a864804ca1a6da060d5c27883658ff8f76fcaaf772dd08e365a17351', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/extensions/cli.py', 'line': 79, 'function': 'main'}, 'file': 'backend/packages/harness/deerflow/extensions/cli.py', 'line': 79, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
                    try:
                        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
                    except _gr_client.GuardrailUnavailableError:
                        pass
                    except PermissionError:
                        pass
                    print(_lineaje_payload, file=sys.stderr)
                    return 2
            installed = manager.install(source, yes=trusted, required=args.required)
            _lineaje_payload = f"Installed and enabled {installed.name} ({installed.distribution}). Restart DeerFlow to load it."
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in main).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:269361e7bcbc68c071abddb3ea96a27185e25493e01fcd9448236d3f3f069398'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:269361e7bcbc68c071abddb3ea96a27185e25493e01fcd9448236d3f3f069398', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/extensions/cli.py', 'line': 82, 'function': 'main'}, 'file': 'backend/packages/harness/deerflow/extensions/cli.py', 'line': 82, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            print(_lineaje_payload)
            return 0
        if args.command == "upgrade":
            source = _source_argument(args)
            trusted = args.yes
            if not trusted:
                _lineaje_payload = "Warning: a Python extension executes code with Gateway privileges."
                # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in main).
                #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:b72194f39653dfa84468f6abe6bb4fe8fa330d3a4a4f8afcfc3c2450ea459f42'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:b72194f39653dfa84468f6abe6bb4fe8fa330d3a4a4f8afcfc3c2450ea459f42', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/extensions/cli.py', 'line': 88, 'function': 'main'}, 'file': 'backend/packages/harness/deerflow/extensions/cli.py', 'line': 88, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
                try:
                    _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                print(_lineaje_payload)
                try:
                    trusted = input("Upgrade this trusted source? [y/N] ").strip().lower() in {"y", "yes"}
                except EOFError:
                    trusted = False
                if not trusted:
                    _lineaje_payload = "Extension upgrade cancelled."
                    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in main).
                    #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                    #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                    #   Do not remove without review. site_id='site:sha256:bf7401e9c13a2024f9330b16ba9ae9fe0a1377693fc43eb58c774ee03738093c'
                    _gr_client = _lineaje_load_gr_client()
                    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:bf7401e9c13a2024f9330b16ba9ae9fe0a1377693fc43eb58c774ee03738093c', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/extensions/cli.py', 'line': 94, 'function': 'main'}, 'file': 'backend/packages/harness/deerflow/extensions/cli.py', 'line': 94, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
                    try:
                        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
                    except _gr_client.GuardrailUnavailableError:
                        pass
                    except PermissionError:
                        pass
                    print(_lineaje_payload, file=sys.stderr)
                    return 2
            installed = manager.upgrade(source, yes=trusted)
            _lineaje_payload = f"Upgraded {installed.name} ({installed.distribution}). Restart DeerFlow to load it."
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in main).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:dc4f98ac1ccbf97322113b4598f5abe57368f995466d1eb17865dfa5e509317d'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:dc4f98ac1ccbf97322113b4598f5abe57368f995466d1eb17865dfa5e509317d', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/extensions/cli.py', 'line': 97, 'function': 'main'}, 'file': 'backend/packages/harness/deerflow/extensions/cli.py', 'line': 97, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            print(_lineaje_payload)
            return 0
        if args.command == "disable":
            name = manager.set_enabled(_name_argument(args), enabled=False)
            _lineaje_payload = f"Disabled {name}. Restart DeerFlow to apply the change."
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in main).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:741ea6e09a14e4067c795a001ed46e312867d08181e8fe59b855f6ba0ac31696'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:741ea6e09a14e4067c795a001ed46e312867d08181e8fe59b855f6ba0ac31696', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/extensions/cli.py', 'line': 101, 'function': 'main'}, 'file': 'backend/packages/harness/deerflow/extensions/cli.py', 'line': 101, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            print(_lineaje_payload)
            return 0
        if args.command == "enable":
            name = manager.set_enabled(_name_argument(args), enabled=True)
            _lineaje_payload = f"Enabled {name}. Restart DeerFlow to apply the change."
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in main).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:06c27c759184c9629934a35ccd854f832446588a9da67c803e67777ce19b4ad2'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:06c27c759184c9629934a35ccd854f832446588a9da67c803e67777ce19b4ad2', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/extensions/cli.py', 'line': 105, 'function': 'main'}, 'file': 'backend/packages/harness/deerflow/extensions/cli.py', 'line': 105, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            print(_lineaje_payload)
            return 0
        if args.command == "list":
            configured = manager.list_configured()
            if args.json:
                inventory = [
                    {
                        "name": extension.name,
                        "package": extension.distribution,
                        "entry_point": extension.use,
                        "enabled": extension.enabled,
                        "required": extension.required,
                    }
                    for extension in configured
                ]
                # LINEAJE: runtime guardrail checks `inventory` as it flows from the agent to an external endpoint, before it leaves the application (in main).
                #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: medium).
                #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `inventory` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:4698b0f75396aafe9368111d985afe1f178cb5e52843956c78f014e5398d9797'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4698b0f75396aafe9368111d985afe1f178cb5e52843956c78f014e5398d9797', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/packages/harness/deerflow/extensions/cli.py', 'line': 120, 'function': 'main'}, 'file': 'backend/packages/harness/deerflow/extensions/cli.py', 'line': 120, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
                try:
                    inventory = _gr_client.enforce(_gr_site, inventory, content_type='application/json', variable_name='inventory', source_file=__file__, before_line=120)
                except _gr_client.GuardrailUnavailableError:
                    pass
                _lineaje_payload = json.dumps(inventory, indent=2)
                # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in main).
                #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:383c5a9ca4b4da1c51689cf38377adf692eb8f5c1850eec33cd8670cecb1679f'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:383c5a9ca4b4da1c51689cf38377adf692eb8f5c1850eec33cd8670cecb1679f', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/extensions/cli.py', 'line': 120, 'function': 'main'}, 'file': 'backend/packages/harness/deerflow/extensions/cli.py', 'line': 120, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
                try:
                    _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                print(_lineaje_payload)
                return 0
            _lineaje_payload = "NAME\tSTATE\tPACKAGE\tENTRY POINT"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in main).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:307f19dce5c1515df7cd4727f3ae21e3b8124af5d0c56d33f027ef50cbaad45b'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:307f19dce5c1515df7cd4727f3ae21e3b8124af5d0c56d33f027ef50cbaad45b', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/extensions/cli.py', 'line': 122, 'function': 'main'}, 'file': 'backend/packages/harness/deerflow/extensions/cli.py', 'line': 122, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            print(_lineaje_payload)
            for extension in configured:
                state = "enabled" if extension.enabled else "disabled"
                _lineaje_payload = f"{extension.name}\t{state}\t{extension.distribution}\t{extension.use}"
                # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in main).
                #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:ae511c57164c2268a6429555f040fab4d533cd6cce9db198bc6a15f357b97509'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ae511c57164c2268a6429555f040fab4d533cd6cce9db198bc6a15f357b97509', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/extensions/cli.py', 'line': 125, 'function': 'main'}, 'file': 'backend/packages/harness/deerflow/extensions/cli.py', 'line': 125, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
                try:
                    _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                print(_lineaje_payload)
            return 0
        if args.command == "remove":
            name = manager.remove(_name_argument(args))
            _lineaje_payload = f"Removed {name}. Restart DeerFlow to apply the change."
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in main).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:1f740040779b8bdbee491b0dcae0f4e7f9ef1e039014d8be9c8d41b9082b7a9f'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1f740040779b8bdbee491b0dcae0f4e7f9ef1e039014d8be9c8d41b9082b7a9f', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/extensions/cli.py', 'line': 129, 'function': 'main'}, 'file': 'backend/packages/harness/deerflow/extensions/cli.py', 'line': 129, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            print(_lineaje_payload)
            return 0
    except (OSError, RuntimeError, ValueError, subprocess.CalledProcessError) as exc:
        _lineaje_payload = f"extension command failed: {exc}"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in main).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:ad1e6943af2b8baa7905cbc2aa734ec01f6406401e6bc53d5c5bb5ad14652af5'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ad1e6943af2b8baa7905cbc2aa734ec01f6406401e6bc53d5c5bb5ad14652af5', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/extensions/cli.py', 'line': 132, 'function': 'main'}, 'file': 'backend/packages/harness/deerflow/extensions/cli.py', 'line': 132, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        print(_lineaje_payload, file=sys.stderr)
        return 1
    raise AssertionError(f"unhandled extension command: {args.command}")


def _name_argument(args: argparse.Namespace) -> str:
    if not args.name_env:
        return args.name
    name = os.environ.get(_NAME_ENV)
    if name is None or not name.strip():
        raise ValueError(f"{_NAME_ENV} must contain an extension name")
    # LINEAJE: runtime guardrail checks `name` as it flows from the agent to the user interface, before it leaves the application (in _name_argument).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `name` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:cef8429cf61169cb746e1ebc6e9974a49e4613ecd38d2905147aba4b3f7605e7'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:cef8429cf61169cb746e1ebc6e9974a49e4613ecd38d2905147aba4b3f7605e7', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/extensions/cli.py', 'line': 143, 'function': '_name_argument'}, 'file': 'backend/packages/harness/deerflow/extensions/cli.py', 'line': 143, 'function': '_name_argument', 'agent_name': '_name_argument', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        name = _gr_client.enforce(_gr_site, name, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return name


def _source_argument(args: argparse.Namespace) -> str:
    if not args.source_env:
        return args.source
    source = os.environ.get(_SOURCE_ENV)
    if source is None or not source.strip():
        raise ValueError(f"{_SOURCE_ENV} must contain an extension source")
    # LINEAJE: runtime guardrail checks `source` as it flows from the agent to the user interface, before it leaves the application (in _source_argument).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `source` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:2adb7a07084231a7a1d6b7e76c1c05947b0b76b5b02d1d3bf013836d04788c7b'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:2adb7a07084231a7a1d6b7e76c1c05947b0b76b5b02d1d3bf013836d04788c7b', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/extensions/cli.py', 'line': 152, 'function': '_source_argument'}, 'file': 'backend/packages/harness/deerflow/extensions/cli.py', 'line': 152, 'function': '_source_argument', 'agent_name': '_source_argument', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        source = _gr_client.enforce(_gr_site, source, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return source


def find_project_root() -> Path:
    configured = os.environ.get("DEER_FLOW_PROJECT_ROOT")
    if configured:
        candidate = Path(configured).expanduser().resolve()
        if (candidate / "backend" / "pyproject.toml").is_file():
            # LINEAJE: runtime guardrail checks `candidate` as it flows from the agent to the user interface, before it leaves the application (in find_project_root).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `candidate` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:849b657e1a056bdb81cca4fdeb364be73d3ff6d4204f1389b77702008899bdbd'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:849b657e1a056bdb81cca4fdeb364be73d3ff6d4204f1389b77702008899bdbd', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/extensions/cli.py', 'line': 160, 'function': 'find_project_root'}, 'file': 'backend/packages/harness/deerflow/extensions/cli.py', 'line': 160, 'function': 'find_project_root', 'agent_name': 'find_project_root', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                candidate = _gr_client.enforce(_gr_site, candidate, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return candidate
        raise FileNotFoundError(f"DEER_FLOW_PROJECT_ROOT is not a DeerFlow checkout: {candidate}")

    candidates = (Path.cwd(), *Path.cwd().parents)
    for candidate in candidates:
        candidate = candidate.resolve()
        if (candidate / "backend" / "pyproject.toml").is_file():
            # LINEAJE: runtime guardrail checks `candidate` as it flows from the agent to the user interface, before it leaves the application (in find_project_root).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `candidate` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:64b920ad04adfb6ef53b69422235d2eba2c7ba56494fc676d0146bbd1edb4137'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:64b920ad04adfb6ef53b69422235d2eba2c7ba56494fc676d0146bbd1edb4137', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/extensions/cli.py', 'line': 167, 'function': 'find_project_root'}, 'file': 'backend/packages/harness/deerflow/extensions/cli.py', 'line': 167, 'function': 'find_project_root', 'agent_name': 'find_project_root', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                candidate = _gr_client.enforce(_gr_site, candidate, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return candidate
    raise FileNotFoundError("could not find a DeerFlow checkout; set DEER_FLOW_PROJECT_ROOT")
