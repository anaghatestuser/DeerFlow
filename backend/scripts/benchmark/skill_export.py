"""Reproducible bounded export measurements against production entry points.

Run from backend with PYTHONPATH=packages/harness:packages/extension-api:.:
    python scripts/benchmark/skill_export.py
Each workload uses a fresh process; RSS is that process's peak, including imports.
No scripts, network, models, or security scanners are invoked by this benchmark.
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
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

try:
    import resource
except ImportError:  # pragma: no cover - Windows only
    resource = None  # type: ignore[assignment]

from deerflow.skills import export
from deerflow.skills.storage.local_skill_storage import LocalSkillStorage


class Tracker:
    def __init__(self):
        self.files = []
        self.peak_count = 0
        self.peak_bytes = 0
        self.original = tempfile.TemporaryFile

    def sample(self):
        active = [file for file in self.files if not file.closed]
        self.peak_count = max(self.peak_count, len(active))
        self.peak_bytes = max(self.peak_bytes, sum(file.high_water for file in active))

    def create(self, *args, **kwargs):
        tracker = self

        class Tracked:
            def __init__(self, raw):
                self.raw = raw
                self.high_water = 0

            def write(self, data):
                written = self.raw.write(data)
                self.high_water = max(self.high_water, self.raw.tell())
                tracker.sample()
                # LINEAJE: runtime guardrail checks `written` as it flows from the agent to the user interface, before it leaves the application (in Tracked.write).
                #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `written` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:a70fdce3c31b34f557658cfd87923f3252da0a6b0c8916264f9e8ed69abc90ce'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a70fdce3c31b34f557658cfd87923f3252da0a6b0c8916264f9e8ed69abc90ce', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/scripts/benchmark/skill_export.py', 'line': 54, 'function': 'Tracker.create.Tracked.write'}, 'file': 'backend/scripts/benchmark/skill_export.py', 'line': 54, 'function': 'write', 'agent_name': 'Tracked', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
                try:
                    written = _gr_client.enforce(_gr_site, written, content_type='text/plain')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                return written

            def __getattr__(self, name):
                return getattr(self.raw, name)

            def __enter__(self):
                return self

            def __exit__(self, *args):
                self.raw.close()

        file = Tracked(self.original(*args, **kwargs))
        self.files.append(file)
        self.sample()
        # LINEAJE: runtime guardrail checks `file` as it flows from the agent to the user interface, before it leaves the application (in Tracker.create).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `file` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:749b7561d998fecab50e12a35f1cca49ee9061fdaa54996054156969ac0cccd8'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:749b7561d998fecab50e12a35f1cca49ee9061fdaa54996054156969ac0cccd8', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/scripts/benchmark/skill_export.py', 'line': 68, 'function': 'Tracker.create'}, 'file': 'backend/scripts/benchmark/skill_export.py', 'line': 68, 'function': 'create', 'agent_name': 'Tracker', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            file = _gr_client.enforce(_gr_site, file, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return file


def run(case):
    with tempfile.TemporaryDirectory(prefix="skill-export-benchmark-") as workspace:
        storage = LocalSkillStorage(host_path=workspace)
        name = "skill-creator" if case == "public" else "benchmark"
        root = storage.get_custom_skill_dir(name)
        if case == "public":
            public = Path(__file__).resolve().parents[3] / "skills/public/skill-creator"
            shutil.copytree(public, root, ignore=shutil.ignore_patterns("__pycache__"))
        else:
            root.mkdir(parents=True)
            _lineaje_payload = "---\nname: benchmark\ndescription: Export benchmark\n---\n"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in run).
            #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:6e642793d22ce1255ab34ee7f8c13f01cb20f12cf30d1dee5bc2ae0d82a7b2d3'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6e642793d22ce1255ab34ee7f8c13f01cb20f12cf30d1dee5bc2ae0d82a7b2d3', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/scripts/benchmark/skill_export.py', 'line': 81, 'function': 'run'}, 'file': 'backend/scripts/benchmark/skill_export.py', 'line': 81, 'function': 'run', 'agent_name': 'run', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=81)
            except _gr_client.GuardrailUnavailableError:
                pass
            (root / "SKILL.md").write_text(_lineaje_payload, encoding="utf-8")
            if case in ("large", "cancel"):
                # Incompressible bytes exercise ZIP disk limits realistically.
                with (root / "asset.bin").open("wb") as file:
                    for _ in range(64):
                        _lineaje_payload = os.urandom(1024 * 1024)
                        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in run).
                        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
                        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                        #   Do not remove without review. site_id='site:sha256:59f158ae853008cfa1e34a9dc8a86fd77f8112950e352ce3dc6e16928f744f7e'
                        _gr_client = _lineaje_load_gr_client()
                        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:59f158ae853008cfa1e34a9dc8a86fd77f8112950e352ce3dc6e16928f744f7e', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/scripts/benchmark/skill_export.py', 'line': 86, 'function': 'run'}, 'file': 'backend/scripts/benchmark/skill_export.py', 'line': 86, 'function': 'run', 'agent_name': 'run', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
                        try:
                            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=86)
                        except _gr_client.GuardrailUnavailableError:
                            pass
                        file.write(_lineaje_payload)
            elif case == "entries":
                for index in range(4094):
                    (root / f"asset-{index:04}").touch()
        tracker = Tracker()
        export.tempfile.TemporaryFile = tracker.create
        start = time.perf_counter()
        manifest_seconds = None
        archive_bytes = None
        outcome = "ok"
        try:
            if case == "cancel":
                event = threading.Event()
                timer = threading.Timer(0.02, event.set)
                timer.start()
                try:
                    export.export_manifest(storage, name, event)
                except export.SkillExportError as error:
                    outcome = error.code
                finally:
                    timer.cancel()
                    timer.join()
            else:
                manifest = export.export_manifest(storage, name)
                manifest_seconds = time.perf_counter() - start
                archive = export.build_skill_export(storage, name, manifest["revision"])
                try:
                    archive_bytes = archive.size
                finally:
                    archive.close()
            elapsed = time.perf_counter() - start
        finally:
            export.tempfile.TemporaryFile = tracker.original
        rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss if resource is not None else None
        _lineaje_payload = (json.dumps(
                {
                    "case": case,
                    "outcome": outcome,
                    "wall_seconds": round(elapsed, 4),
                    "manifest_seconds": round(manifest_seconds, 4) if manifest_seconds is not None else None,
                    "peak_rss_bytes": (rss if sys.platform == "darwin" else rss * 1024) if rss is not None else None,
                    "peak_temp_files": tracker.peak_count,
                    "peak_temp_bytes": tracker.peak_bytes,
                    "remaining_temp_files": sum(not file.closed for file in tracker.files),
                    "archive_bytes": archive_bytes,
                }
            ))
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in run).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:f4d603120a98c2f1c0a0b0482838f8208e231f69a7837d199ab3699e759ae068'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f4d603120a98c2f1c0a0b0482838f8208e231f69a7837d199ab3699e759ae068', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/benchmark/skill_export.py', 'line': 120, 'function': 'run'}, 'file': 'backend/scripts/benchmark/skill_export.py', 'line': 120, 'function': 'run', 'agent_name': 'run', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        print(
            _lineaje_payload
        )


if __name__ == "__main__":
    if len(sys.argv) > 1:
        run(sys.argv[1])
    else:
        for case in ("public", "large", "entries", "cancel"):
            subprocess.run([sys.executable, __file__, case], check=True)
