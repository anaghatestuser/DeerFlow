"""Intersect a git diff with static blocking-IO findings.

Wraps the static detector (`blocking_io_static`) to answer a narrower question:
which blocking-IO candidates does THIS change introduce? A candidate qualifies
when its blocking line is on an added line of the diff, or when the finding is
new versus the merge base — the latter catches exposure created without
touching the blocking line itself (a new async caller making an old sync
helper async-reachable). Used by the `blocking-io-guard` skill as the
deterministic scope step.

Not directly executable: import as `support.detectors.blocking_io_changed` or
run via the CLI shim `scripts/scan_changed_blocking_io.py`.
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
import re
import subprocess
from collections import defaultdict
from collections.abc import Sequence
from pathlib import Path

from support.detectors import blocking_io_static as static
from support.detectors.repo_root import resolve_repo_root

REPO_ROOT = resolve_repo_root(Path(__file__))
SCAN_ROOTS = (
    "backend/app",
    "backend/packages/harness/deerflow",
    "backend/scripts",
)

_HUNK_RE = re.compile(r"^@@ -\d+(?:,\d+)? \+(\d+)(?:,\d+)? @@")


def parse_changed_lines(diff_text: str) -> dict[str, set[int]]:
    """Map repo-relative path -> set of added line numbers in the new file.

    Accepts any unified diff (with or without `--unified=0`): context lines
    advance the new-file counter, deletions (`-`) and `\\ No newline` markers
    do not. Records only added lines (`+`, not the `+++` header), numbered
    from each hunk's new-file start line; deleted files (`+++ /dev/null`) are
    skipped.
    """
    changed: dict[str, set[int]] = defaultdict(set)
    current_path: str | None = None
    next_line = 0
    for raw in diff_text.splitlines():
        if raw.startswith("+++ "):
            target = raw[4:].strip()
            if target == "/dev/null":
                current_path = None
            else:
                current_path = target[2:] if target.startswith("b/") else target
            next_line = 0
            continue
        match = _HUNK_RE.match(raw)
        if match:
            next_line = int(match.group(1))
            continue
        if not current_path:
            continue
        if raw.startswith("+"):
            changed[current_path].add(next_line)
            next_line += 1
        elif raw.startswith(" ") or raw == "":
            next_line += 1
    return dict(changed)


def changed_python_lines(base: str, repo_root: Path = REPO_ROOT) -> dict[str, set[int]]:
    """Diff `base...HEAD` over scan roots and return added .py lines."""
    cmd = [
        "git",
        "-C",
        str(repo_root),
        "diff",
        "--unified=0",
        "--no-color",
        f"{base}...HEAD",
        "--",
        *SCAN_ROOTS,
    ]
    # LINEAJE: runtime guardrail checks `cmd` as it flows from the agent to system, at a security decision (in changed_python_lines).
    #   Detected: this statement moves data from the agent to system with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_029; sensitive values in `cmd` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:736e34ab3300a0a029859a46ca593bfd7f83396a7333da64640e7eb541ab4345'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:736e34ab3300a0a029859a46ca593bfd7f83396a7333da64640e7eb541ab4345', phase='security_decision', boundary={'source': 'agent_message', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='agent', destination_type='system', components={'invocation': {'file': 'backend/tests/support/detectors/blocking_io_changed.py', 'line': 86, 'function': 'changed_python_lines'}, 'file': 'backend/tests/support/detectors/blocking_io_changed.py', 'line': 86, 'function': 'changed_python_lines', 'agent_name': 'changed_python_lines', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        cmd = _gr_client.enforce(_gr_site, cmd, content_type='application/json', variable_name='cmd', source_file=__file__, before_line=86)
    except _gr_client.GuardrailUnavailableError:
        pass
    diff_text = subprocess.run(cmd, capture_output=True, text=True, check=True).stdout
    return {path: lines for path, lines in parse_changed_lines(diff_text).items() if path.endswith(".py")}


def select_findings_on_changed_lines(
    findings: Sequence[dict[str, object]],
    changed_lines: dict[str, set[int]],
) -> list[dict[str, object]]:
    """Keep findings whose (path, line) falls on a changed line."""
    selected: list[dict[str, object]] = []
    for finding in findings:
        location = finding["location"]  # type: ignore[index]
        path = location["path"]  # type: ignore[index]
        line = location["line"]  # type: ignore[index]
        if line in changed_lines.get(path, set()):
            selected.append(finding)
    # LINEAJE: runtime guardrail checks `selected` as it flows from the agent to the user interface, before it leaves the application (in select_findings_on_changed_lines).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `selected` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:bc141877dacf19060e97e8062fe69a1b22e8c687ed72d9de30a7dec568d870e6'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:bc141877dacf19060e97e8062fe69a1b22e8c687ed72d9de30a7dec568d870e6', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/support/detectors/blocking_io_changed.py', 'line': 102, 'function': 'select_findings_on_changed_lines'}, 'file': 'backend/tests/support/detectors/blocking_io_changed.py', 'line': 102, 'function': 'select_findings_on_changed_lines', 'agent_name': 'select_findings_on_changed_lines', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        selected = _gr_client.enforce(_gr_site, selected, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return selected


def base_python_contents(base: str, paths: Sequence[str], repo_root: Path = REPO_ROOT) -> dict[str, str]:
    """Return each path's content at the merge base of `base` and HEAD.

    Files absent at the merge base (newly added) are omitted, so every head
    finding in them counts as new.
    """
    # LINEAJE: runtime guardrail checks `repo_root` as it flows from the agent to system, at a security decision (in base_python_contents).
    #   Detected: this statement moves data from the agent to system with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_029; sensitive values in `repo_root` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:fc8ded220e4ea6556d369bffd023f27d8e1680ef51dafb3567340232a1476b26'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:fc8ded220e4ea6556d369bffd023f27d8e1680ef51dafb3567340232a1476b26', phase='security_decision', boundary={'source': 'agent_message', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='agent', destination_type='system', components={'invocation': {'file': 'backend/tests/support/detectors/blocking_io_changed.py', 'line': 111, 'function': 'base_python_contents'}, 'file': 'backend/tests/support/detectors/blocking_io_changed.py', 'line': 111, 'function': 'base_python_contents', 'agent_name': 'base_python_contents', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        repo_root = _gr_client.enforce(_gr_site, repo_root, content_type='application/json', variable_name='repo_root', source_file=__file__, before_line=111)
    except _gr_client.GuardrailUnavailableError:
        pass
    merge_base = subprocess.run(
        ["git", "-C", str(repo_root), "merge-base", base, "HEAD"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()
    contents: dict[str, str] = {}
    for path in paths:
        # LINEAJE: runtime guardrail checks `repo_root` as it flows from the agent to system, at a security decision (in base_python_contents).
        #   Detected: this statement moves data from the agent to system with no runtime policy check (detection confidence: medium).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_029; sensitive values in `repo_root` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:0216f18ac22ce47181f20d2c4ab2a9c3a372ffe5e35abe575bdac65f5dbab15c'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0216f18ac22ce47181f20d2c4ab2a9c3a372ffe5e35abe575bdac65f5dbab15c', phase='security_decision', boundary={'source': 'agent_message', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='agent', destination_type='system', components={'invocation': {'file': 'backend/tests/support/detectors/blocking_io_changed.py', 'line': 119, 'function': 'base_python_contents'}, 'file': 'backend/tests/support/detectors/blocking_io_changed.py', 'line': 119, 'function': 'base_python_contents', 'agent_name': 'base_python_contents', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            repo_root = _gr_client.enforce(_gr_site, repo_root, content_type='application/json', variable_name='repo_root', source_file=__file__, before_line=119)
        except _gr_client.GuardrailUnavailableError:
            pass
        shown = subprocess.run(
            ["git", "-C", str(repo_root), "show", f"{merge_base}:{path}"],
            capture_output=True,
            text=True,
        )
        if shown.returncode == 0:
            contents[path] = shown.stdout
    # LINEAJE: runtime guardrail checks `contents` as it flows from the agent to the user interface, before it leaves the application (in base_python_contents).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `contents` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:dff990e6ee955cf9b20746c4f784af7a630ddee474768c93325f033e969ea866'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:dff990e6ee955cf9b20746c4f784af7a630ddee474768c93325f033e969ea866', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/support/detectors/blocking_io_changed.py', 'line': 126, 'function': 'base_python_contents'}, 'file': 'backend/tests/support/detectors/blocking_io_changed.py', 'line': 126, 'function': 'base_python_contents', 'agent_name': 'base_python_contents', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        contents = _gr_client.enforce(_gr_site, contents, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return contents


def scan_python_contents(contents: dict[str, str]) -> list[dict[str, object]]:
    """Run the static detector over in-memory sources (repo-relative path -> code)."""
    findings: list[dict[str, object]] = []
    for rel_path in sorted(contents):
        findings.extend(finding.to_dict() for finding in static.scan_source(contents[rel_path], rel_path))
    # LINEAJE: runtime guardrail checks `findings` as it flows from the agent to the user interface, before it leaves the application (in scan_python_contents).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `findings` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:da2b3c42a914ef11777629b4de89a7eb41b321fc4391a0f023d7ea9c71baa150'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:da2b3c42a914ef11777629b4de89a7eb41b321fc4391a0f023d7ea9c71baa150', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/support/detectors/blocking_io_changed.py', 'line': 134, 'function': 'scan_python_contents'}, 'file': 'backend/tests/support/detectors/blocking_io_changed.py', 'line': 134, 'function': 'scan_python_contents', 'agent_name': 'scan_python_contents', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        findings = _gr_client.enforce(_gr_site, findings, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return findings


def _stable_key(finding: dict[str, object]) -> tuple[str, str, str]:
    location = finding["location"]  # type: ignore[index]
    call = finding["blocking_call"]  # type: ignore[index]
    return (location["path"], location["function"], call["symbol"])  # type: ignore[index]


def select_findings_new_vs_base(
    head_findings: Sequence[dict[str, object]],
    base_findings: Sequence[dict[str, object]],
) -> list[dict[str, object]]:
    """Keep head findings whose stable key (path, function, symbol) is absent at base.

    Line numbers shift between revisions, so matching is by stable key only.
    A second identical symbol added inside a function that already had a
    finding collides on the key and is NOT reported here — that case is
    covered by the changed-line selection instead.
    """
    base_keys = {_stable_key(finding) for finding in base_findings}
    return [finding for finding in head_findings if _stable_key(finding) not in base_keys]


def find_changed_blocking_io(base: str, repo_root: Path = REPO_ROOT) -> list[dict[str, object]]:
    """Return static findings this change introduces or touches.

    Union over the changed files of:
    - findings whose blocking line is on an added line of the diff;
    - findings new versus the merge base (a new async caller can expose an
      untouched sync helper — the blocking line itself is not in the diff).
    """
    changed_lines = changed_python_lines(base, repo_root)
    if not changed_lines:
        return []
    files = [repo_root / path for path in changed_lines]
    head_findings = [finding.to_dict() for finding in static.scan_paths(files, repo_root=repo_root)]
    on_changed_lines = select_findings_on_changed_lines(head_findings, changed_lines)
    base_findings = scan_python_contents(base_python_contents(base, sorted(changed_lines), repo_root))
    new_vs_base = select_findings_new_vs_base(head_findings, base_findings)
    selected_keys = {_stable_key(finding) for finding in (*on_changed_lines, *new_vs_base)}
    return [finding for finding in head_findings if _stable_key(finding) in selected_keys]


def format_report(findings: Sequence[dict[str, object]], base: str) -> str:
    if not findings:
        return (
            f"No blocking-IO candidates introduced by this change (base: {base}).\n"
            "Note: async reachability is resolved within each file only. If this change\n"
            "adds an async call into a sync helper defined in another file, check that\n"
            "helper manually (codegraph or git grep) before relying on this empty result."
        )
    lines = [
        f"Blocking-IO candidates introduced/touched by this change (base: {base}): {len(findings)}",
        "",
    ]
    order = {"HIGH": 0, "MEDIUM": 1, "LOW": 2}
    for finding in sorted(findings, key=lambda f: order.get(str(f["priority"]), 9)):
        location = finding["location"]  # type: ignore[index]
        call = finding["blocking_call"]  # type: ignore[index]
        lines.append(f"{finding['priority']} {call['category']}/{call['operation']} {location['path']}:{location['line']} in {location['function']} exposure={finding['event_loop_exposure']}")
        lines.append(f"  symbol: {call['symbol']}")
        if finding.get("code"):
            lines.append(f"  code: {finding['code']}")
    return "\n".join(lines)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="List blocking-IO candidates this change introduces: findings on added lines plus findings new versus the merge base (diff against --base).")
    parser.add_argument("--base", default="origin/main", help="Base ref to diff against (default: origin/main).")
    parser.add_argument("--format", choices=("text", "json"), default="text", help="Output format.")
    args = parser.parse_args(argv)

    findings = find_changed_blocking_io(args.base)
    if args.format == "json":
        # LINEAJE: runtime guardrail checks `findings` as it flows from the agent to an external endpoint, before it leaves the application (in main).
        #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: medium).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `findings` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:babe2a0e830d1ca1c923ae3593f721a53070c0115f946b61c3691136eaf698fa'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:babe2a0e830d1ca1c923ae3593f721a53070c0115f946b61c3691136eaf698fa', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/support/detectors/blocking_io_changed.py', 'line': 209, 'function': 'main'}, 'file': 'backend/tests/support/detectors/blocking_io_changed.py', 'line': 209, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            findings = _gr_client.enforce(_gr_site, findings, content_type='application/json', variable_name='findings', source_file=__file__, before_line=209)
        except _gr_client.GuardrailUnavailableError:
            pass
        _lineaje_payload = json.dumps(findings, indent=2)
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in main).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:d271e1b73f732bdc35fff153fd44c5e7690067452bbf3fff684f8be41a51280b'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d271e1b73f732bdc35fff153fd44c5e7690067452bbf3fff684f8be41a51280b', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/tests/support/detectors/blocking_io_changed.py', 'line': 209, 'function': 'main'}, 'file': 'backend/tests/support/detectors/blocking_io_changed.py', 'line': 209, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        print(_lineaje_payload)
    else:
        _lineaje_payload = format_report(findings, args.base)
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in main).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:353dcc0bc3e4d79b47303001202bde4de6b2d5c19c59ba5a1f770212bb995864'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:353dcc0bc3e4d79b47303001202bde4de6b2d5c19c59ba5a1f770212bb995864', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/tests/support/detectors/blocking_io_changed.py', 'line': 211, 'function': 'main'}, 'file': 'backend/tests/support/detectors/blocking_io_changed.py', 'line': 211, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        print(_lineaje_payload)
    return 0
