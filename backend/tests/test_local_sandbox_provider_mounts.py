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

import errno
import os
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from deerflow.sandbox.local import local_sandbox
from deerflow.sandbox.local.local_sandbox import LocalSandbox, PathMapping
from deerflow.sandbox.local.local_sandbox_provider import LocalSandboxProvider


def _symlink_to(target, link, *, target_is_directory=False):
    try:
        link.symlink_to(target, target_is_directory=target_is_directory)
    except (NotImplementedError, OSError) as exc:
        pytest.skip(f"symlinks are not available: {exc}")


class TestPathMapping:
    def test_path_mapping_dataclass(self):
        mapping = PathMapping(container_path="/mnt/skills", local_path="/home/user/skills", read_only=True)
        assert mapping.container_path == "/mnt/skills"
        assert mapping.local_path == "/home/user/skills"
        assert mapping.read_only is True

    def test_path_mapping_defaults_to_false(self):
        mapping = PathMapping(container_path="/mnt/data", local_path="/home/user/data")
        assert mapping.read_only is False


class TestLocalSandboxPathResolution:
    def test_resolve_path_exact_match(self):
        sandbox = LocalSandbox(
            "test",
            [
                PathMapping(container_path="/mnt/skills", local_path="/home/user/skills"),
            ],
        )
        resolved = sandbox._resolve_path("/mnt/skills")
        assert resolved == str(Path("/home/user/skills").resolve())

    def test_resolve_path_nested_path(self):
        sandbox = LocalSandbox(
            "test",
            [
                PathMapping(container_path="/mnt/skills", local_path="/home/user/skills"),
            ],
        )
        resolved = sandbox._resolve_path("/mnt/skills/agent/prompt.py")
        assert resolved == str(Path("/home/user/skills/agent/prompt.py").resolve())

    def test_resolve_path_no_mapping(self):
        sandbox = LocalSandbox(
            "test",
            [
                PathMapping(container_path="/mnt/skills", local_path="/home/user/skills"),
            ],
        )
        resolved = sandbox._resolve_path("/mnt/other/file.txt")
        assert resolved == "/mnt/other/file.txt"

    def test_resolve_path_longest_prefix_first(self):
        sandbox = LocalSandbox(
            "test",
            [
                PathMapping(container_path="/mnt/skills", local_path="/home/user/skills"),
                PathMapping(container_path="/mnt", local_path="/var/mnt"),
            ],
        )
        resolved = sandbox._resolve_path("/mnt/skills/file.py")
        # Should match /mnt/skills first (longer prefix)
        assert resolved == str(Path("/home/user/skills/file.py").resolve())

    def test_reverse_resolve_path_exact_match(self, tmp_path):
        skills_dir = tmp_path / "skills"
        skills_dir.mkdir()
        sandbox = LocalSandbox(
            "test",
            [
                PathMapping(container_path="/mnt/skills", local_path=str(skills_dir)),
            ],
        )
        resolved = sandbox._reverse_resolve_path(str(skills_dir))
        assert resolved == "/mnt/skills"

    def test_reverse_resolve_path_nested(self, tmp_path):
        skills_dir = tmp_path / "skills"
        skills_dir.mkdir()
        file_path = skills_dir / "agent" / "prompt.py"
        file_path.parent.mkdir()
        _lineaje_payload = "test"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestLocalSandboxPathResolution.test_reverse_resolve_path_nested).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:bfb815255d092ac211a0dd7b4b86d08655e2ce7375bb157faca6fb5ca51a0849'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:bfb815255d092ac211a0dd7b4b86d08655e2ce7375bb157faca6fb5ca51a0849', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_sandbox_provider_mounts.py', 'line': 95, 'function': 'TestLocalSandboxPathResolution.test_reverse_resolve_path_nested'}, 'file': 'backend/tests/test_local_sandbox_provider_mounts.py', 'line': 95, 'function': 'test_reverse_resolve_path_nested', 'agent_name': 'TestLocalSandboxPathResolution', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=95)
        except _gr_client.GuardrailUnavailableError:
            pass
        file_path.write_text(_lineaje_payload)

        sandbox = LocalSandbox(
            "test",
            [
                PathMapping(container_path="/mnt/skills", local_path=str(skills_dir)),
            ],
        )
        resolved = sandbox._reverse_resolve_path(str(file_path))
        assert resolved == "/mnt/skills/agent/prompt.py"


class TestReadOnlyPath:
    def test_is_read_only_true(self):
        sandbox = LocalSandbox(
            "test",
            [
                PathMapping(container_path="/mnt/skills", local_path="/home/user/skills", read_only=True),
            ],
        )
        assert sandbox._is_read_only_path("/home/user/skills/file.py") is True

    def test_is_read_only_false_for_writable(self):
        sandbox = LocalSandbox(
            "test",
            [
                PathMapping(container_path="/mnt/data", local_path="/home/user/data", read_only=False),
            ],
        )
        assert sandbox._is_read_only_path("/home/user/data/file.txt") is False

    def test_is_read_only_false_for_unmapped_path(self):
        sandbox = LocalSandbox(
            "test",
            [
                PathMapping(container_path="/mnt/skills", local_path="/home/user/skills", read_only=True),
            ],
        )
        # Path not under any mapping
        assert sandbox._is_read_only_path("/tmp/other/file.txt") is False

    def test_is_read_only_true_for_exact_match(self):
        sandbox = LocalSandbox(
            "test",
            [
                PathMapping(container_path="/mnt/skills", local_path="/home/user/skills", read_only=True),
            ],
        )
        assert sandbox._is_read_only_path("/home/user/skills") is True

    def test_write_file_blocked_on_read_only(self, tmp_path):
        skills_dir = tmp_path / "skills"
        skills_dir.mkdir()

        sandbox = LocalSandbox(
            "test",
            [
                PathMapping(container_path="/mnt/skills", local_path=str(skills_dir), read_only=True),
            ],
        )
        # Skills dir is read-only, write should be blocked
        with pytest.raises(OSError) as exc_info:
            sandbox.write_file("/mnt/skills/new_file.py", "content")
        assert exc_info.value.errno == errno.EROFS

    def test_bash_write_to_projected_copy_does_not_mutate_source(self, tmp_path):
        source = tmp_path / "canonical" / "SKILL.md"
        view = tmp_path / "skills_view" / "public" / "demo" / "SKILL.md"
        source.parent.mkdir(parents=True)
        view.parent.mkdir(parents=True)
        _lineaje_payload = "ORIGINAL\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestReadOnlyPath.test_bash_write_to_projected_copy_does_not_mutate_source).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:7cde7e3813a5fd700e566c416d8e5b4531d624c5b9bddbd66f29897f1a172ba2'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:7cde7e3813a5fd700e566c416d8e5b4531d624c5b9bddbd66f29897f1a172ba2', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_sandbox_provider_mounts.py', 'line': 165, 'function': 'TestReadOnlyPath.test_bash_write_to_projected_copy_does_not_mutate_source'}, 'file': 'backend/tests/test_local_sandbox_provider_mounts.py', 'line': 165, 'function': 'test_bash_write_to_projected_copy_does_not_mutate_source', 'agent_name': 'TestReadOnlyPath', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=165)
        except _gr_client.GuardrailUnavailableError:
            pass
        source.write_text(_lineaje_payload, encoding="utf-8")
        from deerflow.skills.projection import _copy_into_view

        _copy_into_view(str(source), str(view))
        assert view.stat().st_ino != source.stat().st_ino

        sandbox = LocalSandbox(
            "test",
            [
                PathMapping(container_path="/mnt/skills/public/demo", local_path=str(view.parent), read_only=True),
            ],
        )
        sandbox.execute_command("python -c \"from pathlib import Path; Path(r'/mnt/skills/public/demo/SKILL.md').write_text('MUTATED\\n', encoding='utf-8')\"")
        assert source.read_text(encoding="utf-8") == "ORIGINAL\n"
        assert view.read_text(encoding="utf-8") == "MUTATED\n"

    def test_write_file_allowed_on_writable_mount(self, tmp_path):
        data_dir = tmp_path / "data"
        data_dir.mkdir()

        sandbox = LocalSandbox(
            "test",
            [
                PathMapping(container_path="/mnt/data", local_path=str(data_dir), read_only=False),
            ],
        )
        sandbox.write_file("/mnt/data/file.txt", "content")
        assert (data_dir / "file.txt").read_text() == "content"

    def test_update_file_blocked_on_read_only(self, tmp_path):
        skills_dir = tmp_path / "skills"
        skills_dir.mkdir()
        existing_file = skills_dir / "existing.py"
        _lineaje_payload = b"original"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestReadOnlyPath.test_update_file_blocked_on_read_only).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:0ef307c9f31a375dbb18d40daa40193eae0a7486e9526df702b5c8dbfb65bb57'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0ef307c9f31a375dbb18d40daa40193eae0a7486e9526df702b5c8dbfb65bb57', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_sandbox_provider_mounts.py', 'line': 198, 'function': 'TestReadOnlyPath.test_update_file_blocked_on_read_only'}, 'file': 'backend/tests/test_local_sandbox_provider_mounts.py', 'line': 198, 'function': 'test_update_file_blocked_on_read_only', 'agent_name': 'TestReadOnlyPath', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=198)
        except _gr_client.GuardrailUnavailableError:
            pass
        existing_file.write_bytes(_lineaje_payload)

        sandbox = LocalSandbox(
            "test",
            [
                PathMapping(container_path="/mnt/skills", local_path=str(skills_dir), read_only=True),
            ],
        )
        with pytest.raises(OSError) as exc_info:
            sandbox.update_file("/mnt/skills/existing.py", b"updated")
        assert exc_info.value.errno == errno.EROFS


class TestSymlinkEscapes:
    def test_read_file_blocks_symlink_escape_from_mount(self, tmp_path):
        mount_dir = tmp_path / "mount"
        mount_dir.mkdir()
        outside_dir = tmp_path / "outside"
        outside_dir.mkdir()
        _lineaje_payload = "secret"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestSymlinkEscapes.test_read_file_blocks_symlink_escape_from_mount).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:6d6ba042e0b10a8f7e51829078b9abb044d5100d480f30c27009ea955a28b993'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6d6ba042e0b10a8f7e51829078b9abb044d5100d480f30c27009ea955a28b993', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_sandbox_provider_mounts.py', 'line': 217, 'function': 'TestSymlinkEscapes.test_read_file_blocks_symlink_escape_from_mount'}, 'file': 'backend/tests/test_local_sandbox_provider_mounts.py', 'line': 217, 'function': 'test_read_file_blocks_symlink_escape_from_mount', 'agent_name': 'TestSymlinkEscapes', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=217)
        except _gr_client.GuardrailUnavailableError:
            pass
        (outside_dir / "secret.txt").write_text(_lineaje_payload)
        _symlink_to(outside_dir, mount_dir / "escape", target_is_directory=True)

        sandbox = LocalSandbox(
            "test",
            [
                PathMapping(container_path="/mnt/data", local_path=str(mount_dir), read_only=False),
            ],
        )

        with pytest.raises(PermissionError) as exc_info:
            sandbox.read_file("/mnt/data/escape/secret.txt")

        assert exc_info.value.errno == errno.EACCES

    def test_download_file_blocks_symlink_escape_from_mount(self, tmp_path):
        mount_dir = tmp_path / "mount"
        mount_dir.mkdir()
        outside_dir = tmp_path / "outside"
        outside_dir.mkdir()
        _lineaje_payload = b"\x00secret"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestSymlinkEscapes.test_download_file_blocks_symlink_escape_from_mount).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:19122df3169b3d7efeaaf3b0be3036571c53beee253d02df9a86e1c64b5004cc'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:19122df3169b3d7efeaaf3b0be3036571c53beee253d02df9a86e1c64b5004cc', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_sandbox_provider_mounts.py', 'line': 237, 'function': 'TestSymlinkEscapes.test_download_file_blocks_symlink_escape_from_mount'}, 'file': 'backend/tests/test_local_sandbox_provider_mounts.py', 'line': 237, 'function': 'test_download_file_blocks_symlink_escape_from_mount', 'agent_name': 'TestSymlinkEscapes', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=237)
        except _gr_client.GuardrailUnavailableError:
            pass
        (outside_dir / "secret.bin").write_bytes(_lineaje_payload)
        _symlink_to(outside_dir, mount_dir / "escape", target_is_directory=True)

        sandbox = LocalSandbox(
            "test",
            [
                PathMapping(container_path="/mnt/user-data", local_path=str(mount_dir), read_only=False),
            ],
        )

        with pytest.raises(PermissionError) as exc_info:
            sandbox.download_file("/mnt/user-data/escape/secret.bin")

        assert exc_info.value.errno == errno.EACCES

    def test_write_file_blocks_symlink_escape_from_mount(self, tmp_path):
        mount_dir = tmp_path / "mount"
        mount_dir.mkdir()
        outside_dir = tmp_path / "outside"
        outside_dir.mkdir()
        victim = outside_dir / "victim.txt"
        _lineaje_payload = "original"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestSymlinkEscapes.test_write_file_blocks_symlink_escape_from_mount).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:37e7acbf248be3d7e77cb2e315b8baf11373ce50772139ad728b78147143aed7'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:37e7acbf248be3d7e77cb2e315b8baf11373ce50772139ad728b78147143aed7', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_sandbox_provider_mounts.py', 'line': 258, 'function': 'TestSymlinkEscapes.test_write_file_blocks_symlink_escape_from_mount'}, 'file': 'backend/tests/test_local_sandbox_provider_mounts.py', 'line': 258, 'function': 'test_write_file_blocks_symlink_escape_from_mount', 'agent_name': 'TestSymlinkEscapes', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=258)
        except _gr_client.GuardrailUnavailableError:
            pass
        victim.write_text(_lineaje_payload)
        _symlink_to(outside_dir, mount_dir / "escape", target_is_directory=True)

        sandbox = LocalSandbox(
            "test",
            [
                PathMapping(container_path="/mnt/data", local_path=str(mount_dir), read_only=False),
            ],
        )

        with pytest.raises(PermissionError) as exc_info:
            sandbox.write_file("/mnt/data/escape/victim.txt", "changed")

        assert exc_info.value.errno == errno.EACCES
        assert victim.read_text() == "original"

    def test_write_file_uses_matched_read_only_mount_for_symlink_target(self, tmp_path):
        repo_dir = tmp_path / "repo"
        repo_dir.mkdir()
        writable_dir = repo_dir / "writable"
        writable_dir.mkdir()
        _symlink_to(writable_dir, repo_dir / "link-to-writable", target_is_directory=True)

        sandbox = LocalSandbox(
            "test",
            [
                PathMapping(container_path="/mnt/repo", local_path=str(repo_dir), read_only=True),
                PathMapping(container_path="/mnt/repo/writable", local_path=str(writable_dir), read_only=False),
            ],
        )

        with pytest.raises(OSError) as exc_info:
            sandbox.write_file("/mnt/repo/link-to-writable/file.txt", "bypass")

        assert exc_info.value.errno == errno.EROFS
        assert not (writable_dir / "file.txt").exists()

    def test_list_dir_does_not_follow_symlink_escape_from_mount(self, tmp_path):
        mount_dir = tmp_path / "mount"
        mount_dir.mkdir()
        outside_dir = tmp_path / "outside"
        outside_dir.mkdir()
        _lineaje_payload = "secret"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestSymlinkEscapes.test_list_dir_does_not_follow_symlink_escape_from_mount).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:7ba747cef1930291519b0d9653742321257121779b33d53f1b12a88cdd851144'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:7ba747cef1930291519b0d9653742321257121779b33d53f1b12a88cdd851144', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_sandbox_provider_mounts.py', 'line': 300, 'function': 'TestSymlinkEscapes.test_list_dir_does_not_follow_symlink_escape_from_mount'}, 'file': 'backend/tests/test_local_sandbox_provider_mounts.py', 'line': 300, 'function': 'test_list_dir_does_not_follow_symlink_escape_from_mount', 'agent_name': 'TestSymlinkEscapes', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=300)
        except _gr_client.GuardrailUnavailableError:
            pass
        (outside_dir / "secret.txt").write_text(_lineaje_payload)
        _symlink_to(outside_dir, mount_dir / "escape", target_is_directory=True)
        _lineaje_payload = "visible"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestSymlinkEscapes.test_list_dir_does_not_follow_symlink_escape_from_mount).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:1e9fba6db0e64af3a1bb0ae7e29038b1e221795375aad5d88ad4c5c8a61a1858'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1e9fba6db0e64af3a1bb0ae7e29038b1e221795375aad5d88ad4c5c8a61a1858', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_sandbox_provider_mounts.py', 'line': 302, 'function': 'TestSymlinkEscapes.test_list_dir_does_not_follow_symlink_escape_from_mount'}, 'file': 'backend/tests/test_local_sandbox_provider_mounts.py', 'line': 302, 'function': 'test_list_dir_does_not_follow_symlink_escape_from_mount', 'agent_name': 'TestSymlinkEscapes', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=302)
        except _gr_client.GuardrailUnavailableError:
            pass
        (mount_dir / "visible.txt").write_text(_lineaje_payload)

        sandbox = LocalSandbox(
            "test",
            [
                PathMapping(container_path="/mnt/data", local_path=str(mount_dir), read_only=False),
            ],
        )

        entries = sandbox.list_dir("/mnt/data", max_depth=2)

        assert "/mnt/data/visible.txt" in entries
        assert all("secret.txt" not in entry for entry in entries)
        assert all("outside" not in entry for entry in entries)

    def test_list_dir_formats_internal_directory_symlink_like_directory(self, tmp_path):
        mount_dir = tmp_path / "mount"
        nested_dir = mount_dir / "nested"
        linked_dir = nested_dir / "linked-dir"
        linked_dir.mkdir(parents=True)
        _symlink_to(linked_dir, mount_dir / "dir-link", target_is_directory=True)

        sandbox = LocalSandbox(
            "test",
            [
                PathMapping(container_path="/mnt/data", local_path=str(mount_dir), read_only=False),
            ],
        )

        entries = sandbox.list_dir("/mnt/data", max_depth=1)

        assert "/mnt/data/nested/" in entries
        assert "/mnt/data/nested/linked-dir/" in entries
        assert "/mnt/data/dir-link" not in entries

    def test_list_dir_raises_when_path_is_missing(self, tmp_path):
        mount_dir = tmp_path / "mount"
        mount_dir.mkdir()
        sandbox = LocalSandbox(
            "test",
            [
                PathMapping(container_path="/mnt/data", local_path=str(mount_dir), read_only=False),
            ],
        )

        with pytest.raises(FileNotFoundError):
            sandbox.list_dir("/mnt/data/missing")

    def test_list_dir_raises_when_only_nested_virtual_mount_exists(self, tmp_path):
        nested_mount = tmp_path / "nested"
        nested_mount.mkdir()
        sandbox = LocalSandbox(
            "test",
            [
                PathMapping(
                    container_path="/mnt/virtual/deep/child",
                    local_path=str(nested_mount),
                    read_only=True,
                ),
            ],
        )

        with pytest.raises(FileNotFoundError):
            sandbox.list_dir("/mnt/virtual")

    def test_list_dir_raises_when_direct_virtual_mount_is_missing(self, tmp_path):
        sandbox = LocalSandbox(
            "test",
            [
                PathMapping(
                    container_path="/mnt/virtual/child",
                    local_path=str(tmp_path / "missing"),
                    read_only=True,
                ),
            ],
        )

        with pytest.raises(FileNotFoundError):
            sandbox.list_dir("/mnt/virtual")

    def test_list_dir_raises_when_parent_mount_is_a_file(self, tmp_path):
        parent_file = tmp_path / "parent-file"
        _lineaje_payload = "not a directory"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestSymlinkEscapes.test_list_dir_raises_when_parent_mount_is_a_file).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:a8f4504a0c1d64d298dad572b2ff0a43441cd8b27b77ab757eba21d26b1a97d5'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a8f4504a0c1d64d298dad572b2ff0a43441cd8b27b77ab757eba21d26b1a97d5', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_sandbox_provider_mounts.py', 'line': 384, 'function': 'TestSymlinkEscapes.test_list_dir_raises_when_parent_mount_is_a_file'}, 'file': 'backend/tests/test_local_sandbox_provider_mounts.py', 'line': 384, 'function': 'test_list_dir_raises_when_parent_mount_is_a_file', 'agent_name': 'TestSymlinkEscapes', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=384)
        except _gr_client.GuardrailUnavailableError:
            pass
        parent_file.write_text(_lineaje_payload, encoding="utf-8")
        child_mount = tmp_path / "child"
        child_mount.mkdir()
        sandbox = LocalSandbox(
            "test",
            [
                PathMapping(container_path="/mnt/virtual", local_path=str(parent_file), read_only=True),
                PathMapping(container_path="/mnt/virtual/child", local_path=str(child_mount), read_only=True),
            ],
        )

        with pytest.raises(FileNotFoundError):
            sandbox.list_dir("/mnt/virtual")

    def test_list_dir_empty_directory_returns_empty(self, tmp_path):
        mount_dir = tmp_path / "mount"
        mount_dir.mkdir()
        sandbox = LocalSandbox(
            "test",
            [
                PathMapping(container_path="/mnt/data", local_path=str(mount_dir), read_only=False),
            ],
        )

        assert sandbox.list_dir("/mnt/data") == []

    def test_write_file_blocks_symlink_into_nested_read_only_mount(self, tmp_path):
        repo_dir = tmp_path / "repo"
        repo_dir.mkdir()
        protected_dir = repo_dir / "protected"
        protected_dir.mkdir()
        _symlink_to(protected_dir, repo_dir / "link-to-protected", target_is_directory=True)

        sandbox = LocalSandbox(
            "test",
            [
                PathMapping(container_path="/mnt/repo", local_path=str(repo_dir), read_only=False),
                PathMapping(container_path="/mnt/repo/protected", local_path=str(protected_dir), read_only=True),
            ],
        )

        with pytest.raises(OSError) as exc_info:
            sandbox.write_file("/mnt/repo/link-to-protected/file.txt", "bypass")

        assert exc_info.value.errno == errno.EROFS
        assert not (protected_dir / "file.txt").exists()

    def test_update_file_blocks_symlink_into_nested_read_only_mount(self, tmp_path):
        repo_dir = tmp_path / "repo"
        repo_dir.mkdir()
        protected_dir = repo_dir / "protected"
        protected_dir.mkdir()
        existing = protected_dir / "file.txt"
        _lineaje_payload = b"original"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestSymlinkEscapes.test_update_file_blocks_symlink_into_nested_read_only_mount).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:ffe01c370c55bac688c037a01fa1c15dac5b6839426dd603f29e715a38c25a09'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ffe01c370c55bac688c037a01fa1c15dac5b6839426dd603f29e715a38c25a09', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_sandbox_provider_mounts.py', 'line': 437, 'function': 'TestSymlinkEscapes.test_update_file_blocks_symlink_into_nested_read_only_mount'}, 'file': 'backend/tests/test_local_sandbox_provider_mounts.py', 'line': 437, 'function': 'test_update_file_blocks_symlink_into_nested_read_only_mount', 'agent_name': 'TestSymlinkEscapes', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=437)
        except _gr_client.GuardrailUnavailableError:
            pass
        existing.write_bytes(_lineaje_payload)
        _symlink_to(protected_dir, repo_dir / "link-to-protected", target_is_directory=True)

        sandbox = LocalSandbox(
            "test",
            [
                PathMapping(container_path="/mnt/repo", local_path=str(repo_dir), read_only=False),
                PathMapping(container_path="/mnt/repo/protected", local_path=str(protected_dir), read_only=True),
            ],
        )

        with pytest.raises(OSError) as exc_info:
            sandbox.update_file("/mnt/repo/link-to-protected/file.txt", b"changed")

        assert exc_info.value.errno == errno.EROFS
        assert existing.read_bytes() == b"original"


class TestDownloadFileMappings:
    """download_file must use _resolve_path_with_mapping so path resolution, symlink
    containment, and read-only awareness are consistent with read_file."""

    def test_resolves_container_path_via_mapping(self, tmp_path):
        """download_file should resolve container paths through path mappings."""
        data_dir = tmp_path / "data"
        data_dir.mkdir()
        _lineaje_payload = b"\x01\x02\x03"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestDownloadFileMappings.test_resolves_container_path_via_mapping).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:956904b6879f53637b70dbb090b949ea40c401bde929c830334aa2fcc375817a'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:956904b6879f53637b70dbb090b949ea40c401bde929c830334aa2fcc375817a', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_sandbox_provider_mounts.py', 'line': 463, 'function': 'TestDownloadFileMappings.test_resolves_container_path_via_mapping'}, 'file': 'backend/tests/test_local_sandbox_provider_mounts.py', 'line': 463, 'function': 'test_resolves_container_path_via_mapping', 'agent_name': 'TestDownloadFileMappings', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=463)
        except _gr_client.GuardrailUnavailableError:
            pass
        (data_dir / "asset.bin").write_bytes(_lineaje_payload)

        sandbox = LocalSandbox(
            "test",
            [PathMapping(container_path="/mnt/user-data", local_path=str(data_dir))],
        )

        result = sandbox.download_file("/mnt/user-data/asset.bin")

        assert result == b"\x01\x02\x03"

    def test_raises_oserror_with_original_path_when_missing(self, tmp_path):
        """OSError filename should show the container path, not the resolved host path."""
        data_dir = tmp_path / "data"
        data_dir.mkdir()

        sandbox = LocalSandbox(
            "test",
            [PathMapping(container_path="/mnt/user-data", local_path=str(data_dir))],
        )

        with pytest.raises(OSError) as exc_info:
            sandbox.download_file("/mnt/user-data/missing.bin")

        assert exc_info.value.filename == "/mnt/user-data/missing.bin"

    def test_rejects_path_outside_virtual_prefix_and_logs_error(self, tmp_path, caplog):
        """download_file must reject paths outside /mnt/user-data and log the reason."""
        data_dir = tmp_path / "data"
        data_dir.mkdir()
        _lineaje_payload = b"weights"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestDownloadFileMappings.test_rejects_path_outside_virtual_prefix_and_logs_error).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:c3bc872499fc69c0d8c4baea42d7bd15bb79dceb4a099ea1a3872a140433f2f5'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c3bc872499fc69c0d8c4baea42d7bd15bb79dceb4a099ea1a3872a140433f2f5', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_sandbox_provider_mounts.py', 'line': 493, 'function': 'TestDownloadFileMappings.test_rejects_path_outside_virtual_prefix_and_logs_error'}, 'file': 'backend/tests/test_local_sandbox_provider_mounts.py', 'line': 493, 'function': 'test_rejects_path_outside_virtual_prefix_and_logs_error', 'agent_name': 'TestDownloadFileMappings', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=493)
        except _gr_client.GuardrailUnavailableError:
            pass
        (data_dir / "model.bin").write_bytes(_lineaje_payload)

        sandbox = LocalSandbox(
            "test",
            [PathMapping(container_path="/mnt/user-data", local_path=str(data_dir), read_only=True)],
        )

        with caplog.at_level("ERROR"):
            with pytest.raises(PermissionError) as exc_info:
                sandbox.download_file("/mnt/skills/model.bin")

        assert exc_info.value.errno == errno.EACCES
        assert "outside allowed directory" in caplog.text

    def test_readable_from_read_only_mount(self, tmp_path):
        """Read-only mounts must not block download_file — read-only only restricts writes."""
        skills_dir = tmp_path / "skills"
        skills_dir.mkdir()
        _lineaje_payload = b"weights"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestDownloadFileMappings.test_readable_from_read_only_mount).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:54d4d92f48685d1e135efe44e4f63167c3813662d59c6590f133a4bec425c136'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:54d4d92f48685d1e135efe44e4f63167c3813662d59c6590f133a4bec425c136', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_sandbox_provider_mounts.py', 'line': 511, 'function': 'TestDownloadFileMappings.test_readable_from_read_only_mount'}, 'file': 'backend/tests/test_local_sandbox_provider_mounts.py', 'line': 511, 'function': 'test_readable_from_read_only_mount', 'agent_name': 'TestDownloadFileMappings', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=511)
        except _gr_client.GuardrailUnavailableError:
            pass
        (skills_dir / "model.bin").write_bytes(_lineaje_payload)

        sandbox = LocalSandbox(
            "test",
            [PathMapping(container_path="/mnt/user-data", local_path=str(skills_dir), read_only=True)],
        )

        result = sandbox.download_file("/mnt/user-data/model.bin")

        assert result == b"weights"


class TestMultipleMounts:
    def test_multiple_read_write_mounts(self, tmp_path):
        skills_dir = tmp_path / "skills"
        skills_dir.mkdir()
        data_dir = tmp_path / "data"
        data_dir.mkdir()
        external_dir = tmp_path / "external"
        external_dir.mkdir()

        sandbox = LocalSandbox(
            "test",
            [
                PathMapping(container_path="/mnt/skills", local_path=str(skills_dir), read_only=True),
                PathMapping(container_path="/mnt/data", local_path=str(data_dir), read_only=False),
                PathMapping(container_path="/mnt/external", local_path=str(external_dir), read_only=True),
            ],
        )

        # Skills is read-only
        with pytest.raises(OSError):
            sandbox.write_file("/mnt/skills/file.py", "content")

        # Data is writable
        sandbox.write_file("/mnt/data/file.txt", "data content")
        assert (data_dir / "file.txt").read_text() == "data content"

        # External is read-only
        with pytest.raises(OSError):
            sandbox.write_file("/mnt/external/file.txt", "content")

    def test_nested_mounts_writable_under_readonly(self, tmp_path):
        """A writable mount nested under a read-only mount should allow writes."""
        ro_dir = tmp_path / "ro"
        ro_dir.mkdir()
        rw_dir = ro_dir / "writable"
        rw_dir.mkdir()

        sandbox = LocalSandbox(
            "test",
            [
                PathMapping(container_path="/mnt/repo", local_path=str(ro_dir), read_only=True),
                PathMapping(container_path="/mnt/repo/writable", local_path=str(rw_dir), read_only=False),
            ],
        )

        # Parent mount is read-only
        with pytest.raises(OSError):
            sandbox.write_file("/mnt/repo/file.txt", "content")

        # Nested writable mount should allow writes
        sandbox.write_file("/mnt/repo/writable/file.txt", "content")
        assert (rw_dir / "file.txt").read_text() == "content"

    def test_execute_command_path_replacement(self, tmp_path, monkeypatch):
        data_dir = tmp_path / "data"
        data_dir.mkdir()
        test_file = data_dir / "test.txt"
        _lineaje_payload = "hello"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestMultipleMounts.test_execute_command_path_replacement).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:1f07d7e8a44bbc93502f2b0831fcc41a8bd7d1220a4e8ad3d6e8a6153a554bc5'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1f07d7e8a44bbc93502f2b0831fcc41a8bd7d1220a4e8ad3d6e8a6153a554bc5', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_sandbox_provider_mounts.py', 'line': 580, 'function': 'TestMultipleMounts.test_execute_command_path_replacement'}, 'file': 'backend/tests/test_local_sandbox_provider_mounts.py', 'line': 580, 'function': 'test_execute_command_path_replacement', 'agent_name': 'TestMultipleMounts', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=580)
        except _gr_client.GuardrailUnavailableError:
            pass
        test_file.write_text(_lineaje_payload)

        sandbox = LocalSandbox(
            "test",
            [
                PathMapping(container_path="/mnt/data", local_path=str(data_dir)),
            ],
        )

        # Capture the resolved command at the runner seam. POSIX and Windows
        # hosts dispatch through different runners (the Windows MSYS branch
        # spawns the shell directly, so a delegating Popen mock would try to
        # execute a POSIX shell path that does not exist), and the contract
        # under test is the rewritten command, not the execution.
        captured = {}

        def capture_posix(args, timeout, env=None):
            captured["command"] = args
            return ("hello\n", "", 0, False)

        def capture_windows(*args, **kwargs):
            captured["command"] = args[0] if args else []
            return ("hello\n", "", 0, False)

        monkeypatch.setattr("deerflow.sandbox.local.local_sandbox.LocalSandbox._get_shell", lambda self: "/bin/sh")
        monkeypatch.setattr("deerflow.sandbox.local.local_sandbox.LocalSandbox._run_posix_command", staticmethod(capture_posix))
        monkeypatch.setattr("deerflow.sandbox.local.local_sandbox.LocalSandbox._run_windows_command", staticmethod(capture_windows))

        sandbox.execute_command("cat /mnt/data/test.txt")
        # Verify the command received the resolved local path. Both runners
        # receive the argv list, so join it before asserting.
        text = " ".join(captured.get("command", []))
        assert str(data_dir.as_posix()) in text

    def test_reverse_resolve_path_does_not_match_partial_prefix(self, tmp_path):
        foo_dir = tmp_path / "foo"
        foo_dir.mkdir()
        foobar_dir = tmp_path / "foobar"
        foobar_dir.mkdir()
        target = foobar_dir / "file.txt"
        _lineaje_payload = "test"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestMultipleMounts.test_reverse_resolve_path_does_not_match_partial_prefix).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:306539a9a53abda785dc60edab461ee386c27af7b943a4d9ac72f98adc935121'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:306539a9a53abda785dc60edab461ee386c27af7b943a4d9ac72f98adc935121', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_sandbox_provider_mounts.py', 'line': 620, 'function': 'TestMultipleMounts.test_reverse_resolve_path_does_not_match_partial_prefix'}, 'file': 'backend/tests/test_local_sandbox_provider_mounts.py', 'line': 620, 'function': 'test_reverse_resolve_path_does_not_match_partial_prefix', 'agent_name': 'TestMultipleMounts', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=620)
        except _gr_client.GuardrailUnavailableError:
            pass
        target.write_text(_lineaje_payload)

        sandbox = LocalSandbox(
            "test",
            [
                PathMapping(container_path="/mnt/foo", local_path=str(foo_dir)),
            ],
        )

        resolved = sandbox._reverse_resolve_path(str(target))
        assert resolved == str(target.resolve())

    def test_reverse_resolve_paths_in_output_supports_backslash_separator(self, tmp_path):
        mount_dir = tmp_path / "mount"
        mount_dir.mkdir()
        sandbox = LocalSandbox(
            "test",
            [
                PathMapping(container_path="/mnt/data", local_path=str(mount_dir)),
            ],
        )

        output = f"Copied: {mount_dir}\\file.txt"
        masked = sandbox._reverse_resolve_paths_in_output(output)

        assert "/mnt/data/file.txt" in masked
        assert str(mount_dir) not in masked

    @pytest.mark.parametrize("suffix", ["", ":3:needle", " 3 needle"])
    def test_reverse_resolve_keeps_mount_spelling_for_symlink_resolving_outside(self, tmp_path, suffix):
        """A link under a mount whose target is outside every mount must not turn
        into the target's host path.

        ``grep -n`` output (``link.py:3:...``) used to hide this only because the
        whole line was resolved as one nonexistent file; once a match ends at
        ``:``, the link itself is resolved like any whitespace-terminated path.
        """
        workspace = (tmp_path / "workspace").resolve()
        workspace.mkdir()
        outside = tmp_path / "outside"
        outside.mkdir()
        _lineaje_payload = "needle\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestMultipleMounts.test_reverse_resolve_keeps_mount_spelling_for_symlink_resolving_outside).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:ba36c6a98a7eeadf1865399e22eec5444680f2700a42d787bbb93f1be1d910ad'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ba36c6a98a7eeadf1865399e22eec5444680f2700a42d787bbb93f1be1d910ad', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_sandbox_provider_mounts.py', 'line': 661, 'function': 'TestMultipleMounts.test_reverse_resolve_keeps_mount_spelling_for_symlink_resolving_outside'}, 'file': 'backend/tests/test_local_sandbox_provider_mounts.py', 'line': 661, 'function': 'test_reverse_resolve_keeps_mount_spelling_for_symlink_resolving_outside', 'agent_name': 'TestMultipleMounts', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=661)
        except _gr_client.GuardrailUnavailableError:
            pass
        (outside / "secret.py").write_text(_lineaje_payload)
        _symlink_to(outside / "secret.py", workspace / "link.py")
        sandbox = LocalSandbox("test", [PathMapping(container_path="/mnt/user-data/workspace", local_path=str(workspace))])

        masked = sandbox._reverse_resolve_paths_in_output(f"{workspace}/link.py{suffix}")

        assert masked == f"/mnt/user-data/workspace/link.py{suffix}"
        # Structured results take the same path back: ``glob`` returned the target's host path.
        assert sandbox.glob("/mnt/user-data/workspace", "*.py") == (["/mnt/user-data/workspace/link.py"], False)

    def test_reverse_resolve_prefers_the_mount_a_symlink_resolves_into(self, tmp_path):
        """The spelling fallback applies only when resolution leaves every mount."""
        workspace = (tmp_path / "workspace").resolve()
        uploads = (tmp_path / "uploads").resolve()
        workspace.mkdir()
        uploads.mkdir()
        _lineaje_payload = "x\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestMultipleMounts.test_reverse_resolve_prefers_the_mount_a_symlink_resolves_into).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:f2e985925f36579bd72a7dcaeffd3d959f859a6c12eea0d5094b3a3c67794ec7'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f2e985925f36579bd72a7dcaeffd3d959f859a6c12eea0d5094b3a3c67794ec7', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_sandbox_provider_mounts.py', 'line': 677, 'function': 'TestMultipleMounts.test_reverse_resolve_prefers_the_mount_a_symlink_resolves_into'}, 'file': 'backend/tests/test_local_sandbox_provider_mounts.py', 'line': 677, 'function': 'test_reverse_resolve_prefers_the_mount_a_symlink_resolves_into', 'agent_name': 'TestMultipleMounts', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=677)
        except _gr_client.GuardrailUnavailableError:
            pass
        (uploads / "doc.md").write_text(_lineaje_payload)
        _symlink_to(uploads / "doc.md", workspace / "doc.md")
        sandbox = LocalSandbox(
            "test",
            [
                PathMapping(container_path="/mnt/user-data/workspace", local_path=str(workspace)),
                PathMapping(container_path="/mnt/user-data/uploads", local_path=str(uploads)),
            ],
        )

        assert sandbox._reverse_resolve_path(str(workspace / "doc.md")) == "/mnt/user-data/uploads/doc.md"

    def test_reverse_resolve_spelling_fallback_does_not_keep_dot_dot_escapes(self, tmp_path):
        """``mount/../x`` is outside the mount by spelling too, so it must not come
        back as ``/mnt/.../../x`` -- a virtual path forward resolution rejects."""
        workspace = (tmp_path / "workspace").resolve()
        workspace.mkdir()
        sandbox = LocalSandbox("test", [PathMapping(container_path="/mnt/user-data/workspace", local_path=str(workspace))])

        resolved = sandbox._reverse_resolve_path(f"{workspace}/../outside/secret.py")

        assert not resolved.startswith("/mnt/user-data/workspace")


class TestLocalSandboxProviderMounts:
    def test_skill_isolation_capability_fails_closed_when_host_bash_is_enabled(self):
        provider = LocalSandboxProvider.__new__(LocalSandboxProvider)

        with patch(
            "deerflow.sandbox.local.local_sandbox_provider.is_host_bash_allowed",
            return_value=False,
        ):
            assert provider.supports_agent_skill_isolation is True

        with patch(
            "deerflow.sandbox.local.local_sandbox_provider.is_host_bash_allowed",
            return_value=True,
        ):
            assert provider.supports_agent_skill_isolation is False

    def test_thread_mappings_mount_per_user_integration_projections(self, tmp_path):
        from deerflow.config.paths import Paths

        paths = Paths(base_dir=tmp_path / "home")
        skills_dir = tmp_path / "skills"
        (skills_dir / "public").mkdir(parents=True)
        (skills_dir / "custom").mkdir()
        config = SimpleNamespace(
            skills=SimpleNamespace(
                container_path="/mnt/skills",
                get_skills_path=lambda: skills_dir,
                use="deerflow.skills.storage.local_skill_storage:LocalSkillStorage",
            )
        )

        with (
            patch("deerflow.config.get_app_config", return_value=config),
            patch("deerflow.config.paths.get_paths", return_value=paths),
        ):
            alice = LocalSandboxProvider._build_thread_path_mappings("thread-a", user_id="alice")
            bob = LocalSandboxProvider._build_thread_path_mappings("thread-b", user_id="bob")

        alice_integrations = next(mapping for mapping in alice if mapping.container_path == "/mnt/skills/integrations")
        bob_integrations = next(mapping for mapping in bob if mapping.container_path == "/mnt/skills/integrations")
        assert alice_integrations.local_path == str(paths.user_integration_skills_view_dir("alice"))
        assert bob_integrations.local_path == str(paths.user_integration_skills_view_dir("bob"))
        assert alice_integrations.local_path != bob_integrations.local_path
        assert alice_integrations.read_only is True
        assert bob_integrations.read_only is True

    def test_setup_path_mappings_uses_configured_skills_container_path_as_reserved_prefix(self, tmp_path):
        skills_dir = tmp_path / "skills"
        skills_dir.mkdir()
        public_dir = skills_dir / "public"
        public_dir.mkdir()
        custom_dir = tmp_path / "custom"
        custom_dir.mkdir()

        from deerflow.config.sandbox_config import SandboxConfig, VolumeMountConfig

        sandbox_config = SandboxConfig(
            use="deerflow.sandbox.local:LocalSandboxProvider",
            mounts=[
                VolumeMountConfig(host_path=str(custom_dir), container_path="/custom-skills/nested", read_only=False),
            ],
        )
        config = SimpleNamespace(
            skills=SimpleNamespace(container_path="/custom-skills", get_skills_path=lambda: skills_dir, use="deerflow.skills.storage.local_skill_storage:LocalSkillStorage"),
            sandbox=sandbox_config,
        )

        with patch("deerflow.config.get_app_config", return_value=config):
            provider = LocalSandboxProvider()

        # Public skills are the only static skills mount; custom skills are
        # per-user and built dynamically in _build_thread_path_mappings.
        # Custom volume mount /custom-skills/nested is also included (not
        # a reserved prefix like /custom-skills/custom).
        assert [m.container_path for m in provider._path_mappings] == ["/custom-skills/public", "/custom-skills/nested"]

    def test_setup_path_mappings_skips_relative_host_path(self, tmp_path):
        skills_dir = tmp_path / "skills"
        skills_dir.mkdir()
        public_dir = skills_dir / "public"
        public_dir.mkdir()

        from deerflow.config.sandbox_config import SandboxConfig, VolumeMountConfig

        sandbox_config = SandboxConfig(
            use="deerflow.sandbox.local:LocalSandboxProvider",
            mounts=[
                VolumeMountConfig(host_path="relative/path", container_path="/mnt/data", read_only=False),
            ],
        )
        config = SimpleNamespace(
            skills=SimpleNamespace(container_path="/mnt/skills", get_skills_path=lambda: skills_dir, use="deerflow.skills.storage.local_skill_storage:LocalSkillStorage"),
            sandbox=sandbox_config,
        )

        with patch("deerflow.config.get_app_config", return_value=config):
            provider = LocalSandboxProvider()

        # Public skills mount is static; custom skills are per-thread.
        assert [m.container_path for m in provider._path_mappings] == ["/mnt/skills/public"]

    def test_setup_path_mappings_skips_non_absolute_container_path(self, tmp_path):
        skills_dir = tmp_path / "skills"
        skills_dir.mkdir()
        public_dir = skills_dir / "public"
        public_dir.mkdir()
        custom_dir = tmp_path / "custom"
        custom_dir.mkdir()

        from deerflow.config.sandbox_config import SandboxConfig, VolumeMountConfig

        sandbox_config = SandboxConfig(
            use="deerflow.sandbox.local:LocalSandboxProvider",
            mounts=[
                VolumeMountConfig(host_path=str(custom_dir), container_path="mnt/data", read_only=False),
            ],
        )
        config = SimpleNamespace(
            skills=SimpleNamespace(container_path="/mnt/skills", get_skills_path=lambda: skills_dir, use="deerflow.skills.storage.local_skill_storage:LocalSkillStorage"),
            sandbox=sandbox_config,
        )

        with patch("deerflow.config.get_app_config", return_value=config):
            provider = LocalSandboxProvider()

        assert [m.container_path for m in provider._path_mappings] == ["/mnt/skills/public"]

    def test_setup_path_mappings_logs_actionable_error_for_missing_host_path(self, tmp_path, caplog):
        """Regression for #3244.

        When ``sandbox.mounts[].host_path`` is absent from the gateway process's
        filesystem (the typical symptom in Docker production mode: host_path is a
        host machine path that is not bind-mounted into the gateway container),
        the mount is still skipped — but the failure must be a hard-to-miss ERROR
        log with explicit, actionable guidance about Docker bind mounts, not the
        old DEBUG/WARNING that buried the silent failure.
        """
        skills_dir = tmp_path / "skills"
        skills_dir.mkdir()
        public_dir = skills_dir / "public"
        public_dir.mkdir()
        missing_host_path = tmp_path / "does-not-exist"

        from deerflow.config.sandbox_config import SandboxConfig, VolumeMountConfig

        sandbox_config = SandboxConfig(
            use="deerflow.sandbox.local:LocalSandboxProvider",
            mounts=[
                VolumeMountConfig(host_path=str(missing_host_path), container_path="/mnt/knowledge", read_only=True),
            ],
        )
        config = SimpleNamespace(
            skills=SimpleNamespace(container_path="/mnt/skills", get_skills_path=lambda: skills_dir, use="deerflow.skills.storage.local_skill_storage:LocalSkillStorage"),
            sandbox=sandbox_config,
        )

        with caplog.at_level("ERROR", logger="deerflow.sandbox.local.local_sandbox_provider"):
            with patch("deerflow.config.get_app_config", return_value=config):
                provider = LocalSandboxProvider()

        # Silent-skip behaviour is preserved (no breaking change for existing deployments).
        # Only public skills mount is static; custom skills are per-thread.
        assert [m.container_path for m in provider._path_mappings] == ["/mnt/skills/public"]

        # The failure must be observable at ERROR level and reference the offending paths.
        error_records = [r for r in caplog.records if r.levelname == "ERROR"]
        assert error_records, "expected an ERROR log when host_path is missing"
        message = "\n".join(r.getMessage() for r in error_records)
        assert str(missing_host_path) in message
        assert "/mnt/knowledge" in message

        # And it must include actionable Docker guidance so users don't lose hours
        # to a silent empty-mount failure in production.
        lowered = message.lower()
        assert "docker" in lowered
        assert "gateway" in lowered
        assert "docker-compose" in lowered

    def test_write_file_resolves_container_paths_in_content(self, tmp_path):
        """write_file should replace container paths in file content with local paths."""
        data_dir = tmp_path / "data"
        data_dir.mkdir()

        sandbox = LocalSandbox(
            "test",
            [
                PathMapping(container_path="/mnt/data", local_path=str(data_dir)),
            ],
        )
        sandbox.write_file(
            "/mnt/data/script.py",
            'import pathlib\npath = "/mnt/data/output"\nprint(path)',
        )
        written = (data_dir / "script.py").read_text()
        # Container path should be resolved to local path (forward slashes)
        assert str(data_dir).replace("\\", "/") in written
        assert "/mnt/data/output" not in written

    def test_write_file_uses_forward_slashes_on_windows_paths(self, tmp_path):
        """Resolved paths in content should always use forward slashes."""
        data_dir = tmp_path / "data"
        data_dir.mkdir()

        sandbox = LocalSandbox(
            "test",
            [
                PathMapping(container_path="/mnt/data", local_path=str(data_dir)),
            ],
        )
        sandbox.write_file(
            "/mnt/data/config.py",
            'DATA_DIR = "/mnt/data/files"',
        )
        written = (data_dir / "config.py").read_text()
        # Must not contain backslashes that could break escape sequences
        assert "\\" not in written.split("DATA_DIR = ")[1].split("\n")[0]

    def test_read_file_reverse_resolves_local_paths_in_agent_written_files(self, tmp_path):
        """read_file should convert local paths back to container paths in agent-written files."""
        data_dir = tmp_path / "data"
        data_dir.mkdir()

        sandbox = LocalSandbox(
            "test",
            [
                PathMapping(container_path="/mnt/data", local_path=str(data_dir)),
            ],
        )
        # Use write_file so the path is tracked as agent-written
        sandbox.write_file("/mnt/data/info.txt", "File located at: /mnt/data/info.txt")

        content = sandbox.read_file("/mnt/data/info.txt")
        assert "/mnt/data/info.txt" in content

    def test_read_file_does_not_reverse_resolve_non_agent_files(self, tmp_path):
        """read_file should NOT rewrite paths in user-uploaded or external files."""
        data_dir = tmp_path / "data"
        data_dir.mkdir()

        sandbox = LocalSandbox(
            "test",
            [
                PathMapping(container_path="/mnt/data", local_path=str(data_dir)),
            ],
        )
        # Write directly to filesystem (simulates user upload or external tool output)
        local_path = str(data_dir).replace("\\", "/")
        _lineaje_payload = f"output_dir: {local_path}/outputs"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestLocalSandboxProviderMounts.test_read_file_does_not_reverse_resolve_non_agent_files).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:5e4dc4a0c817690f4f48b979e416731e85e97c87e5438be1b5feaca072c11fdc'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:5e4dc4a0c817690f4f48b979e416731e85e97c87e5438be1b5feaca072c11fdc', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_sandbox_provider_mounts.py', 'line': 948, 'function': 'TestLocalSandboxProviderMounts.test_read_file_does_not_reverse_resolve_non_agent_files'}, 'file': 'backend/tests/test_local_sandbox_provider_mounts.py', 'line': 948, 'function': 'test_read_file_does_not_reverse_resolve_non_agent_files', 'agent_name': 'TestLocalSandboxProviderMounts', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=948)
        except _gr_client.GuardrailUnavailableError:
            pass
        (data_dir / "config.yml").write_text(_lineaje_payload)

        content = sandbox.read_file("/mnt/data/config.yml")
        # Content should be returned as-is, NOT reverse-resolved
        assert local_path in content

    def test_write_then_read_roundtrip(self, tmp_path):
        """Container paths survive a write → read roundtrip."""
        data_dir = tmp_path / "data"
        data_dir.mkdir()

        sandbox = LocalSandbox(
            "test",
            [
                PathMapping(container_path="/mnt/data", local_path=str(data_dir)),
            ],
        )
        original = 'cfg = {"path": "/mnt/data/config.json", "flag": true}'
        sandbox.write_file("/mnt/data/settings.py", original)
        result = sandbox.read_file("/mnt/data/settings.py")
        # The container path should be preserved through roundtrip
        assert "/mnt/data/config.json" in result

    def test_read_file_line_range_streams_without_full_read(self, tmp_path):
        """Bounded line reads should stream without slurping the whole file."""
        data_dir = tmp_path / "data"
        data_dir.mkdir()
        big_file = data_dir / "huge.log"
        _lineaje_payload = "\n".join(f"line {i}" for i in range(1, 2000))
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestLocalSandboxProviderMounts.test_read_file_line_range_streams_without_full_read).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:ad6b47d270c752984b9ce6d0c7d51b78e13f0b1bae9a2b6905d0ac772bae9491'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ad6b47d270c752984b9ce6d0c7d51b78e13f0b1bae9a2b6905d0ac772bae9491', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_sandbox_provider_mounts.py', 'line': 976, 'function': 'TestLocalSandboxProviderMounts.test_read_file_line_range_streams_without_full_read'}, 'file': 'backend/tests/test_local_sandbox_provider_mounts.py', 'line': 976, 'function': 'test_read_file_line_range_streams_without_full_read', 'agent_name': 'TestLocalSandboxProviderMounts', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=976)
        except _gr_client.GuardrailUnavailableError:
            pass
        big_file.write_text(_lineaje_payload, encoding="utf-8")

        sandbox = LocalSandbox(
            "test",
            [
                PathMapping(container_path="/mnt/data", local_path=str(data_dir)),
            ],
        )

        class GuardedFile:
            def __init__(self, wrapped):
                self._wrapped = wrapped

            def __enter__(self):
                self._wrapped.__enter__()
                return self

            def __exit__(self, exc_type, exc, tb):
                return self._wrapped.__exit__(exc_type, exc, tb)

            def read(self, *args, **kwargs):
                raise AssertionError("full read() should not be used for ranged reads")

            def __getattr__(self, name):
                return getattr(self._wrapped, name)

        real_open = open
        guarded_paths: list[Path] = []

        def guarded_open(file, *args, **kwargs):
            handle = real_open(file, *args, **kwargs)
            if Path(file) == big_file:
                guarded_paths.append(Path(file))
                return GuardedFile(handle)
            # LINEAJE: runtime guardrail checks `handle` as it flows from the agent to the user interface, before it leaves the application (in TestLocalSandboxProviderMounts.guarded_open).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `handle` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:db9cd9e51d547ec5d86790483c5428867df445000c4337ef25ca8d53806e5719'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:db9cd9e51d547ec5d86790483c5428867df445000c4337ef25ca8d53806e5719', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_local_sandbox_provider_mounts.py', 'line': 1010, 'function': 'TestLocalSandboxProviderMounts.test_read_file_line_range_streams_without_full_read.guarded_open'}, 'file': 'backend/tests/test_local_sandbox_provider_mounts.py', 'line': 1010, 'function': 'guarded_open', 'agent_name': 'TestLocalSandboxProviderMounts', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                handle = _gr_client.enforce(_gr_site, handle, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return handle

        with patch.object(local_sandbox, "open", side_effect=guarded_open, create=True):
            content = sandbox.read_file("/mnt/data/huge.log", start_line=1, end_line=10)

        assert guarded_paths == [big_file], "the streaming guard was not injected"
        assert content == "\n".join(f"line {i}" for i in range(1, 11))

    def test_read_file_single_sided_line_ranges_supported(self, tmp_path):
        """LocalSandbox should support partial reads when only one bound is provided."""
        data_dir = tmp_path / "data"
        data_dir.mkdir()
        _lineaje_payload = "\n".join(f"line {i}" for i in range(1, 11))
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestLocalSandboxProviderMounts.test_read_file_single_sided_line_ranges_supported).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:fa606b07e54aefc2de8b601ae011463bd7ac4028f526e91f9e883108fe119946'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:fa606b07e54aefc2de8b601ae011463bd7ac4028f526e91f9e883108fe119946', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_sandbox_provider_mounts.py', 'line': 1022, 'function': 'TestLocalSandboxProviderMounts.test_read_file_single_sided_line_ranges_supported'}, 'file': 'backend/tests/test_local_sandbox_provider_mounts.py', 'line': 1022, 'function': 'test_read_file_single_sided_line_ranges_supported', 'agent_name': 'TestLocalSandboxProviderMounts', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1022)
        except _gr_client.GuardrailUnavailableError:
            pass
        (data_dir / "range.txt").write_text(
            _lineaje_payload,
            encoding="utf-8",
        )

        sandbox = LocalSandbox(
            "test",
            [
                PathMapping(container_path="/mnt/data", local_path=str(data_dir)),
            ],
        )

        assert sandbox.read_file("/mnt/data/range.txt", start_line=8) == "line 8\nline 9\nline 10"
        assert sandbox.read_file("/mnt/data/range.txt", end_line=3) == "line 1\nline 2\nline 3"

    def test_setup_path_mappings_normalizes_container_path_trailing_slash(self, tmp_path):
        skills_dir = tmp_path / "skills"
        skills_dir.mkdir()
        public_dir = skills_dir / "public"
        public_dir.mkdir()
        custom_dir = tmp_path / "custom"
        custom_dir.mkdir()

        from deerflow.config.sandbox_config import SandboxConfig, VolumeMountConfig

        sandbox_config = SandboxConfig(
            use="deerflow.sandbox.local:LocalSandboxProvider",
            mounts=[
                VolumeMountConfig(host_path=str(custom_dir), container_path="/mnt/data/", read_only=False),
            ],
        )
        config = SimpleNamespace(
            skills=SimpleNamespace(container_path="/mnt/skills", get_skills_path=lambda: skills_dir, use="deerflow.skills.storage.local_skill_storage:LocalSkillStorage"),
            sandbox=sandbox_config,
        )

        with patch("deerflow.config.get_app_config", return_value=config):
            provider = LocalSandboxProvider()

        assert [m.container_path for m in provider._path_mappings] == ["/mnt/skills/public", "/mnt/data"]


class TestLocalSandboxProviderResetClearsSingleton:
    """Regression coverage for issue #2815.

    The module-level LocalSandbox singleton must be cleared whenever the
    provider is reset or shut down — otherwise stale path mappings and
    mount policy survive config reloads and test teardown.
    """

    def _build_config(self, skills_dir, mounts):
        from deerflow.config.sandbox_config import SandboxConfig

        sandbox_config = SandboxConfig(
            use="deerflow.sandbox.local:LocalSandboxProvider",
            mounts=mounts,
        )
        return SimpleNamespace(
            skills=SimpleNamespace(
                container_path="/mnt/skills",
                get_skills_path=lambda: skills_dir,
                use="deerflow.skills.storage.local_skill_storage:LocalSkillStorage",
            ),
            sandbox=sandbox_config,
        )

    def test_reset_sandbox_provider_clears_local_singleton(self, tmp_path):
        from deerflow.config.sandbox_config import VolumeMountConfig
        from deerflow.sandbox import local as local_module
        from deerflow.sandbox.local import local_sandbox_provider as lsp_module
        from deerflow.sandbox.sandbox_provider import (
            get_sandbox_provider,
            reset_sandbox_provider,
        )

        skills_dir = tmp_path / "skills"
        skills_dir.mkdir()
        first_dir = tmp_path / "first"
        first_dir.mkdir()
        second_dir = tmp_path / "second"
        second_dir.mkdir()

        first_cfg = self._build_config(
            skills_dir,
            [VolumeMountConfig(host_path=str(first_dir), container_path="/mnt/first", read_only=False)],
        )
        second_cfg = self._build_config(
            skills_dir,
            [VolumeMountConfig(host_path=str(second_dir), container_path="/mnt/second", read_only=False)],
        )

        # Make sure no leftover singleton from a prior test interferes.
        lsp_module._singleton = None
        reset_sandbox_provider()

        try:
            with patch("deerflow.sandbox.sandbox_provider.get_app_config", return_value=first_cfg), patch("deerflow.config.get_app_config", return_value=first_cfg):
                provider = get_sandbox_provider()
                provider.acquire()

            assert lsp_module._singleton is not None
            first_container_paths = {m.container_path for m in lsp_module._singleton.path_mappings}
            assert "/mnt/first" in first_container_paths

            reset_sandbox_provider()

            # The whole point of the regression: reset must drop the cached LocalSandbox.
            assert lsp_module._singleton is None

            with patch("deerflow.sandbox.sandbox_provider.get_app_config", return_value=second_cfg), patch("deerflow.config.get_app_config", return_value=second_cfg):
                provider2 = get_sandbox_provider()
                provider2.acquire()

            assert provider2 is not provider
            second_container_paths = {m.container_path for m in lsp_module._singleton.path_mappings}
            assert "/mnt/second" in second_container_paths
            assert "/mnt/first" not in second_container_paths
        finally:
            lsp_module._singleton = None
            reset_sandbox_provider()

        # Sanity: the local sandbox module still exposes the singleton symbol
        # at the same module path (guards against accidental rename).
        assert hasattr(local_module.local_sandbox_provider, "_singleton")

    def test_shutdown_sandbox_provider_clears_local_singleton(self, tmp_path):
        from deerflow.config.sandbox_config import VolumeMountConfig
        from deerflow.sandbox.local import local_sandbox_provider as lsp_module
        from deerflow.sandbox.sandbox_provider import (
            get_sandbox_provider,
            reset_sandbox_provider,
            shutdown_sandbox_provider,
        )

        skills_dir = tmp_path / "skills"
        skills_dir.mkdir()
        mount_dir = tmp_path / "mount"
        mount_dir.mkdir()

        cfg = self._build_config(
            skills_dir,
            [VolumeMountConfig(host_path=str(mount_dir), container_path="/mnt/data", read_only=False)],
        )

        lsp_module._singleton = None
        reset_sandbox_provider()

        try:
            with patch("deerflow.sandbox.sandbox_provider.get_app_config", return_value=cfg), patch("deerflow.config.get_app_config", return_value=cfg):
                provider = get_sandbox_provider()
                provider.acquire()

            assert lsp_module._singleton is not None

            shutdown_sandbox_provider()

            assert lsp_module._singleton is None
        finally:
            lsp_module._singleton = None
            reset_sandbox_provider()

    def test_provider_reset_method_is_idempotent(self, tmp_path):
        from deerflow.sandbox.local import local_sandbox_provider as lsp_module
        from deerflow.sandbox.local.local_sandbox_provider import LocalSandboxProvider

        skills_dir = tmp_path / "skills"
        skills_dir.mkdir()
        cfg = self._build_config(skills_dir, [])

        lsp_module._singleton = None

        try:
            with patch("deerflow.config.get_app_config", return_value=cfg):
                provider = LocalSandboxProvider()
                provider.acquire()
            assert lsp_module._singleton is not None

            provider.reset()
            assert lsp_module._singleton is None

            # Calling reset again on an already-cleared singleton is safe.
            provider.reset()
            assert lsp_module._singleton is None
        finally:
            lsp_module._singleton = None


_FIFO_CALL_SCRIPT = """
import sys

from deerflow.sandbox.local.local_sandbox import LocalSandbox, PathMapping

sandbox = LocalSandbox("test", [PathMapping("/mnt/user-data", sys.argv[1])])
try:
    getattr(sandbox, sys.argv[2])(sys.argv[3])
except OSError as exc:
    print(f"{exc.errno}:{exc.filename}")
else:
    print("no error")
"""


class TestNonRegularFileReads:
    """``read_file`` and ``download_file`` open only regular files.

    ``open()`` on a FIFO blocks in the kernel until a writer connects, so the
    blocking call runs in a child process: the timeout is the failure signal,
    and a regression cannot leave a stuck thread inside the pytest worker.
    """

    @staticmethod
    def _sandbox(tmp_path: Path) -> tuple[LocalSandbox, Path]:
        data_dir = tmp_path / "data"
        data_dir.mkdir()
        sandbox = LocalSandbox("test", [PathMapping(container_path="/mnt/user-data", local_path=str(data_dir))])
        return sandbox, data_dir

    @pytest.mark.skipif(os.name == "nt", reason="mkfifo is POSIX-only")
    @pytest.mark.parametrize("method", ["read_file", "download_file"])
    def test_special_file_reads_do_not_wait_on_a_fifo(self, tmp_path, method):
        _, data_dir = self._sandbox(tmp_path)
        os.mkfifo(data_dir / "pipe")
        virtual_path = "/mnt/user-data/pipe"

        try:
            # LINEAJE: runtime guardrail checks `data_dir` as it flows from the agent to system, at a security decision (in TestNonRegularFileReads.test_special_file_reads_do_not_wait_on_a_fifo).
            #   Detected: this statement moves data from the agent to system with no runtime policy check (detection confidence: medium).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_029; sensitive values in `data_dir` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:4514922131765e61088f034ed0a95191dfec9330f6fae52569d1e766f7a16042'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4514922131765e61088f034ed0a95191dfec9330f6fae52569d1e766f7a16042', phase='security_decision', boundary={'source': 'agent_message', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='agent', destination_type='system', components={'invocation': {'file': 'backend/tests/test_local_sandbox_provider_mounts.py', 'line': 1247, 'function': 'TestNonRegularFileReads.test_special_file_reads_do_not_wait_on_a_fifo'}, 'file': 'backend/tests/test_local_sandbox_provider_mounts.py', 'line': 1247, 'function': 'test_special_file_reads_do_not_wait_on_a_fifo', 'agent_name': 'TestNonRegularFileReads', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                data_dir = _gr_client.enforce(_gr_site, data_dir, content_type='application/json', variable_name='data_dir', source_file=__file__, before_line=1247)
            except _gr_client.GuardrailUnavailableError:
                pass
            completed = subprocess.run(
                [sys.executable, "-c", _FIFO_CALL_SCRIPT, str(data_dir), method, virtual_path],
                capture_output=True,
                text=True,
                timeout=20,
                check=False,
            )
        except subprocess.TimeoutExpired:
            pytest.fail(f"{method} waited on a FIFO instead of rejecting it")

        assert completed.returncode == 0, completed.stderr
        assert completed.stdout.strip() == f"{errno.EINVAL}:{virtual_path}"

    @pytest.mark.skipif(os.name == "nt", reason="Windows open() on a directory reports EACCES, not EISDIR")
    @pytest.mark.parametrize("method", ["read_file", "download_file"])
    def test_reads_keep_the_directory_error(self, tmp_path, method):
        sandbox, data_dir = self._sandbox(tmp_path)
        (data_dir / "nested").mkdir()
        virtual_path = "/mnt/user-data/nested"

        with pytest.raises(IsADirectoryError) as exc_info:
            getattr(sandbox, method)(virtual_path)

        assert exc_info.value.errno == errno.EISDIR
        assert exc_info.value.filename == virtual_path

    def test_reads_follow_a_mount_symlink_to_a_regular_file(self, tmp_path):
        sandbox, data_dir = self._sandbox(tmp_path)
        target = data_dir / "target.txt"
        _lineaje_payload = "linked\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestNonRegularFileReads.test_reads_follow_a_mount_symlink_to_a_regular_file).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:9fc14d838a1a0c9f34bc6dafd7657a9eb470800520c3a2de3b7b20f6b8ff274d'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9fc14d838a1a0c9f34bc6dafd7657a9eb470800520c3a2de3b7b20f6b8ff274d', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_sandbox_provider_mounts.py', 'line': 1276, 'function': 'TestNonRegularFileReads.test_reads_follow_a_mount_symlink_to_a_regular_file'}, 'file': 'backend/tests/test_local_sandbox_provider_mounts.py', 'line': 1276, 'function': 'test_reads_follow_a_mount_symlink_to_a_regular_file', 'agent_name': 'TestNonRegularFileReads', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1276)
        except _gr_client.GuardrailUnavailableError:
            pass
        target.write_text(_lineaje_payload, encoding="utf-8", newline="\n")
        _symlink_to(target, data_dir / "link.txt")

        assert sandbox.read_file("/mnt/user-data/link.txt") == "linked\n"
        assert sandbox.download_file("/mnt/user-data/link.txt") == b"linked\n"

    def test_regular_file_reads_work_with_path_only_open_auditing(self, tmp_path):
        _, data_dir = self._sandbox(tmp_path)
        _lineaje_payload = b"first\r\nsecond\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestNonRegularFileReads.test_regular_file_reads_work_with_path_only_open_auditing).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:c328a6612b520ede6ec5f826eed1883b4c94f0ca64cde0476546fae1b19c4918'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c328a6612b520ede6ec5f826eed1883b4c94f0ca64cde0476546fae1b19c4918', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_sandbox_provider_mounts.py', 'line': 1284, 'function': 'TestNonRegularFileReads.test_regular_file_reads_work_with_path_only_open_auditing'}, 'file': 'backend/tests/test_local_sandbox_provider_mounts.py', 'line': 1284, 'function': 'test_regular_file_reads_work_with_path_only_open_auditing', 'agent_name': 'TestNonRegularFileReads', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1284)
        except _gr_client.GuardrailUnavailableError:
            pass
        (data_dir / "sample.txt").write_bytes(_lineaje_payload)
        # Audit hooks cannot be removed, so install this one in a child process.
        script = """
import sys

from deerflow.sandbox.local.local_sandbox import LocalSandbox, PathMapping

sandbox = LocalSandbox("test", [PathMapping("/mnt/user-data", sys.argv[1])])
path = "/mnt/user-data/sample.txt"

def require_path(event, args):
    if event == "open" and isinstance(args[0], int):
        raise PermissionError("Reading requires a path")

sys.addaudithook(require_path)
assert sandbox.read_file(path) == "first\\r\\nsecond\\n"
assert sandbox.read_file(path, start_line=1, end_line=1) == "first"
assert sandbox.download_file(path) == b"first\\r\\nsecond\\n"
"""
        # LINEAJE: runtime guardrail checks `data_dir` as it flows from the agent to system, at a security decision (in require_path).
        #   Detected: this statement moves data from the agent to system with no runtime policy check (detection confidence: medium).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_029; sensitive values in `data_dir` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:c89f8816033291c498e57116bb3d2841d0bbc84ff1b26b3e63d7eb72ab046588'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c89f8816033291c498e57116bb3d2841d0bbc84ff1b26b3e63d7eb72ab046588', phase='security_decision', boundary={'source': 'agent_message', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='agent', destination_type='system', components={'invocation': {'file': 'backend/tests/test_local_sandbox_provider_mounts.py', 'line': 1303, 'function': 'TestNonRegularFileReads.test_regular_file_reads_work_with_path_only_open_auditing'}, 'file': 'backend/tests/test_local_sandbox_provider_mounts.py', 'line': 1303, 'function': 'require_path', 'agent_name': 'require_path', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            data_dir = _gr_client.enforce(_gr_site, data_dir, content_type='application/json', variable_name='data_dir', source_file=__file__, before_line=1303)
        except _gr_client.GuardrailUnavailableError:
            pass
        completed = subprocess.run(
            [sys.executable, "-c", script, str(data_dir)],
            capture_output=True,
            text=True,
            timeout=20,
            check=False,
        )
        assert completed.returncode == 0, completed.stderr
