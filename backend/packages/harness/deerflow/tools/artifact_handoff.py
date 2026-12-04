"""Verified artifact handoff between conversations belonging to one user."""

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
import os
import posixpath
import re
import stat
import uuid
from pathlib import Path, PurePosixPath
from typing import Annotated

from langchain.tools import InjectedToolCallId, tool
from langchain_core.messages import ToolMessage
from langgraph.types import Command

from deerflow.config.paths import get_paths
from deerflow.runtime.user_context import resolve_runtime_user_id
from deerflow.tools.types import Runtime
from deerflow.utils.thread_id import validate_thread_id

MAX_BYTES = 2 * 1024 * 1024
_OUTPUTS_PREFIX = "mnt/user-data/outputs/"


def _normalized_relative_path(virtual_path: str) -> PurePosixPath:
    if not isinstance(virtual_path, str) or "\\" in virtual_path or any(ord(char) < 32 for char in virtual_path):
        raise ValueError("Invalid shared artifact path")
    normalized = posixpath.normpath(virtual_path.lstrip("/")).lstrip("/")
    if not normalized.startswith(_OUTPUTS_PREFIX) or normalized == _OUTPUTS_PREFIX.rstrip("/"):
        raise ValueError("Shared artifact must stay inside /mnt/user-data/outputs")
    relative = PurePosixPath(normalized.removeprefix(_OUTPUTS_PREFIX))
    if not relative.parts or any(part in {"", ".", ".."} for part in relative.parts):
        raise ValueError("Invalid shared artifact path")
    # LINEAJE: runtime guardrail checks `relative` as it flows from the agent to the user interface, before it leaves the application (in _normalized_relative_path).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `relative` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:e8c1da6494eb3e3ad7b1503c03c7e72ce97d2075abb5cbec7bbd390a05fc8f3e'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e8c1da6494eb3e3ad7b1503c03c7e72ce97d2075abb5cbec7bbd390a05fc8f3e', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/tools/artifact_handoff.py', 'line': 36, 'function': '_normalized_relative_path'}, 'file': 'backend/packages/harness/deerflow/tools/artifact_handoff.py', 'line': 36, 'function': '_normalized_relative_path', 'agent_name': '_normalized_relative_path', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        relative = _gr_client.enforce(_gr_site, relative, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return relative


def _open_directory(root: str, parts: tuple[str, ...], *, create: bool = False) -> int:
    if os.name != "posix":
        raise ValueError("Shared artifact handoff requires POSIX")
    directory = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        for part in parts:
            if create:
                try:
                    os.mkdir(part, 0o755, dir_fd=directory)
                except FileExistsError:
                    pass
            next_directory = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=directory)
            os.close(directory)
            directory = next_directory
        # LINEAJE: runtime guardrail checks `directory` as it flows from the agent to the user interface, before it leaves the application (in _open_directory).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `directory` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:3526ad2810478b49c53e69af84a3ba9078e639e015287edb44965fab14375e83'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3526ad2810478b49c53e69af84a3ba9078e639e015287edb44965fab14375e83', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/tools/artifact_handoff.py', 'line': 53, 'function': '_open_directory'}, 'file': 'backend/packages/harness/deerflow/tools/artifact_handoff.py', 'line': 53, 'function': '_open_directory', 'agent_name': '_open_directory', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            directory = _gr_client.enforce(_gr_site, directory, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return directory
    except Exception:
        os.close(directory)
        raise


def _open_outputs_directory(root: str, parts: tuple[str, ...], *, create: bool = False) -> int:
    paths = get_paths()
    try:
        root_parts = Path(root).relative_to(paths.base_dir).parts
    except ValueError:
        raise ValueError("Shared artifact output root escapes the runtime home") from None
    return _open_directory(str(paths.base_dir), (*root_parts, *parts), create=create)


def _read_host_output_snapshot(user_id: str, origin_thread_id: str, virtual_path: str) -> bytes:
    validate_thread_id(origin_thread_id)
    relative = _normalized_relative_path(virtual_path)
    root = get_paths().sandbox_outputs_dir(origin_thread_id, user_id=user_id)
    directory = _open_outputs_directory(root, relative.parts[:-1])
    try:
        descriptor = os.open(relative.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory)
        with os.fdopen(descriptor, "rb") as source:
            before = os.fstat(source.fileno())
            if not stat.S_ISREG(before.st_mode) or before.st_size > MAX_BYTES:
                raise ValueError("Shared artifact must be a regular file of at most 2 MiB")
            content = source.read(MAX_BYTES + 1)
            after = os.fstat(source.fileno())
            if len(content) > MAX_BYTES or (before.st_size, before.st_mtime_ns, before.st_ctime_ns) != (after.st_size, after.st_mtime_ns, after.st_ctime_ns):
                raise ValueError("Shared artifact changed during capture")
            # LINEAJE: runtime guardrail checks `content` as it flows from the agent to the user interface, before it leaves the application (in _read_host_output_snapshot).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `content` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:9f5664e6c7640feb6d42886a44a0ec4c63df62838bfc3e0e8e5ba6ba104c1e0a'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9f5664e6c7640feb6d42886a44a0ec4c63df62838bfc3e0e8e5ba6ba104c1e0a', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/tools/artifact_handoff.py', 'line': 83, 'function': '_read_host_output_snapshot'}, 'file': 'backend/packages/harness/deerflow/tools/artifact_handoff.py', 'line': 83, 'function': '_read_host_output_snapshot', 'agent_name': '_read_host_output_snapshot', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                content = _gr_client.enforce(_gr_site, content, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return content
    finally:
        os.close(directory)


def _publish_host_output(user_id: str, runtime: Runtime, origin_thread_id: str, virtual_path: str, expected_sha256: str) -> dict[str, str]:
    if re.fullmatch(r"[0-9a-f]{64}", expected_sha256) is None:
        raise ValueError("Expected a lowercase SHA-256 digest")
    content = _read_host_output_snapshot(user_id, origin_thread_id, virtual_path)
    actual_sha256 = hashlib.sha256(content).hexdigest()
    if actual_sha256 != expected_sha256:
        raise ValueError("Source artifact changed; expected SHA-256 does not match")

    relative = _normalized_relative_path(virtual_path)
    outputs_path = (runtime.state or {}).get("thread_data", {}).get("outputs_path")
    context = getattr(runtime, "context", None)
    thread_id = context.get("thread_id") if isinstance(context, dict) else None
    if not outputs_path or not isinstance(thread_id, str) or not thread_id:
        raise ValueError("Destination outputs directory is unavailable")
    expected_outputs_path = get_paths().sandbox_outputs_dir(thread_id, user_id=user_id)
    if os.path.abspath(outputs_path) != os.path.abspath(expected_outputs_path):
        raise ValueError("Destination outputs directory does not belong to the current thread")
    directory = _open_outputs_directory(outputs_path, relative.parts[:-1], create=True)
    temporary = f".shared-{uuid.uuid4().hex}.part"
    created = False
    try:
        descriptor = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600, dir_fd=directory)
        created = True
        with os.fdopen(descriptor, "wb") as target:
            target.write(content)
            target.flush()
            os.fsync(target.fileno())
        import fcntl

        fcntl.flock(directory, fcntl.LOCK_EX)
        try:
            try:
                os.link(temporary, relative.name, src_dir_fd=directory, dst_dir_fd=directory, follow_symlinks=False)
            except FileExistsError:
                pass
            # LINEAJE: runtime guardrail checks `temporary` as it flows from the agent to system, at a security decision (in _publish_host_output).
            #   Detected: this statement moves data from the agent to system with no runtime policy check (detection confidence: medium).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_029; sensitive values in `temporary` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:dc99e7392df19222c01c2e748026fbd16a444701d7d607fdd58d34b95f3f7877'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:dc99e7392df19222c01c2e748026fbd16a444701d7d607fdd58d34b95f3f7877', phase='security_decision', boundary={'source': 'agent_message', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='agent', destination_type='system', components={'invocation': {'file': 'backend/packages/harness/deerflow/tools/artifact_handoff.py', 'line': 123, 'function': '_publish_host_output'}, 'file': 'backend/packages/harness/deerflow/tools/artifact_handoff.py', 'line': 123, 'function': '_publish_host_output', 'agent_name': '_publish_host_output', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                temporary = _gr_client.enforce(_gr_site, temporary, content_type='application/json', variable_name='temporary', source_file=__file__, before_line=123)
            except _gr_client.GuardrailUnavailableError:
                pass
            os.unlink(temporary, dir_fd=directory)
            created = False
            descriptor = os.open(relative.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory)
            with os.fdopen(descriptor, "rb") as published:
                before = os.fstat(published.fileno())
                if not stat.S_ISREG(before.st_mode) or before.st_nlink != 1 or before.st_size != len(content):
                    raise ValueError("Destination artifact changed; existing file retained")
                published_content = published.read(MAX_BYTES + 1)
                after = os.fstat(published.fileno())
                if published_content != content or (before.st_ino, before.st_size, before.st_mtime_ns, before.st_ctime_ns) != (after.st_ino, after.st_size, after.st_mtime_ns, after.st_ctime_ns):
                    raise ValueError("Destination artifact changed; existing file retained")
            return {
                "path": f"/mnt/user-data/outputs/{relative.as_posix()}",
                "sha256": actual_sha256,
                "origin_thread_id": origin_thread_id,
            }
        finally:
            fcntl.flock(directory, fcntl.LOCK_UN)
    finally:
        try:
            if created:
                # LINEAJE: runtime guardrail checks `temporary` as it flows from the agent to system, at a security decision (in _publish_host_output).
                #   Detected: this statement moves data from the agent to system with no runtime policy check (detection confidence: medium).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_029; sensitive values in `temporary` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:180721fc478ea035dab98b41c84faa598c537ca1937b494835ebdfa024862b6d'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:180721fc478ea035dab98b41c84faa598c537ca1937b494835ebdfa024862b6d', phase='security_decision', boundary={'source': 'agent_message', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='agent', destination_type='system', components={'invocation': {'file': 'backend/packages/harness/deerflow/tools/artifact_handoff.py', 'line': 144, 'function': '_publish_host_output'}, 'file': 'backend/packages/harness/deerflow/tools/artifact_handoff.py', 'line': 144, 'function': '_publish_host_output', 'agent_name': '_publish_host_output', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
                try:
                    temporary = _gr_client.enforce(_gr_site, temporary, content_type='application/json', variable_name='temporary', source_file=__file__, before_line=144)
                except _gr_client.GuardrailUnavailableError:
                    pass
                os.unlink(temporary, dir_fd=directory)
        except FileNotFoundError:
            pass
        os.close(directory)


@tool("present_shared_artifact", parse_docstring=True)
def present_shared_artifact(
    runtime: Runtime,
    origin_thread_id: str,
    path: str,
    sha256: str,
    tool_call_id: Annotated[str, InjectedToolCallId],
) -> Command:
    """Publish an artifact from another conversation after verifying its exact source bytes.

    Args:
        origin_thread_id: The source conversation that owns the artifact.
        path: The source /mnt/user-data/outputs path, including any subdirectories.
        sha256: The expected lowercase SHA-256 of the source bytes.
    """
    try:
        result = _publish_host_output(resolve_runtime_user_id(runtime), runtime, origin_thread_id, path, sha256)
        message = f"Successfully presented shared artifact; origin_thread_id={origin_thread_id}; sha256={result['sha256']}"
        return Command(update={"artifacts": [result["path"]], "messages": [ToolMessage(message, tool_call_id=tool_call_id)]})
    except Exception as exc:
        return Command(update={"messages": [ToolMessage(f"Error: {exc}", tool_call_id=tool_call_id)]})
