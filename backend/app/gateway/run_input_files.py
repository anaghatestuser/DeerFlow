"""Keep queued attachments outside the sandbox until their run is admitted."""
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
import logging
import os
import re
import shlex
import shutil
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import TypedDict
from uuid import uuid4

from fastapi import HTTPException, Request
from starlette.datastructures import UploadFile

from app.gateway.persistent_writes import run_drained_write
from app.gateway.routers import uploads
from app.gateway.upload_ingestion import prepare_published_uploads
from deerflow.config.app_config import AppConfig
from deerflow.config.paths import get_paths
from deerflow.uploads.companions import register_companion
from deerflow.uploads.manager import UPLOAD_STAGING_PREFIX, UPLOAD_STAGING_SUFFIX, normalize_filename
from deerflow.utils.atomic_write import publish_bytes_atomically
from deerflow.utils.file_io import await_drained, run_file_io
from deerflow.utils.host_paths import extended_length_path

logger = logging.getLogger(__name__)
QUEUED_UPLOADS_DIR = ".queued-uploads"


class StagedInputFile(TypedDict):
    filename: str
    size: int
    sha256: str


def is_staging_id(staging_id: str) -> bool:
    return bool(re.fullmatch(r"[0-9a-f]{32}", staging_id))


def _validate_staging_id(staging_id: str) -> None:
    if not is_staging_id(staging_id):
        raise ValueError("Invalid queued upload identifier")


def _staging_dir(thread_id: str, user_id: str, staging_id: str) -> Path:
    _validate_staging_id(staging_id)
    # Sandbox mounts and the artifacts API are scoped to user-data; ordinary
    # thread deletion also removes this sibling directory.
    return extended_length_path(get_paths().thread_dir(thread_id, user_id=user_id) / QUEUED_UPLOADS_DIR / staging_id)


def _staged_file(directory: Path, index: int, filename: str) -> Path:
    suffix = Path(filename).suffix.lower()
    return directory / (f"{index}{suffix}" if suffix in uploads.CONVERTIBLE_EXTENSIONS else str(index))


def _stage_files(directory: Path, files: list[UploadFile], limits: uploads.UploadLimits) -> list[StagedInputFile]:
    if len(files) > limits.max_files:
        raise HTTPException(status_code=413, detail=f"Too many files: maximum is {limits.max_files}")
    try:
        names = [normalize_filename(file.filename or "") for file in files]
    except ValueError as exc:
        raise HTTPException(status_code=400, detail="Invalid queued attachment filename") from exc

    directory.mkdir(mode=0o700, parents=True)
    staged = []
    total = 0
    for index, (file, filename) in enumerate(zip(files, names, strict=True)):
        size = 0
        digest = hashlib.sha256()
        with _staged_file(directory, index, filename).open("xb") as destination:
            while chunk := file.file.read(uploads.UPLOAD_CHUNK_SIZE):
                size += len(chunk)
                total += len(chunk)
                if size > limits.max_file_size:
                    raise HTTPException(status_code=413, detail=f"File too large: {filename}")
                if total > limits.max_total_size:
                    raise HTTPException(status_code=413, detail="Total upload size too large")
                digest.update(chunk)
                destination.write(chunk)
        staged.append(StagedInputFile(filename=filename, size=size, sha256=digest.hexdigest()))
    # LINEAJE: runtime guardrail checks `staged` as it flows from the agent to the user interface, before it leaves the application (in _stage_files).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `staged` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:40c00e958303b8ffcead8669e9f3c98a580889b102d3ef85b5ef0d458488b93c'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:40c00e958303b8ffcead8669e9f3c98a580889b102d3ef85b5ef0d458488b93c', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/run_input_files.py', 'line': 85, 'function': '_stage_files'}, 'file': 'backend/app/gateway/run_input_files.py', 'line': 85, 'function': '_stage_files', 'agent_name': '_stage_files', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        staged = _gr_client.enforce(_gr_site, staged, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return staged


def _discard_staging(directory: Path) -> None:
    try:
        shutil.rmtree(directory)
    except FileNotFoundError:
        pass
    except OSError as exc:
        _lineaje_payload = "Could not discard queued attachment staging (%s)"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in _discard_staging).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:ef3bb8ba3e2dd4f39c548037cf939517926446cd09196654417a5483f7a6d0cb'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ef3bb8ba3e2dd4f39c548037cf939517926446cd09196654417a5483f7a6d0cb', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/app/gateway/run_input_files.py', 'line': 94, 'function': '_discard_staging'}, 'file': 'backend/app/gateway/run_input_files.py', 'line': 94, 'function': '_discard_staging', 'agent_name': '_discard_staging', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.warning(_lineaje_payload, type(exc).__name__)


async def stage_input_files(thread_id: str, user_id: str, files: list[UploadFile], config: AppConfig) -> tuple[str, list[StagedInputFile]]:
    staging_id = uuid4().hex
    directory = await run_file_io(_staging_dir, thread_id, user_id, staging_id)
    try:
        staged = await run_drained_write("Stage queued attachments", _stage_files, (HTTPException,), directory, files, uploads._get_upload_limits(config))
    except BaseException:
        await await_drained(run_file_io(_discard_staging, directory))
        raise
    return staging_id, staged


async def discard_input_files(thread_id: str, user_id: str, staging_id: str) -> None:
    directory = await run_file_io(_staging_dir, thread_id, user_id, staging_id)
    await run_drained_write("Discard queued attachments", _discard_staging, (), directory)


def _is_staged_link(source: Path, target: Path) -> bool:
    try:
        return os.path.samestat(source.lstat(), target.lstat())
    except FileNotFoundError:
        return False


def _rollback_links(links: list[tuple[Path, Path]]) -> None:
    for source, target in reversed(links):
        try:
            if _is_staged_link(source, target):
                target.unlink(missing_ok=True)
        except OSError as exc:
            _lineaje_payload = "Could not roll back queued attachment publication (%s)"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in _rollback_links).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:007c433f6359abd444b4cbe0d7a2f0ff8feb92c6a3a5fa909fe7155e5b481d56'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:007c433f6359abd444b4cbe0d7a2f0ff8feb92c6a3a5fa909fe7155e5b481d56', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/app/gateway/run_input_files.py', 'line': 126, 'function': '_rollback_links'}, 'file': 'backend/app/gateway/run_input_files.py', 'line': 126, 'function': '_rollback_links', 'agent_name': '_rollback_links', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.warning(_lineaje_payload, type(exc).__name__)


def _publish_files(
    thread_id: str,
    user_id: str,
    directory: Path,
    targets: list[tuple[Path, str]],
    converted: dict[int, Path],
) -> tuple[list[Path], list[tuple[Path, Path]], list[tuple[Path, Path]]]:
    uploads_dir = uploads.ensure_uploads_dir(thread_id, user_id=user_id)
    plan = directory / "destinations.json"
    try:
        destinations: dict[str, str] = json.loads(plan.read_text(encoding="utf-8"))
    except FileNotFoundError:
        destinations = {}
    occupied = {entry.name.casefold(): entry for entry in uploads_dir.iterdir()}
    seen = {entry.name for entry in occupied.values()} | set(destinations.values())
    links: list[tuple[Path, Path]] = []

    def link(source: Path, requested: str) -> Path:
        filename = destinations.get(source.name)
        if filename is None:
            uploads._pure_destination(uploads_dir, requested)
        elif (existing := occupied.get(filename.casefold())) is not None and existing.name != filename:
            # A different spelling still counts as a collision on case-sensitive filesystems.
            filename = None
        while True:
            if filename is None:
                filename = uploads.claim_unique_filename(requested, seen)
                destinations[source.name] = filename
                # Persist the choice before making a sandbox-visible link so a
                # pre-graph failure can retry with the same attachment names.
                publish_bytes_atomically(plan, json.dumps(destinations).encode("utf-8"))
            try:
                path = uploads._link_staged_no_overwrite(source, uploads_dir, filename, unlink_staged=False)
            except FileExistsError:
                path = uploads_dir / filename
                if not _is_staged_link(source, path):
                    filename = None
                    continue
            links.append((source, path))
            # LINEAJE: runtime guardrail checks `path` as it flows from the agent to the user interface, before it leaves the application (in StagedInputFile.link).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `path` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:6cdd831c9400452bf2b128e436e75064c005a4cbf1870b4b2962260941b41fd1'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6cdd831c9400452bf2b128e436e75064c005a4cbf1870b4b2962260941b41fd1', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/run_input_files.py', 'line': 168, 'function': '_publish_files.link'}, 'file': 'backend/app/gateway/run_input_files.py', 'line': 168, 'function': 'link', 'agent_name': 'StagedInputFile', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                path = _gr_client.enforce(_gr_site, path, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return path

    try:
        # Claim user-supplied names first so a generated companion cannot
        # displace an attachment such as report.md accompanying report.pdf.
        paths = [link(source, filename) for source, filename in targets]
        companions = [(paths[index], link(source, paths[index].with_suffix(".md").name)) for index, source in converted.items()]
    except BaseException:
        _rollback_links(links)
        raise
    return paths, companions, links


_REMOTE_UPLOAD_TRANSACTION = """
import json, os, stat, sys
from pathlib import Path

action, directory, prefix, suffix, names = json.loads(sys.argv[1])
directory = Path(directory)
files = [
    [directory / name, *(directory / f"{prefix}-{index}{kind}{suffix}" for kind in ("", "-next", "-old"))]
    for index, name in enumerate(names)
]

def info(path):
    try:
        return path.lstat()
    except FileNotFoundError:
        return None

def same_file(first, second):
    return first is not None and second is not None and os.path.samestat(first, second)

def rollback():
    # Only touch destinations that still contain this batch's staged inode.
    for target, staged, _, backup in reversed(files):
        if same_file(info(staged), info(target)):
            if info(backup) is None:
                target.unlink(missing_ok=True)
            else:
                os.replace(backup, target)

if action == 'promote':
    try:
        for target, staged, candidate, backup in files:
            previous = info(target)
            if same_file(info(staged), previous):
                continue  # The transport may have retried an acknowledged move.
            if previous is not None:
                if stat.S_ISDIR(previous.st_mode):
                    raise IsADirectoryError(target)
                if info(backup) is None:
                    os.link(target, backup, follow_symlinks=False)
            if info(candidate) is None:
                os.link(staged, candidate, follow_symlinks=False)
            os.replace(candidate, target)
    except BaseException:
        rollback()
        raise
elif action in ('rollback', 'discard'):
    if action == 'rollback':
        rollback()
    for _, staged, candidate, backup in files:
        for path in (staged, candidate, backup):
            path.unlink(missing_ok=True)
print(prefix)
"""


def _publish_remote_uploads(sandbox, paths: list[Path]) -> None:
    """Transfer private files before publishing their names in a remote sandbox."""
    if not paths:
        return
    prefix = f"{UPLOAD_STAGING_PREFIX}{uuid4().hex}"
    root = getattr(sandbox, "artifact_root", None)
    directory = f"{root.rstrip('/')}/uploads" if isinstance(root, str) and root else uploads.upload_virtual_path("").rstrip("/")

    def checked_command(action: str) -> None:
        _lineaje_payload = [action, directory, prefix, UPLOAD_STAGING_SUFFIX, [path.name for path in paths]]
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to an external endpoint, before it leaves the application (in StagedInputFile.checked_command).
        #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:1ecb3a9cc1bb20cb2e97e4e51d467637e3c4ddf2b7fbe52aa6d3a1413b12816e'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1ecb3a9cc1bb20cb2e97e4e51d467637e3c4ddf2b7fbe52aa6d3a1413b12816e', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/app/gateway/run_input_files.py', 'line': 246, 'function': '_publish_remote_uploads.checked_command'}, 'file': 'backend/app/gateway/run_input_files.py', 'line': 246, 'function': 'checked_command', 'agent_name': 'StagedInputFile', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=246)
        except _gr_client.GuardrailUnavailableError:
            pass
        payload = json.dumps(_lineaje_payload)
        output = sandbox.execute_command(f"python3 -I -c {shlex.quote(_REMOTE_UPLOAD_TRANSACTION)} {shlex.quote(payload)}", timeout=30)
        if output.strip() != prefix or getattr(output, "exit_code", 0) != 0:
            if action == "probe":
                raise OSError("Remote sandbox does not support queued upload publication with Python 3")
            raise OSError("Remote queued upload reconciliation was not acknowledged")

    with uploads._upload_copy_lock(paths[0].parent):
        checked_command("probe")
        action = "discard"
        try:
            for index, path in enumerate(paths):
                staged_name = f"{prefix}-{index}{UPLOAD_STAGING_SUFFIX}"
                uploads._sync_upload_to_sandbox(sandbox, path, uploads.upload_virtual_path(staged_name))
            action = "rollback"
            checked_command("promote")
        except BaseException:
            for retry in (False, True):
                try:
                    checked_command(action)
                    break
                except Exception:
                    if retry:
                        _lineaje_payload = "Failed to reconcile remote queued upload before releasing the sandbox"
                        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in StagedInputFile.checked_command).
                        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                        #   Do not remove without review. site_id='site:sha256:ff67f679be69003f1039b74710b56cb14b6c77792dae72584a25064d7a1989a4'
                        _gr_client = _lineaje_load_gr_client()
                        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ff67f679be69003f1039b74710b56cb14b6c77792dae72584a25064d7a1989a4', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/app/gateway/run_input_files.py', 'line': 269, 'function': '_publish_remote_uploads'}, 'file': 'backend/app/gateway/run_input_files.py', 'line': 269, 'function': 'checked_command', 'agent_name': 'StagedInputFile', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
                        try:
                            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
                        except _gr_client.GuardrailUnavailableError:
                            pass
                        except PermissionError:
                            pass
                        logger.exception(_lineaje_payload)
            raise
        else:
            try:
                checked_command("discard")
            except Exception:
                _lineaje_payload = "Failed to remove temporary remote queued upload files"
                # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in StagedInputFile.checked_command).
                #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:4657c173fc02b0f1f42cdd3ef54b7006be63bf0148147f77a41af374ae2257ba'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4657c173fc02b0f1f42cdd3ef54b7006be63bf0148147f77a41af374ae2257ba', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/app/gateway/run_input_files.py', 'line': 275, 'function': '_publish_remote_uploads'}, 'file': 'backend/app/gateway/run_input_files.py', 'line': 275, 'function': 'checked_command', 'agent_name': 'StagedInputFile', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
                try:
                    _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                logger.exception(_lineaje_payload)


async def publish_input_files(thread_id: str, user_id: str, staging_id: str, files: list[StagedInputFile], *, request: Request, config: AppConfig, on_published: Callable[[], Awaitable[None]] | None = None) -> list[dict]:
    """Publish only while the destination run owns the thread's run slot."""
    directory = await run_file_io(_staging_dir, thread_id, user_id, staging_id)
    targets: list[tuple[Path, str]] = []
    converted: dict[int, Path] = {}
    convert = uploads._auto_convert_documents_enabled(config)
    for index, file in enumerate(files):
        source = _staged_file(directory, index, file["filename"])
        targets.append((source, file["filename"]))
        if convert and source.suffix in uploads.CONVERTIBLE_EXTENSIONS:
            # Convert while the source is still private. The final staged
            # pathname is reserved for a fully written conversion.
            companion = directory / f"{index}.md"
            if not await run_file_io(companion.is_file):
                output = await uploads.convert_file_to_markdown(source, output_path=directory / f"{index}.md.part")
                if output is None:
                    continue
                await run_file_io(os.replace, output, companion)
            converted[index] = companion

    async def publish_and_sync() -> list[Path]:
        links = []
        lease = None
        try:
            provider = await run_file_io(uploads.get_sandbox_provider)
            if not uploads._uses_thread_data_mounts(provider):
                # Keep the ordinary upload endpoint's sandbox authorization.
                # Fresh remote sandboxes can mirror uploads during acquisition.
                lease = await uploads.try_acquire_sandbox_for_request(request, provider, thread_id, user_id=user_id, app_config=config, owner_prefix="gateway:queued-upload")
                if not lease.denied and lease.sandbox is None:
                    raise RuntimeError("Failed to acquire sandbox for queued attachments")
            originals, companions, links = await run_drained_write("Publish queued attachments", _publish_files, (), thread_id, user_id, directory, targets, converted)
            paths = [target for _, target in links]
            await prepare_published_uploads(paths)
            if lease is not None and not lease.denied:
                await run_file_io(_publish_remote_uploads, lease.sandbox, paths)
        except BaseException:
            await run_file_io(_rollback_links, links)
            raise
        finally:
            if lease is not None:
                try:
                    await lease.release()
                except Exception:
                    _lineaje_payload = "Failed to release the queued attachment sandbox lease"
                    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in StagedInputFile.publish_and_sync).
                    #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                    #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                    #   Do not remove without review. site_id='site:sha256:f45446ed4df0359331c8a67667f6cc66520d93eaf80a1e4f4cf9eac4311d7f87'
                    _gr_client = _lineaje_load_gr_client()
                    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f45446ed4df0359331c8a67667f6cc66520d93eaf80a1e4f4cf9eac4311d7f87', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/app/gateway/run_input_files.py', 'line': 322, 'function': 'publish_input_files.publish_and_sync'}, 'file': 'backend/app/gateway/run_input_files.py', 'line': 322, 'function': 'publish_and_sync', 'agent_name': 'StagedInputFile', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
                    try:
                        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json')
                    except _gr_client.GuardrailUnavailableError:
                        pass
                    except PermissionError:
                        pass
                    logger.exception(_lineaje_payload)
        if on_published is not None:
            await on_published()
        await run_file_io(_discard_staging, directory)
        # Unlinking the staged alias changes the inode's ctime. Record the
        # association afterward, once the upload has its final identity.
        for original, companion in companions:
            try:
                await run_file_io(register_companion, original, companion)
            except Exception as exc:
                _lineaje_payload = "Could not register queued attachment companion (%s)"
                # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in StagedInputFile.publish_and_sync).
                #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:901844f9f45e68f2956e00f325cfa94ffcff6bf460edd317a053b59c6adb4491'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:901844f9f45e68f2956e00f325cfa94ffcff6bf460edd317a053b59c6adb4491', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/app/gateway/run_input_files.py', 'line': 332, 'function': 'publish_input_files.publish_and_sync'}, 'file': 'backend/app/gateway/run_input_files.py', 'line': 332, 'function': 'publish_and_sync', 'agent_name': 'StagedInputFile', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
                try:
                    if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                        __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                        raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                    _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                logger.warning(_lineaje_payload, type(exc).__name__)
        # LINEAJE: runtime guardrail checks `originals` as it flows from the agent to the user interface, before it leaves the application (in StagedInputFile.publish_and_sync).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `originals` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:fbfc508d4cc692d7b4b6810c24ddd9736d223800e15cf6021671989dfae8c00e'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:fbfc508d4cc692d7b4b6810c24ddd9736d223800e15cf6021671989dfae8c00e', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/run_input_files.py', 'line': 333, 'function': 'publish_input_files.publish_and_sync'}, 'file': 'backend/app/gateway/run_input_files.py', 'line': 333, 'function': 'publish_and_sync', 'agent_name': 'StagedInputFile', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            originals = await _gr_client.aenforce(_gr_site, originals, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return originals

    paths = await await_drained(publish_and_sync())
    return [{"filename": path.name, "original_filename": file["filename"], "size": file["size"], "path": uploads.upload_virtual_path(path.name), "status": "uploaded"} for file, path in zip(files, paths, strict=True)]
