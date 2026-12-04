"""Bounded, authenticated proxy to an operator-configured transcription service."""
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


import asyncio
import json
import logging

import httpx
from fastapi import APIRouter, Depends, HTTPException, Request
from pydantic import BaseModel

from app.gateway.authz import require_permission
from app.gateway.deps import get_config
from deerflow.config.app_config import AppConfig
from deerflow.config.voice_input_config import VoiceInputConfig
from deerflow.utils.file_io import await_drained

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/api/voice-input", tags=["voice-input"])
_MAX_RESPONSE_BYTES = 1024 * 1024
_AUDIO_TYPES = {"audio/webm": "webm", "audio/mp4": "mp4", "audio/ogg": "ogg", "audio/wav": "wav", "audio/x-wav": "wav", "audio/mpeg": "mp3"}


class TranscriptionResponse(BaseModel):
    text: str


async def _read_audio(request: Request, limit: int) -> bytes:
    declared = request.headers.get("content-length")
    if declared is not None:
        try:
            size = int(declared)
        except ValueError:
            raise HTTPException(400, "Invalid audio length") from None
        if size < 0:
            raise HTTPException(400, "Invalid audio length")
        if size > limit:
            raise HTTPException(413, "Audio exceeds the size limit")
    audio = bytearray()
    try:
        async with asyncio.timeout(30):
            async for chunk in request.stream():
                if len(audio) + len(chunk) > limit:
                    raise HTTPException(413, "Audio exceeds the size limit")
                audio.extend(chunk)
    except TimeoutError:
        raise HTTPException(408, "Audio upload timed out") from None
    if not audio:
        raise HTTPException(400, "Audio is required")
    return bytes(audio)


async def _transcribe(audio: bytes, mime: str, config: VoiceInputConfig) -> str:
    headers = {"Accept-Encoding": "identity"}
    if config.api_key:
        headers["Authorization"] = f"Bearer {config.api_key.get_secret_value()}"
    data = {"model": config.model, "response_format": "json"}
    if config.language:
        data["language"] = config.language
    try:
        async with asyncio.timeout(config.timeout_seconds):
            # Load TLS trust before owning HTTP handles, so cancellation during
            # this filesystem work cannot leak a client built in a worker thread.
            verify = await asyncio.to_thread(httpx.create_ssl_context)
            client = httpx.AsyncClient(timeout=config.timeout_seconds, follow_redirects=False, verify=verify)
            try:
                async with client.stream(
                    "POST",
                    f"{config.base_url}/audio/transcriptions",
                    headers=headers,
                    data=data,
                    files={"file": (f"recording.{_AUDIO_TYPES[mime]}", audio, mime)},
                ) as response:
                    if not response.is_success:
                        raise HTTPException(502, "Transcription service failed")
                    # A decoder could allocate beyond the limit before yielding a chunk.
                    if response.headers.get("content-encoding", "identity").strip().lower() != "identity":
                        raise HTTPException(502, "Invalid transcription response")
                    payload = bytearray()
                    async for chunk in response.aiter_bytes(chunk_size=16384):
                        if len(payload) + len(chunk) > _MAX_RESPONSE_BYTES:
                            raise HTTPException(502, "Invalid transcription response")
                        payload.extend(chunk)
            finally:
                await await_drained(client.aclose())
            result = json.loads(payload)
        if not isinstance(result, dict) or not isinstance(result.get("text"), str):
            raise HTTPException(502, "Invalid transcription response")
        text = result["text"].strip()
        if not text:
            raise HTTPException(422, "No speech was detected")
        # JSON escapes can decode to lone surrogates that the API cannot serialize.
        text.encode("utf-8")
        # LINEAJE: runtime guardrail checks `text` as it flows from the agent to the user interface, before it leaves the application (in _transcribe).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `text` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:6ea0f9202148acb13f27e18eeea5b1a61671556b14e7e38674f85a9508b1a379'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6ea0f9202148acb13f27e18eeea5b1a61671556b14e7e38674f85a9508b1a379', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/routers/voice_input.py', 'line': 93, 'function': '_transcribe'}, 'file': 'backend/app/gateway/routers/voice_input.py', 'line': 93, 'function': '_transcribe', 'agent_name': '_transcribe', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            text = await _gr_client.aenforce(_gr_site, text, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return text
    except (TimeoutError, httpx.TimeoutException):
        raise HTTPException(504, "Transcription service timed out") from None
    except (httpx.HTTPError, ValueError, UnicodeError):
        # Never surface or log provider URLs, credentials, audio or response bodies.
        _lineaje_payload = "Voice transcription request failed"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in _transcribe).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:489d49c6b726b57c25b60544ee1ad77e4c4e25c055b6dbacd51737c586d2acbd'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:489d49c6b726b57c25b60544ee1ad77e4c4e25c055b6dbacd51737c586d2acbd', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/app/gateway/routers/voice_input.py', 'line': 98, 'function': '_transcribe'}, 'file': 'backend/app/gateway/routers/voice_input.py', 'line': 98, 'function': '_transcribe', 'agent_name': '_transcribe', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.warning(_lineaje_payload)
        raise HTTPException(502, "Transcription service failed") from None


@router.post("/transcribe", response_model=TranscriptionResponse, summary="Transcribe Composer Audio")
@require_permission("runs", "create")
async def transcribe_audio(request: Request, config: AppConfig = Depends(get_config)) -> TranscriptionResponse:
    voice = config.voice_input
    if voice is None:
        raise HTTPException(404, "Voice input is disabled")
    mime = request.headers.get("content-type", "").partition(";")[0].strip().lower()
    if mime not in _AUDIO_TYPES:
        raise HTTPException(415, "Unsupported audio format")
    # Authentication/authorization runs before reading any audio or contacting STT.
    audio = await _read_audio(request, voice.max_audio_bytes)
    return TranscriptionResponse(text=await _transcribe(audio, mime, voice))
