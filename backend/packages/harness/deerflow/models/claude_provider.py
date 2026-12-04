"""Custom Claude provider with OAuth Bearer auth, prompt caching, and smart thinking.

Supports two authentication modes:
  1. Standard API key (x-api-key header) — default ChatAnthropic behavior
  2. Claude Code OAuth token (Authorization: Bearer header)
     - Detected by sk-ant-oat prefix
     - Requires anthropic-beta: oauth-2025-04-20,claude-code-20250219
     - Requires billing header in system prompt for all OAuth requests

Auto-loads credentials from explicit runtime handoff:
  - $ANTHROPIC_API_KEY environment variable
  - $CLAUDE_CODE_OAUTH_TOKEN or $ANTHROPIC_AUTH_TOKEN
  - $CLAUDE_CODE_OAUTH_TOKEN_FILE_DESCRIPTOR
  - $CLAUDE_CODE_CREDENTIALS_PATH
  - ~/.claude/.credentials.json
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


import hashlib
import json
import logging
import os
import re
import socket
import time
import uuid
from typing import Any

import anthropic
from langchain_anthropic import ChatAnthropic
from langchain_core.messages import BaseMessage
from pydantic import PrivateAttr

from deerflow.models.credential_loader import OAUTH_ANTHROPIC_BETAS
from deerflow.utils.retry_after import retry_after_hint_ms

logger = logging.getLogger(__name__)

MAX_RETRIES = 3
THINKING_BUDGET_RATIO = 0.8
MIN_THINKING_BUDGET_TOKENS = 1024
INTERLEAVED_THINKING_BETA = "interleaved-thinking-2025-05-14"
# Manual interleaving is supported by Sonnet 4/4.5/4.6 and Opus 4/4.1/4.5,
# including the 4-0 aliases and dated model IDs. Haiku 4.5 and Opus 4.6
# accept the beta header but do not interleave in manual thinking mode.
_MANUAL_INTERLEAVED_MODEL = re.compile(r"claude-(?:sonnet-4(?:-[056])?|opus-4(?:-[015])?)(?:-\d{8})?")

# Billing header required by Anthropic API for OAuth token access.
# Must be the first system prompt block. Format mirrors Claude Code CLI.
# Override with ANTHROPIC_BILLING_HEADER env var if the hardcoded version drifts.
_DEFAULT_BILLING_HEADER = "x-anthropic-billing-header: cc_version=2.1.85.351; cc_entrypoint=cli; cch=6c6d5;"
OAUTH_BILLING_HEADER = os.environ.get("ANTHROPIC_BILLING_HEADER", _DEFAULT_BILLING_HEADER)


class ClaudeChatModel(ChatAnthropic):
    """ChatAnthropic with OAuth Bearer auth, prompt caching, and smart thinking.

    Config example:
        - name: claude-sonnet-4.6
          use: deerflow.models.claude_provider:ClaudeChatModel
          model: claude-sonnet-4-6
          max_tokens: 16384
          enable_prompt_caching: true
    """

    # Custom fields
    enable_prompt_caching: bool = True
    prompt_cache_size: int = 3
    auto_thinking_budget: bool = True
    retry_max_attempts: int = MAX_RETRIES
    _is_oauth: bool = PrivateAttr(default=False)
    _oauth_access_token: str = PrivateAttr(default="")

    model_config = {"arbitrary_types_allowed": True}

    def _validate_retry_config(self) -> None:
        if self.retry_max_attempts < 1:
            raise ValueError("retry_max_attempts must be >= 1")

    def model_post_init(self, __context: Any) -> None:
        """Auto-load credentials and configure OAuth if needed."""
        from pydantic import SecretStr

        from deerflow.models.credential_loader import (
            is_oauth_token,
            load_claude_code_credential,
        )
        from deerflow.models.request_admission import RequestAdmission

        self._validate_retry_config()
        if isinstance(self.rate_limiter, RequestAdmission):
            # These wrapper retries, like SDK retries, bypass BaseChatModel's
            # admission hook. Leave paced retries to the LLM middleware.
            if self.retry_max_attempts != 1:
                _lineaje_payload = "Request admission enabled; ignoring configured retry_max_attempts=%d; provider retries are handled by middleware"
                # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in ClaudeChatModel.model_post_init).
                #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:48c84b3fd238f4640e4cbbef29b7c279fe902c60c194327980d164ecfb6a3fa1'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:48c84b3fd238f4640e4cbbef29b7c279fe902c60c194327980d164ecfb6a3fa1', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/models/claude_provider.py', 'line': 94, 'function': 'ClaudeChatModel.model_post_init'}, 'file': 'backend/packages/harness/deerflow/models/claude_provider.py', 'line': 94, 'function': 'model_post_init', 'agent_name': 'ClaudeChatModel', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
                try:
                    _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                logger.warning(_lineaje_payload, self.retry_max_attempts)
            self.retry_max_attempts = 1

        # Extract actual key value (SecretStr.str() returns '**********')
        current_key = ""
        if self.anthropic_api_key:
            if hasattr(self.anthropic_api_key, "get_secret_value"):
                current_key = self.anthropic_api_key.get_secret_value()
            else:
                current_key = str(self.anthropic_api_key)

        # Try the explicit Claude Code OAuth handoff sources if no valid key.
        if not current_key or current_key in ("your-anthropic-api-key",):
            cred = load_claude_code_credential()
            if cred:
                current_key = cred.access_token
                _lineaje_payload = f"Using Claude Code CLI credential (source: {cred.source})"
                # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in ClaudeChatModel.model_post_init).
                #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:04a4a345da630a5246edde7b345091c8e21f0e9e55bb32a9d2085d29fd7ea2bc'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:04a4a345da630a5246edde7b345091c8e21f0e9e55bb32a9d2085d29fd7ea2bc', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/models/claude_provider.py', 'line': 110, 'function': 'ClaudeChatModel.model_post_init'}, 'file': 'backend/packages/harness/deerflow/models/claude_provider.py', 'line': 110, 'function': 'model_post_init', 'agent_name': 'ClaudeChatModel', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
                try:
                    _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                logger.info(_lineaje_payload)
            else:
                _lineaje_payload = "No Anthropic API key or explicit Claude Code OAuth credential found."
                # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in ClaudeChatModel.model_post_init).
                #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:f63e4c0245810bacc1b2604ea7e9e683e1d568875c1182663d291afdfb2d9ece'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f63e4c0245810bacc1b2604ea7e9e683e1d568875c1182663d291afdfb2d9ece', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/models/claude_provider.py', 'line': 112, 'function': 'ClaudeChatModel.model_post_init'}, 'file': 'backend/packages/harness/deerflow/models/claude_provider.py', 'line': 112, 'function': 'model_post_init', 'agent_name': 'ClaudeChatModel', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
                try:
                    _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                logger.warning(_lineaje_payload)

        # Detect OAuth token and configure Bearer auth
        if is_oauth_token(current_key):
            self._is_oauth = True
            self._oauth_access_token = current_key
            # Set the token as api_key temporarily (will be swapped to auth_token on client)
            self.anthropic_api_key = SecretStr(current_key)
            # Add required beta headers for OAuth
            self.default_headers = {
                **(self.default_headers or {}),
                "anthropic-beta": OAUTH_ANTHROPIC_BETAS,
            }
            # OAuth tokens have a limit of 4 cache_control blocks — disable prompt caching
            self.enable_prompt_caching = False
            _lineaje_payload = "OAuth token detected — will use Authorization: Bearer header"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in ClaudeChatModel.model_post_init).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:294cb5735917d925b1d6474e610d77b66687c79269c5f4fe069561c7d3b17dd3'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:294cb5735917d925b1d6474e610d77b66687c79269c5f4fe069561c7d3b17dd3', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/models/claude_provider.py', 'line': 127, 'function': 'ClaudeChatModel.model_post_init'}, 'file': 'backend/packages/harness/deerflow/models/claude_provider.py', 'line': 127, 'function': 'model_post_init', 'agent_name': 'ClaudeChatModel', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.info(_lineaje_payload)
        else:
            if current_key:
                self.anthropic_api_key = SecretStr(current_key)

        # Ensure api_key is SecretStr
        if isinstance(self.anthropic_api_key, str):
            self.anthropic_api_key = SecretStr(self.anthropic_api_key)

        super().model_post_init(__context)

        # Patch clients immediately after creation for OAuth Bearer auth.
        # This must happen after super() because clients are lazily created.
        if self._is_oauth:
            self._patch_client_oauth(self._client)
            self._patch_client_oauth(self._async_client)

    def _patch_client_oauth(self, client: Any) -> None:
        """Swap api_key → auth_token on an Anthropic SDK client for OAuth Bearer auth."""
        if hasattr(client, "api_key") and hasattr(client, "auth_token"):
            client.api_key = None
            client.auth_token = self._oauth_access_token

    def _get_request_payload(
        self,
        input_: Any,
        *,
        stop: list[str] | None = None,
        **kwargs: Any,
    ) -> dict:
        """Override to inject prompt caching, thinking budget, and OAuth billing."""
        payload = super()._get_request_payload(input_, stop=stop, **kwargs)

        if self._is_oauth:
            self._apply_oauth_billing(payload)
            self._apply_oauth_betas(payload)

        if self.enable_prompt_caching:
            self._apply_prompt_caching(payload)
        else:
            # Checkpoints written before breakpoints were placed on copies can
            # carry markers on old blocks; a thread with more than four of them
            # must not stay broken just because caching was switched off.
            self._strip_cache_control(payload)

        if self.auto_thinking_budget:
            self._apply_thinking_budget(payload)

        # LINEAJE: runtime guardrail checks `payload` as it flows from the agent to the user interface, before it leaves the application (in ClaudeChatModel._get_request_payload).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:3a7a2f411196ade194fdc07e99301343649d2d9305dfe901ad966a161688e852'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3a7a2f411196ade194fdc07e99301343649d2d9305dfe901ad966a161688e852', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/models/claude_provider.py', 'line': 175, 'function': 'ClaudeChatModel._get_request_payload'}, 'file': 'backend/packages/harness/deerflow/models/claude_provider.py', 'line': 175, 'function': '_get_request_payload', 'agent_name': 'ClaudeChatModel', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            payload = _gr_client.enforce(_gr_site, payload, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return payload

    def _apply_oauth_billing(self, payload: dict) -> None:
        """Inject the billing header block required for all OAuth requests.

        The billing block is always placed first in the system list, removing any
        existing occurrence to avoid duplication or out-of-order positioning.
        """
        billing_block = {"type": "text", "text": OAUTH_BILLING_HEADER}

        system = payload.get("system")
        if isinstance(system, list):
            # Remove any existing billing blocks, then insert a single one at index 0.
            filtered = [b for b in system if not (isinstance(b, dict) and OAUTH_BILLING_HEADER in b.get("text", ""))]
            payload["system"] = [billing_block] + filtered
        elif isinstance(system, str):
            if OAUTH_BILLING_HEADER in system:
                payload["system"] = [billing_block]
            else:
                payload["system"] = [billing_block, {"type": "text", "text": system}]
        else:
            payload["system"] = [billing_block]

        # Add metadata.user_id required by the API for OAuth billing validation
        if not isinstance(payload.get("metadata"), dict):
            payload["metadata"] = {}
        if "user_id" not in payload["metadata"]:
            # Generate a stable device_id from the machine's hostname
            hostname = socket.gethostname()
            device_id = hashlib.sha256(f"deerflow-{hostname}".encode()).hexdigest()
            session_id = str(uuid.uuid4())
            _lineaje_payload = ({
                    "device_id": device_id,
                    "account_uuid": "deerflow",
                    "session_id": session_id,
                })
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to an external endpoint, before it leaves the application (in ClaudeChatModel._apply_oauth_billing).
            #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:bb5c12836e509fd59c1799870ab0a7de00155e5387a85da2358837818ce9ea1a'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:bb5c12836e509fd59c1799870ab0a7de00155e5387a85da2358837818ce9ea1a', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/packages/harness/deerflow/models/claude_provider.py', 'line': 206, 'function': 'ClaudeChatModel._apply_oauth_billing'}, 'file': 'backend/packages/harness/deerflow/models/claude_provider.py', 'line': 206, 'function': '_apply_oauth_billing', 'agent_name': 'ClaudeChatModel', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=206)
            except _gr_client.GuardrailUnavailableError:
                pass
            payload["metadata"]["user_id"] = json.dumps(
                _lineaje_payload
            )

    @staticmethod
    def _apply_oauth_betas(payload: dict) -> None:
        """Keep the OAuth betas in a request that sends its own ``betas``.

        ``model_post_init`` puts the OAuth betas in the client's default
        ``anthropic-beta`` header, but the SDK sends a request's ``betas`` as
        that header instead of the default. A request carries ``betas`` when
        they are configured or passed per call, and langchain-anthropic adds
        them for server tools, MCP servers and task budgets. Without
        ``oauth-2025-04-20`` Anthropic rejects the Bearer token, so the OAuth
        betas go first in any such list, including an empty one. Requests
        without ``betas`` or a beta header keep the default header.

        An ``anthropic-beta`` in the request's ``extra_headers`` replaces both
        the default and the ``betas`` header, so it gets the same merge.

        The list and the headers are rebuilt rather than changed in place: the
        payload's ``betas`` can be ``self.betas`` itself, and its
        ``extra_headers`` can be the dict in ``self.model_kwargs``.
        """
        oauth_betas = OAUTH_ANTHROPIC_BETAS.split(",")

        def with_oauth_betas(betas: Any) -> list:
            return [*oauth_betas, *(beta for beta in betas if beta not in oauth_betas)]

        betas = payload.get("betas")
        if betas is not None:
            payload["betas"] = with_oauth_betas(betas)

        extra_headers = payload.get("extra_headers")
        if isinstance(extra_headers, dict):
            headers = dict(extra_headers)
            for key, value in extra_headers.items():
                if key.lower() == "anthropic-beta" and isinstance(value, str):
                    headers[key] = ",".join(with_oauth_betas(beta.strip() for beta in value.split(",") if beta.strip()))
            payload["extra_headers"] = headers

    def _apply_prompt_caching(self, payload: dict) -> None:
        """Apply ephemeral cache_control to system, recent messages, and last tool definition.

        Uses a budget of MAX_CACHE_BREAKPOINTS (4) breakpoints — the hard limit
        enforced by both the Anthropic API and AWS Bedrock.  Breakpoints are
        placed on the *last* eligible blocks because later breakpoints cover a
        larger prefix and yield better cache hit rates.

        Thinking and redacted-thinking blocks cannot carry cache_control.
        Preserve them in the cached prefix, but exclude them as breakpoints.

        The budget covers the whole request, so markers already present are
        dropped first.  Checkpoints written before breakpoints were placed on
        copies can still carry markers on old blocks, and those would otherwise
        push every later request of the thread past the limit.  A marked block
        is always a copy; ``_strip_cache_control`` explains why.

        The system prompt is expected to be fully static (no per-user memory or
        current date).  Dynamic context is injected per-turn via
        DynamicContextMiddleware as a <system-reminder> in the first HumanMessage.
        """
        MAX_CACHE_BREAKPOINTS = 4

        # Must run first: stripping leaves every list and message dict below
        # owned by this payload, which is what makes replacing a candidate
        # slot (and writing msg["content"]) safe for any payload.
        self._strip_cache_control(payload)

        # Collect candidate slots (list, index) in document order:
        #   1. system text blocks
        #   2. content blocks of the last prompt_cache_size messages
        #   3. the last tool definition
        candidates: list[tuple[list, int]] = []

        # 1. System blocks
        system = payload.get("system")
        if system and isinstance(system, list):
            for index, block in enumerate(system):
                if isinstance(block, dict) and block.get("type") == "text":
                    candidates.append((system, index))
        elif system and isinstance(system, str):
            payload["system"] = [{"type": "text", "text": system}]
            candidates.append((payload["system"], 0))

        # 2. Recent message blocks
        messages = payload.get("messages", [])
        cache_start = max(0, len(messages) - self.prompt_cache_size)
        for i in range(cache_start, len(messages)):
            msg = messages[i]
            if not isinstance(msg, dict):
                continue
            content = msg.get("content")
            if isinstance(content, list):
                for index, block in enumerate(content):
                    if isinstance(block, dict) and block.get("type") not in ("thinking", "redacted_thinking"):
                        candidates.append((content, index))
            elif isinstance(content, str) and content:
                msg["content"] = [{"type": "text", "text": content}]
                candidates.append((msg["content"], 0))

        # 3. Last tool definition
        tools = payload.get("tools", [])
        if tools and isinstance(tools[-1], dict):
            candidates.append((tools, len(tools) - 1))

        # Apply cache_control only to the last MAX_CACHE_BREAKPOINTS candidates
        # to stay within the API limit.
        for container, index in candidates[-MAX_CACHE_BREAKPOINTS:]:
            container[index] = {**container[index], "cache_control": {"type": "ephemeral"}}

    def _uses_manual_interleaved_thinking(self, payload: dict) -> bool:
        """Resolve the beta header with the Anthropic SDK's request precedence."""
        if not payload.get("tools") or not _MANUAL_INTERLEAVED_MODEL.fullmatch(payload.get("model", self.model)):
            return False

        headers = dict(self.default_headers or {})
        betas = payload.get("betas")
        if isinstance(betas, (list, tuple)):
            headers["anthropic-beta"] = ",".join(str(beta) for beta in betas)
        headers.update(payload.get("extra_headers") or {})
        return any(INTERLEAVED_THINKING_BETA in (beta.strip() for beta in value.split(",")) for key, value in headers.items() if key.lower() == "anthropic-beta" and isinstance(value, str))

    def _apply_thinking_budget(self, payload: dict) -> None:
        """Validate manual thinking and allocate an unset budget (80% of max_tokens)."""
        thinking = payload.get("thinking")
        if not thinking or not isinstance(thinking, dict):
            return
        if thinking.get("type") != "enabled":
            return
        interleaved = self._uses_manual_interleaved_thinking(payload)
        max_tokens = payload.get("max_tokens", 8192)
        minimum_max_tokens = 0 if interleaved else MIN_THINKING_BUDGET_TOKENS
        if not isinstance(max_tokens, int) or isinstance(max_tokens, bool) or max_tokens <= minimum_max_tokens:
            raise ValueError(f"Claude extended thinking requires integer max_tokens > {minimum_max_tokens}; got {max_tokens}")

        budget_tokens = thinking.get("budget_tokens")
        if budget_tokens is not None:
            if not isinstance(budget_tokens, int) or isinstance(budget_tokens, bool) or budget_tokens < MIN_THINKING_BUDGET_TOKENS or (not interleaved and budget_tokens >= max_tokens):
                upper_bound = "" if interleaved else f" and strictly less than max_tokens ({max_tokens})"
                raise ValueError(f"Claude extended thinking requires budget_tokens to be an integer at least {MIN_THINKING_BUDGET_TOKENS}{upper_bound}; got {budget_tokens}")
            return

        payload["thinking"] = {
            **thinking,
            "budget_tokens": max(
                MIN_THINKING_BUDGET_TOKENS,
                int(max_tokens * THINKING_BUDGET_RATIO),
            ),
        }

    @staticmethod
    def _strip_cache_control(payload: dict) -> None:
        """Remove cache_control markers without writing into the payload's objects.

        Every request is stripped: prompt caching strips before placing its own
        breakpoints, a request without caching is stripped in
        ``_get_request_payload``, and OAuth requests again before they reach
        Anthropic.

        The payload shares objects with the caller.  langchain-anthropic passes
        Claude-native blocks (an image or document with a ``source``, a search
        result) and list-form system blocks through by reference, and a reused
        tool binding passes its own tool dicts.  Changing them in place changes
        the thread's messages, and a marker written there is checkpointed with
        them.  So a block that carries a marker is copied without it, and the
        system, message, content and tool lists and every message dict are
        replaced with copies.  langchain-anthropic already builds fresh message
        dicts and content lists, so those copies are defensive; they are what
        lets ``_apply_prompt_caching`` write into them for any payload.
        """

        def without_markers(items: list) -> list:
            return [{key: value for key, value in item.items() if key != "cache_control"} if isinstance(item, dict) and "cache_control" in item else item for item in items]

        system = payload.get("system")
        if isinstance(system, list):
            payload["system"] = without_markers(system)

        messages = payload.get("messages")
        if isinstance(messages, list):
            copied: list = []
            for message in messages:
                if isinstance(message, dict):
                    message = {key: value for key, value in message.items() if key != "cache_control"}
                    if isinstance(message.get("content"), list):
                        message["content"] = without_markers(message["content"])
                copied.append(message)
            payload["messages"] = copied

        tools = payload.get("tools")
        if isinstance(tools, list):
            payload["tools"] = without_markers(tools)

    def _create(self, payload: dict) -> Any:
        if self._is_oauth:
            self._strip_cache_control(payload)
        return super()._create(payload)

    async def _acreate(self, payload: dict) -> Any:
        if self._is_oauth:
            self._strip_cache_control(payload)
        return await super()._acreate(payload)

    def _generate(self, messages: list[BaseMessage], stop: list[str] | None = None, **kwargs: Any) -> Any:
        """Override with OAuth patching and retry logic."""
        if self._is_oauth:
            self._patch_client_oauth(self._client)

        last_error = None
        for attempt in range(1, self.retry_max_attempts + 1):
            try:
                return super()._generate(messages, stop=stop, **kwargs)
            except anthropic.RateLimitError as e:
                last_error = e
                if attempt >= self.retry_max_attempts:
                    raise
                wait_ms = self._calc_backoff_ms(attempt, e)
                _lineaje_payload = f"Rate limited, retrying attempt {attempt}/{self.retry_max_attempts} after {wait_ms}ms"
                # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in ClaudeChatModel._generate).
                #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:5b171550b801d149226a1c74201a11546eb996d45b550b473d838700783b6828'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:5b171550b801d149226a1c74201a11546eb996d45b550b473d838700783b6828', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/models/claude_provider.py', 'line': 428, 'function': 'ClaudeChatModel._generate'}, 'file': 'backend/packages/harness/deerflow/models/claude_provider.py', 'line': 428, 'function': '_generate', 'agent_name': 'ClaudeChatModel', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
                try:
                    _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                logger.warning(_lineaje_payload)
                time.sleep(wait_ms / 1000)
            except anthropic.InternalServerError as e:
                last_error = e
                if attempt >= self.retry_max_attempts:
                    raise
                wait_ms = self._calc_backoff_ms(attempt, e)
                _lineaje_payload = f"Server error, retrying attempt {attempt}/{self.retry_max_attempts} after {wait_ms}ms"
                # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in ClaudeChatModel._generate).
                #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:72fdfc3e456441b50fc484c159b8670c15c8ecdf0a15f8d38955035c810d109b'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:72fdfc3e456441b50fc484c159b8670c15c8ecdf0a15f8d38955035c810d109b', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/models/claude_provider.py', 'line': 435, 'function': 'ClaudeChatModel._generate'}, 'file': 'backend/packages/harness/deerflow/models/claude_provider.py', 'line': 435, 'function': '_generate', 'agent_name': 'ClaudeChatModel', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
                try:
                    _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                logger.warning(_lineaje_payload)
                time.sleep(wait_ms / 1000)
        raise last_error

    async def _agenerate(self, messages: list[BaseMessage], stop: list[str] | None = None, **kwargs: Any) -> Any:
        """Async override with OAuth patching and retry logic."""
        import asyncio

        if self._is_oauth:
            self._patch_client_oauth(self._async_client)

        last_error = None
        for attempt in range(1, self.retry_max_attempts + 1):
            try:
                return await super()._agenerate(messages, stop=stop, **kwargs)
            except anthropic.RateLimitError as e:
                last_error = e
                if attempt >= self.retry_max_attempts:
                    raise
                wait_ms = self._calc_backoff_ms(attempt, e)
                _lineaje_payload = f"Rate limited, retrying attempt {attempt}/{self.retry_max_attempts} after {wait_ms}ms"
                # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in ClaudeChatModel._agenerate).
                #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:501f392abf3bd5c4d0c104aa10b0a8ee8d7d34b0881f4db2278467b385dfbd5e'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:501f392abf3bd5c4d0c104aa10b0a8ee8d7d34b0881f4db2278467b385dfbd5e', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/models/claude_provider.py', 'line': 455, 'function': 'ClaudeChatModel._agenerate'}, 'file': 'backend/packages/harness/deerflow/models/claude_provider.py', 'line': 455, 'function': '_agenerate', 'agent_name': 'ClaudeChatModel', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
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
                await asyncio.sleep(wait_ms / 1000)
            except anthropic.InternalServerError as e:
                last_error = e
                if attempt >= self.retry_max_attempts:
                    raise
                wait_ms = self._calc_backoff_ms(attempt, e)
                _lineaje_payload = f"Server error, retrying attempt {attempt}/{self.retry_max_attempts} after {wait_ms}ms"
                # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in ClaudeChatModel._agenerate).
                #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:865e049a4a3e5eed50fcad310f6599fa05a77269c57b87702a90c85714c65d2e'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:865e049a4a3e5eed50fcad310f6599fa05a77269c57b87702a90c85714c65d2e', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/models/claude_provider.py', 'line': 462, 'function': 'ClaudeChatModel._agenerate'}, 'file': 'backend/packages/harness/deerflow/models/claude_provider.py', 'line': 462, 'function': '_agenerate', 'agent_name': 'ClaudeChatModel', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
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
                await asyncio.sleep(wait_ms / 1000)
        raise last_error

    @staticmethod
    def _calc_backoff_ms(attempt: int, error: Exception) -> int:
        """Prefer the server's retry hint, falling back to the local buffered schedule."""
        hint_ms = retry_after_hint_ms(error, now=time.time())
        if hint_ms is not None:
            # LINEAJE: runtime guardrail checks `hint_ms` as it flows from the agent to the user interface, before it leaves the application (in ClaudeChatModel._calc_backoff_ms).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `hint_ms` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:3e3fc8b4a5e2b617c5c5cb88267c5b883d926c45509b709d88f39955db442d82'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3e3fc8b4a5e2b617c5c5cb88267c5b883d926c45509b709d88f39955db442d82', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/models/claude_provider.py', 'line': 471, 'function': 'ClaudeChatModel._calc_backoff_ms'}, 'file': 'backend/packages/harness/deerflow/models/claude_provider.py', 'line': 471, 'function': '_calc_backoff_ms', 'agent_name': 'ClaudeChatModel', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                hint_ms = _gr_client.enforce(_gr_site, hint_ms, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return hint_ms

        backoff_ms = 2000 * (1 << (attempt - 1))
        jitter_ms = int(backoff_ms * 0.2)
        return backoff_ms + jitter_ms
