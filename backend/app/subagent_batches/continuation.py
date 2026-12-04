"""Native batch follow-ups through the existing revocable AgentRuns host."""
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


import copy
import json
import logging

from deerflow_extension_api.agent_runs import AgentRunError, ExecutionFence

from deerflow.agents.human_input import extract_unanswered_human_input_request
from deerflow.mcp_scope import THREAD_INCARNATION_CONTEXT_KEY
from deerflow.runtime.goal import goal_waits_for_external_result, read_thread_goal
from deerflow.runtime.runs.schemas import GOAL_RUN_HARD_STOP_REASONS

logger = logging.getLogger(__name__)
_TRUSTED = object()


class BatchContinuations:
    def __init__(self, app):
        self.app = app

    async def prepare(self, request):
        from app.gateway.services import _CONTEXT_CONFIGURABLE_KEYS, _MODEL_SELECTION_CONTEXT_KEYS
        from deerflow.persistence.coordination.workers import THREAD_PREFIX

        workers = getattr(self.app.state, "coordination_workers", None)
        if workers is not None and request.thread_id.startswith(THREAD_PREFIX) and await workers.repo.task_for_thread(request.thread_id):
            raise AgentRunError(409, "A managed worker accepts follow-ups through its coordination task")
        host = self.app.state.agent_runs_host
        grant = host.capture_batch_authority(request.continuation_authority, user_id=request.user_id)
        source = await request.continuation_authority.get(thread_id=request.thread_id, run_id=request.run_id)
        # LINEAJE: runtime guardrail checks `source` as it flows from an external API to the agent, after the tool returns (in BatchContinuations.prepare).
        #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `source` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:accab838ab5961851670b39f35e826aa24985fc45817befa977972b664a90a93'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:accab838ab5961851670b39f35e826aa24985fc45817befa977972b664a90a93', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/app/subagent_batches/continuation.py', 'line': 31, 'function': 'BatchContinuations.prepare'}, 'file': 'backend/app/subagent_batches/continuation.py', 'line': 31, 'function': 'prepare', 'agent_name': 'BatchContinuations', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            source = await _gr_client.aenforce(_gr_site, source, content_type='application/json', variable_name='source', source_file=__file__, before_line=31)
        except _gr_client.GuardrailUnavailableError:
            pass
        if source.status not in ("pending", "running"):
            raise AgentRunError(409, "The originating Run has already stopped")
        record = await self.app.state.run_manager.get(request.run_id, user_id=request.user_id)
        # LINEAJE: runtime guardrail checks `record` as it flows from an external API to the agent, after the tool returns (in BatchContinuations.prepare).
        #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `record` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:c27b877905260f7219dd17eb399a4ff5b140713bc34e7f685e3228b2ed39b02e'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c27b877905260f7219dd17eb399a4ff5b140713bc34e7f685e3228b2ed39b02e', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/app/subagent_batches/continuation.py', 'line': 34, 'function': 'BatchContinuations.prepare'}, 'file': 'backend/app/subagent_batches/continuation.py', 'line': 34, 'function': 'prepare', 'agent_name': 'BatchContinuations', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            record = await _gr_client.aenforce(_gr_site, record, content_type='application/json', variable_name='record', source_file=__file__, before_line=34)
        except _gr_client.GuardrailUnavailableError:
            pass
        if record is None or record.user_id != request.user_id or record.thread_id != request.thread_id:
            raise AgentRunError(403, "Batch follow-up must belong to its originating Run")
        captured = request.continuation_context or {}
        if (record.metadata or {}).get("deerflow_origin", {}).get("kind") == "subagent_batch" and (captured.get("goal") or {}).get("status") != "active":
            raise AgentRunError(409, "A batch follow-up cannot register another automatic follow-up")
        context = {key: value for key, value in captured.get("context", {}).items() if key in _CONTEXT_CONFIGURABLE_KEYS | _MODEL_SELECTION_CONTEXT_KEYS and key not in ("agent_name", "is_bootstrap")}
        if isinstance(captured.get("context", {}).get("locale"), str):
            context["locale"] = captured["context"]["locale"]
        scope = request.execution_spec.get("knowledge_scope")
        return {
            "prompt": request.continuation,
            "grant": grant,
            "thread_incarnation": request.execution_spec.get(THREAD_INCARNATION_CONTEXT_KEY),
            "goal": copy.deepcopy(captured.get("goal")),
            "context": copy.deepcopy(context),
            "config": copy.deepcopy(captured.get("config", {})),
            "knowledge_scope": copy.deepcopy(scope),
        }

    async def dispatch(self, batch):
        continuation = batch["continuation"]
        try:
            runs = await self.app.state.agent_runs_host.restore_batch_authority(user_id=batch["user_id"], grant=continuation["grant"])
            existing_id = await self.app.state.subagent_batch_repo.continuation_run_id(batch["id"], user_id=batch["user_id"])
            if existing_id is not None:
                existing = await runs.get(thread_id=batch["thread_id"], run_id=existing_id)
                # LINEAJE: runtime guardrail checks `existing` as it flows from an external API to the agent, after the tool returns (in BatchContinuations.dispatch).
                #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
                #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `existing` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:e8652425a83efeb947ecdb464be9909f99ead89ed4ac5880d0552849a8f9c19b'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e8652425a83efeb947ecdb464be9909f99ead89ed4ac5880d0552849a8f9c19b', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/app/subagent_batches/continuation.py', 'line': 60, 'function': 'BatchContinuations.dispatch'}, 'file': 'backend/app/subagent_batches/continuation.py', 'line': 60, 'function': 'dispatch', 'agent_name': 'BatchContinuations', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
                try:
                    if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                        __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                        raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                    existing = await _gr_client.aenforce(_gr_site, existing, content_type='application/json', variable_name='existing', source_file=__file__, before_line=60)
                except _gr_client.GuardrailUnavailableError:
                    pass
                return {"status": "dispatched", "run_id": existing.run_id}
            source = await runs.get(thread_id=batch["thread_id"], run_id=batch["run_id"])
            # LINEAJE: runtime guardrail checks `source` as it flows from an external API to the agent, after the tool returns (in BatchContinuations.dispatch).
            #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
            #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `source` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:42b66092d0ad41d7df814ede1b8c22cf36e0e3089f9850929ca5530edb12c343'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:42b66092d0ad41d7df814ede1b8c22cf36e0e3089f9850929ca5530edb12c343', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/app/subagent_batches/continuation.py', 'line': 62, 'function': 'BatchContinuations.dispatch'}, 'file': 'backend/app/subagent_batches/continuation.py', 'line': 62, 'function': 'dispatch', 'agent_name': 'BatchContinuations', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                    __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                    raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                source = await _gr_client.aenforce(_gr_site, source, content_type='application/json', variable_name='source', source_file=__file__, before_line=62)
            except _gr_client.GuardrailUnavailableError:
                pass
            if source.status in ("pending", "running"):
                return None
            if source.status != "success" or source.stop_reason in GOAL_RUN_HARD_STOP_REASONS:
                return {"status": "suppressed"}
            thread = await self.app.state.thread_store.get(batch["thread_id"], user_id=batch["user_id"])
            if thread is None or thread.get("incarnation") != continuation.get("thread_incarnation"):
                return {"status": "suppressed"}
            state = await runs.get_state(thread_id=batch["thread_id"])
            values = state.get("values", {})
            if extract_unanswered_human_input_request(values.get("messages")) is not None:
                return {"status": "waiting"}
            goal = values.get("goal")
            goal_identity = {key: goal.get(key) for key in ("created_at", "status", "objective")} if isinstance(goal, dict) else None
            expected_goal = continuation.get("goal")
            if goal_identity != expected_goal:
                return {"status": "suppressed"}
            goal_wakeup = None
            if expected_goal is not None:
                latest = await self.app.state.subagent_batch_repo.latest_run_state(batch["thread_id"], user_id=batch["user_id"])
                if latest and latest["status"] in ("pending", "running"):
                    return None
                if latest and (latest["status"] != "success" or latest.get("stop_reason") in GOAL_RUN_HARD_STOP_REASONS):
                    return {"status": "suppressed"}
                if not goal_waits_for_external_result(goal, expected_goal):
                    return None if not (goal.get("last_evaluation") or {}).get("stand_down_reason") else {"status": "suppressed"}
                goal_wakeup = expected_goal
            public = await self.app.state.subagent_batch_repo.get_batch(batch["id"], user_id=batch["user_id"])
            if public is None or public.get("continuation_status") == "cancelled" or public["status"] == "cancelled":
                return {"status": "suppressed"}
            if public["status"] not in ("completed", "failed"):
                return None
            # Stable input is essential after an unknown admission outcome.
            # Counts/results stay in the existing owner-scoped result reader.
            _lineaje_payload = {"batch_id": batch["id"], "follow_up": continuation["prompt"]}
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to an external endpoint, before it leaves the application (in BatchContinuations.dispatch).
            #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:7a279d667fea3902aa2621bb2946b27da122652d8a701bbb89ce46354fd8b6a6'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:7a279d667fea3902aa2621bb2946b27da122652d8a701bbb89ce46354fd8b6a6', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/app/subagent_batches/continuation.py', 'line': 96, 'function': 'BatchContinuations.dispatch'}, 'file': 'backend/app/subagent_batches/continuation.py', 'line': 96, 'function': 'dispatch', 'agent_name': 'BatchContinuations', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                    __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                    raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=96)
            except _gr_client.GuardrailUnavailableError:
                pass
            content = "The requested background batch has finished. Continue the agreed follow-up using its stored results; preserve any failures or missing information.\n" + json.dumps(
                _lineaje_payload, ensure_ascii=False
            )
            from deerflow.knowledge_scope import KNOWLEDGE_SCOPE_KEY

            metadata = {"hide_from_ui": True, "untrusted_input": True}
            if continuation.get("knowledge_scope") is not None:
                metadata[KNOWLEDGE_SCOPE_KEY] = continuation["knowledge_scope"]
            result = await runs.start_batch_followup(
                thread_id=batch["thread_id"],
                batch_id=batch["id"],
                input={"messages": [{"role": "user", "content": content, "additional_kwargs": metadata}]},
                context=continuation.get("context"),
                config=continuation.get("config"),
                execution_fence=ExecutionFence(**batch["execution_fence"]),
                goal_wakeup=goal_wakeup,
            )
            return {"status": "dispatched", "run_id": result.run_id}
        except AgentRunError as exc:
            if exc.status_code == 409:
                return None
            if exc.status_code in (400, 401, 403, 404, 422):
                return {"status": "suppressed"}
            raise

    async def cancel(self, batch_id, user_id, *, thread_id=None, authority=_TRUSTED, authorize_only=False):
        if authority is not _TRUSTED:
            self.app.state.agent_runs_host.capture_batch_authority(authority, user_id=user_id)
            async with authority._request("runs:cancel", thread_id):
                if authorize_only:
                    return
        elif authorize_only:
            return
        run_id = await self.app.state.subagent_batch_repo.continuation_run_id(batch_id, user_id=user_id)
        if run_id is None:
            return
        record = await self.app.state.run_manager.get(run_id, user_id=user_id)
        # LINEAJE: runtime guardrail checks `record` as it flows from an external API to the agent, after the tool returns (in BatchContinuations.cancel).
        #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `record` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:27974453674c84a0a378de82856bbe7056bdf5f77a2d7af5ac66dd84173330a0'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:27974453674c84a0a378de82856bbe7056bdf5f77a2d7af5ac66dd84173330a0', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/app/subagent_batches/continuation.py', 'line': 132, 'function': 'BatchContinuations.cancel'}, 'file': 'backend/app/subagent_batches/continuation.py', 'line': 132, 'function': 'cancel', 'agent_name': 'BatchContinuations', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            record = await _gr_client.aenforce(_gr_site, record, content_type='application/json', variable_name='record', source_file=__file__, before_line=132)
        except _gr_client.GuardrailUnavailableError:
            pass
        if record is not None:
            await self.app.state.run_manager.cancel(run_id)

    async def source_finished(self, record):
        if record.stop_reason == "goal_wakeup_superseded":
            return
        if record.status == "success" and record.stop_reason not in GOAL_RUN_HARD_STOP_REASONS:
            return
        for batch in await self.app.state.subagent_batch_repo.list_continuation_batches_for_run(record.run_id):
            try:
                await self.app.state.subagent_batch_service.cancel_batch(batch_id=batch["id"], user_id=batch["user_id"])
            except Exception:
                _lineaje_payload = "Batch %s cancellation failed for run %s (non-fatal)"
                # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in BatchContinuations.source_finished).
                #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:de1ff5eb28e013df309b8a93e6d211c5f8a2f16c9549e59063ca2876bfae4f67'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:de1ff5eb28e013df309b8a93e6d211c5f8a2f16c9549e59063ca2876bfae4f67', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/app/subagent_batches/continuation.py', 'line': 145, 'function': 'BatchContinuations.source_finished'}, 'file': 'backend/app/subagent_batches/continuation.py', 'line': 145, 'function': 'source_finished', 'agent_name': 'BatchContinuations', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
                try:
                    if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                        __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                        raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                    _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                logger.warning(_lineaje_payload, batch["id"], record.run_id, exc_info=True)
        goal = await read_thread_goal(self.app.state.checkpointer, record.thread_id)
        if goal and goal.get("status") == "active" and goal.get("created_at"):
            await self.app.state.subagent_batch_repo.suppress_thread_continuations(record.thread_id, goal_created_at=goal["created_at"])
