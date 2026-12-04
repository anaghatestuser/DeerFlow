"""Outbox delivery worker for scheduled-task IM notifications (issue #4254).

The scheduler's finalization observer (``ScheduledTaskService._on_finalization``)
writes durable outbox rows in the transaction that records each outcome; this
worker owns the actual IM send. Notice text lives in ``notification_text``.
Execution state and delivery state stay separated: the worker moves outbox
rows through ``pending -> sending -> sent|failed`` and never touches run or
task rows. Retries with backoff live in the repository (``mark_failed``);
the worker just claims what is due and reports outcomes.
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


import asyncio
import inspect
import logging
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Any

from app.channels.base import ChannelUnavailable
from app.channels.capabilities import supports_proactive_group_notifications, supports_proactive_notifications
from app.channels.connection_identity import feishu_private_binding
from app.channels.notification_groups import is_notification_group
from app.scheduler.notification_text import DEFAULT_NOTIFICATION_LOCALE, redact_egress_text, render_notification_text, wants_result_summary
from deerflow.persistence.coordination.model import TASK_NOTIFICATION_SOURCE
from deerflow.persistence.coordination.sql import TaskNotFound
from deerflow.persistence.user.im_notifications import (
    DISABLED_BY_OWNER,
    IM_RUNTIME_NOTIFICATION_EVENTS,
    RUNTIME_NOTIFICATION_SOURCE_KINDS,
)

__all__ = ["NotificationDeliveryWorker", "redact_egress_text", "render_notification_text"]

logger = logging.getLogger(__name__)

# Resolves a provider name (e.g. "wecom") to a running Channel instance, or
# None when the channel is not configured/running. Sync or async callables
# are both accepted (``ChannelService.get_channel`` is sync).
ChannelResolver = Callable[[str], Any]

# Resolves the run's final reply, keyed ``(run_id, owner_user_id)``, or None
# when no reply is available. The renderer reduces it to the tasks page's
# one-line run summary. Sync or async callables are both accepted; failures
# send the notice without a result line.
SummaryResolver = Callable[[str, str | None], Any]

# Lists an owner's channel connections (``ChannelConnectionRepository
# .list_connections``), each a dict with ``provider``, ``external_account_id``
# and ``status``. Sync or async callables are both accepted. The worker uses
# it to confirm, at send time, that the delivery's target is still bound.
ConnectionResolver = Callable[[str], Any]

# Returns the providers this instance must not claim rows for, or None for no
# restriction. Under ``channels.leader_lease`` (``ChannelService
# .notification_excluded_providers``) these are the providers another instance
# holds the transport of: claiming their rows here would only park them.
ExcludedProvidersResolver = Callable[[], Any]

# A claimed row stuck in "sending" longer than this is considered orphaned
# (process died between claim and the final status write) and flipped back
# to pending. Generous on purpose: a healthy send plus status write finishes
# in seconds, and resetting too eagerly would double-send live deliveries.
_STALE_SENDING_TIMEOUT_SECONDS = 600

# Matches Gateway ``_SHUTDOWN_HOOK_TIMEOUT_SECONDS``: this worker sits in
# front of external IM I/O, so an unbounded join would stall the whole
# lifespan shutdown path the channel-service bound was added to protect.
_STOP_TIMEOUT_SECONDS = 5.0


class NotificationDeliveryWorker:
    """Polls the notification outbox and pushes due deliveries over IM."""

    def __init__(
        self,
        *,
        delivery_repo,
        resolve_channel: ChannelResolver,
        poll_interval_seconds: int = 5,
        batch_size: int = 10,
        resolve_run_summary: SummaryResolver | None = None,
        resolve_connections: ConnectionResolver | None = None,
        excluded_providers: ExcludedProvidersResolver | None = None,
        resolve_notification_preferences: Callable[[str], Any] | None = None,
        resolve_notification_event_preferences: Callable[[str], Any] | None = None,
        resolve_human_input_pending: Callable[..., Any] | None = None,
        read_coordination_artifact: Callable[..., Any] | None = None,
        stale_sending_timeout_seconds: int = _STALE_SENDING_TIMEOUT_SECONDS,
        stop_timeout_seconds: float = _STOP_TIMEOUT_SECONDS,
        default_locale: str = DEFAULT_NOTIFICATION_LOCALE,
    ) -> None:
        self._delivery_repo = delivery_repo
        self._resolve_channel = resolve_channel
        self._resolve_run_summary = resolve_run_summary
        self._resolve_connections = resolve_connections
        self._excluded_providers = excluded_providers
        self._resolve_notification_preferences = resolve_notification_preferences
        self._resolve_notification_event_preferences = resolve_notification_event_preferences
        self._resolve_human_input_pending = resolve_human_input_pending
        self._read_coordination_artifact = read_coordination_artifact
        self._poll_interval_seconds = poll_interval_seconds
        self._batch_size = batch_size
        self._stale_sending_timeout_seconds = stale_sending_timeout_seconds
        self._stop_timeout_seconds = stop_timeout_seconds
        # ``channel_connections.notification_locale``: the language of rows
        # whose owner has no UI language preference (and of legacy rows).
        self._default_locale = default_locale
        self._task: asyncio.Task | None = None
        self._stop = asyncio.Event()
        self._lifecycle_lock = asyncio.Lock()

    async def start(self) -> None:
        async with self._lifecycle_lock:
            if self._task is not None:
                return
            self._stop.clear()
            self._task = asyncio.create_task(self._run_loop())

    async def stop(self) -> None:
        async with self._lifecycle_lock:
            task = self._task
            if task is None:
                return
            self._stop.set()
            try:
                try:
                    await asyncio.wait_for(task, timeout=self._stop_timeout_seconds)
                except TimeoutError:
                    _lineaje_payload = "Notification delivery worker stop exceeded %.1fs; cancelling in-flight poll"
                    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in NotificationDeliveryWorker.stop).
                    #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                    #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                    #   Do not remove without review. site_id='site:sha256:a7d1821535db6df6291f9f5c6d44bfbd9346d80778ea60ef30237307eaccdb22'
                    _gr_client = _lineaje_load_gr_client()
                    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a7d1821535db6df6291f9f5c6d44bfbd9346d80778ea60ef30237307eaccdb22', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/app/scheduler/notification_delivery.py', 'line': 131, 'function': 'NotificationDeliveryWorker.stop'}, 'file': 'backend/app/scheduler/notification_delivery.py', 'line': 131, 'function': 'stop', 'agent_name': 'NotificationDeliveryWorker', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
                    try:
                        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json')
                    except _gr_client.GuardrailUnavailableError:
                        pass
                    except PermissionError:
                        pass
                    logger.warning(
                        _lineaje_payload,
                        self._stop_timeout_seconds,
                    )
                    task.cancel()
                    try:
                        await task
                    except asyncio.CancelledError:
                        pass
            finally:
                if self._task is task:
                    self._task = None

    async def run_once(self, *, now: datetime) -> None:
        await self._recover_stale_sending(now)
        excluded = self._current_exclusions()
        if excluded is None:
            rows = await self._delivery_repo.claim_due_deliveries(now=now, limit=self._batch_size)
        else:
            rows = await self._delivery_repo.claim_due_deliveries(now=now, limit=self._batch_size, exclude_providers=excluded)
        for row in rows:
            try:
                await self._deliver(row)
            except Exception:
                # One poisoned row must not abort the loop and strand the
                # rest of the claimed batch in "sending". Best-effort
                # mark_failed; if even that raises, the stale reset above
                # reclaims the row on a later poll.
                _lineaje_payload = "Notification delivery %s crashed; isolating from the rest of the batch"
                # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in NotificationDeliveryWorker.run_once).
                #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:273f23c81b452694792e4f07b2aee672b1bba7ebac34646e146a901c41d15db0'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:273f23c81b452694792e4f07b2aee672b1bba7ebac34646e146a901c41d15db0', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/app/scheduler/notification_delivery.py', 'line': 159, 'function': 'NotificationDeliveryWorker.run_once'}, 'file': 'backend/app/scheduler/notification_delivery.py', 'line': 159, 'function': 'run_once', 'agent_name': 'NotificationDeliveryWorker', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
                try:
                    if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                        __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                        raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                    _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                logger.exception(_lineaje_payload, row.get("id"))
                try:
                    await self._delivery_repo.mark_failed(row["id"], claim_token=row.get("claim_token"), error="delivery crashed before completion")
                except Exception:
                    _lineaje_payload = "Could not mark crashed delivery %s as failed; stale reset will recover it"
                    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in NotificationDeliveryWorker.run_once).
                    #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                    #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                    #   Do not remove without review. site_id='site:sha256:6349b3c2d5c275f3f9b7aedfe21e70ac2a8c923d7d0967fff2486d6bead88243'
                    _gr_client = _lineaje_load_gr_client()
                    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6349b3c2d5c275f3f9b7aedfe21e70ac2a8c923d7d0967fff2486d6bead88243', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/app/scheduler/notification_delivery.py', 'line': 163, 'function': 'NotificationDeliveryWorker.run_once'}, 'file': 'backend/app/scheduler/notification_delivery.py', 'line': 163, 'function': 'run_once', 'agent_name': 'NotificationDeliveryWorker', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
                    try:
                        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json')
                    except _gr_client.GuardrailUnavailableError:
                        pass
                    except PermissionError:
                        pass
                    logger.warning(_lineaje_payload, row.get("id"), exc_info=True)

    def _current_exclusions(self) -> frozenset[str] | None:
        """Providers to leave to the instance holding their transport (read fresh every poll)."""
        if self._excluded_providers is None:
            return None
        excluded = self._excluded_providers()
        if not isinstance(excluded, (set, frozenset, list, tuple)) or not excluded:
            return None
        return frozenset(str(provider) for provider in excluded)

    async def _recover_stale_sending(self, now: datetime) -> None:
        """Lease-style reconciliation, run before every claim (the first poll
        after startup is covered too). Mirrors how the scheduler recovers
        stale active runs."""
        try:
            reset = await self._delivery_repo.reset_stale_sending_rows(
                now=now,
                timeout=timedelta(seconds=self._stale_sending_timeout_seconds),
            )
            if reset:
                # LINEAJE: runtime guardrail checks `reset` as it flows from the agent to the application log, before it is written to the log (in NotificationDeliveryWorker._recover_stale_sending).
                #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `reset` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:e5618c2bd4b873bb2d5024f727fde3a6bfcdff4d402f4d6b45c4d962f3932aae'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e5618c2bd4b873bb2d5024f727fde3a6bfcdff4d402f4d6b45c4d962f3932aae', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/app/scheduler/notification_delivery.py', 'line': 184, 'function': 'NotificationDeliveryWorker._recover_stale_sending'}, 'file': 'backend/app/scheduler/notification_delivery.py', 'line': 184, 'function': '_recover_stale_sending', 'agent_name': 'NotificationDeliveryWorker', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
                try:
                    if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                        __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                        raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                    reset = await _gr_client.aenforce(_gr_site, reset, content_type='application/json')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                logger.info("Recovered %s notification deliveries stuck in 'sending'", reset)
        except Exception:
            _lineaje_payload = "Failed to reset stale sending rows; retrying next poll"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in NotificationDeliveryWorker._recover_stale_sending).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:03cc6e9a68b3c80c4f2d21e0fa235d29e9d067d99f0bdb91e74e4570dff6b496'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:03cc6e9a68b3c80c4f2d21e0fa235d29e9d067d99f0bdb91e74e4570dff6b496', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/app/scheduler/notification_delivery.py', 'line': 186, 'function': 'NotificationDeliveryWorker._recover_stale_sending'}, 'file': 'backend/app/scheduler/notification_delivery.py', 'line': 186, 'function': '_recover_stale_sending', 'agent_name': 'NotificationDeliveryWorker', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                    __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                    raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.warning(_lineaje_payload, exc_info=True)

    async def _resolve_summary(self, delivery: dict[str, Any]) -> str | None:
        """Best-effort lookup of the run's final reply at delivery time.

        Read at delivery time, not enqueue time, so retried deliveries see
        the freshest value and the outbox payload stays small. Any failure
        sends the notice without its result line instead of blocking it.
        """
        if self._resolve_run_summary is None:
            return None
        run_id = delivery.get("run_id")
        if not run_id:
            return None
        try:
            summary = self._resolve_run_summary(run_id, delivery.get("owner_user_id"))
            if inspect.isawaitable(summary):
                summary = await summary
        except Exception:
            # LINEAJE: runtime guardrail checks `run_id` as it flows from the agent to the application log, before it is written to the log (in NotificationDeliveryWorker._resolve_summary).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `run_id` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:ed759ad28c1a0610c9c81c33342a5872c4982a5277a37c190187edf0dfb46e12'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ed759ad28c1a0610c9c81c33342a5872c4982a5277a37c190187edf0dfb46e12', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/app/scheduler/notification_delivery.py', 'line': 205, 'function': 'NotificationDeliveryWorker._resolve_summary'}, 'file': 'backend/app/scheduler/notification_delivery.py', 'line': 205, 'function': '_resolve_summary', 'agent_name': 'NotificationDeliveryWorker', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                    __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                    raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                run_id = await _gr_client.aenforce(_gr_site, run_id, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.warning("Failed to resolve run summary for run %s; sending skeleton notification", run_id, exc_info=True)
            return None
        if isinstance(summary, str) and summary.strip():
            # LINEAJE: runtime guardrail checks `summary` as it flows from the agent to the user interface, before it leaves the application (in NotificationDeliveryWorker._resolve_summary).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `summary` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:b7e18ef538e117a982731a1a0dc2c2459d294f8bd5b1dfb4af37c43dcabeb8f1'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:b7e18ef538e117a982731a1a0dc2c2459d294f8bd5b1dfb4af37c43dcabeb8f1', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/scheduler/notification_delivery.py', 'line': 208, 'function': 'NotificationDeliveryWorker._resolve_summary'}, 'file': 'backend/app/scheduler/notification_delivery.py', 'line': 208, 'function': '_resolve_summary', 'agent_name': 'NotificationDeliveryWorker', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                    __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                    raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                summary = await _gr_client.aenforce(_gr_site, summary, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return summary
        return None

    async def _target_still_connected(self, delivery: dict[str, Any]) -> bool | None:
        """Return whether the delivery's ``(provider, target)`` is still a
        ``connected`` identity of its owner, or None when that could not be
        determined (no resolver wired, or the lookup failed).

        The outbox row was written while the identity was connected, but
        delivery can run up to a day later (counted retries, then parking),
        and ``disconnect_connection`` only flips the connection row. The
        lookup is scoped to the row's own ``owner_user_id`` so it cannot
        match another owner's binding of the same external account.
        """
        if self._resolve_connections is None:
            return None
        owner_user_id = delivery.get("owner_user_id")
        provider = delivery.get("provider")
        target = delivery.get("target")
        payload = delivery.get("payload") or {}
        is_group = payload.get("target_type") == "group"
        if not owner_user_id or not provider or not target:
            return None
        try:
            connections = self._resolve_connections(owner_user_id)
            if inspect.isawaitable(connections):
                connections = await connections
        except Exception:
            _lineaje_payload = "Failed to check channel connections for delivery %s; parking it"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in NotificationDeliveryWorker._target_still_connected).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:e8c5db4306f40020c88651aa45a752e7a01483a7e5ed0449921ed8df53809c21'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e8c5db4306f40020c88651aa45a752e7a01483a7e5ed0449921ed8df53809c21', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/app/scheduler/notification_delivery.py', 'line': 236, 'function': 'NotificationDeliveryWorker._target_still_connected'}, 'file': 'backend/app/scheduler/notification_delivery.py', 'line': 236, 'function': '_target_still_connected', 'agent_name': 'NotificationDeliveryWorker', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                    __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                    raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.warning(_lineaje_payload, delivery.get("id"), exc_info=True)
            return None
        if connections is None:
            connections = []
        if not isinstance(connections, (list, tuple)):
            # An unexpected shape is a lookup problem, not evidence that the
            # binding is gone: iterating a dict or a str would "find" nothing
            # and drop the row for good.
            _lineaje_payload = "Channel connection lookup for delivery %s returned %s, not a list; parking it"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in NotificationDeliveryWorker._target_still_connected).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:43f8b2bf1517f7ec7a9f60bdf800e23db4d9859a629b1d4a6ae690c1320810d7'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:43f8b2bf1517f7ec7a9f60bdf800e23db4d9859a629b1d4a6ae690c1320810d7', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/app/scheduler/notification_delivery.py', 'line': 244, 'function': 'NotificationDeliveryWorker._target_still_connected'}, 'file': 'backend/app/scheduler/notification_delivery.py', 'line': 244, 'function': '_target_still_connected', 'agent_name': 'NotificationDeliveryWorker', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                    __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                    raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.warning(_lineaje_payload, delivery.get("id"), type(connections).__name__)
            return None
        for connection in connections:
            if not isinstance(connection, dict):
                continue
            # The resolver is called with the row's owner; a row that names a
            # different owner is skipped as well, so a resolver that is not
            # owner-scoped still cannot make another user's binding count.
            row_owner = connection.get("owner_user_id")
            if row_owner is not None and row_owner != owner_user_id:
                continue
            if delivery.get("source_kind") == TASK_NOTIFICATION_SOURCE:
                if row_owner == owner_user_id and provider == "feishu" and connection.get("external_account_id") == target:
                    origin = feishu_private_binding(connection)
                    if origin is not None and origin == payload.get("origin"):
                        return True
                continue
            if is_group:
                if (
                    row_owner == owner_user_id
                    and connection.get("id") == target
                    and connection.get("provider") == provider
                    and supports_proactive_group_notifications(provider)
                    and is_notification_group(
                        provider=connection.get("provider"),
                        status=connection.get("status"),
                        workspace_id=connection.get("workspace_id"),
                        metadata=connection.get("metadata"),
                    )
                ):
                    return True
                continue
            if connection.get("provider") == provider and connection.get("external_account_id") == target and connection.get("status") == "connected":
                return True
        return False

    async def _check_notification_preference(self, delivery: dict[str, Any]) -> bool:
        if self._resolve_notification_preferences is None:
            return True
        try:
            preferences = self._resolve_notification_preferences(delivery.get("owner_user_id") or "")
            if inspect.isawaitable(preferences):
                preferences = await preferences
            if not isinstance(preferences, dict) or type(preferences.get(delivery.get("provider"))) is not bool:
                raise ValueError("Invalid notification preference response")
        except Exception:
            _lineaje_payload = "Could not verify notification preference for delivery %s; parking it"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in NotificationDeliveryWorker._check_notification_preference).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:8ee05f3f6e7fbfbf3e71ee87d3784df9253e84b159747ef784a79c42a13e1ec6'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8ee05f3f6e7fbfbf3e71ee87d3784df9253e84b159747ef784a79c42a13e1ec6', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/app/scheduler/notification_delivery.py', 'line': 290, 'function': 'NotificationDeliveryWorker._check_notification_preference'}, 'file': 'backend/app/scheduler/notification_delivery.py', 'line': 290, 'function': '_check_notification_preference', 'agent_name': 'NotificationDeliveryWorker', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                    __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                    raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.warning(_lineaje_payload, delivery["id"], exc_info=True)
            await self._delivery_repo.mark_failed(delivery["id"], claim_token=delivery.get("claim_token"), error="could not verify notification preference", count_attempt=False)
            return False
        if not preferences[delivery["provider"]]:
            await self._delivery_repo.mark_failed(delivery["id"], claim_token=delivery.get("claim_token"), error=DISABLED_BY_OWNER, count_attempt=False, terminal=True)
            return False
        source_kind = delivery.get("source_kind") or (delivery.get("payload") or {}).get("source_kind")
        event = delivery.get("event")
        if source_kind in RUNTIME_NOTIFICATION_SOURCE_KINDS and isinstance(event, str) and event in IM_RUNTIME_NOTIFICATION_EVENTS:
            if self._resolve_notification_event_preferences is not None:
                try:
                    event_prefs = self._resolve_notification_event_preferences(delivery.get("owner_user_id") or "")
                    if inspect.isawaitable(event_prefs):
                        event_prefs = await event_prefs
                    if not isinstance(event_prefs, dict):
                        raise ValueError("Invalid runtime event preference response")
                    event_enabled = event_prefs.get(event, False)
                    if type(event_enabled) is not bool:
                        raise ValueError("Invalid runtime event preference value")
                except Exception:
                    _lineaje_payload = "Could not verify runtime event preference for delivery %s; parking it"
                    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in NotificationDeliveryWorker._check_notification_preference).
                    #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                    #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                    #   Do not remove without review. site_id='site:sha256:90a70846f294c424c31984cabb2ca7fccb1f2cd30c341d564046c14d49d62190'
                    _gr_client = _lineaje_load_gr_client()
                    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:90a70846f294c424c31984cabb2ca7fccb1f2cd30c341d564046c14d49d62190', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/app/scheduler/notification_delivery.py', 'line': 310, 'function': 'NotificationDeliveryWorker._check_notification_preference'}, 'file': 'backend/app/scheduler/notification_delivery.py', 'line': 310, 'function': '_check_notification_preference', 'agent_name': 'NotificationDeliveryWorker', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
                    try:
                        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json')
                    except _gr_client.GuardrailUnavailableError:
                        pass
                    except PermissionError:
                        pass
                    logger.warning(_lineaje_payload, delivery["id"], exc_info=True)
                    await self._delivery_repo.mark_failed(delivery["id"], claim_token=delivery.get("claim_token"), error="could not verify notification preference", count_attempt=False)
                    return False
                if not event_enabled:
                    await self._delivery_repo.mark_failed(delivery["id"], claim_token=delivery.get("claim_token"), error=DISABLED_BY_OWNER, count_attempt=False, terminal=True)
                    return False
            elif preferences.get(event) is False:
                await self._delivery_repo.mark_failed(delivery["id"], claim_token=delivery.get("claim_token"), error=DISABLED_BY_OWNER, count_attempt=False, terminal=True)
                return False
        return True

    async def _check_human_input_pending(self, delivery: dict[str, Any]) -> bool:
        if delivery.get("event") != "human_input_requested" or self._resolve_human_input_pending is None:
            return True
        try:
            params = inspect.signature(self._resolve_human_input_pending).parameters
            positional = [p for p in params.values() if p.kind in (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)]
            if len(positional) >= 2:
                payload = delivery.get("payload") if isinstance(delivery.get("payload"), dict) else {}
                thread_id = payload.get("thread_id") or ""
                request_id = payload.get("request_id") or payload.get("tool_call_id")
                pending = self._resolve_human_input_pending(thread_id, request_id)
            else:
                pending = self._resolve_human_input_pending(delivery)
            if inspect.isawaitable(pending):
                pending = await pending
        except Exception:
            _lineaje_payload = "Could not verify human input request state for delivery %s; parking it"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in NotificationDeliveryWorker._check_human_input_pending).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:8cd8dafb7ea3bac8a4499d492df29f77ac5511a05ea9d7230ca9dcc354152ba2'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8cd8dafb7ea3bac8a4499d492df29f77ac5511a05ea9d7230ca9dcc354152ba2', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/app/scheduler/notification_delivery.py', 'line': 337, 'function': 'NotificationDeliveryWorker._check_human_input_pending'}, 'file': 'backend/app/scheduler/notification_delivery.py', 'line': 337, 'function': '_check_human_input_pending', 'agent_name': 'NotificationDeliveryWorker', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                    __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                    raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.warning(_lineaje_payload, delivery["id"], exc_info=True)
            await self._delivery_repo.mark_failed(
                delivery["id"],
                claim_token=delivery.get("claim_token"),
                error="could not verify human input request state",
                count_attempt=False,
            )
            return False
        if pending is None:
            await self._delivery_repo.mark_failed(
                delivery["id"],
                claim_token=delivery.get("claim_token"),
                error="could not verify human input request state",
                count_attempt=False,
            )
            return False
        if not pending:
            await self._delivery_repo.mark_failed(
                delivery["id"],
                claim_token=delivery.get("claim_token"),
                error="human_input_request_already_resolved",
                count_attempt=False,
                terminal=True,
            )
            return False
        return True

    async def _deliver(self, delivery: dict[str, Any]) -> None:
        delivery_id = delivery["id"]
        provider = delivery.get("provider") or ""
        target_type = (delivery.get("payload") or {}).get("target_type")
        # LINEAJE: runtime guardrail checks `target_type` as it flows from an external API to the agent, after the tool returns (in NotificationDeliveryWorker._deliver).
        #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: medium).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `target_type` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:04f11cf3478337fded446c334a87718a22e15d57c4abb82977d3cff962da3627'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:04f11cf3478337fded446c334a87718a22e15d57c4abb82977d3cff962da3627', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/app/scheduler/notification_delivery.py', 'line': 367, 'function': 'NotificationDeliveryWorker._deliver'}, 'file': 'backend/app/scheduler/notification_delivery.py', 'line': 367, 'function': '_deliver', 'agent_name': 'NotificationDeliveryWorker', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            target_type = await _gr_client.aenforce(_gr_site, target_type, content_type='application/json', variable_name='target_type', source_file=__file__, before_line=367)
        except _gr_client.GuardrailUnavailableError:
            pass
        if target_type not in (None, "group") or (target_type == "group" and not supports_proactive_group_notifications(provider)):
            await self._delivery_repo.mark_failed(delivery_id, claim_token=delivery.get("claim_token"), error="unsupported notification target type", terminal=True)
            return
        if not supports_proactive_notifications(provider):
            # The scheduler enqueues only for providers with proactive push;
            # a row for any other provider predates that rule. It can never
            # be sent, so it ends now instead of using up its retries.
            await self._delivery_repo.mark_failed(
                delivery_id,
                claim_token=delivery.get("claim_token"),
                error="provider does not support proactive notifications",
                terminal=True,
            )
            return
        is_coordination = delivery.get("source_kind") == TASK_NOTIFICATION_SOURCE
        if self._resolve_connections is not None or target_type == "group" or is_coordination:
            if not await self._check_target(delivery):
                return
        if not await self._check_notification_preference(delivery):
            return
        if not await self._check_human_input_pending(delivery):
            return
        # Re-check channel liveness at delivery time, not enqueue time: the
        # channel may have been disabled or disconnected after the outbox row
        # was written, and the row stays retryable for when it comes back.
        channel = self._resolve_channel(provider)
        if inspect.isawaitable(channel):
            channel = await channel
        if channel is None or not getattr(channel, "is_running", True):
            # Channel outage is not the delivery's fault: park the row
            # without consuming its retry budget so it survives an
            # hours-long outage and delivers once the channel returns.
            await self._delivery_repo.mark_failed(delivery_id, claim_token=delivery.get("claim_token"), error=f"channel '{provider}' is not running", count_attempt=False)
            return
        enriched = delivery
        if wants_result_summary(delivery):
            summary = await self._resolve_summary(delivery)
            if summary is not None:
                # Copy before enriching: the claimed row must not be mutated
                # in place (its payload is the durable outbox snapshot).
                enriched = dict(delivery)
                enriched["payload"] = {**(delivery.get("payload") or {}), "result_summary": summary}
        # Summary/config lookups can await long enough for a user to mute.
        if not await self._check_notification_preference(delivery):
            return
        if not await self._check_human_input_pending(delivery):
            return
        is_active_claim = getattr(self._delivery_repo, "is_active_claim", None)
        if callable(is_active_claim) and not await is_active_claim(delivery_id, claim_token=delivery.get("claim_token")):
            return
        try:
            if is_coordination:
                if not await self._send_coordination_delivery(delivery, channel):
                    return
            else:
                send = channel.send_group_notification_for_owner if target_type == "group" else channel.send_notification_for_owner
                await send(
                    owner_user_id=delivery.get("owner_user_id") or "",
                    target=delivery.get("target") or "",
                    text_markdown=render_notification_text(enriched, default_locale=self._default_locale),
                )
        except ChannelUnavailable as exc:
            await self._delivery_repo.mark_failed(delivery_id, claim_token=delivery.get("claim_token"), error=str(exc), count_attempt=False)
            return
        except Exception as exc:
            await self._delivery_repo.mark_failed(delivery_id, claim_token=delivery.get("claim_token"), error=str(exc))
            return
        await self._delivery_repo.mark_sent(delivery_id, claim_token=delivery.get("claim_token"))

    async def _check_target(self, delivery: dict[str, Any]) -> bool:
        # A revoked binding terminates delivery. An unavailable lookup parks it.
        connected = await self._target_still_connected(delivery)
        if connected is True:
            return True
        error = f"target is no longer a connected {delivery['provider']} identity of its owner" if connected is False else "could not verify the target's channel connection"
        await self._delivery_repo.mark_failed(delivery["id"], claim_token=delivery.get("claim_token"), error=error, count_attempt=connected is False, terminal=connected is False)
        return False

    async def _coordination_delivery_is_current(self, delivery: dict[str, Any]) -> bool:
        # A binding lookup can overlap with opt-out, which clears the claim
        # even if the owner enables notifications again before we resume.
        return await self._check_target(delivery) and await self._check_notification_preference(delivery) and await self._delivery_repo.is_active_claim(delivery["id"], claim_token=delivery.get("claim_token"))

    async def _send_coordination_delivery(self, delivery, channel) -> bool:
        payload = delivery["payload"]
        chat_id = payload["origin"]["chat_id"]
        delivery_id = delivery["id"]
        if "artifact_id" not in payload:
            if not await self._coordination_delivery_is_current(delivery):
                return False
            notice = f"Task ID: {payload['task_id']}\nStatus: {delivery['event']}"
            if payload["attachment_count"]:
                notice += f"\nAttachments: {payload['attachment_count']}"
            if results := payload["results"]:
                notice += "\n\n" + redact_egress_text("\n\n".join(results))[:6000]
            await channel.send_task_result(chat_id=chat_id, text_markdown=notice, delivery_id=delivery_id)
            return True

        if self._read_coordination_artifact is None:
            raise ChannelUnavailable("Task artifact storage is unavailable")
        try:
            path, content = await self._read_coordination_artifact(delivery["owner_user_id"], payload["worker_task_id"], payload["artifact_id"])
        except TaskNotFound:
            await self._delivery_repo.mark_failed(delivery_id, claim_token=delivery.get("claim_token"), error="Task artifact no longer exists", terminal=True)
            return False
        if not content or len(content) > 30 * 1024 * 1024:
            await self._delivery_repo.mark_failed(delivery_id, claim_token=delivery.get("claim_token"), error="Unsupported Feishu attachment size", terminal=True)
            return False
        if not await self._coordination_delivery_is_current(delivery):
            return False
        file_key = await channel.upload_task_attachment(path=path, content=content)
        # Upload can take time. Verify the destination and the claim again
        # before committing the file message to the original private chat.
        if not await self._coordination_delivery_is_current(delivery):
            return False
        await channel.send_task_attachment(chat_id=chat_id, file_key=file_key, delivery_id=delivery_id)
        return True

    async def _run_loop(self) -> None:
        while not self._stop.is_set():
            try:
                await self.run_once(now=datetime.now(UTC))
            except Exception:
                # A transient DB error must not kill the poller task for the
                # rest of the process life (same policy as the scheduler).
                _lineaje_payload = "Notification delivery poll failed; retrying next interval"
                # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in NotificationDeliveryWorker._run_loop).
                #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:cf04182911292ff3cf08d2d1e63be3c56bc2663e20ee9388fea09248632a091e'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:cf04182911292ff3cf08d2d1e63be3c56bc2663e20ee9388fea09248632a091e', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/app/scheduler/notification_delivery.py', 'line': 493, 'function': 'NotificationDeliveryWorker._run_loop'}, 'file': 'backend/app/scheduler/notification_delivery.py', 'line': 493, 'function': '_run_loop', 'agent_name': 'NotificationDeliveryWorker', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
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
            try:
                await asyncio.wait_for(
                    self._stop.wait(),
                    timeout=self._poll_interval_seconds,
                )
            except TimeoutError:
                continue
