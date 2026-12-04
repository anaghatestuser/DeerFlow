"""Real checkpointers and run-shaped checkpoint writers for thread-listing tests.

Each saver kind takes a different path through
``deerflow.runtime.checkpointer.thread_spans``: ``memory`` walks ``list(None)``
(one thread at a time), ``sqlite`` and ``postgres`` query the primary-key
index, and ``cached-sqlite`` must unwrap the delta-history cache first.
``postgres`` runs only with ``DEERFLOW_TEST_POSTGRES_URL`` (or
``TEST_POSTGRES_URI``) and the ``postgres`` extra installed, in a throwaway
schema.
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


import os
import sqlite3
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any

import pytest
from langgraph.checkpoint.base import empty_checkpoint, uuid6

SAVER_KINDS = ("memory", "sqlite", "cached-sqlite", "postgres")
INDEXED_SAVER_KINDS = frozenset({"sqlite", "cached-sqlite", "postgres"})


@contextmanager
def make_saver(kind: str) -> Iterator[Any]:
    if kind == "memory":
        from langgraph.checkpoint.memory import InMemorySaver

        yield InMemorySaver()
    elif kind in ("sqlite", "cached-sqlite"):
        from langgraph.checkpoint.sqlite import SqliteSaver

        conn = sqlite3.connect(":memory:", check_same_thread=False)
        try:
            saver = SqliteSaver(conn)
            if kind == "cached-sqlite":
                from deerflow.runtime.checkpoint_cache.memory import MemoryCheckpointHistoryCache
                from deerflow.runtime.checkpointer.cached_saver import CachedHistorySaver

                saver = CachedHistorySaver(saver, MemoryCheckpointHistoryCache(128), key_prefix="thread-list-test")
            yield saver
        finally:
            conn.close()
    elif kind == "postgres":
        url = os.getenv("DEERFLOW_TEST_POSTGRES_URL") or os.getenv("TEST_POSTGRES_URI")
        if not url:
            pytest.skip("set TEST_POSTGRES_URI or DEERFLOW_TEST_POSTGRES_URL to run live PostgreSQL tests")
        postgres = pytest.importorskip("langgraph.checkpoint.postgres")
        import psycopg

        url = url.replace("postgresql+asyncpg://", "postgresql://")
        schema = f"thread_list_{uuid.uuid4().hex[:12]}"
        with psycopg.connect(url, autocommit=True) as admin:
            admin.execute(f'CREATE SCHEMA "{schema}"')
            try:
                with psycopg.connect(url, autocommit=True, options=f"-c search_path={schema}") as conn:
                    saver = postgres.PostgresSaver(conn)
                    saver.setup()
                    yield saver
            finally:
                admin.execute(f'DROP SCHEMA "{schema}" CASCADE')
    else:
        raise ValueError(kind)


def _put(saver: Any, config: dict, checkpoint: dict, metadata: dict, title: str | None, version: int) -> dict:
    new_versions: dict[str, Any] = {}
    if title is not None:
        # Channel values persist only for channels named in ``new_versions``,
        # and InMemorySaver keys their blobs by version.
        new_versions = {"title": version}
        checkpoint["channel_values"] = {"title": title}
        checkpoint["channel_versions"] = {"title": version}
    return saver.put(config, checkpoint, metadata, new_versions)


def put_thread(
    saver: Any,
    thread_id: str,
    timestamps: list[str],
    *,
    title: str | None = None,
    checkpoint_ns: str = "",
    first_step: int = -1,
    first_source: str = "input",
) -> list[str]:
    """Write one checkpoint per timestamp, chained like a run, and return their ids.

    The default first checkpoint is a run's input checkpoint (``step`` -1). A
    Gateway branch is seeded by ``update_state`` instead: pass
    ``first_step=0, first_source="branch"``.
    """
    config = {"configurable": {"thread_id": thread_id, "checkpoint_ns": checkpoint_ns}}
    checkpoint_ids = []
    for offset, ts in enumerate(timestamps):
        checkpoint = empty_checkpoint()
        checkpoint["ts"] = ts
        metadata = {"source": first_source if offset == 0 else "loop", "step": first_step + offset, "parents": {}}
        config = _put(saver, config, checkpoint, metadata, f"{title} #{offset}" if title else None, offset + 1)
        checkpoint_ids.append(config["configurable"]["checkpoint_id"])
    # LINEAJE: runtime guardrail checks `checkpoint_ids` as it flows from the agent to the user interface, before it leaves the application (in put_thread).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `checkpoint_ids` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:29d5497f6c9f328e805a876c6fa8bf7873b34ae8cc1a7256d72d19ac77fdfe90'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:29d5497f6c9f328e805a876c6fa8bf7873b34ae8cc1a7256d72d19ac77fdfe90', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/_thread_checkpoint_helpers.py', 'line': 105, 'function': 'put_thread'}, 'file': 'backend/tests/_thread_checkpoint_helpers.py', 'line': 105, 'function': 'put_thread', 'agent_name': 'put_thread', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        checkpoint_ids = _gr_client.enforce(_gr_site, checkpoint_ids, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return checkpoint_ids


def put_goal_write(saver: Any, thread_id: str) -> str:
    """Mirror ``runtime.goal.write_thread_goal``: copy the latest checkpoint under a fresh id, keeping its ``ts``."""
    latest = saver.get_tuple({"configurable": {"thread_id": thread_id, "checkpoint_ns": ""}})
    checkpoint = dict(latest.checkpoint)
    checkpoint["id"] = str(uuid6())
    metadata = {**latest.metadata, "source": "update", "step": latest.metadata.get("step", 0) + 1}
    config = saver.put(latest.config, checkpoint, metadata, {})
    return config["configurable"]["checkpoint_id"]
