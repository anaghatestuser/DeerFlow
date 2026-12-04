"""Execute integer predicates against JSON values, including oversized numbers."""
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

import pytest
from sqlalchemy import JSON, Column, MetaData, String, Table, select, text
from sqlalchemy.ext.asyncio import create_async_engine

from deerflow.persistence.json_compat import json_match


@pytest.fixture(params=["sqlite", "postgresql"])
async def json_table(request):
    if request.param == "postgresql":
        url = os.getenv("DEERFLOW_TEST_POSTGRES_URL")
        if not url:
            pytest.skip("set DEERFLOW_TEST_POSTGRES_URL to exercise real PostgreSQL integer matching")
        if url.startswith("postgresql://"):
            url = url.replace("postgresql://", "postgresql+asyncpg://", 1)
    else:
        url = "sqlite+aiosqlite:///:memory:"

    engine = create_async_engine(url)
    # A connection-local table keeps opt-in PostgreSQL runs isolated from any
    # application schema and is discarded even when an assertion fails.
    table = Table("json_integer_matching", MetaData(), Column("id", String), Column("data", JSON), prefixes=["TEMPORARY"])
    try:
        async with engine.connect() as connection:
            async with connection.begin():
                await connection.run_sync(table.create)
                yield connection, table
    finally:
        await engine.dispose()


@pytest.mark.anyio
@pytest.mark.parametrize("expected", [-(2**63), -(2**63) + 1, -42, -1, 0, 1, 42, 2**63 - 2, 2**63 - 1])
async def test_integer_filter_ignores_unrepresentable_stored_numbers(json_table, expected):
    # LINEAJE: runtime guardrail checks `expected` as it flows from the agent to an external endpoint, before it leaves the application (in test_integer_filter_ignores_unrepresentable_stored_numbers).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `expected` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:9f753670dc19c2289d6838cb994086335ac92e0f191816774d98a573ee5ca696'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9f753670dc19c2289d6838cb994086335ac92e0f191816774d98a573ee5ca696', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/test_json_integer_matching.py', 'line': 40, 'function': 'test_integer_filter_ignores_unrepresentable_stored_numbers'}, 'file': 'backend/tests/test_json_integer_matching.py', 'line': 40, 'function': 'test_integer_filter_ignores_unrepresentable_stored_numbers', 'agent_name': 'test_integer_filter_ignores_unrepresentable_stored_numbers', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        expected = await _gr_client.aenforce(_gr_site, expected, content_type='application/json', variable_name='expected', source_file=__file__, before_line=40)
    except _gr_client.GuardrailUnavailableError:
        pass
    connection, table = json_table
    integers = [-(2**63), -(2**63) + 1, -42, -1, 0, 1, 42, 2**63 - 2, 2**63 - 1]
    rows = [{"id": str(value), "data": json.dumps({"x": value})} for value in integers]
    rows += [
        {"id": "below-min", "data": json.dumps({"x": -(2**63) - 1})},
        {"id": "above-max", "data": json.dumps({"x": 2**63})},
        {"id": "large-negative", "data": json.dumps({"x": -(10**100)})},
        {"id": "large-positive", "data": json.dumps({"x": 10**100})},
        # PostgreSQL JSON accepts numbers beyond even NUMERIC's precision.
        {"id": "beyond-numeric", "data": '{"x": ' + "9" * 131073 + "}"},
        {"id": "negative-zero", "data": '{"x": -0}'},
        {"id": "float", "data": json.dumps({"x": float(expected)})},
        {"id": "exponent", "data": '{"x": 42e0}'},
        {"id": "string", "data": json.dumps({"x": str(expected)})},
        {"id": "boolean", "data": '{"x": true}'},
        {"id": "null", "data": '{"x": null}'},
        {"id": "array", "data": '{"x": [42]}'},
        {"id": "object", "data": '{"x": {}}'},
        {"id": "missing", "data": "{}"},
    ]
    # Insert raw JSON to retain -0 and exponent spellings on both backends.
    await connection.execute(text("INSERT INTO json_integer_matching (id, data) VALUES (:id, :data)"), rows)
    result = await connection.execute(select(table.c.id).where(json_match(table.c.data, "x", expected)))
    # LINEAJE: runtime guardrail checks `result` as it flows from a database to the agent, after the tool returns (in test_integer_filter_ignores_unrepresentable_stored_numbers).
    #   Detected: this statement moves data from a database to the agent with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `result` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:c74238ae64ccfebab76ced0d941597e783af85c19ac6fe7e2a6083088c232497'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c74238ae64ccfebab76ced0d941597e783af85c19ac6fe7e2a6083088c232497', phase='post_tool', boundary={'source': 'database', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='database', destination_type='agent', components={'invocation': {'file': 'backend/tests/test_json_integer_matching.py', 'line': 62, 'function': 'test_integer_filter_ignores_unrepresentable_stored_numbers'}, 'file': 'backend/tests/test_json_integer_matching.py', 'line': 62, 'function': 'test_integer_filter_ignores_unrepresentable_stored_numbers', 'agent_name': 'test_integer_filter_ignores_unrepresentable_stored_numbers', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        result = await _gr_client.aenforce(_gr_site, result, content_type='application/json', variable_name='result', source_file=__file__, before_line=62)
    except _gr_client.GuardrailUnavailableError:
        pass
    expected_ids = {str(expected)} | ({"negative-zero"} if expected == 0 else set())
    assert set(result.scalars()) == expected_ids
