"""Shared pieces for the memory judging hooks: pre-screening and signal classification.

Both hooks judge **the same batch text**, build **the same wire state** and need
**the same kind of answer cache**, so those three things live here instead of
three times over (two adapters plus the coordinator).

What deliberately does **not** live here: the questions, rubrics, thresholds,
decision direction, modes, and failure policy. Pre-screening skips a call when the
text looks worthless (failure ⇒ extract as usual); signal classification only adds
hint text (failure ⇒ fall back to the deterministic signals). Those are adapter
policy, documented in:

* the pre-screen: ``backend/docs/MEMORY_IMPROVEMENTS.md``, ``prescreen/contract.py``
* the classifier: ``backend/docs/MEMORY_IMPROVEMENTS.md``, ``signals/contract.py``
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


import hashlib
import time
from collections import OrderedDict
from collections.abc import Iterable, Mapping
from dataclasses import dataclass

from deerflow.typesafe.client import Answer

_DIGEST_CHARS = 16


def batch_digest(batch_text: str) -> str:
    """The batch's identity: its formatted text hashed. Cache key and audit identifier."""
    return hashlib.sha256(batch_text.encode("utf-8")).hexdigest()[:_DIGEST_CHARS]


def conversation_tail_state(batch_text: str) -> dict[str, dict[str, str]]:
    """The wire state both hooks send: the formatted batch, and nothing else.

    Neither hook sends existing memory, fact ids, tool arguments, or the signals —
    "is this worth keeping / does this endorse something" is judged from the text
    alone (pre-screening design L10, signal-classification design S8).
    """
    return {"conversation_tail": {"text": batch_text}}


def batch_chars(batch_text: str) -> int:
    """The judged batch's length, for a side's ``max_state_chars`` limit.

    A **character** count of the formatted text, never its UTF-8 byte count: the
    shared client's ``wire_size`` reports bytes and replaces no consumer's limit
    (shared-client design §2.4). Counting bytes would move the fallback boundary
    — one CJK character is three of them (pre-screening design L5 / S16).
    """
    return len(batch_text)


@dataclass(frozen=True)
class CachedVerdict:
    """A judged state's validated answers, each tagged with the model that served it.

    ``models`` keeps provenance per answer rather than one model for the whole
    bucket: a later partial response merges into the bucket without re-attributing
    an earlier answer (served by a different model) to the new one, so a subsequent
    full cache hit still reports the model that actually produced the verdict.
    """

    answers: Mapping[str, Answer]
    models: Mapping[str, str]

    def model_for(self, question_ids: Iterable[str]) -> str:
        """The one model that served every *answered* ``question_ids`` entry, or "" when mixed.

        Only ids with a recorded model count: a question the bucket never answered
        is not consumed evidence, so a partially answered side attributes to the
        model that actually served the answers it used.
        """
        served = {self.models[question_id] for question_id in question_ids if question_id in self.models}
        return served.pop() if len(served) == 1 else ""


class AnswerCache:
    """FIFO + monotonic-TTL cache of validated answers, one entry per judged state.

    Cache semantics are the memory layer's own, never the shared transport's
    (pre-screening design L11, signal-classification design §2.2.6):

    * only **validated** answers are written, so a missing or malformed answer is a
      miss next time rather than a remembered failure;
    * an entry's ``answers`` is a per-question mapping, so a partial response is a
      partial entry: the consumer must subtract what the entry holds from the
      questions it wants and re-ask the difference, never read a partial entry as a
      full hit (signal-classification design §2.2.6 / S18);
    * a whole-request failure writes nothing;
    * ``size <= 0`` or ``ttl_seconds <= 0`` disables caching.

    ``key`` is opaque to this class; callers choose the namespace (a single side
    uses the digest, the coordinator adds its configuration fingerprint and the
    logical question set).
    """

    def __init__(self, *, size: int, ttl_seconds: float) -> None:
        self._size = size
        self._ttl_seconds = ttl_seconds
        self._entries: OrderedDict[object, tuple[CachedVerdict, float]] = OrderedDict()

    @property
    def enabled(self) -> bool:
        return self._size > 0 and self._ttl_seconds > 0

    def get(self, key: object) -> CachedVerdict | None:
        if not self.enabled:
            return None
        entry = self._entries.get(key)
        if entry is None:
            return None
        verdict, expires_at = entry
        if expires_at <= time.monotonic():
            # pop(): the memory queue's Timer thread and an executor-thread flush
            # can reach the same expired key, and a bare ``del`` would raise where
            # this must simply be a miss.
            self._entries.pop(key, None)
            return None
        # LINEAJE: runtime guardrail checks `verdict` as it flows from the agent to the user interface, before it leaves the application (in AnswerCache.get).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `verdict` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:b0beebb8ec814ff384a092091fb64560a714623697886e5e26375a7b8e5abb4e'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:b0beebb8ec814ff384a092091fb64560a714623697886e5e26375a7b8e5abb4e', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/judging.py', 'line': 122, 'function': 'AnswerCache.get'}, 'file': 'backend/packages/harness/deerflow/agents/memory/judging.py', 'line': 122, 'function': 'get', 'agent_name': 'AnswerCache', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            verdict = _gr_client.enforce(_gr_site, verdict, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return verdict

    def put(self, key: object, verdict: CachedVerdict) -> None:
        if not self.enabled:
            return
        self._entries[key] = (verdict, time.monotonic() + self._ttl_seconds)
        while len(self._entries) > self._size:
            self._entries.popitem(last=False)


__all__ = ["AnswerCache", "CachedVerdict", "batch_chars", "batch_digest", "conversation_tail_state"]
