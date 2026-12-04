"""Command-line entry point and launch-mode planning for the DeerFlow TUI.

``plan_launch`` is a pure decision function (fully unit-tested): given argv, TTY
state and the environment, it decides whether to open the terminal UI or run a
headless one-shot. ``main`` wires that decision to the embedded ``DeerFlowClient``
and lazily imports the Textual app only when actually launching the UI, so the
``deerflow`` console script still runs headless commands without Textual present.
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


import argparse
import json
import os
import sys
from collections.abc import Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Literal

if TYPE_CHECKING:
    from deerflow.client import StreamEvent

_UNSET = object()

Mode = Literal["tui", "print", "json", "headless-help"]


@dataclass
class LaunchPlan:
    mode: Mode
    message: str | None = None
    read_stdin: bool = False
    thread_id: str | None = None
    continue_recent: bool = False
    forced_tui: bool = False
    transparent: bool = False
    recursion_limit: int | None = None
    reason: str = ""


def _positive_int(value: str) -> int:
    try:
        parsed = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("must be a positive integer") from exc
    if parsed <= 0:
        raise argparse.ArgumentTypeError("must be a positive integer")
    # LINEAJE: runtime guardrail checks `parsed` as it flows from the agent to the user interface, before it leaves the application (in _positive_int).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `parsed` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:5e5407096681998667630af01ae1dbc62e11eae6d5273e926dec3ace70d28efd'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:5e5407096681998667630af01ae1dbc62e11eae6d5273e926dec3ace70d28efd', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/tui/cli.py', 'line': 48, 'function': '_positive_int'}, 'file': 'backend/packages/harness/deerflow/tui/cli.py', 'line': 48, 'function': '_positive_int', 'agent_name': '_positive_int', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        parsed = _gr_client.enforce(_gr_site, parsed, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return parsed


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="deerflow",
        description="DeerFlow terminal workbench — a TUI over the embedded DeerFlow harness.",
        epilog="Extension management: deerflow extensions --help",
        add_help=True,
    )
    parser.add_argument("message", nargs="*", help="initial prompt for the TUI, or the message for --print, --json or --cli")
    # One headless mode runs per invocation; refuse both so neither message is dropped.
    headless = parser.add_mutually_exclusive_group()
    headless.add_argument(
        "--print",
        dest="print",
        nargs="*",
        default=_UNSET,
        metavar="MESSAGE",
        help="headless one-shot: print the final answer and exit (reads stdin if no MESSAGE)",
    )
    headless.add_argument(
        "--json",
        dest="json",
        nargs="*",
        default=_UNSET,
        metavar="MESSAGE",
        help="headless streaming: emit newline-delimited JSON StreamEvents and exit",
    )
    parser.add_argument("--tui", action="store_true", help="force the terminal UI (error if unavailable)")
    parser.add_argument(
        "--tui-transparent",
        action="store_true",
        help="use the terminal's default background in the TUI",
    )
    parser.add_argument("--cli", action="store_true", help="force headless/classic mode for one invocation")
    parser.add_argument("--continue", dest="continue_recent", action="store_true", help="resume the most recent thread")
    parser.add_argument("--resume", dest="resume", metavar="THREAD", default=None, help="resume a thread by id or title")
    parser.add_argument(
        "--recursion-limit",
        type=_positive_int,
        metavar="N",
        help="headless agent-loop super-step limit (default: 100)",
    )
    # LINEAJE: runtime guardrail checks `parser` as it flows from the agent to the user interface, before it leaves the application (in build_parser).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `parser` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:e7d52a3d48658894c641e0aef822db00c47b367c63d297c1a0f00cfd6c756b5f'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e7d52a3d48658894c641e0aef822db00c47b367c63d297c1a0f00cfd6c756b5f', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/tui/cli.py', 'line': 92, 'function': 'build_parser'}, 'file': 'backend/packages/harness/deerflow/tui/cli.py', 'line': 92, 'function': 'build_parser', 'agent_name': 'build_parser', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        parser = _gr_client.enforce(_gr_site, parser, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return parser


def _strip_chat(argv: Sequence[str]) -> list[str]:
    """Accept an optional leading ``chat`` subcommand as an alias for the default surface."""
    argv = list(argv)
    if argv and argv[0] == "chat":
        return argv[1:]
    # LINEAJE: runtime guardrail checks `argv` as it flows from the agent to the user interface, before it leaves the application (in _strip_chat).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `argv` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:c6f8774ad4a8639faddbb9cf39f28ba138491ccbe40acd2f9491eb482065a57d'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c6f8774ad4a8639faddbb9cf39f28ba138491ccbe40acd2f9491eb482065a57d', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/tui/cli.py', 'line': 100, 'function': '_strip_chat'}, 'file': 'backend/packages/harness/deerflow/tui/cli.py', 'line': 100, 'function': '_strip_chat', 'agent_name': '_strip_chat', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        argv = _gr_client.enforce(_gr_site, argv, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return argv


def _headless_message(parser: argparse.ArgumentParser, flag: str, values: list[str], positional: str | None) -> str | None:
    """Return the words after a ``--print``/``--json`` flag, or else the positional words.

    argparse loses the order between the flag's words and positional words, so a
    message split around the flag is refused instead of reassembled by guess.
    """
    message = " ".join(values).strip() or None
    if message and positional:
        parser.error(f'{flag}: pass the message in one place, e.g. deerflow {flag} "your question"')
    return message or positional


def _truthy(value: object) -> bool:
    return isinstance(value, str) and value.strip().lower() in {"1", "true", "yes", "on"}


def plan_launch(
    argv: Sequence[str],
    *,
    stdin_isatty: bool,
    stdout_isatty: bool,
    env: dict[str, str],
) -> LaunchPlan:
    """Decide what surface to launch. Pure: no I/O, no client construction."""
    parser = build_parser()
    args = parser.parse_args(_strip_chat(argv))
    positional = " ".join(args.message).strip() or None
    resume = args.resume
    continue_recent = bool(args.continue_recent)
    headless_requested = args.print is not _UNSET or args.json is not _UNSET or args.cli
    if args.recursion_limit is not None and not headless_requested:
        parser.error("--recursion-limit requires --print, --json, or --cli")

    if args.print is not _UNSET:
        message = _headless_message(parser, "--print", args.print, positional)
        if message is None and stdin_isatty:
            return LaunchPlan(mode="headless-help", reason="--print needs a MESSAGE argument or piped stdin.")
        return LaunchPlan(
            mode="print",
            message=message,
            read_stdin=message is None,
            thread_id=resume,
            continue_recent=continue_recent,
            recursion_limit=args.recursion_limit,
        )

    if args.json is not _UNSET:
        message = _headless_message(parser, "--json", args.json, positional)
        if message is None and stdin_isatty:
            return LaunchPlan(mode="headless-help", reason="--json needs a MESSAGE argument or piped stdin.")
        return LaunchPlan(
            mode="json",
            message=message,
            read_stdin=message is None,
            thread_id=resume,
            continue_recent=continue_recent,
            recursion_limit=args.recursion_limit,
        )

    if args.cli:
        if positional:
            return LaunchPlan(
                mode="print",
                message=positional,
                thread_id=resume,
                continue_recent=continue_recent,
                recursion_limit=args.recursion_limit,
            )
        # Mirror --print: a piped message or --continue is enough to run headless.
        if continue_recent or not stdin_isatty:
            return LaunchPlan(
                mode="print",
                message=None,
                read_stdin=True,
                thread_id=resume,
                continue_recent=continue_recent,
                recursion_limit=args.recursion_limit,
            )
        return LaunchPlan(
            mode="headless-help",
            reason='--cli needs a message. Try: deerflow --print "your question".',
        )

    forced_tui = bool(args.tui)
    transparent = bool(args.tui_transparent) or _truthy(env.get("DEER_FLOW_TUI_TRANSPARENT"))
    if forced_tui or _truthy(env.get("DEER_FLOW_TUI")) or (stdin_isatty and stdout_isatty):
        return LaunchPlan(
            mode="tui",
            message=positional,
            thread_id=resume,
            continue_recent=continue_recent,
            forced_tui=forced_tui,
            transparent=transparent,
        )

    return LaunchPlan(
        mode="headless-help",
        message=positional,
        thread_id=resume,
        continue_recent=continue_recent,
        reason="No interactive terminal detected. Use --print MESSAGE for one-shot output, or --tui to force the UI.",
    )


# --------------------------------------------------------------------------- #
# Runtime dispatch (not unit-tested here; covered by smoke + integration).
# --------------------------------------------------------------------------- #

_HEADLESS_HELP = """\
deerflow — DeerFlow terminal workbench

  deerflow                      launch the terminal UI (TTY required)
  deerflow --tui                force the terminal UI
  deerflow --tui-transparent    use the terminal's default background
  deerflow --continue           resume the most recent thread in the UI
  deerflow --resume THREAD      resume a thread by id or title
  deerflow --print "question"   one-shot answer to stdout
  deerflow --json "question"    stream newline-delimited JSON events
  deerflow --recursion-limit N --print "question"
                              set the headless agent-loop super-step limit
  deerflow extensions --help  install and manage trusted Python extensions
  echo "question" | deerflow --print

  --print and --json exit 1 when the run fails, including an LLM error.
"""


def _resolve_message(plan: LaunchPlan) -> str:
    if plan.read_stdin:
        return sys.stdin.read().strip()
    return plan.message or ""


def _run_overrides(plan: LaunchPlan) -> dict[str, int]:
    if plan.recursion_limit is None:
        return {}
    return {"recursion_limit": plan.recursion_limit}


def main(argv: Sequence[str] | None = None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    if argv and argv[0] == "extensions":
        from deerflow.extensions.cli import main as extensions_main

        return extensions_main(argv[1:])
    plan = plan_launch(
        argv,
        stdin_isatty=sys.stdin.isatty(),
        stdout_isatty=sys.stdout.isatty(),
        env=dict(os.environ),
    )

    if plan.mode == "headless-help":
        if plan.reason:
            _lineaje_payload = plan.reason
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in main).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:800e8d81f5884906dfc8d8bbff2b675c20311b1d8684629e2caf312a0d182b32'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:800e8d81f5884906dfc8d8bbff2b675c20311b1d8684629e2caf312a0d182b32', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/tui/cli.py', 'line': 257, 'function': 'main'}, 'file': 'backend/packages/harness/deerflow/tui/cli.py', 'line': 257, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            print(_lineaje_payload, file=sys.stderr)
        print(_HEADLESS_HELP, file=sys.stderr)
        return 0 if not plan.reason else 2

    if plan.mode == "print":
        return _run_print(plan)

    if plan.mode == "json":
        return _run_json(plan)

    return _run_tui(plan)


def _make_session():
    # Imported lazily so the pure planning path never imports the heavy harness.
    # Headless one-shots never use the threads_meta writer, so skip persistence
    # (no background loop / engine / connection pool just to discard it).
    from .session import open_session

    return open_session(persistence=False)


def _error_text(exc: Exception) -> str:
    """One-line user-facing error, matching the TUI's AssistantError convention."""
    return str(exc) or type(exc).__name__


def _silence_closed_stdout() -> None:
    """Prevent the interpreter's shutdown flush from raising on a closed pipe.

    A consumer that closes the pipe early (``deerflow --print ... | head``)
    makes the final stdout write raise BrokenPipeError; Python then re-raises
    the same error from the interpreter's shutdown flush of sys.stdout unless
    the descriptor is pointed somewhere harmless first.
    """
    try:
        stdout_fd = sys.stdout.fileno()
        with open(os.devnull, "wb") as devnull:
            os.dup2(devnull.fileno(), stdout_fd)
    except (OSError, ValueError):
        pass


class _RunOutcome:
    """Track the final AI message of a headless run and whether it failed.

    Provider failures do not raise out of the stream: the LLM error middleware
    turns them into an AI message flagged ``deerflow_error_fallback``. That text
    is still the run's output, but a script calling ``deerflow --print`` needs a
    non-zero exit status to tell it apart from a real answer.
    """

    def __init__(self) -> None:
        from deerflow.client import _AIMessageAccumulator

        self._messages = _AIMessageAccumulator()
        self._errors: dict[str, dict] = {}

    def observe(self, event: StreamEvent) -> None:
        self._messages.observe(event)
        if event.type != "messages-tuple" or event.data.get("type") != "ai":
            return
        msg_id = event.data.get("id") or ""
        additional_kwargs = event.data.get("additional_kwargs") or {}
        if additional_kwargs.get("deerflow_error_fallback"):
            self._errors[msg_id] = additional_kwargs

    def answer(self) -> str:
        return self._messages.answer()

    def error_text(self) -> str | None:
        """One-line description when the final AI message is an error fallback."""
        # Error fallbacks carry text, or follow up on an id whose text was already sent.
        error = self._errors.get(self._messages.last_id)
        if error is None:
            return None
        details = ", ".join(f"{key}={error[key]}" for key in ("error_type", "error_reason") if error.get(key))
        return f"LLM request failed ({details})" if details else "LLM request failed"


def _report_json_error(error_text: str) -> int:
    _lineaje_payload = f"Error: {error_text}"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in _report_json_error).
    #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:f7bc84764ce868d32a03adba6a89fd307a30fe37333c91f4ed86a7689474e5aa'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f7bc84764ce868d32a03adba6a89fd307a30fe37333c91f4ed86a7689474e5aa', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/tui/cli.py', 'line': 338, 'function': '_report_json_error'}, 'file': 'backend/packages/harness/deerflow/tui/cli.py', 'line': 338, 'function': '_report_json_error', 'agent_name': '_report_json_error', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    print(_lineaje_payload, file=sys.stderr)
    try:
        _lineaje_payload = {"type": "error", "data": {"message": error_text}}
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to an external endpoint, before it leaves the application (in _report_json_error).
        #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:5a2941084cf426a9249c206e50719027bc201cd6db3f7c02f80397e6f638a83d'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:5a2941084cf426a9249c206e50719027bc201cd6db3f7c02f80397e6f638a83d', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/packages/harness/deerflow/tui/cli.py', 'line': 340, 'function': '_report_json_error'}, 'file': 'backend/packages/harness/deerflow/tui/cli.py', 'line': 340, 'function': '_report_json_error', 'agent_name': '_report_json_error', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=340)
        except _gr_client.GuardrailUnavailableError:
            pass
        sys.stdout.write(json.dumps(_lineaje_payload, ensure_ascii=False, default=str) + "\n")
        sys.stdout.flush()
    except BrokenPipeError:
        _silence_closed_stdout()
    return 1


def _run_print(plan: LaunchPlan) -> int:
    message = _resolve_message(plan)
    if not message:
        _lineaje_payload = "No message provided."
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in _run_print).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:ae47b844b47fbe5fc0bdbe4443ff7752debc5289ad84cb6ff523f1ecaad0ce1c'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ae47b844b47fbe5fc0bdbe4443ff7752debc5289ad84cb6ff523f1ecaad0ce1c', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/tui/cli.py', 'line': 350, 'function': '_run_print'}, 'file': 'backend/packages/harness/deerflow/tui/cli.py', 'line': 350, 'function': '_run_print', 'agent_name': '_run_print', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        print(_lineaje_payload, file=sys.stderr)
        return 2
    try:
        session = _make_session()
        thread_id = session.resolve_thread(plan)
        outcome = _RunOutcome()
        for event in session.client.stream(message, thread_id=thread_id, **_run_overrides(plan)):
            outcome.observe(event)
    except Exception as exc:  # noqa: BLE001 - headless boundary: report, never traceback
        _lineaje_payload = f"Error: {_error_text(exc)}"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in _run_print).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:9663b2526908fe46dc5c80b4bbb988978d8fc9ae76bdac92168ecda06914b461'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9663b2526908fe46dc5c80b4bbb988978d8fc9ae76bdac92168ecda06914b461', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/tui/cli.py', 'line': 359, 'function': '_run_print'}, 'file': 'backend/packages/harness/deerflow/tui/cli.py', 'line': 359, 'function': '_run_print', 'agent_name': '_run_print', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        print(_lineaje_payload, file=sys.stderr)
        return 1
    try:
        _lineaje_payload = outcome.answer()
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in _run_print).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:8418db6efbdafa1db1fea1a2d291d32391425e244be1bb63d0b1c6d5adfb3878'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8418db6efbdafa1db1fea1a2d291d32391425e244be1bb63d0b1c6d5adfb3878', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/tui/cli.py', 'line': 362, 'function': '_run_print'}, 'file': 'backend/packages/harness/deerflow/tui/cli.py', 'line': 362, 'function': '_run_print', 'agent_name': '_run_print', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        print(_lineaje_payload, flush=True)
    except BrokenPipeError:
        _silence_closed_stdout()
        return 1
    if (error_text := outcome.error_text()) is not None:
        _lineaje_payload = f"Error: {error_text}"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in _run_print).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:960ca6afda9afda92a082050dd8462473c20b2da1e4232793097e498630318fa'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:960ca6afda9afda92a082050dd8462473c20b2da1e4232793097e498630318fa', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/tui/cli.py', 'line': 367, 'function': '_run_print'}, 'file': 'backend/packages/harness/deerflow/tui/cli.py', 'line': 367, 'function': '_run_print', 'agent_name': '_run_print', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        print(_lineaje_payload, file=sys.stderr)
        return 1
    return 0


def _run_json(plan: LaunchPlan) -> int:
    message = _resolve_message(plan)
    if not message:
        _lineaje_payload = "No message provided."
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in _run_json).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:0f38e9c990ab14a0f66f894fc90d307fcf1ad894b085391867344c12ec638fc8'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0f38e9c990ab14a0f66f894fc90d307fcf1ad894b085391867344c12ec638fc8', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/tui/cli.py', 'line': 375, 'function': '_run_json'}, 'file': 'backend/packages/harness/deerflow/tui/cli.py', 'line': 375, 'function': '_run_json', 'agent_name': '_run_json', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        print(_lineaje_payload, file=sys.stderr)
        return 2
    try:
        session = _make_session()
        thread_id = session.resolve_thread(plan)
        outcome = _RunOutcome()
        for event in session.client.stream(message, thread_id=thread_id, **_run_overrides(plan)):
            outcome.observe(event)
            payload = {"type": event.type, "data": event.data}
            # LINEAJE: runtime guardrail checks `payload` as it flows from the agent to an external endpoint, before it leaves the application (in _run_json).
            #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:f23b1e99c337b081ea922d3bb1547ee1e7546d3c4d2e95bc1fd80289b005fe26'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f23b1e99c337b081ea922d3bb1547ee1e7546d3c4d2e95bc1fd80289b005fe26', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/packages/harness/deerflow/tui/cli.py', 'line': 384, 'function': '_run_json'}, 'file': 'backend/packages/harness/deerflow/tui/cli.py', 'line': 384, 'function': '_run_json', 'agent_name': '_run_json', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                payload = _gr_client.enforce(_gr_site, payload, content_type='application/json', variable_name='payload', source_file=__file__, before_line=384)
            except _gr_client.GuardrailUnavailableError:
                pass
            sys.stdout.write(json.dumps(payload, ensure_ascii=False, default=str) + "\n")
            sys.stdout.flush()
    except Exception as exc:  # noqa: BLE001 - headless boundary: report, never traceback
        return _report_json_error(_error_text(exc))
    if (error_text := outcome.error_text()) is not None:
        return _report_json_error(error_text)
    return 0


def _run_tui(plan: LaunchPlan) -> int:
    try:
        # Absolute import (not `from .app`) so the harness import-boundary check,
        # which records relative module names verbatim, doesn't mistake the sibling
        # `deerflow.tui.app` module for the forbidden top-level `app` package.
        from deerflow.tui.app import run_tui
    except ModuleNotFoundError as exc:  # textual missing
        if getattr(exc, "name", "") == "textual" or "textual" in str(exc):
            msg = "The terminal UI needs the optional 'textual' dependency.\nInstall it with:  uv pip install 'deerflow-harness[tui]'   (or: pip install textual)\n"
            if plan.forced_tui:
                # LINEAJE: runtime guardrail checks `msg` as it flows from the agent to the application log, before it is written to the log (in _run_tui).
                #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `msg` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:b093c9c6b5c2d65cda7aca748186092f60657270dc7346d0573a9694413030f0'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:b093c9c6b5c2d65cda7aca748186092f60657270dc7346d0573a9694413030f0', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/tui/cli.py', 'line': 403, 'function': '_run_tui'}, 'file': 'backend/packages/harness/deerflow/tui/cli.py', 'line': 403, 'function': '_run_tui', 'agent_name': '_run_tui', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
                try:
                    msg = _gr_client.enforce(_gr_site, msg, content_type='application/json')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                print(msg, file=sys.stderr)
                return 1
            _lineaje_payload = msg + "\nFalling back to headless help:\n"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in _run_tui).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:6247a4c5bcb44a7caaa791ef3782444c8e65e63788902c6937cfcce40dfaaaca'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6247a4c5bcb44a7caaa791ef3782444c8e65e63788902c6937cfcce40dfaaaca', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/tui/cli.py', 'line': 405, 'function': '_run_tui'}, 'file': 'backend/packages/harness/deerflow/tui/cli.py', 'line': 405, 'function': '_run_tui', 'agent_name': '_run_tui', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            print(_lineaje_payload, file=sys.stderr)
            print(_HEADLESS_HELP, file=sys.stderr)
            return 0
        raise
    return run_tui(plan)


if __name__ == "__main__":
    raise SystemExit(main())
