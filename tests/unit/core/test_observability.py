import json
import logging
import sys




def test_new_run_id_uses_component_and_epoch_ms() -> None:
    from src.core.observability import new_run_id

    assert new_run_id("daemon", now_ns=1_789_000_000_123_456_789) == "daemon-1789000000123"


def test_key_value_formatter_renders_single_line_with_context() -> None:
    import logging

    from src.core.observability import KeyValueFormatter

    record = logging.LogRecord("x", logging.WARNING, __file__, 1, "[DATA] stage=prune part=%s", ("p",), None)
    record.created = 1789000000.5

    line = KeyValueFormatter(component="daemon", run_id="daemon-1").format(record)

    assert line == "2026-09-10T09:26:40.500+09:00 level=WARNING comp=daemon run=daemon-1 [DATA] stage=prune part=p"


def test_key_value_formatter_escapes_traceback_into_one_line() -> None:
    import logging
    import sys

    from src.core.observability import KeyValueFormatter

    try:
        raise ValueError("boom")
    except ValueError:
        exc_info = sys.exc_info()
    record = logging.LogRecord("x", logging.ERROR, __file__, 1, "[DAEMON] stage=eod_maintenance error=%s", ("boom",), exc_info)

    line = KeyValueFormatter(component="daemon", run_id="r").format(record)

    assert "\n" not in line
    assert ' exc="Traceback' in line
    assert "ValueError: boom" in line


def test_jsonl_event_formatter_parses_key_value_fields() -> None:
    import json
    import os
    import logging

    from src.core.observability import JsonlEventFormatter

    record = logging.LogRecord("src.storage.retention", logging.CRITICAL, __file__, 1, "[DATA] stage=prune status=FAIL part=%s", ("p1",), None)
    record.created = 1789000000.5

    payload = json.loads(JsonlEventFormatter(component="normalize-worker", run_id="daemon-9").format(record))

    assert payload == {
        "ts": "2026-09-10T09:26:40.500+09:00",
        "level": "CRITICAL",
        "component": "normalize-worker",
        "run_id": "daemon-9",
        "pid": os.getpid(),
        "logger": "src.storage.retention",
        "msg": "[DATA]",
        "fields": {"stage": "prune", "status": "FAIL", "part": "p1"},
    }


def test_jsonl_has_pid_and_no_ctx_by_default() -> None:
    import json
    import logging
    import os

    from src.core.observability import JsonlEventFormatter

    record = logging.LogRecord("x", logging.WARNING, __file__, 1, "m", (), None)

    payload = json.loads(JsonlEventFormatter(component="c", run_id="r").format(record))

    assert payload["pid"] == os.getpid()
    assert "ctx" not in payload


def test_jsonl_ctx_present_after_set_and_msg_is_tag_only() -> None:
    import json
    import logging

    from src.core.observability import JsonlEventFormatter, set_process_identity

    set_process_identity(vendor="kis", venue="nxt", shard="kis-nxt_after-1", slot="2", key_id="abcdef012345")
    record = logging.LogRecord("x", logging.WARNING, __file__, 1, "[SYS] stage=x", (), None)

    payload = json.loads(JsonlEventFormatter(component="c", run_id="r").format(record))

    assert payload["ctx"] == {
        "vendor": "kis",
        "venue": "nxt",
        "shard": "kis-nxt_after-1",
        "slot": "2",
        "key_id": "abcdef012345",
    }
    assert payload["msg"] == "[SYS]"


def test_identity_tags_only_dedup_keys() -> None:
    from src.core.observability import clear_process_identity, process_identity_tags, set_process_identity

    assert process_identity_tags() == ""
    set_process_identity(vendor="kis", venue="nxt", shard="kis-nxt_after-1", slot="2", key_id="abcdef012345")

    tags = process_identity_tags()

    assert tags == " venue=nxt shard=kis-nxt_after-1 slot=2"
    assert "vendor" not in tags
    assert "abcdef012345" not in tags
    clear_process_identity()


def test_identity_rejects_bad_values_and_keeps_previous() -> None:
    import pytest

    from src.core.observability import process_identity, set_process_identity

    set_process_identity(vendor="ls", venue="krx", shard="ls-regular-0")

    for bad in ("bad slot", "a=b", "x" * 25):
        with pytest.raises(ValueError, match="must match"):
            set_process_identity(vendor="ls", venue="krx", shard=bad)
    assert process_identity() == {"vendor": "ls", "venue": "krx", "shard": "ls-regular-0"}


def test_identity_cleared() -> None:
    from src.core.observability import clear_process_identity, process_identity, set_process_identity

    set_process_identity(vendor="ls", venue="krx", shard="ls-regular-0")
    clear_process_identity()

    assert process_identity() == {}


def test_event_file_filter_passes_warning_and_marked_events_only() -> None:
    import logging

    from src.core.observability import EVENT, EventFileFilter

    def rec(level: int) -> logging.LogRecord:
        return logging.LogRecord("x", level, __file__, 1, "m", (), None)

    marked = rec(logging.INFO)
    for key, value in EVENT.items():
        setattr(marked, key, value)
    flt = EventFileFilter()

    assert flt.filter(rec(logging.WARNING)) is True
    assert flt.filter(marked) is True
    assert flt.filter(rec(logging.INFO)) is False
    assert flt.filter(rec(logging.DEBUG)) is False


def test_configure_logging_writes_stream_and_persistent_event_file(tmp_path, monkeypatch) -> None:
    import io
    import json
    import logging
    from logging.handlers import RotatingFileHandler

    from src.core.config import AlertSettings
    from src.core.observability import EVENT, configure_logging, shutdown_logging

    monkeypatch.setenv("KRX_ALPHA_RUN_ID", "run-fixed")
    stream = io.StringIO()
    log_dir = tmp_path / "logs"

    run_id = configure_logging("daemon", log_dir=log_dir, stream=stream, alert_settings=AlertSettings(alert_gmail_user="", alert_gmail_app_password="", alert_gmail_to=""))
    log = logging.getLogger("src.orchestration.daemon")
    log.info("[DAEMON] stage=start status=ONLINE", extra=EVENT)
    log.info("[DAEMON] plain info")
    log.warning("[DATA] stage=prune status=FAIL part=p")
    file_handlers = [h for h in logging.getLogger().handlers if isinstance(h, RotatingFileHandler)]
    shutdown_logging()

    events = [json.loads(line) for line in (log_dir / "events-daemon.jsonl").read_text(encoding="utf-8").splitlines()]
    assert run_id == "run-fixed"
    assert [e["msg"] for e in events] == ["[DAEMON]", "[DATA]"]
    assert [e["fields"]["stage"] for e in events] == ["start", "prune"]
    assert all(e["run_id"] == "run-fixed" for e in events)
    assert len(file_handlers) == 1
    assert file_handlers[0].maxBytes == 5 * 2**20
    assert file_handlers[0].backupCount == 5
    text = stream.getvalue()
    assert "comp=daemon run=run-fixed [DAEMON] plain info" in text
    assert "stage=alert status=DISABLED" in text
    assert not any(isinstance(h, RotatingFileHandler) for h in logging.getLogger().handlers)


def test_configure_logging_is_idempotent_and_keeps_foreign_handlers(monkeypatch) -> None:
    import io
    import logging

    from src.core.config import AlertSettings
    from src.core.observability import configure_logging, shutdown_logging

    monkeypatch.setenv("KRX_ALPHA_RUN_ID", "r")
    foreign = logging.NullHandler()
    root = logging.getLogger()
    root.addHandler(foreign)
    disabled = AlertSettings(alert_gmail_user="", alert_gmail_app_password="", alert_gmail_to="")
    try:
        configure_logging("daemon", stream=io.StringIO(), alert_settings=disabled)
        configure_logging("daemon", stream=io.StringIO(), alert_settings=disabled)
        managed = [h for h in root.handlers if getattr(h, "_krx_alpha_managed", False)]
        assert len(managed) == 1
        assert foreign in root.handlers
    finally:
        shutdown_logging()
        root.removeHandler(foreign)
    assert [h for h in root.handlers if getattr(h, "_krx_alpha_managed", False)] == []


def test_configure_logging_exports_generated_run_id(monkeypatch) -> None:
    import io

    from src.core.config import AlertSettings, ObservabilitySettings
    from src.core.observability import configure_logging, shutdown_logging

    monkeypatch.delenv("KRX_ALPHA_RUN_ID", raising=False)
    try:
        run_id = configure_logging("daemon", stream=io.StringIO(), alert_settings=AlertSettings(alert_gmail_user="", alert_gmail_app_password="", alert_gmail_to=""))
    finally:
        shutdown_logging()

    assert run_id.startswith("daemon-")
    assert run_id.split("-")[1].isdigit()
    assert ObservabilitySettings().run_id == run_id


def test_configure_logging_mails_only_marked_pages_via_background_queue(monkeypatch) -> None:
    import io
    import logging
    from logging.handlers import QueueHandler

    from src.core.config import AlertSettings
    from src.core.observability import PageKind, configure_logging, page, shutdown_logging

    monkeypatch.setenv("KRX_ALPHA_RUN_ID", "r")
    sent: list[tuple[str, str]] = []
    stream = io.StringIO()
    configure_logging(
        "daemon",
        stream=stream,
        alert_settings=AlertSettings(alert_gmail_user="u@x", alert_gmail_app_password="pw", alert_gmail_to="t@x"),
        alert_sender=lambda subject, body: sent.append((subject, body)),
    )
    queue_handlers = [h for h in logging.getLogger().handlers if isinstance(h, QueueHandler)]
    log = logging.getLogger("src.orchestration.daemon")
    log.error("[DAEMON] stage=eod_maintenance error=x")
    log.critical("[DAEMON] stage=eod_maintenance status=FAIL reason=maintenance_error error=x")
    log.critical("[DAEMON] stage=streamer status=FAIL reason=circuit_open", extra=page(PageKind.REGULAR_FEED_DOWN))
    shutdown_logging()

    assert len(queue_handlers) == 1
    assert len(sent) == 1
    assert sent[0][0] == "[긴급][krx] 정규장 시세 수집 프로세스 중단"
    assert "circuit_open" not in sent[0][1]
    assert len(sent[0][1].splitlines()) == 3
    assert "stage=alert status=ENABLED" in stream.getvalue()


def test_configure_logging_shared_ledger_bounds_repeats(tmp_path, monkeypatch) -> None:
    import io
    import json
    import logging

    from src.core.config import AlertSettings
    from src.core.observability import PageKind, configure_logging, page, shutdown_logging

    monkeypatch.setenv("KRX_ALPHA_RUN_ID", "r-ledger")
    sent: list[tuple[str, str]] = []
    ledger_path = tmp_path / "alert_ledger.json"
    configure_logging(
        "daemon",
        stream=io.StringIO(),
        alert_settings=AlertSettings(alert_gmail_user="u@x", alert_gmail_app_password="pw", alert_gmail_to="t@x"),
        alert_sender=lambda subject, body, **kw: sent.append((subject, body)),
        alert_ledger_path=ledger_path,
    )
    try:
        log = logging.getLogger("src.orchestration.daemon")
        log.critical("[DATA] stage=quality tr_id=H0STCNT0 vendor=kis rows=1", extra=page(PageKind.DISK_LOW))
        log.critical("[DATA] stage=quality tr_id=H0STCNT0 vendor=kis rows=999", extra=page(PageKind.DISK_LOW))
    finally:
        shutdown_logging()
    assert ledger_path.exists()
    data = json.loads(ledger_path.read_text(encoding="utf-8"))
    assert data["sent_today"] == 1
    assert len(sent) == 1


def test_configure_logging_without_ledger_path_creates_no_file(tmp_path, monkeypatch) -> None:
    import io
    import logging

    from src.core.config import AlertSettings
    from src.core.observability import PageKind, configure_logging, page, shutdown_logging

    monkeypatch.setenv("KRX_ALPHA_RUN_ID", "r-noledeger")
    monkeypatch.chdir(tmp_path)
    sent: list[str] = []
    configure_logging(
        "daemon",
        stream=io.StringIO(),
        alert_settings=AlertSettings(alert_gmail_user="u@x", alert_gmail_app_password="pw", alert_gmail_to="t@x"),
        alert_sender=lambda subject, body: sent.append(subject),
    )
    try:
        logging.getLogger(__name__).critical("[DATA] stage=quality rows=1", extra=page(PageKind.DISK_LOW))
        logging.getLogger(__name__).critical("[DATA] stage=quality rows=999", extra=page(PageKind.DISK_LOW))
    finally:
        shutdown_logging()
    assert len(sent) == 1
    assert list(tmp_path.rglob("alert_ledger.json*")) == []


def test_process_exit_drains_email_queue_and_commits_shared_budget(tmp_path) -> None:
    import json
    import subprocess
    import sys

    ledger_path = tmp_path / "alert_ledger.json"
    code = """
import io, logging, pathlib, sys, time
from src.core.config import AlertSettings
from src.core.observability import PageKind, configure_logging, page
configure_logging(
    "child", stream=io.StringIO(), alert_ledger_path=pathlib.Path(sys.argv[1]),
    alert_settings=AlertSettings(alert_gmail_user="u@x", alert_gmail_app_password="pw", alert_gmail_to="t@x"),
    alert_sender=lambda subject, body: time.sleep(0.1),
)
logging.getLogger("child").critical("[DATA] stage=quality rows=1", extra=page(PageKind.DISK_LOW))
logging.getLogger("child").critical("[DATA] stage=quality rows=999", extra=page(PageKind.DISK_LOW))
"""
    result = subprocess.run(  # noqa: S603 - trusted child program and isolated ledger
        [sys.executable, "-c", code, str(ledger_path)], check=False, capture_output=True, text=True, timeout=15,
    )
    assert result.returncode == 0, result.stderr
    data = json.loads(ledger_path.read_text(encoding="utf-8"))
    assert data["sent_today"] == 1
    assert data["keys"]["[DATA] stage=quality rows=#"]["confirmed_count"] == 1
    assert data["reservations"] == {}


def test_email_alert_handler_applies_cooldown_and_daily_cap() -> None:
    import datetime as dt
    import logging

    from src.core.observability import EmailAlertHandler

    sent: list[str] = []
    now = {"t": 0.0, "day": dt.date(2026, 9, 14)}
    handler = EmailAlertHandler(
        component="daemon", run_id="r", sender=lambda s, b: sent.append(s),
        cooldown_s=1800.0, daily_cap=2, per_key_daily_cap=3, first_occurrence_reserve=0,
        clock=lambda: now["t"], today=lambda: now["day"],
    )

    def rec(msg: str) -> logging.LogRecord:
        from src.core.observability import PageKind, page

        record = logging.LogRecord("x", logging.CRITICAL, __file__, 1, msg, (), None)
        record.__dict__.update(page(PageKind.DISK_LOW))
        return record

    handler.handle(rec("A failure"))
    now["t"] = 10.0
    handler.handle(rec("A failure"))
    assert len(sent) == 1
    now["t"] = 1811.0
    handler.handle(rec("A failure"))
    assert len(sent) == 2
    handler.handle(rec("B failure"))
    assert len(sent) == 2
    now["day"] = dt.date(2026, 9, 15)
    handler.handle(rec("B failure"))
    assert len(sent) == 3


def test_email_alert_handler_logs_warning_and_does_not_raise_on_send_failure(caplog) -> None:
    import logging
    import smtplib

    from src.core.observability import EmailAlertHandler

    calls: list[str] = []

    def failing(subject: str, body: str) -> None:
        calls.append(subject)
        raise smtplib.SMTPAuthenticationError(535, b"bad credentials")

    handler = EmailAlertHandler(
        component="daemon", run_id="r", sender=failing, clock=lambda: 0.0, sleep=lambda s: None
    )
    from src.core.observability import PageKind, page

    record = logging.LogRecord("x", logging.CRITICAL, __file__, 1, "[DAEMON] down", (), None)
    record.__dict__.update(page(PageKind.DAEMON_CRASH_LOOP))

    with caplog.at_level(logging.WARNING):
        handler.handle(record)
        handler.handle(record)

    assert len(calls) == 6
    assert "stage=alert status=FAIL reason=SMTPAuthenticationError" in caplog.text


def test_gmail_sender_sends_via_smtp_ssl(monkeypatch) -> None:
    import smtplib

    from src.core.config import AlertSettings
    from src.core.observability import gmail_sender

    seen: dict[str, object] = {}

    class FakeSmtp:
        def __init__(self, host: str, port: int, timeout: float) -> None:
            seen["conn"] = (host, port, timeout)

        def __enter__(self) -> "FakeSmtp":
            return self

        def __exit__(self, *exc: object) -> None:
            return None

        def login(self, user: str, password: str) -> None:
            seen["login"] = (user, password)

        def send_message(self, msg: object) -> None:
            seen["msg"] = msg

    monkeypatch.setattr(smtplib, "SMTP_SSL", FakeSmtp)
    send = gmail_sender(AlertSettings(alert_gmail_user="u@x", alert_gmail_app_password="pw", alert_gmail_to="t@x"))

    send("subject-1", "body-1")

    msg = seen["msg"]
    assert seen["conn"] == ("smtp.gmail.com", 465, 10)
    assert seen["login"] == ("u@x", "pw")
    assert msg["Subject"] == "subject-1"
    assert msg["From"] == "u@x"
    assert msg["To"] == "t@x"
    assert msg.get_content().strip() == "body-1"


def test_gmail_sender_sends_plain_text_only(monkeypatch) -> None:
    import smtplib

    from src.core.config import AlertSettings
    from src.core.observability import gmail_sender

    seen: dict[str, object] = {}

    class FakeSmtp:
        def __init__(self, host: str, port: int, timeout: float) -> None:
            pass

        def __enter__(self) -> "FakeSmtp":
            return self

        def __exit__(self, *exc: object) -> None:
            return None

        def login(self, user: str, password: str) -> None:
            pass

        def send_message(self, msg: object) -> None:
            seen["msg"] = msg

    monkeypatch.setattr(smtplib, "SMTP_SSL", FakeSmtp)
    send = gmail_sender(AlertSettings(alert_gmail_user="u@x", alert_gmail_app_password="pw", alert_gmail_to="t@x"))
    send("subj", "plain-body")

    msg = seen["msg"]
    assert msg.is_multipart() is False
    assert msg.get_content().strip() == "plain-body"


def test_once_per_day_first_true_then_false() -> None:
    import datetime as dt

    from src.core.observability import once_per_day, reset_once_per_day

    reset_once_per_day()
    day = dt.date(2026, 11, 9)
    assert once_per_day("k", day) is True
    assert once_per_day("k", day) is False
    assert once_per_day("k", day) is False
    assert once_per_day("other", day) is True
    assert once_per_day("k", day + dt.timedelta(days=1)) is True
    reset_once_per_day()


def test_once_per_day_bounded() -> None:
    import datetime as dt

    from src.core import observability
    from src.core.observability import once_per_day, reset_once_per_day

    reset_once_per_day()
    day = dt.date(2026, 11, 9)
    assert once_per_day("key-0", day) is True
    for index in range(1, 300):
        assert once_per_day(f"key-{index}", day) is True
        assert len(observability._ONCE_SEEN) <= 256
    assert once_per_day("key-0", day) is True
    reset_once_per_day()


def _jsonl(msg: str, *, level: int = logging.INFO, exc_info=None, name: str = "x") -> dict:
    from src.core.observability import JsonlEventFormatter

    record = logging.LogRecord(name, level, __file__, 1, msg, (), exc_info)
    return json.loads(JsonlEventFormatter(component="c", run_id="r").format(record))


def test_quoted_value_round_trip() -> None:
    from src.core.observability import quote_value

    original = "krx request failed: Read timed out. (read timeout=15)"

    payload = _jsonl(f"[DAEMON] stage=x reason={quote_value(original)}")

    assert payload["fields"]["reason"] == original
    assert "timeout" not in payload["fields"]
    assert payload["msg"] == "[DAEMON]"


def test_unquoted_free_text_kept_as_residual() -> None:
    payload = _jsonl("[DATA] stage=x reason=krx request failed")

    assert payload["fields"] == {"stage": "x", "reason": "krx"}
    assert payload["msg"] == "[DATA] request failed"


def test_duplicate_key_last_wins_earlier_in_residual() -> None:
    payload = _jsonl("[DATA] a=1 b=2 a=3")

    assert payload["fields"]["a"] == "3"
    assert payload["msg"] == "[DATA] a=1"


def test_midtoken_key_not_a_field() -> None:
    payload = _jsonl("[DATA] stage=x err=Pool(host='h', port=1)")

    assert "host" not in payload["fields"]
    assert payload["fields"]["port"] == "1)"


def test_multiline_message_kept_verbatim() -> None:
    message = "[DATA] stage=x\nTraceback line a=1"

    payload = _jsonl(message)

    assert payload["msg"] == message
    assert payload["fields"] == {"stage": "x", "a": "1"}


def test_first_traceback_full_then_ref() -> None:
    from src.core.observability import JsonlEventFormatter

    def raiser(tag: str) -> None:
        raise ValueError(tag)

    def capture(fn) -> tuple[logging.LogRecord, ...]:
        try:
            fn()
        except Exception:
            return (logging.LogRecord("x", logging.ERROR, __file__, 1, "[DATA] stage=q", (), sys.exc_info()),)
        raise AssertionError("unreachable")

    fmt = JsonlEventFormatter(component="c", run_id="r")
    def boom() -> None:
        raiser("a")

    first = capture(boom)[0]
    second = capture(boom)[0]
    third = capture(lambda: [][0])[0]
    p1, p2, p3 = (json.loads(fmt.format(r)) for r in (first, second, third))

    assert p1["err"]["type"] == "ValueError"
    assert p1["err"]["msg"] == "a"
    assert p1["err"]["site"].startswith("test_observability.py:")
    assert len(p1["err"]["trace_hash"]) == 12
    assert "Traceback" in p1["exc"]
    assert p2["err"]["trace_hash"] == p1["err"]["trace_hash"]
    assert p2["trace_ref"] == p1["err"]["trace_hash"]
    assert "exc" not in p2
    assert "IndexError" in p3["err"]["type"]
    assert "Traceback" in p3["exc"]


def test_trace_seen_is_bounded(monkeypatch) -> None:
    from src.core import log_format
    from src.core.observability import JsonlEventFormatter

    monkeypatch.setattr(log_format, "TRACE_SEEN_MAX", 2)
    fmt = JsonlEventFormatter(component="c", run_id="r")

    def make(index: int) -> logging.LogRecord:
        errors: dict[int, Exception] = {0: KeyError("0"), 1: TypeError("1"), 2: OSError("2")}
        try:
            raise errors[index]
        except Exception:
            return logging.LogRecord("x", logging.ERROR, __file__, 1, "m", (), sys.exc_info())

    results = [json.loads(fmt.format(make(i))) for i in (0, 1, 2, 0)]

    assert ["exc" in result for result in results] == [True, True, True, True]


def test_cause_chain_and_message_cap() -> None:
    class A(Exception):  # noqa: N818 - class name is the asserted cause label
        pass

    class B(Exception):  # noqa: N818 - class name is the asserted cause label
        pass

    try:
        try:
            raise A("a")
        except A as a:
            raise B("x" * 500) from a
    except B:
        exc_info = sys.exc_info()
    payload = _jsonl("[DATA] stage=q", level=logging.ERROR, exc_info=exc_info)

    assert len(payload["err"]["msg"]) == 300
    assert payload["err"]["cause"] == ["A: a"]


def test_exception_without_traceback() -> None:
    class E(Exception):  # noqa: N818 - class name is the asserted exception label
        pass

    payload = _jsonl("[DATA] stage=q", level=logging.ERROR, exc_info=(E, E("m"), None))

    assert payload["err"]["site"] == "na"
    assert "E: m" in payload["exc"]


def test_no_exception_omits_exc() -> None:
    payload = _jsonl("[DATA] stage=q", level=logging.WARNING)

    assert "exc" not in payload
    assert "err" not in payload


def test_stderr_ctx_token_after_message() -> None:
    from src.core.observability import KeyValueFormatter, clear_process_identity, set_process_identity

    record = logging.LogRecord("x", logging.CRITICAL, __file__, 1, "[DATA] stage=ingest_lag status=CRITICAL venue=krx", (), None)
    fmt = KeyValueFormatter(component="c", run_id="r")
    set_process_identity(vendor="ls", venue="krx", shard="ls-regular-0")
    try:
        assert fmt.format(record).endswith(" ctx=vendor:ls,venue:krx,shard:ls-regular-0")
        clear_process_identity()
        assert " ctx=" not in fmt.format(record)
        set_process_identity(vendor="ls", venue="krx", shard="ls-regular-0")
        try:
            raise ValueError("v")
        except ValueError:
            with_exc = logging.LogRecord("x", logging.ERROR, __file__, 1, "[DATA] stage=q", (), sys.exc_info())
        line = fmt.format(with_exc)
        assert line.index(" ctx=") < line.index(' exc="Traceback')
    finally:
        clear_process_identity()


def test_stderr_keeps_full_traceback_every_time() -> None:
    from src.core.observability import KeyValueFormatter

    fmt = KeyValueFormatter(component="c", run_id="r")
    try:
        raise ValueError("boom")
    except ValueError:
        exc_info = sys.exc_info()
    lines = [
        fmt.format(logging.LogRecord("x", logging.ERROR, __file__, 1, "[DAEMON] stage=e", (), exc_info))
        for _ in range(2)
    ]

    assert all(' exc="Traceback' in line for line in lines)
