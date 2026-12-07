"""
Un cliente Gearman inyectado (AsyncGearmanPublisher) no debe anularse ante errores:
_connect() no lo recrea, y quedaría None para siempre (blackhole hacia process-event).
"""
import json
import os
import sys
import types
from unittest.mock import MagicMock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "ari-app"))

sys.modules.setdefault("redis", MagicMock())
sys.modules.setdefault("gearman", MagicMock())

if "config" not in sys.modules:
    config_module = types.ModuleType("config")

    class _Settings:
        GEARMAN_SERVERS = ["gearman:4730"]
        AMD_LATENCY_QUEUE_MAX = 100

    config_module.settings = _Settings()
    sys.modules["config"] = config_module

import services.legacy_forwarder as legacy_mod  # noqa: E402
from services.legacy_forwarder import LegacyEventForwarder  # noqa: E402
from services.pending_dial_metadata import PendingDialMetadataStore  # noqa: E402
from reporter import ACDReporter  # noqa: E402


def _pending_pstn(peer_id="PJSIP-INJ"):
    store = PendingDialMetadataStore()
    store.register(
        peer_id,
        {
            "call_type": "2",
            "channel_type": "to_pstn",
            "id_camp": "7",
            "id_customer": "55",
            "tel_customer": "11445566",
        },
    )
    return store


def _busy_event(peer_id="PJSIP-INJ"):
    return {
        "type": "Dial",
        "dialstatus": "BUSY",
        "dialstring": "11445566@trunk",
        "peer": {"id": peer_id, "dialplan": {"app_data": "(Outgoing Line)"}},
    }


def _flaky_dumps(monkeypatch):
    """json.dumps lanza TypeError la primera vez y luego funciona."""
    real_dumps = json.dumps
    state = {"n": 0}

    def _dumps(*args, **kwargs):
        state["n"] += 1
        if state["n"] == 1:
            raise TypeError("not serializable")
        return real_dumps(*args, **kwargs)

    monkeypatch.setattr(legacy_mod.json, "dumps", _dumps)


def test_injected_client_survives_handle_dial_event_error(monkeypatch):
    publisher = MagicMock()
    forwarder = LegacyEventForwarder(
        pending_dial_store=_pending_pstn(), gearman_client=publisher,
    )
    _flaky_dumps(monkeypatch)

    forwarder.handle_dial_event(_busy_event())  # falla internamente

    assert forwarder.client is publisher
    publisher.submit_job.assert_not_called()

    forwarder.handle_dial_event(_busy_event())  # el siguiente evento sí se envía
    assert publisher.submit_job.call_count == 1
    assert publisher.submit_job.call_args[0][0] == "process-event"


def test_injected_client_survives_route_validation_failed_error(monkeypatch):
    publisher = MagicMock()
    forwarder = LegacyEventForwarder(gearman_client=publisher)
    _flaky_dumps(monkeypatch)

    forwarder.submit_route_validation_failed(4, 1, "6093017590")

    assert forwarder.client is publisher

    forwarder.submit_route_validation_failed(4, 1, "6093017590")
    assert publisher.submit_job.call_count == 2  # RouteValidationFailed + Dial


def test_injected_client_survives_submit_failure_and_retries_without_sleep(monkeypatch):
    publisher = MagicMock()
    publisher.submit_job.side_effect = [RuntimeError("boom"), None]
    forwarder = LegacyEventForwarder(gearman_client=publisher)
    sleeps = []
    monkeypatch.setattr(legacy_mod.time, "sleep", lambda s: sleeps.append(s))

    ok = forwarder._submit_process_event(b"{}", context="test")

    assert ok is True
    assert forwarder.client is publisher
    assert publisher.submit_job.call_count == 2
    assert sleeps == []


def test_injected_client_survives_exhausted_submit_retries(monkeypatch):
    publisher = MagicMock()
    publisher.submit_job.side_effect = RuntimeError("boom")
    forwarder = LegacyEventForwarder(gearman_client=publisher)
    monkeypatch.setattr(legacy_mod.time, "sleep", lambda s: None)

    assert forwarder._submit_process_event(b"{}", context="test") is False
    assert forwarder.client is publisher

    publisher.submit_job.side_effect = None
    assert forwarder._submit_process_event(b"{}", context="test") is True


def test_non_injected_client_is_reset_on_error(monkeypatch):
    forwarder = LegacyEventForwarder()
    forwarder.client = MagicMock()
    forwarder.client.submit_job.side_effect = RuntimeError("boom")
    monkeypatch.setattr(legacy_mod.time, "sleep", lambda s: None)
    monkeypatch.setattr(forwarder, "_connect", lambda: None)

    assert forwarder._submit_process_event(b"{}", context="test") is False
    assert forwarder.client is None


def test_reporter_injected_client_survives_send_error():
    publisher = MagicMock()
    publisher.submit_job.side_effect = [RuntimeError("boom"), None]
    reporter = ACDReporter(gearman_client=publisher)

    reporter._send_job("X", {"callid": "1"})  # falla, no debe anular el cliente
    assert reporter.gm_client is publisher

    reporter._send_job("X", {"callid": "2"})
    assert publisher.submit_job.call_count == 2


def test_reporter_non_injected_client_is_reset_on_error():
    reporter = ACDReporter()
    reporter.gm_client = MagicMock()
    reporter.gm_client.submit_job.side_effect = RuntimeError("boom")

    reporter._send_job("X", {"callid": "1"})
    assert reporter.gm_client is None
