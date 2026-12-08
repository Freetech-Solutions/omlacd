"""
Tests para EXIT_SHORTCALL: llamadas con bridge ACD–agente cortas.

Verifica:
- HangupCause.EXIT_SHORTCALL y umbral SHORTCALL_DURATION_THRESHOLD_SEC (Settings / env)
- Helper is_shortcall_duration
- Router guarda timestamp de contestación (Dial ANSWER to_pstn) en _pstn_answer_ts
- ChannelDestroyed con state=Up y metadata pendiente sin agente: EXIT_ANSWERED (nunca SHORTCALL)
- pstn_reported_store evita duplicar final tras EXIT_TIMEOUT de cola
- acd-log-processor (logger) incluye EXIT_SHORTCALL en FINAL_STATES
"""

import unittest
from unittest.mock import MagicMock
from datetime import datetime, timedelta
import sys
import os

CURRENT_DIR = os.path.dirname(os.path.abspath(__file__))
SOURCE_DIR = os.path.dirname(CURRENT_DIR)
ARI_APP_DIR = os.path.join(SOURCE_DIR, "ari-app")
if ARI_APP_DIR not in sys.path:
    sys.path.insert(0, ARI_APP_DIR)

os.environ.setdefault("ARI_USER", "test")
os.environ.setdefault("ARI_PASSWORD", "test")
os.environ.setdefault("ARI_APP", "test_app")
os.environ.setdefault("ARI_URL", "http://127.0.0.1:8088")
os.environ.setdefault("REDIS_URL", "redis://127.0.0.1:6379/0")

# Mocks mínimos para constants (no requiere router)
sys.modules.setdefault("redis", MagicMock())
sys.modules.setdefault("gearman", MagicMock())

from constants import HangupCause  # noqa: E402
from utils import is_shortcall_duration  # noqa: E402

# Importar router solo si las dependencias están disponibles (requests, etc.)
AcDRouter = None
try:
    from router import AcDRouter  # noqa: E402
except (ModuleNotFoundError, ImportError):
    pass


class TestExitShortcallConstants(unittest.TestCase):
    """HangupCause.EXIT_SHORTCALL y presencia del umbral en Settings (código)."""

    def test_hangup_cause_has_exit_shortcall(self):
        self.assertEqual(HangupCause.EXIT_SHORTCALL.value, "EXIT_SHORTCALL")

    def test_shortcall_threshold_defined_in_config_source(self):
        """Settings declara SHORTCALL_DURATION_THRESHOLD_SEC con default 5 (sin instanciar pydantic)."""
        config_path = os.path.join(ARI_APP_DIR, "config.py")
        with open(config_path, "r", encoding="utf-8") as f:
            content = f.read()
        self.assertIn("SHORTCALL_DURATION_THRESHOLD_SEC: int = Field(", content)
        self.assertIn("default=5", content)
        self.assertNotIn(
            "SHORTCALL_DURATION_THRESHOLD_SEC = 5",
            open(os.path.join(ARI_APP_DIR, "constants.py"), encoding="utf-8").read(),
        )


class TestIsShortcallDuration(unittest.TestCase):
    """Helper is_shortcall_duration: talk < umbral."""

    def test_human_short_is_shortcall(self):
        self.assertTrue(is_shortcall_duration(2.0, threshold_sec=5))

    def test_human_at_threshold_is_not_shortcall(self):
        self.assertFalse(is_shortcall_duration(5.0, threshold_sec=5))

    def test_human_long_is_not_shortcall(self):
        self.assertFalse(is_shortcall_duration(10.0, threshold_sec=5))

    def test_voicebot_uses_bot_duration(self):
        self.assertTrue(
            is_shortcall_duration(0.0, bot_duration=2.0, is_voicebot=True, threshold_sec=5)
        )
        self.assertFalse(
            is_shortcall_duration(0.0, bot_duration=10.0, is_voicebot=True, threshold_sec=5)
        )

    def test_non_voicebot_ignores_bot_duration(self):
        # agent_duration largo aunque bot sea corto
        self.assertFalse(
            is_shortcall_duration(10.0, bot_duration=1.0, is_voicebot=False, threshold_sec=5)
        )


@unittest.skipIf(AcDRouter is None, "router no importable (falta requests u otras deps)")
class TestRouterDialAnswerStoresTimestamp(unittest.TestCase):
    """Al recibir Dial con dialstatus=ANSWER y channel_type=to_pstn, el router guarda timestamp."""

    def setUp(self):
        self.mock_ari = MagicMock()
        self.mock_state_store = MagicMock()
        self.mock_reporter = MagicMock()
        self.mock_legacy_forwarder = MagicMock()
        self.mock_legacy_forwarder.should_forward_dial.return_value = True
        self.mock_legacy_forwarder._get_dial_event_args.return_value = {
            "channel_type": "to_pstn",
            "id_camp": "16",
            "id_customer": "5",
            "tel_customer": "123456754",
        }
        self.router = AcDRouter(
            ari_client=self.mock_ari,
            state_store=self.mock_state_store,
            reporter=self.mock_reporter,
            handlers={},
            legacy_forwarder=self.mock_legacy_forwarder,
        )

    def test_dial_answer_to_pstn_stores_timestamp(self):
        from unittest.mock import patch

        event_dict = {
            "type": "Dial",
            "dialstatus": "ANSWER",
            "timestamp": "2026-02-10T08:52:49.363-0300",
            "peer": {"id": "1770724361.0"},
        }
        # Evita depender de pydantic real / MockBaseModel (parse_ari_event).
        parsed = MagicMock()
        parsed.type = "Dial"
        with patch("router.parse_ari_event", return_value=parsed):
            self.router.handle_event(event_dict)
        self.assertIn("1770724361.0", self.router._pstn_answer_ts)
        self.assertEqual(
            self.router._pstn_answer_ts["1770724361.0"],
            "2026-02-10T08:52:49.363-0300",
        )


@unittest.skipIf(AcDRouter is None, "router no importable (falta requests u otras deps)")
class TestRouterChannelDestroyedStateUpReportsShortcallOrAnswered(unittest.TestCase):
    """ChannelDestroyed state=Up sin bridge ACD–agente: EXIT_ANSWERED, nunca EXIT_SHORTCALL."""

    def setUp(self):
        self.mock_ari = MagicMock()
        self.mock_state_store = MagicMock()
        self.mock_state_store.get.return_value = None
        self.mock_state_store.get_by_channel.return_value = None
        self.mock_reporter = MagicMock()
        self.mock_legacy_forwarder = MagicMock()
        self.mock_route_validator = MagicMock()
        self.mock_route_validator.get_trunk_callerid.return_value = None
        self.router = AcDRouter(
            ari_client=self.mock_ari,
            state_store=self.mock_state_store,
            reporter=self.mock_reporter,
            handlers={},
            legacy_forwarder=self.mock_legacy_forwarder,
            route_validator=self.mock_route_validator,
        )

    def test_state_up_short_duration_without_agent_reports_exit_answered_not_shortcall(self):
        """Sin AGENT_ANSWER no hay EXIT_SHORTCALL aunque la duración PSTN sea < umbral."""
        channel_id = "1770724361.0"
        now = datetime.now().astimezone()
        two_sec_ago = (now - timedelta(seconds=2)).isoformat()
        self.router._pstn_answer_ts[channel_id] = two_sec_ago
        self.mock_legacy_forwarder.get_pending_dial_metadata.return_value = {
            "id_camp": "16",
            "id_customer": "5",
            "tel_customer": "123456754",
        }
        event = MagicMock()
        event.channel.id = channel_id
        event.channel.state = "Up"
        self.router._handle_channel_destroyed(event)
        self.mock_reporter.log_dial.assert_called_once()
        self.mock_reporter.log_segment_end.assert_called_once()
        call_kwargs = self.mock_reporter.log_segment_end.call_args[1]
        self.assertEqual(call_kwargs.get("event_final"), HangupCause.EXIT_ANSWERED.value)
        self.mock_legacy_forwarder.submit_dial_exit_shortcall.assert_not_called()
        self.mock_legacy_forwarder.handle_channel_destroyed.assert_called_once_with(channel_id)

    def test_state_up_does_not_repeat_log_dial_if_already_sent(self):
        channel_id = "1770724361.0"
        now = datetime.now().astimezone()
        two_sec_ago = (now - timedelta(seconds=2)).isoformat()
        self.router._pstn_answer_ts[channel_id] = two_sec_ago
        self.router._channel_ids_dial_sent_to_logger.add(channel_id)
        self.mock_legacy_forwarder.get_pending_dial_metadata.return_value = {
            "id_camp": "16",
            "id_customer": "5",
            "tel_customer": "123456754",
        }
        event = MagicMock()
        event.channel.id = channel_id
        event.channel.state = "Up"
        self.router._handle_channel_destroyed(event)
        self.mock_reporter.log_dial.assert_not_called()
        self.mock_reporter.log_segment_end.assert_called_once()
        call_kwargs = self.mock_reporter.log_segment_end.call_args[1]
        self.assertEqual(call_kwargs.get("event_final"), HangupCause.EXIT_ANSWERED.value)

    def test_state_up_long_duration_reports_exit_answered(self):
        channel_id = "1770724361.1"
        now = datetime.now().astimezone()
        ten_sec_ago = (now - timedelta(seconds=10)).isoformat()
        self.router._pstn_answer_ts[channel_id] = ten_sec_ago
        self.mock_legacy_forwarder.get_pending_dial_metadata.return_value = {
            "id_camp": "16",
            "id_customer": "6",
            "tel_customer": "123456755",
        }
        event = MagicMock()
        event.channel.id = channel_id
        event.channel.state = "Up"
        self.router._handle_channel_destroyed(event)
        self.mock_reporter.log_segment_end.assert_called_once()
        call_kwargs = self.mock_reporter.log_segment_end.call_args[1]
        self.assertEqual(call_kwargs.get("event_final"), HangupCause.EXIT_ANSWERED.value)
        self.mock_legacy_forwarder.submit_dial_exit_shortcall.assert_not_called()
        self.mock_legacy_forwarder.handle_channel_destroyed.assert_called_once_with(channel_id)

    def test_state_up_no_answer_ts_reports_exit_answered(self):
        channel_id = "1770724361.2"
        self.mock_legacy_forwarder.get_pending_dial_metadata.return_value = {
            "id_camp": "16",
            "id_customer": "7",
            "tel_customer": "123456756",
        }
        event = MagicMock()
        event.channel.id = channel_id
        event.channel.state = "Up"
        self.router._handle_channel_destroyed(event)
        call_kwargs = self.mock_reporter.log_segment_end.call_args[1]
        self.assertEqual(call_kwargs.get("event_final"), HangupCause.EXIT_ANSWERED.value)
        self.assertEqual(call_kwargs.get("duracion_llamada"), 0.0)
        self.mock_legacy_forwarder.submit_dial_exit_shortcall.assert_not_called()

    def test_state_up_pstn_already_reported_does_not_send_exit_shortcall_nor_answered(self):
        """Tras EXIT_TIMEOUT (pstn_reported_store), ChannelDestroyed no duplica SHORTCALL/ANSWERED."""
        channel_id = "1770736667.13"
        mock_pstn_reported_store = MagicMock()
        mock_pstn_reported_store.is_reported.return_value = True
        router = AcDRouter(
            ari_client=self.mock_ari,
            state_store=self.mock_state_store,
            reporter=self.mock_reporter,
            handlers={},
            legacy_forwarder=self.mock_legacy_forwarder,
            route_validator=self.mock_route_validator,
            pstn_reported_store=mock_pstn_reported_store,
        )
        self.mock_legacy_forwarder.get_pending_dial_metadata.return_value = {
            "id_camp": "23",
            "id_customer": "102",
            "tel_customer": "88887777",
        }
        event = MagicMock()
        event.channel.id = channel_id
        event.channel.state = "Up"
        router._handle_channel_destroyed(event)
        mock_pstn_reported_store.is_reported.assert_called_once_with(channel_id)
        self.mock_reporter.log_segment_end.assert_not_called()
        self.mock_reporter.log_dial.assert_not_called()
        self.mock_legacy_forwarder.submit_dial_exit_shortcall.assert_not_called()
        # Meta ya limpiada en timeout; igual se intenta ChannelDestroyed para liberar dialer si queda meta.
        self.mock_legacy_forwarder.handle_channel_destroyed.assert_called_once_with(channel_id)

    def test_state_up_after_dial_amd_skips_channel_destroyed(self):
        """Tras on_amd_done MACHINE (credit_via_dial_amd), ChannelDestroyed no reenvía a dialer."""
        channel_id = "pstn-after-amd"
        mock_pstn_reported_store = MagicMock()
        mock_pstn_reported_store.is_reported.return_value = True
        mock_pstn_reported_store.is_dial_amd_credit_released.return_value = True
        router = AcDRouter(
            ari_client=self.mock_ari,
            state_store=self.mock_state_store,
            reporter=self.mock_reporter,
            handlers={},
            legacy_forwarder=self.mock_legacy_forwarder,
            route_validator=self.mock_route_validator,
            pstn_reported_store=mock_pstn_reported_store,
        )
        self.mock_legacy_forwarder.get_pending_dial_metadata.return_value = None
        event = MagicMock()
        event.channel.id = channel_id
        event.channel.state = "Up"
        router._handle_channel_destroyed(event)
        self.mock_legacy_forwarder.submit_dial_amd.assert_not_called()
        self.mock_legacy_forwarder.handle_channel_destroyed.assert_not_called()

    def test_failover_handoff_uses_self_logger_not_module_logger(self):
        """try_finalize_failover_handoff True no debe NameError (logger vs self.logger)."""
        channel_id = "pstn-failover"
        mock_dist = MagicMock()
        mock_dist.try_finalize_failover_handoff.return_value = True
        router = AcDRouter(
            ari_client=self.mock_ari,
            state_store=self.mock_state_store,
            reporter=self.mock_reporter,
            handlers={},
            legacy_forwarder=self.mock_legacy_forwarder,
            route_validator=self.mock_route_validator,
            distribution_service=mock_dist,
        )
        event = MagicMock()
        event.channel.id = channel_id
        event.channel.state = "Up"
        # No debe lanzar NameError
        router._handle_channel_destroyed(event)
        mock_dist.try_finalize_failover_handoff.assert_called_once_with(channel_id)
        self.mock_legacy_forwarder.handle_channel_destroyed.assert_not_called()

    def test_state_up_pending_amd_does_not_report_exit_answered(self):
        """Durante AMD (pending_amd), ChannelDestroyed reporta EXIT_AMD_HANGUP (no EXIT_ANSWERED)."""
        channel_id = "1786967911.1366"
        mock_redis = MagicMock()
        mock_redis.get.return_value = (
            b'{"callid": "1786967911.51", "id_camp": "19", '
            b'"id_customer": "51", "tel_customer": "1230036", '
            b'"uniqueid": "1786967911.1366"}'
        )
        mock_pstn_reported_store = MagicMock()
        mock_pstn_reported_store.is_reported.return_value = False
        self.mock_state_store.node_id = "acd-server"
        router = AcDRouter(
            ari_client=self.mock_ari,
            state_store=self.mock_state_store,
            reporter=self.mock_reporter,
            handlers={},
            legacy_forwarder=self.mock_legacy_forwarder,
            route_validator=self.mock_route_validator,
            redis_client=mock_redis,
            pstn_reported_store=mock_pstn_reported_store,
        )
        self.mock_legacy_forwarder.get_pending_dial_metadata.return_value = {
            "id_camp": "19",
            "id_customer": "51",
            "tel_customer": "1230036",
            "callid": "1786967911.51",
        }
        event = MagicMock()
        event.channel.id = channel_id
        event.channel.state = "Up"
        router._handle_channel_destroyed(event)
        self.mock_reporter.log_segment_end.assert_called_once()
        call_kwargs = self.mock_reporter.log_segment_end.call_args[1]
        self.assertEqual(call_kwargs.get("event_final"), HangupCause.EXIT_AMD_HANGUP.value)
        self.assertEqual(call_kwargs.get("callid"), "1786967911.51")
        self.mock_reporter.log_dial.assert_not_called()
        self.mock_legacy_forwarder.submit_dial_amd.assert_called_once()
        amd_args, amd_kwargs = self.mock_legacy_forwarder.submit_dial_amd.call_args
        self.assertEqual(amd_args[:3], ("19", "51", "1230036"))
        self.assertEqual(amd_kwargs.get("callid"), "1786967911.51")
        self.assertEqual(amd_kwargs.get("dialstatus"), HangupCause.EXIT_AMD_HANGUP.value)
        mock_redis.delete.assert_called_once()
        mock_pstn_reported_store.add.assert_called_once_with(
            channel_id, credit_via_dial_amd=True,
        )
        # Dial AMD ya libera cupo: no reenviar ChannelDestroyed a process-event.
        self.mock_legacy_forwarder.handle_channel_destroyed.assert_not_called()

    def test_state_up_peer_channel_id_differs_from_meta_callid_does_not_report(self):
        """PSTN duplicado (channel_id != meta.callid) no inventa EXIT_ANSWERED con uniqueid ARI."""
        channel_id = "1786970369.10"
        mock_redis = MagicMock()
        mock_redis.get.return_value = None
        self.mock_state_store.node_id = "acd-server"
        router = AcDRouter(
            ari_client=self.mock_ari,
            state_store=self.mock_state_store,
            reporter=self.mock_reporter,
            handlers={},
            legacy_forwarder=self.mock_legacy_forwarder,
            route_validator=self.mock_route_validator,
            redis_client=mock_redis,
        )
        self.mock_legacy_forwarder.get_pending_dial_metadata.return_value = {
            "id_camp": "19",
            "id_customer": "25",
            "tel_customer": "1230010",
            "callid": "1786970369.25",
        }
        event = MagicMock()
        event.channel.id = channel_id
        event.channel.state = "Up"
        router._handle_channel_destroyed(event)
        self.mock_reporter.log_segment_end.assert_not_called()
        self.mock_reporter.log_dial.assert_not_called()
        self.mock_legacy_forwarder.handle_channel_destroyed.assert_called_once_with(channel_id)


class TestLoggerFinalStates(unittest.TestCase):
    """acd-log-processor incluye EXIT_SHORTCALL en FINAL_STATES."""

    def test_final_states_contains_exit_shortcall(self):
        # El worker logger importa desde ari-app/constants
        logger_path = os.path.join(SOURCE_DIR, "workers", "logger.py")
        if not os.path.isfile(logger_path):
            self.skipTest("logger.py no encontrado")
        # Carga solo para leer FINAL_STATES; el módulo usa sys.path con ari-app
        with open(logger_path, "r") as f:
            content = f.read()
        self.assertIn("EXIT_SHORTCALL", content)
        self.assertIn("HangupCause.EXIT_SHORTCALL.value", content)

    def test_final_states_contains_exit_amd_hangup(self):
        logger_path = os.path.join(SOURCE_DIR, "workers", "logger.py")
        if not os.path.isfile(logger_path):
            self.skipTest("logger.py no encontrado")
        with open(logger_path, "r") as f:
            content = f.read()
        self.assertIn("EXIT_AMD_HANGUP", content)
        self.assertIn("HangupCause.EXIT_AMD_HANGUP.value", content)
        constants_path = os.path.join(ARI_APP_DIR, "constants.py")
        with open(constants_path, "r") as f:
            constants = f.read()
        self.assertIn("EXIT_AMD_HANGUP = 'EXIT_AMD_HANGUP'", constants)


if __name__ == "__main__":
    unittest.main()
