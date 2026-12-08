"""
Tests para finalize_progressive_pstn_end: cierre unificado PSTN progressive.
"""
import os
import sys
import threading
import types
import unittest
from unittest.mock import MagicMock, patch

_redis = types.ModuleType("redis")
_redis.exceptions = types.ModuleType("redis.exceptions")
_redis.exceptions.RedisError = Exception
_redis.Redis = MagicMock()
sys.modules["redis"] = _redis
sys.modules["redis.exceptions"] = _redis.exceptions
_requests = types.ModuleType("requests")
_requests.exceptions = types.ModuleType("requests.exceptions")
_requests.adapters = types.ModuleType("requests.adapters")
_requests.adapters.HTTPAdapter = MagicMock()
_requests.Session = MagicMock()
_requests.exceptions.RequestException = Exception
_requests.Response = type("Response", (), {})
sys.modules["requests"] = _requests
sys.modules["requests.exceptions"] = _requests.exceptions
sys.modules["requests.adapters"] = _requests.adapters
sys.modules["config"] = MagicMock()
sys.modules["config"].settings = MagicMock()
sys.modules["config"].settings.NODE_ID = "test-node"
sys.modules["config"].settings.REDIS_URL = "redis://localhost:6379/0"
sys.modules["config"].settings.ARI_APP = "oml"
sys.modules["config"].settings.DEFAULT_ORIGINATE_TIMEOUT = 30
sys.modules["config"].settings.SHORTCALL_DURATION_THRESHOLD_SEC = 5

try:
    from pydantic import BaseModel as RealBaseModel
    USE_REAL_PYDANTIC = True
except ImportError:
    USE_REAL_PYDANTIC = False

    class MockBaseModel:
        def __init__(self, **kwargs):
            for k, v in kwargs.items():
                setattr(self, k, v)

        def model_dump_json(self):
            import json
            return json.dumps({k: v for k, v in self.__dict__.items() if not k.startswith("_")})

        @classmethod
        def model_validate_json(cls, json_data):
            import json
            data = json.loads(json_data) if isinstance(json_data, (str, bytes)) else json_data
            return cls(**data)

        def model_copy(self, update=None):
            data = dict(self.__dict__)
            if update:
                data.update(update)
            return type(self)(**data)

if not USE_REAL_PYDANTIC:
    mock_pydantic = MagicMock()
    mock_pydantic.BaseModel = MockBaseModel
    mock_pydantic.ConfigDict = dict
    mock_pydantic.Field = lambda default=None, **kwargs: default
    mock_pydantic.model_validator = lambda *args, **kwargs: (lambda fn: fn)
    sys.modules["pydantic"] = mock_pydantic

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "ari-app"))
sys.modules.setdefault("gearman", MagicMock())

from constants import CallType, HangupCause  # noqa: E402
from handlers.campaign import ProgressiveCampaignHandler  # noqa: E402
from models import ChannelDestroyedEvent  # noqa: E402
from state import CallContext, CallType as StateCallType  # noqa: E402


def _make_handler(
    state_store=None,
    reporter=None,
    distribution_service=None,
    legacy_forwarder=None,
    pstn_reported_store=None,
):
    store = state_store or MagicMock()
    rep = reporter or MagicMock()
    dist = distribution_service or MagicMock()
    dist.handle_channel_failure.return_value = False
    return ProgressiveCampaignHandler(
        ari_client=MagicMock(),
        state_store=store,
        reporter=rep,
        call_service=MagicMock(),
        distribution_service=dist,
        queue_event_manager=MagicMock(),
        redis_client=MagicMock(),
        agent_status_service=None,
        route_validator=None,
        pstn_reported_store=pstn_reported_store if pstn_reported_store is not None else MagicMock(),
        legacy_forwarder=legacy_forwarder,
    )


def _progressive_context(
    call_id: str = "prog-1",
    pstn_channel: str = "pstn-ch-1",
    agent_answered: bool = True,
    agent_answered_ts: str = None,
) -> CallContext:
    ctx = CallContext(
        call_id=call_id,
        type=StateCallType.PROGRESSIVE,
        pstn_channel=pstn_channel,
        uniqueid_pstn=pstn_channel,
        bridge_id="bridge-1",
        bridge_created_ts="2024-06-01T10:00:00+00:00",
        id_camp=16,
        id_customer=21,
        phone_number="123456766",
        call_type=CallType.DIALER_ID,
        queue_timeout_seconds=120,
    )
    if agent_answered:
        ctx.agent_answered_ts = agent_answered_ts or "2024-06-01T10:00:05+00:00"
        ctx.agent_connected_channel = "agent-ch-1"
    return ctx


class TestFinalizeProgressivePstnEnd(unittest.TestCase):
    def test_channel_destroyed_reports_exit_answered_when_agent_connected(self):
        state_store = MagicMock()
        reporter = MagicMock()
        context = _progressive_context()
        state_store.get_by_channel.return_value = context
        state_store.mark_call_ended_atomic.return_value = True
        state_store.get.return_value = context
        state_store.lock.return_value.__enter__ = MagicMock(return_value=None)
        state_store.lock.return_value.__exit__ = MagicMock(return_value=False)

        handler = _make_handler(state_store=state_store, reporter=reporter)

        event = MagicMock(spec=ChannelDestroyedEvent)
        event.channel = MagicMock()
        event.channel.id = "pstn-ch-1"

        handler.on_failure(event)

        reporter.log_segment_end.assert_called_once()
        self.assertEqual(
            reporter.log_segment_end.call_args.kwargs.get("event_final"),
            "EXIT_ANSWERED",
        )
        state_store.unregister.assert_called_once_with("prog-1")

    def test_short_agent_talk_reports_exit_shortcall(self):
        """Con bridge ACD–agente y talk < umbral → EXIT_SHORTCALL + Dial al dialer."""
        from datetime import datetime, timedelta, timezone

        # Otros tests reemplazan sys.modules['config']; reafirmar umbral.
        sys.modules["config"].settings.SHORTCALL_DURATION_THRESHOLD_SEC = 5
        state_store = MagicMock()
        reporter = MagicMock()
        legacy_forwarder = MagicMock()
        pstn_reported_store = MagicMock()
        now = datetime.now(timezone.utc)
        two_sec_ago = (now - timedelta(seconds=2)).isoformat()
        context = _progressive_context(agent_answered_ts=two_sec_ago)
        # bridge_created_ts reciente para coherencia de métricas
        context.bridge_created_ts = (now - timedelta(seconds=5)).isoformat()
        state_store.get_by_channel.return_value = context
        state_store.mark_call_ended_atomic.return_value = True
        state_store.get.return_value = context
        state_store.lock.return_value.__enter__ = MagicMock(return_value=None)
        state_store.lock.return_value.__exit__ = MagicMock(return_value=False)

        handler = _make_handler(
            state_store=state_store,
            reporter=reporter,
            legacy_forwarder=legacy_forwarder,
            pstn_reported_store=pstn_reported_store,
        )
        handler.on_pstn_stasis_end("pstn-ch-1")

        reporter.log_segment_end.assert_called_once()
        self.assertEqual(
            reporter.log_segment_end.call_args.kwargs.get("event_final"),
            HangupCause.EXIT_SHORTCALL.value,
        )
        legacy_forwarder.submit_dial_exit_shortcall.assert_called_once_with(
            16, 21, "123456766", callid="prog-1", channel_id="pstn-ch-1",
        )
        legacy_forwarder.cleanup_pending_dial.assert_called_once_with("pstn-ch-1")
        # finalize también llama add(channel_id) al final; el crédito se marca antes.
        pstn_reported_store.add.assert_any_call(
            "pstn-ch-1", credit_via_dial_amd=True
        )
        legacy_forwarder.submit_dial_exit_answered.assert_not_called()

    def test_long_agent_talk_reports_exit_answered_to_dialer(self):
        """Talk >= umbral → EXIT_ANSWERED + ATT al dialer."""
        state_store = MagicMock()
        reporter = MagicMock()
        legacy_forwarder = MagicMock()
        context = _progressive_context()  # ts 2024 → talk largo
        state_store.get_by_channel.return_value = context
        state_store.mark_call_ended_atomic.return_value = True
        state_store.get.return_value = context
        state_store.lock.return_value.__enter__ = MagicMock(return_value=None)
        state_store.lock.return_value.__exit__ = MagicMock(return_value=False)

        handler = _make_handler(
            state_store=state_store,
            reporter=reporter,
            legacy_forwarder=legacy_forwarder,
        )
        handler.on_pstn_stasis_end("pstn-ch-1")

        self.assertEqual(
            reporter.log_segment_end.call_args.kwargs.get("event_final"),
            HangupCause.EXIT_ANSWERED.value,
        )
        legacy_forwarder.submit_dial_exit_answered.assert_called_once()
        legacy_forwarder.submit_dial_exit_shortcall.assert_not_called()

    def test_voicebot_short_bot_duration_reports_exit_shortcall(self):
        """Solo voicebot con bot_duration < umbral → EXIT_SHORTCALL."""
        from datetime import datetime, timedelta, timezone

        sys.modules["config"].settings.SHORTCALL_DURATION_THRESHOLD_SEC = 5
        state_store = MagicMock()
        reporter = MagicMock()
        legacy_forwarder = MagicMock()
        now = datetime.now(timezone.utc)
        two_sec_ago = (now - timedelta(seconds=2)).isoformat()
        context = _progressive_context(agent_answered_ts=two_sec_ago)
        context.bridge_created_ts = (now - timedelta(seconds=3)).isoformat()
        context.is_voicebot = True
        context.is_voicebot_transfer = False
        state_store.get_by_channel.return_value = context
        state_store.mark_call_ended_atomic.return_value = True
        state_store.get.return_value = context
        state_store.lock.return_value.__enter__ = MagicMock(return_value=None)
        state_store.lock.return_value.__exit__ = MagicMock(return_value=False)

        handler = _make_handler(
            state_store=state_store,
            reporter=reporter,
            legacy_forwarder=legacy_forwarder,
        )
        handler.on_pstn_stasis_end("pstn-ch-1")

        self.assertEqual(
            reporter.log_segment_end.call_args.kwargs.get("event_final"),
            HangupCause.EXIT_SHORTCALL.value,
        )
        legacy_forwarder.submit_dial_exit_shortcall.assert_called_once()

    def test_voicebot_long_bot_duration_reports_exit_answered(self):
        """Solo voicebot con bot_duration >= umbral → EXIT_ANSWERED."""
        from datetime import datetime, timedelta, timezone

        state_store = MagicMock()
        reporter = MagicMock()
        legacy_forwarder = MagicMock()
        now = datetime.now(timezone.utc)
        # bridge hace 30s → bot_duration largo (>= umbral 5)
        long_ago = (now - timedelta(seconds=30)).isoformat()
        context = _progressive_context(agent_answered_ts=long_ago)
        context.bridge_created_ts = long_ago
        context.is_voicebot = True
        context.is_voicebot_transfer = False
        state_store.get_by_channel.return_value = context
        state_store.mark_call_ended_atomic.return_value = True
        state_store.get.return_value = context
        state_store.lock.return_value.__enter__ = MagicMock(return_value=None)
        state_store.lock.return_value.__exit__ = MagicMock(return_value=False)

        handler = _make_handler(
            state_store=state_store,
            reporter=reporter,
            legacy_forwarder=legacy_forwarder,
        )
        handler.on_pstn_stasis_end("pstn-ch-1")

        self.assertEqual(
            reporter.log_segment_end.call_args.kwargs.get("event_final"),
            HangupCause.EXIT_ANSWERED.value,
        )
        legacy_forwarder.submit_dial_exit_answered.assert_called_once()
        legacy_forwarder.submit_dial_exit_shortcall.assert_not_called()

    def test_stasis_end_reports_when_wins_mark(self):
        state_store = MagicMock()
        reporter = MagicMock()
        context = _progressive_context(agent_answered=False)
        state_store.get_by_channel.return_value = context
        state_store.mark_call_ended_atomic.return_value = True
        state_store.get.return_value = context
        state_store.lock.return_value.__enter__ = MagicMock(return_value=None)
        state_store.lock.return_value.__exit__ = MagicMock(return_value=False)

        handler = _make_handler(state_store=state_store, reporter=reporter)
        handler.on_pstn_stasis_end("pstn-ch-1")

        reporter.log_segment_end.assert_called_once()
        state_store.unregister.assert_called_once_with("prog-1")

    def test_loser_does_not_report_or_unregister(self):
        state_store = MagicMock()
        reporter = MagicMock()
        context = _progressive_context()
        state_store.get_by_channel.return_value = context
        state_store.mark_call_ended_atomic.return_value = False

        handler = _make_handler(state_store=state_store, reporter=reporter)
        handler.on_pstn_stasis_end("pstn-ch-1")

        reporter.log_segment_end.assert_not_called()
        state_store.unregister.assert_not_called()

    def test_race_only_one_report(self):
        state_store = MagicMock()
        reporter = MagicMock()
        context = _progressive_context()

        mark_calls = [0]

        def mark_side_effect(call_id):
            mark_calls[0] += 1
            return mark_calls[0] == 1

        state_store.get_by_channel.return_value = context
        state_store.mark_call_ended_atomic.side_effect = mark_side_effect
        state_store.get.return_value = context
        state_store.lock.return_value.__enter__ = MagicMock(return_value=None)
        state_store.lock.return_value.__exit__ = MagicMock(return_value=False)

        handler = _make_handler(state_store=state_store, reporter=reporter)
        report_count = [0]

        def count_report(**kwargs):
            report_count[0] += 1

        reporter.log_segment_end.side_effect = count_report

        def run_stasis():
            handler.on_pstn_stasis_end("pstn-ch-1")

        def run_destroyed():
            event = MagicMock(spec=ChannelDestroyedEvent)
            event.channel = MagicMock()
            event.channel.id = "pstn-ch-1"
            handler.on_failure(event)

        t1 = threading.Thread(target=run_stasis)
        t2 = threading.Thread(target=run_destroyed)
        t1.start()
        t2.start()
        t1.join(timeout=5)
        t2.join(timeout=5)

        self.assertEqual(report_count[0], 1)
        self.assertEqual(state_store.unregister.call_count, 1)

    def test_safety_net_runs_even_when_loses_mark(self):
        state_store = MagicMock()
        context = _progressive_context()
        state_store.get_by_channel.return_value = context
        state_store.mark_call_ended_atomic.return_value = False
        dist = MagicMock()

        handler = _make_handler(state_store=state_store, distribution_service=dist)
        handler.on_pstn_stasis_end("pstn-ch-1")

        dist.stop_distribution.assert_called_once_with("prog-1")
        handler.ari_client.destroy_bridge.assert_called_once_with("bridge-1")

    def test_abandon_notifies_dialer_via_legacy_forwarder(self):
        state_store = MagicMock()
        reporter = MagicMock()
        legacy_forwarder = MagicMock()
        pstn_reported_store = MagicMock()
        context = _progressive_context(agent_answered=False)
        # Sin queue timeout: evita que bridge_wait_time vs clock marque EXIT_TIMEOUT.
        context.queue_timeout_seconds = None
        state_store.get_by_channel.return_value = context
        state_store.mark_call_ended_atomic.return_value = True
        state_store.get.return_value = context
        state_store.lock.return_value.__enter__ = MagicMock(return_value=None)
        state_store.lock.return_value.__exit__ = MagicMock(return_value=False)

        handler = _make_handler(
            state_store=state_store,
            reporter=reporter,
            legacy_forwarder=legacy_forwarder,
            pstn_reported_store=pstn_reported_store,
        )
        handler.on_pstn_stasis_end("pstn-ch-1")

        reporter.log_segment_end.assert_called_once()
        self.assertEqual(
            reporter.log_segment_end.call_args.kwargs.get("event_final"),
            "EXIT_ABANDON",
        )
        legacy_forwarder.submit_dial_exit_abandon.assert_called_once_with(
            16, 21, "123456766", callid="prog-1", channel_id="pstn-ch-1",
        )
        legacy_forwarder.cleanup_pending_dial.assert_called_once_with("pstn-ch-1")
        # finalize también llama add(channel_id) al final; el crédito se marca antes.
        pstn_reported_store.add.assert_any_call(
            "pstn-ch-1", credit_via_dial_amd=True
        )
        legacy_forwarder.submit_dial_exit_timeout.assert_not_called()

    def test_timeout_notifies_dialer_via_legacy_forwarder(self):
        state_store = MagicMock()
        reporter = MagicMock()
        legacy_forwarder = MagicMock()
        pstn_reported_store = MagicMock()
        context = _progressive_context(agent_answered=False)
        context.queue_timeout_seconds = None
        state_store.get_by_channel.return_value = context
        state_store.mark_call_ended_atomic.return_value = True
        state_store.get.return_value = context
        state_store.lock.return_value.__enter__ = MagicMock(return_value=None)
        state_store.lock.return_value.__exit__ = MagicMock(return_value=False)

        handler = _make_handler(
            state_store=state_store,
            reporter=reporter,
            legacy_forwarder=legacy_forwarder,
            pstn_reported_store=pstn_reported_store,
        )
        handler._mark_pstn_hangup_by_app("pstn-ch-1")
        handler.on_pstn_stasis_end("pstn-ch-1")

        reporter.log_segment_end.assert_called_once()
        self.assertEqual(
            reporter.log_segment_end.call_args.kwargs.get("event_final"),
            "EXIT_TIMEOUT",
        )
        legacy_forwarder.submit_dial_exit_timeout.assert_called_once_with(
            16, 21, "123456766", callid="prog-1", channel_id="pstn-ch-1",
        )
        legacy_forwarder.cleanup_pending_dial.assert_called_once_with("pstn-ch-1")
        pstn_reported_store.add.assert_any_call(
            "pstn-ch-1", credit_via_dial_amd=True
        )
        legacy_forwarder.submit_dial_exit_abandon.assert_not_called()

    def test_exit_answered_does_not_notify_dialer_abandon(self):
        state_store = MagicMock()
        reporter = MagicMock()
        legacy_forwarder = MagicMock()
        context = _progressive_context(agent_answered=True)
        state_store.get_by_channel.return_value = context
        state_store.mark_call_ended_atomic.return_value = True
        state_store.get.return_value = context
        state_store.lock.return_value.__enter__ = MagicMock(return_value=None)
        state_store.lock.return_value.__exit__ = MagicMock(return_value=False)

        handler = _make_handler(
            state_store=state_store,
            reporter=reporter,
            legacy_forwarder=legacy_forwarder,
        )
        event = MagicMock(spec=ChannelDestroyedEvent)
        event.channel = MagicMock()
        event.channel.id = "pstn-ch-1"
        handler.on_failure(event)

        legacy_forwarder.submit_dial_exit_abandon.assert_not_called()
        legacy_forwarder.submit_dial_exit_timeout.assert_not_called()
        legacy_forwarder.submit_dial_exit_answered.assert_called_once()
        call_kwargs = legacy_forwarder.submit_dial_exit_answered.call_args
        self.assertEqual(call_kwargs[0][0], 16)
        self.assertEqual(call_kwargs[0][1], 21)
        self.assertEqual(call_kwargs[0][2], "123456766")
        self.assertEqual(call_kwargs.kwargs.get("callid"), "prog-1")
        legacy_forwarder.cleanup_pending_dial.assert_not_called()


class TestQueueTimeoutDialerCallback(unittest.TestCase):
    """Timeout de cola progressive acusa EXIT_TIMEOUT al dialer y marca pstn_reported_store."""

    def test_on_queue_timeout_for_dialer_submits_exit_timeout(self):
        state_store = MagicMock()
        legacy_forwarder = MagicMock()
        pstn_reported_store = MagicMock()
        context = _progressive_context(agent_answered=False)
        state_store.get.return_value = context

        handler = _make_handler(
            state_store=state_store,
            legacy_forwarder=legacy_forwarder,
            pstn_reported_store=pstn_reported_store,
        )
        handler._on_queue_timeout_for_dialer("prog-1", "pstn-ch-1")

        with handler._pstn_hangup_lock:
            self.assertIn("pstn-ch-1", handler._pstn_hangup_initiated_by_app)
        pstn_reported_store.add.assert_called_once_with("pstn-ch-1")
        legacy_forwarder.submit_dial_exit_timeout.assert_called_once_with(
            16, 21, "123456766", callid="prog-1", channel_id="pstn-ch-1",
        )
        legacy_forwarder.cleanup_pending_dial.assert_called_once_with("pstn-ch-1")
        legacy_forwarder.submit_dial_exit_shortcall.assert_not_called()
        legacy_forwarder.submit_dial_exit_abandon.assert_not_called()

    def test_on_queue_timeout_for_dialer_without_context_skips_dialer(self):
        state_store = MagicMock()
        legacy_forwarder = MagicMock()
        pstn_reported_store = MagicMock()
        state_store.get.return_value = None

        handler = _make_handler(
            state_store=state_store,
            legacy_forwarder=legacy_forwarder,
            pstn_reported_store=pstn_reported_store,
        )
        handler._on_queue_timeout_for_dialer("prog-missing", "pstn-ch-1")

        pstn_reported_store.add.assert_called_once_with("pstn-ch-1")
        legacy_forwarder.submit_dial_exit_timeout.assert_not_called()
        legacy_forwarder.cleanup_pending_dial.assert_not_called()

    def test_on_queue_timeout_after_voicebot_handoff_submits_exit_answered(self):
        state_store = MagicMock()
        legacy_forwarder = MagicMock()
        pstn_reported_store = MagicMock()
        context = _progressive_context(agent_answered=False)
        context.is_voicebot_transfer = True
        context.voicebot_leg_start_ts = "2026-03-19T13:34:10+00:00"
        context.voicebot_leg_end_ts = "2026-03-19T13:34:25+00:00"
        state_store.get.return_value = context

        handler = _make_handler(
            state_store=state_store,
            legacy_forwarder=legacy_forwarder,
            pstn_reported_store=pstn_reported_store,
        )
        handler._on_queue_timeout_for_dialer("prog-1", "pstn-ch-1")

        legacy_forwarder.submit_dial_exit_timeout.assert_not_called()
        legacy_forwarder.submit_dial_exit_answered.assert_called_once()
        args, kwargs = legacy_forwarder.submit_dial_exit_answered.call_args
        self.assertEqual(args[:3], (16, 21, "123456766"))
        self.assertAlmostEqual(args[3], 15.0, places=1)
        self.assertEqual(kwargs.get("callid"), "prog-1")
        legacy_forwarder.cleanup_pending_dial.assert_not_called()

    def test_on_queue_timeout_after_human_blind_to_campaign_submits_exit_answered(self):
        state_store = MagicMock()
        legacy_forwarder = MagicMock()
        pstn_reported_store = MagicMock()
        context = _progressive_context(agent_answered=False)
        context.distribution_campaign_id = 22
        context.agent_segments = [
            {
                "agent_id": 7,
                "campaign_id": "16",
                "answered_ts": "2026-03-19T13:34:10+00:00",
                "end_ts": "2026-03-19T13:34:30+00:00",
                "duration_sec": 20.0,
            }
        ]
        state_store.get.return_value = context

        handler = _make_handler(
            state_store=state_store,
            legacy_forwarder=legacy_forwarder,
            pstn_reported_store=pstn_reported_store,
        )
        handler._on_queue_timeout_for_dialer("prog-1", "pstn-ch-1")

        legacy_forwarder.submit_dial_exit_timeout.assert_not_called()
        legacy_forwarder.submit_dial_exit_answered.assert_called_once()
        args, kwargs = legacy_forwarder.submit_dial_exit_answered.call_args
        self.assertEqual(args[:3], (16, 21, "123456766"))
        self.assertAlmostEqual(args[3], 20.0, places=1)
        self.assertEqual(kwargs.get("callid"), "prog-1")
        legacy_forwarder.cleanup_pending_dial.assert_not_called()

    def test_failed_blind_to_agent_reports_completeagent_and_exit_answered(self):
        state_store = MagicMock()
        reporter = MagicMock()
        legacy_forwarder = MagicMock()
        context = _progressive_context(agent_answered=False)
        context.inbound_agent_hung_up_first = True
        context.blind_transfer_attempted = True
        context.agent_segments = [
            {
                "agent_id": 7,
                "campaign_id": "16",
                "answered_ts": "2026-03-19T13:34:10+00:00",
                "end_ts": "2026-03-19T13:34:28+00:00",
                "duration_sec": 18.0,
            }
        ]
        state_store.get_by_channel.return_value = context
        state_store.mark_call_ended_atomic.return_value = True
        state_store.get.return_value = context
        state_store.lock.return_value.__enter__ = MagicMock(return_value=None)
        state_store.lock.return_value.__exit__ = MagicMock(return_value=False)

        handler = _make_handler(
            state_store=state_store,
            reporter=reporter,
            legacy_forwarder=legacy_forwarder,
        )
        handler.on_pstn_stasis_end("pstn-ch-1")

        self.assertEqual(
            reporter.log_segment_end.call_args.kwargs.get("event_final"),
            HangupCause.EXIT_ANSWERED.value,
        )
        legacy_forwarder.submit_dial_exit_answered.assert_called_once()
        legacy_forwarder.submit_dial_exit_abandon.assert_not_called()

    def test_is_pstn_leg_channel_ignores_stale_self_pstn_channel_id(self):
        context = _progressive_context(agent_answered=True)
        handler = _make_handler()
        handler.pstn_channel_id = "other-call-pstn-ch"
        self.assertTrue(handler._is_pstn_leg_channel("pstn-ch-1", context))
        self.assertFalse(handler._is_pstn_leg_channel("other-call-pstn-ch", context))


if __name__ == "__main__":
    unittest.main()
