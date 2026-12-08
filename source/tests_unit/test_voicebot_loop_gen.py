"""
Tests de loop_gen en VoicebotLoop: pop condicional no toca intento de gen nueva.
"""

import inspect
import os
import sys
import types
import unittest
from unittest.mock import MagicMock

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

sys.modules.setdefault("redis", MagicMock())
sys.modules.setdefault("gearman", MagicMock())

mock_requests = types.ModuleType("requests")
mock_exceptions = types.ModuleType("requests.exceptions")
mock_exceptions.HTTPError = type("HTTPError", (Exception,), {})
mock_exceptions.RequestException = Exception
mock_requests.exceptions = mock_exceptions
mock_requests.Response = type("Response", (), {})
mock_adapters = types.ModuleType("requests.adapters")
mock_adapters.HTTPAdapter = type("HTTPAdapter", (), {})
sys.modules["requests"] = mock_requests
sys.modules["requests.exceptions"] = mock_exceptions
sys.modules["requests.adapters"] = mock_adapters

from services.distribution_service import DistributionService  # noqa: E402


def _make_svc() -> DistributionService:
    return DistributionService(
        ari_client=MagicMock(),
        state_store=MagicMock(),
        call_service=MagicMock(),
        queue_strategy_engine=MagicMock(),
        redis_client=MagicMock(),
        reporter=MagicMock(),
        agent_status_service=MagicMock(),
    )


class TestPopVoicebotAttemptIfLoop(unittest.TestCase):
    def setUp(self):
        self.svc = _make_svc()
        self.call_id = "call-vb-1"

    def test_old_gen_does_not_touch_new_attempt(self):
        self.svc._active_attempts[self.call_id] = "ch-new"
        self.svc._voicebot_attempt_agent_id[self.call_id] = 42
        self.svc._active_attempt_loop_gens[self.call_id] = 2

        ch, agent = self.svc._pop_voicebot_attempt_if_loop(self.call_id, 1)
        self.assertIsNone(ch)
        self.assertIsNone(agent)
        self.assertEqual(self.svc._active_attempts[self.call_id], "ch-new")
        self.assertEqual(self.svc._voicebot_attempt_agent_id[self.call_id], 42)
        self.assertEqual(self.svc._active_attempt_loop_gens[self.call_id], 2)

    def test_current_gen_pops_attempt(self):
        self.svc._active_attempts[self.call_id] = "ch-cur"
        self.svc._voicebot_attempt_agent_id[self.call_id] = 7
        self.svc._active_attempt_loop_gens[self.call_id] = 2

        ch, agent = self.svc._pop_voicebot_attempt_if_loop(self.call_id, 2)
        self.assertEqual(ch, "ch-cur")
        self.assertEqual(agent, 7)
        self.assertNotIn(self.call_id, self.svc._active_attempts)
        self.assertNotIn(self.call_id, self.svc._voicebot_attempt_agent_id)
        self.assertNotIn(self.call_id, self.svc._active_attempt_loop_gens)


class TestVoicebotAttemptOwnership(unittest.TestCase):
    def setUp(self):
        self.svc = _make_svc()
        self.call_id = "call-vb-2"
        self.svc.state_store.lock.return_value.__enter__ = MagicMock(return_value=None)
        self.svc.state_store.lock.return_value.__exit__ = MagicMock(return_value=False)

    def test_claim_and_restore_preserve_voicebot_agent_id(self):
        self.svc._active_attempts[self.call_id] = "ch-vb"
        self.svc._voicebot_attempt_agent_id[self.call_id] = 33
        self.svc._active_attempt_loop_gens[self.call_id] = 4

        claimed = self.svc._claim_attempt_for_timeout(self.call_id)

        self.assertEqual(claimed, ("ch-vb", 33, 4, True))
        self.assertNotIn(self.call_id, self.svc._active_attempts)
        self.assertNotIn(self.call_id, self.svc._voicebot_attempt_agent_id)
        self.assertNotIn(self.call_id, self.svc._active_attempt_loop_gens)

        self.svc._restore_attempt_slot(self.call_id, "ch-vb", 33, 4, True)
        self.assertEqual(self.svc._active_attempts[self.call_id], "ch-vb")
        self.assertEqual(self.svc._voicebot_attempt_agent_id[self.call_id], 33)
        self.assertEqual(self.svc._active_attempt_loop_gens[self.call_id], 4)
        self.assertNotIn(self.call_id, self.svc._active_attempt_agents)

    def test_stop_distribution_cleans_voicebot_attempt_agent_id(self):
        self.svc._active_attempts[self.call_id] = "ch-stop"
        self.svc._voicebot_attempt_agent_id[self.call_id] = 44
        self.svc._active_attempt_loop_gens[self.call_id] = 5

        self.svc.stop_distribution(
            self.call_id,
            cancel_timer=False,
            hangup_agent_channel=True,
            dequeue_waiting=False,
        )

        self.assertNotIn(self.call_id, self.svc._active_attempts)
        self.assertNotIn(self.call_id, self.svc._voicebot_attempt_agent_id)
        self.assertNotIn(self.call_id, self.svc._active_attempt_loop_gens)
        self.svc.ari_client.hangup_channel.assert_called_once_with("ch-stop")

    def test_handle_agent_answer_cleans_voicebot_attempt_agent_id(self):
        ctx = MagicMock()
        ctx.agent_id = None
        ctx.distribution_answer_accepted = False
        ctx.is_voicebot_transfer = False
        self.svc.state_store.get.return_value = ctx
        self.svc._active_attempts[self.call_id] = "ch-answer"
        self.svc._voicebot_attempt_agent_id[self.call_id] = 55
        self.svc._active_attempt_loop_gens[self.call_id] = 6

        handled = self.svc.handle_agent_answer(self.call_id, "ch-answer")

        self.assertTrue(handled)
        self.assertNotIn(self.call_id, self.svc._active_attempts)
        self.assertNotIn(self.call_id, self.svc._voicebot_attempt_agent_id)
        self.assertNotIn(self.call_id, self.svc._active_attempt_loop_gens)


class TestStartVoicebotBumpsLoopGen(unittest.TestCase):
    def test_source_contains_bump(self):
        src = inspect.getsource(DistributionService.start_voicebot_distribution)
        self.assertIn("_bump_loop_generation", src)
        self.assertIn("loop_gen", src)
        self.assertIn("stop_event.set()", src)
        self.assertIn("stop_event.clear()", src)


if __name__ == "__main__":
    unittest.main()
