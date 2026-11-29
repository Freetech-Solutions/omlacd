import os
import sys
import unittest
from types import SimpleNamespace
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

from router import AcDRouter  # noqa: E402


class TestThreeWayRouter(unittest.TestCase):
    def setUp(self):
        self.ari = MagicMock()
        self.ari.add_channel_to_bridge.return_value = True
        self.state_store = MagicMock()
        self.state_store.lock.return_value.__enter__ = MagicMock(return_value=None)
        self.state_store.lock.return_value.__exit__ = MagicMock(return_value=False)
        self.ctx = SimpleNamespace(other_channels=["existing-ch"])
        self.state_store.get.return_value = self.ctx
        self.router = AcDRouter(
            ari_client=self.ari,
            state_store=self.state_store,
            reporter=MagicMock(),
            handlers={},
        )

    def _event(self, args):
        return SimpleNamespace(
            args=args,
            channel=SimpleNamespace(id="leg-3way", dialplan=None),
        )

    def test_stasis_start_accepts_three_way_conf_leg(self):
        event = self._event(
            ["three_way_conf_leg:true", "bridge_id:br-1", "customer_id:call-1"]
        )

        self.router._handle_stasis_start(event)

        self.ari.add_channel_to_bridge.assert_called_once_with("br-1", "leg-3way")
        self.assertEqual(self.ctx.other_channels, ["existing-ch", "leg-3way"])

    def test_stasis_start_accepts_three_way_leg(self):
        event = self._event(
            ["three_way_leg:true", "bridge_id:br-1", "customer_id:call-1"]
        )

        self.router._handle_stasis_start(event)

        self.ari.add_channel_to_bridge.assert_called_once_with("br-1", "leg-3way")
        self.assertEqual(self.ctx.other_channels, ["existing-ch", "leg-3way"])


if __name__ == "__main__":
    unittest.main()
