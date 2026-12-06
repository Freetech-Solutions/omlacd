"""AMD enablement en dial_pstn: hash AMD/amd + clave plana OML:CAMP:{id}:AMD."""

import os
import sys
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

from services.call_manager import CallActionService  # noqa: E402
from services.pending_dial_metadata import PendingDialMetadataStore  # noqa: E402
from constants import CallType  # noqa: E402


class TestDialPstnAmdFallback(unittest.TestCase):
    def setUp(self):
        self.mock_ari = MagicMock()
        self.mock_ari.originate_channel_op.return_value = {
            "ok": True,
            "data": {"id": "amd-ch-1"},
        }
        self.store = PendingDialMetadataStore(redis_client=None)
        self.redis = MagicMock()
        self.redis.hget.return_value = None
        self.redis.get.return_value = None
        self.redis.sismember.return_value = False
        self.route_validator = MagicMock()
        self.route_validator.next_pool_ani.return_value = None
        self.route_validator.get_trunk_callerid.return_value = "01177660010"
        self.service = CallActionService(
            ari_client=self.mock_ari,
            config={"ARI_APP": "test_app", "SIP_TRUNK": "TroncalSIP0"},
            pending_dial_store=self.store,
            route_validator=self.route_validator,
            redis_client=self.redis,
        )

    def _dial(self, camp_id="42"):
        return self.service.dial_pstn(
            number="1230012",
            related_call_id="rel-1",
            metadata={
                "call_type": CallType.DIALER_ID,
                "id_camp": camp_id,
                "id_customer": 7,
                "tel_customer": "1230012",
            },
            external_sip_trunk="TroncalSIP0",
            timeout=15,
        )

    def test_amd_from_hash_field(self):
        self.redis.hget.side_effect = lambda key, field: (
            b"true" if field == "AMD" else None
        )
        channel_id = self._dial()
        self.assertEqual(channel_id, "amd-ch-1")
        meta = self.store.get(channel_id)
        self.assertTrue(meta["amd"])

    def test_amd_from_lowercase_hash_field(self):
        def _hget(key, field):
            if field == "AMD":
                return None
            if field == "amd":
                return "1"
            return None

        self.redis.hget.side_effect = _hget
        channel_id = self._dial()
        meta = self.store.get(channel_id)
        self.assertTrue(meta["amd"])

    def test_amd_from_flat_key_fallback(self):
        self.redis.hget.return_value = None
        self.redis.get.side_effect = lambda key: (
            b"Yes" if key == "OML:CAMP:42:AMD" else None
        )
        channel_id = self._dial()
        meta = self.store.get(channel_id)
        self.assertTrue(meta["amd"])
        self.redis.get.assert_any_call("OML:CAMP:42:AMD")

    def test_amd_disabled_when_missing(self):
        channel_id = self._dial()
        meta = self.store.get(channel_id)
        self.assertFalse(meta["amd"])


if __name__ == "__main__":
    unittest.main()
