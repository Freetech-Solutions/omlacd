"""
Tests DNC / Lista Robinson (OML:BLACKLIST) en DialingService y dial_pstn.
"""

import os
import sys
import unittest
from unittest.mock import MagicMock, patch

os.environ.setdefault("ARI_USER", "test")
os.environ.setdefault("ARI_PASSWORD", "test")
os.environ.setdefault("ARI_APP", "test_app")
os.environ.setdefault("ARI_URL", "http://127.0.0.1:8088")
os.environ.setdefault("REDIS_URL", "redis://127.0.0.1:6379/0")

CURRENT_DIR = os.path.dirname(os.path.abspath(__file__))
SOURCE_DIR = os.path.dirname(CURRENT_DIR)
ARI_APP_DIR = os.path.join(SOURCE_DIR, "ari-app")
if ARI_APP_DIR not in sys.path:
    sys.path.insert(0, ARI_APP_DIR)

try:
    import redis  # noqa: F401
except ImportError:
    mock_redis = MagicMock()
    mock_redis.exceptions = MagicMock()
    mock_redis.exceptions.RedisError = Exception
    sys.modules["redis"] = mock_redis
    sys.modules["redis.exceptions"] = mock_redis.exceptions

sys.modules.setdefault("gearman", MagicMock())

from services.blacklist import BLACKLIST_KEY, is_phone_blacklisted  # noqa: E402
from services.call_manager import CallActionService, is_valid_pstn_number  # noqa: E402
from services.dialing_service import DialingService  # noqa: E402


class TestIsPhoneBlacklisted(unittest.TestCase):
    def test_member_true(self):
        redis_client = MagicMock()
        redis_client.sismember.return_value = True
        self.assertTrue(is_phone_blacklisted(redis_client, "3511111111"))
        redis_client.sismember.assert_called_once_with(BLACKLIST_KEY, "3511111111")

    def test_member_false(self):
        redis_client = MagicMock()
        redis_client.sismember.return_value = False
        self.assertFalse(is_phone_blacklisted(redis_client, "3511111111"))

    def test_redis_error_fail_closed(self):
        redis_client = MagicMock()
        redis_client.sismember.side_effect = RuntimeError("redis down")
        self.assertTrue(is_phone_blacklisted(redis_client, "3511111111", fail_closed=True))
        self.assertFalse(is_phone_blacklisted(redis_client, "3511111111", fail_closed=False))

    def test_missing_redis_fail_closed(self):
        self.assertTrue(is_phone_blacklisted(None, "3511111111", fail_closed=True))
        self.assertFalse(is_phone_blacklisted(None, "3511111111", fail_closed=False))


class TestDialingServiceBlacklist(unittest.TestCase):
    def setUp(self):
        self.mock_call_service = MagicMock()
        self.mock_agent_status_service = MagicMock()
        self.mock_ari_client = MagicMock()
        self.mock_redis = MagicMock()
        self.mock_route_validator = MagicMock()

        self.mock_redis.set.return_value = True
        self.mock_redis.sismember.return_value = False
        self.mock_agent_status_service.get_sip.return_value = "SIP/1001"
        self.mock_agent_status_service.try_reserve_for_distribution.return_value = True
        self.mock_route_validator.validate_route.return_value = (True, "", None)
        self.mock_route_validator.get_sip_trunk.return_value = "SIP_TRUNK"
        self.mock_call_service.dial_agent_with_headers.return_value = "channel-1"
        self.mock_call_service.dial_pstn.return_value = "pstn-1"

        self.dialing_service = DialingService(
            call_service=self.mock_call_service,
            agent_status_service=self.mock_agent_status_service,
            route_validator=self.mock_route_validator,
            ari_client=self.mock_ari_client,
            redis_client=self.mock_redis,
            reporter=None,
        )

    @patch("services.dialing_service.notify_call_blocked")
    def test_dial_to_agent_blocks_blacklisted_number(self, mock_notify):
        self.mock_redis.sismember.return_value = True
        payload = {
            "command": "dial",
            "number": "3519999999",
            "campaign_id": 5,
            "contact_id": 14,
            "agent_id": 42,
            "metadata": {"channel_type": "to_pstn", "call_type": "1"},
        }
        result = self.dialing_service.dial_to_agent(data=payload)
        self.assertIsNone(result)
        self.mock_call_service.dial_agent_with_headers.assert_not_called()
        mock_notify.assert_called_once()
        self.assertEqual(mock_notify.call_args.kwargs["agent_id"], 42)
        self.assertEqual(mock_notify.call_args.kwargs["phone_number"], "3519999999")

    def test_dial_to_agent_allows_clean_number(self):
        payload = {
            "command": "dial",
            "number": "3511111111",
            "campaign_id": 5,
            "contact_id": 14,
            "agent_id": 42,
        }
        result = self.dialing_service.dial_to_agent(data=payload)
        self.assertEqual(result, "channel-1")
        self.mock_call_service.dial_agent_with_headers.assert_called_once()

    def test_dial_to_agent_skips_blacklist_for_agent_destination(self):
        self.mock_redis.sismember.return_value = True
        payload = {
            "command": "dial",
            "number": "99",
            "campaign_id": 0,
            "contact_id": 0,
            "agent_id": 42,
            "metadata": {"channel_type": "to_agent", "call_type": "5"},
        }
        result = self.dialing_service.dial_to_agent(data=payload)
        self.assertEqual(result, "channel-1")
        self.mock_redis.sismember.assert_not_called()

    def test_dial_to_pstn_blocks_blacklisted_number(self):
        self.mock_redis.sismember.return_value = True
        payload = {
            "command": "dial",
            "number": "3519999999",
            "campaign_id": 5,
            "contact_id": 14,
        }
        result = self.dialing_service.dial_to_pstn(data=payload)
        self.assertIsNone(result)
        self.mock_call_service.dial_pstn.assert_not_called()

    @patch("services.dialing_service.notify_call_blocked")
    def test_dial_predictive_blocks_blacklisted_number(self, _mock_notify):
        self.mock_redis.sismember.return_value = True
        payload = {
            "command": "dial_to_omlagent",
            "number": "3519999999",
            "phone_number": "3519999999",
            "campaign_id": 5,
            "contact_id": 14,
            "agent_id": 42,
        }
        with patch("services.dialing_service.check_command_idempotency", return_value=False):
            result = self.dialing_service.dial_predictive(data=payload)
        self.assertIsNone(result)
        self.mock_call_service.dial_agent_with_headers.assert_not_called()


class TestDialPstnBlacklist(unittest.TestCase):
    def test_dial_pstn_blocks_when_tel_customer_blacklisted(self):
        redis_client = MagicMock()
        redis_client.sismember.return_value = True
        ari = MagicMock()
        service = CallActionService(
            ari_client=ari,
            config={"ARI_APP": "oml_acd", "SIP_TRUNK": "SBC"},
            redis_client=redis_client,
        )
        channel_id = service.dial_pstn(
            number="0" + "3519999999",
            related_call_id="call-1",
            metadata={
                "id_camp": "3",
                "id_customer": "9",
                "tel_customer": "3519999999",
                "id_agent": "1004",
                "call_type": 1,
            },
        )
        self.assertIsNone(channel_id)
        ari.originate_channel_op.assert_not_called()
        redis_client.sismember.assert_called_once_with(BLACKLIST_KEY, "3519999999")


class TestPstnNumberValidation(unittest.TestCase):
    def test_is_valid_pstn_number(self):
        self.assertTrue(is_valid_pstn_number("3511111111"))
        self.assertTrue(is_valid_pstn_number("+5491144556677"))
        self.assertTrue(is_valid_pstn_number("*123#"))
        for bad in ("1234@evil", "1234;transport=tcp", "PJSIP/1001", "", "1234 5678", "1234\r\nX-A:1"):
            self.assertFalse(is_valid_pstn_number(bad), f"Expected invalid for {bad!r}")

    def test_dial_pstn_rejects_malicious_number_before_originate(self):
        ari = MagicMock()
        service = CallActionService(
            ari_client=ari,
            config={"ARI_APP": "oml_acd", "SIP_TRUNK": "SBC"},
            redis_client=None,
        )
        channel_id = service.dial_pstn(
            number="123456@otrotrunk",
            related_call_id="call-1",
            metadata={"id_camp": "0", "tel_customer": "123456@otrotrunk"},
        )
        self.assertIsNone(channel_id)
        ari.originate_channel_op.assert_not_called()

    def test_dial_to_agent_rejects_malicious_external_number(self):
        mock_call_service = MagicMock()
        mock_agent_status_service = MagicMock()
        mock_ari_client = MagicMock()
        mock_redis = MagicMock()
        mock_redis.set.return_value = True
        mock_redis.sismember.return_value = False
        mock_route_validator = MagicMock()
        svc = DialingService(
            call_service=mock_call_service,
            agent_status_service=mock_agent_status_service,
            route_validator=mock_route_validator,
            ari_client=mock_ari_client,
            redis_client=mock_redis,
            reporter=None,
        )
        result = svc.dial_to_agent(data={
            "command": "dial",
            "number": "123456@evil.trunk",
            "campaign_id": 0,
            "contact_id": 0,
            "agent_id": 42,
            "metadata": {"channel_type": "to_pstn", "call_type": "4"},
        })
        self.assertIsNone(result)
        mock_call_service.dial_agent_with_headers.assert_not_called()


if __name__ == "__main__":
    unittest.main()
