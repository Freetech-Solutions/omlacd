import unittest
import os


CURRENT_DIR = os.path.dirname(os.path.abspath(__file__))
SOURCE_DIR = os.path.dirname(CURRENT_DIR)
ARI_APP_DIR = os.path.join(SOURCE_DIR, "ari-app")
CONFIG_PATH = os.path.join(ARI_APP_DIR, "config.py")
CAMPAIGN_PATH = os.path.join(ARI_APP_DIR, "handlers", "campaign.py")


class TestAmdNotsurePolicy(unittest.TestCase):
    def test_config_declares_both_notsure_flags(self):
        with open(CONFIG_PATH, "r", encoding="utf-8") as f:
            content = f.read()

        self.assertIn("AMD_ALLOW_NOTSURE_TO_AGENT: bool = Field(", content)
        self.assertIn("AMD_ALLOW_NOTSURE_TO_VOICEBOT: bool = Field(", content)
        self.assertIn("'AMD_ALLOW_NOTSURE_TO_AGENT'", content)
        self.assertIn("'AMD_ALLOW_NOTSURE_TO_VOICEBOT'", content)

    def test_campaign_has_notsure_policy_helper(self):
        with open(CAMPAIGN_PATH, "r", encoding="utf-8") as f:
            content = f.read()

        self.assertIn("def _is_amd_result_allowed_for_distribution(", content)
        self.assertIn('if normalized_status == "HUMAN":', content)
        self.assertIn('if normalized_status != "NOTSURE":', content)
        self.assertIn("if voicebot_enabled:", content)
        self.assertIn("settings.AMD_ALLOW_NOTSURE_TO_AGENT", content)
        self.assertIn("settings.AMD_ALLOW_NOTSURE_TO_VOICEBOT", content)

    def test_campaign_has_expected_policy_outcomes(self):
        with open(CAMPAIGN_PATH, "r", encoding="utf-8") as f:
            content = f.read()

        self.assertIn('return True, "human"', content)
        self.assertIn('return True, "notsure_agent_enabled"', content)
        self.assertIn('return True, "notsure_voicebot_enabled"', content)
        self.assertIn('return False, "notsure_agent_blocked"', content)
        self.assertIn('return False, "notsure_voicebot_blocked"', content)
        self.assertIn('return False, "non_human"', content)


if __name__ == "__main__":
    unittest.main()
