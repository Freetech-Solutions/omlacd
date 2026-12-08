"""
Verifica que los clientes HTTP hacia Django envían X-OML-INTERNAL-SECRET.
"""

import os
import sys
import unittest
from unittest.mock import MagicMock, patch

CURRENT_DIR = os.path.dirname(os.path.abspath(__file__))
SOURCE_DIR = os.path.dirname(CURRENT_DIR)
ARI_APP_DIR = os.path.join(SOURCE_DIR, "ari-app")
if ARI_APP_DIR not in sys.path:
    sys.path.insert(0, ARI_APP_DIR)

sys.modules.setdefault("redis", MagicMock())
sys.modules.setdefault("gearman", MagicMock())

from services.omnileads_http import INTERNAL_SECRET_HEADER, django_internal_headers  # noqa: E402
from services.backend_notifier import notify_call_blocked  # noqa: E402
from services.press_one_respuesta_client import DjangoApiPressOneRespuestaClient  # noqa: E402
from services.tts.django_api import DjangoApiTtsSynthesizer  # noqa: E402


SECRET = "acd-internal-test-secret"


class TestDjangoInternalHeaders(unittest.TestCase):

    @patch("services.omnileads_http.settings")
    def test_incluye_secret_configurado(self, mock_settings):
        mock_settings.OML_INTERNAL_SECRET = SECRET
        self.assertEqual(
            django_internal_headers(),
            {INTERNAL_SECRET_HEADER: SECRET},
        )

    @patch("services.omnileads_http.settings")
    def test_secret_ausente_envia_vacio(self, mock_settings):
        mock_settings.OML_INTERNAL_SECRET = ""
        self.assertEqual(
            django_internal_headers(),
            {INTERNAL_SECRET_HEADER: ""},
        )


class TestClientsSendInternalSecret(unittest.TestCase):

    @patch("services.backend_notifier.django_internal_headers", return_value={INTERNAL_SECRET_HEADER: SECRET})
    @patch("services.backend_notifier.requests.post")
    @patch("services.backend_notifier.settings")
    def test_notify_call_blocked_envia_header(self, mock_settings, mock_post, _headers):
        mock_settings.OMNILEADS_PROTOCOL = "http"
        mock_settings.OMNILEADS_HOSTNAME = "omlapp"
        mock_settings.OMNILEADS_VERIFY_SSL = False
        mock_post.return_value = MagicMock(status_code=200, raise_for_status=MagicMock())

        notify_call_blocked(agent_id=1, phone_number="351", campaign_id=2)

        kwargs = mock_post.call_args.kwargs
        self.assertEqual(kwargs["headers"][INTERNAL_SECRET_HEADER], SECRET)

    @patch("services.press_one_respuesta_client.django_internal_headers", return_value={INTERNAL_SECRET_HEADER: SECRET})
    @patch("services.press_one_respuesta_client.requests.post")
    def test_respuesta_client_envia_header(self, mock_post, _headers):
        mock_post.return_value = MagicMock(
            status_code=200,
            content=b'{"id": 9}',
            json=MagicMock(return_value={"id": 9}),
        )
        client = DjangoApiPressOneRespuestaClient(base_url="http://omlapp", verify_ssl=False)
        self.assertEqual(
            client.registrar(campana_id=1, pregunta_id=2, dtmf="1", callid="1.1"),
            9,
        )
        self.assertEqual(
            mock_post.call_args.kwargs["headers"][INTERNAL_SECRET_HEADER],
            SECRET,
        )

    @patch("services.tts.django_api.django_internal_headers", return_value={INTERNAL_SECRET_HEADER: SECRET})
    @patch("services.tts.django_api.requests.post")
    def test_tts_synthesize_y_cleanup_envian_header(self, mock_post, _headers):
        mock_post.return_value = MagicMock(
            status_code=200,
            content=b'{"audio": "oml/po_dyn_x"}',
            json=MagicMock(return_value={"audio": "oml/po_dyn_x"}),
        )
        client = DjangoApiTtsSynthesizer(base_url="http://omlapp", verify_ssl=False)

        audio = client.synthesize_field("1", "2", "nombre", call_id="c1", texto="hola")
        self.assertEqual(audio, "oml/po_dyn_x")
        self.assertEqual(
            mock_post.call_args.kwargs["headers"][INTERNAL_SECRET_HEADER],
            SECRET,
        )

        client.cleanup(audio)
        self.assertEqual(
            mock_post.call_args.kwargs["headers"][INTERNAL_SECRET_HEADER],
            SECRET,
        )


if __name__ == "__main__":
    unittest.main()
