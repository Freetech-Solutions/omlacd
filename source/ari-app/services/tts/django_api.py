"""Cliente HTTP hacia api_app Press-One TTS (efímero)."""

from __future__ import annotations

import logging
from typing import Any, Optional

import requests

from config import settings
from services.omnileads_http import django_internal_headers

logger = logging.getLogger(__name__)

SYNTH_PATH = "/api/v1/asterisk/press_one_tts/"
CLEANUP_PATH = "/api/v1/asterisk/press_one_tts/cleanup/"
REQUEST_TIMEOUT_SECONDS = 5.0


class DjangoApiTtsSynthesizer:
    def __init__(
        self,
        base_url: Optional[str] = None,
        verify_ssl: Optional[bool] = None,
        timeout: float = REQUEST_TIMEOUT_SECONDS,
    ):
        if base_url:
            self.base_url = base_url.rstrip("/")
        else:
            proto = getattr(settings, "OMNILEADS_PROTOCOL", "http") or "http"
            host = getattr(settings, "OMNILEADS_HOSTNAME", "omlapp") or "omlapp"
            self.base_url = f"{proto}://{host}".rstrip("/")
        self.verify_ssl = (
            bool(getattr(settings, "OMNILEADS_VERIFY_SSL", False))
            if verify_ssl is None
            else verify_ssl
        )
        self.timeout = timeout

    def synthesize_field(
        self,
        campana_id: str,
        contacto_id: str,
        campo: str,
        call_id: str = "",
        texto: Optional[str] = None,
    ) -> Optional[str]:
        url = f"{self.base_url}{SYNTH_PATH}"
        payload: dict[str, Any] = {
            "campana_id": campana_id,
            "contacto_id": contacto_id,
            "campo": campo,
            "call_id": call_id or "",
        }
        if texto is not None:
            payload["texto"] = texto
        try:
            resp = requests.post(
                url,
                json=payload,
                headers=django_internal_headers(),
                timeout=self.timeout,
                verify=self.verify_ssl,
            )
            if resp.status_code != 200:
                logger.warning(
                    "DjangoApiTts synthesize HTTP %s campo=%s call_id=%s body=%s",
                    resp.status_code,
                    campo,
                    call_id,
                    (resp.text or "")[:200],
                )
                return None
            data = resp.json() if resp.content else {}
            audio = (data or {}).get("audio")
            if not audio:
                logger.warning(
                    "DjangoApiTts synthesize sin audio campo=%s call_id=%s",
                    campo,
                    call_id,
                )
                return None
            return str(audio)
        except requests.exceptions.Timeout:
            logger.warning(
                "DjangoApiTts synthesize timeout campo=%s call_id=%s url=%s",
                campo,
                call_id,
                url,
            )
            return None
        except requests.exceptions.RequestException as exc:
            logger.warning(
                "DjangoApiTts synthesize error campo=%s call_id=%s: %s",
                campo,
                call_id,
                exc,
            )
            return None

    def cleanup(self, audio_path: Optional[str]) -> None:
        if not audio_path:
            return
        url = f"{self.base_url}{CLEANUP_PATH}"
        try:
            requests.post(
                url,
                json={"audio": audio_path},
                headers=django_internal_headers(),
                timeout=self.timeout,
                verify=self.verify_ssl,
            )
        except requests.exceptions.RequestException as exc:
            logger.warning(
                "DjangoApiTts cleanup error audio=%s: %s", audio_path, exc
            )
