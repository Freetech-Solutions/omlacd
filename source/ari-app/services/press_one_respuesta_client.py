"""Cliente HTTP hacia api_app Press-One respuesta (append-only)."""

from __future__ import annotations

import logging
from typing import Any, Optional

import requests

from config import settings
from services.omnileads_http import django_internal_headers

logger = logging.getLogger(__name__)

RESPUESTA_PATH = "/api/v1/asterisk/press_one_respuesta/"
REQUEST_TIMEOUT_SECONDS = 3.0


class DjangoApiPressOneRespuestaClient:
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

    def registrar(
        self,
        *,
        campana_id: Any,
        pregunta_id: Any,
        dtmf: str,
        callid: str,
        config_id: Any = None,
        contacto_id: Any = None,
        calificacion_id: Any = None,
        opcion_id: Any = None,
    ) -> Optional[int]:
        """
        POST respuesta. Devuelve id o None si falla (nunca levanta).
        """
        url = f"{self.base_url}{RESPUESTA_PATH}"
        payload: dict[str, Any] = {
            "campana_id": campana_id,
            "pregunta_id": pregunta_id,
            "dtmf": str(dtmf),
            "callid": callid or "",
        }
        if config_id not in (None, ""):
            payload["config_id"] = config_id
        if contacto_id not in (None, ""):
            payload["contacto_id"] = contacto_id
        if calificacion_id not in (None, ""):
            payload["calificacion_id"] = calificacion_id
        if opcion_id not in (None, ""):
            payload["opcion_id"] = opcion_id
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
                    "PressOneRespuesta HTTP %s callid=%s body=%s",
                    resp.status_code,
                    callid,
                    (resp.text or "")[:200],
                )
                return None
            data = resp.json() if resp.content else {}
            rid = (data or {}).get("id")
            return int(rid) if rid is not None else None
        except requests.exceptions.Timeout:
            logger.warning(
                "PressOneRespuesta timeout callid=%s url=%s", callid, url
            )
            return None
        except requests.exceptions.RequestException as exc:
            logger.warning(
                "PressOneRespuesta error callid=%s: %s", callid, exc
            )
            return None
        except (TypeError, ValueError, AttributeError) as exc:
            logger.warning(
                "PressOneRespuesta parse error callid=%s: %s", callid, exc
            )
            return None
