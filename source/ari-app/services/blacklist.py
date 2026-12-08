"""
Consulta de Lista Robinson / DNC (OML:BLACKLIST).

Fuente de verdad runtime: set Redis `OML:BLACKLIST` poblado por Django
(BlacklistFamily). El dialer predictivo ya filtra antes de originar; este
módulo es el choke point del ACD para manual, progressive y segunda pierna PSTN.
"""

from __future__ import annotations

import logging
from typing import Any, Optional

logger = logging.getLogger(__name__)

BLACKLIST_KEY = "OML:BLACKLIST"
BLACKLIST_BLOCK_REASON = (
    "El número está en la lista Robinson (blacklist) y no puede ser llamado."
)


def is_phone_blacklisted(
    redis_client: Any,
    phone_number: Optional[str],
    *,
    fail_closed: bool = True,
) -> bool:
    """
    True si el teléfono está en OML:BLACKLIST (o si no se puede consultar y
    fail_closed=True).

    Args:
        redis_client: Cliente Redis (decode_responses indiferente).
        phone_number: Número a verificar (sin prepend de ruta).
        fail_closed: Si Redis falta o falla, bloquear (True) o permitir (False).
    """
    if phone_number is None:
        return False
    phone = str(phone_number).strip()
    if not phone:
        return False

    if redis_client is None:
        logger.error(
            "Blacklist check: redis_client ausente; fail_closed=%s (number=%s)",
            fail_closed,
            phone,
        )
        return bool(fail_closed)

    try:
        member = redis_client.sismember(BLACKLIST_KEY, phone)
        if isinstance(member, bool):
            blocked = member
        elif isinstance(member, (int, float)):
            blocked = member != 0
        elif isinstance(member, bytes):
            blocked = member.decode("utf-8", errors="ignore").strip() in ("1", "true", "True")
        elif isinstance(member, str):
            blocked = member.strip() in ("1", "true", "True")
        else:
            logger.error(
                "Blacklist check: respuesta inesperada de sismember (%r); "
                "fail_closed=%s (number=%s)",
                member,
                fail_closed,
                phone,
            )
            return bool(fail_closed)
        if blocked:
            logger.warning("BLOCKED: phone %s is in %s", phone, BLACKLIST_KEY)
        return blocked
    except Exception as exc:
        logger.error(
            "Blacklist check error for %s: %s; fail_closed=%s",
            phone,
            exc,
            fail_closed,
            exc_info=True,
        )
        return bool(fail_closed)
