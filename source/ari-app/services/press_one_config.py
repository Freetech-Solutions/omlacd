"""
Lectura Redis Press-One (OML:CAMP PRESSONE + OML:PRESSONE:{id} JSON).

Activo cuando OML:CAMP:{id} tiene PRESSONE=1.
"""

from __future__ import annotations

import json
import logging
from typing import Any, Dict, Optional

import redis

from constants import RedisKeys

logger = logging.getLogger(__name__)


def _decode(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="replace")
    return str(value)


def is_press_one_campaign(redis_client: redis.Redis, id_camp: str) -> bool:
    """True si OML:CAMP:{id} tiene PRESSONE=1."""
    if not redis_client or not id_camp:
        return False
    try:
        raw = redis_client.hget(RedisKeys.campaign_config(str(id_camp)), "PRESSONE")
    except Exception:
        logger.exception(
            "is_press_one_campaign: error leyendo PRESSONE campana=%s", id_camp
        )
        return False
    return _decode(raw).strip() == "1"


def fetch_press_one_json(
    redis_client: redis.Redis, id_camp: str
) -> Optional[Dict[str, Any]]:
    """
    Devuelve el dict del field JSON de OML:PRESSONE:{id}, o None si falta/inválido.
    """
    if not redis_client or not id_camp:
        return None
    key = RedisKeys.press_one_config(str(id_camp))
    try:
        raw = redis_client.hget(key, "JSON")
    except Exception:
        logger.exception(
            "fetch_press_one_json: error Redis key=%s", key
        )
        return None
    if raw is None or raw == "":
        logger.warning("fetch_press_one_json: sin JSON en %s", key)
        return None
    text = _decode(raw)
    try:
        data = json.loads(text)
    except (TypeError, ValueError):
        logger.warning("fetch_press_one_json: JSON inválido en %s", key)
        return None
    if not isinstance(data, dict):
        logger.warning("fetch_press_one_json: payload no es dict en %s", key)
        return None
    return data


def pressone_poc_should_run(
    id_camp: str,
    redis_client: Optional[redis.Redis],
) -> bool:
    """True si la campaña tiene PRESSONE=1 en Redis."""
    if not redis_client or not id_camp:
        return False
    return is_press_one_campaign(redis_client, str(id_camp))
