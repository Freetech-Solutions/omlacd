"""Factory de TtsSynthesizer según PRESSONE_TTS_BACKEND."""

from __future__ import annotations

import logging
from typing import Any, Optional

from config import settings
from services.tts.base import NullTtsSynthesizer
from services.tts.django_api import DjangoApiTtsSynthesizer

logger = logging.getLogger(__name__)

BACKEND_DJANGO_API = "django_api"


def get_tts_synthesizer(backend: Optional[str] = None) -> Any:
    """
    Devuelve implementación activa.
    Backends desconocidos (elevenlabs/google futuros) → NullTtsSynthesizer.
    """
    name = (backend or getattr(settings, "PRESSONE_TTS_BACKEND", None) or BACKEND_DJANGO_API)
    name = str(name).strip().lower()
    if name == BACKEND_DJANGO_API:
        return DjangoApiTtsSynthesizer()
    logger.info(
        "PRESSONE_TTS_BACKEND=%s no implementado; usando NullTtsSynthesizer",
        name,
    )
    return NullTtsSynthesizer()
