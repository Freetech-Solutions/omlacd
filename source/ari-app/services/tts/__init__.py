"""Síntesis TTS pluggable para Press-One (Django API ahora; providers futuros)."""

from services.tts.factory import get_tts_synthesizer
from services.tts.base import TtsSynthesizer

__all__ = ["TtsSynthesizer", "get_tts_synthesizer"]
