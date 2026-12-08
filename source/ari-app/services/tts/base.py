"""Contrato de síntesis TTS para Press-One."""

from __future__ import annotations

from typing import Optional, Protocol


class TtsSynthesizer(Protocol):
    """Puerto estable: Press-One no conoce el backend (Django / ElevenLabs / Google)."""

    def synthesize_field(
        self,
        campana_id: str,
        contacto_id: str,
        campo: str,
        call_id: str = "",
        texto: Optional[str] = None,
    ) -> Optional[str]:
        """
        Devuelve path Asterisk relativo (ej. oml/po_dyn_...) o None si falla.
        """
        ...

    def cleanup(self, audio_path: Optional[str]) -> None:
        """Borra audio efímero si aplica; no propaga errores."""
        ...


class NullTtsSynthesizer:
    """Backend no implementado / deshabilitado: siempre None → beep en Press-One."""

    def synthesize_field(
        self,
        campana_id: str,
        contacto_id: str,
        campo: str,
        call_id: str = "",
        texto: Optional[str] = None,
    ) -> Optional[str]:
        return None

    def cleanup(self, audio_path: Optional[str]) -> None:
        return None
