"""Helpers HTTP hacia el backend Django/OMniLeads."""

from __future__ import annotations

from typing import Dict

from config import settings

INTERNAL_SECRET_HEADER = "X-OML-INTERNAL-SECRET"


def django_internal_headers() -> Dict[str, str]:
    """Header de autenticación interna compartida con api_app."""
    return {INTERNAL_SECRET_HEADER: getattr(settings, "OML_INTERNAL_SECRET", "") or ""}
