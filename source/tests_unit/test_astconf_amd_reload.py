"""
Tests del worker astconf: escritura y reload de oml_amd.conf.
"""
import logging
import os
import sys
from unittest.mock import MagicMock

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'workers'))

import astconf as astconf_mod  # noqa: E402
from astconf import RegenerarConfiguracion  # noqa: E402


@pytest.fixture
def regenerar(tmp_path, monkeypatch):
    conf_dir = tmp_path / "astconf"
    sounds_dir = tmp_path / "sounds"
    conf_dir.mkdir()
    sounds_dir.mkdir()

    monkeypatch.setattr(astconf_mod, "CONF_FILES_PATH", str(conf_dir) + "/")
    monkeypatch.setattr(astconf_mod, "ASTERISK_SOUND_FILES", str(sounds_dir) + "/")
    monkeypatch.setattr(
        astconf_mod, "CUSTOM_AUDIO_FILES_PATH", str(sounds_dir / "oml") + "/"
    )
    monkeypatch.setattr(
        astconf_mod, "MOH_AUDIO_FILES_PATH", str(sounds_dir / "moh") + "/"
    )

    regen = RegenerarConfiguracion(logging.getLogger("test_astconf_amd"))
    regen.ari = MagicMock()
    regen.ari.reload_module.return_value = True
    return regen, conf_dir


def _run_ops(regen, ops):
    regen._json_string_a_lista = MagicMock(return_value=ops)
    regen.procesa_stream("ignored")


def test_oml_amd_conf_writes_file_and_reloads_app_amd(regenerar):
    regen, conf_dir = regenerar
    content = (
        "initial_silence = 2500\n"
        "greeting = 1500\n"
        "after_greeting_silence = 800\n"
        "total_analysis_time = 4500\n"
        "min_word_length = 100\n"
        "between_words_silence = 50\n"
        "maximum_number_of_words = 3\n"
        "silence_threshold = 256\n"
        "maximum_word_length = 3000\n"
    )

    _run_ops(
        regen,
        [
            {
                "archivo": "oml_amd.conf",
                "type": "CONF_FILE",
                "content": content,
                "stream_id": 1,
            }
        ],
    )

    amd_conf = conf_dir / "oml_amd.conf"
    assert amd_conf.is_file()
    assert amd_conf.read_text(encoding="utf-8") == content
    regen.ari.reload_module.assert_called_once_with(regen.RELOAD_APP_AMD)
