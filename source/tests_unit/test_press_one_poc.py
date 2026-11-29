"""
Tests PoC Press-One: gate off/on, DTMF agentes/finalizar, JSON inválido.
"""

import json
import os
import sys
import unittest
from unittest.mock import MagicMock, patch

os.environ.setdefault("ARI_USER", "test")
os.environ.setdefault("ARI_PASSWORD", "test")
os.environ.setdefault("ARI_APP", "oml_acd")
os.environ.setdefault("ARI_URL", "http://127.0.0.1:7088")
os.environ.setdefault("REDIS_URL", "redis://127.0.0.1:6379/0")

sys.modules.setdefault("gearman", MagicMock())
sys.modules.setdefault("redis", MagicMock())
sys.modules.setdefault("redis.exceptions", MagicMock())
sys.modules["redis"].exceptions.RedisError = Exception
sys.modules.setdefault("requests", MagicMock())
sys.modules.setdefault("requests.exceptions", MagicMock())
sys.modules.setdefault("requests.adapters", MagicMock())

try:
    from pydantic import BaseModel as _RealBaseModel  # noqa: F401
    _USE_REAL_PYDANTIC = True
except ImportError:
    _USE_REAL_PYDANTIC = False

    class _MockBaseModel(object):
        def __init__(self, **kwargs):
            for k, v in kwargs.items():
                setattr(self, k, v)

        def model_dump_json(self):
            return json.dumps(
                {k: v for k, v in self.__dict__.items() if not k.startswith("_")}
            )

        @classmethod
        def model_validate_json(cls, json_data):
            data = json.loads(json_data) if isinstance(json_data, (str, bytes)) else json_data
            return cls(**data)

        def model_copy(self, update=None):
            data = dict(self.__dict__)
            if update:
                data.update(update)
            return type(self)(**data)

    _mock_pydantic = MagicMock()
    _mock_pydantic.BaseModel = _MockBaseModel
    _mock_pydantic.ConfigDict = dict
    _mock_pydantic.Field = lambda default=None, **kwargs: default
    _mock_pydantic.model_validator = lambda *args, **kwargs: (lambda fn: fn)
    sys.modules["pydantic"] = _mock_pydantic

_config = MagicMock()
_config.settings.NODE_ID = "test-node"
_config.settings.REDIS_URL = "redis://localhost:6379/0"
_config.settings.REDIS_LOCK_TIMEOUT = 30
_config.settings.REDIS_LOCK_BLOCKING_TIMEOUT = 15
_config.settings.DEFAULT_ORIGINATE_TIMEOUT = 30
_config.settings.ORIGINATE_SAFETY_MARGIN_SEC = 2
_config.settings.ARI_APP = "oml_acd"
_config.settings.MAX_OVERFLOW_HOPS = 5
_config.settings.SHORTCALL_DURATION_THRESHOLD_SEC = 5
sys.modules["config"] = _config

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "ari-app"))

from concurrent.futures import Future

from handlers.campaign import ProgressiveCampaignHandler  # noqa: E402
from handlers.press_one import (  # noqa: E402
    ACCION_AGENTES,
    ACCION_FINALIZAR,
    PressOneHandler,
)


class _SyncExecutor(object):
    """Ejecuta submit() en el hilo actual (tests deterministas con TTS offload)."""

    def submit(self, fn, *args, **kwargs):
        fut = Future()
        try:
            fut.set_result(fn(*args, **kwargs))
        except Exception as exc:
            fut.set_exception(exc)
        return fut


class _DeferredExecutor(object):
    """Captura jobs submit() para ejecutarlos manualmente y simular TTS tardío."""

    def __init__(self):
        self.jobs = []

    def submit(self, fn, *args, **kwargs):
        fut = Future()
        self.jobs.append((fn, args, kwargs, fut))
        return fut

    def run_next(self):
        fn, args, kwargs, fut = self.jobs.pop(0)
        try:
            fut.set_result(fn(*args, **kwargs))
        except Exception as exc:
            fut.set_exception(exc)
        return fut

from services.press_one_config import (  # noqa: E402
    fetch_press_one_json,
    is_press_one_campaign,
    pressone_poc_should_run,
)
from services.tts.base import NullTtsSynthesizer  # noqa: E402
from services.tts.django_api import DjangoApiTtsSynthesizer  # noqa: E402
from services.tts.factory import get_tts_synthesizer  # noqa: E402


def _sample_config(pregunta_id=10):
    return {
        "campana_id": 14,
        "config_id": 1,
        "audio_inicial": {
            "modo": 2,
            "audio": None,
            "segmentos": [{"tipo": "fijo", "texto": "Hola", "audio": None}],
        },
        "audio_final": {
            "modo": 2,
            "audio": None,
            "segmentos": [{"tipo": "fijo", "texto": "Adios", "audio": None}],
        },
        "pregunta_raiz_id": pregunta_id,
        "preguntas": {
            str(pregunta_id): {
                "id": pregunta_id,
                "nombre": "Q1",
                "timeout": 5,
                "max_reintentos": 1,
                "audio": {
                    "modo": 2,
                    "audio": None,
                    "segmentos": [{"tipo": "fijo", "texto": "Opcion?", "audio": None}],
                },
                "opciones": {
                    "1": {
                        "dtmf": "1",
                        "accion": ACCION_FINALIZAR,
                        "calificacion_id": 55,
                    },
                    "2": {
                        "dtmf": "2",
                        "accion": ACCION_AGENTES,
                        "calificacion_id": 56,
                    },
                },
            }
        },
    }


class TestPressOneConfigHelpers(unittest.TestCase):
    def test_is_press_one_true(self):
        redis = MagicMock()
        redis.hget.return_value = b"1"
        self.assertTrue(is_press_one_campaign(redis, "14"))

    def test_is_press_one_false(self):
        redis = MagicMock()
        redis.hget.return_value = b"0"
        self.assertFalse(is_press_one_campaign(redis, "14"))

    def test_fetch_json_ok(self):
        redis = MagicMock()
        payload = {"campana_id": 14}
        redis.hget.return_value = json.dumps(payload)
        self.assertEqual(fetch_press_one_json(redis, "14"), payload)

    def test_fetch_json_invalid(self):
        redis = MagicMock()
        redis.hget.return_value = "{not-json"
        self.assertIsNone(fetch_press_one_json(redis, "14"))

    def test_gate_requires_redis_flag(self):
        redis = MagicMock()
        redis.hget.return_value = b"1"
        self.assertTrue(pressone_poc_should_run("14", redis))
        redis.hget.return_value = b"0"
        self.assertFalse(pressone_poc_should_run("14", redis))
        self.assertFalse(pressone_poc_should_run("14", None))
        self.assertFalse(pressone_poc_should_run("", redis))


class TestPressOneGateInProgressive(unittest.TestCase):
    def setUp(self):
        self.ari = MagicMock()
        self.store = MagicMock()
        self.ctx = MagicMock()
        self.ctx.bridge_id = "br-1"
        self.store.get.return_value = self.ctx
        self.store.lock.return_value.__enter__ = MagicMock(return_value=None)
        self.store.lock.return_value.__exit__ = MagicMock(return_value=False)
        self.po = MagicMock()
        self.handler = ProgressiveCampaignHandler(
            ari_client=self.ari,
            state_store=self.store,
            reporter=MagicMock(),
            call_service=MagicMock(),
            distribution_service=MagicMock(),
            redis_client=MagicMock(),
            press_one_handler=self.po,
        )
        self.cfg = {
            "welcome_sound": None,
            "moh_sound": None,
            "max_wait_time": 60,
            "strategy": "fewestcalls",
            "ring_timeout": 15,
            "voicebot": False,
        }

    def _start(self):
        self.handler._start_progressive_distribution(
            channel_id="pstn-1",
            bridge_id="br-1",
            call_id="call-po",
            uniqueid="uq-1",
            id_camp=14,
            progressive_data={"id_customer": 1, "tel_customer": "555"},
            campaign_cfg=self.cfg,
            context_already_registered=True,
        )

    def test_gate_off_does_not_start_press_one(self):
        with patch(
            "handlers.campaign.pressone_poc_should_run", return_value=False
        ) as gate, patch(
            "handlers.campaign.start_welcome_or_continue", return_value=False
        ), patch.object(
            self.handler, "_begin_dialer_queue_hold_and_distribute"
        ) as begin:
            self._start()
        gate.assert_called()
        self.po.start.assert_not_called()
        begin.assert_called_once()

    def test_gate_on_starts_press_one_skips_welcome(self):
        with patch(
            "handlers.campaign.pressone_poc_should_run", return_value=True
        ), patch(
            "handlers.campaign.start_welcome_or_continue"
        ) as welcome, patch.object(
            self.handler, "_begin_dialer_queue_hold_and_distribute"
        ) as begin:
            self._start()
        self.po.start.assert_called_once()
        welcome.assert_not_called()
        begin.assert_not_called()


class TestPressOneHandlerFlow(unittest.TestCase):
    def setUp(self):
        self.ari = MagicMock()
        self.ari.play_media.return_value = {"id": "pb-1"}
        self.store = MagicMock()
        self.resume = MagicMock()
        self.hangup = MagicMock()
        self.redis = MagicMock()
        self.respuesta_client = MagicMock()
        self.handler = PressOneHandler(
            ari_client=self.ari,
            state_store=self.store,
            redis_client=self.redis,
            on_resume_agents=self.resume,
            on_hangup_pstn=self.hangup,
            respuesta_client=self.respuesta_client,
        )
        self.handler._io_executor = _SyncExecutor()
        self.deferred = {
            "channel_id": "pstn-1",
            "id_camp": "14",
            "bridge_id": "br-1",
            "progressive_data": {"id_customer": "99"},
        }

    def _start_with_config(self, config):
        with patch(
            "handlers.press_one.fetch_press_one_json", return_value=config
        ):
            self.handler.start("call-1", self.deferred)

    def test_invalid_json_hangup_no_raise(self):
        with patch(
            "handlers.press_one.fetch_press_one_json", return_value=None
        ):
            self.handler.start("call-bad", self.deferred)
        self.hangup.assert_called_once_with("call-bad", "pstn-1")
        self.assertFalse(self.handler.is_active("call-bad"))

    def test_dtmf_agentes_resumes(self):
        self._start_with_config(_sample_config())
        # finish welcome segment → question → finish question → wait DTMF
        self.handler.on_playback_finished("call-1")
        self.handler.on_playback_finished("call-1")
        self.assertTrue(self.handler.is_active("call-1"))
        self.handler.on_dtmf("call-1", "2")
        self.resume.assert_called_once()
        args = self.resume.call_args[0]
        self.assertEqual(args[0], "call-1")
        self.assertEqual(args[1]["channel_id"], "pstn-1")
        self.assertFalse(self.handler.is_active("call-1"))
        self.respuesta_client.registrar.assert_called_once()
        kwargs = self.respuesta_client.registrar.call_args.kwargs
        self.assertEqual(str(kwargs["campana_id"]), "14")
        self.assertEqual(kwargs["pregunta_id"], 10)
        self.assertEqual(kwargs["dtmf"], "2")
        self.assertEqual(kwargs["callid"], "call-1")
        self.assertEqual(kwargs["contacto_id"], "99")
        self.assertEqual(kwargs["calificacion_id"], 56)

    def test_dtmf_finalizar_hangup_after_goodbye(self):
        self._start_with_config(_sample_config())
        self.handler.on_playback_finished("call-1")  # welcome done → question
        self.handler.on_playback_finished("call-1")  # question done → DTMF
        self.handler.on_dtmf("call-1", "1")
        self.respuesta_client.registrar.assert_called_once()
        # goodbye playback started
        self.assertTrue(self.handler.is_active("call-1"))
        self.handler.on_playback_finished("call-1")  # goodbye done → hangup
        self.hangup.assert_called()
        self.assertFalse(self.handler.is_active("call-1"))

    def test_dtmf_invalido_no_persiste(self):
        self._start_with_config(_sample_config())
        self.handler.on_playback_finished("call-1")
        self.handler.on_playback_finished("call-1")
        self.handler.on_dtmf("call-1", "9")
        self.respuesta_client.registrar.assert_not_called()

    def test_persist_fallo_no_rompe_flujo(self):
        self.respuesta_client.registrar.side_effect = RuntimeError("boom")
        self._start_with_config(_sample_config())
        self.handler.on_playback_finished("call-1")
        self.handler.on_playback_finished("call-1")
        self.handler.on_dtmf("call-1", "2")
        self.resume.assert_called_once()
        self.assertFalse(self.handler.is_active("call-1"))

    def test_play_media_none_avanza_y_arma_dtmf(self):
        """play_media→None (HTTP ARI) no deja la sesión muerta: avanza y arma timer."""
        self.ari.play_media.return_value = None
        self._start_with_config(_sample_config())
        # welcome play falló → avanzó a question; question play falló → _arm_dtmf
        self.assertTrue(self.handler.is_active("call-1"))
        sess = self.handler._sessions["call-1"]
        self.assertEqual(sess.phase, "question")
        self.assertTrue(sess.waiting_dtmf)
        self.assertIsNotNone(sess.dtmf_timer)
        sess.dtmf_timer.cancel()

    def test_play_media_none_en_goodbye_hangup(self):
        self._start_with_config(_sample_config())
        self.handler.on_playback_finished("call-1")
        self.handler.on_playback_finished("call-1")
        self.ari.play_media.return_value = None
        self.handler.on_dtmf("call-1", "1")
        # goodbye play falló → on_playback_finished → hangup
        self.hangup.assert_called()
        self.assertFalse(self.handler.is_active("call-1"))

    def test_barge_in_durante_pregunta_detiene_playback(self):
        self._start_with_config(_sample_config())
        self.handler.on_playback_finished("call-1")  # welcome → empieza pregunta
        sess = self.handler._sessions["call-1"]
        self.assertEqual(sess.phase, "question")
        self.assertFalse(sess.waiting_dtmf)
        pb_id = sess.playback_id
        self.assertIsNotNone(pb_id)

        self.assertTrue(self.handler.on_dtmf("call-1", "2"))
        self.ari.stop_playback.assert_called_once_with(pb_id)
        self.resume.assert_called_once()
        self.assertFalse(self.handler.is_active("call-1"))

    def test_barge_in_durante_welcome_aplica_dtmf(self):
        self._start_with_config(_sample_config())
        sess = self.handler._sessions["call-1"]
        self.assertEqual(sess.phase, "welcome")
        pb_id = sess.playback_id

        self.assertTrue(self.handler.on_dtmf("call-1", "1"))
        self.ari.stop_playback.assert_called_once_with(pb_id)
        # goodbye arrancó (accion finalizar)
        self.assertTrue(self.handler.is_active("call-1"))
        self.assertEqual(self.handler._sessions["call-1"].phase, "goodbye")

    def test_accion_timeout_malformados_no_tumba_event_loop(self):
        from handlers.press_one import _safe_float, _safe_int

        self.assertEqual(_safe_int("nope", 0), 0)
        self.assertEqual(_safe_int(None, 3), 3)
        self.assertEqual(_safe_float("x", 5.0), 5.0)

        cfg = _sample_config()
        cfg["preguntas"]["10"]["timeout"] = "bad"
        cfg["preguntas"]["10"]["max_reintentos"] = {"x": 1}
        cfg["preguntas"]["10"]["opciones"]["1"]["accion"] = "not-int"
        self._start_with_config(cfg)
        self.handler.on_playback_finished("call-1")
        self.handler.on_playback_finished("call-1")
        # accion inválida → default 0 → hangup (accion no soportada)
        self.handler.on_dtmf("call-1", "1")
        self.hangup.assert_called()


class TestPressOneDynamicTts(unittest.TestCase):
    def setUp(self):
        self.ari = MagicMock()
        self.ari.play_media.return_value = {"id": "pb-1"}
        self.tts = MagicMock()
        self.handler = PressOneHandler(
            ari_client=self.ari,
            state_store=MagicMock(),
            redis_client=MagicMock(),
            on_resume_agents=MagicMock(),
            on_hangup_pstn=MagicMock(),
            tts_synthesizer=self.tts,
        )
        self.handler._io_executor = _SyncExecutor()
        self.deferred = {
            "channel_id": "pstn-1",
            "id_camp": "14",
            "progressive_data": {"id_customer": "1105"},
        }

    def test_dynamic_campo_uses_synthesizer(self):
        self.tts.synthesize_field.return_value = "oml/po_dyn_nombre"
        config = {
            "campana_id": 14,
            "audio_inicial": {
                "modo": 2,
                "audio": None,
                "segmentos": [{"tipo": "dinamico", "campo": "nombre"}],
            },
            "audio_final": {"modo": 1, "audio": None, "segmentos": []},
            "pregunta_raiz_id": 10,
            "preguntas": {
                "10": {
                    "id": 10,
                    "timeout": 5,
                    "max_reintentos": 1,
                    "audio": {
                        "modo": 2,
                        "audio": None,
                        "segmentos": [{"tipo": "fijo", "texto": "Q?", "audio": "oml/q"}],
                    },
                    "opciones": {"2": {"dtmf": "2", "accion": ACCION_AGENTES}},
                }
            },
        }
        with patch(
            "handlers.press_one.fetch_press_one_json", return_value=config
        ):
            self.handler.start("call-dyn", self.deferred)
        self.tts.synthesize_field.assert_called_once()
        kwargs = self.tts.synthesize_field.call_args.kwargs
        self.assertEqual(kwargs["campo"], "nombre")
        self.assertEqual(kwargs["contacto_id"], "1105")
        self.ari.play_media.assert_called()
        media = self.ari.play_media.call_args[0][1]
        self.assertEqual(media, "sound:oml/po_dyn_nombre")

    def test_dynamic_fallback_beep_when_synth_fails(self):
        self.tts.synthesize_field.return_value = None
        config = {
            "campana_id": 14,
            "audio_inicial": {
                "modo": 2,
                "audio": None,
                "segmentos": [{"tipo": "dinamico", "campo": "dni"}],
            },
            "audio_final": {"modo": 1, "audio": None, "segmentos": []},
            "pregunta_raiz_id": 10,
            "preguntas": {
                "10": {
                    "id": 10,
                    "timeout": 5,
                    "max_reintentos": 0,
                    "audio": {"modo": 1, "audio": "oml/q", "segmentos": []},
                    "opciones": {"1": {"dtmf": "1", "accion": ACCION_FINALIZAR}},
                }
            },
        }
        with patch(
            "handlers.press_one.fetch_press_one_json", return_value=config
        ):
            self.handler.start("call-beep", self.deferred)
        media = self.ari.play_media.call_args[0][1]
        self.assertEqual(media, "sound:beep")

    def test_tts_no_retiene_lock_global(self):
        """synthesize_field no debe ejecutarse con el RLock del handler adquirido."""
        owned_during_tts = []

        def synth(**kwargs):
            owned_during_tts.append(self.handler._lock._is_owned())
            return "oml/po_dyn_x"

        self.tts.synthesize_field.side_effect = synth
        config = {
            "campana_id": 14,
            "audio_inicial": {
                "modo": 2,
                "audio": None,
                "segmentos": [{"tipo": "dinamico", "campo": "nombre"}],
            },
            "audio_final": {"modo": 1, "audio": None, "segmentos": []},
            "pregunta_raiz_id": 10,
            "preguntas": {
                "10": {
                    "id": 10,
                    "timeout": 5,
                    "max_reintentos": 0,
                    "audio": {"modo": 1, "audio": "oml/q", "segmentos": []},
                    "opciones": {"1": {"dtmf": "1", "accion": ACCION_FINALIZAR}},
                }
            },
        }
        with patch(
            "handlers.press_one.fetch_press_one_json", return_value=config
        ):
            self.handler.start("call-lock", self.deferred)
        self.assertEqual(owned_during_tts, [False])

    def test_stale_tts_result_no_pisa_goodbye_actual(self):
        self.handler._io_executor = _DeferredExecutor()
        self.tts.synthesize_field.return_value = "oml/po_dyn_old"
        config = _sample_config()
        config["audio_inicial"] = {
            "modo": 2,
            "audio": None,
            "segmentos": [{"tipo": "dinamico", "campo": "nombre"}],
        }
        with patch(
            "handlers.press_one.fetch_press_one_json", return_value=config
        ):
            self.handler.start("call-stale", self.deferred)

        self.assertEqual(len(self.handler._io_executor.jobs), 1)
        self.assertTrue(self.handler.on_dtmf("call-stale", "1"))
        active_pb = self.handler._sessions["call-stale"].playback_id
        self.assertIsNotNone(active_pb)

        self.handler._io_executor.run_next()

        # Solo debe mantenerse el playback vigente (goodbye), no inyectar el TTS viejo.
        self.assertEqual(self.ari.play_media.call_count, 1)
        self.assertEqual(self.handler._sessions["call-stale"].playback_id, active_pb)

    def test_stale_playback_finished_con_playback_id_none_se_ignora(self):
        with patch(
            "handlers.press_one.fetch_press_one_json", return_value=_sample_config()
        ):
            self.handler.start("call-1", self.deferred)
        sess = self.handler._sessions["call-1"]
        sess.phase = "question"
        sess.segments = [{"tipo": "fijo", "texto": "Q?", "audio": None}]
        sess.segment_index = 0
        sess.playback_id = None
        sess.waiting_dtmf = False

        consumed = self.handler.on_playback_finished("call-1", playback_id="pb-viejo")

        self.assertFalse(consumed)
        self.assertEqual(self.handler._sessions["call-1"].phase, "question")
        self.assertFalse(self.handler._sessions["call-1"].waiting_dtmf)
        self.assertEqual(self.ari.play_media.call_count, 1)


class TestPressOneHangupPstn(unittest.TestCase):
    """Hangup Press-One: EXIT_ABANDON (no TIMEOUT) + un solo DECR al dialer."""

    def setUp(self):
        self.ari = MagicMock()
        self.store = MagicMock()
        self.ctx = MagicMock()
        self.ctx.id_camp = 14
        self.ctx.id_customer = "99"
        self.ctx.phone_number = "5551234"
        self.store.get.return_value = self.ctx
        self.legacy = MagicMock()
        self.pstn_store = MagicMock()
        self.po = MagicMock()
        self.handler = ProgressiveCampaignHandler(
            ari_client=self.ari,
            state_store=self.store,
            reporter=MagicMock(),
            call_service=MagicMock(),
            distribution_service=MagicMock(),
            legacy_forwarder=self.legacy,
            pstn_reported_store=self.pstn_store,
            press_one_handler=self.po,
        )

    def test_hangup_acusa_abandon_no_marca_timeout(self):
        self.handler._hangup_pstn_for_press_one("call-po", "pstn-po")

        self.po.cleanup.assert_called_once_with("call-po")
        self.legacy.submit_dial_exit_abandon.assert_called_once_with(
            14, "99", "5551234", callid="call-po", channel_id="pstn-po"
        )
        self.legacy.submit_dial_exit_timeout.assert_not_called()
        self.legacy.cleanup_pending_dial.assert_called_once_with("pstn-po")
        self.pstn_store.add.assert_called_once_with(
            "pstn-po", credit_via_dial_amd=True
        )
        self.assertNotIn("pstn-po", self.handler._pstn_hangup_initiated_by_app)
        self.ari.hangup_channel.assert_called_once_with("pstn-po")

    def test_hangup_sin_id_camp_no_marca_credito_liberado(self):
        self.store.get.return_value.id_camp = None

        self.handler._hangup_pstn_for_press_one("call-po", "pstn-po")

        self.legacy.submit_dial_exit_abandon.assert_not_called()
        self.legacy.cleanup_pending_dial.assert_not_called()
        self.pstn_store.add.assert_not_called()
        self.ari.hangup_channel.assert_called_once_with("pstn-po")

    def test_hangup_si_exit_abandon_falla_no_marca_credito_liberado(self):
        self.legacy.submit_dial_exit_abandon.side_effect = RuntimeError("boom")

        self.handler._hangup_pstn_for_press_one("call-po", "pstn-po")

        self.legacy.submit_dial_exit_abandon.assert_called_once()
        self.legacy.cleanup_pending_dial.assert_not_called()
        self.pstn_store.add.assert_not_called()
        self.ari.hangup_channel.assert_called_once_with("pstn-po")

    def test_finalize_no_reacusa_dialer_si_credito_ya_liberado(self):
        from constants import CallType
        from state import CallContext

        self.pstn_store.is_dial_amd_credit_released.return_value = True
        self.store.mark_call_ended_atomic.return_value = True
        self.store.lock.return_value.__enter__ = MagicMock(return_value=None)
        self.store.lock.return_value.__exit__ = MagicMock(return_value=False)
        self.store.get.return_value = None

        context = CallContext(
            call_id="call-po",
            type=CallType.PROGRESSIVE,
            call_type=CallType.DIALER_ID,
            id_camp=14,
            id_customer="99",
            phone_number="5551234",
            pstn_channel="pstn-po",
        )
        with patch.object(
            self.handler, "_pstn_safety_net_cleanup"
        ), patch(
            "handlers.campaign.stop_welcome_if_playing"
        ), patch(
            "handlers.campaign.active_agent_channel", return_value=None
        ), patch(
            "handlers.campaign.call_has_prior_agent_handling", return_value=False
        ):
            self.handler.finalize_progressive_pstn_end(
                context, "pstn-po", source="test"
            )

        self.legacy.submit_dial_exit_abandon.assert_not_called()
        self.legacy.submit_dial_exit_timeout.assert_not_called()

    def test_finalize_limpia_sesion_press_one_si_cliente_cuelga(self):
        """StasisEnd/ChannelDestroyed debe cleanup sesión, timer y TTS efímero."""
        from constants import CallType
        from state import CallContext

        self.pstn_store.is_dial_amd_credit_released.return_value = False
        self.store.mark_call_ended_atomic.return_value = True
        self.store.lock.return_value.__enter__ = MagicMock(return_value=None)
        self.store.lock.return_value.__exit__ = MagicMock(return_value=False)
        self.store.get.return_value = None

        context = CallContext(
            call_id="call-po-drop",
            type=CallType.PROGRESSIVE,
            call_type=CallType.DIALER_ID,
            id_camp=14,
            id_customer="99",
            phone_number="5551234",
            pstn_channel="pstn-drop",
        )
        with patch.object(
            self.handler, "_pstn_safety_net_cleanup"
        ), patch(
            "handlers.campaign.stop_welcome_if_playing"
        ), patch(
            "handlers.campaign.active_agent_channel", return_value=None
        ), patch(
            "handlers.campaign.call_has_prior_agent_handling", return_value=False
        ):
            self.handler.finalize_progressive_pstn_end(
                context, "pstn-drop", source="stasis_end"
            )

        self.po.cleanup.assert_called_once_with("call-po-drop")

    def test_press_one_cleanup_cancela_timer_y_borra_sesion(self):
        """cleanup() es idempotente: pop sesión + cancel Timer + TTS ephemeral."""
        from handlers.press_one import PHASE_QUESTION, PressOneHandler, _PressOneSession

        ari = MagicMock()
        store = MagicMock()
        tts = MagicMock()
        handler = PressOneHandler(
            ari_client=ari,
            state_store=store,
            redis_client=MagicMock(),
            tts_synthesizer=tts,
        )
        handler._io_executor = _SyncExecutor()
        timer = MagicMock()
        sess = _PressOneSession(
            call_id="call-leak",
            channel_id="pstn-1",
            id_camp="14",
            deferred={},
            config={},
            phase=PHASE_QUESTION,
            waiting_dtmf=True,
            dtmf_timer=timer,
            ephemeral_paths=["oml/po_dyn_x"],
        )
        handler._sessions["call-leak"] = sess

        handler.cleanup("call-leak")
        self.assertNotIn("call-leak", handler._sessions)
        timer.cancel.assert_called_once()
        tts.cleanup.assert_called_once_with("oml/po_dyn_x")

        # Idempotente
        handler.cleanup("call-leak")
        tts.cleanup.assert_called_once()


class TestTtsFactory(unittest.TestCase):
    def test_django_api_backend(self):
        synth = get_tts_synthesizer("django_api")
        self.assertIsInstance(synth, DjangoApiTtsSynthesizer)

    def test_unknown_backend_null(self):
        synth = get_tts_synthesizer("elevenlabs")
        self.assertIsInstance(synth, NullTtsSynthesizer)


if __name__ == "__main__":
    unittest.main()
