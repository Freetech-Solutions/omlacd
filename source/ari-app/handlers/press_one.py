"""
PoC Press-One: menú mock post-answer progressive (bienvenida + 1 pregunta + DTMF).

Cómo probar (campaña 14 / sephir):
  - Redis: OML:CAMP:14 PRESSONE=1 y OML:PRESSONE:14 field JSON.
  - Llamada dialer progressive → beep(s) + DTMF 1 (finalizar) / 2 (agentes).
"""

from __future__ import annotations

import logging
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional

from ari_manager import ARI
from services.press_one_config import fetch_press_one_json
from state import CallRegistry

logger = logging.getLogger(__name__)

# I/O síncrono (TTS Django / cleanup) fuera del EventLoop y del RLock global.
_PRESSONE_IO_WORKERS = 4

PHASE_WELCOME = "welcome"
PHASE_QUESTION = "question"
PHASE_GOODBYE = "goodbye"
PHASE_DONE = "done"

MOCK_MEDIA = "sound:beep"

# Acciones Django PressOneOpcion
ACCION_FINALIZAR = 1
ACCION_AGENTES = 2


@dataclass
class _PressOneSession:
    call_id: str
    channel_id: str
    id_camp: str
    deferred: Dict[str, Any]
    config: Dict[str, Any]
    phase: str = PHASE_WELCOME
    segment_index: int = 0
    segments: List[Dict[str, Any]] = field(default_factory=list)
    playback_id: Optional[str] = None
    retries: int = 0
    max_retries: int = 2
    timeout_sec: float = 5.0
    waiting_dtmf: bool = False
    dtmf_timer: Optional[threading.Timer] = None
    ephemeral_paths: List[str] = field(default_factory=list)
    last_ephemeral_path: Optional[str] = None
    # Playback interrumpido por barge-in; su PlaybackFinished no debe avanzar fase.
    ignored_playback_id: Optional[str] = None
    current_pregunta_id: Optional[Any] = None
    playback_generation: int = 0


def _safe_int(value: Any, default: int = 0) -> int:
    try:
        if value is None or value == "":
            return default
        return int(value)
    except (TypeError, ValueError):
        return default


def _safe_float(value: Any, default: float = 0.0) -> float:
    try:
        if value is None or value == "":
            return default
        return float(value)
    except (TypeError, ValueError):
        return default


class PressOneHandler:
    """
    Menú Press-One PoC por call_id.
    on_resume_agents(call_id, deferred) → progressive._begin_dialer_queue_hold_and_distribute
    on_hangup_pstn(call_id, channel_id) → mark + hangup progressive
    """

    def __init__(
        self,
        ari_client: ARI,
        state_store: CallRegistry,
        redis_client: Any = None,
        on_resume_agents: Optional[Callable[[str, Dict[str, Any]], None]] = None,
        on_hangup_pstn: Optional[Callable[[str, str], None]] = None,
        tts_synthesizer: Any = None,
        respuesta_client: Any = None,
    ):
        self.ari_client = ari_client
        self.state_store = state_store
        self.redis_client = redis_client
        self.on_resume_agents = on_resume_agents
        self.on_hangup_pstn = on_hangup_pstn
        self.tts_synthesizer = tts_synthesizer
        self.respuesta_client = respuesta_client
        self._sessions: Dict[str, _PressOneSession] = {}
        self._lock = threading.RLock()
        self._io_executor = ThreadPoolExecutor(
            max_workers=_PRESSONE_IO_WORKERS,
            thread_name_prefix="pressone-io",
        )

    def is_active(self, call_id: str) -> bool:
        with self._lock:
            sess = self._sessions.get(call_id)
            return sess is not None and sess.phase != PHASE_DONE

    def start(self, call_id: str, deferred: Dict[str, Any]) -> None:
        """
        Carga JSON Redis; reproduce audio_inicial (mock si sin path).
        Si JSON inválido: hangup PSTN seguro sin tumbar el worker.
        """
        channel_id = str(deferred.get("channel_id") or "")
        id_camp = str(deferred.get("id_camp") or "")
        config = fetch_press_one_json(self.redis_client, id_camp) if self.redis_client else None
        if not config:
            logger.error(
                "PressOne PoC: JSON inválido/ausente campana=%s call_id=%s → hangup",
                id_camp,
                call_id,
            )
            self._safe_hangup(call_id, channel_id)
            return

        segments = self._flatten_audio_slot(config.get("audio_inicial") or {})
        sess = _PressOneSession(
            call_id=call_id,
            channel_id=channel_id,
            id_camp=id_camp,
            deferred=dict(deferred),
            config=config,
            phase=PHASE_WELCOME,
            segments=segments,
            segment_index=0,
        )
        with self._lock:
            self._sessions[call_id] = sess

        logger.info(
            "PressOne PoC start call_id=%s campana=%s segmentos_welcome=%s",
            call_id,
            id_camp,
            len(segments),
        )
        self._play_current_segment(sess)

    def on_playback_finished(self, call_id: str, playback_id: Optional[str] = None) -> bool:
        """True si consumió el evento (era playback Press-One)."""
        with self._lock:
            sess = self._sessions.get(call_id)
            if not sess or sess.phase == PHASE_DONE:
                return False
            if (
                playback_id
                and sess.ignored_playback_id
                and playback_id == sess.ignored_playback_id
            ):
                sess.ignored_playback_id = None
                done_ephemeral = sess.last_ephemeral_path
                sess.last_ephemeral_path = None
                if done_ephemeral and done_ephemeral in sess.ephemeral_paths:
                    try:
                        sess.ephemeral_paths.remove(done_ephemeral)
                    except ValueError:
                        pass
                waiting = False
                phase = sess.phase
                absorb_only = True
            else:
                absorb_only = False
                if playback_id:
                    if not sess.playback_id:
                        return False
                    if playback_id != sess.playback_id:
                        return False
                phase = sess.phase
                waiting = sess.waiting_dtmf
                sess.playback_id = None
                done_ephemeral = sess.last_ephemeral_path
                sess.last_ephemeral_path = None
                if done_ephemeral and done_ephemeral in sess.ephemeral_paths:
                    try:
                        sess.ephemeral_paths.remove(done_ephemeral)
                    except ValueError:
                        pass

        if done_ephemeral:
            self._cleanup_ephemeral_paths([done_ephemeral])

        if absorb_only or waiting:
            return True

        if phase == PHASE_WELCOME:
            self._advance_or_enter_question(call_id)
            return True
        if phase == PHASE_QUESTION:
            self._advance_or_wait_dtmf(call_id)
            return True
        if phase == PHASE_GOODBYE:
            self._finish_hangup(call_id)
            return True
        return True

    def on_dtmf(self, call_id: str, digit: str) -> bool:
        """
        True si se consumió el dígito.
        Barge-in: durante WELCOME o audio de pregunta, detiene playback y aplica el DTMF.
        """
        stop_id = None
        hangup_missing_q = False
        opcion = None
        persist_ctx = None
        with self._lock:
            sess = self._sessions.get(call_id)
            if not sess or sess.phase in (PHASE_DONE, PHASE_GOODBYE):
                return False

            if sess.phase == PHASE_WELCOME:
                stop_id = sess.playback_id
                if stop_id:
                    sess.ignored_playback_id = stop_id
                sess.playback_id = None
                self._bump_playback_generation_locked(sess)
                if not self._prepare_question_locked(sess):
                    hangup_missing_q = True
                else:
                    logger.info(
                        "PressOne PoC barge-in welcome call_id=%s digit=%s",
                        call_id,
                        digit,
                    )
            elif sess.phase == PHASE_QUESTION and not sess.waiting_dtmf:
                stop_id = sess.playback_id
                if stop_id:
                    sess.ignored_playback_id = stop_id
                sess.playback_id = None
                self._bump_playback_generation_locked(sess)
                logger.info(
                    "PressOne PoC barge-in pregunta call_id=%s digit=%s",
                    call_id,
                    digit,
                )
            elif sess.phase == PHASE_QUESTION and sess.waiting_dtmf:
                pass
            else:
                return False

            if not hangup_missing_q and sess.phase == PHASE_QUESTION:
                self._cancel_timer_locked(sess)
                sess.waiting_dtmf = False
                config = sess.config
                pregunta_id = sess.current_pregunta_id or config.get("pregunta_raiz_id")
                preguntas = config.get("preguntas") or {}
                pregunta = preguntas.get(str(pregunta_id)) or {}
                opciones = pregunta.get("opciones") or {}
                opcion = opciones.get(str(digit))
                if opcion:
                    persist_ctx = {
                        "campana_id": sess.id_camp or config.get("campana_id"),
                        "config_id": config.get("config_id"),
                        "pregunta_id": pregunta_id,
                        "dtmf": str(digit),
                        "calificacion_id": opcion.get("calificacion_id"),
                        "contacto_id": self._contacto_id_from_deferred(sess.deferred),
                        "callid": call_id,
                    }
            elif not hangup_missing_q:
                return False

        if stop_id:
            try:
                self.ari_client.stop_playback(stop_id)
            except Exception:
                logger.debug(
                    "PressOne PoC stop_playback barge-in call_id=%s id=%s",
                    call_id,
                    stop_id,
                    exc_info=True,
                )

        if hangup_missing_q:
            self._finish_hangup(call_id)
            return True

        if not opcion:
            logger.info(
                "PressOne PoC DTMF inválido call_id=%s digit=%s", call_id, digit
            )
            self._on_invalid_or_timeout(call_id)
            return True

        if persist_ctx is not None:
            self._enqueue_persist_respuesta(persist_ctx)

        accion = _safe_int(opcion.get("accion"), 0)
        logger.info(
            "PressOne PoC DTMF call_id=%s digit=%s accion=%s", call_id, digit, accion
        )
        if accion == ACCION_AGENTES:
            self._resume_agents(call_id)
        elif accion == ACCION_FINALIZAR:
            self._start_goodbye(call_id)
        else:
            logger.warning(
                "PressOne PoC accion no soportada en PoC accion=%s call_id=%s → hangup",
                accion,
                call_id,
            )
            self._finish_hangup(call_id)
        return True

    def cleanup(self, call_id: str) -> None:
        with self._lock:
            sess = self._sessions.pop(call_id, None)
            if sess:
                self._cancel_timer_locked(sess)
                sess.phase = PHASE_DONE
                paths = list(sess.ephemeral_paths)
            else:
                paths = []
        self._cleanup_ephemeral_paths(paths)

    # --- internos ---

    def _contacto_id_from_deferred(self, deferred: Dict[str, Any]) -> str:
        prog = deferred.get("progressive_data") or {}
        if isinstance(prog, dict):
            cid = prog.get("id_customer") or prog.get("contact_id")
            if cid is not None and str(cid) not in ("", "-1"):
                return str(cid)
        return ""

    def _cleanup_ephemeral_paths(self, paths: List[str]) -> None:
        """Encola cleanup HTTP; no bloquea el EventLoop ni retiene ``_lock``."""
        if not paths or not self.tts_synthesizer:
            return
        try:
            self._io_executor.submit(self._cleanup_ephemeral_paths_sync, list(paths))
        except Exception:
            logger.exception("PressOne PoC no pudo encolar cleanup TTS")

    def _cleanup_ephemeral_paths_sync(self, paths: List[str]) -> None:
        synth = self.tts_synthesizer
        if not synth:
            return
        for path in paths:
            try:
                synth.cleanup(path)
            except Exception:
                logger.warning(
                    "PressOne PoC cleanup TTS falló path=%s", path, exc_info=True
                )

    def _static_media_for_segment(self, seg: Dict[str, Any]) -> Optional[str]:
        """Media inmediato (path fijo); None si requiere TTS dinámico."""
        path = seg.get("audio")
        if path:
            return path if str(path).startswith("sound:") else f"sound:{path}"
        campo = (seg.get("campo") or "").strip() if seg.get("campo") else ""
        if campo and self.tts_synthesizer:
            return None
        return MOCK_MEDIA

    def _flatten_audio_slot(self, slot: Dict[str, Any]) -> List[Dict[str, Any]]:
        """Lista de segmentos reproducibles; audio archivo → un segmento; TTS → segmentos."""
        if not isinstance(slot, dict):
            return [{"audio": None, "texto": "(slot vacío)", "campo": None}]
        audio = slot.get("audio")
        segmentos = slot.get("segmentos") or []
        if audio:
            return [{"audio": audio, "texto": None, "campo": None}]
        if segmentos:
            out: List[Dict[str, Any]] = []
            for seg in segmentos:
                if not isinstance(seg, dict):
                    continue
                out.append(
                    {
                        "audio": seg.get("audio"),
                        "texto": seg.get("texto"),
                        "campo": seg.get("campo"),
                    }
                )
            return out or [{"audio": None, "texto": "(sin segmentos)", "campo": None}]
        return [{"audio": None, "texto": "(sin audio)", "campo": None}]

    def _play_current_segment(self, sess: _PressOneSession) -> None:
        """
        Reproduce el segmento actual. No debe invocarse sosteniendo ``_lock``:
        TTS/play_media son I/O síncrono y no deben serializar otras sesiones.
        """
        with self._lock:
            if sess.call_id not in self._sessions:
                return
            if sess.segment_index >= len(sess.segments):
                phase = sess.phase
                call_id = sess.call_id
                empty = True
                seg = None
                channel_id = sess.channel_id
                id_camp = sess.id_camp
                deferred = dict(sess.deferred)
            else:
                empty = False
                phase = sess.phase
                call_id = sess.call_id
                channel_id = sess.channel_id
                id_camp = sess.id_camp
                deferred = dict(sess.deferred)
                seg = dict(sess.segments[sess.segment_index])
                expected_index = sess.segment_index
                expected_generation = sess.playback_generation
                sess.last_ephemeral_path = None

        if empty:
            if phase == PHASE_WELCOME:
                self._enter_question(call_id)
            elif phase == PHASE_QUESTION:
                self._arm_dtmf(call_id)
            elif phase == PHASE_GOODBYE:
                self._finish_hangup(call_id)
            return

        assert seg is not None
        media = self._static_media_for_segment(seg)
        if media is None:
            # TTS dinámico: offload para no congelar EventLoop / RLock.
            campo = (seg.get("campo") or "").strip()
            try:
                self._io_executor.submit(
                    self._synthesize_and_play,
                    call_id,
                    channel_id,
                    id_camp,
                    deferred,
                    campo,
                    phase,
                    expected_index,
                    expected_generation,
                )
            except Exception:
                logger.exception(
                    "PressOne PoC no pudo encolar TTS call_id=%s → mock", call_id
                )
                self._do_play_media(
                    call_id,
                    channel_id,
                    MOCK_MEDIA,
                    phase,
                    expected_index=expected_index,
                    expected_generation=expected_generation,
                )
            return

        if not (seg.get("audio")):
            logger.info(
                "PressOne PoC mock playback call_id=%s phase=%s idx texto=%r campo=%r",
                call_id,
                phase,
                seg.get("texto"),
                seg.get("campo"),
            )
        self._do_play_media(
            call_id,
            channel_id,
            media,
            phase,
            expected_index=expected_index,
            expected_generation=expected_generation,
        )

    def _synthesize_and_play(
        self,
        call_id: str,
        channel_id: str,
        id_camp: str,
        deferred: Dict[str, Any],
        campo: str,
        phase: str,
        expected_index: int,
        expected_generation: int,
    ) -> None:
        """Worker: HTTP TTS + play_media sin retener ``_lock`` durante el request."""
        synth_path = None
        try:
            if self.tts_synthesizer:
                synth_path = self.tts_synthesizer.synthesize_field(
                    campana_id=id_camp,
                    contacto_id=self._contacto_id_from_deferred(deferred),
                    campo=campo,
                    call_id=call_id,
                )
        except Exception:
            logger.exception(
                "PressOne PoC TTS synthesize falló call_id=%s campo=%s",
                call_id,
                campo,
            )
            synth_path = None

        if synth_path:
            with self._lock:
                sess = self._sessions.get(call_id)
                if not sess or sess.phase == PHASE_DONE:
                    # Sesión ya cerrada: limpiar WAV efímero.
                    self._cleanup_ephemeral_paths([str(synth_path)])
                    return
                if (
                    sess.phase != phase
                    or sess.segment_index != expected_index
                    or sess.playback_generation != expected_generation
                ):
                    self._cleanup_ephemeral_paths([str(synth_path)])
                    return
                sess.ephemeral_paths.append(str(synth_path))
                sess.last_ephemeral_path = str(synth_path)
                channel_id = sess.channel_id
                phase = sess.phase
            media = (
                synth_path
                if str(synth_path).startswith("sound:")
                else f"sound:{synth_path}"
            )
            logger.info(
                "PressOne PoC TTS dinámico call_id=%s campo=%s media=%s",
                call_id,
                campo,
                media,
            )
        else:
            logger.info(
                "PressOne PoC TTS fallback mock call_id=%s campo=%s",
                call_id,
                campo,
            )
            media = MOCK_MEDIA

        self._do_play_media(
            call_id,
            channel_id,
            media,
            phase,
            expected_index=expected_index,
            expected_generation=expected_generation,
        )

    def _do_play_media(
        self,
        call_id: str,
        channel_id: str,
        media: str,
        phase: str,
        *,
        expected_index: Optional[int] = None,
        expected_generation: Optional[int] = None,
    ) -> None:
        playback_id = f"pressone-{call_id[:8]}-{uuid.uuid4().hex[:8]}"
        with self._lock:
            sess = self._sessions.get(call_id)
            if not sess or sess.phase == PHASE_DONE:
                return
            if expected_generation is not None and sess.playback_generation != expected_generation:
                return
            if expected_index is not None and sess.segment_index != expected_index:
                return
            if sess.phase != phase:
                return
            sess.playback_id = playback_id
            sess.ignored_playback_id = None
            channel_id = sess.channel_id or channel_id
            phase = sess.phase

        result = None
        try:
            result = self.ari_client.play_media(
                channel_id, media, playback_id=playback_id
            )
        except Exception:
            logger.exception(
                "PressOne PoC play_media exception call_id=%s media=%s",
                call_id,
                media,
            )
            result = None

        # ARI.play_media no lanza en error HTTP: _unwrap_data → None.
        if not result:
            logger.warning(
                "PressOne PoC play_media sin resultado call_id=%s media=%s "
                "phase=%s → avanzar como PlaybackFinished",
                call_id,
                media,
                phase,
            )
            self.on_playback_finished(call_id, playback_id)

    def _advance_or_enter_question(self, call_id: str) -> None:
        play_sess = None
        with self._lock:
            sess = self._sessions.get(call_id)
            if not sess:
                return
            sess.segment_index += 1
            if sess.segment_index < len(sess.segments):
                play_sess = sess
        if play_sess is not None:
            self._play_current_segment(play_sess)
        else:
            self._enter_question(call_id)

    def _prepare_question_locked(self, sess: _PressOneSession) -> bool:
        """Pasa la sesión a PHASE_QUESTION. Caller sostiene ``_lock``. Sin I/O."""
        config = sess.config
        pregunta_id = sess.current_pregunta_id or config.get("pregunta_raiz_id")
        preguntas = config.get("preguntas") or {}
        pregunta = preguntas.get(str(pregunta_id)) or {}
        if not pregunta:
            logger.error(
                "PressOne PoC sin pregunta_raiz call_id=%s", sess.call_id
            )
            return False
        segments = self._flatten_audio_slot(pregunta.get("audio") or {})
        sess.phase = PHASE_QUESTION
        sess.current_pregunta_id = pregunta_id
        sess.segments = segments
        sess.segment_index = 0
        sess.retries = 0
        sess.max_retries = _safe_int(pregunta.get("max_reintentos"), 2)
        sess.timeout_sec = _safe_float(pregunta.get("timeout"), 5.0)
        sess.waiting_dtmf = False
        self._bump_playback_generation_locked(sess)
        return True

    def _bump_playback_generation_locked(self, sess: _PressOneSession) -> int:
        sess.playback_generation += 1
        return sess.playback_generation

    def _get_respuesta_client(self) -> Any:
        if self.respuesta_client is not None:
            return self.respuesta_client
        try:
            from services.press_one_respuesta_client import (
                DjangoApiPressOneRespuestaClient,
            )
            self.respuesta_client = DjangoApiPressOneRespuestaClient()
        except Exception:
            logger.exception("PressOne: no se pudo crear cliente de respuesta")
            return None
        return self.respuesta_client

    def _enqueue_persist_respuesta(self, ctx: Dict[str, Any]) -> None:
        """Fire-and-forget: fallo de persistencia no corta la llamada."""
        client = self._get_respuesta_client()
        if client is None:
            return

        def _run():
            try:
                client.registrar(
                    campana_id=ctx.get("campana_id"),
                    config_id=ctx.get("config_id"),
                    pregunta_id=ctx.get("pregunta_id"),
                    dtmf=ctx.get("dtmf") or "",
                    callid=ctx.get("callid") or "",
                    contacto_id=ctx.get("contacto_id") or None,
                    calificacion_id=ctx.get("calificacion_id"),
                )
            except Exception:
                logger.warning(
                    "PressOne persist respuesta falló call_id=%s",
                    ctx.get("callid"),
                    exc_info=True,
                )

        try:
            self._io_executor.submit(_run)
        except Exception:
            logger.warning(
                "PressOne no pudo encolar persist respuesta call_id=%s",
                ctx.get("callid"),
                exc_info=True,
            )

    def _enter_question(self, call_id: str) -> None:
        play_sess = None
        ok = False
        with self._lock:
            sess = self._sessions.get(call_id)
            if not sess:
                return
            ok = self._prepare_question_locked(sess)
            if ok:
                play_sess = sess
        if not ok:
            self._finish_hangup(call_id)
        elif play_sess is not None:
            self._play_current_segment(play_sess)

    def _advance_or_wait_dtmf(self, call_id: str) -> None:
        play_sess = None
        with self._lock:
            sess = self._sessions.get(call_id)
            if not sess or sess.phase != PHASE_QUESTION:
                return
            sess.segment_index += 1
            if sess.segment_index < len(sess.segments):
                play_sess = sess
        if play_sess is not None:
            self._play_current_segment(play_sess)
        else:
            self._arm_dtmf(call_id)

    def _arm_dtmf(self, call_id: str) -> None:
        with self._lock:
            sess = self._sessions.get(call_id)
            if not sess or sess.phase != PHASE_QUESTION:
                return
            self._cancel_timer_locked(sess)
            sess.waiting_dtmf = True
            timeout = max(1.0, _safe_float(sess.timeout_sec, 5.0))
            timer = threading.Timer(timeout, self._on_dtmf_timeout, args=(call_id,))
            timer.daemon = True
            sess.dtmf_timer = timer
            timer.start()
        logger.info("PressOne PoC esperando DTMF call_id=%s timeout=%.1fs", call_id, timeout)

    def _on_dtmf_timeout(self, call_id: str) -> None:
        with self._lock:
            sess = self._sessions.get(call_id)
            if not sess or not sess.waiting_dtmf or sess.phase != PHASE_QUESTION:
                return
            sess.waiting_dtmf = False
            sess.dtmf_timer = None
        logger.info("PressOne PoC DTMF timeout call_id=%s", call_id)
        self._on_invalid_or_timeout(call_id)

    def _on_invalid_or_timeout(self, call_id: str) -> None:
        play_sess = None
        hangup = False
        with self._lock:
            sess = self._sessions.get(call_id)
            if not sess:
                return
            sess.retries += 1
            if sess.retries > sess.max_retries:
                logger.info(
                    "PressOne PoC max reintentos call_id=%s retries=%s → hangup",
                    call_id,
                    sess.retries,
                )
                hangup = True
            else:
                pregunta_id = sess.config.get("pregunta_raiz_id")
                pregunta = (sess.config.get("preguntas") or {}).get(str(pregunta_id)) or {}
                sess.segments = self._flatten_audio_slot(pregunta.get("audio") or {})
                sess.segment_index = 0
                sess.waiting_dtmf = False
                self._bump_playback_generation_locked(sess)
                play_sess = sess
        if hangup:
            self._finish_hangup(call_id)
        elif play_sess is not None:
            self._play_current_segment(play_sess)

    def _start_goodbye(self, call_id: str) -> None:
        play_sess = None
        with self._lock:
            sess = self._sessions.get(call_id)
            if not sess:
                return
            sess.phase = PHASE_GOODBYE
            sess.segments = self._flatten_audio_slot(sess.config.get("audio_final") or {})
            sess.segment_index = 0
            sess.waiting_dtmf = False
            self._cancel_timer_locked(sess)
            self._bump_playback_generation_locked(sess)
            play_sess = sess
        if play_sess is not None:
            self._play_current_segment(play_sess)

    def _resume_agents(self, call_id: str) -> None:
        with self._lock:
            sess = self._sessions.pop(call_id, None)
            if not sess:
                return
            self._cancel_timer_locked(sess)
            sess.phase = PHASE_DONE
            deferred = dict(sess.deferred)
            paths = list(sess.ephemeral_paths)
        self._cleanup_ephemeral_paths(paths)
        logger.info("PressOne PoC → agentes call_id=%s", call_id)
        if self.on_resume_agents:
            try:
                self.on_resume_agents(call_id, deferred)
            except Exception:
                logger.exception(
                    "PressOne PoC on_resume_agents falló call_id=%s", call_id
                )
                self._safe_hangup(call_id, deferred.get("channel_id") or "")

    def _finish_hangup(self, call_id: str) -> None:
        with self._lock:
            sess = self._sessions.pop(call_id, None)
            if sess:
                self._cancel_timer_locked(sess)
                sess.phase = PHASE_DONE
                channel_id = sess.channel_id
                paths = list(sess.ephemeral_paths)
            else:
                channel_id = ""
                paths = []
        self._cleanup_ephemeral_paths(paths)
        self._safe_hangup(call_id, channel_id)

    def _safe_hangup(self, call_id: str, channel_id: str) -> None:
        if not channel_id:
            ctx = self.state_store.get(call_id) if call_id else None
            channel_id = (getattr(ctx, "pstn_channel", None) or "") if ctx else ""
        if not channel_id:
            logger.warning("PressOne PoC hangup sin channel_id call_id=%s", call_id)
            return
        if self.on_hangup_pstn:
            try:
                self.on_hangup_pstn(call_id, channel_id)
                return
            except Exception:
                logger.exception(
                    "PressOne PoC on_hangup_pstn falló call_id=%s", call_id
                )
        try:
            self.ari_client.hangup_channel(channel_id)
        except Exception:
            logger.exception(
                "PressOne PoC hangup_channel falló call_id=%s ch=%s",
                call_id,
                channel_id,
            )

    @staticmethod
    def _cancel_timer_locked(sess: _PressOneSession) -> None:
        if sess.dtmf_timer is not None:
            try:
                sess.dtmf_timer.cancel()
            except Exception:
                pass
            sess.dtmf_timer = None
