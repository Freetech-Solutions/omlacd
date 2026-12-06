"""
Handler para llamadas Progressive (Marcador Automático).

Cliente primero: se origina al PSTN; al contestar el cliente entra a Stasis,
se crea bridge + MOH y se inicia distribución; al atender un agente se unen en bridge.
"""

import json
import logging
import threading
import time
from datetime import datetime
from typing import TYPE_CHECKING, Any, Dict, List, Optional, Set, Union

import redis

from ari_manager import ARI
from config import settings
from constants import (
    CallType,
    DIALER_MOH_CLASS,
    HangupCause,
    PENDING_AMD_TTL_SEC,
    RedisKeys,
)
from handlers.base import BaseHandler
from handlers.inbound import (
    CAMPAIGN_CFG_TTL_SEC,
    _campaign_cfg_cache,
    _campaign_cfg_cache_lock,
)
from services.campaign_config import fetch_campaign_cfg_from_redis
from services.press_one_config import pressone_poc_should_run
from models import BaseARIEvent, StasisStartEvent, ChannelDestroyedEvent
from queue_events import QueueEventManager
from services.agent_status_service import AgentStatusService
from services.call_manager import CallActionService
from services.distribution_service import DistributionService
from services.queue_welcome import (
    RESUME_DIALER,
    claim_welcome_resume,
    clear_welcome_flags,
    start_welcome_or_continue,
    stop_welcome_if_playing,
)

from state import TRANSFER_PHASE_NONE, CallContext, CallRegistry
from state_helpers import (
    active_agent_channel,
    call_has_prior_agent_handling,
    distinct_agent_leg_ids,
    effective_queue_campaign_id,
    finalize_current_agent_segment,
    is_agent_leg_channel,
    pending_blind_transfer_abort_legs,
    pending_consult_abort_bridges,
    pending_consult_abort_legs,
)

if TYPE_CHECKING:
    from handlers.press_one import PressOneHandler
    from services.legacy_forwarder import LegacyEventForwarder
    from services.pstn_reported_store import PstnReportedStore
from utils import compute_bot_agent_durations, is_shortcall_duration, parse_ari_args


logger = logging.getLogger(__name__)


class ProgressiveCampaignHandler(BaseHandler):
    """
    Handler para llamadas Progressive (dial sin agent_id: origen PSTN, encolado, distribución).
    """

    def __init__(
        self,
        ari_client: ARI,
        state_store: CallRegistry,
        reporter: Any,
        call_service: CallActionService,
        distribution_service: DistributionService,
        queue_event_manager: Optional[QueueEventManager] = None,
        redis_client: Optional[redis.Redis] = None,
        agent_status_service: Optional[AgentStatusService] = None,
        route_validator: Optional[Any] = None,
        legacy_forwarder: Optional["LegacyEventForwarder"] = None,
        pstn_reported_store: Optional["PstnReportedStore"] = None,
        recording_service: Optional[Any] = None,
        press_one_handler: Optional["PressOneHandler"] = None,
    ):
        super().__init__(ari_client, state_store, reporter)
        self.call_service = call_service
        self.distribution_service = distribution_service
        self.queue_event_manager = queue_event_manager
        self.redis_client = redis_client
        self.agent_status_service = agent_status_service
        self.route_validator = route_validator
        self.legacy_forwarder = legacy_forwarder
        self.pstn_reported_store = pstn_reported_store
        self.recording_service = recording_service
        self.press_one_handler = press_one_handler
        if self.press_one_handler is not None:
            self.press_one_handler.on_resume_agents = (
                self._begin_dialer_queue_hold_and_distribute
            )
            self.press_one_handler.on_hangup_pstn = self._hangup_pstn_for_press_one
        self._pstn_hangup_initiated_by_app: Set[str] = set()
        self._pstn_hangup_lock = threading.Lock()
        self._welcome_deferred: Dict[str, Dict[str, Any]] = {}
        self._welcome_deferred_lock = threading.Lock()

    def _hangup_pstn_for_press_one(self, call_id: str, channel_id: str) -> None:
        """
        Hangup PSTN iniciado por menú Press-One (ACCION_FINALIZAR / error de flujo).

        No usa ``_mark_pstn_hangup_by_app``: esa marca fuerza EXIT_TIMEOUT (semántica
        de timeout de cola) y clasifica mal un cierre tras DTMF.

        Acusa Dial EXIT_ABANDON una sola vez al dialer, limpia pending y marca
        ``credit_via_dial_amd`` para que ChannelDestroyed no haga un 2.º DECR de
        OML:CALLS. ``finalize_progressive_pstn_end`` sigue reportando al logger
        como EXIT_ABANDON (sin reacusar al dialer si el crédito ya se liberó).
        """
        if self.press_one_handler:
            self.press_one_handler.cleanup(call_id)

        dialer_credit_released = False
        if channel_id and self.legacy_forwarder:
            try:
                context = self.state_store.get(call_id) if call_id else None
                id_camp = getattr(context, "id_camp", None) if context else None
                if id_camp is not None:
                    id_customer = (
                        (getattr(context, "id_customer", None) or "") if context else ""
                    )
                    phone = (
                        (getattr(context, "phone_number", None) or "") if context else ""
                    )
                    self.legacy_forwarder.submit_dial_exit_abandon(
                        id_camp,
                        id_customer,
                        phone,
                        callid=call_id or "",
                        channel_id=channel_id,
                    )
                    self.legacy_forwarder.cleanup_pending_dial(channel_id)
                    dialer_credit_released = True
                else:
                    logger.warning(
                        "_hangup_pstn_for_press_one: sin id_camp call_id=%s; "
                        "no se acusa dialer antes del hangup",
                        call_id,
                    )
            except Exception:
                logger.exception(
                    "_hangup_pstn_for_press_one: error acusando EXIT_ABANDON "
                    "call_id=%s ch=%s",
                    call_id,
                    channel_id,
                )

        if channel_id and self.pstn_reported_store and dialer_credit_released:
            # Evita inventar EXIT_ANSWERED/SHORTCALL y evita 2.º DECR vía ChannelDestroyed.
            self.pstn_reported_store.add(channel_id, credit_via_dial_amd=True)

        if not channel_id:
            return
        try:
            self.ari_client.hangup_channel(channel_id)
        except Exception:
            logger.exception(
                "PressOne hangup PSTN falló call_id=%s ch=%s", call_id, channel_id
            )

    def _mark_pstn_hangup_by_app(self, channel_id: str) -> None:
        with self._pstn_hangup_lock:
            self._pstn_hangup_initiated_by_app.add(channel_id)

    def _on_queue_timeout_for_dialer(self, call_id: str, pstn_channel_id: str) -> None:
        """
        Callback de timeout de cola: marca hangup iniciado por app, acusa EXIT_TIMEOUT
        al dialer y registra el PSTN en pstn_reported_store para que ChannelDestroyed
        no invente EXIT_SHORTCALL (DistributionService ya reporta al logger).
        """
        if pstn_channel_id:
            self._mark_pstn_hangup_by_app(pstn_channel_id)
            if self.pstn_reported_store:
                self.pstn_reported_store.add(pstn_channel_id)

        if not self.legacy_forwarder or not pstn_channel_id:
            return

        try:
            context = self.state_store.get(call_id) if call_id else None
            id_camp = getattr(context, "id_camp", None) if context else None
            if id_camp is None:
                logger.warning(
                    "_on_queue_timeout_for_dialer: sin id_camp para call_id=%s, no se acusa dialer",
                    call_id,
                )
                return
            id_customer = (getattr(context, "id_customer", None) or "") if context else ""
            phone = (getattr(context, "phone_number", None) or "") if context else ""
            is_vb_xfer = bool(
                getattr(context, "is_voicebot_transfer", False) is True
                or isinstance(getattr(context, "voicebot_leg_end_ts", None), str)
            )
            prior_agent = call_has_prior_agent_handling(context)
            if is_vb_xfer or prior_agent:
                end_iso = datetime.now().astimezone().isoformat()
                bot_dur, agent_dur = compute_bot_agent_durations(
                    context, end_iso, 0.0
                )
                raw_segs = getattr(context, "agent_segments", None)
                if agent_dur <= 0 and isinstance(raw_segs, (list, tuple)):
                    agent_dur = sum(
                        float(seg.get("duration") or seg.get("duration_sec") or 0.0)
                        for seg in raw_segs
                        if isinstance(seg, dict)
                    )
                prior_talk = agent_dur if agent_dur > 0 else bot_dur
                self.legacy_forwarder.submit_dial_exit_answered(
                    id_camp,
                    id_customer,
                    phone,
                    prior_talk,
                    callid=call_id or "",
                    channel_id=pstn_channel_id,
                )
            else:
                self.legacy_forwarder.submit_dial_exit_timeout(
                    id_camp,
                    id_customer,
                    phone,
                    callid=call_id or "",
                    channel_id=pstn_channel_id,
                )
                self.legacy_forwarder.cleanup_pending_dial(pstn_channel_id)
        except Exception:
            logger.exception(
                "Error acusando EXIT_TIMEOUT al dialer call_id=%s",
                call_id,
            )

    def _is_pstn_leg_channel(self, channel_id: str, context: CallContext) -> bool:
        """True si channel_id es la pierna PSTN de este CallContext (sin estado global)."""
        pstn_channel = getattr(context, "pstn_channel", None)
        uniqueid_pstn = getattr(context, "uniqueid_pstn", None)
        if pstn_channel is None and uniqueid_pstn is None:
            return False
        return channel_id == pstn_channel or channel_id == uniqueid_pstn

    def _discard_duplicate_setup_bridge(
        self,
        call_id: str,
        channel_id: str,
        loser_bridge_id: str,
        winner_ctx: CallContext,
    ) -> None:
        """Segundo setup del mismo call_id: destruir bridge perdedor y canal duplicado."""
        logger.warning(
            "ProgressiveCampaignHandler: setup duplicado call_id=%s; destruyendo bridge "
            "perdedor %s (ganador bridge=%s)",
            call_id,
            loser_bridge_id,
            getattr(winner_ctx, "bridge_id", None),
        )
        try:
            self.ari_client.destroy_bridge(loser_bridge_id)
        except Exception:
            logger.exception(
                "ProgressiveCampaignHandler: error destruyendo bridge perdedor %s "
                "call_id=%s",
                loser_bridge_id,
                call_id,
            )
        winner_pstn = getattr(winner_ctx, "pstn_channel", None)
        if channel_id and channel_id != winner_pstn:
            try:
                self.ari_client.hangup_channel(channel_id)
            except Exception:
                logger.exception(
                    "ProgressiveCampaignHandler: error colgando canal duplicado %s "
                    "call_id=%s",
                    channel_id,
                    call_id,
                )

    def _pstn_safety_net_cleanup(self, context: CallContext, call_id: str) -> None:
        """Purga recursos ARI cuando el PSTN se va (bridge, agentes, distribución).

        Incluye blind_transfer_leg_id (RING pre-consolidación) y recursos de consulta activa.
        """
        fresh_ctx = context
        extra_legs: List[str] = []
        extra_bridges: List[str] = []
        try:
            with self.state_store.lock(call_id):
                locked = self.state_store.get(call_id)
                # Solo refrescar con CallContext real (MagicMock de get() sin stub no sirve).
                if isinstance(locked, CallContext):
                    fresh_ctx = locked
                extra_legs = (
                    list(pending_blind_transfer_abort_legs(fresh_ctx))
                    + list(pending_consult_abort_legs(fresh_ctx))
                )
                extra_bridges = list(pending_consult_abort_bridges(fresh_ctx))
                dirty = False
                if extra_legs and getattr(fresh_ctx, "transfer_in_progress", False) is True:
                    fresh_ctx.transfer_in_progress = False
                    fresh_ctx.transfer_deadline_ts = None
                    dirty = True
                cons = getattr(fresh_ctx, "consultation", None)
                if cons is not None and getattr(cons, "active", False) is True:
                    cons.active = False
                    dirty = True
                    fresh_ctx.transfer_phase = TRANSFER_PHASE_NONE
                if dirty:
                    self.state_store.register_unsafe(call_id, fresh_ctx)
        except Exception:
            logger.exception(
                "ProgressiveCampaignHandler: PSTN Hangup - error leyendo contexto abort "
                "blind/consult (call_id=%s)",
                call_id,
            )
            extra_legs = (
                list(pending_blind_transfer_abort_legs(fresh_ctx))
                + list(pending_consult_abort_legs(fresh_ctx))
            )
            extra_bridges = list(pending_consult_abort_bridges(fresh_ctx))

        bridges: List[str] = []
        bridge_seen: Set[str] = set()
        for bid in [getattr(fresh_ctx, "bridge_id", None)] + extra_bridges:
            if isinstance(bid, str) and bid.strip() and bid not in bridge_seen:
                bridge_seen.add(bid)
                bridges.append(bid)

        for bridge_id in bridges:
            if bridge_id == getattr(fresh_ctx, "bridge_id", None):
                self._stop_active_recording(fresh_ctx, bridge_id)
            try:
                self.ari_client.destroy_bridge(bridge_id)
            except Exception:
                pass

        seen: Set[str] = set()
        for agent_leg in list(distinct_agent_leg_ids(fresh_ctx)) + extra_legs:
            if not isinstance(agent_leg, str) or not agent_leg or agent_leg in seen:
                continue
            seen.add(agent_leg)
            try:
                self.ari_client.hangup_channel(agent_leg)
            except Exception:
                pass
        self.distribution_service.stop_distribution(call_id)

    def _report_progressive_pstn_end(
        self,
        call_id: str,
        channel_id: str,
        context: CallContext,
        refreshed: Optional[CallContext],
        uniqueid_pstn: Optional[str],
        end_iso: str,
        bridge_wait_time: float,
        duracion_llamada: float,
        treat_as_timeout: bool,
        is_post_voicebot_handoff: bool,
        vb_end_ts: Optional[str],
    ) -> None:
        uniqueid = uniqueid_pstn or call_id
        in_agent_leg = bool(active_agent_channel(context)) or bool(
            getattr(context, "blind_transfer_attempted", False) is True
        )
        prior_outside_dest_queue = (
            call_has_prior_agent_handling(context)
            and getattr(context, "is_transferred", False) is not True
        )
        if not (in_agent_leg or prior_outside_dest_queue):
            queue_camp = str(effective_queue_campaign_id(context) or "")
            prior_agent = call_has_prior_agent_handling(context)
            raw_segs = getattr(context, "agent_segments", None)
            agent_segments_snapshot = list(raw_segs) if isinstance(raw_segs, (list, tuple)) else []
            raw_tc = getattr(context, "transfer_count", 0)
            transfer_count_val = (
                int(raw_tc or 0)
                if isinstance(raw_tc, (int, float, str)) and not isinstance(raw_tc, bool)
                else 0
            )
            if treat_as_timeout:
                if self.queue_event_manager:
                    try:
                        self.queue_event_manager.on_timeout(
                            callid=call_id,
                            uniqueid=uniqueid,
                            campana_id=queue_camp,
                        )
                    except Exception:
                        pass
            else:
                if self.queue_event_manager:
                    try:
                        self.queue_event_manager.on_abandon(
                            callid=call_id,
                            uniqueid=uniqueid,
                            campana_id=queue_camp,
                        )
                    except Exception:
                        pass
            bot_duration = 0.0
            agent_duration = 0.0
            duration_ctx = context
            if is_post_voicebot_handoff:
                vb_start_merged = (
                    getattr(refreshed, "voicebot_leg_start_ts", None)
                    if refreshed is not None
                    else None
                ) or getattr(context, "voicebot_leg_start_ts", None)
                if hasattr(context, "model_copy") and callable(getattr(context, "model_copy", None)):
                    try:
                        duration_ctx = context.model_copy(
                            update={
                                "is_voicebot_transfer": True,
                                "voicebot_leg_end_ts": vb_end_ts
                                or getattr(context, "voicebot_leg_end_ts", None),
                                "voicebot_leg_start_ts": vb_start_merged,
                            }
                        )
                    except Exception:
                        duration_ctx = context
            try:
                bot_duration, agent_duration = compute_bot_agent_durations(
                    duration_ctx, end_iso, 0.0 if is_post_voicebot_handoff or prior_agent else duracion_llamada
                )
                if agent_duration <= 0 and agent_segments_snapshot:
                    agent_duration = sum(
                        float(seg.get("duration") or seg.get("duration_sec") or 0.0)
                        for seg in agent_segments_snapshot
                        if isinstance(seg, dict)
                    )
            except Exception:
                pass
            if self.reporter:
                try:
                    call_type = context.call_type or CallType.DIALER_ID
                    if is_post_voicebot_handoff and vb_end_ts:
                        try:
                            vb_end_dt = datetime.fromisoformat(vb_end_ts.replace("Z", "+00:00"))
                            end_dt = datetime.fromisoformat(end_iso.replace("Z", "+00:00"))
                            bridge_wait_time = max(0.0, (end_dt - vb_end_dt).total_seconds())
                        except Exception:
                            pass
                    if treat_as_timeout:
                        event_final = (
                            HangupCause.EXIT_HANDOFF_TIMEOUT.value
                            if is_post_voicebot_handoff
                            else HangupCause.EXIT_TIMEOUT.value
                        )
                    else:
                        event_final = (
                            HangupCause.EXIT_HANDOFF_ABANDON.value
                            if is_post_voicebot_handoff
                            else HangupCause.EXIT_ABANDON.value
                        )
                    call_data = {
                        "callid": call_id,
                        "id_camp": context.id_camp,
                        "id_customer": context.id_customer,
                        "phone_number": context.phone_number,
                        "tel_customer": context.phone_number,
                        "call_type": call_type,
                        "ts_start_iso": context.bridge_created_ts,
                        "ts_answer_iso": context.pstn_answered_ts or context.agent_answered_ts,
                        "is_voicebot": bool(is_post_voicebot_handoff),
                        "is_voicebot_transfer": bool(is_post_voicebot_handoff),
                        "transfer_count": transfer_count_val,
                        "agent_segments": agent_segments_snapshot,
                    }
                    sip_agentic = (
                        getattr(refreshed, "sip_agentic_leg_call_id", None)
                        if refreshed is not None
                        else None
                    ) or getattr(context, "sip_agentic_leg_call_id", None)
                    if sip_agentic:
                        call_data["sip_agentic_leg_call_id"] = sip_agentic
                    if call_type == CallType.DIALER_ID and context.id_camp and self.route_validator:
                        from services.route_validator import resolve_numero_origen
                        trunk_callerid = resolve_numero_origen(
                            self.route_validator,
                            context.id_camp,
                            override_route_id=getattr(context, "effective_route_id", None),
                            context=context,
                        )
                        if trunk_callerid is not None:
                            call_data["numero_origen"] = trunk_callerid
                    self.reporter.log_segment_end(
                        call_data=call_data,
                        event_final=event_final,
                        is_transfer=bool(prior_agent),
                        quien_corto=0 if treat_as_timeout else 2,
                        uniqueid=uniqueid,
                        callid=call_id,
                        end_iso=end_iso,
                        bridge_wait_time=bridge_wait_time,
                        duracion_llamada=duracion_llamada,
                        bot_duration=bot_duration,
                        agent_duration=agent_duration,
                        channel_leg="PSTN",
                        channel_leg_id=uniqueid_pstn or channel_id,
                        channel_leg_name=context.pstn_channel or channel_id,
                        channel_leg_start_ts=context.bridge_created_ts,
                        channel_leg_answer_ts=context.pstn_answered_ts,
                        channel_leg_end_ts=end_iso,
                    )
                except Exception:
                    logger.exception("Error log_segment_end para %s", call_id)
            # Acuse al dialer (process-event):
            # Si ya hubo atención previa (voicebot handoff o blind_to_campaign), no pisar
            # ANSWERED_AGENT con EXIT_ABANDON / EXIT_TIMEOUT; reportar EXIT_ANSWERED.
            # Si Press-One (u otro path) ya liberó cupo (credit_via_dial_amd), no reacusar.
            dialer_already_credited = False
            if self.pstn_reported_store and channel_id:
                try:
                    dialer_already_credited = (
                        self.pstn_reported_store.is_dial_amd_credit_released(channel_id)
                        is True
                    )
                except Exception:
                    dialer_already_credited = False
            if self.legacy_forwarder and context.id_camp is not None:
                try:
                    dialer_callid = call_id or uniqueid or ""
                    id_customer = context.id_customer or ""
                    phone = context.phone_number or ""
                    if is_post_voicebot_handoff or prior_agent:
                        prior_talk = agent_duration if agent_duration > 0 else bot_duration
                        self.legacy_forwarder.submit_dial_exit_answered(
                            context.id_camp,
                            id_customer,
                            phone,
                            prior_talk,
                            callid=dialer_callid,
                            channel_id=context.pstn_channel or channel_id,
                        )
                    elif dialer_already_credited:
                        logger.info(
                            "Skip dialer EXIT_ABANDON/TIMEOUT: cupo ya liberado "
                            "call_id=%s channel_id=%s",
                            call_id,
                            channel_id,
                        )
                    else:
                        pstn_ch = context.pstn_channel or channel_id
                        if treat_as_timeout:
                            self.legacy_forwarder.submit_dial_exit_timeout(
                                context.id_camp,
                                id_customer,
                                phone,
                                callid=dialer_callid,
                                channel_id=pstn_ch,
                            )
                        else:
                            self.legacy_forwarder.submit_dial_exit_abandon(
                                context.id_camp,
                                id_customer,
                                phone,
                                callid=dialer_callid,
                                channel_id=pstn_ch,
                            )
                        self.legacy_forwarder.cleanup_pending_dial(channel_id)
                        # Dial abandon/timeout ya DECR: no reenviar ChannelDestroyed.
                        if self.pstn_reported_store and channel_id:
                            self.pstn_reported_store.add(
                                channel_id, credit_via_dial_amd=True
                            )
                except Exception:
                    logger.exception(
                        "Error acusando EXIT_ABANDON/EXIT_TIMEOUT al dialer call_id=%s",
                        call_id,
                    )
        else:
            saved_agent_answered_ts = getattr(context, "agent_answered_ts", None)
            raw_segs = getattr(context, "agent_segments", None)
            agent_segments_list: List[Dict[str, Any]] = (
                list(raw_segs) if isinstance(raw_segs, (list, tuple)) else []
            )
            try:
                with self.state_store.lock(call_id):
                    locked_ctx = self.state_store.get(call_id)
                    if locked_ctx and isinstance(getattr(locked_ctx, "agent_segments", None), list):
                        saved_agent_answered_ts = (
                            getattr(locked_ctx, "agent_answered_ts", None) or saved_agent_answered_ts
                        )
                        finalize_current_agent_segment(locked_ctx)
                        self.state_store.register_unsafe(call_id, locked_ctx)
                        agent_segments_list = list(locked_ctx.agent_segments)
            except Exception:
                pass
            bot_duration, agent_duration = compute_bot_agent_durations(
                context,
                end_iso,
                0.0 if (not saved_agent_answered_ts and agent_segments_list) else duracion_llamada,
                agent_answered_ts_override=saved_agent_answered_ts,
            )
            if not saved_agent_answered_ts and agent_segments_list and agent_duration <= 0:
                agent_duration = sum(
                    float(seg.get("duration") or seg.get("duration_sec") or 0.0)
                    for seg in agent_segments_list
                    if isinstance(seg, dict)
                )
            is_voicebot = bool(getattr(context, "is_voicebot", False) is True)
            is_shortcall = is_shortcall_duration(
                agent_duration,
                bot_duration,
                is_voicebot=is_voicebot and not bool(
                    getattr(context, "is_voicebot_transfer", False) is True
                ),
            )
            event_final = (
                HangupCause.EXIT_SHORTCALL.value
                if is_shortcall
                else HangupCause.EXIT_ANSWERED.value
            )
            if self.reporter:
                try:
                    first_answer_ts = saved_agent_answered_ts
                    if agent_segments_list:
                        first_answer_ts = (
                            agent_segments_list[0].get("start_ts") or first_answer_ts
                        )
                    if first_answer_ts and context.bridge_created_ts:
                        try:
                            start_dt = datetime.fromisoformat(context.bridge_created_ts)
                            agent_answered_dt = datetime.fromisoformat(
                                first_answer_ts.replace("Z", "+00:00")
                            )
                            bridge_wait_time = max(
                                0.0, (agent_answered_dt - start_dt).total_seconds()
                            )
                        except Exception:
                            pass
                    call_type = context.call_type or CallType.DIALER_ID
                    raw_tc = getattr(context, "transfer_count", 0)
                    transfer_count_val = (
                        int(raw_tc or 0)
                        if isinstance(raw_tc, (int, float, str)) and not isinstance(raw_tc, bool)
                        else 0
                    )
                    is_transfer_for_report = bool(
                        getattr(context, "is_transferred", False) is True
                        or getattr(context, "blind_transfer_attempted", False) is True
                    )
                    call_data = {
                        "callid": call_id,
                        "id_camp": context.id_camp,
                        "id_customer": context.id_customer,
                        "phone_number": context.phone_number,
                        "tel_customer": context.phone_number,
                        "call_type": call_type,
                        "ts_start_iso": context.bridge_created_ts,
                        "ts_answer_iso": context.pstn_answered_ts or first_answer_ts,
                        "agente_id": getattr(context, "agent_id", None),
                        "is_voicebot": getattr(context, "is_voicebot", False),
                        "is_voicebot_transfer": getattr(context, "is_voicebot_transfer", False),
                        "transfer_count": transfer_count_val,
                        "agent_segments": agent_segments_list,
                    }
                    sip_agentic = getattr(context, "sip_agentic_leg_call_id", None)
                    if sip_agentic:
                        call_data["sip_agentic_leg_call_id"] = sip_agentic
                    if call_type == CallType.DIALER_ID and context.id_camp and self.route_validator:
                        from services.route_validator import resolve_numero_origen
                        trunk_callerid = resolve_numero_origen(
                            self.route_validator,
                            context.id_camp,
                            override_route_id=getattr(context, "effective_route_id", None),
                            context=context,
                        )
                        if trunk_callerid is not None:
                            call_data["numero_origen"] = trunk_callerid
                    quien_corto = (
                        1 if getattr(context, "inbound_agent_hung_up_first", False) is True else 2
                    )
                    self.reporter.log_segment_end(
                        call_data=call_data,
                        event_final=event_final,
                        is_transfer=is_transfer_for_report,
                        quien_corto=quien_corto,
                        uniqueid=uniqueid,
                        callid=call_id,
                        end_iso=end_iso,
                        bridge_wait_time=bridge_wait_time,
                        duracion_llamada=duracion_llamada,
                        bot_duration=bot_duration,
                        agent_duration=agent_duration,
                        channel_leg="PSTN",
                        channel_leg_id=uniqueid_pstn or channel_id,
                        channel_leg_name=context.pstn_channel or channel_id,
                        channel_leg_start_ts=context.bridge_created_ts,
                        channel_leg_answer_ts=context.pstn_answered_ts,
                        channel_leg_end_ts=end_iso,
                    )
                except Exception:
                    logger.exception(
                        "Error log_segment_end %s para %s", event_final, call_id
                    )
            # Acuse al dialer. EXIT_SHORTCALL ya libera OML:CALLS → cleanup + credit
            # para que ChannelDestroyed no haga un 2.º DECR. EXIT_ANSWERED no DECR.
            if self.legacy_forwarder and context.id_camp is not None:
                try:
                    dialer_callid = call_id or uniqueid or ""
                    id_customer = context.id_customer or ""
                    phone = context.phone_number or ""
                    pstn_ch = context.pstn_channel or channel_id
                    if is_shortcall:
                        self.legacy_forwarder.submit_dial_exit_shortcall(
                            context.id_camp,
                            id_customer,
                            phone,
                            callid=dialer_callid,
                            channel_id=pstn_ch,
                        )
                        self.legacy_forwarder.cleanup_pending_dial(channel_id)
                        if self.pstn_reported_store and channel_id:
                            self.pstn_reported_store.add(
                                channel_id, credit_via_dial_amd=True
                            )
                    else:
                        self.legacy_forwarder.submit_dial_exit_answered(
                            context.id_camp,
                            id_customer,
                            phone,
                            agent_duration,
                            callid=dialer_callid,
                            channel_id=pstn_ch,
                        )
                except Exception:
                    logger.exception(
                        "Error acusando %s al dialer call_id=%s",
                        event_final,
                        call_id,
                    )

    def finalize_progressive_pstn_end(
        self,
        context: CallContext,
        channel_id: str,
        source: str = "",
    ) -> bool:
        """
        Cierre unificado del leg PSTN progressive: safety net, mark atómico, reporte y unregister.
        """
        call_id = context.call_id
        if not call_id:
            return False

        stop_welcome_if_playing(
            self.ari_client, context, self.state_store, call_id
        )
        with self._welcome_deferred_lock:
            self._welcome_deferred.pop(call_id, None)

        # Cliente colgó durante menú Press-One: liberar sesión, timer DTMF y TTS efímero.
        # Idempotente si el hangup ya vino por _hangup_pstn_for_press_one.
        if self.press_one_handler is not None:
            try:
                self.press_one_handler.cleanup(call_id)
            except Exception:
                logger.exception(
                    "finalize_progressive_pstn_end: Press-One cleanup falló call_id=%s",
                    call_id,
                )

        self._pstn_safety_net_cleanup(context, call_id)

        refreshed: Optional[CallContext] = None
        try:
            with self.state_store.lock(call_id):
                refreshed = self.state_store.get(call_id)
        except Exception:
            logger.debug(
                "ProgressiveCampaignHandler.finalize_progressive_pstn_end: refresh falló call_id=%s",
                call_id,
                exc_info=True,
            )

        vb_end_ts = (
            getattr(refreshed, "voicebot_leg_end_ts", None) if refreshed is not None else None
        ) or getattr(context, "voicebot_leg_end_ts", None)
        is_xfer_flag = bool(
            (getattr(refreshed, "is_voicebot_transfer", False) if refreshed is not None else False)
            or getattr(context, "is_voicebot_transfer", False)
        )
        is_post_voicebot_handoff = is_xfer_flag or bool(vb_end_ts)

        try:
            mark_result = self.state_store.mark_call_ended_atomic(call_id)
        except Exception:
            logger.exception(
                "ProgressiveCampaignHandler.finalize_progressive_pstn_end: error mark "
                "(call_id=%s, source=%s)",
                call_id,
                source or "unknown",
            )
            return False

        if mark_result is False:
            logger.info(
                "ProgressiveCampaignHandler.finalize_progressive_pstn_end: llamada %s ya finalizada "
                "(source=%s)",
                call_id,
                source or "unknown",
            )
            with self._pstn_hangup_lock:
                self._pstn_hangup_initiated_by_app.discard(channel_id)
            return False

        if mark_result is None:
            logger.warning(
                "ProgressiveCampaignHandler.finalize_progressive_pstn_end: contexto %s inexistente "
                "(source=%s)",
                call_id,
                source or "unknown",
            )
            return False

        uniqueid_pstn = getattr(context, "uniqueid_pstn", None)
        end_iso = datetime.now().astimezone().isoformat()
        bridge_wait_time = 0.0
        duracion_llamada = 0.0
        if context.bridge_created_ts:
            try:
                start_dt = datetime.fromisoformat(context.bridge_created_ts)
                if start_dt.tzinfo is None:
                    start_dt = start_dt.replace(tzinfo=datetime.now().astimezone().tzinfo)
                end_dt = datetime.fromisoformat(end_iso.replace("Z", "+00:00"))
                duracion_llamada = max(0.0, (end_dt - start_dt).total_seconds())
                bridge_wait_time = duracion_llamada
            except Exception:
                pass

        with self._pstn_hangup_lock:
            treat_as_timeout = channel_id in self._pstn_hangup_initiated_by_app
            if treat_as_timeout:
                self._pstn_hangup_initiated_by_app.discard(channel_id)

        self._report_progressive_pstn_end(
            call_id=call_id,
            channel_id=channel_id,
            context=context,
            refreshed=refreshed,
            uniqueid_pstn=uniqueid_pstn,
            end_iso=end_iso,
            bridge_wait_time=bridge_wait_time,
            duracion_llamada=duracion_llamada,
            treat_as_timeout=treat_as_timeout,
            is_post_voicebot_handoff=is_post_voicebot_handoff,
            vb_end_ts=vb_end_ts,
        )

        ctx_for_release = refreshed if refreshed is not None else context
        if self.agent_status_service:
            # Cupo voicebot solo si no hubo handoff (en handoff ya se liberó al bot)
            if not is_post_voicebot_handoff:
                try:
                    self.agent_status_service.release_voicebot_from_context(ctx_for_release)
                except Exception as e:
                    logger.warning(
                        "ProgressiveCampaignHandler.finalize_progressive_pstn_end: error liberando "
                        "voicebot call_id=%s: %s",
                        call_id,
                        e,
                    )
            # Agente humano (también tras handoff voicebot→humano): ONCALL→POSTCALL
            if (
                not getattr(ctx_for_release, "is_voicebot", False)
                and getattr(ctx_for_release, "agent_id", None) is not None
            ):
                try:
                    self.agent_status_service.set_postcall_and_clear_fields(
                        ctx_for_release.agent_id,
                        call_id=call_id,
                        campaign_id=getattr(ctx_for_release, "id_camp", None),
                    )
                except Exception as e:
                    logger.warning(
                        "ProgressiveCampaignHandler.finalize_progressive_pstn_end: error "
                        "set_postcall agente %s call_id=%s: %s",
                        ctx_for_release.agent_id,
                        call_id,
                        e,
                    )

        if self.pstn_reported_store and channel_id:
            self.pstn_reported_store.add(channel_id)

        try:
            self.state_store.unregister(call_id)
            logger.info(
                "Redis cleanup done for %s (finalize_progressive_pstn_end, source=%s)",
                call_id,
                source or "unknown",
            )
        except Exception:
            logger.exception(
                "ProgressiveCampaignHandler.finalize_progressive_pstn_end: error unregister %s",
                call_id,
            )

        return True

    def _stop_active_recording(self, context, bridge_id: str) -> None:
        recording_id = getattr(context, 'recording_id', None)
        if not recording_id and self.recording_service:
            recording_id = self.recording_service.get_active_recording(bridge_id)
        if not recording_id:
            return
        try:
            result = self.ari_client.stop_recording(recording_id)
            if result:
                logger.info("✅ Grabación %s detenida antes de destruir bridge %s", recording_id, bridge_id)
            else:
                logger.debug("⚠️ stop_recording retornó False para %s (puede que ya haya terminado)", recording_id)
        except Exception as e:
            logger.warning("⚠️ Error al detener grabación %s: %s", recording_id, e)

    def _parse_args_list(self, event: Union[StasisStartEvent, Dict[str, Any]]) -> List[str]:
        if isinstance(event, StasisStartEvent):
            if event.args and isinstance(event.args, list) and event.args:
                return event.args
            if event.channel.dialplan and event.channel.dialplan.app_data:
                app_data = event.channel.dialplan.app_data
                if app_data:
                    return [a.strip() for a in app_data.split(",") if a.strip()]
            return []
        channel = event.get("channel", {}) or {}
        dialplan = channel.get("dialplan", {}) or {}
        app_data = dialplan.get("app_data", "") or ""
        stasis_args = event.get("args")
        if isinstance(stasis_args, list) and stasis_args:
            return stasis_args
        if app_data:
            return [a.strip() for a in app_data.split(",") if a.strip()]
        return []

    def _extract_channel_info_from_event(
        self, event: Union[StasisStartEvent, Dict[str, Any]]
    ) -> tuple:
        if isinstance(event, StasisStartEvent):
            channel_id = event.channel.id
            channel_name = event.channel.name or channel_id
        else:
            channel = event.get("channel", {}) or {}
            channel_id = channel.get("id") if isinstance(channel, dict) else None
            channel_name = channel.get("name") if isinstance(channel, dict) else channel_id
        if not channel_id:
            return None, None
        return channel_id, channel_name

    def _extract_agent_id_from_agent_channel(
        self, channel_id: str, event: StasisStartEvent
    ) -> Optional[str]:
        try:
            value = self.ari_client.get_channel_variable(channel_id, "X-OML-AgentID")
            if value is not None and str(value).strip():
                return str(value).strip()
        except Exception:
            pass
        try:
            value = self.ari_client.get_channel_variable(channel_id, "OMLAGENTID")
            if value is not None and str(value).strip():
                return str(value).strip()
        except Exception:
            pass
        channel = getattr(event, "channel", None)
        if channel is not None:
            caller = getattr(channel, "caller", None)
            if caller is not None:
                raw = getattr(caller, "number", None) or getattr(caller, "name", None)
                if raw and isinstance(raw, str):
                    parts = [p for p in raw.split("_") if p]
                    if len(parts) >= 4:
                        return parts[-1]
        return None

    def _load_campaign_cfg(self, id_camp: str) -> Dict[str, Any]:
        now = time.monotonic()
        with _campaign_cfg_cache_lock:
            entry = _campaign_cfg_cache.get(id_camp)
            if entry is not None:
                ts, cfg = entry
                if now - ts < CAMPAIGN_CFG_TTL_SEC:
                    return cfg
        if not self.redis_client:
            return {
                "moh_sound": None,
                "welcome_sound": None,
                "max_wait_time": 3600,
                "strategy": "fewestcalls",
                "ring_timeout": settings.DEFAULT_ORIGINATE_TIMEOUT,
            }
        try:
            result = fetch_campaign_cfg_from_redis(self.redis_client, id_camp)
        except Exception:
            return {
                "moh_sound": None,
                "welcome_sound": None,
                "max_wait_time": 3600,
                "strategy": "fewestcalls",
                "ring_timeout": settings.DEFAULT_ORIGINATE_TIMEOUT,
            }
        with _campaign_cfg_cache_lock:
            _campaign_cfg_cache[id_camp] = (now, result)
        return result

    def _pending_amd_redis_key(self, channel_id: str) -> str:
        node_id = getattr(self.state_store, "node_id", None) or "default"
        return RedisKeys.pending_amd(node_id, channel_id)

    def _touch_pending_amd(self, channel_id: str) -> bool:
        """Renueva TTL de pending_amd sin alterar el payload."""
        if not self.redis_client or not channel_id:
            return False
        try:
            key = self._pending_amd_redis_key(channel_id)
            return bool(self.redis_client.expire(key, PENDING_AMD_TTL_SEC))
        except Exception:
            logger.debug(
                "touch pending_amd failed channel_id=%s", channel_id, exc_info=True,
            )
            return False

    def _create_and_register_context(
        self,
        call_id: str,
        channel_id: str,
        bridge_id: str,
        uniqueid: str,
        progressive_data: Dict[str, Any],
        queue_timeout_seconds: Optional[int] = None,
        pstn_answered_ts: Optional[str] = None,
    ) -> CallContext:
        with self.state_store.lock(call_id):
            existing = self.state_store.get(call_id)
            if existing:
                if pstn_answered_ts and not getattr(existing, "pstn_answered_ts", None):
                    existing.pstn_answered_ts = pstn_answered_ts
                    self.state_store.register_unsafe(call_id, existing)
                return existing
            id_camp = progressive_data.get("id_camp")
            id_customer = progressive_data.get("id_customer")
            tel_customer = progressive_data.get("tel_customer")
            call_type = progressive_data.get("call_type", CallType.DIALER_ID)
            context = CallContext(
                call_id=call_id,
                type=CallType.PROGRESSIVE,
                pstn_channel=channel_id,
                bridge_id=bridge_id,
                uniqueid_agent=None,
                uniqueid_pstn=uniqueid,
                agent_id=None,
                id_camp=int(id_camp) if id_camp else None,
                id_customer=int(id_customer) if id_customer else None,
                phone_number=tel_customer,
                call_type=call_type,
                bridge_created_ts=datetime.now().isoformat(),
                queue_timeout_seconds=queue_timeout_seconds,
                pstn_answered_ts=pstn_answered_ts,
                pstn_callerid=progressive_data.get("pstn_callerid") or None,
                effective_route_id=progressive_data.get("effective_route_id") or None,
            )
            existing_after = self.state_store.get(call_id)
            if existing_after:
                if pstn_answered_ts and not getattr(
                    existing_after, "pstn_answered_ts", None
                ):
                    existing_after.pstn_answered_ts = pstn_answered_ts
                    self.state_store.register_unsafe(call_id, existing_after)
                return existing_after
            self.state_store.register_unsafe(call_id, context)
            return context

    def on_start(
        self,
        event: BaseARIEvent,
        args_dict: Optional[Dict[str, str]] = None,
    ) -> None:
        if not isinstance(event, StasisStartEvent):
            return
        try:
            channel_id, channel_name = self._extract_channel_info_from_event(event)
            if not channel_id:
                return
            if args_dict is None:
                args = self._parse_args_list(event)
                args_dict = parse_ari_args(args)
            call_id = args_dict.get("callid") or args_dict.get("uniqueid") or channel_id
            uniqueid = channel_id
            id_camp = args_dict.get("id_camp") or args_dict.get("campaign_id")
            if not id_camp:
                logger.error(
                    "ProgressiveCampaignHandler.on_start: id_camp/campaign_id ausente para %s",
                    channel_id,
                )
                try:
                    self.ari_client.hangup_channel(channel_id)
                except Exception:
                    pass
                return
            progressive_data = {
                "id_camp": id_camp,
                "id_customer": args_dict.get("id_customer") or args_dict.get("customer_id"),
                "tel_customer": args_dict.get("tel_customer") or args_dict.get("phone_number"),
                "call_type": CallType.DIALER_ID,  # 2 = dialer (reporting)
                "callid": call_id,
            }
            campaign_cfg = self._load_campaign_cfg(str(id_camp))
            moh_sound = campaign_cfg["moh_sound"]
            max_wait_time = campaign_cfg["max_wait_time"]
            strategy = campaign_cfg["strategy"]
            ring_timeout = campaign_cfg["ring_timeout"]
            pending_meta = (
                self.legacy_forwarder.get_pending_dial_metadata(channel_id)
                if self.legacy_forwarder
                else None
            )
            if isinstance(pending_meta, dict):
                if pending_meta.get("pstn_callerid"):
                    progressive_data["pstn_callerid"] = pending_meta.get("pstn_callerid")
                if pending_meta.get("effective_route_id"):
                    progressive_data["effective_route_id"] = pending_meta.get(
                        "effective_route_id"
                    )
            amd_from_pending = bool(
                isinstance(pending_meta, dict)
                and pending_meta.get("amd") in (True, "True", "true", 1, "1")
            )
            amd_enabled = bool(campaign_cfg.get("amd") or amd_from_pending)

            if amd_enabled and self.redis_client:
                node_id = getattr(self.state_store, "node_id", None) or "default"
                pending_key = RedisKeys.pending_amd(node_id, channel_id)
                pending_data = {
                    "id_camp": id_camp,
                    "id_customer": progressive_data.get("id_customer"),
                    "tel_customer": progressive_data.get("tel_customer"),
                    "callid": call_id,
                    "uniqueid": uniqueid,
                    "moh_sound": moh_sound,
                    "max_wait_time": max_wait_time,
                    "strategy": strategy,
                    "ring_timeout": ring_timeout,
                    "customdialerdst": campaign_cfg.get("customdialerdst") or "",
                    "external_ag_host": campaign_cfg.get("external_ag_host") or "",
                    "maxqcall": campaign_cfg.get("maxqcall", 10),
                    "voicebot": campaign_cfg.get("voicebot"),
                    "voicebot_strategy": campaign_cfg.get("voicebot_strategy", "random"),
                    # H7: marca el inicio del análisis AMD (dialplan [amd]).
                    "amd_start_ts": datetime.now().astimezone().isoformat(),
                }
                if progressive_data.get("pstn_callerid"):
                    pending_data["pstn_callerid"] = progressive_data.get("pstn_callerid")
                if progressive_data.get("effective_route_id"):
                    pending_data["effective_route_id"] = progressive_data.get(
                        "effective_route_id"
                    )
                redirect_ok = False
                try:
                    self.redis_client.set(
                        pending_key,
                        json.dumps(pending_data),
                        ex=PENDING_AMD_TTL_SEC,
                    )
                    redirect_ok = self.ari_client.redirect_to_dialplan(
                        channel_id, context="amd", extension="s", priority=1
                    )
                    if redirect_ok:
                        logger.info(
                            "ProgressiveCampaignHandler: AMD activo para campaña %s, canal %s redirigido a dialplan [amd]",
                            id_camp,
                            channel_id,
                        )
                    else:
                        logger.warning(
                            "ProgressiveCampaignHandler: redirect_to_dialplan falló para %s, continuando sin AMD",
                            channel_id,
                        )
                        self.redis_client.delete(pending_key)
                except Exception as e:
                    logger.exception(
                        "ProgressiveCampaignHandler: error redirigiendo a AMD para %s: %s",
                        channel_id,
                        e,
                    )
                    try:
                        self.redis_client.delete(pending_key)
                    except Exception:
                        pass
                if redirect_ok:
                    return
                if self.legacy_forwarder and id_camp is not None:
                    self.legacy_forwarder.submit_dial_answered_pstn(
                        id_camp,
                        progressive_data.get("id_customer") or "",
                        progressive_data.get("tel_customer") or "",
                        callid=call_id or "",
                        channel_id=channel_id,
                    )
            elif amd_enabled and not self.redis_client:
                logger.warning(
                    "ProgressiveCampaignHandler: AMD activo para campaña %s pero redis_client no disponible, continuando sin AMD",
                    id_camp,
                )
                if self.legacy_forwarder and id_camp is not None:
                    self.legacy_forwarder.submit_dial_answered_pstn(
                        id_camp,
                        progressive_data.get("id_customer") or "",
                        progressive_data.get("tel_customer") or "",
                        callid=call_id or "",
                        channel_id=channel_id,
                    )

            # Fail-closed: ya hay contexto para este call_id → no crear otro bridge.
            try:
                existing_early = self.state_store.get(call_id)
            except Exception:
                existing_early = None
            if existing_early:
                logger.warning(
                    "ProgressiveCampaignHandler.on_start: contexto ya existe para "
                    "call_id=%s (bridge=%s); omitiendo setup duplicado (channel=%s)",
                    call_id,
                    getattr(existing_early, "bridge_id", None),
                    channel_id,
                )
                existing_pstn = getattr(existing_early, "pstn_channel", None)
                if channel_id and channel_id != existing_pstn:
                    try:
                        self.ari_client.hangup_channel(channel_id)
                    except Exception:
                        logger.exception(
                            "ProgressiveCampaignHandler.on_start: error colgando canal "
                            "duplicado %s call_id=%s",
                            channel_id,
                            call_id,
                        )
                return

            bridge_id = self.call_service.create_bridge(bridge_type="mixing")
            if not bridge_id:
                logger.error(
                    "ProgressiveCampaignHandler.on_start: no se pudo crear bridge, colgando %s",
                    channel_id,
                )
                if self.legacy_forwarder and id_camp is not None:
                    try:
                        self.legacy_forwarder.submit_dial_exit_timeout(
                            id_camp,
                            progressive_data.get("id_customer") or "",
                            progressive_data.get("tel_customer") or "",
                            callid=call_id or "",
                        )
                        self.legacy_forwarder.cleanup_pending_dial(channel_id)
                    except Exception:
                        logger.exception(
                            "ProgressiveCampaignHandler.on_start: error reportando fallo de bridge al dialer para %s",
                            channel_id,
                        )
                if self.pstn_reported_store and channel_id:
                    self.pstn_reported_store.add(channel_id)
                try:
                    self.ari_client.hangup_channel(channel_id)
                except Exception:
                    pass
                return
            self._start_progressive_distribution(
                channel_id=channel_id,
                bridge_id=bridge_id,
                call_id=call_id,
                uniqueid=uniqueid,
                id_camp=id_camp,
                progressive_data=progressive_data,
                campaign_cfg=campaign_cfg,
            )
        except Exception as e:
            logger.error("ProgressiveCampaignHandler.on_start: %s", e, exc_info=True)

    def _start_progressive_distribution(
        self,
        channel_id: str,
        bridge_id: str,
        call_id: str,
        uniqueid: str,
        id_camp: Any,
        progressive_data: Dict[str, Any],
        campaign_cfg: Dict[str, Any],
        context_already_registered: bool = False,
    ) -> None:
        """Bridge ya creado: answer, agregar al bridge, MOH, contexto, cola y distribución (voicebot o humanos)."""
        max_wait_time = campaign_cfg.get("max_wait_time", 3600)
        strategy = campaign_cfg.get("strategy", "fewestcalls")
        ring_timeout = campaign_cfg.get("ring_timeout", settings.DEFAULT_ORIGINATE_TIMEOUT)
        if context_already_registered:
            with self.state_store.lock(call_id):
                existing_ctx = self.state_store.get(call_id)
                if existing_ctx and not getattr(existing_ctx, "pstn_answered_ts", None):
                    existing_ctx.pstn_answered_ts = datetime.now().isoformat()
                    self.state_store.register_unsafe(call_id, existing_ctx)
        pstn_answered_ts = None
        if not context_already_registered:
            try:
                self.ari_client.answer(channel_id)
            except Exception:
                logger.exception(
                    "Error respondiendo canal PSTN %s; abortando setup progressive "
                    "(bridge=%s, call_id=%s)",
                    channel_id,
                    bridge_id,
                    call_id,
                )
                try:
                    self.ari_client.destroy_bridge(bridge_id)
                except Exception:
                    logger.exception(
                        "Error destruyendo bridge %s tras fallo de answer", bridge_id
                    )
                try:
                    self.ari_client.hangup_channel(channel_id)
                except Exception:
                    logger.exception(
                        "Error colgando canal PSTN %s tras fallo de answer", channel_id
                    )
                return
            pstn_answered_ts = datetime.now().isoformat()
            try:
                self.call_service.add_channel_to_bridge(bridge_id, channel_id)
            except Exception:
                logger.exception("Error agregando PSTN %s al bridge %s", channel_id, bridge_id)

        if not context_already_registered:
            ctx = self._create_and_register_context(
                call_id=call_id,
                channel_id=channel_id,
                bridge_id=bridge_id,
                uniqueid=uniqueid,
                progressive_data=progressive_data,
                queue_timeout_seconds=max_wait_time,
                pstn_answered_ts=pstn_answered_ts,
            )
            if getattr(ctx, "bridge_id", None) and str(ctx.bridge_id) != str(bridge_id):
                self._discard_duplicate_setup_bridge(
                    call_id, channel_id, bridge_id, ctx
                )
                return

        deferred = {
            "bridge_id": bridge_id,
            "channel_id": channel_id,
            "uniqueid": uniqueid,
            "id_camp": id_camp,
            "progressive_data": progressive_data,
            "campaign_cfg": dict(campaign_cfg),
            "max_wait_time": max_wait_time,
            "strategy": strategy,
            "ring_timeout": ring_timeout,
        }
        # Press-One: gate Redis PRESSONE=1; no altera dialer normal.
        press_one = getattr(self, "press_one_handler", None)
        if press_one is not None and pressone_poc_should_run(
            str(id_camp) if id_camp is not None else "",
            self.redis_client,
        ):
            logger.info(
                "Progressive: Press-One PoC call_id=%s campana=%s",
                call_id,
                id_camp,
            )
            press_one.start(call_id, deferred)
            return

        welcome_sound = campaign_cfg.get("welcome_sound")
        if start_welcome_or_continue(
            self.ari_client,
            self.state_store,
            call_id,
            channel_id,
            welcome_sound,
            RESUME_DIALER,
        ):
            with self._welcome_deferred_lock:
                self._welcome_deferred[call_id] = deferred
            logger.info(
                "Progressive: WELCOMEPLAY pendiente call_id=%s sound=%s",
                call_id,
                welcome_sound,
            )
            return

        self._begin_dialer_queue_hold_and_distribute(call_id, deferred)

    def _begin_dialer_queue_hold_and_distribute(
        self, call_id: str, deferred: Dict[str, Any]
    ) -> None:
        """MOH + on_enter_queue + distribución progressive (tras welcome o sin audio)."""
        with self.state_store.lock(call_id):
            ctx = self.state_store.get(call_id)
            if not ctx or getattr(ctx, "call_ended", False):
                logger.info(
                    "Progressive _begin_queue_hold: omitiendo call_id=%s (ended/sin ctx)",
                    call_id,
                )
                return
            clear_welcome_flags(ctx)
            self.state_store.register_unsafe(call_id, ctx)

        bridge_id = deferred["bridge_id"]
        channel_id = deferred["channel_id"]
        uniqueid = deferred["uniqueid"]
        id_camp = deferred["id_camp"]
        progressive_data = deferred["progressive_data"]
        campaign_cfg = deferred["campaign_cfg"]
        max_wait_time = deferred["max_wait_time"]
        strategy = deferred["strategy"]
        ring_timeout = deferred["ring_timeout"]

        # MOH dialer: clase fija DIALER_MOH_CLASS si no hay MOH de campaña.
        moh_class = (
            campaign_cfg.get("moh_sound")
            if campaign_cfg.get("moh_sound")
            else DIALER_MOH_CLASS
        )
        try:
            self.ari_client.post(
                f"bridges/{bridge_id}/moh",
                params={"mohClass": moh_class},
            )
        except Exception:
            logger.exception("Error iniciando MOH en bridge %s", bridge_id)

        if self.queue_event_manager:
            try:
                self.queue_event_manager.on_enter_queue(
                    callid=call_id,
                    uniqueid=uniqueid,
                    campana_id=str(id_camp),
                )
            except Exception:
                logger.exception("Error on_enter_queue para %s", call_id)

        if not self.distribution_service:
            logger.error(
                "ProgressiveCampaignHandler._begin_dialer_queue_hold_and_distribute: "
                "distribution_service no inyectado para %s",
                call_id,
            )
            return
        distribution_metadata = {
            "id_customer": progressive_data.get("id_customer"),
            "id_camp": id_camp,
            "tel_customer": progressive_data.get("tel_customer"),
            "callid": call_id,
            "call_type": CallType.DIALER_ID,
        }
        try:
            if campaign_cfg.get("voicebot"):
                self.distribution_service.start_voicebot_distribution(
                    call_id=call_id,
                    campaign_id=str(id_camp),
                    bridge_id=bridge_id,
                    strategy=campaign_cfg.get("voicebot_strategy", "random"),
                    ring_timeout=ring_timeout,
                    queue_timeout_sec=max_wait_time,
                    pstn_channel_id=channel_id,
                    uniqueid=uniqueid,
                    distribution_metadata=distribution_metadata,
                    external_host=campaign_cfg.get("external_ag_host") or "",
                    max_qcalls=campaign_cfg.get("maxqcall", 10),
                    on_queue_timeout_callback=self._on_queue_timeout_for_dialer,
                )
            else:
                self.distribution_service.start_distribution(
                    call_id=call_id,
                    campaign_id=str(id_camp),
                    bridge_id=bridge_id,
                    strategy=strategy,
                    ring_timeout=ring_timeout,
                    queue_timeout_sec=max_wait_time,
                    pstn_channel_id=channel_id,
                    uniqueid=uniqueid,
                    distribution_metadata=distribution_metadata,
                    on_queue_timeout_callback=self._on_queue_timeout_for_dialer,
                )
        except Exception:
            logger.exception("Error iniciando distribución para %s", call_id)

    def on_welcome_finished(self, call_id: str) -> None:
        """Tras WELCOMEPLAY: MOH + enter_queue + distribución progressive."""
        if not claim_welcome_resume(self.state_store, call_id):
            with self._welcome_deferred_lock:
                self._welcome_deferred.pop(call_id, None)
            logger.info(
                "Progressive on_welcome_finished: resume no autorizado call_id=%s",
                call_id,
            )
            return
        with self._welcome_deferred_lock:
            deferred = self._welcome_deferred.pop(call_id, None)
        if not deferred:
            logger.warning(
                "Progressive on_welcome_finished: sin deferred call_id=%s", call_id
            )
            return
        self._begin_dialer_queue_hold_and_distribute(call_id, deferred)

    def _abort_amd_before_answer(
        self,
        channel_id: str,
        pending_key: Optional[str] = None,
        bridge_id: Optional[str] = None,
        id_camp: Any = None,
        id_customer: Any = None,
        tel_customer: Any = None,
        call_id: Optional[str] = None,
    ) -> None:
        """Limpia bridge/pending_amd y notifica fallo técnico al dialer antes de colgar."""
        if bridge_id:
            try:
                self.ari_client.destroy_bridge(bridge_id)
            except Exception:
                pass
        if self.legacy_forwarder:
            try:
                meta = self.legacy_forwarder.get_pending_dial_metadata(channel_id)

                def _meta_first(*keys: str) -> Any:
                    if not isinstance(meta, dict):
                        return None
                    for key in keys:
                        value = meta.get(key)
                        if value not in (None, ""):
                            return value
                    return None

                # Prefer args; fallback a claves del pending store (dial_pstn:
                # id_camp/campaign_id, id_customer, tel_customer).
                eff_camp = id_camp if id_camp is not None else _meta_first(
                    "id_camp", "campaign_id"
                )
                if id_customer is not None and id_customer != "":
                    eff_customer = id_customer
                else:
                    eff_customer = _meta_first("id_customer", "contact_id") or ""
                if tel_customer is not None and tel_customer != "":
                    eff_tel = tel_customer
                else:
                    eff_tel = _meta_first(
                        "tel_customer", "phone_number", "number"
                    ) or ""
                eff_callid = (
                    call_id
                    or _meta_first("callid", "related_call_id", "uniqueid")
                    or channel_id
                )
                eff_attempt = _meta_first("attempt_id")
                # Solo acusar+cleanup si attach no fallaría por campos vacíos;
                # si faltan datos, dejar pending para que ChannelDestroyed libere cupo.
                if (
                    eff_camp is not None
                    and str(eff_camp).strip() != ""
                    and str(eff_customer).strip() != ""
                    and str(eff_tel).strip() != ""
                ):
                    self.legacy_forwarder.submit_dial_chanunavail(
                        eff_camp,
                        eff_customer,
                        eff_tel,
                        callid=eff_callid,
                        channel_id=channel_id,
                        attempt_id=eff_attempt,
                    )
                    self.legacy_forwarder.cleanup_pending_dial(channel_id)
                    if self.pstn_reported_store and channel_id:
                        self.pstn_reported_store.add(channel_id)
                else:
                    logger.warning(
                        "ProgressiveCampaignHandler._abort_amd_before_answer: "
                        "sin campos de negocio para CHANUNAVAIL "
                        "(channel_id=%s camp=%r customer=%r tel=%r); "
                        "pending dial intacto para ChannelDestroyed",
                        channel_id,
                        eff_camp,
                        eff_customer,
                        eff_tel,
                    )
            except Exception:
                logger.exception(
                    "ProgressiveCampaignHandler._abort_amd_before_answer: error notificando al dialer para %s",
                    channel_id,
                )
        if pending_key and self.redis_client:
            try:
                self.redis_client.delete(pending_key)
            except Exception:
                pass
        try:
            self.ari_client.hangup_channel(channel_id)
        except Exception:
            pass

    def on_amd_done(
        self,
        event: BaseARIEvent,
        args_dict: Optional[Dict[str, Any]] = None,
        args_list: Optional[List[str]] = None,
    ) -> None:
        """Canal vuelve del dialplan [amd] con amd_done, AMDSTATUS, AMDCAUSE. Solo continuar si AMDSTATUS == HUMAN."""
        if not isinstance(event, StasisStartEvent):
            return
        args_list = args_list or []
        channel_id, _ = self._extract_channel_info_from_event(event)
        if not channel_id:
            return
        amd_status = (args_list[1] if len(args_list) >= 2 else "").strip()
        amd_cause = args_list[2] if len(args_list) >= 3 else ""

        pending_key = self._pending_amd_redis_key(channel_id)
        raw = None
        if self.redis_client:
            try:
                raw = self.redis_client.get(pending_key)
            except Exception:
                logger.exception("Error leyendo pending_amd para canal %s", channel_id)
        if raw:
            self._touch_pending_amd(channel_id)
        if not raw:
            logger.warning(
                "ProgressiveCampaignHandler.on_amd_done: sin pending_amd para canal %s (TTL expirado o inconsistencia), colgando",
                channel_id,
            )
            self._abort_amd_before_answer(channel_id, pending_key=pending_key)
            return
        try:
            pending_data = json.loads(raw if isinstance(raw, str) else raw.decode("utf-8"))
        except Exception as e:
            logger.exception("ProgressiveCampaignHandler.on_amd_done: error parseando pending_amd para %s: %s", channel_id, e)
            self._abort_amd_before_answer(channel_id, pending_key=pending_key)
            return

        id_camp = pending_data.get("id_camp")
        id_customer = pending_data.get("id_customer")
        tel_customer = pending_data.get("tel_customer")
        call_id = pending_data.get("callid") or channel_id
        uniqueid = pending_data.get("uniqueid") or channel_id
        end_iso = datetime.now().astimezone().isoformat()

        # H7: latencia AMD. MACHINE la embebe en Dial AMD (P0); HUMAN sigue job AmdLatency.
        amd_duration = None
        if self.legacy_forwarder and id_camp is not None:
            amd_duration = self.legacy_forwarder.compute_amd_duration_sec(
                pending_data.get("amd_start_ts"), end_iso,
            )

        allow_distribution, amd_policy_reason = self._is_amd_result_allowed_for_distribution(
            amd_status=amd_status,
            voicebot_enabled=bool(pending_data.get("voicebot")),
        )
        if not allow_distribution:
            logger.info(
                "ProgressiveCampaignHandler.on_amd_done: AMD resultado no elegible (status=%s, cause=%s, policy=%s), colgando canal %s",
                amd_status,
                amd_cause,
                amd_policy_reason,
                channel_id,
            )
            # Registrar EXIT_AMD en interactions_summary (vía acd-log-processor)
            if self.reporter and id_camp is not None:
                try:
                    call_data = {
                        "callid": call_id,
                        "id_camp": id_camp,
                        "id_customer": id_customer,
                        "phone_number": tel_customer,
                        "tel_customer": tel_customer,
                        "call_type": CallType.DIALER_ID,
                        "ts_start_iso": end_iso,
                        "ts_answer_iso": None,
                    }
                    if id_camp and self.route_validator:
                        from services.route_validator import resolve_numero_origen
                        trunk_callerid = resolve_numero_origen(
                            self.route_validator,
                            id_camp,
                            override_route_id=pending_data.get("effective_route_id"),
                            meta=pending_data,
                        )
                        if trunk_callerid is not None:
                            call_data["numero_origen"] = trunk_callerid
                    self.reporter.log_segment_end(
                        call_data=call_data,
                        event_final="EXIT_AMD",
                        is_transfer=False,
                        quien_corto=0,
                        uniqueid=uniqueid,
                        callid=call_id,
                        end_iso=end_iso,
                        bridge_wait_time=0.0,
                        duracion_llamada=0.0,
                        bot_duration=0.0,
                        agent_duration=0.0,
                        channel_leg="PSTN",
                        channel_leg_id=channel_id,
                        channel_leg_name=channel_id,
                        channel_leg_start_ts=end_iso,
                        channel_leg_answer_ts=None,
                        channel_leg_end_ts=end_iso,
                    )
                except Exception:
                    logger.exception(
                        "ProgressiveCampaignHandler.on_amd_done: error reportando EXIT_AMD para canal %s",
                        channel_id,
                    )
            dial_amd_submitted = False
            if self.legacy_forwarder and id_camp is not None:
                # Un solo job Dial AMD (amd_duration embebido). ChannelDestroyed posterior
                # no debe reenviar a process-event (pstn_reported credit_via_dial_amd).
                dial_meta = self.legacy_forwarder.get_pending_dial_metadata(
                    channel_id,
                )
                attempt_id = None
                if isinstance(dial_meta, dict):
                    attempt_id = dial_meta.get("attempt_id")
                if attempt_id in (None, ""):
                    attempt_id = pending_data.get("attempt_id")
                if attempt_id in (None, ""):
                    attempt_id = None
                else:
                    attempt_id = str(attempt_id)
                self.legacy_forwarder.submit_dial_amd(
                    id_camp,
                    id_customer or "",
                    tel_customer or "",
                    callid=call_id or "",
                    amd_duration=amd_duration,
                    attempt_id=attempt_id,
                )
                self.legacy_forwarder.cleanup_pending_dial(channel_id)
                dial_amd_submitted = True
            if self.pstn_reported_store and channel_id:
                self.pstn_reported_store.add(
                    channel_id, credit_via_dial_amd=dial_amd_submitted,
                )
            if self.redis_client:
                try:
                    self.redis_client.delete(pending_key)
                except Exception:
                    pass
            try:
                self.ari_client.hangup_channel(channel_id)
            except Exception:
                pass
            return

        if amd_status.strip().upper() == "NOTSURE":
            logger.info(
                "ProgressiveCampaignHandler.on_amd_done: AMD NOTSURE aceptado para distribucion (policy=%s, cause=%s, channel=%s)",
                amd_policy_reason,
                amd_cause,
                channel_id,
            )

        # HUMAN: métrica AmdLatency (sujeta a backpressure de cola).
        if self.legacy_forwarder and id_camp is not None and amd_duration is not None:
            self.legacy_forwarder.submit_amd_latency(
                id_camp, amd_duration, callid=call_id or "",
            )

        call_id = pending_data.get("callid") or channel_id
        uniqueid = pending_data.get("uniqueid") or channel_id
        id_camp = pending_data.get("id_camp")
        if not id_camp:
            logger.error("ProgressiveCampaignHandler.on_amd_done: id_camp ausente en pending_amd para %s", channel_id)
            self._abort_amd_before_answer(
                channel_id,
                pending_key=pending_key,
                id_customer=id_customer,
                tel_customer=tel_customer,
                call_id=call_id,
            )
            return
        progressive_data = {
            "id_camp": id_camp,
            "id_customer": pending_data.get("id_customer"),
            "tel_customer": pending_data.get("tel_customer"),
            "call_type": CallType.DIALER_ID,
            "callid": call_id,
        }
        if pending_data.get("pstn_callerid"):
            progressive_data["pstn_callerid"] = pending_data.get("pstn_callerid")
        if pending_data.get("effective_route_id"):
            progressive_data["effective_route_id"] = pending_data.get("effective_route_id")
        campaign_cfg = {
            "moh_sound": pending_data.get("moh_sound"),
            "max_wait_time": pending_data.get("max_wait_time", 3600),
            "strategy": pending_data.get("strategy", "fewestcalls"),
            "ring_timeout": pending_data.get("ring_timeout", settings.DEFAULT_ORIGINATE_TIMEOUT),
            "customdialerdst": pending_data.get("customdialerdst") or "",
            "external_ag_host": pending_data.get("external_ag_host") or "",
            "maxqcall": pending_data.get("maxqcall", 10),
            "voicebot": pending_data.get("voicebot"),
            "voicebot_strategy": pending_data.get("voicebot_strategy", "random"),
        }

        try:
            existing_early = self.state_store.get(call_id)
        except Exception:
            existing_early = None
        if existing_early:
            logger.warning(
                "ProgressiveCampaignHandler.on_amd_done: contexto ya existe para "
                "call_id=%s; omitiendo setup duplicado (channel=%s)",
                call_id,
                channel_id,
            )
            existing_pstn = getattr(existing_early, "pstn_channel", None)
            if channel_id and channel_id != existing_pstn:
                try:
                    self.ari_client.hangup_channel(channel_id)
                except Exception:
                    pass
            if self.redis_client:
                try:
                    self.redis_client.delete(pending_key)
                except Exception:
                    pass
            return

        bridge_id = self.call_service.create_bridge(bridge_type="mixing")
        if not bridge_id:
            logger.error(
                "ProgressiveCampaignHandler.on_amd_done: no se pudo crear bridge para %s, colgando",
                channel_id,
            )
            self._abort_amd_before_answer(
                channel_id,
                pending_key=pending_key,
                id_camp=id_camp,
                id_customer=id_customer,
                tel_customer=tel_customer,
                call_id=call_id,
            )
            return

        # A2: registrar CallContext mínimo ANTES de Dial ANSWER al dialer,
        # para que un ChannelDestroyed en esta ventana no se clasifique mal.
        pstn_answered_ts = None
        try:
            self.ari_client.answer(channel_id)
            pstn_answered_ts = datetime.now().isoformat()
        except Exception:
            logger.exception(
                "ProgressiveCampaignHandler.on_amd_done: error answer PSTN %s",
                channel_id,
            )
        try:
            self.call_service.add_channel_to_bridge(bridge_id, channel_id)
        except Exception:
            logger.exception(
                "ProgressiveCampaignHandler.on_amd_done: error add PSTN %s a bridge %s; "
                "colgando sin ANSWER al dialer",
                channel_id,
                bridge_id,
            )
            self._abort_amd_before_answer(
                channel_id,
                pending_key=pending_key,
                bridge_id=bridge_id,
                id_camp=id_camp,
                id_customer=id_customer,
                tel_customer=tel_customer,
                call_id=call_id,
            )
            return

        try:
            ctx = self._create_and_register_context(
                call_id=call_id,
                channel_id=channel_id,
                bridge_id=bridge_id,
                uniqueid=uniqueid,
                progressive_data=progressive_data,
                queue_timeout_seconds=campaign_cfg.get("max_wait_time", 3600),
                pstn_answered_ts=pstn_answered_ts,
            )
        except Exception:
            logger.exception(
                "ProgressiveCampaignHandler.on_amd_done: error registrando contexto %s; "
                "colgando sin ANSWER al dialer",
                channel_id,
            )
            self._abort_amd_before_answer(
                channel_id,
                pending_key=pending_key,
                bridge_id=bridge_id,
                id_camp=id_camp,
                id_customer=id_customer,
                tel_customer=tel_customer,
                call_id=call_id,
            )
            return

        if getattr(ctx, "bridge_id", None) and str(ctx.bridge_id) != str(bridge_id):
            self._discard_duplicate_setup_bridge(call_id, channel_id, bridge_id, ctx)
            if self.redis_client:
                try:
                    self.redis_client.delete(pending_key)
                except Exception:
                    pass
            return

        if self.redis_client:
            try:
                self.redis_client.delete(pending_key)
            except Exception:
                pass

        if self.legacy_forwarder and id_camp is not None:
            self.legacy_forwarder.submit_dial_answered_pstn(
                id_camp,
                id_customer or "",
                tel_customer or "",
                callid=call_id or "",
                channel_id=channel_id,
            )

        self._start_progressive_distribution(
            channel_id=channel_id,
            bridge_id=bridge_id,
            call_id=call_id,
            uniqueid=uniqueid,
            id_camp=id_camp,
            progressive_data=progressive_data,
            campaign_cfg=campaign_cfg,
            context_already_registered=True,
        )

    def _is_amd_result_allowed_for_distribution(
        self,
        amd_status: str,
        voicebot_enabled: bool,
    ) -> tuple[bool, str]:
        normalized_status = (amd_status or "").strip().upper()
        if normalized_status == "HUMAN":
            return True, "human"
        if normalized_status != "NOTSURE":
            return False, "non_human"
        if voicebot_enabled:
            if settings.AMD_ALLOW_NOTSURE_TO_VOICEBOT:
                return True, "notsure_voicebot_enabled"
            return False, "notsure_voicebot_blocked"
        if settings.AMD_ALLOW_NOTSURE_TO_AGENT:
            return True, "notsure_agent_enabled"
        return False, "notsure_agent_blocked"

    def on_up(self, event: BaseARIEvent) -> None:
        pass

    def on_agent_stasis_start(self, event: StasisStartEvent, args_dict: Dict[str, Any]) -> None:
        try:
            channel_id = event.channel.id if event.channel else None
            if not channel_id:
                return
            call_id = args_dict.get("callid") or args_dict.get("related_call_id")
            if not call_id:
                logger.warning(
                    "ProgressiveCampaignHandler.on_agent_stasis_start: sin callid para %s",
                    channel_id,
                )
                return
            answer_accepted = self.distribution_service.handle_agent_answer(
                call_id, channel_id
            )
            if not answer_accepted:
                if self.distribution_service.recover_or_drop_late_agent_leg(
                    call_id, channel_id
                ):
                    logger.info(
                        "ProgressiveCampaignHandler.on_agent_stasis_start: StasisStart "
                        "tardío recuperado call_id=%s channel=%s",
                        call_id,
                        channel_id,
                    )
                else:
                    return
            # Parar loop + timer; no dequeue hasta ONCALL / redistribute
            self.distribution_service.stop_distribution(
                call_id,
                cancel_timer=True,
                hangup_agent_channel=False,
                dequeue_waiting=False,
            )
            logger.info(
                "[Progressive] Agente contestó: canal %s para call_id=%s",
                channel_id,
                call_id,
            )
            agent_id_str: Optional[str] = None
            bridge_id: Optional[str] = None
            with self.state_store.lock(call_id):
                peek = self.state_store.get(call_id)
                if not peek:
                    agent_id_str = self._extract_agent_id_from_agent_channel(
                        channel_id, event
                    )
                    if agent_id_str and self.agent_status_service:
                        try:
                            self.agent_status_service.release_distribution_reservation(
                                int(agent_id_str), call_id, restore_ready=True
                            )
                        except (ValueError, TypeError):
                            pass
                    return
                bridge_id = peek.bridge_id
                is_voicebot = bool(getattr(peek, "is_voicebot", False))
                if not is_voicebot and getattr(peek, "agent_id", None) is not None:
                    agent_id_str = str(peek.agent_id)

            if not is_voicebot and not agent_id_str:
                agent_id_str = self._extract_agent_id_from_agent_channel(channel_id, event)

            if not bridge_id:
                logger.warning(
                    "ProgressiveCampaignHandler.on_agent_stasis_start: sin bridge_id call_id=%s",
                    call_id,
                )
                reserved_agent_id: Optional[int] = None
                pstn_for_redistribute: Optional[str] = None
                with self.state_store.lock(call_id):
                    fc = self.state_store.get(call_id)
                    if fc:
                        reserved_agent_id = getattr(fc, "agent_id", None)
                        pstn_for_redistribute = getattr(fc, "pstn_channel", None)
                        fc.distribution_answer_accepted = False
                        if fc.agent_attempt_channel == channel_id:
                            fc.agent_attempt_channel = None
                        self.state_store.register_unsafe(call_id, fc)
                if reserved_agent_id is not None and self.agent_status_service:
                    self.agent_status_service.release_distribution_reservation(
                        reserved_agent_id, call_id, restore_ready=True
                    )
                try:
                    self.ari_client.hangup_channel(channel_id)
                except Exception:
                    pass
                self.distribution_service.redistribute_after_failed_consolidation(
                    call_id,
                    pstn_channel_id=pstn_for_redistribute,
                    on_queue_timeout_callback=self._on_queue_timeout_for_dialer,
                )
                return

            bridge_ok = False
            try:
                self.call_service.add_channel_to_bridge(bridge_id, channel_id)
                bridge_ok = True
            except Exception:
                logger.exception("Error agregando agente %s al bridge %s", channel_id, bridge_id)

            queue_uniqueid = call_id
            id_camp: Optional[int] = None
            id_customer_for_event: Optional[Any] = None
            agent_id_for_event: Optional[int] = None
            phone_number: Optional[str] = None
            pstn_for_redistribute: Optional[str] = None
            is_voicebot_for_event = False
            with self.state_store.lock(call_id):
                fresh = self.state_store.get(call_id)
                if not fresh:
                    logger.info(
                        "ProgressiveCampaignHandler.on_agent_stasis_start: contexto "
                        "desapareció tras bridge para call_id=%s",
                        call_id,
                    )
                elif bridge_ok:
                    fresh.agent_connected_channel = channel_id
                    if fresh.agent_attempt_channel == channel_id:
                        fresh.agent_attempt_channel = None
                    if not fresh.uniqueid_agent:
                        fresh.uniqueid_agent = channel_id
                    if not fresh.agent_answered_ts:
                        fresh.agent_answered_ts = datetime.now().isoformat()
                    if getattr(fresh, "is_voicebot", False):
                        fresh.voicebot_leg_start_ts = fresh.agent_answered_ts
                    if agent_id_str:
                        try:
                            fresh.agent_id = int(agent_id_str)
                        except (ValueError, TypeError):
                            pass
                    self.state_store.register_unsafe(call_id, fresh)
                    id_camp = fresh.id_camp
                    id_customer_for_event = getattr(fresh, "id_customer", None)
                    agent_id_for_event = getattr(fresh, "agent_id", None)
                    is_voicebot_for_event = getattr(fresh, "is_voicebot", False)
                    queue_uniqueid = fresh.uniqueid_pstn or call_id
                    phone_number = getattr(fresh, "phone_number", None)
                    pstn_for_redistribute = getattr(fresh, "pstn_channel", None)
                else:
                    fresh.distribution_answer_accepted = False
                    if fresh.agent_attempt_channel == channel_id:
                        fresh.agent_attempt_channel = None
                    self.state_store.register_unsafe(call_id, fresh)
                    id_camp = fresh.id_camp
                    id_customer_for_event = getattr(fresh, "id_customer", None)
                    agent_id_for_event = getattr(fresh, "agent_id", None)
                    is_voicebot_for_event = getattr(fresh, "is_voicebot", False)
                    queue_uniqueid = fresh.uniqueid_pstn or call_id
                    phone_number = getattr(fresh, "phone_number", None)
                    pstn_for_redistribute = getattr(fresh, "pstn_channel", None)

            if not fresh:
                if agent_id_str and self.agent_status_service:
                    try:
                        self.agent_status_service.release_distribution_reservation(
                            int(agent_id_str), call_id, restore_ready=True
                        )
                    except (ValueError, TypeError):
                        pass
                try:
                    self.ari_client.hangup_channel(channel_id)
                except Exception:
                    pass
                return

            if not bridge_ok:
                if agent_id_for_event is not None and self.agent_status_service:
                    self.agent_status_service.release_distribution_reservation(
                        agent_id_for_event, call_id, restore_ready=True
                    )
                try:
                    self.ari_client.hangup_channel(channel_id)
                except Exception:
                    pass
                self.distribution_service.redistribute_after_failed_consolidation(
                    call_id,
                    pstn_channel_id=pstn_for_redistribute,
                    on_queue_timeout_callback=self._on_queue_timeout_for_dialer,
                )
                return

            if is_voicebot_for_event and self.legacy_forwarder and id_camp is not None:
                is_audiosocket_vb = bool(
                    args_dict.get("voicebot_transport") == "audiosocket"
                    or args_dict.get("audiosocket_uuid")
                )
                if not is_audiosocket_vb:
                    vb_meta = self.legacy_forwarder.get_pending_dial_metadata(channel_id)
                    if isinstance(vb_meta, dict) and (
                        vb_meta.get("voicebot_transport") == "audiosocket"
                        or vb_meta.get("audiosocket_uuid")
                    ):
                        is_audiosocket_vb = True
                if is_audiosocket_vb:
                    try:
                        self.legacy_forwarder.submit_dial_answered_agent(
                            id_camp,
                            id_customer_for_event or "",
                            phone_number or "",
                            callid=call_id,
                        )
                        self.legacy_forwarder.cleanup_pending_dial(channel_id)
                    except Exception:
                        logger.exception(
                            "ProgressiveCampaignHandler.on_agent_stasis_start: error enviando Dial ANSWER to_agent (audiosocket) para %s",
                            call_id,
                        )

            if self.agent_status_service and agent_id_for_event and bridge_id:
                try:
                    if is_voicebot_for_event:
                        self.agent_status_service.register_voicebot_active_call(
                            agent_id=agent_id_for_event,
                            call_id=call_id,
                            bridge_id=bridge_id,
                            campaign_id=id_camp,
                            contact_number=phone_number,
                        )
                        with self.state_store.lock(call_id):
                            vb_ctx = self.state_store.get(call_id)
                            if vb_ctx:
                                vb_ctx.distribution_answer_accepted = False
                                self.state_store.register_unsafe(call_id, vb_ctx)
                        self.distribution_service.finalize_waiting_after_oncall(
                            call_id, agent_id=agent_id_for_event
                        )
                    else:
                        confirmed = self.agent_status_service.try_confirm_distribution_oncall(
                            agent_id=agent_id_for_event,
                            call_id=call_id,
                            bridge_id=bridge_id,
                            campaign_id=id_camp,
                            contact_number=phone_number,
                        )
                        if confirmed:
                            with self.state_store.lock(call_id):
                                ok_ctx = self.state_store.get(call_id)
                                if ok_ctx:
                                    ok_ctx.distribution_answer_accepted = False
                                    self.state_store.register_unsafe(call_id, ok_ctx)
                            self.distribution_service.finalize_waiting_after_oncall(
                                call_id, agent_id=agent_id_for_event
                            )
                        else:
                            logger.warning(
                                "ProgressiveCampaignHandler.on_agent_stasis_start: confirmación "
                                "ONCALL rechazada para agente %s call_id=%s; liberando reserva",
                                agent_id_for_event,
                                call_id,
                            )
                            with self.state_store.lock(call_id):
                                fail_ctx = self.state_store.get(call_id)
                                if fail_ctx:
                                    fail_ctx.distribution_answer_accepted = False
                                    if fail_ctx.agent_connected_channel == channel_id:
                                        fail_ctx.agent_connected_channel = None
                                    self.state_store.register_unsafe(call_id, fail_ctx)
                            self.agent_status_service.release_distribution_reservation(
                                agent_id_for_event, call_id, restore_ready=True
                            )
                            try:
                                self.ari_client.hangup_channel(channel_id)
                            except Exception:
                                pass
                            self.distribution_service.redistribute_after_failed_consolidation(
                                call_id,
                                pstn_channel_id=pstn_for_redistribute,
                                on_queue_timeout_callback=self._on_queue_timeout_for_dialer,
                            )
                            return
                except Exception:
                    logger.exception(
                        "ProgressiveCampaignHandler.on_agent_stasis_start: error actualizando estado ONCALL "
                        "en Redis para agente %s call_id=%s",
                        agent_id_for_event,
                        call_id,
                    )
            try:
                self.call_service.stop_moh_on_bridge(bridge_id)
            except Exception:
                logger.exception("Error deteniendo MOH en bridge %s", bridge_id)
            if self.queue_event_manager and id_camp is not None:
                try:
                    self.queue_event_manager.on_answered(
                        callid=call_id,
                        uniqueid=queue_uniqueid,
                        campana_id=str(id_camp),
                        agente_id=agent_id_for_event,
                    )
                except Exception:
                    logger.exception("Error on_answered para %s", call_id)
        except Exception as e:
            logger.error("ProgressiveCampaignHandler.on_agent_stasis_start: %s", e, exc_info=True)

    def on_failure(self, event: BaseARIEvent) -> None:
        try:
            if not isinstance(event, ChannelDestroyedEvent):
                return
            channel_id = event.channel.id if event.channel else None
            if not channel_id:
                return
            ctx_agent = self.state_store.get_by_channel(channel_id)
            failure_handled = False
            if ctx_agent:
                failure_handled = self.distribution_service.handle_channel_failure(
                    ctx_agent.call_id, channel_id
                )
            elif self.distribution_service:
                failure_handled = self.distribution_service.handle_channel_failure_by_channel(
                    channel_id
                )
            if failure_handled:
                if ctx_agent and getattr(ctx_agent, "is_voicebot", False) and getattr(ctx_agent, "agent_id", None) is not None:
                    if self.agent_status_service:
                        try:
                            self.agent_status_service.release_voicebot_from_context(ctx_agent)
                        except Exception as e:
                            logger.warning(
                                "ProgressiveCampaignHandler.on_failure: error liberando voicebot campaña %s: %s",
                                getattr(ctx_agent, "id_camp", None),
                                e,
                            )
                    elif self.redis_client and getattr(ctx_agent, "id_camp", None):
                        try:
                            self.redis_client.decr(RedisKeys.voicebot_calls(str(ctx_agent.id_camp), ctx_agent.agent_id))
                        except Exception as e:
                            logger.warning(
                                "ProgressiveCampaignHandler.on_failure: error DECR VOICEBOT-CALLS para campaña %s: %s",
                                ctx_agent.id_camp,
                                e,
                            )
                logger.info(
                    "ProgressiveCampaignHandler.on_failure: leg agente %s destruido, desbloqueando",
                    channel_id,
                )
                return
            context = self.state_store.get_by_channel(channel_id)
            if not context:
                return
            # Si el canal destruido es el leg de agente/voicebot (ya contestó), liberar cupo voicebot
            is_agent_leg = is_agent_leg_channel(context, channel_id)
            if is_agent_leg and getattr(context, "is_voicebot", False) and getattr(context, "agent_id", None) is not None:
                if self.agent_status_service:
                    try:
                        self.agent_status_service.release_voicebot_from_context(context)
                    except Exception as e:
                        logger.warning(
                            "ProgressiveCampaignHandler.on_failure: error liberando voicebot (leg agente) campaña %s: %s",
                            getattr(context, "id_camp", None),
                            e,
                        )
                elif self.redis_client and getattr(context, "id_camp", None):
                    try:
                        self.redis_client.decr(RedisKeys.voicebot_calls(str(context.id_camp), context.agent_id))
                    except Exception as e:
                        logger.warning(
                            "ProgressiveCampaignHandler.on_failure: error DECR VOICEBOT-CALLS (leg agente) campaña %s: %s",
                            context.id_camp,
                            e,
                        )
                if (
                    channel_id == active_agent_channel(context)
                    and not getattr(context, "voicebot_transfer_waiting", False)
                    and not getattr(context, "is_voicebot_transfer", False)
                    and not getattr(context, "transfer_in_progress", False)
                ):
                    self._hangup_pstn_and_destroy_bridge_after_agent(
                        context, source="voicebot_channel_destroyed"
                    )
                    return

            # Agente humano: pierna conectada destruida sin transferencia → POSTCALL
            # y colgar PSTN/bridge (paridad con voicebot; HangupRequest puede no llegar).
            if (
                is_agent_leg
                and not getattr(context, "is_voicebot", False)
                and channel_id == active_agent_channel(context)
                and not getattr(context, "transfer_in_progress", False)
                and not getattr(context, "voicebot_transfer_waiting", False)
            ):
                if (
                    getattr(context, "agent_id", None) is not None
                    and self.agent_status_service
                ):
                    try:
                        self.agent_status_service.set_postcall_and_clear_fields(
                            context.agent_id,
                            call_id=context.call_id,
                            campaign_id=getattr(context, "id_camp", None),
                        )
                    except Exception as e:
                        logger.warning(
                            "ProgressiveCampaignHandler.on_failure: error set_postcall agente %s "
                            "call_id=%s: %s",
                            context.agent_id,
                            context.call_id,
                            e,
                        )
                self._hangup_pstn_and_destroy_bridge_after_agent(
                    context, source="human_agent_channel_destroyed"
                )
                return

            if not self._is_pstn_leg_channel(channel_id, context):
                return
            if getattr(context, "call_type", None) != CallType.DIALER_ID:
                return
            call_id = context.call_id
            logger.info(
                "ProgressiveCampaignHandler.on_failure: Cliente abandonó (call_id=%s, channel_id=%s)",
                call_id,
                channel_id,
            )
            self.finalize_progressive_pstn_end(context, channel_id, source="channel_destroyed")
        except Exception as e:
            logger.error("ProgressiveCampaignHandler.on_failure: %s", e, exc_info=True)

    def on_hangup_request(self, event: BaseARIEvent) -> None:
        try:
            channel = getattr(event, "channel", None)
            channel_id = channel.id if channel else None
            if not channel_id:
                return
            context = self.state_store.get_by_channel(channel_id)
            if not context:
                return
            type_val = (
                context.type.value
                if hasattr(context.type, "value")
                else context.type
            )
            if type_val != CallType.PROGRESSIVE.value:
                return
            is_agent_leg = is_agent_leg_channel(context, channel_id)
            if not is_agent_leg:
                return

            # Hangup sobre pierna de solo-intento (rechazo de ring, busy, cancel): la distribución
            # y ChannelDestroyed siguen el flujo; no es "el agente colgó una llamada ya contestada".
            if channel_id != active_agent_channel(context):
                logger.debug(
                    "ProgressiveCampaignHandler.on_hangup_request: canal %s no es la pierna consolidada "
                    "(active_agent=%s); omitiendo colgar PSTN/bridge",
                    channel_id,
                    active_agent_channel(context),
                )
                return

            if getattr(context, "transfer_in_progress", False):
                return
            if getattr(context, "voicebot_transfer_waiting", False):
                logger.info(
                    "ProgressiveCampaignHandler.on_hangup_request: voicebot_transfer_waiting para call_id=%s, "
                    "omitiendo limpieza PSTN/bridge (hangup leg voicebot esperado)",
                    context.call_id,
                )
                return
            pstn_channel = getattr(context, "pstn_channel", None)
            bridge_id = getattr(context, "bridge_id", None)
            if not pstn_channel or not bridge_id:
                return
            self._hangup_pstn_and_destroy_bridge_after_agent(
                context, source="on_hangup_request"
            )
        except Exception as e:
            logger.error("ProgressiveCampaignHandler.on_hangup_request: %s", e, exc_info=True)

    def _hangup_pstn_and_destroy_bridge_after_agent(
        self, context: Any, *, source: str = "on_hangup_request"
    ) -> None:
        pstn_channel = getattr(context, "pstn_channel", None) or ""
        bridge_id = getattr(context, "bridge_id", None) or ""
        if not pstn_channel or not bridge_id:
            return
        logger.info(
            "ProgressiveCampaignHandler (%s): pierna agente/voicebot finalizó (call_id=%s)",
            source,
            context.call_id,
        )
        try:
            with self.state_store.lock(context.call_id):
                fresh = self.state_store.get(context.call_id)
                if fresh:
                    if getattr(fresh, "voicebot_transfer_waiting", False) or getattr(
                        fresh, "transfer_in_progress", False
                    ):
                        return
                    fresh.inbound_agent_hung_up_first = True
                    self.state_store.register_unsafe(context.call_id, fresh)
        except Exception:
            pass
        if bridge_id.strip():
            self._stop_active_recording(context, bridge_id)
        if pstn_channel.strip():
            try:
                self.ari_client.hangup_channel(pstn_channel)
            except Exception:
                logger.exception("Error colgando PSTN %s", pstn_channel)
        if bridge_id.strip():
            try:
                self.ari_client.destroy_bridge(bridge_id)
            except Exception:
                logger.exception("Error destruyendo bridge %s", bridge_id)

    def on_pstn_stasis_end(self, channel_id: str) -> None:
        try:
            if not channel_id:
                return
            context = self.state_store.get_by_channel(channel_id)
            if not context:
                return
            if not self._is_pstn_leg_channel(channel_id, context):
                return
            # Comparar con `is True` evita que mocks truthy activen el skip.
            if getattr(context, "handoff_to_dialplan", False) is True:
                logger.info(
                    "ProgressiveCampaignHandler.on_pstn_stasis_end: handoff FAILOVER→dialplan "
                    "(call_id=%s, channel_id=%s); no finalize",
                    context.call_id,
                    channel_id,
                )
                return
            self.finalize_progressive_pstn_end(context, channel_id, source="stasis_end")
        except Exception as e:
            logger.error("ProgressiveCampaignHandler.on_pstn_stasis_end: %s", e, exc_info=True)
