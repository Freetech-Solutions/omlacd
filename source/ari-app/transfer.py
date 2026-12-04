import logging
import re
import time
import threading
from datetime import datetime
from typing import Any, Callable, Dict, List, Optional

from ari_manager import ARI
from state import (
    CallRegistry,
    CallContext,
    ConsultationData,
    CONSULT_SETTLE_CANCELLING,
    CONSULT_SETTLE_COMPLETING,
    TRANSFER_PHASE_ANSWERED,
    TRANSFER_PHASE_NONE,
    TRANSFER_PHASE_REQUESTED,
)
from config import settings
from services.agent_status_service import AgentStatusService
from constants import CallType
from state_helpers import (
    active_agent_channel,
    finalize_current_agent_segment,
    is_channel_in_context,
    pending_blind_transfer_abort_legs,
    pending_consult_abort_bridges,
    pending_consult_abort_legs,
    resolve_consult_initiator_channel,
)
from utils import build_oml_sip_headers
from services.blacklist import is_phone_blacklisted
from services.queue_welcome import (
    RESUME_REDISTRIBUTE,
    claim_welcome_resume,
    clear_welcome_flags,
    start_welcome_or_continue,
)

# Estados de reporting para blind transfer (ver blind_to_endpoint / on_transfer_leg_start)
_BLIND_TF_REQUESTED = "requested"
_BLIND_TF_FINALIZED = "finalized"

# Hardening de destinos en transferencias / 3-way:
# - Destinos externos (blind_to_endpoint / consult_start sin target_agent_id): solo número telefónico puro.
# - Participantes 3-way sobre WEBRTC_TRUNK: identificador/extensión limpio (sin @, /, ;, &, espacios).
_SAFE_EXTERNAL_TARGET_RE = re.compile(r"^\+?[0-9*#]{2,32}$")
_SAFE_WEBRTC_SIP_NUMBER_RE = re.compile(r"^[A-Za-z0-9._+*#-]{1,64}$")


class TransferManager:
    """
    Gestor de transferencias refactorizado para arquitectura distribuida.
    Usa Redis (CallRegistry) como fuente de verdad y bloqueos distribuidos.
    
    Garantías de Concurrencia:
    - Thread-safe: Utiliza locks distribuidos de Redis a través de `state_store.lock()`
      para proteger operaciones críticas sobre el estado de las llamadas
    - Los métodos que modifican el estado de transferencia (ej: `blind_to_endpoint()`)
      deben adquirir el lock distribuido antes de leer/modificar el contexto
    - Las operaciones ARI (originate, hangup) se realizan fuera del lock para evitar
      bloqueos prolongados, pero se verifica el estado nuevamente antes de operaciones
      críticas irreversibles
    - IMPORTANTE: Los métodos públicos que modifican estado deben usar locks distribuidos
      para garantizar atomicidad en entornos multi-instancia
    
    VENTANAS DE TIEMPO CRÍTICAS IDENTIFICADAS:
    
    Este documento identifica todas las ventanas de tiempo críticas (race conditions potenciales)
    en los métodos de transferencia. Cada método documenta sus ventanas específicas en su docstring.
    
    Resumen de ventanas críticas por método:
    
    1. blind_to_endpoint():
       - Entre liberar lock inicial y verificar antes de originate (MEDIO)
       - Entre verificar estado y ejecutar originate (BAJO)
       - Entre originate exitoso y reporte (BAJO)
       - Entre excepción y rollback completo del estado (BAJO)
    
    2. blind_to_campaign():
       - Entre liberar lock y ejecutar operaciones ARI (MEDIO)
       - Entre operaciones ARI y reporte (BAJO)
    
    3. consult_start():
       - Entre crear bridge y actualizar contexto (MEDIO)
       - Entre mover agente y verificar antes de originate (MEDIO)
       - Entre originate y guardar canal en contexto (MEDIO)
    
    4. consult_complete():
       - Entre leer estado y ejecutar operaciones ARI (MEDIO)
       - Entre completar operaciones ARI y actualizar estado final (MEDIO)
    
    5. consult_cancel():
       - Entre leer estado y ejecutar operaciones ARI de rollback (MEDIO)
       - Entre completar operaciones ARI y limpiar estado (MEDIO)
    
    6. on_transfer_leg_start():
       - Búsqueda de contexto sin lock (MEDIO)
       - Entre actualizar estado y agregar canal al bridge (MEDIO)
       - Entre agregar canal y marcar transferencia completada (BAJO)
       - Entre fallo de operación ARI y rollback del estado (BAJO)
       - Entre completar transferencia y actualizar estado del agente (BAJO)
       - Entre completar transferencia y colgar agente anterior (BAJO)
    
    7. on_consult_leg_start():
       - Entre leer consult_bridge_id y agregar canal al bridge (MEDIO)
    
    Estrategias de mitigación comunes:
    - Verificación de estado dentro del lock antes de operaciones críticas
    - Copia de valores necesarios dentro del lock antes de liberarlo
    - Mantenimiento de flags de estado (transfer_in_progress) hasta completar operaciones físicas
    - Rollback de operaciones en caso de error o cancelación concurrente
    - Verificación post-operación para detectar cambios de estado concurrentes
    """

    def __init__(
        self,
        state_store: CallRegistry,
        ari_client: ARI,
        reporter,
        agent_status_service: Optional[AgentStatusService] = None,
        distribution_service: Any = None,
        get_campaign_config: Optional[Callable[[str], Dict[str, Any]]] = None,
        queue_event_manager: Any = None,
        inbound_handler: Any = None,
        recording_service: Any = None,
        redis_client: Any = None,
    ):
        self.state_store = state_store
        self.ari = ari_client
        self.reporter = reporter
        self.agent_status_service = agent_status_service
        self.distribution_service = distribution_service
        self.get_campaign_config = get_campaign_config
        self.queue_event_manager = queue_event_manager
        self.inbound_handler = inbound_handler
        self.recording_service = recording_service
        self.redis_client = redis_client
        # Logger estandarizado por módulo
        self.logger = logging.getLogger(__name__)
        self.asterisk_app = settings.ARI_APP
        # Node ID para reportes
        self.node_id = settings.NODE_ID
        self._welcome_deferred: Dict[str, Dict[str, Any]] = {}
        self._welcome_deferred_lock = threading.Lock()
        self._transfer_deadline_timers: Dict[str, threading.Timer] = {}
        self._transfer_deadline_lock = threading.Lock()
        if distribution_service is not None and hasattr(
            distribution_service, "set_overflow_to_campaign"
        ):
            distribution_service.set_overflow_to_campaign(self.overflow_to_campaign)

    def _transfer_deadline_margin_sec(self) -> int:
        return int(getattr(settings, "AGENT_RESERVATION_MARGIN_SEC", 10))

    def _transfer_window_delay_sec(self, base_timeout: int) -> float:
        return float(max(1, int(base_timeout) + self._transfer_deadline_margin_sec()))

    def _arm_transfer_window_fields(self, ctx: CallContext, *, delay_sec: float) -> None:
        """Marca ventana abierta (bajo lock). El Timer se agenda fuera del lock."""
        ctx.transfer_in_progress = True
        ctx.transfer_deadline_ts = time.time() + float(delay_sec)

    def _disarm_transfer_window_fields(self, ctx: CallContext) -> None:
        ctx.transfer_in_progress = False
        ctx.transfer_phase = TRANSFER_PHASE_NONE
        ctx.transfer_deadline_ts = None

    def _cancel_transfer_deadline_timer(self, call_id: Optional[str]) -> None:
        if not call_id:
            return
        with self._transfer_deadline_lock:
            timer = self._transfer_deadline_timers.pop(call_id, None)
        if timer is not None:
            try:
                timer.cancel()
            except Exception:
                pass

    def _schedule_transfer_deadline_timer(self, call_id: str, delay_sec: float) -> None:
        if not call_id:
            return
        self._cancel_transfer_deadline_timer(call_id)
        timer = threading.Timer(
            float(delay_sec),
            self._on_transfer_deadline_fired,
            args=(call_id,),
        )
        timer.daemon = True
        with self._transfer_deadline_lock:
            self._transfer_deadline_timers[call_id] = timer
        timer.start()

    def _on_transfer_deadline_fired(self, call_id: str) -> None:
        with self._transfer_deadline_lock:
            self._transfer_deadline_timers.pop(call_id, None)
        try:
            aborted = self.abort_transfer_window(
                call_id, reason="deadline_expired"
            )
            if aborted:
                self.logger.warning(
                    "Transfer window deadline expired; aborted call_id=%s",
                    call_id,
                )
        except Exception:
            self.logger.exception(
                "Error aborting transfer window on deadline call_id=%s",
                call_id,
            )

    def maybe_abort_expired_transfer(self, call_id: Optional[str]) -> bool:
        """Lazy reclaim: si transfer_deadline_ts venció, aborta la ventana."""
        if not call_id:
            return False
        with self.state_store.lock(call_id):
            ctx = self.state_store.get(call_id)
            if not ctx or not getattr(ctx, "transfer_in_progress", False):
                return False
            deadline = getattr(ctx, "transfer_deadline_ts", None)
            if deadline is None:
                return False
            try:
                if time.time() < float(deadline):
                    return False
            except (TypeError, ValueError):
                return False
        return self.abort_transfer_window(call_id, reason="deadline_lazy_reclaim")

    def abort_transfer_window(
        self,
        call_id: str,
        *,
        reason: str = "",
        hangup_channels: Optional[List[str]] = None,
        stop_moh: bool = True,
        clear_consultation: bool = True,
    ) -> bool:
        """
        Idempotente: limpia transfer_in_progress stuck y cuelga piernas pendientes.

        Usado en verify-fail, early TransferLegStart, consult fail y deadline.
        """
        if not call_id:
            return False

        channels: List[str] = []
        consult_bridges: List[str] = []
        bridge_id: Optional[str] = None
        did_abort = False

        with self.state_store.lock(call_id):
            ctx = self.state_store.get(call_id)
            if not ctx or not getattr(ctx, "transfer_in_progress", False):
                self._cancel_transfer_deadline_timer(call_id)
                return False

            did_abort = True
            bridge_id = getattr(ctx, "bridge_id", None)

            seen = set()
            for ch in list(hangup_channels or []):
                if isinstance(ch, str) and ch.strip() and ch not in seen:
                    seen.add(ch)
                    channels.append(ch.strip())
            for ch in pending_blind_transfer_abort_legs(ctx):
                if ch not in seen:
                    seen.add(ch)
                    channels.append(ch)
            for ch in pending_consult_abort_legs(ctx):
                if ch not in seen:
                    seen.add(ch)
                    channels.append(ch)
            attempt = getattr(ctx, "agent_attempt_channel", None)
            if isinstance(attempt, str) and attempt.strip() and attempt not in seen:
                seen.add(attempt)
                channels.append(attempt.strip())

            if clear_consultation:
                for br in pending_consult_abort_bridges(ctx):
                    consult_bridges.append(br)
                if getattr(ctx, "consultation", None) is not None:
                    ctx.consultation = None

            ctx.agent_attempt_channel = None
            if (
                getattr(ctx, "blind_transfer_report_state", None) == _BLIND_TF_REQUESTED
                or getattr(ctx, "blind_transfer_leg_id", None)
            ):
                self._reset_blind_transfer_tracking_fields(ctx)
            self._disarm_transfer_window_fields(ctx)
            self.state_store.register_unsafe(call_id, ctx)
            self.logger.info(
                "abort_transfer_window: call_id=%s reason=%s hangup=%s",
                call_id,
                reason or "(none)",
                channels,
            )

        self._cancel_transfer_deadline_timer(call_id)

        if stop_moh and bridge_id:
            try:
                self.ari.delete(f"bridges/{bridge_id}/moh")
            except Exception:
                self.logger.debug(
                    "abort_transfer_window: MOH stop failed bridge=%s",
                    bridge_id,
                    exc_info=True,
                )

        for ch in channels:
            try:
                self.ari.hangup_channel(ch)
            except Exception:
                self.logger.debug(
                    "abort_transfer_window: hangup failed channel=%s",
                    ch,
                    exc_info=True,
                )

        for br in consult_bridges:
            try:
                self.ari.destroy_bridge(br)
            except Exception:
                self.logger.debug(
                    "abort_transfer_window: destroy consult bridge failed %s",
                    br,
                    exc_info=True,
                )

        return did_abort

    @staticmethod
    def _try_claim_consult_settle(ctx: CallContext, op: str) -> bool:
        """
        Claim atómico de asentamiento consultiva (bajo lock del caller).
        Exige consultation.active y settle_op vacío (solo str real cuenta como claim).
        """
        cons = getattr(ctx, "consultation", None)
        if cons is None or getattr(cons, "active", False) is not True:
            return False
        current = getattr(cons, "settle_op", None)
        if isinstance(current, str) and current:
            return False
        cons.settle_op = op
        return True

    @staticmethod
    def _consult_settle_allows(ctx: CallContext, op: str) -> bool:
        """True si la consulta sigue activa y el claim coincide con op."""
        if ctx is None:
            return False
        cons = getattr(ctx, "consultation", None)
        if cons is None or getattr(cons, "active", False) is not True:
            return False
        return getattr(cons, "settle_op", None) == op

    def _release_consult_settle_claim(self, unique_id: str, expected_op: str) -> None:
        """Libera settle_op si aún coincide (rollback pre-consolidación)."""
        with self.state_store.lock(unique_id):
            ctx = self.state_store.get(unique_id)
            if not ctx or not ctx.consultation:
                return
            if getattr(ctx.consultation, "settle_op", None) == expected_op:
                ctx.consultation.settle_op = None
                self.state_store.register_unsafe(unique_id, ctx)

    def _stop_active_recording(
        self,
        call_id: Optional[str],
        bridge_id: str,
        recording_id: Optional[str] = None,
    ) -> None:
        """
        Detiene la grabación live del bridge principal antes de destroy_bridge.

        TransferTargetHangup (y otros cleanups) destruían el bridge sin stop;
        Asterisk a veces deja el WAV en spool sin RecordingFinished → sin upload.
        """
        if not bridge_id or not bridge_id.strip():
            return
        rid = recording_id
        if not rid and self.recording_service:
            try:
                rid = self.recording_service.get_active_recording(bridge_id)
            except Exception:
                self.logger.debug(
                    "TransferManager._stop_active_recording: get_active_recording "
                    "falló bridge=%s",
                    bridge_id,
                    exc_info=True,
                )
        if not rid:
            # Convention: POST .../record usa name=call_id
            rid = call_id
        if not rid:
            return
        try:
            result = self.ari.stop_recording(str(rid))
            if result:
                self.logger.info(
                    "TransferManager: grabación %s detenida antes de destruir "
                    "bridge %s (call_id=%s)",
                    rid,
                    bridge_id,
                    call_id,
                )
            else:
                self.logger.debug(
                    "TransferManager: stop_recording retornó False para %s "
                    "(puede que ya haya terminado) bridge=%s",
                    rid,
                    bridge_id,
                )
        except Exception as e:
            self.logger.warning(
                "TransferManager: error deteniendo grabación %s bridge=%s: %s",
                rid,
                bridge_id,
                e,
                exc_info=True,
            )

    # ----------------- Helpers -----------------
    def _get_context(self, call_id: str) -> Optional[CallContext]:
        """Helper seguro para obtener contexto."""
        if not call_id:
            return None
        return self.state_store.get(call_id)

    def _consult_leg_channel_is_up(self, consult_leg_ch: str) -> bool:
        """True si ARI reporta el canal de la pierna consultada en estado Up (fallback si falta consult_leg_answered_ts)."""
        try:
            details = self.ari.get_channel_details(consult_leg_ch)
            return bool(details and details.get("state") == "Up")
        except Exception:
            self.logger.debug(
                "ConsultComplete: get_channel_details falló para consult_leg_ch=%s",
                consult_leg_ch,
                exc_info=True,
            )
            return False

    def _verify_state_integrity(
        self,
        ctx: Optional[CallContext],
        expected_bridge_id: Optional[str] = None,
        expected_transfer_in_progress: Optional[bool] = None,
    ) -> bool:
        """
        Verifica la integridad del estado tras operaciones de I/O (ARI) para detectar
        condiciones de carrera (ej. cliente colgó mientras se ejecutaba originate).

        Debe invocarse dentro del lock, justo después de re-adquirirlo tras I/O.

        Returns:
            True si el estado es válido para continuar; False si hay que abortar.
        """
        if ctx is None:
            return False
        if getattr(ctx, "call_ended", False):
            return False
        if expected_bridge_id is not None:
            if not ctx.bridge_id or ctx.bridge_id != expected_bridge_id:
                return False
        if expected_transfer_in_progress is not None:
            if ctx.transfer_in_progress != expected_transfer_in_progress:
                return False
        return True

    def _safe_int(self, val):
        try:
            return int(val)
        except (ValueError, TypeError):
            return 0

    def _build_transfer_headers(
        self, 
        ctx: Optional[CallContext] = None, 
        target_agent_id=None,
        call_id: Optional[str] = None,
        id_customer: Optional[int] = None,
        id_camp: Optional[int] = None,
        phone_number: Optional[str] = None,
        call_type: Optional[int] = None,
        uniqueid_pstn: Optional[str] = None
    ) -> Dict[str, str]:
        """
        Reconstruye headers SIP desde el modelo Pydantic CallContext o valores individuales.
        
        Args:
            ctx: Contexto de llamada (opcional, se usa si se proporciona)
            target_agent_id: ID del agente destino
            call_id: ID de la llamada (se usa si ctx no se proporciona)
            id_customer: ID del cliente (se usa si ctx no se proporciona)
            id_camp: ID de la campaña (se usa si ctx no se proporciona)
            phone_number: Número de teléfono (se usa si ctx no se proporciona)
            call_type: Tipo de llamada (se usa si ctx no se proporciona)
            uniqueid_pstn: UniqueID PSTN (se usa si ctx no se proporciona)
        """
        # Si se proporciona ctx, extraer valores de ahí; si no, usar valores individuales
        if ctx:
            _call_id = ctx.call_id
            _id_customer = ctx.id_customer
            _id_camp = ctx.id_camp
            _phone_number = ctx.phone_number
            _call_type = ctx.call_type
            _uniqueid_pstn = ctx.uniqueid_pstn
        else:
            _call_id = call_id or ""
            _id_customer = id_customer
            _id_camp = id_camp
            _phone_number = phone_number
            _call_type = call_type
            _uniqueid_pstn = uniqueid_pstn
        
        # Nombre de campaña para popup softphone (header X-OML-CampName)
        camp_name = ""
        if _id_camp and self.get_campaign_config:
            try:
                camp_cfg = self.get_campaign_config(str(_id_camp)) or {}
                camp_name = str(camp_cfg.get("showcampname") or "").strip()
            except Exception:
                camp_name = ""

        # Reutilizar helper centralizado para construir headers y variables legacy.
        # Para transferencias usamos:
        # - origin="transfer"
        # - include_legacy_vars=True (mantiene compatibilidad OMLUNIQUEID, etc.)
        # - include_branch_id=True para X-OML-BranchID y X-OML-ExternalTelNumber
        headers = build_oml_sip_headers(
            call_id=_call_id,
            customer_id=_id_customer,
            camp_id=_id_camp,
            phone_number=_phone_number,
            call_type=_call_type,
            agent_id=target_agent_id,
            origin="transfer",
            asterisk_id=_uniqueid_pstn,
            include_legacy_vars=True,
            include_branch_id=True,
            camp_name=camp_name or None,
        )

        return headers

    def _start_moh(self, bridge_id: Optional[str]) -> None:
        if not bridge_id: return
        try:
            self.ari.post(f"bridges/{bridge_id}/moh")
        except Exception:
            pass

    def _originate_transfer_leg(
        self,
        endpoint: str,
        bridge_id: str,
        cust_ch: str,
        ctx: Optional[CallContext] = None,
        target_agent_id: Optional[int] = None,
        call_id: Optional[str] = None,
        id_customer: Optional[int] = None,
        id_camp: Optional[int] = None,
        phone_number: Optional[str] = None,
        call_type: Optional[int] = None,
        uniqueid_pstn: Optional[str] = None,
    ) -> str:
        """
        Origina la nueva pierna de transferencia.
        
        Args:
            endpoint: Endpoint destino de la transferencia
            bridge_id: ID del bridge donde se agregará la nueva pierna
            cust_ch: Normalmente es call_id (preferido) para búsqueda estable,
                    pero puede ser channel_id para compatibilidad con código legacy.
                    El valor se pasa como 'customer_id' en appArgs para que
                    on_transfer_leg_start() pueda recuperar el contexto.
            ctx: Contexto de llamada (opcional, se usa si se proporciona)
            target_agent_id: ID del agente destino
            call_id: ID de la llamada (se usa si ctx no se proporciona)
            id_customer: ID del cliente (se usa si ctx no se proporciona)
            id_camp: ID de la campaña (se usa si ctx no se proporciona)
            phone_number: Número de teléfono (se usa si ctx no se proporciona)
            call_type: Tipo de llamada (se usa si ctx no se proporciona)
            uniqueid_pstn: UniqueID PSTN (se usa si ctx no se proporciona)
        """
        # Si se proporciona ctx, extraer valores de ahí; si no, usar valores individuales
        if ctx:
            _call_id = ctx.call_id
            _id_customer = ctx.id_customer
            _id_camp = ctx.id_camp
            _phone_number = ctx.phone_number
            _call_type = ctx.call_type
            _uniqueid_pstn = ctx.uniqueid_pstn
        else:
            _call_id = call_id or ""
            _id_customer = id_customer
            _id_camp = id_camp
            _phone_number = phone_number
            _call_type = call_type
            _uniqueid_pstn = uniqueid_pstn
        
        # Args clave: 'transfer_target:true' avisa al Router que es una pierna especial
        # customer_id: Se pasa como call_id (preferido) o channel_id (fallback).
        #              on_transfer_leg_start() buscará primero por call_id y luego por canal.
        app_args = f"bridge_id:{bridge_id},is_agent:false,transfer_target:true,customer_id:{cust_ch}"

        variables = self._build_transfer_headers(
            ctx=ctx,
            target_agent_id=target_agent_id,
            call_id=_call_id,
            id_customer=_id_customer,
            id_camp=_id_camp,
            phone_number=_phone_number,
            call_type=_call_type,
            uniqueid_pstn=_uniqueid_pstn
        )
        variables["PJSIP_HEADER(add,X-Transfer-From)"] = str(_uniqueid_pstn or _call_id)

        caller_id_str = f"Transfer: {_phone_number}" if _phone_number else "Transfer"

        self.logger.info(f"📞 Originando transferencia a {endpoint} para {_call_id}")

        result = self.ari.originate_channel_op(
            endpoint=endpoint,
            app=self.asterisk_app,
            appArgs=app_args,
            callerId=caller_id_str,
            timeout=settings.TRANSFER_TIMEOUT,
            variables=variables,
        )

        if not result.get("ok"):
            error_msg = result.get("error") or f"Originate devolvió respuesta inválida para {endpoint}"
            self.logger.error(f"❌ {error_msg}")
            raise Exception(error_msg)

        data = result.get("data") or {}
        return data.get("id")

    def _log_transfer_result(
        self, 
        ctx: Optional[CallContext] = None, 
        initiator: str = "", 
        transfer_type: str = "", 
        endpoint: str = "", 
        result: str = "", 
        duration_ms: int = 0, 
        leg_unique_id: str = None, 
        sip_reason: str = None, 
        target_agent_id: int = None, 
        target_camp_id: int = None,
        call_id: Optional[str] = None,
        id_customer: Optional[int] = None,
        id_camp: Optional[int] = None,
        call_type: Optional[int] = None,
        agent_id: Optional[int] = None,
        destination_type: str = "",
        talk_time: Optional[float] = None,
    ):
        """
        Wrapper para reportar transferencias.
        
        Args:
            ctx: Contexto de llamada (opcional, se usa si se proporciona)
            initiator: Iniciador de la transferencia
            transfer_type: Mecánica de transferencia (ej. BLIND, ATTENDED) para Gearman/BD
            destination_type: Tipo de destino (ej. AGENT, EXTERNAL, CAMPAIGN)
            endpoint: Se persiste como numero_extra; usar solo para destinos EXTERNAL (SIP/externo).
                Con target_agent_id o target_camp_id, dejar vacío y resolver por FK.
            result: Resultado de la transferencia
            duration_ms: Duración en milisegundos
            leg_unique_id: ID único de la pierna
            sip_reason: Razón SIP si hay error
            target_agent_id: ID del agente destino
            target_camp_id: ID de la campaña destino
            call_id: ID de la llamada (se usa si ctx no se proporciona)
            id_customer: ID del cliente (se usa si ctx no se proporciona)
            id_camp: ID de la campaña (se usa si ctx no se proporciona)
            call_type: Tipo de llamada (se usa si ctx no se proporciona)
            agent_id: ID del agente origen (se usa si ctx no se proporciona)
        """
        # Si se proporciona ctx, extraer valores de ahí; si no, usar valores individuales
        if ctx:
            _call_id = ctx.call_id
            _id_customer = ctx.id_customer
            _id_camp = ctx.id_camp
            _call_type = ctx.call_type
            _agent_id = ctx.agent_id
        else:
            _call_id = call_id or ""
            _id_customer = id_customer
            _id_camp = id_camp
            _call_type = call_type
            _agent_id = agent_id
        
        self.reporter.log_transfer(
            call_id=_call_id, # Usar el ID de negocio principal
            contacto_id=_id_customer,
            campana_id_origen=_id_camp,
            tipo_llamada=_call_type,
            agente_origen_id=_agent_id or 0,
            initiated_by=initiator,
            transfer_type=transfer_type,
            destination_type=destination_type or None,
            numero_extra=endpoint,
            target_agent_id=target_agent_id,
            target_campaign_id=target_camp_id,
            leg_unique_id=leg_unique_id,
            resultado=result,
            duration_ms=duration_ms,
            sip_reason=sip_reason,
            talk_time=talk_time,
            node_id=self.node_id
        )

    def _reset_blind_transfer_tracking_fields(self, ctx: CallContext) -> None:
        ctx.blind_transfer_leg_id = None
        ctx.blind_transfer_report_state = _BLIND_TF_FINALIZED
        ctx.blind_transfer_pending_up_report = False
        ctx.blind_transfer_numero_extra = None
        ctx.blind_transfer_agente_origen_id = None
        ctx.blind_transfer_initiated_by = None

    def _emit_blind_transfer_ok_locked(self, ctx: CallContext, channel_id: str, duration_ms: int = 0) -> None:
        """Emite TRANSFER OK final y limpia campos de seguimiento. Requiere lock sobre call_id."""
        origin_id = (
            ctx.blind_transfer_agente_origen_id
            if ctx.blind_transfer_agente_origen_id is not None
            else ctx.agent_id
        )
        dest_type = "AGENT" if ctx.target_agent_id else "EXTERNAL"
        extra = (ctx.blind_transfer_numero_extra or "") if dest_type == "EXTERNAL" else ""
        initiated_by = ctx.blind_transfer_initiated_by or (
            "VOICEBOT" if ctx.is_voicebot else "AGENTE"
        )
        self._log_transfer_result(
            ctx=None,
            initiator=initiated_by,
            transfer_type="BLIND",
            destination_type=dest_type,
            endpoint=extra,
            result="OK",
            duration_ms=duration_ms,
            leg_unique_id=channel_id,
            target_agent_id=ctx.target_agent_id,
            call_id=ctx.call_id,
            id_customer=ctx.id_customer,
            id_camp=ctx.id_camp,
            call_type=ctx.call_type,
            agent_id=origin_id,
        )
        self._reset_blind_transfer_tracking_fields(ctx)

    def try_finalize_blind_transfer_on_destination_up(self, call_id: str, channel_id: str) -> None:
        """
        Completa el reporte OK cuando el destino pasa a Up tras un bridge exitoso
        pero el canal aún no estaba Up en on_transfer_leg_start.
        """
        if not channel_id or not call_id:
            return
        with self.state_store.lock(call_id):
            ctx = self.state_store.get(call_id)
            if not ctx or getattr(ctx, "blind_transfer_report_state", None) != _BLIND_TF_REQUESTED:
                return
            if not ctx.blind_transfer_pending_up_report:
                return
            if ctx.blind_transfer_leg_id and ctx.blind_transfer_leg_id != channel_id:
                return
            if getattr(ctx, "transfer_phase", TRANSFER_PHASE_NONE) == TRANSFER_PHASE_REQUESTED:
                ctx.transfer_phase = TRANSFER_PHASE_ANSWERED
            self._emit_blind_transfer_ok_locked(ctx, channel_id, duration_ms=0)
            self.state_store.register_unsafe(call_id, ctx)

    def _on_blind_transfer_leg_destroyed_locked(
        self,
        ctx: CallContext,
        call_id: str,
        channel_id: str,
        sip_reason: str,
    ) -> bool:
        """
        Pierna de blind transfer destruida sin OK final. Requiere lock distribuido del call_id.

        Returns:
            True si se emitió FAILED y se actualizó el contexto para esta pierna.
        """
        if not ctx or getattr(ctx, "blind_transfer_report_state", None) != _BLIND_TF_REQUESTED:
            return False
        if ctx.blind_transfer_leg_id != channel_id:
            return False
        origin_id = (
            ctx.blind_transfer_agente_origen_id
            if ctx.blind_transfer_agente_origen_id is not None
            else (ctx.agent_id or 0)
        )
        initiated_by = ctx.blind_transfer_initiated_by or (
            "VOICEBOT" if ctx.is_voicebot else "AGENTE"
        )
        dest_type = "AGENT" if ctx.target_agent_id else "EXTERNAL"
        extra = (ctx.blind_transfer_numero_extra or "") if dest_type == "EXTERNAL" else ""
        self._log_transfer_result(
            ctx=None,
            initiator=initiated_by,
            transfer_type="BLIND",
            destination_type=dest_type,
            endpoint=extra,
            result="FAILED",
            duration_ms=0,
            leg_unique_id=channel_id,
            sip_reason=sip_reason,
            target_agent_id=ctx.target_agent_id,
            call_id=ctx.call_id,
            id_customer=ctx.id_customer,
            id_camp=ctx.id_camp,
            call_type=ctx.call_type,
            agent_id=origin_id,
        )
        # blind_to_endpoint ya colgó al agente origen antes de originar: no dejar IDs de pierna muerta.
        saved_connected = getattr(ctx, "agent_connected_channel", None)
        call_type = getattr(getattr(ctx, "type", None), "value", getattr(ctx, "type", None))
        is_inbound_or_progressive = call_type in (
            CallType.INBOUND.value,
            CallType.PROGRESSIVE.value,
            CallType.DIALER.value,
        )
        prior_answered_inbound_agent_blind = bool(
            is_inbound_or_progressive
            and ctx.target_agent_id is not None
            and saved_connected
            and getattr(ctx, "agent_answered_ts", None)
        )
        if prior_answered_inbound_agent_blind:
            try:
                finalize_current_agent_segment(ctx)
            except Exception:
                self.logger.warning(
                    "_on_blind_transfer_leg_destroyed_locked: error cerrando segmento previo "
                    "de llamada inbound %s tras blind fallida",
                    call_id,
                    exc_info=True,
                )
            # El tramo previo ya quedó persistido en agent_segments; evitar un segundo
            # cierre artificial cuando luego llegue el StasisEnd del PSTN.
            ctx.agent_answered_ts = None
            ctx.inbound_agent_hung_up_first = True
        ctx.agent_attempt_channel = None
        ctx.agent_connected_channel = None
        uid_agent = getattr(ctx, "uniqueid_agent", None)
        if uid_agent and uid_agent == saved_connected:
            ctx.uniqueid_agent = None
        self._disarm_transfer_window_fields(ctx)
        self._reset_blind_transfer_tracking_fields(ctx)
        self.state_store.register_unsafe(call_id, ctx)
        self._cancel_transfer_deadline_timer(call_id)
        return True

    def on_blind_transfer_leg_destroyed(
        self,
        call_id: str,
        channel_id: str,
        cause: Optional[int] = None,
        cause_txt: Optional[str] = None,
    ) -> bool:
        """
        Pierna de blind transfer destruida sin haber llegado a OK final (timeout, colgado, etc.).
        Returns:
            True si se emitió FAILED y se actualizó el contexto para esta pierna.
        """
        parts = []
        if cause_txt:
            parts.append(str(cause_txt))
        if cause is not None:
            parts.append(str(cause))
        sip_reason = "; ".join(parts) if parts else "transfer_leg_destroyed"
        with self.state_store.lock(call_id):
            ctx = self.state_store.get(call_id)
            return self._on_blind_transfer_leg_destroyed_locked(
                ctx, call_id, channel_id, sip_reason
            )

    def recover_after_blind_transfer_leg_failed(self, call_id: str) -> None:
        """
        Tras consolidar FAILED en Redis (_on_blind_transfer_leg_destroyed_locked): detiene MOH
        en el bridge (simétrico de blind_to_endpoint) y libera presencia del agente origen.
        Para INBOUND atendida por agente con blind_to_agent fallida, además corta el PSTN
        para que el caller no quede huérfano en el bridge. I/O ARI fuera del lock distribuido;
        solo lectura breve de datos bajo lock.
        """
        if not call_id:
            return
        bridge_id: Optional[str] = None
        agent_id: Optional[int] = None
        is_voicebot = False
        pstn_channel: Optional[str] = None
        should_hangup_inbound_pstn = False
        with self.state_store.lock(call_id):
            ctx = self.state_store.get(call_id)
            if not ctx:
                return
            bridge_id = ctx.bridge_id
            agent_id = self._safe_int(getattr(ctx, "agent_id", None)) or None
            if agent_id == 0:
                agent_id = None
            is_voicebot = bool(getattr(ctx, "is_voicebot", False))
            pstn_channel = getattr(ctx, "pstn_channel", None) or getattr(ctx, "uniqueid_pstn", None)
            call_type = getattr(getattr(ctx, "type", None), "value", getattr(ctx, "type", None))
            is_inbound_or_progressive = call_type in (
                CallType.INBOUND.value,
                CallType.PROGRESSIVE.value,
                CallType.DIALER.value,
            )
            should_hangup_inbound_pstn = bool(
                is_inbound_or_progressive
                and getattr(ctx, "target_agent_id", None) is not None
                and getattr(ctx, "inbound_agent_hung_up_first", False)
            )

        if bridge_id:
            try:
                self.ari.delete(f"bridges/{bridge_id}/moh")
            except Exception:
                self.logger.warning(
                    "recover_after_blind_transfer_leg_failed: error deteniendo MOH bridge=%s call_id=%s",
                    bridge_id,
                    call_id,
                    exc_info=True,
                )

        if should_hangup_inbound_pstn and self.distribution_service:
            try:
                self.distribution_service.stop_distribution(
                    call_id,
                    cancel_timer=True,
                    hangup_agent_channel=False,
                )
            except Exception:
                self.logger.warning(
                    "recover_after_blind_transfer_leg_failed: error deteniendo distribucion "
                    "para inbound %s",
                    call_id,
                    exc_info=True,
                )

        if should_hangup_inbound_pstn and pstn_channel:
            try:
                self.ari.hangup_channel(pstn_channel)
            except Exception:
                self.logger.warning(
                    "recover_after_blind_transfer_leg_failed: error colgando PSTN %s "
                    "para inbound %s",
                    pstn_channel,
                    call_id,
                    exc_info=True,
                )

        if self.agent_status_service and agent_id and not is_voicebot:
            try:
                self.agent_status_service.set_postcall_and_clear_fields(
                    agent_id,
                    call_id=call_id,
                )
            except Exception:
                self.logger.warning(
                    "recover_after_blind_transfer_leg_failed: error set_postcall agent_id=%s call_id=%s",
                    agent_id,
                    call_id,
                    exc_info=True,
                )

    def _blind_transfer_maybe_report_ok_after_bridge(
        self,
        call_id: str,
        channel_id: str,
    ) -> None:
        """Tras add_channel_to_bridge OK: reporta OK si el canal ya está Up, si no marca pending_up."""
        with self.state_store.lock(call_id):
            ctx = self.state_store.get(call_id)
            if not ctx or getattr(ctx, "blind_transfer_report_state", None) != _BLIND_TF_REQUESTED:
                return
            if ctx.blind_transfer_leg_id and channel_id != ctx.blind_transfer_leg_id:
                return
            ch = None
            try:
                ch = self.ari.get_channel_details(channel_id)
            except Exception:
                self.logger.warning(
                    "_blind_transfer_maybe_report_ok_after_bridge: get_channel_details falló para %s",
                    channel_id,
                    exc_info=True,
                )
            state = (ch or {}).get("state")
            if state == "Up":
                if getattr(ctx, "transfer_phase", TRANSFER_PHASE_NONE) == TRANSFER_PHASE_REQUESTED:
                    ctx.transfer_phase = TRANSFER_PHASE_ANSWERED
                self._emit_blind_transfer_ok_locked(ctx, channel_id, duration_ms=0)
            else:
                ctx.blind_transfer_pending_up_report = True
            self.state_store.register_unsafe(call_id, ctx)

    def _report_blind_transfer_bridge_failed(
        self,
        call_id: str,
        channel_id: str,
        sip_reason: str,
    ) -> None:
        """Tras fallo de add_channel_to_bridge en pierna de blind transfer."""
        with self.state_store.lock(call_id):
            ctx = self.state_store.get(call_id)
            if not ctx or getattr(ctx, "blind_transfer_report_state", None) != _BLIND_TF_REQUESTED:
                return
            origin_id = (
                ctx.blind_transfer_agente_origen_id
                if ctx.blind_transfer_agente_origen_id is not None
                else (ctx.agent_id or 0)
            )
            initiated_by = ctx.blind_transfer_initiated_by or (
                "VOICEBOT" if ctx.is_voicebot else "AGENTE"
            )
            dest_type = "AGENT" if ctx.target_agent_id else "EXTERNAL"
            extra = (ctx.blind_transfer_numero_extra or "") if dest_type == "EXTERNAL" else ""
            self._log_transfer_result(
                ctx=None,
                initiator=initiated_by,
                transfer_type="BLIND",
                destination_type=dest_type,
                endpoint=extra,
                result="FAILED",
                duration_ms=0,
                leg_unique_id=channel_id,
                sip_reason=sip_reason,
                target_agent_id=ctx.target_agent_id,
                call_id=ctx.call_id,
                id_customer=ctx.id_customer,
                id_camp=ctx.id_camp,
                call_type=ctx.call_type,
                agent_id=origin_id,
            )
            self._disarm_transfer_window_fields(ctx)
            self._reset_blind_transfer_tracking_fields(ctx)
            self.state_store.register_unsafe(call_id, ctx)
        self._cancel_transfer_deadline_timer(call_id)

    def _get_target_agent_id_with_fallback(self, channel_id: str, target_agent_id: Optional[int] = None) -> Optional[int]:
        """
        Obtiene el target_agent_id desde el parámetro proporcionado o desde las variables del canal como fallback.
        
        Estrategia:
        1. Primero intenta usar el target_agent_id proporcionado como parámetro
        2. Si no está disponible, intenta obtener desde la variable OMLAGENTID del canal
        
        Args:
            channel_id: ID del canal del agente destino
            target_agent_id: ID del agente destino (opcional, se usa si se proporciona)
            
        Returns:
            ID del agente destino si se encuentra, None en caso contrario
        """
        # 1. Usar el target_agent_id proporcionado si está disponible (método preferido)
        if target_agent_id:
            self.logger.debug(
                f"_get_target_agent_id_with_fallback: target_agent_id obtenido desde parámetro: {target_agent_id}"
            )
            return target_agent_id
        
        # 2. Fallback: intentar obtener desde variables del canal
        if channel_id:
            try:
                oml_agent_id = self.ari.get_channel_variable(channel_id, "OMLAGENTID")
                if oml_agent_id:
                    try:
                        target_agent_id = int(oml_agent_id)
                        self.logger.info(
                            f"_get_target_agent_id_with_fallback: target_agent_id obtenido desde variable "
                            f"OMLAGENTID del canal {channel_id}: {target_agent_id}"
                        )
                        return target_agent_id
                    except (ValueError, TypeError):
                        self.logger.warning(
                            f"_get_target_agent_id_with_fallback: OMLAGENTID no es un entero válido: {oml_agent_id}"
                        )
            except Exception as e:
                self.logger.debug(
                    f"_get_target_agent_id_with_fallback: No se pudo obtener OMLAGENTID desde variables "
                    f"del canal {channel_id}: {e}"
                )
        
        return None

    def _extract_agent_id_safe(self, agent_channel_id: str) -> Optional[str]:
        """
        Extrae el ID del agente transferidor desde el canal (Agente A).

        Prioridad:
        1. Variable de canal X-OML-AgentID (inyectada durante el Dial).
        2. Variable legacy OMLAGENTID.
        3. Fallback: nombre del canal (ej. PJSIP/1004-00000a -> 1004) o CallerID.

        Returns:
            ID del agente como string si se encuentra, None en caso contrario.
        """
        if not agent_channel_id:
            return None
        # 1. Variable de canal X-OML-AgentID
        try:
            value = self.ari.get_channel_variable(agent_channel_id, "X-OML-AgentID")
            if value is not None and str(value).strip():
                return str(value).strip()
        except Exception:
            pass
        # 2. Variable legacy OMLAGENTID
        try:
            value = self.ari.get_channel_variable(agent_channel_id, "OMLAGENTID")
            if value is not None and str(value).strip():
                return str(value).strip()
        except Exception:
            pass
        # 3. Fallback: nombre del canal (PJSIP/1004-00000a -> 1004) o CallerID
        try:
            ch = self.ari.get_channel_details(agent_channel_id)
            if not ch or not isinstance(ch, dict):
                return None
            name = ch.get("name") or ""
            if name:
                # Formato típico: PJSIP/1004-00000a o SIP/1004-00000a -> extraer 1004
                if "/" in name and "-" in name:
                    part = name.split("/", 1)[-1].split("-", 1)[0]
                    if part.isdigit():
                        return part
                elif "/" in name:
                    part = name.split("/", 1)[-1]
                    if part.isdigit():
                        return part
            caller = ch.get("caller") or {}
            raw = caller.get("number") or caller.get("name") or ""
            if raw and isinstance(raw, str):
                parts = [p for p in raw.split("_") if p]
                if len(parts) >= 4:
                    return parts[-1]
        except Exception:
            pass
        return None

    def _update_agent_to_oncall(self, agent_id, call_id, bridge_id, campaign_id, contact_number):
        """
        Actualiza el estado del agente a ONCALL con todos los campos.
        
        Args:
            agent_id: ID del agente a actualizar
            call_id: ID de la llamada
            bridge_id: ID del bridge de la llamada
            campaign_id: ID de la campaña
            contact_number: Número de contacto
        """
        if not self.agent_status_service:
            self.logger.warning(
                f"_update_agent_to_oncall: agent_status_service no está disponible "
                f"para agente {agent_id}"
            )
            return
        
        if not agent_id:
            self.logger.warning("_update_agent_to_oncall: agent_id vacío")
            return
        
        try:
            confirmed = self.agent_status_service.try_set_oncall(
                agent_id=agent_id,
                call_id=call_id,
                bridge_id=bridge_id,
                campaign_id=campaign_id,
                contact_number=contact_number,
            )
            if confirmed:
                self.logger.info(
                    f"✅ Estado del agente {agent_id} actualizado a ONCALL "
                    f"para llamada {call_id}"
                )
            else:
                self.logger.warning(
                    f"try_set_oncall rechazado para agente {agent_id} "
                    f"call_id={call_id}"
                )
        except Exception as e:
            self.logger.error(
                f"❌ Error actualizando estado del agente {agent_id} a ONCALL: {e}",
                exc_info=True
            )

    # -------------------------------------------------------------------------
    # 1) Blind Transfer -> Endpoint
    # -------------------------------------------------------------------------
    def blind_to_agent(
        self,
        call_id: str,
        target_agent_id: int,
        agente_id: Optional[int] = None
    ) -> bool:
        """
        Transferencia ciega a otro agente.
        Resuelve el SIP del agente y llama a blind_to_endpoint.
        """
        if not self.agent_status_service:
            self.logger.error("BlindToAgent: agent_status_service no está disponible")
            return False
        
        sip_agent = self.agent_status_service.get_sip(target_agent_id)
        if not sip_agent:
            self.logger.error(f"BlindToAgent: No se encontró SIP para agente {target_agent_id}")
            return False
            
        # Construir endpoint PJSIP
        # Asumimos que settings está disponible y tiene WEBRTC_TRUNK
        webrtc_trunk = settings.WEBRTC_TRUNK
        endpoint = f"PJSIP/{sip_agent}@{webrtc_trunk}"
        
        self.logger.info(f"🔄 BlindToAgent: {call_id} -> Agente {target_agent_id} ({endpoint})")
        
        return self.blind_to_endpoint(
            unique_id=call_id,
            endpoint=endpoint,
            agente_id=agente_id,
            target_agent_id=target_agent_id
        )

    @staticmethod
    def _validate_external_target(endpoint: Optional[str]) -> Optional[str]:
        """
        Valida que un destino externo de transferencia sea un número telefónico puro.
        Rechaza protocolos Asterisk (PJSIP/, SIP/, Local/, IAX2/), @trunk/@ip y metacaracteres.
        """
        if endpoint is None:
            return None
        value = str(endpoint).strip()
        if not value or not _SAFE_EXTERNAL_TARGET_RE.match(value):
            return None
        return value

    @staticmethod
    def _validate_three_way_sip_number(sip_number: Optional[str]) -> Optional[str]:
        """
        Valida un identificador/número limpio para PJSIP/{sip_number}@{WEBRTC_TRUNK}.
        Rechaza @, /, ;, &, espacios o protocolos inyectados.
        """
        if sip_number is None:
            return None
        value = str(sip_number).strip()
        if not value or not _SAFE_WEBRTC_SIP_NUMBER_RE.match(value):
            return None
        return value

    def _validate_external_transfer_allowed(
        self,
        endpoint: Optional[str],
        *,
        operation: str,
        unique_id: str,
    ) -> Optional[str]:
        """
        Valida formato y DNC (OML:BLACKLIST, fail-closed) para destinos externos.
        Devuelve el número sanitizado si está permitido, o None si debe bloquearse.
        """
        clean_number = self._validate_external_target(endpoint)
        if not clean_number:
            self.logger.warning(
                "⛔ %s bloqueado por endpoint externo inválido (call_id=%s, endpoint=%r)",
                operation,
                unique_id,
                endpoint,
            )
            return None

        if is_phone_blacklisted(self.redis_client, clean_number, fail_closed=True):
            self.logger.warning(
                "⛔ %s bloqueado por OML:BLACKLIST / fail-closed (call_id=%s, number=%s)",
                operation,
                unique_id,
                clean_number,
            )
            return None

        return clean_number

    def blind_to_endpoint(
        self,
        unique_id: str, # Puede ser call_id o uniqueid
        endpoint: str,
        agente_id: Optional[int] = None,
        transfer_type: str = "EXTENSION",
        target_agent_id: Optional[int] = None,
    ) -> bool:
        """
        Realiza una transferencia ciega a un endpoint.

        Nota: El parámetro ``transfer_type`` se conserva por compatibilidad de firma; el
        evento TRANSFER usa siempre mecánica BLIND y deduce ``destination_type`` (AGENT vs EXTERNAL).
        
        Thread-safety:
            Este método utiliza locks distribuidos de Redis para garantizar atomicidad.
            Adquiere el lock antes de leer/modificar el contexto, y lo libera antes de
            realizar operaciones ARI. Verifica el estado nuevamente antes de operaciones
            críticas irreversibles (como originate) para prevenir race conditions.
        
        VENTANAS DE TIEMPO CRÍTICAS:
        1. Líneas 510-528: Entre liberar el lock inicial y verificar antes de originate.
           - Riesgo: Otro thread puede cancelar la transferencia (marcar transfer_in_progress=False)
             o modificar el contexto durante las operaciones ARI (start_moh, hangup).
           - Mitigación: Se verifica el estado nuevamente dentro del lock antes de originate (línea 528).
           - Impacto: MEDIO - Si se cancela, el originate no se ejecuta (correcto), pero las operaciones
             ARI previas (start_moh, hangup) ya se ejecutaron (pueden ser reversibles).
        
        2. Líneas 538-552: Entre verificar estado y ejecutar originate.
           - Riesgo: El estado puede cambiar entre la verificación (línea 530) y el originate (línea 552),
             aunque los valores críticos ya fueron copiados dentro del lock.
           - Mitigación: Los valores necesarios se copian dentro del lock (líneas 540-547) antes de liberarlo.
           - Impacto: BAJO - Los valores copiados garantizan consistencia para el originate.
        
        3. Líneas 563-580: Entre originate exitoso y reporte de éxito.
           - Riesgo: Si falla el reporte o hay una excepción no capturada, el estado puede quedar inconsistente.
           - Mitigación: El flag transfer_in_progress se mantiene hasta que on_transfer_leg_start lo limpie,
             o se hace rollback en el bloque except (línea 585).
           - Impacto: BAJO - El rollback maneja correctamente los errores.
        
        4. Líneas 582-622: Entre excepción y rollback completo del estado.
           - Riesgo: Si ocurre una excepción durante originate o reporte, hay una ventana donde el estado
             puede quedar inconsistente (transfer_in_progress=True pero la transferencia falló) antes del rollback.
           - Mitigación: El rollback se ejecuta inmediatamente dentro de un lock, limpiando transfer_in_progress
             y reportando el error (líneas 585-622).
           - Impacto: BAJO - El rollback es rápido y restaura el estado correctamente.
        """
        
        inicio_ts = time.monotonic()
        blind_delay = self._transfer_window_delay_sec(settings.TRANSFER_TIMEOUT)

        # Defensa en profundidad: para destinos externos (sin target_agent_id),
        # validar antes de tocar locks, MOH o colgar al agente.
        if target_agent_id is None:
            clean_endpoint = self._validate_external_transfer_allowed(
                endpoint,
                operation="blind_to_endpoint",
                unique_id=unique_id,
            )
            if not clean_endpoint:
                return False
            endpoint = clean_endpoint

        # 1. BLOQUEO DISTRIBUIDO (Race Condition Protection)
        # Adquirir lock y mantener estado consistente dentro del lock.
        # En este primer bloque solo marcamos la transferencia como "en progreso"
        # y persistimos el contexto, pero no ejecutamos todavía operaciones ARI.
        with self.state_store.lock(unique_id):
            # Recargar contexto dentro del lock por seguridad
            ctx = self.state_store.get(unique_id)
            if not ctx or ctx.transfer_in_progress:
                self.logger.warning(f"⛔ Transferencia bloqueada/concurrente para {unique_id}")
                return False
            
            # Leer todos los valores necesarios dentro del lock para mantener consistencia
            initiator = "VOICEBOT" if ctx.is_voicebot else "AGENTE"
            is_voicebot = bool(getattr(ctx, "is_voicebot", False))
            bridge_id = ctx.bridge_id
            agent_channel = active_agent_channel(ctx)
            call_id = ctx.call_id
            agent_id = ctx.agent_id

            # SAFETY NET: Asegurar que sabemos quién transfiere (Agente A) antes de colgar su canal
            if ctx and not ctx.agent_id and agent_channel:
                try:
                    agent_id_str = self._extract_agent_id_safe(agent_channel)
                    if agent_id_str:
                        self.logger.info(
                            f"BlindTransfer: Forzando agent_id={agent_id_str} en contexto para {unique_id}"
                        )
                        ctx.agent_id = int(agent_id_str)
                        self.state_store.register_unsafe(unique_id, ctx)
                        agent_id = ctx.agent_id
                except Exception as e:
                    self.logger.warning(
                        f"No se pudo preservar agent_id en transferencia ciega: {e}"
                    )
            
            # Marcar inicio de transferencia
            self._arm_transfer_window_fields(ctx, delay_sec=blind_delay)
            ctx.blind_transfer_attempted = True
            # Guardar target_agent_id en el contexto para recuperarlo en on_transfer_leg_start()
            if target_agent_id is not None:
                ctx.target_agent_id = target_agent_id
            self.state_store.register_unsafe(unique_id, ctx)

        self._schedule_transfer_deadline_timer(unique_id, blind_delay)

        try:
            # 2. Verificar estado nuevamente dentro del lock ANTES de ejecutar operaciones ARI.
            #    Esto minimiza la ventana donde podríamos hacer MOH/hangup sobre una llamada
            #    cuya transferencia ya fue cancelada o modificada por otro thread.
            with self.state_store.lock(unique_id):
                ctx = self.state_store.get(unique_id)
                if not ctx or not ctx.transfer_in_progress:
                    # Otra transferencia canceló o completó, abortar
                    self.logger.warning(f"⛔ Transferencia cancelada antes de ejecutar operaciones ARI para {unique_id}")
                    # Limpiar flag si aún está marcado
                    if ctx and ctx.transfer_in_progress:
                        self._disarm_transfer_window_fields(ctx)
                        self.state_store.register_unsafe(unique_id, ctx)
                    self._cancel_transfer_deadline_timer(unique_id)
                    return False
                # Copiar todos los valores necesarios dentro del lock para garantizar consistencia.
                # No mantener referencia al objeto ctx fuera del lock.
                bridge_id = ctx.bridge_id
                call_id = ctx.call_id
                id_customer = ctx.id_customer
                id_camp = ctx.id_camp
                phone_number = ctx.phone_number
                call_type = ctx.call_type
                uniqueid_pstn = ctx.uniqueid_pstn
                agent_id = ctx.agent_id

            # 3. Operaciones ARI fuera del lock para evitar bloqueos prolongados.
            #    En este punto ya hemos verificado que la transferencia sigue activa.
            self._start_moh(bridge_id)

            # Colgar al agente actual si existe
            if agent_channel:
                # hangup_channel ya tiene retry logic, si retorna False significa que falló después de reintentos
                hangup_result = self.ari.hangup_channel(agent_channel)
                if not hangup_result:
                    self.logger.warning(
                        f"⚠️ No se pudo colgar canal de agente {agent_channel} después de reintentos. "
                        f"Continuando con la transferencia."
                    )
                # Liberar presencia del agente origen humano (ONCALL→POSTCALL)
                if (
                    self.agent_status_service
                    and agent_id
                    and not is_voicebot
                ):
                    try:
                        self.agent_status_service.set_postcall_and_clear_fields(
                            agent_id,
                            call_id=call_id,
                        )
                    except Exception:
                        self.logger.warning(
                            "blind_to_endpoint: error set_postcall agent_id=%s call_id=%s",
                            agent_id,
                            call_id,
                            exc_info=True,
                        )

            # 4. Originar llamada (operación crítica irreversible)
            #    NOTA: originate se ejecuta fuera del lock para no bloquear, pero ya verificamos
            #    el estado dentro del lock y tenemos los valores copiados (no el objeto ctx)
            leg_id = self._originate_transfer_leg(
                endpoint=endpoint,
                bridge_id=bridge_id,
                cust_ch=call_id,
                target_agent_id=target_agent_id,
                call_id=call_id,
                id_customer=id_customer,
                id_camp=id_camp,
                phone_number=phone_number,
                call_type=call_type,
                uniqueid_pstn=uniqueid_pstn
            )

            # SAFETY CHECK: Re-verificar estado tras I/O (cliente pudo colgar, bridge cambiar, etc.)
            integrity_failed = False
            hangup_legs: Optional[List[str]] = None
            with self.state_store.lock(unique_id):
                ctx = self.state_store.get(unique_id)
                if not self._verify_state_integrity(
                    ctx,
                    expected_bridge_id=bridge_id,
                    expected_transfer_in_progress=True,
                ):
                    self.logger.warning(
                        f"Transfer abortada: Estado inestable tras I/O en {unique_id}"
                    )
                    hangup_legs = [leg_id] if leg_id else None
                    integrity_failed = True
                else:
                    # Seguimiento para reporting: originate aceptado ≠ éxito conversacional
                    ctx.blind_transfer_leg_id = leg_id
                    ctx.blind_transfer_report_state = _BLIND_TF_REQUESTED
                    ctx.blind_transfer_pending_up_report = False
                    ctx.blind_transfer_numero_extra = endpoint if not target_agent_id else ""
                    ctx.blind_transfer_agente_origen_id = agent_id
                    ctx.blind_transfer_initiated_by = "VOICEBOT" if ctx.is_voicebot else "AGENTE"
                    ctx.transfer_phase = TRANSFER_PHASE_REQUESTED
                    self.state_store.register_unsafe(unique_id, ctx)

            if integrity_failed:
                self.abort_transfer_window(
                    unique_id,
                    reason="blind_endpoint_integrity_fail",
                    hangup_channels=hangup_legs,
                )
                return False

            # Reportar fase solicitada (OK final solo tras answer/consolidación en on_transfer_leg_start / router)
            destination_type = "AGENT" if target_agent_id else "EXTERNAL"
            self._log_transfer_result(
                initiator=initiator,
                transfer_type="BLIND",
                destination_type=destination_type,
                endpoint=endpoint if destination_type == "EXTERNAL" else "",
                result="TRANSFER_REQUESTED",
                duration_ms=int((time.monotonic() - inicio_ts) * 1000),
                leg_unique_id=leg_id,
                target_agent_id=target_agent_id,
                call_id=call_id,
                id_customer=id_customer,
                id_camp=id_camp,
                call_type=call_type,
                agent_id=agent_id,
            )
            return True

        except Exception as e:
            self.logger.error(f"❌ Falló Blind Transfer: {e}")
            self.abort_transfer_window(unique_id, reason="blind_endpoint_exception")

            # Reportar Error
            # Recargar valores dentro del lock para el reporte de error
            with self.state_store.lock(unique_id):
                ctx = self.state_store.get(unique_id)
                if ctx:
                    call_id = ctx.call_id
                    id_customer = ctx.id_customer
                    id_camp = ctx.id_camp
                    call_type = ctx.call_type
                    agent_id = ctx.agent_id
                else:
                    # Si no hay contexto, usar valores por defecto
                    call_id = unique_id
                    id_customer = None
                    id_camp = None
                    call_type = None
                    agent_id = None
            
            destination_type = "AGENT" if target_agent_id else "EXTERNAL"
            self._log_transfer_result(
                initiator=initiator,
                transfer_type="BLIND",
                destination_type=destination_type,
                endpoint=endpoint if destination_type == "EXTERNAL" else "",
                result="FAILED",
                duration_ms=int((time.monotonic()-inicio_ts)*1000),
                sip_reason=str(e),
                call_id=call_id,
                id_customer=id_customer,
                id_camp=id_camp,
                call_type=call_type,
                agent_id=agent_id
            )
            return False

    def _stop_bridge_moh(self, bridge_id: Optional[str]) -> None:
        if not bridge_id:
            return
        try:
            self.ari.delete(f"bridges/{bridge_id}/moh")
        except Exception:
            self.logger.debug(
                "_stop_bridge_moh: bridge=%s (puede no haber MOH activo)",
                bridge_id,
                exc_info=True,
            )

    def _start_redistribution_after_blind_to_campaign(self, call_id: str, target_camp_id: str) -> None:
        """
        Tras blind_to_campaign / overflow: cancela timer/eventos de la distribución previa
        e inicia cola hacia la campaña destino (welcome → MOH → dist si aplica).
        """
        if not self.distribution_service:
            self.logger.error(
                "TransferManager: distribution_service no inyectado; no se puede redistribuir "
                "tras blind_to_campaign (call_id=%s, campaña=%s)",
                call_id,
                target_camp_id,
            )
            return
        if not self.get_campaign_config:
            self.logger.error(
                "TransferManager: get_campaign_config no inyectado; no se puede redistribuir "
                "tras blind_to_campaign (call_id=%s)",
                call_id,
            )
            return

        self.distribution_service.stop_distribution(
            call_id, cancel_timer=True, hangup_agent_channel=False
        )

        campaign_cfg = self.get_campaign_config(target_camp_id) or {}
        strategy = str(campaign_cfg.get("strategy") or "fewestcalls")
        ring_timeout = int(
            campaign_cfg.get("ring_timeout")
            or getattr(settings, "DEFAULT_ORIGINATE_TIMEOUT", 45)
        )
        max_wait_time = float(campaign_cfg.get("max_wait_time") or 3600)

        with self.state_store.lock(call_id):
            ctx = self.state_store.get(call_id)
            if not ctx:
                self.logger.warning(
                    "_start_redistribution_after_blind_to_campaign: sin contexto para call_id=%s",
                    call_id,
                )
                return
            ctx.queue_timeout_seconds = int(max_wait_time)
            self.state_store.register_unsafe(call_id, ctx)
            bridge_id = ctx.bridge_id
            pstn_channel_id = ctx.pstn_channel
            uniqueid = ctx.uniqueid_pstn or call_id
            id_customer = ctx.id_customer
            tel_customer = ctx.phone_number
            call_type_val = ctx.call_type
            callid_meta = ctx.call_id
            entry_reason = getattr(ctx, "entry_reason", None)

        deferred = {
            "target_camp_id": str(target_camp_id),
            "campaign_cfg": dict(campaign_cfg),
            "strategy": strategy,
            "ring_timeout": ring_timeout,
            "max_wait_time": max_wait_time,
            "bridge_id": bridge_id,
            "pstn_channel_id": pstn_channel_id,
            "uniqueid": uniqueid,
            "id_customer": id_customer,
            "tel_customer": tel_customer,
            "call_type_val": call_type_val,
            "callid_meta": callid_meta,
            "entry_reason": entry_reason,
        }

        welcome_sound = campaign_cfg.get("welcome_sound")
        if welcome_sound:
            self._stop_bridge_moh(bridge_id)

        if start_welcome_or_continue(
            self.ari,
            self.state_store,
            call_id,
            pstn_channel_id,
            welcome_sound,
            RESUME_REDISTRIBUTE,
        ):
            with self._welcome_deferred_lock:
                self._welcome_deferred[call_id] = deferred
            self.logger.info(
                "TransferManager: WELCOMEPLAY pendiente redistrib call_id=%s "
                "camp=%s sound=%s",
                call_id,
                target_camp_id,
                welcome_sound,
            )
            return

        self._begin_redistribution_queue_hold_and_distribute(call_id, deferred)

    def _begin_redistribution_queue_hold_and_distribute(
        self, call_id: str, deferred: Dict[str, Any]
    ) -> None:
        """MOH destino + on_enter_queue + distribución (tras welcome o sin audio)."""
        with self.state_store.lock(call_id):
            ctx = self.state_store.get(call_id)
            if not ctx or getattr(ctx, "call_ended", False):
                self.logger.info(
                    "TransferManager _begin_redistribution: omitiendo call_id=%s "
                    "(ended/sin ctx)",
                    call_id,
                )
                return
            clear_welcome_flags(ctx)
            self.state_store.register_unsafe(call_id, ctx)

        target_camp_id = deferred["target_camp_id"]
        campaign_cfg = deferred.get("campaign_cfg") or {}
        strategy = deferred["strategy"]
        ring_timeout = deferred["ring_timeout"]
        max_wait_time = deferred["max_wait_time"]
        bridge_id = deferred["bridge_id"]
        pstn_channel_id = deferred["pstn_channel_id"]
        uniqueid = deferred["uniqueid"]
        id_customer = deferred.get("id_customer")
        tel_customer = deferred.get("tel_customer")
        call_type_val = deferred.get("call_type_val")
        callid_meta = deferred.get("callid_meta")
        entry_reason = deferred.get("entry_reason")

        moh_class = campaign_cfg.get("moh_sound")
        try:
            if moh_class:
                self.ari.post(
                    f"bridges/{bridge_id}/moh",
                    params={"mohClass": moh_class},
                )
            else:
                self._start_moh(bridge_id)
        except Exception:
            self.logger.exception(
                "_begin_redistribution: error MOH bridge=%s call_id=%s",
                bridge_id,
                call_id,
            )

        if self.queue_event_manager:
            try:
                self.queue_event_manager.on_enter_queue(
                    callid=call_id,
                    uniqueid=uniqueid,
                    campana_id=str(target_camp_id),
                )
            except Exception:
                self.logger.exception(
                    "Error notificando on_enter_queue tras blind_to_campaign (call_id=%s)",
                    call_id,
                )

        distribution_metadata = {
            "id_customer": id_customer,
            "id_camp": int(target_camp_id),
            "tel_customer": tel_customer,
            "callid": callid_meta,
            "call_type": call_type_val
            if call_type_val is not None
            else CallType.INBOUND_ID,
        }
        if entry_reason:
            distribution_metadata["entry_reason"] = entry_reason

        on_queue_timeout_callback = None
        if self.inbound_handler and hasattr(
            self.inbound_handler, "_mark_pstn_hangup_by_app"
        ):
            mark_fn = self.inbound_handler._mark_pstn_hangup_by_app
            on_queue_timeout_callback = lambda cid, ch: mark_fn(ch)

        if not self.distribution_service:
            return

        if campaign_cfg.get("voicebot") and campaign_cfg.get("external_ag_host"):
            self.distribution_service.start_voicebot_distribution(
                call_id=call_id,
                campaign_id=str(target_camp_id),
                bridge_id=bridge_id,
                strategy=campaign_cfg.get("voicebot_strategy", "random"),
                ring_timeout=ring_timeout,
                queue_timeout_sec=max_wait_time,
                pstn_channel_id=pstn_channel_id,
                uniqueid=uniqueid,
                distribution_metadata=distribution_metadata,
                external_host=campaign_cfg["external_ag_host"],
                max_qcalls=campaign_cfg.get("maxqcall", 10),
                on_queue_timeout_callback=on_queue_timeout_callback,
            )
        else:
            self.distribution_service.start_distribution(
                call_id=call_id,
                campaign_id=str(target_camp_id),
                bridge_id=bridge_id,
                strategy=strategy,
                ring_timeout=ring_timeout,
                queue_timeout_sec=max_wait_time,
                pstn_channel_id=pstn_channel_id,
                uniqueid=uniqueid,
                distribution_metadata=distribution_metadata,
                on_queue_timeout_callback=on_queue_timeout_callback,
            )

    def on_welcome_finished(self, call_id: str) -> None:
        """PlaybackFinished de WELCOMEPLAY en overflow/blind redistrib."""
        if not claim_welcome_resume(self.state_store, call_id):
            with self._welcome_deferred_lock:
                self._welcome_deferred.pop(call_id, None)
            self.logger.info(
                "TransferManager.on_welcome_finished: resume no autorizado call_id=%s",
                call_id,
            )
            return
        with self._welcome_deferred_lock:
            deferred = self._welcome_deferred.pop(call_id, None)
        if not deferred:
            self.logger.warning(
                "TransferManager.on_welcome_finished: sin deferred call_id=%s",
                call_id,
            )
            return
        self._begin_redistribution_queue_hold_and_distribute(call_id, deferred)

    # -------------------------------------------------------------------------
    # 2a) Overflow por timeout de cola -> Campaña (sin agente)
    # -------------------------------------------------------------------------
    def overflow_to_campaign(self, call_id: str, target_camp_id: str) -> bool:
        """
        Re-encola la misma llamada en otra campaña tras timeout de cola (FAILOVER).

        No cuelga PSTN ni marca is_transferred. Actualiza id_camp a la cola destino
        (atribución = última cola). Emite TRANSFER OVERFLOW SYSTEM.
        """
        try:
            target_id = int(target_camp_id)
        except (TypeError, ValueError):
            self.logger.error(
                "overflow_to_campaign: target_camp_id inválido %r call_id=%s",
                target_camp_id,
                call_id,
            )
            return False

        max_hops = int(getattr(settings, "MAX_OVERFLOW_HOPS", 5) or 5)

        with self.state_store.lock(call_id):
            ctx = self.state_store.get(call_id)
            if not ctx or getattr(ctx, "call_ended", False):
                self.logger.warning(
                    "overflow_to_campaign: contexto ausente o finalizado call_id=%s",
                    call_id,
                )
                return False
            if not ctx.bridge_id or not ctx.pstn_channel:
                self.logger.warning(
                    "overflow_to_campaign: sin bridge/PSTN call_id=%s",
                    call_id,
                )
                return False

            source_camp_id = int(
                getattr(ctx, "distribution_campaign_id", None)
                or ctx.id_camp
                or 0
            )
            if source_camp_id <= 0:
                self.logger.warning(
                    "overflow_to_campaign: sin campaña origen call_id=%s",
                    call_id,
                )
                return False
            if target_id == source_camp_id:
                self.logger.warning(
                    "overflow_to_campaign: destino igual a origen %s call_id=%s",
                    target_id,
                    call_id,
                )
                return False

            overflow_count = int(getattr(ctx, "overflow_count", 0) or 0)
            if overflow_count >= max_hops:
                self.logger.warning(
                    "overflow_to_campaign: hops %s >= MAX_OVERFLOW_HOPS=%s call_id=%s",
                    overflow_count,
                    max_hops,
                    call_id,
                )
                return False

            now_iso = datetime.now().astimezone().isoformat()
            path = list(getattr(ctx, "overflow_path", None) or [])
            path.append(
                {
                    "from_campaign_id": source_camp_id,
                    "to_campaign_id": target_id,
                    "reason": "QUEUE_TIMEOUT",
                    "at": now_iso,
                }
            )
            if not getattr(ctx, "is_overflow", False):
                ctx.overflow_origin_campaign_id = source_camp_id
            ctx.is_overflow = True
            ctx.overflow_count = overflow_count + 1
            ctx.overflow_from_campaign_id = source_camp_id
            ctx.overflow_path = path
            ctx.entry_reason = "overflow"
            # Atribución = última cola
            ctx.id_camp = target_id
            ctx.distribution_campaign_id = target_id
            ctx.agent_id = None
            ctx.agent_attempt_channel = None
            ctx.agent_connected_channel = None
            ctx.agent_answered_ts = None

            id_customer = ctx.id_customer
            call_type = ctx.call_type
            self.state_store.register_unsafe(call_id, ctx)

        # MOH destino (o WELCOMEPLAY) lo arranca _start_redistribution_after_blind_to_campaign

        self._log_transfer_result(
            ctx=None,
            initiator="SYSTEM",
            transfer_type="OVERFLOW",
            destination_type="CAMPAIGN",
            endpoint="",
            result="OK",
            target_camp_id=target_id,
            call_id=call_id,
            id_customer=id_customer,
            id_camp=source_camp_id,
            call_type=call_type,
            agent_id=None,
        )

        try:
            self._start_redistribution_after_blind_to_campaign(
                call_id, str(target_id)
            )
            self.logger.info(
                "overflow_to_campaign: call_id=%s re-encolada %s -> %s (hops=%s)",
                call_id,
                source_camp_id,
                target_id,
                overflow_count + 1,
            )
            return True
        except Exception:
            self.logger.exception(
                "overflow_to_campaign: fallo redistribution call_id=%s target=%s",
                call_id,
                target_id,
            )
            return False

    # -------------------------------------------------------------------------
    # 2) Blind Transfer -> Campaña (Re-encolar)
    # -------------------------------------------------------------------------
    def blind_to_campaign(self, unique_id: str, target_camp_id: str, extra_headers: Optional[dict] = None) -> bool:
        """
        Saca al agente y vuelve a encolar al cliente.
        
        VENTANAS DE TIEMPO CRÍTICAS:
        1. Entre leer y modificar el contexto y ejecutar operaciones ARI (MOH/hangup).
           - Mitigación: Mantener el estado lógico lo más cercano posible al estado físico y
             usar un lock adicional posterior a las operaciones ARI para validar que la
             transferencia sigue activa antes de consolidar cambios definitivos.
        """
        # 1. Primer bloque protegido: validar y marcar que hay una transferencia en curso,
        #    pero sin desmontar todavía el estado lógico de la llamada.
        campaign_delay = self._transfer_window_delay_sec(settings.TRANSFER_TIMEOUT)
        with self.state_store.lock(unique_id):
            ctx = self.state_store.get(unique_id)
            if not ctx or ctx.transfer_in_progress:
                return False
            
            # Guardar canal actual del agente para operar físicamente fuera del lock
            old_agent_ch = active_agent_channel(ctx)

            # Marcar transferencia en curso solo durante la ventana hasta consolidar (segundo bloque);
            # allí se limpia el flag para no bloquear el procesamiento de hangup del PSTN en cola.
            self._arm_transfer_window_fields(ctx, delay_sec=campaign_delay)
            ctx.transfer_phase = TRANSFER_PHASE_REQUESTED

            # Guardar headers extra si vienen en la petición
            if extra_headers:
                ctx.custom_sip_headers = extra_headers

            # Antes de hangup_channel del agente: el evento puede llegar antes que otro
            # register; si ignore_next no está persistido, inbound cuelga al cliente.
            try:
                ctx.ignore_next_agent_hangup = True
            except AttributeError:
                pass

            # Persistir cambio mínimo de estado (is_transferred solo tras finalized abajo)
            self.state_store.register_unsafe(unique_id, ctx)
            
            # Copiar valores necesarios dentro del lock - no mantener referencia al objeto ctx
            bridge_id = ctx.bridge_id
            pstn_channel_id = ctx.pstn_channel
            call_id = ctx.call_id
            id_customer = ctx.id_customer
            source_camp_id = ctx.id_camp
            call_type = ctx.call_type
            source_agent_id = ctx.agent_id
            is_voicebot_source = bool(getattr(ctx, "is_voicebot", False))

        self._schedule_transfer_deadline_timer(unique_id, campaign_delay)
        
        # 2. Ejecución física fuera del lock (no modifica estado compartido)
        # MOH / WELCOMEPLAY destino: _start_redistribution_after_blind_to_campaign
        
        if old_agent_ch:
            # hangup_channel ya tiene retry logic, si retorna False significa que falló después de reintentos
            hangup_result = self.ari.hangup_channel(old_agent_ch)
            if not hangup_result:
                self.logger.warning(
                    f"⚠️ No se pudo colgar canal de agente anterior {old_agent_ch} después de reintentos. "
                    f"Continuando con la transferencia a campaña."
                )
        
        # 3. Segundo bloque protegido: consolidar cambios lógicos solo si la transferencia
        #    sigue activa después de las operaciones físicas.
        campaign_integrity_failed = False
        with self.state_store.lock(unique_id):
            ctx = self.state_store.get(unique_id)

            # SAFETY CHECK: Re-verificar estado tras I/O (cliente pudo colgar, bridge cambiar, etc.)
            if not self._verify_state_integrity(
                ctx,
                expected_bridge_id=bridge_id,
                expected_transfer_in_progress=True,
            ):
                self.logger.warning(
                    f"Transfer abortada: Estado inestable tras I/O en {unique_id}"
                )
                campaign_integrity_failed = True
            else:
                finalize_current_agent_segment(ctx)

                # id_camp se mantiene como campaña de atribución (CDR/BI); la cola operativa es distribution_campaign_id
                ctx.distribution_campaign_id = int(target_camp_id)
                ctx.agent_id = None
                # En cola destino no hay pierna de agente aún; el historial vive en agent_segments / transfer_count.
                ctx.agent_attempt_channel = None
                ctx.agent_connected_channel = None
                self._disarm_transfer_window_fields(ctx)
                ctx.transfer_count += 1
                ctx.is_transferred = True

                self.state_store.register_unsafe(unique_id, ctx)

        if campaign_integrity_failed:
            self.abort_transfer_window(
                unique_id, reason="blind_campaign_integrity_fail"
            )
            return False

        self._cancel_transfer_deadline_timer(unique_id)

        # Liberar presencia del agente origen humano (ONCALL→POSTCALL)
        if (
            self.agent_status_service
            and source_agent_id
            and not is_voicebot_source
        ):
            try:
                self.agent_status_service.set_postcall_and_clear_fields(
                    source_agent_id,
                    call_id=call_id,
                )
            except Exception:
                self.logger.warning(
                    "blind_to_campaign: error set_postcall agent_id=%s call_id=%s",
                    source_agent_id,
                    call_id,
                    exc_info=True,
                )

        # 4. Reporte (fuera del lock, usando copias locales)
        self._log_transfer_result(
            ctx=None,
            initiator="AGENTE",
            transfer_type="BLIND",
            destination_type="CAMPAIGN",
            endpoint="",
            result="OK",
            target_camp_id=int(target_camp_id),
            call_id=call_id,
            id_customer=id_customer,
            id_camp=source_camp_id,
            call_type=call_type,
            agent_id=source_agent_id
        )

        target_camp_str = str(target_camp_id)
        try:
            self._start_redistribution_after_blind_to_campaign(call_id, target_camp_str)
            self.logger.info(
                f"🔄 Cliente re-encolado en campaña {target_camp_id}. Distribución iniciada hacia esa cola."
            )
        except Exception:
            self.logger.exception(
                "blind_to_campaign: error iniciando redistribución para call_id=%s campaña=%s",
                call_id,
                target_camp_str,
            )
            try:
                if pstn_channel_id:
                    self.ari.hangup_channel(pstn_channel_id)
                if bridge_id:
                    self.ari.destroy_bridge(bridge_id)
            except Exception:
                self.logger.exception(
                    "blind_to_campaign: error en limpieza ARI tras fallo de redistribución "
                    "(call_id=%s, pstn=%s, bridge=%s)",
                    call_id,
                    pstn_channel_id,
                    bridge_id,
                )

        return True

    # -------------------------------------------------------------------------
    # 3) Consultative Transfer
    # -------------------------------------------------------------------------
    def consult_start(self, unique_id: str, target_endpoint: str, target_agent_id: Optional[int]) -> bool:
        """
        Fase 1: Consulta. Crea bridge temporal.
        
        VENTANAS DE TIEMPO CRÍTICAS:
        1. Líneas 767-772: Entre crear el bridge de consulta y actualizar el contexto.
           - Riesgo: El bridge existe en Asterisk pero no está registrado en el contexto. Si otro thread
             intenta cancelar la consulta, no sabrá del bridge y no podrá limpiarlo correctamente.
           - Mitigación: Se verifica dentro del lock si la consulta fue cancelada (línea 774) y se destruye
             el bridge si es necesario (línea 777).
           - Impacto: MEDIO - Puede dejar bridges huérfanos si hay una cancelación concurrente.
        
        2. Líneas 787-792: Entre mover el agente al bridge de consulta y verificar antes de originate.
           - Riesgo: El agente ya fue movido físicamente al bridge de consulta, pero si la consulta se
             cancela entre estas operaciones, el rollback debe moverlo de vuelta (línea 798).
           - Mitigación: Se verifica el estado dentro del lock antes de originate (línea 793) y se hace
             rollback si es necesario.
           - Impacto: MEDIO - El rollback restaura el estado, pero hay una ventana donde el agente está
             en el bridge incorrecto.
        
        3. Líneas 829-847: Entre originate y guardar el canal en el contexto.
           - Riesgo: El canal de la pierna de consulta existe pero no está registrado en el contexto.
             Si otro thread intenta cancelar, no sabrá del canal y no podrá colgarlo.
           - Mitigación: Se guarda el canal dentro del lock inmediatamente después del originate (línea 851).
           - Impacto: MEDIO - Puede dejar canales huérfanos si hay una cancelación concurrente justo después
             del originate.
        """
        
        # Defensa en profundidad: para destinos externos (sin target_agent_id),
        # validar antes de crear bridges de consulta o mover al agente.
        if target_agent_id is None:
            clean_endpoint = self._validate_external_transfer_allowed(
                target_endpoint,
                operation="consult_start",
                unique_id=unique_id,
            )
            if not clean_endpoint:
                return False
            target_endpoint = clean_endpoint
        elif not target_endpoint:
            self.logger.warning(
                "⛔ consult_start sin target_endpoint para target_agent_id=%s (call_id=%s)",
                target_agent_id,
                unique_id,
            )
            return False

        # 1. Inicializar consulta dentro del lock para mantener estado consistente
        consult_delay = self._transfer_window_delay_sec(settings.CONSULT_TIMEOUT)
        with self.state_store.lock(unique_id):
            ctx = self.state_store.get(unique_id)
            if not ctx or not ctx.bridge_id:
                return False
            initiator_ch = active_agent_channel(ctx)
            if not initiator_ch:
                return False
            
            self._arm_transfer_window_fields(ctx, delay_sec=consult_delay)
            ctx.transfer_phase = TRANSFER_PHASE_REQUESTED

            # Inicializar estructura de consulta en Pydantic
            ctx.consultation = ConsultationData(
                active=True,
                initiator_agent_ch=initiator_ch,
                main_bridge=ctx.bridge_id,
                target_agent_id=target_agent_id,
                target_endpoint=target_endpoint
            )
            self.state_store.register_unsafe(unique_id, ctx)
            # Leer todos los valores necesarios dentro del lock para mantener consistencia
            main_bridge_id = ctx.bridge_id
            agent_channel = initiator_ch

        self._schedule_transfer_deadline_timer(unique_id, consult_delay)

        try:
            # 2. Crear Bridge Consulta (operación ARI fuera del lock)
            consult_bridge = self.ari.create_bridge(bridge_type="mixing")
            consult_bridge_id = consult_bridge['id']
            
            # 3. Actualizar ID del bridge de consulta dentro del lock
            with self.state_store.lock(unique_id):
                ctx = self.state_store.get(unique_id)
                if not ctx or not ctx.consultation:
                    # La consulta fue cancelada, destruir bridge creado
                    try:
                        self.ari.destroy_bridge(consult_bridge_id)
                    except Exception:
                        pass
                    consult_mid_abort = True
                else:
                    consult_mid_abort = False
                    ctx.consultation.consult_bridge = consult_bridge_id
                    self.state_store.register_unsafe(unique_id, ctx)
                    # Recargar valores dentro del lock para garantizar consistencia
                    main_bridge_id = ctx.bridge_id
                    agent_channel = active_agent_channel(ctx) or initiator_ch

            if consult_mid_abort:
                self.abort_transfer_window(
                    unique_id, reason="consult_start_cancelled_mid_bridge"
                )
                return False

            # 4. Operaciones ARI fuera del lock (no modifican estado compartido)
            self._start_moh(main_bridge_id)
            self.ari.remove_channel_from_bridge(main_bridge_id, agent_channel)
            self.ari.add_channel_to_bridge(consult_bridge_id, agent_channel)

            # 5. Verificar estado nuevamente dentro del lock antes de operación crítica (originate)
            with self.state_store.lock(unique_id):
                ctx = self.state_store.get(unique_id)
                if not ctx or not ctx.consultation or not ctx.consultation.active:
                    # La consulta fue cancelada, limpiar recursos
                    try:
                        self.ari.add_channel_to_bridge(main_bridge_id, agent_channel)
                        self.ari.destroy_bridge(consult_bridge_id)
                    except Exception:
                        pass
                    consult_pre_originate_abort = True
                else:
                    consult_pre_originate_abort = False
                    # Recargar valores dentro del lock para garantizar consistencia antes de originate
                    # Copiar todos los valores necesarios dentro del lock - no mantener referencia al objeto ctx
                    phone_number = ctx.phone_number
                    uniqueid_pstn = ctx.uniqueid_pstn
                    call_id = ctx.call_id
                    id_customer = ctx.id_customer
                    id_camp = ctx.id_camp
                    call_type = ctx.call_type

            if consult_pre_originate_abort:
                self.abort_transfer_window(
                    unique_id, reason="consult_start_cancelled_pre_originate"
                )
                return False

            # 6. Llamar al Agente B (Target) - operación crítica irreversible
            # NOTA: originate se ejecuta fuera del lock para no bloquear, pero ya verificamos
            # el estado dentro del lock y tenemos los valores copiados (no el objeto ctx)
            app_args = f"bridge_id:{consult_bridge_id},is_agent:false,consult_leg:true,customer_id:{unique_id}"
            
            variables = self._build_transfer_headers(
                ctx=None,
                target_agent_id=target_agent_id,
                call_id=call_id,
                id_customer=id_customer,
                id_camp=id_camp,
                phone_number=phone_number,
                call_type=call_type,
                uniqueid_pstn=uniqueid_pstn
            )
            variables["PJSIP_HEADER(add,X-Consult-From)"] = str(uniqueid_pstn or call_id)

            result = self.ari.originate_channel_op(
                endpoint=target_endpoint,
                app=self.asterisk_app,
                appArgs=app_args,
                callerId=f"Consult: {phone_number}",
                timeout=settings.CONSULT_TIMEOUT,
                variables=variables,
            )
            
            if not result.get("ok"):
                self.logger.error(
                    f"❌ Error crítico al originar pierna de consulta hacia {target_endpoint} "
                    f"después de reintentos para {unique_id}: {result.get('error')}"
                )
                try:
                    self.consult_cancel(unique_id)
                except Exception:
                    self.abort_transfer_window(
                        unique_id, reason="consult_originate_fail"
                    )
                return False
            
            data = result.get("data") or {}
            consult_leg_id = data.get("id")
            if not consult_leg_id:
                self.logger.error(
                    f"❌ Respuesta de ARI sin 'id' al originar pierna de consulta hacia {target_endpoint} "
                    f"para {unique_id}: {data}"
                )
                try:
                    self.consult_cancel(unique_id)
                except Exception:
                    self.abort_transfer_window(
                        unique_id, reason="consult_originate_no_id"
                    )
                return False
            
            # 7. Guardar el canal de la pierna de consulta dentro del lock
            with self.state_store.lock(unique_id):
                ctx = self.state_store.get(unique_id)
                if ctx and ctx.consultation:
                    ctx.consultation.consult_leg_ch = consult_leg_id
                    self.state_store.register_unsafe(unique_id, ctx)
            return True

        except Exception as e:
            self.logger.error(f"❌ Error ConsultStart: {e}")
            # Rollback: intentar cancelar la consulta
            try:
                self.consult_cancel(unique_id)
            except Exception:
                self.abort_transfer_window(
                    unique_id, reason="consult_start_exception"
                )
            return False

    def three_way_add(self, call_id: str, bridge_id: str, target_agent_id: int) -> bool:
        """
        Añade un tercer participante (agente) a la llamada existente (conferencia 3-way).
        Origina hacia el agente; cuando conteste, el Router (StasisStart three_way_leg)
        añadirá su canal al bridge existente.
        """
        if not self.agent_status_service:
            self.logger.error("three_way_add: agent_status_service not available")
            return False
        sip_agent = self.agent_status_service.get_sip(str(target_agent_id))
        if not sip_agent:
            self.logger.error(f"three_way_add: Could not resolve SIP for agent {target_agent_id}")
            return False
        webrtc_trunk = settings.WEBRTC_TRUNK
        target_endpoint = f"PJSIP/{sip_agent}@{webrtc_trunk}"
        app_args = f"three_way_leg:true,bridge_id:{bridge_id},customer_id:{call_id}"

        self.logger.info(
            f"three_way_add: Originating to agent {target_agent_id} (endpoint={target_endpoint}) "
            f"for call_id={call_id}, bridge_id={bridge_id}"
        )
        result = self.ari.originate_channel_op(
            endpoint=target_endpoint,
            app=self.asterisk_app,
            appArgs=app_args,
            callerId=f"3-way: {call_id}",
            timeout=settings.DEFAULT_ORIGINATE_TIMEOUT,
        )
        if not result.get("ok"):
            self.logger.error(
                f"❌ three_way_add: Failed to originate to agent {target_agent_id}: {result.get('error')}"
            )
            return False
        data = result.get("data") or {}
        channel_id = data.get("id")
        if channel_id:
            self.logger.info(f"three_way_add: Channel {channel_id} ringing for agent {target_agent_id}")
        return True

    def three_way_conf_add(self, call_id: str, bridge_id: str, sip_number: str) -> bool:
        """
        Añade un tercer participante a la llamada existente (conferencia 3-way).
        Origina hacia sip_number (PJSIP/{sip_number}@{WEBRTC_TRUNK}); cuando conteste,
        el Router (StasisStart three_way_conf_leg) añadirá el canal al bridge existente
        y lo registrará en other_channels. Al colgar la llamada se limpian ese canal,
        el agente y la pierna PSTN.
        """
        clean_sip = self._validate_three_way_sip_number(sip_number)
        if not clean_sip:
            self.logger.warning(
                "⛔ three_way_conf_add bloqueado por sip_number inválido (call_id=%s, sip_number=%r)",
                call_id,
                sip_number,
            )
            return False

        webrtc_trunk = settings.WEBRTC_TRUNK
        target_endpoint = f"PJSIP/{clean_sip}@{webrtc_trunk}"
        app_args = f"three_way_conf_leg:true,bridge_id:{bridge_id},customer_id:{call_id}"

        self.logger.info(
            f"three_way_conf_add: Originating to sip_number={clean_sip} (endpoint={target_endpoint}) "
            f"for call_id={call_id}, bridge_id={bridge_id}"
        )
        result = self.ari.originate_channel_op(
            endpoint=target_endpoint,
            app=self.asterisk_app,
            appArgs=app_args,
            callerId=f"3-way-conf: {call_id}",
            timeout=settings.DEFAULT_ORIGINATE_TIMEOUT,
        )
        if not result.get("ok"):
            self.logger.error(
                f"❌ three_way_conf_add: Failed to originate to sip_number={sip_number}: {result.get('error')}"
            )
            return False
        data = result.get("data") or {}
        channel_id = data.get("id")
        if channel_id:
            self.logger.info(f"three_way_conf_add: Channel {channel_id} ringing for sip_number={sip_number}")
        return True

    def consult_complete(self, unique_id: str) -> bool:
        """
        Fase 2: Completar transferencia.

        Garantía: no consolida la consultiva sin evidencia de que la pierna consultada está realmente
        contestada (`consult_leg_answered_ts` desde ChannelStateChange Up, o estado Up vía ARI).

        Claim `settle_op=completing` bajo lock antes de ARI: excluye consult_cancel concurrente.
        """
        consult_leg_ch: Optional[str] = None
        main_bridge: Optional[str] = None
        initiator_agent_ch: Optional[str] = None
        consult_bridge: Optional[str] = None
        target_agent_id: Optional[int] = None
        claimed = False
        ari_started = False

        # 1a. Leer consulta y exigir pierna consultada identificada
        with self.state_store.lock(unique_id):
            ctx = self.state_store.get(unique_id)
            if not ctx or not ctx.consultation or not ctx.consultation.active:
                return False

            cons = ctx.consultation
            consult_leg_ch = cons.consult_leg_ch
            if not consult_leg_ch:
                self.logger.warning(
                    "ConsultComplete: sin consult_leg_ch; no se completa la consultiva para %s",
                    unique_id,
                )
                return False
            had_answered_ts = bool(cons.consult_leg_answered_ts)
            main_bridge = cons.main_bridge
            initiator_agent_ch = cons.initiator_agent_ch
            consult_bridge = cons.consult_bridge
            target_agent_id = cons.target_agent_id

        # 1b. Evidencia de answer sin bloquear el lock distribuido (ARI)
        if not had_answered_ts:
            if not self._consult_leg_channel_is_up(consult_leg_ch):
                self.logger.warning(
                    "ConsultComplete: pierna consultada no verificada como Up "
                    "(sin consult_leg_answered_ts y ARI no Up) call_id=%s leg=%s",
                    unique_id,
                    consult_leg_ch,
                )
                return False

        # 1c. Revalidar + claim completing (excluye cancel) + ignore_next
        with self.state_store.lock(unique_id):
            ctx = self.state_store.get(unique_id)
            if not ctx or not ctx.consultation or not ctx.consultation.active:
                return False
            cons = ctx.consultation
            if cons.consult_leg_ch != consult_leg_ch:
                self.logger.warning(
                    "ConsultComplete: consult_leg_ch cambió durante la validación call_id=%s",
                    unique_id,
                )
                return False
            if not cons.consult_leg_answered_ts and not self._consult_leg_channel_is_up(consult_leg_ch):
                self.logger.warning(
                    "ConsultComplete: rechazo en revalidación (pierna ya no Up) call_id=%s leg=%s",
                    unique_id,
                    consult_leg_ch,
                )
                return False

            if not self._try_claim_consult_settle(ctx, CONSULT_SETTLE_COMPLETING):
                self.logger.warning(
                    "ConsultComplete: no se pudo claim settle_op=completing "
                    "(cancel u otro complete en curso) call_id=%s settle_op=%s",
                    unique_id,
                    getattr(cons, "settle_op", None),
                )
                return False
            claimed = True

            try:
                ctx.ignore_next_agent_hangup = True
            except AttributeError:
                self.logger.warning(
                    "ConsultComplete: CallContext no tiene atributo ignore_next_agent_hangup; "
                    "el hangup del agente iniciador podría gatillar cierre completo de llamada."
                )
            else:
                self.logger.info(
                    f"ConsultComplete: Marcando ignore_next_agent_hangup=True para call_id={unique_id} "
                    f"(iniciador={initiator_agent_ch})"
                )

            self.state_store.register_unsafe(unique_id, ctx)

            cons = ctx.consultation
            if not cons:
                return False
            consult_leg_ch = cons.consult_leg_ch
            main_bridge = cons.main_bridge
            initiator_agent_ch = cons.initiator_agent_ch
            consult_bridge = cons.consult_bridge
            target_agent_id = cons.target_agent_id

        try:
            # 2. Operaciones ARI fuera del lock (no modifican estado compartido)
            ari_started = True
            # Mover Agente B al Main Bridge
            if consult_leg_ch:
                self.ari.add_channel_to_bridge(main_bridge, consult_leg_ch)
            
            # Colgar Agente A
            # hangup_channel ya tiene retry logic
            hangup_result = self.ari.hangup_channel(initiator_agent_ch)
            if not hangup_result:
                self.logger.warning(
                    f"⚠️ No se pudo colgar canal de agente iniciador {initiator_agent_ch} "
                    f"después de reintentos. Continuando con la transferencia."
                )
            
            # Limpiar MOH
            try:
                self.ari.delete(f"bridges/{main_bridge}/moh")
            except Exception: pass
            
            # Destruir bridge temporal
            if consult_bridge:
                try:
                    self.ari.destroy_bridge(consult_bridge)
                except Exception: pass

            # 3. Actualizar Estado Final: exige claim completing
            with self.state_store.lock(unique_id):
                ctx = self.state_store.get(unique_id)
                if not self._consult_settle_allows(ctx, CONSULT_SETTLE_COMPLETING):
                    self.logger.warning(
                        "ConsultComplete: settle claim perdido post-ARI call_id=%s",
                        unique_id,
                    )
                    return False
                
                # Obtener TODOS los valores necesarios del contexto dentro del lock antes de actualizarlo
                # Esto garantiza que usamos valores consistentes del estado anterior a la actualización
                call_id = ctx.call_id
                id_customer = ctx.id_customer
                id_camp = ctx.id_camp
                call_type = ctx.call_type
                agent_id = ctx.agent_id  # Agente original antes de la transferencia
                target_agent_id = ctx.consultation.target_agent_id
                endpoint = ctx.consultation.target_endpoint or ""
                leg_unique_id = ctx.consultation.consult_leg_ch
                phone_number = ctx.phone_number
                main_bridge_id = ctx.bridge_id
                
                duration = finalize_current_agent_segment(ctx)

                # Actualizar estado después de obtener todos los valores necesarios
                # El nuevo agente es el B (ya en main bridge)
                initiator_ch = ctx.consultation.initiator_agent_ch
                ctx.initiator_agent_channel = initiator_ch
                ctx.uniqueid_agent = leg_unique_id
                ctx.agent_connected_channel = leg_unique_id
                ctx.agent_attempt_channel = None
                ctx.agent_id = target_agent_id
                ctx.consultation = None # Limpiar objeto consulta
                self._disarm_transfer_window_fields(ctx)
                ctx.is_transferred = True
                ctx.transfer_count += 1
                self.state_store.register_unsafe(unique_id, ctx)

            self._cancel_transfer_deadline_timer(unique_id)

            # Actualizar estado ONCALL del agente destino (B) fuera del lock
            if target_agent_id:
                self._update_agent_to_oncall(
                    agent_id=target_agent_id,
                    call_id=call_id,
                    bridge_id=main_bridge_id,
                    campaign_id=id_camp,
                    contact_number=phone_number,
                )

            # Liberar presencia del agente iniciador A (ONCALL→POSTCALL)
            if (
                self.agent_status_service
                and agent_id
                and agent_id != target_agent_id
            ):
                try:
                    self.agent_status_service.set_postcall_and_clear_fields(
                        agent_id,
                        call_id=call_id,
                    )
                except Exception:
                    self.logger.warning(
                        "consult_complete: error set_postcall agent_id=%s call_id=%s",
                        agent_id,
                        call_id,
                        exc_info=True,
                    )

            # 4. Registrar resultado de la transferencia
            # Todos los valores ya fueron obtenidos dentro del lock antes de liberarlo
            destination_type = "AGENT" if target_agent_id else "EXTERNAL"
            self._log_transfer_result(
                ctx=None,
                initiator="AGENTE",
                transfer_type="ATTENDED",
                destination_type=destination_type,
                endpoint=endpoint if destination_type == "EXTERNAL" else "",
                result="OK",
                duration_ms=0,  # La duración puede calcularse si se guarda timestamp de inicio
                leg_unique_id=leg_unique_id,
                target_agent_id=target_agent_id,
                call_id=call_id,
                id_customer=id_customer,
                id_camp=id_camp,
                call_type=call_type,
                agent_id=agent_id,
                talk_time=round(duration, 3),
            )

            return True

        except Exception as e:
            self.logger.error(f"❌ Error ConsultComplete: {e}", exc_info=True)
            if claimed and not ari_started:
                self._release_consult_settle_claim(
                    unique_id, CONSULT_SETTLE_COMPLETING
                )
            elif claimed and ari_started:
                # ARI parcial: no reabrir cancel; fail-closed de la ventana.
                self.abort_transfer_window(
                    unique_id, reason="consult_complete_ari_exception"
                )
            return False

    def consult_cancel(self, unique_id: str) -> bool:
        """
        Fase 3: Cancelar consulta. Revierte cambios y restaura estado inicial.

        Claim `settle_op=cancelling` bajo lock antes de ARI: excluye consult_complete concurrente.
        """
        claimed = False
        # 1. Claim cancelling + copiar canales
        with self.state_store.lock(unique_id):
            ctx = self.state_store.get(unique_id)
            if not ctx or not ctx.consultation or not ctx.consultation.active:
                self.logger.warning(f"ConsultCancel: No hay consulta activa para {unique_id}")
                return False

            if not self._try_claim_consult_settle(ctx, CONSULT_SETTLE_CANCELLING):
                self.logger.warning(
                    "ConsultCancel: no se pudo claim settle_op=cancelling "
                    "(complete u otro cancel en curso) call_id=%s settle_op=%s",
                    unique_id,
                    getattr(ctx.consultation, "settle_op", None),
                )
                return False
            claimed = True
            cons = ctx.consultation
            initiator_agent_ch = cons.initiator_agent_ch
            main_bridge = cons.main_bridge
            consult_leg_ch = cons.consult_leg_ch
            consult_bridge = cons.consult_bridge
            self.state_store.register_unsafe(unique_id, ctx)
            
        try:
            # 2. Operaciones ARI fuera del lock (no modifican estado compartido)
            # Mover Agente A de vuelta al bridge principal
            if initiator_agent_ch and main_bridge:
                try:
                    self.ari.add_channel_to_bridge(main_bridge, initiator_agent_ch)
                except Exception as e:
                    self.logger.error(f"Error moviendo agente A al bridge principal: {e}")
            
            # Colgar el canal del Agente B (si existe)
            if consult_leg_ch:
                # hangup_channel ya tiene retry logic, si retorna False significa que falló después de reintentos
                hangup_result = self.ari.hangup_channel(consult_leg_ch)
                if not hangup_result:
                    self.logger.warning(
                        f"⚠️ No se pudo colgar canal de consulta {consult_leg_ch} después de reintentos. "
                        f"Continuando con la cancelación."
                    )
            
            # Detener MOH
            if main_bridge:
                try:
                    self.ari.delete(f"bridges/{main_bridge}/moh")
                except Exception:
                    pass
            
            # Destruir bridge de consulta
            if consult_bridge:
                try:
                    self.ari.destroy_bridge(consult_bridge)
                except Exception as e:
                    self.logger.error(f"Error destruyendo bridge de consulta: {e}")
            
            # 3. Limpiar estado: exige claim cancelling
            with self.state_store.lock(unique_id):
                ctx = self.state_store.get(unique_id)
                if self._consult_settle_allows(ctx, CONSULT_SETTLE_CANCELLING):
                    ctx.consultation = None
                    self._disarm_transfer_window_fields(ctx)
                    self.state_store.register_unsafe(unique_id, ctx)
                else:
                    self.logger.warning(
                        "ConsultCancel: settle claim perdido post-ARI call_id=%s",
                        unique_id,
                    )
                    return False

            self._cancel_transfer_deadline_timer(unique_id)
            
            self.logger.info(f"✅ Consulta cancelada para {unique_id}")
            return True

        except Exception as e:
            self.logger.error(f"❌ Error ConsultCancel: {e}")
            if claimed:
                self.abort_transfer_window(unique_id, reason="consult_cancel_exception")
            return False

    # -------------------------------------------------------------------------
    # 4) Event Handlers (Called by Router)
    # -------------------------------------------------------------------------
    def on_transfer_target_hangup(self, channel_id: str) -> None:
        """
        Maneja el hangup del agente destino en una transferencia ciega.

        Escenario principal:
        - Llamada manual A ↔ PSTN
        - BlindToAgent a B (TransferLegStart tras add_channel_to_bridge OK, ctx.is_transferred=True)
        - Agente B (canal actual del agente) cuelga

        Regla de negocio:
        - Cuando el último agente del bridge cuelga en una transferencia ciega,
          debemos colgar también el leg PSTN y limpiar el bridge para que el
          cliente no quede "aislado" en el bridge.

        Seguridad / concurrencia:
        - Usa búsquedas por índice de canal para localizar el contexto.
        - Revalida el contexto dentro de un lock distribuido antes de actuar.
        - Ejecuta operaciones ARI fuera del lock para evitar bloqueos prolongados.
        """
        if not channel_id:
            return

        try:
            # 1) Localizar contexto inicial por canal (sin lock, solo para obtener call_id)
            ctx = self.state_store.get_by_channel(channel_id)
            if not ctx or ctx.type.value != CallType.MANUAL.value:
                # No es una llamada manual o el canal no pertenece a una llamada conocida
                self.logger.debug(
                    f"TransferTargetHangup: Canal {channel_id} no pertenece a llamada manual conocida; "
                    f"no se aplica política de transferencia ciega"
                )
                return

            call_id = ctx.call_id
            if not call_id:
                return

            # 2) Revalidar contexto dentro de un lock y capturar valores necesarios
            is_transferred = False
            is_current_agent_channel = False
            pstn_channel = None
            bridge_id = None
            recording_id = None

            with self.state_store.lock(call_id):
                fresh_ctx = self.state_store.get(call_id)
                if not fresh_ctx:
                    return

                # Verificar que el canal siga perteneciendo a este contexto usando helper común
                if not is_channel_in_context(fresh_ctx, channel_id):
                    # El canal ya no pertenece a esta llamada; evitar actuar con contexto obsoleto
                    self.logger.debug(
                        "TransferTargetHangup: Canal %s ya no está asociado a call_id=%s; "
                        "ignorando hangup para evitar usar contexto obsoleto",
                        channel_id,
                        call_id,
                    )
                    return

                # Agente activo (destino tras blind/consult) vs iniciador consultivo.
                current_agent_ch = active_agent_channel(fresh_ctx)
                initiator_agent_ch = resolve_consult_initiator_channel(fresh_ctx)

                # Flag para transferencias consultivas: ignorar el próximo hangup del agente iniciador.
                ignore_next_agent_hangup = getattr(fresh_ctx, "ignore_next_agent_hangup", False)
                is_initiator_agent_channel = bool(initiator_agent_ch and channel_id == initiator_agent_ch)

                # Si el hangup proviene del agente iniciador en una transferencia consultiva
                # y el flag indica que debemos ignorarlo, no tocar PSTN ni bridge.
                if ignore_next_agent_hangup and is_initiator_agent_channel:
                    self.logger.info(
                        "TransferTargetHangup: Ignorando hangup del agente iniciador en "
                        f"transferencia consultiva (ignore_next_agent_hangup=True, call_id={fresh_ctx.call_id}, "
                        f"channel_id={channel_id})"
                    )
                    try:
                        # Consumir el flag para que solo aplique al próximo hangup del iniciador.
                        fresh_ctx.ignore_next_agent_hangup = False
                        self.state_store.register_unsafe(call_id, fresh_ctx)
                    except Exception:
                        # Ser defensivos: si no podemos persistir el cambio, al menos no aplicar
                        # la política de TransferTargetHangup en este hangup.
                        self.logger.debug(
                            "TransferTargetHangup: No se pudo actualizar ignore_next_agent_hangup "
                            f"para call_id={call_id}. El flag podría seguir activo."
                        )
                    return

                is_transferred = getattr(fresh_ctx, "is_transferred", False)
                # Canal de agente activo consolidado (no intento).
                is_current_agent_channel = current_agent_ch == channel_id

                # Solo aplicar la regla cuando ya se completó una transferencia
                # y el hangup proviene del canal de agente "activo" en el contexto.
                if is_transferred and is_current_agent_channel:
                    pstn_channel = fresh_ctx.pstn_channel or fresh_ctx.uniqueid_pstn
                    bridge_id = fresh_ctx.bridge_id
                    recording_id = getattr(fresh_ctx, "recording_id", None)
                    self.logger.info(
                        f"📞 TransferTargetHangup: Detectado hangup de agente destino "
                        f"para call_id={fresh_ctx.call_id}, channel_id={channel_id}. "
                        f"pstn_channel={pstn_channel}, bridge_id={bridge_id}"
                    )
                else:
                    # No es un escenario de transferencia ciega con agente destino,
                    # no aplicar lógica especial.
                    self.logger.debug(
                        f"TransferTargetHangup: Hangup en canal {channel_id} para call_id={fresh_ctx.call_id} "
                        f"no cumple condiciones de transferencia ciega "
                        f"(is_transferred={is_transferred}, is_current_agent_channel={is_current_agent_channel}); "
                        f"no se colgará PSTN ni se destruirá bridge"
                    )
                    return

            # 3) Ejecutar operaciones ARI fuera del lock
            # 3.1 Colgar leg PSTN si existe
            if pstn_channel and pstn_channel.strip():
                try:
                    hangup_result = self.ari.hangup_channel(pstn_channel)
                    if hangup_result:
                        self.logger.info(
                            f"✅ TransferTargetHangup: PSTN leg {pstn_channel} colgado "
                            f"tras hangup de agente destino {channel_id} (call_id={call_id})"
                        )
                    else:
                        # Puede retornar False si el canal ya no existe (404)
                        self.logger.debug(
                            f"⚠️ TransferTargetHangup: hangup_channel retornó False para "
                            f"PSTN leg {pstn_channel} (puede que ya no exista) "
                            f"(call_id={call_id})"
                        )
                except Exception as e:
                    self.logger.error(
                        f"❌ TransferTargetHangup: Error al colgar PSTN leg {pstn_channel} "
                        f"para call_id={call_id}: {e}",
                        exc_info=True,
                    )

            # 3.2 Stop recording ANTES de destroy (fuerza RecordingFinished → upload)
            if bridge_id and bridge_id.strip():
                self._stop_active_recording(
                    call_id=call_id,
                    bridge_id=bridge_id,
                    recording_id=recording_id,
                )

            # 3.3 Destruir bridge si hay identificador disponible
            if bridge_id and bridge_id.strip():
                try:
                    destroy_result = self.ari.destroy_bridge(bridge_id)
                    if destroy_result:
                        self.logger.info(
                            f"✅ TransferTargetHangup: Bridge {bridge_id} destruido "
                            f"tras hangup de agente destino (call_id={call_id})"
                        )
                    else:
                        self.logger.debug(
                            f"⚠️ TransferTargetHangup: destroy_bridge retornó False para "
                            f"bridge {bridge_id} (puede que ya no exista) "
                            f"(call_id={call_id})"
                        )
                except Exception as e:
                    self.logger.error(
                        f"❌ TransferTargetHangup: Error crítico al destruir bridge {bridge_id} "
                        f"para call_id={call_id}: {e}",
                        exc_info=True,
                    )

        except Exception as e:
            # No propagar excepción al router; solo loggear para debugging.
            self.logger.error(
                f"❌ TransferTargetHangup: Error general manejando hangup de canal {channel_id}: {e}",
                exc_info=True,
            )

    def on_transfer_leg_start(self, channel_id: str, args: Dict[str, str]) -> None:
        """
        Maneja el inicio de la nueva pierna en una Blind Transfer.
        Trigger: StasisStart con transfer_target:true
        
        Args:
            args: Debe contener 'customer_id' que normalmente es call_id (preferido),
                 pero puede ser channel_id para compatibilidad. Este valor se pasa
                 desde _originate_transfer_leg() donde cust_ch normalmente es ctx.call_id.
        
        Estrategia de búsqueda robusta (en orden de preferencia):
        1. Búsqueda directa por call_id (más eficiente y estable)
        2. Búsqueda por canal usando índice secundario
        3. Extracción de call_id desde variables del canal (OMLUNIQUEID)
        4. Búsqueda por bridge_id si está disponible en args
        
        VENTANAS DE TIEMPO CRÍTICAS:
        1. Líneas 1083-1120: Búsqueda de contexto sin lock.
           - Riesgo: Múltiples threads pueden buscar el contexto simultáneamente usando diferentes estrategias.
             El contexto puede cambiar durante la búsqueda (por ejemplo, si se elimina o modifica).
           - Mitigación: Se recarga el contexto dentro del lock después de encontrarlo (línea 1124).
           - Impacto: MEDIO - Si el contexto se elimina durante la búsqueda, se detecta al recargar dentro
             del lock. Sin embargo, hay una ventana donde se puede usar un contexto obsoleto.
        
        2. Líneas 1153-1161: Entre actualizar el estado y agregar el canal al bridge.
           - Riesgo: El estado ya refleja el nuevo intento pero el canal aún no está físicamente
             en el bridge. Otros threads pueden leer agent_attempt_channel antes de la consolidación.
           - Mitigación: Se mantiene transfer_in_progress=True hasta que la operación ARI sea exitosa
             (línea 1141), reduciendo la ventana de inconsistencia.
           - Impacto: MEDIO - Otros threads pueden ver agent_attempt_channel antes de que el canal
             esté en el bridge, pero el flag transfer_in_progress indica que la operación aún está en progreso.
        
        3. Líneas 1161-1172: Entre agregar el canal al bridge y marcar transfer_in_progress=False.
           - Riesgo: El canal ya está físicamente en el bridge pero el estado aún indica transfer_in_progress=True.
             Otros threads pueden intentar iniciar una nueva transferencia pensando que la anterior aún está
             en progreso, aunque físicamente ya se completó.
           - Mitigación: Se verifica el estado dentro del lock antes de marcar como completada (línea 1170),
             asegurando que el estado no haya cambiado durante la operación ARI.
           - Impacto: BAJO - La ventana es corta y se verifica el estado antes de actualizar.
        
        4. Líneas 1180-1202: Entre fallo de operación ARI y rollback del estado.
           - Riesgo: Si falla add_channel_to_bridge, hay una ventana donde el estado puede quedar inconsistente
             (agent_attempt_channel pero el canal no está en el bridge) antes de que se ejecute el rollback.
           - Mitigación: El rollback se ejecuta inmediatamente dentro de un lock, limpiando el intento
             y verificando que el estado no haya cambiado (línea 1189).
           - Impacto: BAJO - El rollback es rápido y restaura el estado correctamente.
        
        5. Líneas 1204-1236: Entre completar la transferencia y actualizar el estado del agente.
           - Riesgo: La transferencia está completa pero el estado del agente aún no se actualiza. Si el
             canal no está "Up" aún, el estado se actualizará más tarde, pero hay una ventana donde el
             agente puede no estar marcado como ONCALL aunque la transferencia se completó.
           - Mitigación: Se verifica el estado del canal y se actualiza inmediatamente si está "Up", o se
             espera al evento ChannelStateChange.
           - Impacto: BAJO - El estado se actualiza tan pronto como el canal está disponible.
        
        6. Líneas 1243-1251: Entre completar la transferencia y colgar el agente anterior.
           - Riesgo: El nuevo agente ya está en el bridge pero el agente anterior aún no se ha colgado.
             Durante esta ventana, ambos agentes pueden estar técnicamente asociados con la llamada.
           - Mitigación: El hangup se ejecuta inmediatamente después de completar la transferencia. El flag
             transfer_in_progress ya está en False, indicando que la transferencia se completó.
           - Impacto: BAJO - La ventana es corta y el hangup es una operación rápida.
        """
        customer_id = args.get('customer_id')
        if not customer_id:
            self.logger.error(f"❌ TransferLegStart: No se recibió customer_id para canal {channel_id}")
            return # No podemos vincular

        # Estrategia de búsqueda robusta (sin usar get_all()):
        # Extraer call_id inmediatamente después de encontrar el contexto para minimizar
        # la ventana de tiempo donde el contexto puede cambiar antes de adquirir el lock.
        call_id = None
        
        # 1. Primero intentar buscar por call_id directamente (más eficiente y estable)
        ctx = self.state_store.get(customer_id)
        if ctx:
            call_id = ctx.call_id
            self.logger.debug(f"TransferLegStart: Contexto encontrado por call_id directo: {customer_id}")
        else:
            # 2. Si no encuentra, intentar buscar por canal usando índice secundario
            ctx = self.state_store.get_by_channel(customer_id)
            if ctx:
                call_id = ctx.call_id
                self.logger.debug(f"TransferLegStart: Contexto encontrado por índice de canal: {customer_id}")
        
        # 3. Si aún no encuentra, intentar extraer call_id desde variables del canal
        if not call_id:
            try:
                # Intentar obtener call_id desde variable OMLUNIQUEID del canal
                oml_uniqueid = self.ari.get_channel_variable(channel_id, "OMLUNIQUEID")
                if oml_uniqueid:
                    ctx = self.state_store.get(oml_uniqueid)
                    if ctx:
                        call_id = ctx.call_id
                        self.logger.debug(f"TransferLegStart: Contexto encontrado por OMLUNIQUEID del canal: {oml_uniqueid}")
            except Exception as e:
                self.logger.debug(f"TransferLegStart: No se pudo obtener OMLUNIQUEID del canal {channel_id}: {e}")
        
        # 4. Si aún no encuentra, intentar buscar por bridge_id si está disponible
        if not call_id:
            bridge_id = args.get('bridge_id')
            if bridge_id:
                ctx = self.state_store.get_by_bridge_id(bridge_id)
                if ctx:
                    call_id = ctx.call_id
                    self.logger.debug(f"TransferLegStart: Contexto encontrado por bridge_id: {bridge_id}")
        
        if not call_id:
            self.logger.error(
                f"❌ TransferLegStart: Contexto no encontrado para cliente {customer_id} "
                f"(canal: {channel_id}). Estrategias de búsqueda agotadas. "
                f"Verificar que los índices secundarios estén actualizados."
            )
            return

        # Adquirir lock usando el call_id extraído inmediatamente después de la búsqueda
        # para minimizar la ventana de tiempo donde el contexto puede cambiar
        early_abort_reason: Optional[str] = None
        with self.state_store.lock(call_id):
            # Recargar contexto dentro del lock para evitar usar datos obsoletos
            ctx = self.state_store.get(call_id)
            if not ctx:
                return

            self.logger.info(f"⚡ Procesando TransferLegStart para {ctx.call_id} (Nuevo Agente/Destino: {channel_id})")

            # ✅ Protección adicional: no completar transferencia sobre contextos ya terminados
            # o sin leg PSTN válido. Esto previene que una pierna de transferencia tardía
            # "reviva" una llamada que ya fue cerrada por _process_call_end() (por ejemplo,
            # por hangup del PSTN durante Ringing).
            if getattr(ctx, "call_ended", False):
                self.logger.warning(
                    "TransferLegStart: Contexto ya marcado como call_ended=True para "
                    f"call_id={ctx.call_id}. Ignorando pierna de transferencia tardía "
                    f"channel_id={channel_id}"
                )
                if getattr(ctx, "transfer_in_progress", False):
                    early_abort_reason = "transfer_leg_after_call_ended"
                else:
                    return

            # Para llamadas manuales, si no hay ningún identificador de leg PSTN asociado
            # consideramos que el PSTN ya no existe y no debemos completar la transferencia.
            elif (
                ctx.type == CallType.MANUAL
                and not (ctx.pstn_channel or ctx.uniqueid_pstn)
            ):
                self.logger.warning(
                    "TransferLegStart: Contexto sin leg PSTN activo para llamada manual "
                    f"call_id={ctx.call_id}. Ignorando pierna de transferencia tardía "
                    f"channel_id={channel_id}"
                )
                if getattr(ctx, "transfer_in_progress", False):
                    early_abort_reason = "transfer_leg_manual_without_pstn"
                else:
                    return

            # Verificar que la transferencia sigue en progreso
            elif not ctx.transfer_in_progress:
                self.logger.warning(f"TransferLegStart: Transferencia ya no está en progreso para {ctx.call_id}")
                return

            if early_abort_reason:
                pass  # abort fuera del lock
            else:
                # 3. Actualizar Estado (dentro del lock para atomicidad)
                # IMPORTANTE: Mantener transfer_in_progress = True hasta que la operación ARI
                # sea exitosa para reducir la ventana de inconsistencia. Esto previene que
                # otros threads lean un estado inconsistente antes de que la operación ARI se complete.
                old_agent = active_agent_channel(ctx)
                old_agent_id = ctx.agent_id
                # Nuevo leg entra como intento; el agente previo sigue en agent_connected_channel hasta el bridge OK.
                ctx.agent_attempt_channel = channel_id
                # NO marcar transfer_in_progress = False todavía - se marcará después de operación ARI exitosa
                # finalize_current_agent_segment / is_transferred / transfer_count solo tras add_channel_to_bridge OK

                # Guardar valores necesarios para usar fuera del lock
                bridge_id = ctx.bridge_id
                call_id = ctx.call_id
                campaign_id = ctx.id_camp
                phone_number = ctx.phone_number
                target_agent_id = ctx.target_agent_id  # Copiar target_agent_id dentro del lock
                
                self.state_store.register_unsafe(call_id, ctx)

        if early_abort_reason:
            self.abort_transfer_window(
                call_id,
                reason=early_abort_reason,
                hangup_channels=[channel_id] if channel_id else None,
            )
            return

        # Operaciones ARI fuera del lock para minimizar tiempo de bloqueo
        try:
            # 1. Stops MOH
            self.ari.delete(f"bridges/{bridge_id}/moh")
        except Exception: pass

        bridge_committed = False
        try:
            # 2. Agregar nuevo canal al Bridge (operación crítica)
            self.ari.add_channel_to_bridge(bridge_id, channel_id)
            
            # 3. Solo después de que la operación ARI sea exitosa, marcar transferencia como completada
            # Esto reduce la ventana de inconsistencia: el estado solo refleja éxito cuando
            # la operación física realmente se completó
            with self.state_store.lock(call_id):
                ctx = self.state_store.get(call_id)
                if ctx:
                    # Verificar que el estado no haya cambiado (otro thread podría haber cancelado)
                    if ctx.transfer_in_progress and ctx.agent_attempt_channel == channel_id:
                        finalize_current_agent_segment(ctx)
                        ctx.agent_connected_channel = channel_id
                        ctx.agent_attempt_channel = None
                        if ctx.target_agent_id is not None:
                            ctx.agent_id = ctx.target_agent_id
                        self._disarm_transfer_window_fields(ctx)
                        ctx.transfer_count += 1
                        ctx.is_transferred = True
                        self.state_store.register_unsafe(call_id, ctx)
                        bridge_committed = True
                    else:
                        # El estado cambió, posiblemente cancelado por otro thread
                        self.logger.warning(
                            f"TransferLegStart: Estado cambió durante operación ARI para {call_id}. "
                            f"transfer_in_progress={ctx.transfer_in_progress}, "
                            f"agent_attempt_channel={ctx.agent_attempt_channel}, "
                            f"agent_connected_channel={ctx.agent_connected_channel}"
                        )
                        
        except Exception as e:
            self.logger.error(f"Error agregando canal {channel_id} al bridge {bridge_id}: {e}")
            self._report_blind_transfer_bridge_failed(call_id, channel_id, str(e))
            # Si falla esto, la transferencia falló. Rollback del estado
            with self.state_store.lock(call_id):
                ctx = self.state_store.get(call_id)
                if ctx:
                    # Verificar que el estado no haya cambiado antes de hacer rollback
                    if ctx.transfer_in_progress and ctx.agent_attempt_channel == channel_id:
                        ctx.agent_attempt_channel = None
                        ctx.agent_id = old_agent_id
                        # agent_connected_channel sigue siendo el agente previo (no se tocó)
                        self.state_store.register_unsafe(call_id, ctx)
                        self.logger.info(
                            f"Rollback completado para {call_id}: intento de transferencia descartado; "
                            f"connected={ctx.agent_connected_channel}"
                        )
                    else:
                        # El estado cambió, posiblemente manejado por otro thread
                        self.logger.warning(
                            f"Rollback omitido para {call_id}: estado ya cambió. "
                            f"transfer_in_progress={ctx.transfer_in_progress}, "
                            f"agent_attempt_channel={ctx.agent_attempt_channel}, "
                            f"agent_connected_channel={ctx.agent_connected_channel}"
                        )
            return

        if bridge_committed:
            self._cancel_transfer_deadline_timer(call_id)
            self._blind_transfer_maybe_report_ok_after_bridge(call_id, channel_id)

        # 4. Actualizar estado del agente a ONCALL si el canal está "Up"
        # Obtener target_agent_id desde el valor copiado o desde variables del canal (fallback)
        target_agent_id = self._get_target_agent_id_with_fallback(channel_id, target_agent_id)
        
        # Verificar si el canal está "Up" y actualizar estado del agente
        if self.agent_status_service and target_agent_id:
            try:
                channel_details = self.ari.get_channel_details(channel_id)
                if channel_details and channel_details.get('state') == 'Up':
                    # El canal está "Up", actualizar inmediatamente el estado del agente a ONCALL
                    self._update_agent_to_oncall(
                        agent_id=target_agent_id,
                        call_id=call_id,
                        bridge_id=bridge_id,
                        campaign_id=campaign_id,
                        contact_number=phone_number
                    )
                    self.logger.info(
                        f"✅ TransferLegStart: Estado del agente {target_agent_id} "
                        f"actualizado a ONCALL (canal {channel_id} está Up)"
                    )
                    # Marcar agent_answered_ts para la pierna de transferencia si aún no existe
                    try:
                        with self.state_store.lock(call_id):
                            ctx = self.state_store.get(call_id)
                            if ctx and ctx.agent_connected_channel == channel_id and not ctx.agent_answered_ts:
                                ctx.agent_answered_ts = datetime.now().isoformat()
                                self.state_store.register_unsafe(call_id, ctx)
                                self.logger.debug(
                                    f"📞 TransferLegStart: agent_answered_ts marcado para "
                                    f"call_id={call_id}, channel_id={channel_id}"
                                )
                    except Exception as ts_err:
                        self.logger.warning(
                            f"TransferLegStart: Error marcando agent_answered_ts para call_id={call_id}: {ts_err}",
                            exc_info=True
                        )
                else:
                    # El canal no está "Up" aún, el estado se actualizará cuando llegue ChannelStateChange
                    channel_state = channel_details.get('state') if channel_details else 'unknown'
                    self.logger.debug(
                        f"TransferLegStart: Canal {channel_id} en estado '{channel_state}', "
                        f"el estado del agente se actualizará cuando el canal cambie a 'Up'"
                    )
            except Exception as e:
                self.logger.warning(
                    f"TransferLegStart: Error verificando estado del canal o actualizando agente: {e}",
                    exc_info=True
                )
        elif not target_agent_id:
            self.logger.warning(
                f"TransferLegStart: No se pudo obtener target_agent_id para actualizar estado del agente "
                f"(call_id={call_id}, channel_id={channel_id})"
            )

        # 5. Colgar agente anterior si sigue vivo y liberar su presencia
        if old_agent:
            # hangup_channel ya tiene retry logic, si retorna False significa que falló después de reintentos
            hangup_result = self.ari.hangup_channel(old_agent)
            if not hangup_result:
                self.logger.warning(
                    f"⚠️ No se pudo colgar canal de agente anterior {old_agent} después de reintentos. "
                    f"Continuando con la transferencia."
                )
        if (
            self.agent_status_service
            and old_agent_id
            and old_agent_id != target_agent_id
        ):
            try:
                self.agent_status_service.set_postcall_and_clear_fields(
                    old_agent_id,
                    call_id=call_id,
                )
            except Exception:
                self.logger.warning(
                    "on_transfer_leg_start: error set_postcall old_agent_id=%s call_id=%s",
                    old_agent_id,
                    call_id,
                    exc_info=True,
                )

        self.logger.info(f"✅ Blind Transfer completada para {call_id}")


    def on_consult_leg_start(self, channel_id: str, args: Dict[str, str]) -> None:
        """
        Maneja el inicio de la pierna consultada (Agente B).
        Trigger: StasisStart con consult_leg:true
        
        VENTANAS DE TIEMPO CRÍTICAS:
        1. Líneas 1312-1317: Entre leer el consult_bridge_id y agregar el canal al bridge.
           - Riesgo: El estado puede cambiar durante la operación ARI. Por ejemplo, otro thread podría
             cancelar la consulta (consult_cancel) mientras se agrega el canal al bridge, causando que
             se agregue un canal a un bridge que está siendo destruido.
           - Mitigación: Ninguna verificación post-operación. Si la consulta se cancela concurrentemente,
             el canal puede agregarse a un bridge que luego se destruye.
           - Impacto: MEDIO - Puede causar errores en ARI si el bridge se destruye mientras se agrega
             el canal, aunque ARI maneja estos casos generalmente sin problemas.
        """
        # args tiene customer_id que es el uniqueid de la llamada principal (call_id)
        # En consult_start pasamos customer_id:{unique_id}
        
        call_id = args.get('customer_id') 
        if not call_id:
            self.logger.error(f"❌ ConsultLegStart: No se recibió customer_id (call_id)")
            return

        with self.state_store.lock(call_id):
            ctx = self.state_store.get(call_id)
            if not ctx or not ctx.consultation:
                self.logger.warning(f"ConsultLegStart: Contexto o consulta inválida para {call_id}")
                return
            
            self.logger.info(f"⚡ Procesando ConsultLegStart para {call_id}. Canal Consult: {channel_id}")

            # Guardar referencia confirmada
            ctx.consultation.consult_leg_ch = channel_id
            self.state_store.register_unsafe(call_id, ctx)
            # Guardar consult_bridge para usar fuera del lock
            consult_bridge_id = ctx.consultation.consult_bridge

        # Operación ARI fuera del lock para minimizar tiempo de bloqueo
        if consult_bridge_id:
            try:
                self.ari.add_channel_to_bridge(consult_bridge_id, channel_id)
            except Exception as e:
                self.logger.error(f"Error uniendo consult leg {channel_id} a bridge {consult_bridge_id}: {e}")
