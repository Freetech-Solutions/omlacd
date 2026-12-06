"""
Servicio para gestionar acciones de llamadas telefónicas.

Este módulo centraliza la lógica de marcado y distribución de llamadas,
eliminando el conocimiento de detalles de Asterisk (endpoints PJSIP, formatos
de appArgs, etc.) de los handlers.

Incluye la lógica de decisión de tipos de llamada (dial to agent vs dial to PSTN),
validación de idempotencia y validación de rutas para el comando 'dial'.
"""

import json
import logging
import re
import time
import uuid
from datetime import datetime
from typing import Optional, Dict, Any, TYPE_CHECKING

from ari_manager import ARI
from config import settings
from log_config import set_log_call_id, reset_log_call_id
from state import CallRegistry
from constants import ChannelType, ProtocolPrefix, CallType, RedisKeys
from utils import build_oml_sip_headers, build_dynamic_sip_headers_from_env
from metadata_utils import build_app_args
from idempotency import (
    check_command_idempotency,
    generate_legacy_command_id,
)
from services.blacklist import is_phone_blacklisted
from services.route_validator import RouteValidator, resolve_pstn_originate_timeout

SAFE_PSTN_NUMBER_RE = re.compile(r'^\+?[0-9*#]{1,32}$')


def is_valid_pstn_number(number: Any) -> bool:
    """Valida que un número PSTN no contenga metacaracteres SIP/Asterisk."""
    if not isinstance(number, str):
        return False
    return bool(SAFE_PSTN_NUMBER_RE.match(number))

if TYPE_CHECKING:
    from services.agent_status_service import AgentStatusService
    from services.pending_dial_metadata import PendingDialMetadataStore
    from services.pstn_ring_timer import PstnRingTimerService


class CallActionService:
    """
    Servicio que encapsula la lógica de acciones de llamadas telefónicas.
    
    Centraliza la construcción de endpoints, appArgs y llamadas a ARI,
    permitiendo que los handlers trabajen con conceptos de alto nivel
    sin conocer detalles de implementación de Asterisk.
    
    Responsable de la decisión de tipo de marcado (agente vs PSTN),
    idempotencia y validación de rutas para el comando 'dial'.
    """
    
    def __init__(
        self,
        ari_client: ARI,
        config: Any,
        state_store: Optional[CallRegistry] = None,
        redis_client: Optional[Any] = None,
        agent_status_service: Optional["AgentStatusService"] = None,
        route_validator: Optional[RouteValidator] = None,
        pending_dial_store: Optional["PendingDialMetadataStore"] = None,
        reporter: Optional[Any] = None,  # ACDReporter para registrar NONDIALPLAN en interactions_summary
        pstn_ring_timer: Optional["PstnRingTimerService"] = None,
    ):
        """
        Inicializa el servicio de acciones de llamadas.

        Args:
            ari_client: Instancia de ARI para interactuar con Asterisk
            config: Instancia de settings (desde config.py)
            state_store: Instancia de CallRegistry (opcional, para futuras mejoras)
            redis_client: Cliente Redis para idempotencia (opcional)
            agent_status_service: Servicio de estado de agentes para dial to agent (opcional)
            route_validator: Validador de rutas para campañas (opcional)
            pending_dial_store: Store para metadata de canales originados (Dial events legacy)
            reporter: Reporter para registrar NONDIALPLAN en interactions_summary (opcional)
            pstn_ring_timer: Timer de RINGTIME de negocio para originaciones PSTN (opcional)
        """
        self.ari_client = ari_client
        self.config = config
        self.state_store = state_store
        self.redis_client = redis_client
        self.agent_status_service = agent_status_service
        self.route_validator = route_validator
        self.pending_dial_store = pending_dial_store
        self.reporter = reporter
        self.pstn_ring_timer = pstn_ring_timer
        self.logger = logging.getLogger(__name__)

    def execute_dial_command(self, payload: Dict[str, Any]) -> None:
        """
        Ejecuta un comando de marcado 'dial' de alto nivel.
        
        Encapsula la decisión de si originar hacia un agente (click-to-call)
        o directamente hacia PSTN (legacy), incluyendo:
        - Verificación de idempotencia
        - Validación de rutas (cuando aplica campaña)
        - Construcción de metadata y llamada a dial_pstn o dial_agent_with_headers.
        
        Expected payload:
          - number: Teléfono a marcar (requerido)
          - campaign_id: ID campaña
          - contact_id: ID contacto
          - agent_id: ID agente (opcional; si está presente se marca primero al agente)
          - attributes: Metadata adicional
        """
        number = payload.get('number')
        campaign_id = payload.get('campaign_id')
        contact_id = payload.get('contact_id')
        agent_id = payload.get('agent_id')
        trace_id = f"dial:{campaign_id or ''}:{contact_id or ''}" or 'dial'
        token = set_log_call_id(trace_id)
        try:
            if not number:
                self.logger.error("Missing number in dial command")
                return

            if agent_id:
                self._execute_dial_to_agent(
                    payload=payload,
                    number=number,
                    campaign_id=campaign_id,
                    contact_id=contact_id,
                    agent_id=agent_id,
                )
            else:
                self._execute_dial_pstn_legacy(
                    payload=payload,
                    number=number,
                    campaign_id=campaign_id,
                    contact_id=contact_id,
                )
        finally:
            reset_log_call_id(token)

    def _execute_dial_pstn_legacy(
        self,
        payload: Dict[str, Any],
        number: str,
        campaign_id: Any,
        contact_id: Any,
    ) -> None:
        """
        Ejecuta marcado legacy: directamente hacia PSTN (dialer progresivo).
        Verifica idempotencia, valida ruta si hay campaña y obtiene troncal desde Redis.
        """
        redis_client = self.redis_client or (getattr(self.state_store, "redis", None) if self.state_store else None)
        command_id = generate_legacy_command_id(None, number, campaign_id, contact_id)
        if check_command_idempotency(
            redis_client,
            command_id,
            state_store=None,
            callid=None,
            log=self.logger,
        ):
            return

        # Validar ruta y obtener troncal SIP desde Redis (OML:CAMP → OML:OUTR → OML:TRUNK)
        external_sip_trunk = None
        prepend = ""
        effective_route_id = None
        if campaign_id and int(campaign_id) > 0 and redis_client:
            route_validator = self.route_validator or RouteValidator(redis_client=redis_client)
            valid, prepend, effective_route_id = route_validator.validate_route(number, campaign_id)
            if not valid:
                self.logger.warning(f"Route validation failed for {number} in campaign {campaign_id} (progressive dial)")
                if self.reporter:
                    try:
                        end_iso = datetime.now().astimezone().isoformat()
                        uniqueid = f"{int(time.time())}.{contact_id}"
                        call_data = {
                            "callid": uniqueid,
                            "id_camp": campaign_id,
                            "id_customer": contact_id,
                            "phone_number": number,
                            "tel_customer": number,
                            "call_type": CallType.DIALER_ID,
                            "ts_start_iso": end_iso,
                            "ts_answer_iso": None,
                        }
                        self.reporter.log_segment_end(
                            call_data=call_data,
                            event_final="NONDIALPLAN",
                            is_transfer=False,
                            quien_corto=0,
                            uniqueid=uniqueid,
                            callid=uniqueid,
                            end_iso=end_iso,
                            bridge_wait_time=0.0,
                            duracion_llamada=0.0,
                            bot_duration=0.0,
                            agent_duration=0.0,
                            channel_leg="PSTN",
                            channel_leg_id=uniqueid,
                            channel_leg_name=uniqueid,
                            channel_leg_start_ts=end_iso,
                            channel_leg_answer_ts=None,
                            channel_leg_end_ts=end_iso,
                        )
                    except Exception:
                        self.logger.exception(
                            "Error reportando NONDIALPLAN para _execute_dial_pstn_legacy (number=%s, campaign_id=%s)",
                            number, campaign_id,
                        )
                return
            external_sip_trunk = route_validator.get_sip_trunk(
                campaign_id,
                override_route_id=effective_route_id,
            )
            if not external_sip_trunk:
                self.logger.warning(
                    "Progressive dial: no se encontró troncal SIP para campaña %s (OML:OUTR/OML:TRUNK). "
                    "Se usará SIP_TRUNK de configuración si está definido.",
                    campaign_id,
                )

        number_to_dial = (prepend or "") + number

        # call_type=2 (DIALER) y progressive=1 para que el router en StasisStart
        # enrute a ProgressiveCampaignHandler y no a InboundCallHandler (call_type=3).
        metadata = {
            'id_camp': campaign_id,
            'id_customer': contact_id,
            'tel_customer': number,
            'id_agent': payload.get('agent_id'),
            'channel_type': 'to_pstn',
            'call_type': CallType.DIALER_ID,  # 2 = dialer progressive (reporting / acd-log-processor)
            'progressive': 1,  # Marcador para router: StasisStart → ProgressiveCampaignHandler
        }
        if effective_route_id:
            metadata['effective_route_id'] = effective_route_id
        attributes = payload.get('attributes', {})
        if isinstance(attributes, dict):
            metadata.update(attributes)
        # Mantener call_type=2 y progressive=1 para dialer progresivo (no permitir override).
        metadata['call_type'] = CallType.DIALER_ID
        metadata['progressive'] = 1

        attempt_timeout = payload.get('attempt_timeout')
        if not attempt_timeout and isinstance(payload.get('metadata'), dict):
            attempt_timeout = payload['metadata'].get('attempt_timeout')

        # Precedencia: attempt_timeout explícito > RINGTIME de OUTR > DEFAULT (en dial_pstn).
        # RINGTIME solo alimenta el timeout ARI; no se inyecta en metadata/reportes.
        route_validator = self.route_validator or (
            RouteValidator(redis_client=redis_client) if redis_client else None
        )
        timeout_value = resolve_pstn_originate_timeout(
            attempt_timeout, effective_route_id, route_validator
        )

        try:
            self.logger.info(f"Executing dial_pstn via CallService for {number_to_dial}")
            self.dial_pstn(
                number=number_to_dial,
                related_call_id=None,
                metadata=metadata,
                external_sip_trunk=external_sip_trunk,
                timeout=timeout_value,
            )
        except Exception as e:
            self.logger.error(f"Error executing dial command: {e}", exc_info=True)

    def _execute_dial_to_agent(
        self,
        payload: Dict[str, Any],
        number: str,
        campaign_id: Any,
        contact_id: Any,
        agent_id: Any,
    ) -> None:
        """
        Ejecuta marcado hacia agente (click-to-call).
        Verifica idempotencia, obtiene SIP del agente, valida ruta si campaign_id > 0,
        construye metadata y llama a dial_agent_with_headers.
        """
        if not self.agent_status_service:
            self.logger.error("AgentStatusService not available for dial command to agent")
            return

        callid = f"{int(time.time())}.{agent_id}"
        redis_client = self.redis_client or (getattr(self.state_store, "redis", None) if self.state_store else None)
        command_id = generate_legacy_command_id(agent_id, number, campaign_id, contact_id)
        if check_command_idempotency(
            redis_client,
            command_id,
            state_store=self.state_store,
            callid=callid,
            log=self.logger,
        ):
            return

        sip_agente = self.agent_status_service.get_sip(str(agent_id))
        if not sip_agente:
            self.logger.error(f"Could not get SIP for agent {agent_id}")
            return

        external_sip_trunk = None
        prepend = ""
        effective_route_id = None
        if campaign_id and int(campaign_id) > 0:
            if not redis_client:
                self.logger.error("Redis client not available for route validation")
                return
            route_validator = self.route_validator or RouteValidator(redis_client=redis_client)
            valid, prepend, effective_route_id = route_validator.validate_route(number, campaign_id)
            if not valid:
                self.logger.warning(f"Route validation failed for {number} in campaign {campaign_id}")
                if self.reporter:
                    try:
                        end_iso = datetime.now().astimezone().isoformat()
                        call_data = {
                            "callid": callid,
                            "id_camp": campaign_id,
                            "id_customer": contact_id,
                            "phone_number": number,
                            "tel_customer": number,
                            "call_type": CallType.MANUAL_ID,
                            "ts_start_iso": end_iso,
                            "ts_answer_iso": None,
                        }
                        self.reporter.log_segment_end(
                            call_data=call_data,
                            event_final="NONDIALPLAN",
                            is_transfer=False,
                            quien_corto=0,
                            uniqueid=callid,
                            callid=callid,
                            end_iso=end_iso,
                            bridge_wait_time=0.0,
                            duracion_llamada=0.0,
                            bot_duration=0.0,
                            agent_duration=0.0,
                            channel_leg="OTHER",
                            channel_leg_id=callid,
                            channel_leg_name=callid,
                            channel_leg_start_ts=end_iso,
                            channel_leg_answer_ts=None,
                            channel_leg_end_ts=end_iso,
                        )
                    except Exception:
                        self.logger.exception(
                            "Error reportando NONDIALPLAN para _execute_dial_to_agent (number=%s, campaign_id=%s)",
                            number, campaign_id,
                        )
                return
            external_sip_trunk = route_validator.get_sip_trunk(
                campaign_id,
                override_route_id=effective_route_id,
            )
            prepend = prepend or ""

        metadata = {
            'id_camp': campaign_id,
            'id_customer': contact_id,
            'tel_customer': number,
            'id_agent': agent_id,
            'call_type': CallType.MANUAL_ID,
            'callid': callid,
            'channel_type': ChannelType.TO_AGENT.value,
            'command_id': command_id,
        }
        if campaign_id and int(campaign_id) > 0:
            metadata['outbound_prepend'] = prepend
        if effective_route_id:
            metadata['effective_route_id'] = effective_route_id
        if external_sip_trunk:
            metadata['external_sip_trunk'] = external_sip_trunk

        attempt_timeout = payload.get('attempt_timeout')
        if not attempt_timeout and isinstance(payload.get('metadata'), dict):
            attempt_timeout = payload['metadata'].get('attempt_timeout')
        if attempt_timeout:
            metadata['attempt_timeout'] = attempt_timeout

        attributes = payload.get('attributes', {})
        if isinstance(attributes, dict):
            excluded_keys = {
                'id_camp', 'id_customer', 'tel_customer', 'id_agent',
                'call_type', 'callid', 'channel_type', 'external_sip_trunk',
                'attempt_timeout', 'phone_number', 'agent_id', 'command_id',
            }
            for key, value in attributes.items():
                if value is not None and key not in excluded_keys:
                    metadata[key] = value
        if isinstance(payload.get('metadata'), dict):
            excluded_keys = {
                'id_camp', 'id_customer', 'tel_customer', 'id_agent',
                'call_type', 'callid', 'channel_type', 'external_sip_trunk',
                'attempt_timeout', 'phone_number', 'agent_id', 'command_id',
            }
            for key, value in payload['metadata'].items():
                if value is not None and key not in excluded_keys:
                    metadata[key] = value

        try:
            self.logger.info(
                f"Originando llamada hacia agente {agent_id} (sip={sip_agente}, "
                f"campaign_id={campaign_id}, contact_id={contact_id}, number={number}, callid={callid})"
            )
            agent_channel_id = self.dial_agent_with_headers(
                agent_sip=sip_agente,
                related_call_id="",
                metadata=metadata,
                webrtc_trunk=settings.WEBRTC_TRUNK,
                timeout=attempt_timeout if attempt_timeout else settings.DEFAULT_ORIGINATE_TIMEOUT,
            )
            if agent_channel_id:
                self.logger.info(f"✅ Llamada originada exitosamente hacia agente: agent_channel_id={agent_channel_id}")
            else:
                self.logger.error(f"❌ Error al originar llamada hacia agente {agent_id}")
        except Exception as e:
            self.logger.error(f"Error executing dial command to agent: {e}", exc_info=True)

    def dial_pstn(
        self,
        number: str,
        related_call_id: str,
        metadata: Dict[str, Any],
        external_sip_trunk: Optional[str] = None,
        timeout: Optional[int] = None,
        early_media: bool = False,
    ) -> Optional[str]:
        """
        Origina una llamada hacia PSTN.
        
        Construye el endpoint PSTN usando el trunk SIP configurado,
        construye appArgs con la metadata proporcionada y llama a
        ari_client.originate_channel() para crear el canal.
        
        Args:
            number: Número de teléfono del cliente
            related_call_id: ID de la llamada relacionada (call_id o bridge_id)
            metadata: Diccionario con metadata de la llamada. Debe incluir:
                - id_camp: ID de la campaña
                - id_customer: ID del cliente
                - tel_customer: Teléfono del cliente
                - id_agent: ID del agente
                - bridge_id: ID del bridge (opcional)
                - call_type: Tipo de llamada (opcional)
                - channel_type: Tipo de canal (opcional, default: 'to_pstn')
            external_sip_trunk: Nombre del trunk SIP externo a usar (opcional).
                Si no se proporciona, se usa config.SIP_TRUNK como fallback.
            timeout: Timeout en segundos para el intento de llamada (opcional).
                Si no se proporciona, se usa 30 como valor por defecto.
            early_media: Si es True, crea el canal en Stasis y después marca.
                El 183 se puede unir al bridge antes del answer. Solo la
                llamada manual lo activa; el dialer sigue con originate.
        
        Returns:
            ID del canal PSTN creado, o None si falla
        """
        if not is_valid_pstn_number(number):
            self.logger.warning(
                "dial_pstn blocked by invalid number format: number=%r campaign=%s",
                number,
                metadata.get("id_camp") or metadata.get("campaign_id"),
            )
            return None

        # DNC / Lista Robinson: chequear tel_customer (sin prepend) antes de originate.
        # Sin redis_client no se puede consultar el set; DialingService ya filtra aguas arriba.
        if self.redis_client is not None:
            phone_for_dnc = metadata.get("tel_customer") or number
            if is_phone_blacklisted(self.redis_client, phone_for_dnc, fail_closed=True):
                self.logger.warning(
                    "dial_pstn blocked by blacklist: tel_customer=%s number=%s campaign=%s",
                    metadata.get("tel_customer"),
                    number,
                    metadata.get("id_camp") or metadata.get("campaign_id"),
                )
                return None

        # Usar external_sip_trunk si está disponible, sino usar config.SIP_TRUNK
        _raw_trunk = external_sip_trunk or self.config.get('SIP_TRUNK') or ''
        pstn_gateway = (_raw_trunk.strip() if isinstance(_raw_trunk, str) else str(_raw_trunk or '')).strip()
        if not pstn_gateway:
            self.logger.error(
                "❌ No hay troncal PSTN configurada: ni external_sip_trunk ni SIP_TRUNK están definidos. "
                "Para Dialer progresivo: configure la ruta saliente y troncal de la campaña en Redis (OML:CAMP, OML:OUTR, OML:TRUNK) "
                "o defina la variable de entorno SIP_TRUNK con el nombre del trunk PJSIP (ej: TroncalSIP0)."
            )
            return None

        # Construir endpoint PSTN
        endpoint = f'{ProtocolPrefix.PJSIP.value}{number}@{pstn_gateway}'
        
        # CallerId para PSTN: pool ANI (round-robin) > OUTCID campaña > CALLERID troncal.
        # Sin CID configurado no se usa el número del cliente: se origina con
        # presentación restringida (CALLERID(pres)=prohib). La pierna voicebot SIP
        # externo sigue usando phone_number en dial_voicebot_with_headers.
        id_camp = metadata.get('id_camp', '')
        caller_id = None
        if self.route_validator and id_camp:
            caller_id = self.route_validator.next_pool_ani(id_camp)
            if not caller_id:
                caller_id = self.route_validator.get_trunk_callerid(
                    id_camp,
                    override_route_id=metadata.get("effective_route_id"),
                )
        restrict_presentation = False
        if caller_id is None or caller_id == '':
            caller_id = None
            restrict_presentation = True
            self.logger.warning(
                "PSTN dial without CallerID (campaign=%s route=%s trunk=%s); "
                "originating with restricted presentation",
                id_camp,
                metadata.get("effective_route_id"),
                pstn_gateway,
            )

        call_type_raw = metadata.get("call_type") or metadata.get("id_calltype") or ""
        id_camp_meta = metadata.get("id_camp") or metadata.get("campaign_id") or ""
        amd_enabled = False
        if self.redis_client and id_camp_meta and str(id_camp_meta) != "0":
            try:
                raw_amd = self.redis_client.hget(f"OML:CAMP:{id_camp_meta}", "AMD")
                if isinstance(raw_amd, bytes):
                    raw_amd = raw_amd.decode("utf-8", errors="ignore")
                # Fallback case-insensitive + clave plana OML:CAMP:{id}:AMD
                # (alineado con campaign_config) para diferir Dial ANSWER a
                # on_amd_done cuando AMD está activo.
                if raw_amd is None or str(raw_amd).strip() == "":
                    raw_amd = self.redis_client.hget(
                        f"OML:CAMP:{id_camp_meta}", "amd",
                    )
                    if isinstance(raw_amd, bytes):
                        raw_amd = raw_amd.decode("utf-8", errors="ignore")
                if raw_amd is None or str(raw_amd).strip() == "":
                    raw_amd = self.redis_client.get(
                        f"OML:CAMP:{id_camp_meta}:AMD",
                    )
                    if isinstance(raw_amd, bytes):
                        raw_amd = raw_amd.decode("utf-8", errors="ignore")
                amd_enabled = str(raw_amd or "").strip().lower() in (
                    "true", "1", "yes",
                )
            except Exception:
                amd_enabled = False
        metadata_with_amd = {**metadata, "amd": "1" if amd_enabled else "0"}

        # Construir appArgs de forma centralizada
        app_args = build_app_args(
            metadata_with_amd,
            related_call_id=related_call_id,
            default_channel_type=ChannelType.TO_PSTN.value,
        )

        # Variables de canal OML para el leg PSTN en llamadas DIALER (tipo 2)
        variables: Dict[str, Any] = {}
        if call_type_raw in (2, "2", CallType.DIALER_ID):
            _id_camp = metadata.get("id_camp") or metadata.get("campaign_id") or "0"
            _id_customer = metadata.get("id_customer") or metadata.get("contact_id") or "0"
            variables["OMLCAMPID"] = str(_id_camp)
            variables["OMLCODCLI"] = str(_id_customer)
        if restrict_presentation:
            variables["CALLERID(pres)"] = "prohib"
        if not variables:
            variables = None

        # Timeout de negocio (timer acd-app) vs timeout ARI (margen de seguridad).
        business_timeout = timeout if timeout is not None else settings.DEFAULT_ORIGINATE_TIMEOUT
        safety_margin = int(getattr(settings, "ORIGINATE_SAFETY_MARGIN_SEC", 2))
        ari_timeout = business_timeout + safety_margin

        pre_channel_id = str(uuid.uuid4())
        stored_meta = {
            "call_type": call_type_raw,
            "channel_type": ChannelType.TO_PSTN.value,
            "id_camp": id_camp_meta,
            "campaign_id": id_camp_meta,
            "id_customer": metadata.get("id_customer", metadata.get("contact_id", "")),
            "tel_customer": metadata.get("tel_customer", metadata.get("phone_number", number)),
            "originate_ts": datetime.now().astimezone().isoformat(),
            "originate_timeout": business_timeout,
            "local_cancel": False,
            "amd": amd_enabled,
        }
        if caller_id:
            stored_meta["pstn_callerid"] = str(caller_id)
        if metadata.get("effective_route_id"):
            stored_meta["effective_route_id"] = metadata.get("effective_route_id")
        # M0: preserve dialer attempt_id for process-event echo.
        attempt_id = metadata.get("attempt_id")
        if attempt_id not in (None, ""):
            stored_meta["attempt_id"] = str(attempt_id)
        if related_call_id:
            stored_meta["related_call_id"] = related_call_id
        callid = metadata.get("callid") or metadata.get("uniqueid") or related_call_id
        if callid:
            stored_meta["callid"] = str(callid)
        if self.pending_dial_store:
            self.pending_dial_store.register(pre_channel_id, stored_meta)

        self.logger.info(
            f"🚀 Originando llamada hacia PSTN: {endpoint} "
            f"(business_timeout={business_timeout}s, ari_timeout={ari_timeout}s, "
            f"related_call_id={related_call_id})"
        )

        if early_media:
            result = self._create_and_dial_pstn(
                endpoint=endpoint,
                caller_id=caller_id,
                app_args=app_args,
                timeout=ari_timeout,
                channel_id=pre_channel_id,
                restrict_presentation=restrict_presentation,
            )
        else:
            result = self.ari_client.originate_channel_op(
                endpoint=endpoint,
                app=self.config['ARI_APP'],
                callerId=caller_id,
                appArgs=app_args,
                variables=variables,
                timeout=ari_timeout,
                channelId=pre_channel_id,
            )

        if not result.get("ok"):
            self.logger.error(
                "❌ Error crítico al originar hacia PSTN después de reintentos: %s",
                result.get("error"),
            )
            if self.pending_dial_store:
                self.pending_dial_store.pop(pre_channel_id)
            return None

        data = result.get("data") or {}
        pstn_channel_id = data.get("id")
        if not pstn_channel_id:
            self.logger.error(
                "❌ Respuesta inválida de ARI al originar hacia PSTN, falta 'id': %s",
                data,
            )
            if self.pending_dial_store:
                self.pending_dial_store.pop(pre_channel_id)
            return None

        if self.pending_dial_store and pstn_channel_id != pre_channel_id:
            self.pending_dial_store.pop(pre_channel_id)
            self.pending_dial_store.register(pstn_channel_id, stored_meta)

        if self.pstn_ring_timer:
            self.pstn_ring_timer.schedule(pstn_channel_id, business_timeout)

        self.logger.info(f"✅ Canal PSTN creado: {pstn_channel_id}")
        return pstn_channel_id

    def _create_and_dial_pstn(
        self,
        endpoint: str,
        caller_id: Optional[str],
        app_args: Optional[str],
        timeout: int,
        channel_id: str,
        restrict_presentation: bool = False,
    ) -> Dict[str, Any]:
        """
        Create en Stasis y luego dial. Si el dial falla, cuelga el canal creado.

        ARI POST /channels/{id}/dial usa `caller` como Channel ID de otro canal,
        no como CallerID SIP. El From del INVITE en create+dial sale de
        CONNECTEDLINE(num) (y CALLERID); se setean antes del dial.
        """
        created = self.ari_client.create_stasis_channel_op(
            endpoint=endpoint,
            app=self.config["ARI_APP"],
            app_args=app_args,
            channel_id=channel_id,
        )
        if not created.get("ok"):
            return created

        data = created.get("data") or {}
        created_id = data.get("id") or channel_id
        # En create+dial, PJSIP toma el From del INVITE de CONNECTEDLINE(num)
        # (originate con callerId setea CALLERID y CONNECTEDLINE). CALLERID(num)
        # solo no alcanza: el INVITE sale Anonymous.
        if caller_id:
            cid = str(caller_id)
            for var_name in (
                "CALLERID(num)",
                "CALLERID(name)",
                "CONNECTEDLINE(num)",
                "CONNECTEDLINE(name)",
            ):
                try:
                    if not self.ari_client.set_channel_variable(created_id, var_name, cid):
                        self.logger.warning(
                            "No se pudo setear %s=%s en %s",
                            var_name,
                            cid,
                            created_id,
                        )
                except Exception as exc:
                    self.logger.warning(
                        "Error seteando %s=%s en %s: %s",
                        var_name,
                        cid,
                        created_id,
                        exc,
                    )
        if restrict_presentation:
            try:
                if not self.ari_client.set_channel_variable(
                    created_id, "CALLERID(pres)", "prohib"
                ):
                    self.logger.warning(
                        "No se pudo setear CALLERID(pres)=prohib en %s",
                        created_id,
                    )
            except Exception as exc:
                self.logger.warning(
                    "No se pudo setear CALLERID(pres)=prohib en %s: %s",
                    created_id,
                    exc,
                )
        # No pasar caller= aquí: en ARI es Channel ID, no CallerID SIP.
        dialed = self.ari_client.dial_channel_op(
            created_id,
            timeout=timeout,
        )
        if dialed.get("ok"):
            return created

        self.logger.error(
            "Dial de early media falló para %s: %s",
            created_id,
            dialed.get("error"),
        )
        try:
            self.ari_client.hangup_channel_op(created_id)
        except Exception as exc:
            self.logger.warning(
                "No se pudo colgar %s tras fallo de dial: %s",
                created_id,
                exc,
            )
        return dialed

    def dial_agent(
        self,
        agent_id: str,
        related_call_id: str,
        metadata: Optional[Dict[str, Any]] = None
    ) -> Optional[str]:
        """
        Origina una llamada hacia un agente.
        
        Construye el endpoint del agente, añade variables SIP si es necesario
        (ej: SIP_HEADER_X-Auto-Answer: true) y llama a ari_client.originate_channel()
        para crear el canal.
        
        Args:
            agent_id: ID del agente (usado para construir el endpoint PJSIP)
            related_call_id: ID de la llamada relacionada (call_id o bridge_id)
            metadata: Diccionario opcional con metadata adicional de la llamada
        
        Returns:
            ID del canal del agente creado, o None si falla
        """
        if metadata is None:
            metadata = {}
        
        # Construir endpoint del agente
        endpoint = f'{ProtocolPrefix.PJSIP.value}{agent_id}'
        
        # Construir variables SIP si es necesario
        # Ejemplo: añadir header para auto-answer
        variables = {}
        if metadata.get('auto_answer', False):
            variables['SIP_HEADER_X-Auto-Answer'] = 'true'
        
        # Construir appArgs con helper común (excluyendo auto_answer)
        app_args = build_app_args(
            {k: v for k, v in metadata.items() if k != 'auto_answer'},
            related_call_id=related_call_id,
            default_channel_type=ChannelType.TO_AGENT.value,
        ) or None
        
        # Usar variables solo si hay alguna definida
        variables_param = variables if variables else None
        
        self.logger.info(
            f"🚀 Originando llamada hacia agente: {endpoint} "
            f"(related_call_id={related_call_id})"
        )
        
        result = self.ari_client.originate_channel_op(
            endpoint=endpoint,
            app=self.config['ARI_APP'],
            appArgs=app_args,
            variables=variables_param,
            timeout=settings.DEFAULT_ORIGINATE_TIMEOUT,
        )

        if not result.get("ok"):
            self.logger.error(
                "❌ Error crítico al originar hacia agente después de reintentos: %s",
                result.get("error"),
            )
            return None

        data = result.get("data") or {}
        agent_channel_id = data.get("id")
        if not agent_channel_id:
            self.logger.error(
                "❌ Respuesta inválida de ARI al originar hacia agente, falta 'id': %s",
                data,
            )
            return None

        self.logger.info(f"✅ Canal de agente creado: {agent_channel_id}")
        return agent_channel_id
    
    def dial_agent_with_headers(
        self,
        agent_sip: str,
        related_call_id: str,
        metadata: Dict[str, Any],
        webrtc_trunk: str = "kamailio-webrtc",
        timeout: Optional[int] = None,
        channel_id: Optional[str] = None,
    ) -> Optional[str]:
        """
        Origina una llamada hacia un agente usando WebRTC trunk con headers X-OML-*.
        
        Este método está diseñado específicamente para llamadas manuales donde se necesita
        originar hacia el agente a través del trunk WebRTC (kamailio-webrtc) con headers
        SIP personalizados que contienen metadata de la llamada (X-OML-*).
        
        Construye el endpoint como PJSIP/{agent_sip}@{webrtc_trunk}, añade headers SIP
        X-OML-* con la metadata proporcionada, construye appArgs con metadata completa
        y llama a ari_client.originate_channel() para crear el canal.
        
        Args:
            agent_sip: SIP del agente (ej: "agent123" o "sip_agente")
            related_call_id: ID de la llamada relacionada (call_id o bridge_id)
            metadata: Diccionario con metadata de la llamada. Debe incluir:
                - id_customer: ID del cliente
                - id_camp: ID de la campaña (o id_campaign)
                - phone_number: Número de teléfono (o tel_customer)
                - callid: ID único de la llamada
                - call_type: Tipo de llamada (ej: "1" para manual)
                - agent_id: ID del agente
                - external_sip_trunk: Trunk SIP externo (opcional)
                - Otros campos que se añadirán a appArgs
            webrtc_trunk: Nombre del trunk WebRTC a usar (default: "kamailio-webrtc")
            timeout: Timeout en segundos para el intento de llamada (opcional).
                Si no se proporciona, se usa 30 como valor por defecto.
            channel_id: ID de canal opcional (UUID) para POST /channels (ARI channelId).
        
        Returns:
            ID del canal del agente creado, o None si falla
        """
        # Construir endpoint: PJSIP/{agent_sip}@{webrtc_trunk}
        endpoint = f'{ProtocolPrefix.PJSIP.value}{agent_sip}@{webrtc_trunk}'
        
        # Extraer valores de metadata con fallbacks
        id_customer = str(metadata.get('id_customer', metadata.get('id_customer', '')))
        id_campaign = str(metadata.get('id_camp', metadata.get('id_campaign', '')))
        phone_number = str(metadata.get('phone_number', metadata.get('tel_customer', '')))
        # Obtener callid de negocio: primero buscar 'callid', luego 'uniqueid' como fallback
        # Si no existe ninguno, usar cadena vacía
        callid_negocio = metadata.get('callid')
        uniqueid_tecnico = metadata.get('uniqueid')
        callid = str(callid_negocio or uniqueid_tecnico or '')
        
        # Log de advertencia si no se encuentra callid de negocio explícito
        if not callid_negocio and uniqueid_tecnico:
            self.logger.warning(
                f"⚠️ No se encontró 'callid' de negocio en metadata, usando 'uniqueid' como fallback: {uniqueid_tecnico}"
            )
        elif not callid:
            self.logger.warning(
                f"⚠️ No se encontró ni 'callid' ni 'uniqueid' en metadata. Usando cadena vacía para callid."
            )
        
        call_type = str(metadata.get('call_type', CallType.MANUAL_ID))  # Default: "1" para manual
        agent_id = str(metadata.get('agent_id', metadata.get('id_agent', '')))
        # Origin SIP para el softphone: inbound → "IN" (ringing); no forzar MANUAL
        # (MANUAL implica click2call → auto-attend siempre).
        origin = metadata.get("origin")
        
        # CallerId pierna agente: phone_number o tel_customer (ANI en SIP INVITE)
        caller_id = phone_number or ''

        # Nombre de campaña para popup softphone (#omlcampname ← X-OML-CampName)
        camp_name = ""
        if id_campaign and self.redis_client:
            try:
                from services.campaign_config import get_campaign_config_with_defaults

                camp_cfg = get_campaign_config_with_defaults(
                    self.redis_client, str(id_campaign)
                )
                camp_name = str(camp_cfg.get("showcampname") or "").strip()
            except Exception as e:
                self.logger.debug(
                    "dial_agent_with_headers: no se pudo leer SHOWCAMPNAME "
                    "campaña %s: %s",
                    id_campaign,
                    e,
                )
        
        # Construir variables SIP con headers X-OML-* usando función utilitaria
        variables = build_oml_sip_headers(
            call_id=callid,
            customer_id=id_customer,
            camp_id=id_campaign,
            phone_number=phone_number,
            call_type=call_type,
            agent_id=agent_id,
            origin=origin,
            camp_name=camp_name or None,
        )
        
        # Construir appArgs reutilizando helper común. Excluimos claves que ya están
        # representadas explícitamente en headers o en otros campos.
        excluded_keys = {'phone_number', 'agent_id'}
        app_args = build_app_args(
            {k: v for k, v in metadata.items() if k not in excluded_keys},
            related_call_id=related_call_id,
            default_channel_type=ChannelType.TO_AGENT.value,
        ) or None
        
        # Usar timeout si está disponible, sino usar valor por defecto centralizado
        timeout_value = timeout if timeout is not None else settings.DEFAULT_ORIGINATE_TIMEOUT
        
        self.logger.info(
            f"🚀 Originando llamada hacia agente con headers: {endpoint} "
            f"(timeout={timeout_value}s, related_call_id={related_call_id}, "
            f"callid={callid}, agent_id={agent_id})"
        )

        # Pre-registrar metadata en pending_dial_store cuando viene channel_id
        # (p. ej. DistributionService genera UUID antes del originate): el evento
        # ARI Dial (RINGING/ANSWER con auto-answer) puede llegar mientras
        # originate_channel_op sigue bloqueado esperando el response HTTP.
        call_type_raw = metadata.get("call_type") or metadata.get("id_calltype")
        is_dialer_agent_leg = call_type_raw in (2, "2", CallType.DIALER_ID)
        stored_meta = None
        if self.pending_dial_store and is_dialer_agent_leg:
            stored_meta = {
                "call_type": call_type_raw,
                "channel_type": ChannelType.TO_AGENT.value,
                "id_camp": id_campaign,
                "id_customer": id_customer,
                "tel_customer": phone_number,
                "callid": callid,
                "uniqueid": uniqueid_tecnico or callid,
            }
            if channel_id:
                self.pending_dial_store.register(channel_id, stored_meta)

        result = self.ari_client.originate_channel_op(
            endpoint=endpoint,
            app=self.config['ARI_APP'],
            callerId=caller_id,
            appArgs=app_args,
            variables=variables,
            timeout=timeout_value,
            channelId=channel_id,
        )

        if not result.get("ok"):
            self.logger.error(
                "❌ Error crítico al originar hacia agente con headers después de reintentos: %s",
                result.get("error"),
            )
            if self.pending_dial_store and channel_id and is_dialer_agent_leg:
                self.pending_dial_store.pop(channel_id)
            return None

        data = result.get("data") or {}
        agent_channel_id = data.get("id")
        if not agent_channel_id:
            self.logger.error(
                "❌ Respuesta inválida de ARI al originar hacia agente con headers, falta 'id': %s",
                data,
            )
            if self.pending_dial_store and channel_id and is_dialer_agent_leg:
                self.pending_dial_store.pop(channel_id)
            return None

        if channel_id and agent_channel_id != channel_id:
            self.logger.warning(
                "dial_agent_with_headers: ARI devolvió id distinto al channel_id solicitado "
                "(solicitado=%s, recibido=%s)",
                channel_id,
                agent_channel_id,
            )
            if self.pending_dial_store and is_dialer_agent_leg:
                self.pending_dial_store.pop(channel_id)

        # Registrar metadata para LegacyEventForwarder si no tenía channel_id previo
        # o si ARI devolvió un id distinto.
        if self.pending_dial_store and stored_meta is not None and agent_channel_id != channel_id:
            self.pending_dial_store.register(agent_channel_id, stored_meta)

        self.logger.info(
            f"✅ Canal de agente creado con headers: {agent_channel_id}"
        )
        return agent_channel_id

    def dial_voicebot_with_headers(
        self,
        agent_sip: str,
        external_host: str,
        related_call_id: str,
        metadata: Dict[str, Any],
        timeout: Optional[int] = None,
        voicebot_addr: Optional[str] = None,
        channel_id: Optional[str] = None,
    ) -> Optional[str]:
        """
        Origina una llamada hacia un voicebot en un trunk SIP externo.
        Si voicebot_addr está definido (p. ej. desde Redis OML:AGENT:{id}:VOICEBOT_ADDR),
        endpoint = PJSIP/{voicebot_addr}; si no, PJSIP/{agent_sip}@{external_host}.
        Envía únicamente los headers definidos en la variable de entorno SIP_EXTRA_HEADERS
        (no se envían headers X-OML-*). Registra el canal en pending_dial_store para que
        los eventos DIAL se reenvíen a process-event.
        """
        if voicebot_addr and voicebot_addr.strip():
            endpoint = f"{ProtocolPrefix.PJSIP.value}{voicebot_addr.strip()}"
        else:
            endpoint = f"{ProtocolPrefix.PJSIP.value}{agent_sip}@{external_host}"
        id_customer = str(metadata.get("id_customer", metadata.get("id_customer", "")))
        id_campaign = str(metadata.get("id_camp", metadata.get("id_campaign", "")))
        phone_number = str(metadata.get("phone_number", metadata.get("tel_customer", "")))
        callid_negocio = metadata.get("callid")
        uniqueid_tecnico = metadata.get("uniqueid")
        callid = str(callid_negocio or uniqueid_tecnico or "")
        call_type = str(metadata.get("call_type", CallType.INBOUND_ID))
        agent_id = str(metadata.get("agent_id", metadata.get("id_agent", "")))

        # CallerId pierna voicebot: phone_number o tel_customer (ANI en SIP INVITE)
        caller_id = phone_number or ''

        dynamic_map = {
            "business_id": callid,
            "camp_id": id_campaign,
            "asterisk_id": uniqueid_tecnico or related_call_id,
            "phone_number": phone_number,
            "id_customer": id_customer,
            "agent_id": agent_id,
        }
        variables = build_dynamic_sip_headers_from_env(dynamic_map)

        excluded_keys = {"phone_number", "agent_id"}
        app_args = build_app_args(
            {k: v for k, v in metadata.items() if k not in excluded_keys},
            related_call_id=related_call_id,
            default_channel_type=ChannelType.TO_AGENT.value,
        ) or None

        timeout_value = timeout if timeout is not None else settings.DEFAULT_ORIGINATE_TIMEOUT
        self.logger.info(
            f"🚀 Originando llamada hacia voicebot: {endpoint} "
            f"(timeout={timeout_value}s, related_call_id={related_call_id})"
        )

        # Registrar antes del originate: el Dial ARI (protocol_id / Call-ID SIP) llega
        # mientras originate_channel_op sigue bloqueado, antes del register post-originate
        # y antes de que el contexto tenga agent_attempt_channel.
        stored_meta = {
            "call_type": call_type,
            "channel_type": ChannelType.TO_AGENT.value,
            "id_camp": id_campaign,
            "id_customer": id_customer,
            "tel_customer": phone_number,
            "related_call_id": related_call_id,
            "agentic_leg": "1",
        }
        if self.pending_dial_store and channel_id:
            self.pending_dial_store.register(channel_id, stored_meta)

        result = self.ari_client.originate_channel_op(
            endpoint=endpoint,
            app=self.config["ARI_APP"],
            callerId=caller_id,
            appArgs=app_args,
            variables=variables,
            timeout=timeout_value,
            channelId=channel_id,
        )

        if not result.get("ok"):
            self.logger.error(
                "❌ Error crítico al originar hacia voicebot: %s",
                result.get("error"),
            )
            if self.pending_dial_store and channel_id:
                self.pending_dial_store.pop(channel_id)
            return None

        data = result.get("data") or {}
        agent_channel_id = data.get("id")
        if not agent_channel_id:
            self.logger.error(
                "❌ Respuesta inválida de ARI al originar hacia voicebot, falta 'id': %s",
                data,
            )
            if self.pending_dial_store and channel_id:
                self.pending_dial_store.pop(channel_id)
            return None

        if channel_id and agent_channel_id != channel_id:
            self.logger.warning(
                "dial_voicebot_with_headers: ARI devolvió id distinto al channel_id solicitado "
                "(solicitado=%s, recibido=%s)",
                channel_id,
                agent_channel_id,
            )
            if self.pending_dial_store and channel_id:
                self.pending_dial_store.pop(channel_id)

        if self.pending_dial_store:
            self.pending_dial_store.register(agent_channel_id, stored_meta)

        self.logger.info("✅ Canal voicebot creado con headers: %s", agent_channel_id)
        return agent_channel_id

    def dial_voicebot_audiosocket(
        self,
        related_call_id: str,
        metadata: Dict[str, Any],
        channel_id: Optional[str] = None,
        audiosocket_addr: Optional[str] = None,
    ) -> Optional[str]:
        """
        Crea la pierna voicebot vía ARI externalMedia (encapsulation=audiosocket).

        Las variables de negocio no caben en el protocolo AudioSocket: se publican
        en Redis ``OML:AUDIOSOCKET:{uuid}`` para que audiosocket.py las inyecte en CES.
        Registra ``pending_dial_store`` (externalMedia no envía appArgs en StasisStart).
        """
        addr = (audiosocket_addr or getattr(settings, "AUDIOSOCKET_ADDR", "") or "").strip()
        if not addr:
            self.logger.error("dial_voicebot_audiosocket: AUDIOSOCKET_ADDR vacío")
            return None

        session_uuid = str(uuid.uuid4())
        agent_channel_id = channel_id or str(uuid.uuid4())

        id_customer = str(metadata.get("id_customer", "") or "")
        id_campaign = str(metadata.get("id_camp", metadata.get("id_campaign", "")) or "")
        phone_number = str(metadata.get("phone_number", metadata.get("tel_customer", "")) or "")
        callid = str(metadata.get("callid") or related_call_id or "")
        agent_id = str(metadata.get("agent_id", metadata.get("id_agent", "")) or "")
        call_type = str(metadata.get("call_type", CallType.INBOUND_ID))

        session_payload = {
            "X-OML-Contact-ID": id_customer,
            "X-OML-Campaign-ID": id_campaign,
            "X-OML-Call-ID": callid,
            "phone_number": phone_number,
            "agent_id": agent_id,
        }

        if self.redis_client:
            try:
                key = RedisKeys.audiosocket_session(session_uuid)
                ttl = int(getattr(settings, "AUDIOSOCKET_SESSION_TTL_SEC", 3600))
                self.redis_client.setex(key, ttl, json.dumps(session_payload))
            except Exception as e:
                self.logger.warning(
                    "dial_voicebot_audiosocket: no se pudo escribir sesión Redis uuid=%s: %s",
                    session_uuid,
                    e,
                )
        else:
            self.logger.warning(
                "dial_voicebot_audiosocket: sin redis_client; sesión %s no publicada",
                session_uuid,
            )

        stored_meta = {
            "call_type": call_type,
            "channel_type": ChannelType.TO_AGENT.value,
            "id_camp": id_campaign,
            "id_customer": id_customer,
            "tel_customer": phone_number,
            "related_call_id": related_call_id,
            "callid": callid,
            "agentic_leg": "1",
            "voicebot_transport": "audiosocket",
            "audiosocket_uuid": session_uuid,
        }
        if self.pending_dial_store:
            self.pending_dial_store.register(agent_channel_id, stored_meta)

        self.logger.info(
            "🚀 externalMedia AudioSocket hacia %s (uuid=%s, related_call_id=%s, channel_id=%s)",
            addr,
            session_uuid,
            related_call_id,
            agent_channel_id,
        )

        try:
            data = self.ari_client.external_media(
                external_host=addr,
                app=self.config["ARI_APP"],
                format="slin",
                direction="both",
                encapsulation="audiosocket",
                transport="tcp",
                data=session_uuid,
                channel_id=agent_channel_id,
            )
        except Exception as e:
            self.logger.error(
                "❌ Error externalMedia AudioSocket: %s",
                e,
                exc_info=True,
            )
            if self.pending_dial_store:
                self.pending_dial_store.pop(agent_channel_id)
            return None

        if not data or not isinstance(data, dict) or not data.get("id"):
            self.logger.error(
                "❌ Respuesta inválida de ARI externalMedia AudioSocket: %s",
                data,
            )
            if self.pending_dial_store:
                self.pending_dial_store.pop(agent_channel_id)
            return None

        returned_id = data.get("id")
        if returned_id != agent_channel_id:
            self.logger.warning(
                "dial_voicebot_audiosocket: ARI devolvió id distinto "
                "(solicitado=%s, recibido=%s)",
                agent_channel_id,
                returned_id,
            )
            if self.pending_dial_store:
                self.pending_dial_store.pop(agent_channel_id)
                self.pending_dial_store.register(returned_id, stored_meta)
            agent_channel_id = returned_id

        self.logger.info("✅ Canal voicebot AudioSocket creado: %s", agent_channel_id)
        return agent_channel_id

    def enqueue_call(self, call_id: str, campaign_id: int) -> bool:
        """
        Encola una llamada para distribución a un agente.
        
        Inicia MOH (Music on Hold) en el canal y prepara la llamada para
        distribución. La lógica de búsqueda de agente en Redis se implementará
        en el futuro.
        
        Args:
            call_id: ID del canal de la llamada
            campaign_id: ID de la campaña
        
        Returns:
            True si se inició MOH exitosamente, False en caso contrario
        """
        self.logger.info(
            f"📞 Encolando llamada call_id={call_id} para campaña {campaign_id}"
        )
        
        # Iniciar MOH en el canal
        try:
            # Usar el método start_moh() de ari_client si está disponible
            if hasattr(self.ari_client, 'start_moh'):
                ok = self.ari_client.start_moh(call_id)
            else:
                result = self.ari_client.post(f"channels/{call_id}/moh")
                ok = result.get('ok', False)
            
            if ok:
                self.logger.info(
                    f"✅ MOH iniciado para call_id={call_id}"
                )
            else:
                self.logger.warning(
                    f"⚠️ MOH no pudo iniciarse para call_id={call_id}"
                )
                return False
            
            # TODO: Aquí iría la lógica de búsqueda de agente en Redis
            # Por ahora solo iniciamos MOH, la distribución se implementará después
            
            return True
        except Exception as e:
            self.logger.error(
                f"❌ Error al iniciar MOH para call_id={call_id}: {e}",
                exc_info=True
            )
            return False
    
    def dial_endpoint(
        self,
        endpoint: str,
        related_call_id: str,
        metadata: Optional[Dict[str, Any]] = None,
        timeout: Optional[int] = None
    ) -> Optional[str]:
        """
        Origina una llamada hacia un endpoint genérico.
        
        Este método permite originar llamadas hacia cualquier endpoint (PSTN, agente,
        SIP directo, etc.) sin asumir un formato específico. Útil para transferencias
        y otros casos donde el endpoint puede variar.
        
        Args:
            endpoint: Endpoint completo (ej: 'PJSIP/1234@trunk', 'PJSIP/agent123', etc.)
            related_call_id: ID de la llamada relacionada (call_id o bridge_id)
            Se añadirá como 'related_call_id' en appArgs
            metadata: Diccionario opcional con metadata adicional de la llamada.
                Los campos se añadirán a appArgs en formato 'key:value'
            timeout: Timeout en segundos para el intento de llamada (opcional).
                Si no se proporciona, se usa 30 como valor por defecto.
        
        Returns:
            ID del canal creado, o None si falla
        """
        if metadata is None:
            metadata = {}
        
        # Construir appArgs con related_call_id y metadata
        app_args_parts = []
        
        # Añadir related_call_id si está disponible
        if related_call_id:
            app_args_parts.append(f'related_call_id:{related_call_id}')
        
        # Añadir todos los campos de metadata
        for key, value in metadata.items():
            if value is not None:
                app_args_parts.append(f'{key}:{value}')
        
        app_args = ','.join(app_args_parts) if app_args_parts else None
        
        # Usar timeout si está disponible, sino usar valor por defecto centralizado
        timeout_value = timeout if timeout is not None else settings.DEFAULT_ORIGINATE_TIMEOUT
        
        self.logger.info(
            f"🚀 Originando llamada hacia endpoint: {endpoint} "
            f"(timeout={timeout_value}s, related_call_id={related_call_id})"
        )
        
        result = self.ari_client.originate_channel_op(
            endpoint=endpoint,
            app=self.config['ARI_APP'],
            appArgs=app_args,
            timeout=timeout_value,
        )

        if not result.get("ok"):
            self.logger.error(
                "❌ Error crítico al originar hacia endpoint después de reintentos: %s",
                result.get("error"),
            )
            return None

        data = result.get("data") or {}
        channel_id = data.get("id")
        if not channel_id:
            self.logger.error(
                "❌ Respuesta inválida de ARI al originar hacia endpoint, falta 'id': %s",
                data,
            )
            return None

        self.logger.info(f"✅ Canal creado: {channel_id}")
        return channel_id
    
    def start_moh_on_bridge(self, bridge_id: str) -> bool:
        """
        Inicia MOH (Music on Hold) en un bridge.
        
        Args:
            bridge_id: ID del bridge donde iniciar MOH
        
        Returns:
            True si se inició MOH exitosamente, False en caso contrario
        """
        self.logger.info(f"🎵 Iniciando MOH en bridge {bridge_id}")
        
        try:
            result = self.ari_client.post(f"bridges/{bridge_id}/moh")
            if result.get('ok'):
                self.logger.info(f"✅ MOH iniciado en bridge {bridge_id}")
                return True
            self.logger.warning(
                f"⚠️ MOH no pudo iniciarse en bridge {bridge_id}: %s",
                result.get('error'),
            )
            return False
        except Exception as e:
            self.logger.warning(
                f"⚠️ Error al iniciar MOH en bridge {bridge_id}: {e}",
                exc_info=True
            )
            return False
    
    def stop_moh_on_bridge(self, bridge_id: str) -> bool:
        """
        Detiene MOH (Music on Hold) en un bridge.
        
        Args:
            bridge_id: ID del bridge donde detener MOH
        
        Returns:
            True si se detuvo MOH exitosamente, False en caso contrario
        """
        self.logger.info(f"🛑 Deteniendo MOH en bridge {bridge_id}")
        
        try:
            result = self.ari_client.delete(f"bridges/{bridge_id}/moh")
            if result.get('ok'):
                self.logger.info(f"✅ MOH detenido en bridge {bridge_id}")
                return True
            self.logger.warning(
                f"⚠️ MOH no pudo detenerse en bridge {bridge_id}: %s",
                result.get('error'),
            )
            return False
        except Exception as e:
            self.logger.warning(
                f"⚠️ Error al detener MOH en bridge {bridge_id}: {e}",
                exc_info=True
            )
            return False
    
    def add_channel_to_bridge(self, bridge_id: str, channel_id: str) -> bool:
        """
        Agrega un canal a un bridge.
        
        Args:
            bridge_id: ID del bridge donde agregar el canal
            channel_id: ID del canal a agregar
        
        Returns:
            True si se agregó el canal exitosamente, False en caso contrario
        """
        self.logger.info(f"🔗 Agregando canal {channel_id} al bridge {bridge_id}")
        
        try:
            ok = self.ari_client.add_channel_to_bridge(bridge_id, channel_id)
            if ok:
                self.logger.info(f"✅ Canal {channel_id} agregado al bridge {bridge_id}")
                return True
            self.logger.warning(f"⚠️ No se pudo agregar canal {channel_id} al bridge {bridge_id}")
            return False
        except Exception as e:
            self.logger.error(
                f"❌ Error al agregar canal {channel_id} al bridge {bridge_id}: {e}",
                exc_info=True
            )
            return False
    
    def create_bridge(self, bridge_type: str = 'mixing') -> Optional[str]:
        """
        Crea un bridge en Asterisk.
        
        Args:
            bridge_type: Tipo de bridge a crear (default: 'mixing')
        
        Returns:
            ID del bridge creado como string, o None si falla
        """
        self.logger.info(f"🌉 Creando bridge tipo: {bridge_type}")
        
        try:
            response = self.ari_client.create_bridge(bridge_type)
            
            if response and isinstance(response, dict) and 'id' in response:
                bridge_id = response['id']
                self.logger.info(f"✅ Bridge creado: {bridge_id}")
                return bridge_id
            else:
                self.logger.error(
                    f"❌ Error al crear bridge: respuesta inválida: {response}"
                )
                return None
        except Exception as e:
            self.logger.error(
                f"❌ Excepción al crear bridge: {e}",
                exc_info=True
            )
            return None
