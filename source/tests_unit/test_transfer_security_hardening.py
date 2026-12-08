"""
Tests unitarios del hardening defensivo (Paso 2A) en transferencias del ACD:
- CommandDispatcher._handle_consult_start (target_agent_id ignora endpoint inyectado)
- CommandDispatcher._handle_blind_to_endpoint (no acepta target_agent_id para bypassear)
- CommandDispatcher._handle_three_way_conf / TransferManager.three_way_conf_add (sip_number limpio)
- TransferManager.blind_to_endpoint / consult_start externos (rechazo de protocolos y OML:BLACKLIST fail-closed)
- TransferManager.blind_to_agent / consult_start a agente (flujos internos intactos)
"""

import unittest
from unittest.mock import MagicMock

from config import settings
from services.command_dispatcher import CommandDispatcher
from transfer import TransferManager


def _make_redis(blacklisted=0, error=None):
    r = MagicMock()
    if error is not None:
        r.sismember.side_effect = error
    else:
        r.sismember.return_value = blacklisted
    return r


class TestCommandDispatcherTransferHardening(unittest.TestCase):

    def setUp(self):
        self.state_store = MagicMock()
        self.transfer_manager = MagicMock()
        self.call_service = MagicMock()
        self.agent_status_service = MagicMock()
        self.dispatcher = CommandDispatcher(
            state_store=self.state_store,
            handlers={},
            transfer_manager=self.transfer_manager,
            call_service=self.call_service,
            agent_status_service=self.agent_status_service,
        )

    def test_consult_start_con_target_agent_id_ignora_endpoint_inyectado(self):
        self.agent_status_service.get_sip.return_value = "1007"
        self.dispatcher._handle_consult_start(
            "call-1",
            {
                "target_agent_id": "7",
                "endpoint": "PJSIP/999999@trunk_caro",
            },
        )
        self.transfer_manager.consult_start.assert_called_once_with(
            unique_id="call-1",
            target_endpoint=f"PJSIP/1007@{settings.WEBRTC_TRUNK}",
            target_agent_id=7,
        )

    def test_consult_start_con_target_agent_id_sin_sip_aborta(self):
        self.agent_status_service.get_sip.return_value = None
        self.dispatcher._handle_consult_start(
            "call-1",
            {
                "target_agent_id": "7",
                "endpoint": "Local/evil@default",
            },
        )
        self.transfer_manager.consult_start.assert_not_called()

    def test_blind_to_endpoint_ignora_target_agent_id_del_payload(self):
        self.dispatcher._handle_blind_to_endpoint(
            "call-1",
            {
                "endpoint": "PJSIP/999@evil",
                "agent_id": "2",
                "target_agent_id": "7",
            },
        )
        self.transfer_manager.blind_to_endpoint.assert_called_once_with(
            unique_id="call-1",
            endpoint="PJSIP/999@evil",
            agente_id=2,
            target_agent_id=None,
        )

    def test_three_way_conf_rechaza_inyeccion_en_sip_number(self):
        for bad in (
            "1002@evil_trunk",
            "PJSIP/1002",
            "Local/999@default",
            "1002;transport=tcp",
            "1002&PJSIP/2000",
            "1002 1003",
        ):
            self.dispatcher._handle_three_way_conf("call-1", "bridge-1", {"sip_number": bad})
        self.transfer_manager.three_way_conf_add.assert_not_called()

    def test_three_way_conf_acepta_sip_number_limpio(self):
        self.dispatcher._handle_three_way_conf("call-1", "bridge-1", {"sip_number": "1002"})
        self.transfer_manager.three_way_conf_add.assert_called_once_with(
            call_id="call-1",
            bridge_id="bridge-1",
            sip_number="1002",
        )


class TestTransferManagerSecurityHardening(unittest.TestCase):

    def _make_manager(self, redis_client=None, agent_status_service=None):
        state_store = MagicMock()
        state_store.lock.return_value.__enter__.return_value = None
        ari = MagicMock()
        reporter = MagicMock()
        return (
            TransferManager(
                state_store=state_store,
                ari_client=ari,
                reporter=reporter,
                agent_status_service=agent_status_service,
                redis_client=redis_client,
            ),
            state_store,
            ari,
        )

    def test_blind_to_endpoint_rechaza_protocolos_peligrosos_antes_de_tocar_llamada(self):
        redis_client = _make_redis(blacklisted=0)
        manager, state_store, ari = self._make_manager(redis_client=redis_client)

        for bad in (
            "PJSIP/1144556677@trunk_caro",
            "SIP/1144556677@evil.com",
            "Local/999@from-internal",
            "IAX2/peer/123",
            "1144556677&PJSIP/2000",
            "",
        ):
            ok = manager.blind_to_endpoint("call-1", bad)
            self.assertFalse(ok, msg=bad)

        state_store.lock.assert_not_called()
        ari.hangup_channel.assert_not_called()
        ari.originate_channel_op.assert_not_called()
        redis_client.sismember.assert_not_called()

    def test_blind_to_endpoint_bloquea_numero_en_blacklist(self):
        redis_client = _make_redis(blacklisted=1)
        manager, state_store, ari = self._make_manager(redis_client=redis_client)

        ok = manager.blind_to_endpoint("call-1", "+5491144556677")
        self.assertFalse(ok)
        redis_client.sismember.assert_called_once_with("OML:BLACKLIST", "+5491144556677")
        state_store.lock.assert_not_called()
        ari.hangup_channel.assert_not_called()
        ari.originate_channel_op.assert_not_called()

    def test_blind_to_endpoint_fail_closed_si_redis_falta_o_falla(self):
        # Sin redis_client
        manager_no_redis, state_store, ari = self._make_manager(redis_client=None)
        self.assertFalse(manager_no_redis.blind_to_endpoint("call-1", "1144556677"))
        state_store.lock.assert_not_called()
        ari.originate_channel_op.assert_not_called()

        # Redis falla con excepción
        redis_err = _make_redis(error=RuntimeError("Redis down"))
        manager_err, state_store2, ari2 = self._make_manager(redis_client=redis_err)
        self.assertFalse(manager_err.blind_to_endpoint("call-1", "1144556677"))
        state_store2.lock.assert_not_called()
        ari2.originate_channel_op.assert_not_called()

    def test_blind_to_endpoint_permite_numero_puro_y_encuesta_fuera_de_blacklist(self):
        redis_client = _make_redis(blacklisted=0)
        manager, state_store, _ = self._make_manager(redis_client=redis_client)
        # Devolvemos ctx=None en state_store para cortar justo después de pasar la validación
        state_store.get.return_value = None

        for valid in ("+5491144556677", "098*", "1144556677"):
            ok = manager.blind_to_endpoint("call-1", valid)
            self.assertFalse(ok)  # ctx is None -> aborta en el paso 1, pero pasó la validación

        self.assertEqual(state_store.lock.call_count, 3)
        self.assertEqual(redis_client.sismember.call_count, 3)

    def test_blind_to_agent_no_se_bloquea_ni_consulta_blacklist(self):
        redis_client = _make_redis(blacklisted=1)
        agent_status = MagicMock()
        agent_status.get_sip.return_value = "1005"
        manager, state_store, _ = self._make_manager(
            redis_client=redis_client,
            agent_status_service=agent_status,
        )
        state_store.get.return_value = None

        manager.blind_to_agent("call-1", target_agent_id=5, agente_id=1)
        # Llegó al lock de blind_to_endpoint (no fue bloqueado por validación externa ni blacklist)
        state_store.lock.assert_called_once_with("call-1")
        redis_client.sismember.assert_not_called()

    def test_consult_start_externo_rechaza_protocolos_y_blacklist_antes_de_crear_bridge(self):
        redis_client = _make_redis(blacklisted=1)
        manager, state_store, ari = self._make_manager(redis_client=redis_client)

        self.assertFalse(manager.consult_start("call-1", "PJSIP/999@evil", None))
        self.assertFalse(manager.consult_start("call-1", "Local/evil@default", None))
        self.assertFalse(manager.consult_start("call-1", "1144556677", None))

        ari.create_bridge.assert_not_called()
        ari.originate_channel_op.assert_not_called()
        state_store.lock.assert_not_called()

    def test_consult_start_a_agente_no_consulta_blacklist(self):
        redis_client = _make_redis(blacklisted=1)
        manager, state_store, _ = self._make_manager(redis_client=redis_client)
        state_store.get.return_value = None

        manager.consult_start("call-1", f"PJSIP/1007@{settings.WEBRTC_TRUNK}", target_agent_id=7)
        state_store.lock.assert_called_once_with("call-1")
        redis_client.sismember.assert_not_called()

    def test_three_way_conf_add_valida_sip_number(self):
        manager, _, ari = self._make_manager()
        ari.originate_channel_op.return_value = {"ok": True, "data": {"id": "ch-3way"}}

        self.assertFalse(manager.three_way_conf_add("call-1", "bridge-1", "1002@evil_trunk"))
        self.assertFalse(manager.three_way_conf_add("call-1", "bridge-1", "Local/999@default"))
        ari.originate_channel_op.assert_not_called()

        self.assertTrue(manager.three_way_conf_add("call-1", "bridge-1", "1002"))
        ari.originate_channel_op.assert_called_once()
        self.assertEqual(
            ari.originate_channel_op.call_args.kwargs["endpoint"],
            f"PJSIP/1002@{settings.WEBRTC_TRUNK}",
        )
