"""
Tests unitarios para RouteValidator, en particular get_trunk_callerid.
"""
import unittest
from unittest.mock import MagicMock, patch
import sys
import os

# Otros tests reemplazan `sys.modules['redis']` por MagicMock; necesitamos el módulo real
# para `redis.ConnectionError` / `redis.TimeoutError` en route_validator.
if isinstance(sys.modules.get("redis"), MagicMock):
    del sys.modules["redis"]
if "services.route_validator" in sys.modules:
    del sys.modules["services.route_validator"]

CURRENT_DIR = os.path.dirname(os.path.abspath(__file__))
SOURCE_DIR = os.path.dirname(CURRENT_DIR)
ARI_APP_DIR = os.path.join(SOURCE_DIR, "ari-app")
if ARI_APP_DIR not in sys.path:
    sys.path.insert(0, ARI_APP_DIR)

import importlib

from services.route_validator import RouteValidator  # noqa: E402


class TestRouteValidatorGetTrunkCallerid(unittest.TestCase):
    """Tests para get_trunk_callerid."""

    def setUp(self):
        # Otros tests dejan `redis` como MagicMock; recargar route_validator con el módulo real.
        if isinstance(sys.modules.get("redis"), MagicMock):
            del sys.modules["redis"]
        import services.route_validator as rv

        importlib.reload(rv)
        self.RouteValidator = rv.RouteValidator
        self.redis = MagicMock()
        self.validator = self.RouteValidator(redis_client=self.redis)
        self.RouteValidator._CALLERID_CACHE.clear()
        self.RouteValidator._CALLERID_CACHE_BY_ROUTE.clear()
        self.RouteValidator._TRUNK_CACHE.clear()
        self.RouteValidator._TRUNK_CACHE_BY_ROUTE.clear()
        self.RouteValidator._ROUTE_CACHE.clear()
        self.RouteValidator._RINGTIME_CACHE.clear()
        self.RouteValidator._ROUTE_INDEX_CACHE = []
        self.RouteValidator._ROUTE_INDEX_CACHE_EXPIRES_AT = 0.0

    @staticmethod
    def _hget_model(outcid=None, outr=None, trunk_for_route=None, trunk_callerid=None):
        """Construye un side_effect de hget que emula el modelo de datos real.

        - OML:CAMP:{id} campo OUTCID         -> outcid (str) o outcid[camp_id] (dict)
        - OML:CAMP:{id} campo OUTR           -> outr
        - OML:OUTR:{route} campo TRUNK-1     -> trunk_for_route[route]
        - OML:TRUNK:{trunk} campo CALLERID   -> trunk_callerid[trunk]
        """
        trunk_for_route = trunk_for_route or {}
        trunk_callerid = trunk_callerid or {}

        def hget(k, f):
            if k.startswith("OML:CAMP:") and f == "OUTCID":
                if isinstance(outcid, dict):
                    camp_id = k.split(":")[-1]
                    return outcid.get(camp_id)
                return outcid
            if k.startswith("OML:CAMP:") and f == "OUTR":
                return outr
            if k.startswith("OML:OUTR:") and f == "TRUNK-1":
                route = k.split(":")[-1]
                return trunk_for_route.get(route)
            if k.startswith("OML:TRUNK:") and f == "CALLERID":
                trunk = k.split(":")[-1]
                return trunk_callerid.get(trunk)
            return None

        return hget

    def test_returns_campaign_outcid_when_set(self):
        """OUTCID de la campaña es la fuente primaria del CallerID saliente."""
        self.redis.hget.side_effect = self._hget_model(
            outcid="541168428824",
            outr="1",
            trunk_for_route={"1": "10"},
            trunk_callerid={"10": "+1TRUNK"},
        )
        result = self.validator.get_trunk_callerid("3")
        # Debe ganar OUTCID por sobre el CALLERID de la troncal.
        self.assertEqual(result, "541168428824")

    def test_falls_back_to_trunk_callerid_when_no_outcid(self):
        """Sin OUTCID, usa el campo CALLERID del hash OML:TRUNK:{id}."""
        self.redis.hget.side_effect = self._hget_model(
            outcid=None,
            outr="1",
            trunk_for_route={"1": "10"},
            trunk_callerid={"10": "+15551234567"},
        )
        result = self.validator.get_trunk_callerid("42")
        self.assertEqual(result, "+15551234567")

    def test_returns_none_when_campaign_is_zero(self):
        """Para campaign_id=0 retorna None (llamadas especiales)."""
        result = self.validator.get_trunk_callerid(0)
        self.assertIsNone(result)
        self.redis.hget.assert_not_called()

    def test_returns_none_when_no_outcid_and_no_outr(self):
        """Sin OUTCID y sin OUTR, retorna None."""
        self.redis.hget.side_effect = self._hget_model(outcid=None, outr=None)
        result = self.validator.get_trunk_callerid("42")
        self.assertIsNone(result)

    def test_returns_none_when_no_trunk_one(self):
        """Sin OUTCID y con ruta sin TRUNK-1, retorna None."""
        self.redis.hget.side_effect = self._hget_model(
            outcid=None, outr="1", trunk_for_route={}
        )
        result = self.validator.get_trunk_callerid("42")
        self.assertIsNone(result)

    def test_returns_none_when_trunk_callerid_empty(self):
        """Sin OUTCID y con CALLERID de troncal vacío, retorna None (no '')."""
        self.redis.hget.side_effect = self._hget_model(
            outcid="", outr="1", trunk_for_route={"1": "10"}, trunk_callerid={"10": ""}
        )
        result = self.validator.get_trunk_callerid("42")
        self.assertIsNone(result)

    def test_returns_none_on_redis_connection_error(self):
        """Ante redis.ConnectionError retorna None y no propaga."""
        import redis
        self.redis.hget.side_effect = redis.ConnectionError("connection refused")
        result = self.validator.get_trunk_callerid("42")
        self.assertIsNone(result)

    def test_returns_none_on_redis_timeout_error(self):
        """Ante redis.TimeoutError retorna None y no propaga."""
        import redis
        self.redis.hget.side_effect = redis.TimeoutError("timeout")
        result = self.validator.get_trunk_callerid("42")
        self.assertIsNone(result)

    def test_uses_cache_after_first_call(self):
        """El resultado se cachea; segunda llamada no vuelve a Redis."""
        self.redis.hget.side_effect = self._hget_model(outcid="541168428824")
        r1 = self.validator.get_trunk_callerid("3")
        call_count_after_first = self.redis.hget.call_count
        r2 = self.validator.get_trunk_callerid("3")
        self.assertEqual(r1, "541168428824")
        self.assertEqual(r2, "541168428824")
        # La segunda llamada se sirve del caché: no hay nuevas lecturas a Redis.
        self.assertEqual(self.redis.hget.call_count, call_count_after_first)

    def test_override_route_does_not_poison_campaign_cache(self):
        """Sin OUTCID, una resolución con override_route_id no debe contaminar el
        caché por campaña: una llamada posterior sin override resuelve la ruta
        default y su troncal."""
        # Ruta default "1" -> TRUNK 10 -> CALLERID default.
        # Ruta override "55" -> TRUNK 20 -> CALLERID override.
        self.redis.hget.side_effect = self._hget_model(
            outcid=None,
            outr="1",
            trunk_for_route={"1": "10", "55": "20"},
            trunk_callerid={"10": "+1DEFAULT", "20": "+1OVERRIDE"},
        )

        override = self.validator.get_trunk_callerid("42", override_route_id="55")
        default = self.validator.get_trunk_callerid("42")

        self.assertEqual(override, "+1OVERRIDE")
        self.assertEqual(default, "+1DEFAULT")

    def test_override_route_uses_route_cache_not_campaign_cache(self):
        """Sin OUTCID y con override_route_id presente, un valor cacheado por
        campaña no debe devolverse: el fallback de troncal es por ruta."""
        self.redis.hget.side_effect = self._hget_model(
            outcid=None,
            outr="1",
            trunk_for_route={"1": "10", "55": "20"},
            trunk_callerid={"10": "+1DEFAULT", "20": "+1OVERRIDE"},
        )

        # Primero poblamos el caché por ruta default (sin override).
        self.assertEqual(self.validator.get_trunk_callerid("42"), "+1DEFAULT")
        # El override debe ir por su propia ruta, ignorando el caché de la ruta default.
        self.assertEqual(
            self.validator.get_trunk_callerid("42", override_route_id="55"),
            "+1OVERRIDE",
        )

    def test_two_campaigns_same_route_keep_own_outcid(self):
        """Campañas distintas con la misma ruta y override_route_id no comparten OUTCID."""
        self.redis.hget.side_effect = self._hget_model(
            outcid={"6": None, "7": "923125350"},
            outr="1",
            trunk_for_route={"1": "10"},
            trunk_callerid={"10": ""},
        )
        # Campaña 6 sin OUTCID ni CALLERID de trunk: None (no cachea).
        self.assertIsNone(
            self.validator.get_trunk_callerid("6", override_route_id="1")
        )
        # Campaña 7 con OUTCID propio: no hereda el vacío de la 6 vía caché de ruta.
        self.assertEqual(
            self.validator.get_trunk_callerid("7", override_route_id="1"),
            "923125350",
        )

    def test_none_result_is_not_cached(self):
        """Un None (sin OUTCID ni CALLERID de trunk) no se cachea; la siguiente
        lectura con OUTCID ya en Redis lo ve."""
        self.redis.hget.side_effect = self._hget_model(
            outcid=None, outr="1", trunk_for_route={"1": "10"}, trunk_callerid={"10": ""}
        )
        self.assertIsNone(self.validator.get_trunk_callerid("7", override_route_id="1"))
        self.assertEqual(len(self.RouteValidator._CALLERID_CACHE_BY_ROUTE), 0)
        self.assertNotIn("7", self.RouteValidator._CALLERID_CACHE)

        self.redis.hget.side_effect = self._hget_model(
            outcid="923125350",
            outr="1",
            trunk_for_route={"1": "10"},
            trunk_callerid={"10": ""},
        )
        self.assertEqual(
            self.validator.get_trunk_callerid("7", override_route_id="1"),
            "923125350",
        )


class TestRouteValidatorRouteResolution(unittest.TestCase):
    """Tests para fallback de rutas por pattern matching y overrides."""

    def setUp(self):
        if isinstance(sys.modules.get("redis"), MagicMock):
            del sys.modules["redis"]
        import services.route_validator as rv
        importlib.reload(rv)
        self.RouteValidator = rv.RouteValidator
        self.redis = MagicMock()
        self.validator = self.RouteValidator(redis_client=self.redis)
        self.RouteValidator._ROUTE_CACHE.clear()
        self.RouteValidator._ROUTE_INDEX_CACHE = []
        self.RouteValidator._ROUTE_INDEX_CACHE_EXPIRES_AT = 0.0
        self.RouteValidator._TRUNK_CACHE.clear()
        self.RouteValidator._TRUNK_CACHE_BY_ROUTE.clear()

    def test_validate_route_without_campaign_outr_uses_first_matching_route(self):
        self.redis.hget.side_effect = lambda k, f: None if f == "OUTR" else None
        self.redis.zrange.return_value = ["10"]
        self.redis.hgetall.return_value = {
            "DP-COUNT": 1,
            "DP-1-MATCH": "_123.",
            "DP-1-PREPEND": "9",
        }

        valid, prepend, route_id = self.validator.validate_route("123456789", "42")

        self.assertTrue(valid)
        self.assertEqual(prepend, "9")
        self.assertEqual(route_id, "10")

    def test_validate_route_without_campaign_outr_prefers_lowest_order_from_index(self):
        self.redis.hget.side_effect = lambda k, f: None if f == "OUTR" else None
        self.redis.zrange.return_value = ["20", "10"]

        def hgetall_side_effect(key):
            if str(key).endswith(":20"):
                return {"DP-COUNT": 1, "DP-1-MATCH": "_123.", "DP-1-PREPEND": "20"}
            if str(key).endswith(":10"):
                return {"DP-COUNT": 1, "DP-1-MATCH": "_123.", "DP-1-PREPEND": "10"}
            return {}

        self.redis.hgetall.side_effect = hgetall_side_effect
        valid, prepend, route_id = self.validator.validate_route("123456789", "42")

        self.assertTrue(valid)
        self.assertEqual(route_id, "20")
        self.assertEqual(prepend, "20")

    def test_validate_route_without_campaign_outr_blocks_when_no_route_matches(self):
        self.redis.hget.side_effect = lambda k, f: None if f == "OUTR" else None
        self.redis.zrange.return_value = ["10"]
        self.redis.hgetall.return_value = {
            "DP-COUNT": 1,
            "DP-1-MATCH": "_999.",
            "DP-1-PREPEND": "0",
        }

        valid, prepend, route_id = self.validator.validate_route("123456789", "42")

        self.assertFalse(valid)
        self.assertIsNone(prepend)
        self.assertIsNone(route_id)

    def test_validate_route_without_index_fallback_scan_uses_order_field(self):
        self.redis.hget.side_effect = lambda k, f: None if f == "OUTR" else None
        self.redis.zrange.return_value = []
        self.redis.scan.side_effect = [
            ("0", ["OML:OUTR:2", "OML:OUTR:1"]),
        ]

        def hgetall_side_effect(key):
            key = str(key)
            if key == "OML:OUTR:2":
                return {
                    "ORDEN": "2",
                    "NAME": "R2",
                    "DP-COUNT": 1,
                    "DP-1-MATCH": "_123.",
                    "DP-1-PREPEND": "2",
                }
            if key == "OML:OUTR:1":
                return {
                    "ORDEN": "1",
                    "NAME": "R1",
                    "DP-COUNT": 1,
                    "DP-1-MATCH": "_123.",
                    "DP-1-PREPEND": "1",
                }
            return {}

        self.redis.hgetall.side_effect = hgetall_side_effect
        valid, prepend, route_id = self.validator.validate_route("123456789", "42")

        self.assertTrue(valid)
        self.assertEqual(route_id, "1")
        self.assertEqual(prepend, "1")

    def test_get_sip_trunk_supports_override_route_id(self):
        def hget_side_effect(key, field):
            key_text = str(key)
            if key_text == "OML:OUTR:55" and field == "TRUNK-1":
                return "7"
            if key_text == "OML:TRUNK:7" and field == "NAME":
                return "TroncalSIP7"
            if field == "OUTR":
                return None
            return None

        self.redis.hget.side_effect = hget_side_effect
        trunk_name = self.validator.get_sip_trunk("42", override_route_id="55")
        self.assertEqual(trunk_name, "TroncalSIP7")

    def test_get_sip_trunk_cache_expires_and_rereads_redis(self):
        """Tras vencer TRUNK_CACHE_TTL debe releer Redis (cambio de troncal en Django)."""
        self.assertEqual(
            self.RouteValidator.TRUNK_CACHE_TTL,
            self.RouteValidator.ROUTE_CACHE_TTL,
        )
        trunk_by_call = {"name": "TroncalVieja"}

        def hget_side_effect(key, field):
            key_text = str(key)
            if field == "OUTR":
                return "1"
            if key_text == "OML:OUTR:1" and field == "TRUNK-1":
                return "10"
            if key_text == "OML:TRUNK:10" and field == "NAME":
                return trunk_by_call["name"]
            return None

        self.redis.hget.side_effect = hget_side_effect
        t0 = 1_000_000.0
        with patch("services.route_validator.time.time", return_value=t0):
            self.assertEqual(self.validator.get_sip_trunk("42"), "TroncalVieja")

        trunk_by_call["name"] = "TroncalNueva"
        with patch("services.route_validator.time.time", return_value=t0 + 1):
            self.assertEqual(
                self.validator.get_sip_trunk("42"),
                "TroncalVieja",
                "Dentro del TTL debe seguir sirviendo el cache",
            )

        with patch(
            "services.route_validator.time.time",
            return_value=t0 + self.RouteValidator.TRUNK_CACHE_TTL + 1,
        ):
            self.assertEqual(
                self.validator.get_sip_trunk("42"),
                "TroncalNueva",
                "Vencido el TTL debe releer Redis",
            )

    def test_campaign_with_explicit_outr_keeps_fail_closed_behavior(self):
        def hget_side_effect(key, field):
            if field == "OUTR":
                return "99"
            return None

        self.redis.hget.side_effect = hget_side_effect
        self.redis.hgetall.return_value = {
            "DP-COUNT": 1,
            "DP-1-MATCH": "_999.",
            "DP-1-PREPEND": "",
        }
        self.redis.zrange.return_value = ["10"]

        valid, prepend, route_id = self.validator.validate_route("123456789", "42")
        self.assertFalse(valid)
        self.assertIsNone(prepend)
        self.assertIsNone(route_id)


class TestRouteValidatorGetRouteRingtime(unittest.TestCase):
    """Tests para get_route_ringtime (RINGTIME de OML:OUTR)."""

    def setUp(self):
        if isinstance(sys.modules.get("redis"), MagicMock):
            del sys.modules["redis"]
        import services.route_validator as rv

        importlib.reload(rv)
        self.RouteValidator = rv.RouteValidator
        self.redis = MagicMock()
        self.validator = self.RouteValidator(redis_client=self.redis)
        self.RouteValidator._RINGTIME_CACHE.clear()

    def test_returns_positive_ringtime(self):
        self.redis.hget.return_value = "15"
        self.assertEqual(self.validator.get_route_ringtime("1"), 15)
        self.redis.hget.assert_called_once_with("OML:OUTR:1", "RINGTIME")

    def test_absent_returns_none(self):
        self.redis.hget.return_value = None
        self.assertIsNone(self.validator.get_route_ringtime("1"))

    def test_empty_string_returns_none(self):
        self.redis.hget.return_value = ""
        self.assertIsNone(self.validator.get_route_ringtime("1"))

    def test_invalid_non_numeric_returns_none(self):
        self.redis.hget.return_value = "abc"
        self.assertIsNone(self.validator.get_route_ringtime("1"))

    def test_zero_returns_none(self):
        self.redis.hget.return_value = "0"
        self.assertIsNone(self.validator.get_route_ringtime("1"))

    def test_negative_returns_none(self):
        self.redis.hget.return_value = "-5"
        self.assertIsNone(self.validator.get_route_ringtime("1"))

    def test_none_route_id_returns_none(self):
        self.assertIsNone(self.validator.get_route_ringtime(None))
        self.redis.hget.assert_not_called()

    def test_redis_error_returns_none(self):
        import redis as real_redis

        self.redis.hget.side_effect = real_redis.ConnectionError("down")
        self.assertIsNone(self.validator.get_route_ringtime("1"))

    def test_cache_hit_avoids_second_redis_call(self):
        self.redis.hget.return_value = "15"
        self.assertEqual(self.validator.get_route_ringtime("1"), 15)
        self.assertEqual(self.validator.get_route_ringtime("1"), 15)
        self.redis.hget.assert_called_once()


class TestResolvePstnOriginateTimeout(unittest.TestCase):
    """Tests del helper de precedencia attempt_timeout > RINGTIME > None."""

    def setUp(self):
        if isinstance(sys.modules.get("redis"), MagicMock):
            del sys.modules["redis"]
        import services.route_validator as rv

        importlib.reload(rv)
        self.resolve = rv.resolve_pstn_originate_timeout
        self.validator = MagicMock()
        self.validator.get_route_ringtime.return_value = 15

    def test_explicit_wins(self):
        self.assertEqual(self.resolve(45, "1", self.validator), 45)
        self.validator.get_route_ringtime.assert_not_called()

    def test_ringtime_fallback(self):
        self.assertEqual(self.resolve(None, "1", self.validator), 15)
        self.validator.get_route_ringtime.assert_called_once_with("1")

    def test_no_route_returns_none(self):
        self.assertIsNone(self.resolve(None, None, self.validator))
        self.validator.get_route_ringtime.assert_not_called()

    def test_invalid_explicit_falls_back_to_ringtime(self):
        self.assertEqual(self.resolve("abc", "1", self.validator), 15)


class TestNextPoolAni(unittest.TestCase):
    """Tests del round-robin de pool de ANIs."""

    def setUp(self):
        if isinstance(sys.modules.get("redis"), MagicMock):
            del sys.modules["redis"]
        import services.route_validator as rv

        importlib.reload(rv)
        self.RouteValidator = rv.RouteValidator
        self.resolve_numero_origen = rv.resolve_numero_origen
        self.redis = MagicMock()
        self.validator = self.RouteValidator(redis_client=self.redis)
        self.RouteValidator._CALLERID_CACHE.clear()
        self.RouteValidator._CALLERID_CACHE_BY_ROUTE.clear()

    def test_returns_none_when_anipool_not_set(self):
        self.redis.hget.return_value = None
        self.assertIsNone(self.validator.next_pool_ani("42"))
        self.redis.rpoplpush.assert_not_called()

    def test_round_robin_returns_distinct_values(self):
        self.redis.hget.return_value = "1"
        self.redis.rpoplpush.side_effect = ["541111111111", "541122222222"]
        first = self.validator.next_pool_ani("42")
        second = self.validator.next_pool_ani("42")
        self.assertEqual(first, "541111111111")
        self.assertEqual(second, "541122222222")
        self.assertEqual(self.redis.rpoplpush.call_count, 2)

    def test_empty_list_returns_none(self):
        self.redis.hget.return_value = "1"
        self.redis.rpoplpush.return_value = None
        self.assertIsNone(self.validator.next_pool_ani("42"))

    def test_get_trunk_callerid_does_not_rotate_pool(self):
        """get_trunk_callerid no llama rpoplpush aunque ANIPOOL=1."""
        self.redis.hget.side_effect = lambda k, f: {
            ("OML:CAMP:42", "OUTCID"): "541168428824",
            ("OML:CAMP:42", "ANIPOOL"): "1",
        }.get((k, f))
        result = self.validator.get_trunk_callerid("42")
        self.assertEqual(result, "541168428824")
        self.redis.rpoplpush.assert_not_called()

    def test_resolve_numero_origen_prefers_context_pstn_callerid(self):
        context = MagicMock()
        context.pstn_callerid = "541199999999"
        self.validator.get_trunk_callerid = MagicMock(return_value="541100000000")
        result = self.resolve_numero_origen(
            self.validator, "42", context=context
        )
        self.assertEqual(result, "541199999999")
        self.validator.get_trunk_callerid.assert_not_called()

    def test_resolve_numero_origen_falls_back_to_static(self):
        self.validator.get_trunk_callerid = MagicMock(return_value="541100000000")
        result = self.resolve_numero_origen(self.validator, "42")
        self.assertEqual(result, "541100000000")
