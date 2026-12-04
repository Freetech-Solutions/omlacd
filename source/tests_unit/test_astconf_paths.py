"""Rutas, tar y TLS del worker astconf no salen del directorio de trabajo."""

import io
import os
import shutil
import ssl
import subprocess
import sys
import tarfile
import tempfile
import unittest
from unittest.mock import patch

WORKERS_DIR = os.path.join(os.path.dirname(__file__), '..', 'workers')
if WORKERS_DIR not in sys.path:
    sys.path.insert(0, os.path.abspath(WORKERS_DIR))

import astconf  # noqa: E402


def _worker(conf_dir, sounds_dir):
    astconf.CONF_FILES_PATH = conf_dir + os.sep
    astconf.ASTERISK_SOUND_FILES = sounds_dir + os.sep
    astconf.CUSTOM_AUDIO_FILES_PATH = os.path.join(sounds_dir, 'oml') + os.sep
    astconf.MOH_AUDIO_FILES_PATH = os.path.join(sounds_dir, 'moh') + os.sep
    return astconf.RegenerarConfiguracion(astconf.logger)


def _self_signed_pem(path):
    subprocess.check_call([
        'openssl', 'req', '-x509', '-newkey', 'rsa:2048', '-keyout', path + '.key',
        '-out', path, '-days', '1', '-nodes', '-subj', '/CN=astconf-test',
    ], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


class TestAstconfPaths(unittest.TestCase):

    def setUp(self):
        self._saved = (
            astconf.CONF_FILES_PATH,
            astconf.ASTERISK_SOUND_FILES,
            astconf.CUSTOM_AUDIO_FILES_PATH,
            astconf.MOH_AUDIO_FILES_PATH,
        )
        self.tmp = tempfile.mkdtemp()
        self.conf = os.path.join(self.tmp, 'astconf')
        self.sounds = os.path.join(self.tmp, 'sounds')
        os.makedirs(self.conf)
        os.makedirs(self.sounds)
        self.worker = _worker(self.conf, self.sounds)

    def tearDown(self):
        (
            astconf.CONF_FILES_PATH,
            astconf.ASTERISK_SOUND_FILES,
            astconf.CUSTOM_AUDIO_FILES_PATH,
            astconf.MOH_AUDIO_FILES_PATH,
        ) = self._saved
        shutil.rmtree(self.tmp)

    def test_conf_se_escribe_dentro_del_directorio(self):
        ok = self.worker._escribe_archivo_conf({
            'archivo': 'oml_queues.conf',
            'content': 'queues\n',
        })
        self.assertTrue(ok)
        with open(os.path.join(self.conf, 'oml_queues.conf'), encoding='utf-8') as handle:
            self.assertEqual(handle.read(), 'queues\n')

    def test_conf_con_traversal_no_escribe_afuera(self):
        outside = os.path.join(self.tmp, 'fuera.conf')
        ok = self.worker._escribe_archivo_conf({
            'archivo': '../../fuera.conf',
            'content': 'pwn',
        })
        self.assertFalse(ok)
        self.assertFalse(os.path.exists(outside))

    def test_audio_custom_y_moh_quedan_bajo_sounds(self):
        self.worker._escribe_audio_custom({
            'archivo': 'aviso.wav',
            'content': 'QQ==',
        })
        self.worker._escribe_audio_custom({
            'archivo': 'moh/sala/espera.wav',
            'content': 'QQ==',
        })
        self.assertTrue(os.path.isfile(os.path.join(self.sounds, 'oml', 'aviso.wav')))
        self.assertTrue(os.path.isfile(os.path.join(self.sounds, 'moh', 'sala', 'espera.wav')))

    def test_audio_traversal_y_symlink_se_rechazan(self):
        outside = os.path.join(self.tmp, 'fuera.wav')
        self.worker._escribe_audio_custom({
            'archivo': '../../fuera.wav',
            'content': 'QQ==',
        })
        self.assertFalse(os.path.exists(outside))

        link = os.path.join(self.sounds, 'escape')
        os.symlink(self.tmp, link)
        self.worker._escribe_audio_custom({
            'archivo': 'escape/fuera.wav',
            'content': 'QQ==',
        })
        self.assertFalse(os.path.exists(outside))

    def test_delete_audio_no_borra_fuera(self):
        outside = os.path.join(self.tmp, 'mantener.wav')
        with open(outside, 'wb') as handle:
            handle.write(b'x')
        kept = os.path.join(self.sounds, 'oml', 'aviso.wav')
        os.makedirs(os.path.dirname(kept))
        with open(kept, 'wb') as handle:
            handle.write(b'x')
        self.worker._delete_audio_custom({'archivo': '../../mantener.wav'})
        self.worker._delete_audio_custom({'archivo': 'aviso.wav'})
        self.assertTrue(os.path.isfile(outside))
        self.assertFalse(os.path.exists(kept))

    def test_delete_playlist_no_borra_fuera(self):
        outside = os.path.join(self.tmp, 'no-borrar')
        os.makedirs(outside)
        playlist = os.path.join(self.sounds, 'moh', 'sala')
        os.makedirs(playlist)
        self.worker._delete_playlist_files({'archivo': '../../no-borrar'})
        self.worker._delete_playlist_files({'archivo': 'sala'})
        self.assertTrue(os.path.isdir(outside))
        self.assertFalse(os.path.exists(playlist))

    def test_moh_directory_rechaza_traversal(self):
        self.assertIsNone(
            self.worker._resolve_moh_directory_on_worker('sounds/../../../../tmp/evil')
        )
        self.assertIsNone(
            self.worker._resolve_moh_directory_on_worker(
                '/var/lib/asterisk/sounds/../../etc'
            )
        )
        resolved = self.worker._resolve_moh_directory_on_worker('sounds/moh/sala')
        absolute = self.worker._resolve_moh_directory_on_worker(
            '/var/lib/asterisk/sounds/moh/sala'
        )
        self.assertEqual(resolved, absolute)
        self.assertTrue(resolved.startswith(os.path.realpath(self.sounds) + os.sep))
        self.assertTrue(resolved.endswith(os.path.join('moh', 'sala')))

    def test_tar_slip_no_escribe_fuera_y_el_miembro_sano_si(self):
        outside = os.path.join(self.tmp, 'slip.txt')
        bad = os.path.join(self.tmp, 'bad.tar')
        with tarfile.open(bad, 'w') as tar:
            payload = b'pwn'
            info = tarfile.TarInfo(name='../slip.txt')
            info.size = len(payload)
            tar.addfile(info, io.BytesIO(payload))
        self.worker._escribe_asterisk_sounds({
            'archivo': 'bad.tar',
            'language': 'en',
            'content': _b64(bad),
        })
        self.assertFalse(os.path.exists(outside))

        good = os.path.join(self.tmp, 'good.tar')
        with tarfile.open(good, 'w') as tar:
            payload = b'ok'
            info = tarfile.TarInfo(name='ok.wav')
            info.size = len(payload)
            tar.addfile(info, io.BytesIO(payload))
        self.worker._escribe_asterisk_sounds({
            'archivo': 'good.tar',
            'language': 'en',
            'content': _b64(good),
        })
        self.assertTrue(os.path.isfile(os.path.join(self.sounds, 'en', 'ok.wav')))
        self.assertFalse(os.path.exists(os.path.join(self.sounds, 'en', 'good.tar')))

    def test_idioma_con_traversal_se_rechaza(self):
        self.worker._escribe_asterisk_sounds({
            'archivo': 'x.tar',
            'language': '../../tmp',
            'content': 'QQ==',
        })
        self.assertFalse(os.path.exists(os.path.join(self.tmp, 'tmp')))


def _b64(path):
    import base64
    with open(path, 'rb') as handle:
        return base64.b64encode(handle.read()).decode('ascii')


class TestAstconfTls(unittest.TestCase):

    def test_por_defecto_verifica_hostname_y_ca(self):
        env = os.environ.copy()
        env.pop('OMNILEADS_VERIFY_SSL', None)
        env.pop('OML_WS_CA_FILE', None)
        with patch.dict(os.environ, env, clear=True):
            opt = astconf.websocket_sslopt()
        ctx = opt['context']
        self.assertEqual(ctx.verify_mode, ssl.CERT_REQUIRED)
        self.assertTrue(ctx.check_hostname)
        self.assertNotIn('cert_reqs', opt)

    def test_pin_de_leaf_no_acepta_cert_none(self):
        tmp = tempfile.mkdtemp()
        try:
            pem = os.path.join(tmp, 'cert.pem')
            _self_signed_pem(pem)
            with open(pem, encoding='ascii') as handle:
                original = handle.read()
            with open(pem, 'w', encoding='ascii') as handle:
                handle.write(original + original)
            env = os.environ.copy()
            env['OMNILEADS_VERIFY_SSL'] = 'true'
            env['OML_WS_CA_FILE'] = pem
            with patch.dict(os.environ, env, clear=True):
                opt = astconf.websocket_sslopt()
            ctx = opt['context']
            self.assertEqual(ctx.verify_mode, ssl.CERT_REQUIRED)
            self.assertFalse(ctx.check_hostname)
            self.assertTrue(ctx.verify_flags & ssl.VERIFY_X509_PARTIAL_CHAIN)
        finally:
            shutil.rmtree(tmp)

    def test_pin_inexistente_sigue_exigiendo_verificacion(self):
        env = os.environ.copy()
        env['OMNILEADS_VERIFY_SSL'] = 'true'
        env['OML_WS_CA_FILE'] = os.path.join(tempfile.gettempdir(), 'no-existe-astconf.pem')
        with patch.dict(os.environ, env, clear=True):
            opt = astconf.websocket_sslopt()
        ctx = opt['context']
        self.assertEqual(ctx.verify_mode, ssl.CERT_REQUIRED)
        self.assertTrue(ctx.check_hostname)

    def test_verify_ssl_false_es_opt_out_explicito(self):
        env = os.environ.copy()
        env['OMNILEADS_VERIFY_SSL'] = 'false'
        env.pop('OML_WS_CA_FILE', None)
        with patch.dict(os.environ, env, clear=True):
            opt = astconf.websocket_sslopt()
        self.assertEqual(opt['cert_reqs'], ssl.CERT_NONE)
        self.assertFalse(opt['check_hostname'])
