import websocket
import threading
import time
import logging
import json
import ssl
import os
import pwd
import grp
import re
import datetime
import gc
import base64
import tarfile
import shutil
import requests
from requests.exceptions import HTTPError

# Configuración de logging
logger = logging.getLogger("asyncio")
logFormatter = logging.Formatter(fmt='%(asctime)s :: %(levelname)-8s :: %(message)s')
sh = logging.StreamHandler()  # Utilizar StreamHandler para stdout
sh.setFormatter(logFormatter)
logger.addHandler(sh)
logger.setLevel(logging.INFO)
websocket.enableTrace(False)

class ARI:

    def __init__(self, user=None, password=None, host=None, port=None):
        host_value = host if host is not None else os.getenv('ARI_HOST', 'acd-server')
        # Soporte para múltiples hosts separados por |
        self.hosts = [h.strip() for h in host_value.split('|')] if '|' in host_value else [host_value]
        self.host = self.hosts[0]  # Mantener compatibilidad con código existente
        self.port = port if port is not None else os.getenv('ARI_PORT', '7088')
        self.user = user if user is not None else os.getenv('ARI_USER', 'omnileads')
        self.password = password if password is not None else os.getenv('ARI_PASS', 'password')

    def post(self, route, payload=None, headers=None):
        uri = f'http://{self.host}:{self.port}/ari/{route}'
        logging.info(f"URI: {uri}, Payload: {payload}, Headers: {headers}")
        response = requests.post(uri, auth=(self.user, self.password), json=payload, headers=headers)

        if response.status_code == 204 or not response.text:
            logging.info(f"No content in response. Status Code: {response.status_code}")
            return None
        else:
            try:
                response_json = response.json()
                logging.info(f"Response: {response_json}")
                return response_json
            except ValueError:
                logging.error(f"Error parsing JSON: {response.text}, Status Code: {response.status_code}")
                return response

    def get(self, route):
        uri = f'http://{self.host}:{self.port}/ari/{route}'
        response = requests.get(uri, auth=(self.user, self.password))
        try:
            return response.json()
        except ValueError:
            logging.error(f"GET Error parsing JSON: {response.text}, Status Code: {response.status_code}")
            return response

    def put(self, route, payload=None, headers=None):
        uri = f'http://{self.host}:{self.port}/ari/{route}'
        logging.info(f"URI: {uri}, Payload: {payload}, Headers: {headers}")
        response = requests.put(uri, auth=(self.user, self.password), json=payload, headers=headers)

        if response.status_code == 204 or not response.text:
            logging.info(f"No content in response. Status Code: {response.status_code}")
            return None
        else:
            try:
                response_json = response.json()
                logging.info(f"Response: {response_json}")
                return response_json
            except ValueError:
                logging.error(f"Error parsing JSON: {response.text}, Status Code: {response.status_code}")
                return response

    def delete(self, route):
        uri = f'http://{self.host}:{self.port}/ari/{route}'
        return requests.delete(uri, auth=(self.user, self.password))

    def reload_module(self, module_name):
        route = f'asterisk/modules/{module_name}'
        all_success = True
        
        # Iterar sobre todos los hosts de Asterisk
        for host in self.hosts:
            uri = f'http://{host}:{self.port}/ari/{route}'
            logging.info(f"URI: {uri}")
            try:
                response = requests.put(uri, auth=(self.user, self.password))
                if response.status_code in (200, 204):
                    logging.info(f"Module {module_name} reloaded successfully on {host}.")
                else:
                    logging.error(f"Failed to reload module {module_name} on {host}: {response.status_code}")
                    all_success = False
            except Exception as e:
                logging.error(f"Error reloading module {module_name} on {host}: {e}")
                all_success = False
        
        return all_success

    def unload_module(self, module_name):
        """DELETE /ari/asterisk/modules/{moduleName} en todos los hosts."""
        route = f'asterisk/modules/{module_name}'
        all_success = True
        for host in self.hosts:
            uri = f'http://{host}:{self.port}/ari/{route}'
            logging.info(f"URI DELETE: {uri}")
            try:
                response = requests.delete(uri, auth=(self.user, self.password))
                if response.status_code in (200, 204):
                    logging.info(f"Module {module_name} unloaded successfully on {host}.")
                else:
                    logging.error(
                        f"Failed to unload module {module_name} on {host}: "
                        f"{response.status_code}"
                    )
                    all_success = False
            except Exception as e:
                logging.error(f"Error unloading module {module_name} on {host}: {e}")
                all_success = False
        return all_success

    def load_module(self, module_name):
        """POST /ari/asterisk/modules/{moduleName} en todos los hosts."""
        route = f'asterisk/modules/{module_name}'
        all_success = True
        for host in self.hosts:
            uri = f'http://{host}:{self.port}/ari/{route}'
            logging.info(f"URI POST: {uri}")
            try:
                response = requests.post(uri, auth=(self.user, self.password))
                if response.status_code in (200, 204):
                    logging.info(f"Module {module_name} loaded successfully on {host}.")
                else:
                    logging.error(
                        f"Failed to load module {module_name} on {host}: "
                        f"{response.status_code}"
                    )
                    all_success = False
            except Exception as e:
                logging.error(f"Error loading module {module_name} on {host}: {e}")
                all_success = False
        return all_success

OML_SERVER = os.getenv('OMNILEADS_HOSTNAME') or 'localhost'
OML_INTERNAL_SECRET = os.getenv('OML_INTERNAL_SECRET', '')
WSURL = f'wss://{OML_SERVER}/consumers/stream/asterisk/conf/updater'
CONF_FILES_PATH = '/home/omnileads/astconf/'
ASTERISK_SOUND_FILES = '/home/omnileads/sounds/'
CUSTOM_AUDIO_FILES_PATH = f'{ASTERISK_SOUND_FILES}oml/'
MOH_AUDIO_FILES_PATH = f'{ASTERISK_SOUND_FILES}moh/'
OML_SOUNDS_OWNER = 'omnileads'
_LANGUAGE_RE = re.compile(r'^[a-z]{2}$')
_PEM_BEGIN = '-----BEGIN CERTIFICATE-----'
_PEM_END = '-----END CERTIFICATE-----'


def _env_flag(name, default):
    raw = os.getenv(name)
    if raw is None or str(raw).strip() == '':
        return default
    return str(raw).strip().lower() not in ('0', 'false', 'no', 'off')


def _first_pem_certificate(pem_text):
    start = pem_text.find(_PEM_BEGIN)
    stop = pem_text.find(_PEM_END, start)
    if start < 0 or stop < 0:
        raise ValueError('PEM sin certificado')
    return pem_text[start:stop + len(_PEM_END)] + '\n'


def websocket_sslopt():
    """TLS del WSS hacia nginx.

    OML_WS_CA_FILE pinea solo el leaf que presenta nginx. OMNILEADS_HOSTNAME es
    la IP de LAN y no está en el SAN, así que el pin sustituye al chequeo de
    nombre: un certificado distinto no verifica. Sin pin se usan las CA del
    sistema y se comprueba el hostname. OMNILEADS_VERIFY_SSL=false apaga ambas.
    """
    if not _env_flag('OMNILEADS_VERIFY_SSL', True):
        logger.warning(
            'OMNILEADS_VERIFY_SSL deshabilitado: el WSS no autentica al servidor'
        )
        return {'cert_reqs': ssl.CERT_NONE, 'check_hostname': False}

    ca_file = os.getenv('OML_WS_CA_FILE', '').strip()
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    ctx.verify_mode = ssl.CERT_REQUIRED
    if ca_file:
        if not os.path.isfile(ca_file):
            logger.error('OML_WS_CA_FILE no existe (%s); se rechaza el WSS', ca_file)
            ctx.check_hostname = True
            return {'context': ctx}
        partial = getattr(ssl, 'VERIFY_X509_PARTIAL_CHAIN', 0)
        if not partial:
            logger.error('OpenSSL sin partial chain; se rechaza el pin de %s', ca_file)
            ctx.check_hostname = True
            return {'context': ctx}
        with open(ca_file, encoding='ascii') as handle:
            leaf = _first_pem_certificate(handle.read())
        # El leaf de nginx está firmado por una CA privada que no viaja en cert.pem.
        # Partial chain lo acepta como ancla y rechaza cualquier otro certificado.
        ctx.check_hostname = False
        ctx.verify_flags |= partial
        ctx.load_verify_locations(cadata=leaf)
        logger.info('WSS verifica el certificado pinneado en %s', ca_file)
        return {'context': ctx}

    ctx.check_hostname = True
    ctx.load_default_certs(ssl.Purpose.SERVER_AUTH)
    logger.info('WSS verifica contra las CA del sistema y el hostname')
    return {'context': ctx}


def _is_safe_segment(part):
    if not isinstance(part, str) or not part or part in ('.', '..'):
        return False
    if len(part) > 200 or part.startswith('.'):
        return False
    return '/' not in part and '\\' not in part and '\x00' not in part


def _relative_parts(relative):
    if not isinstance(relative, str) or not relative or '\x00' in relative:
        return None
    relative = relative.replace('\\', '/')
    if relative.startswith('/'):
        return None
    parts = relative.split('/')
    if not parts or any(not _is_safe_segment(part) for part in parts):
        return None
    return parts


def _is_under(root, path):
    root_real = os.path.realpath(root)
    path_real = os.path.realpath(path)
    return path_real == root_real or path_real.startswith(root_real + os.sep)


def _path_under_root(root, *parts):
    if not parts or any(not _is_safe_segment(part) for part in parts):
        return None
    root_real = os.path.realpath(root)
    current = root_real
    for part in parts:
        current = os.path.join(current, part)
        if os.path.islink(current) or not _is_under(root_real, current):
            return None
    return current


def _prepare_file_under(root, relative):
    parts = _relative_parts(relative)
    if not parts:
        return None
    root_real = os.path.realpath(root)
    os.makedirs(root_real, exist_ok=True)
    current = root_real
    for part in parts[:-1]:
        current = os.path.join(current, part)
        if os.path.islink(current):
            return None
        os.makedirs(current, exist_ok=True)
        if not _is_under(root_real, current):
            return None
    dest = os.path.join(current, parts[-1])
    if os.path.islink(dest) or not _is_under(root_real, dest):
        return None
    return dest


def _audio_destination(archivo, create_dirs):
    if not isinstance(archivo, str) or not archivo or '\x00' in archivo:
        return None
    normalized = archivo.replace('\\', '/')
    folder = os.path.split(normalized)[0]
    if folder == '':
        root = CUSTOM_AUDIO_FILES_PATH
        relative = os.path.basename(normalized)
    else:
        root = ASTERISK_SOUND_FILES
        relative = normalized
    if create_dirs:
        return _prepare_file_under(root, relative)
    parts = _relative_parts(relative)
    if not parts:
        return None
    return _path_under_root(root, *parts)


def _tar_member_target(dest_dir, member_name):
    if not isinstance(member_name, str) or not member_name or '\x00' in member_name:
        return None
    if member_name.startswith('/') or member_name.startswith('\\'):
        return None
    parts = []
    for part in member_name.replace('\\', '/').split('/'):
        if part in ('', '.'):
            continue
        if not _is_safe_segment(part):
            return None
        parts.append(part)
    if not parts:
        return os.path.realpath(dest_dir)
    return _path_under_root(dest_dir, *parts)


def _is_tar_metadata(member):
    metadata = (
        getattr(tarfile, 'XHDTYPE', None),
        getattr(tarfile, 'XGLTYPE', None),
        getattr(tarfile, 'GNUTYPE_LONGNAME', None),
        getattr(tarfile, 'GNUTYPE_LONGLINK', None),
    )
    return member.type in metadata


def _safe_extract_tar(tar_path, dest_dir):
    dest_real = os.path.realpath(dest_dir)
    with tarfile.open(tar_path) as tar:
        for member in tar.getmembers():
            if _is_tar_metadata(member):
                continue
            if not (member.isdir() or member.isfile()):
                raise ValueError('miembro tar no permitido: {0}'.format(member.name))
            if _tar_member_target(dest_real, member.name) is None:
                raise ValueError('miembro tar fuera de directorio: {0}'.format(member.name))
        kwargs = {}
        if hasattr(tarfile, 'data_filter'):
            kwargs['filter'] = 'data'
        tar.extractall(dest_real, **kwargs)


class WebsocketClient(object):
    def __init__(self, ws_url, logger):
        super().__init__()
        self.logger = logger
        self.ws_url = ws_url
        self.regenerar_configuracion = RegenerarConfiguracion(logger)

    def run_forever(self):
        self._start_websocket_client()
        self.ws.run_forever(skip_utf8_validation=True, sslopt=websocket_sslopt())

    def on_message(self, ws, message):
        self.regenerar_configuracion.procesa_stream(message)

    def on_error(self, ws, error):
        self.logger.error(self._log_msg(error))

    def on_open(self, ws):
        CONN_LOG = 'Websocket connected'
        self.logger.info(self._log_msg(CONN_LOG))

    def on_close(self, ws, close_status_code=None, close_msg=None):
        CONN_LOG = 'Websocket connection closed'
        self.logger.error(self._log_msg(CONN_LOG))

    def _start_websocket_client(self):
        self.ws = websocket.WebSocketApp(
            self.ws_url,
            header={'X-OML-INTERNAL-SECRET': OML_INTERNAL_SECRET},
            on_message=self.on_message,
            on_error=self.on_error,
            on_close=self.on_close)
        self.ws.on_open = self.on_open

    def start(self):
        RESTARTING_LOG = 'Reconnecting after 5 secs'
        while True:
            try:
                wst = threading.Thread(target=self.run_forever)
                wst.daemon = True
                wst.start()
                wst.join()
            except Exception as e:
                gc.collect()
                self.logger.error(self._log_msg(e))
            self.logger.info(self._log_msg(RESTARTING_LOG))
            time.sleep(10)

    def _log_msg(self, message):
        return f'{datetime.datetime.now()}:-{message}'


class RegenerarConfiguracion(object):
    RELOAD_RES_PJSIP = 'res_pjsip.so'
    RELOAD_RES_MOH = 'res_musiconhold.so'
    RELOAD_APP_AMD = 'app_amd.so'

    COMANDOS = {
        'oml_pjsip_trunks.conf': RELOAD_RES_PJSIP,
        'oml_moh.conf': RELOAD_RES_MOH,
        'oml_amd.conf': RELOAD_APP_AMD,
    }

    IGNORED_CONF_FILES = {
        'oml_pjsip_agents.conf',
    }

    def __init__(self, logger):
        super().__init__()
        self.logger = logger
        self.ari = ARI()

    def procesa_stream(self, stream_data):
        lista_data = self._json_string_a_lista(stream_data)
        self.logger.info('--- Procesando mensaje ---')

        # Audios/dirs primero, confs después: el reload MOH corre con WAV en disco.
        conf_files = []
        media_ops = []
        for archivo in lista_data:
            tipo_archivo = archivo['type']
            self.logger.info(f'  -- Clasificando archivo de tipo: {tipo_archivo}')
            if tipo_archivo == 'CONF_FILE':
                conf_files.append(archivo)
            else:
                media_ops.append(archivo)

        moh_reload_needed = False
        comandos = []

        for archivo in media_ops:
            tipo_archivo = archivo['type']
            self.logger.info(f'  -- Procesando archivo de tipo: {tipo_archivo}')
            if tipo_archivo == 'AUDIO_CUSTOM' and archivo['action'] == 'COPY':
                self._escribe_audio_custom(archivo)
                moh_reload_needed = True
            elif tipo_archivo == 'AUDIO_CUSTOM' and archivo['action'] == 'DELETE':
                self._delete_audio_custom(archivo)
                moh_reload_needed = True
            elif tipo_archivo == 'ASTERISK_SOUNDS' and archivo['action'] == 'COPY':
                self._escribe_asterisk_sounds(archivo)
            elif tipo_archivo == 'ASTERISK_PLAY_LIST_DIR' and archivo['action'] == 'DELETE':
                self._delete_playlist_files(archivo)
                moh_reload_needed = True

        for archivo in conf_files:
            if archivo['archivo'] in self.IGNORED_CONF_FILES:
                self.logger.info(
                    f'  -- Se omite archivo deprecado: {archivo["archivo"]}'
                )
                continue
            self.logger.info('  -- Procesando archivo de tipo: CONF_FILE')
            if self._escribe_archivo_conf(archivo):
                comando = self._get_comando_regeneracion_asterisk(archivo['archivo'])
                if comando == self.RELOAD_RES_MOH:
                    moh_reload_needed = True
                elif comando and comando not in comandos:
                    comandos.append(comando)
            else:
                self.logger.error('ERROR')

        self._ejecutar_comandos(comandos)
        if moh_reload_needed:
            self._reload_moh_module()

    def _ensure_moh_directories_from_conf(self, content):
        """
        Crea dirs referenciados por directory= en oml_moh.conf antes del reload.
        Paths relativos sounds/... viven en el volume compartido ASTERISK_SOUND_FILES.
        """
        if not content:
            return
        for match in re.finditer(
            r'^\s*directory\s*=\s*(\S+)', content, flags=re.MULTILINE | re.IGNORECASE
        ):
            raw = match.group(1).strip().strip('"').strip("'")
            if not raw:
                continue
            local_path = self._resolve_moh_directory_on_worker(raw)
            if not local_path:
                continue
            try:
                os.makedirs(local_path, exist_ok=True)
                self._chown_omnileads(local_path)
                self.logger.info(f'  -- MOH directory ensured: {local_path}')
            except OSError as e:
                self.logger.error(f'  -- Error creating MOH directory {local_path}: {e}')

    def _resolve_moh_directory_on_worker(self, directory_value):
        """
        Mapea directory= del conf Asterisk al path del conf-generator.
        sounds/moh/X -> {ASTERISK_SOUND_FILES}moh/X
        """
        raw = directory_value.strip().strip('"').strip("'")
        if raw.startswith('./'):
            raw = raw[2:]
        if raw.startswith('sounds/'):
            relative = raw[len('sounds/'):]
        elif raw.startswith('/var/lib/asterisk/sounds/'):
            relative = raw[len('/var/lib/asterisk/sounds/'):]
        else:
            # moh/... estático bajo /var/lib/asterisk/moh (no está en este volume)
            self.logger.debug(
                '  -- Skipping MOH dir ensure for non-sounds path: %s', directory_value
            )
            return None
        parts = _relative_parts(relative)
        if not parts:
            self.logger.error('  -- MOH directory rechazado: %s', directory_value)
            return None
        return _path_under_root(ASTERISK_SOUND_FILES, *parts)

    def _reload_moh_module(self):
        """
        Unload+load de res_musiconhold.so.
        Un module reload no reincorpora clases que fallaron al cargar (dir ausente).
        """
        module = self.RELOAD_RES_MOH
        self.logger.info(f'  -- Ejecutando unload+load: {module}')
        unloaded = self.ari.unload_module(module)
        if not unloaded:
            self.logger.warning(
                f'  -- unload {module} falló; intentando reload como fallback'
            )
            self._ejecutar_comando(module)
            return
        loaded = self.ari.load_module(module)
        if loaded:
            self.logger.info(f'  -- {module} unload+load exitoso')
        else:
            self.logger.error(
                f'  -- load {module} falló tras unload; intentando reload'
            )
            self._ejecutar_comando(module)

    def _chown_omnileads(self, path):
        """Si corre como root, asigna ownership omnileads al path tocado."""
        if not path or not os.path.exists(path):
            return
        if not (_is_under(CONF_FILES_PATH, path) or _is_under(ASTERISK_SOUND_FILES, path)):
            self.logger.error('chown rechazado fuera del directorio de trabajo: %s', path)
            return
        if hasattr(os, 'geteuid') and os.geteuid() != 0:
            return
        try:
            uid = pwd.getpwnam(OML_SOUNDS_OWNER).pw_uid
            gid = grp.getgrnam(OML_SOUNDS_OWNER).gr_gid
        except KeyError:
            self.logger.warning(
                f'  User/group {OML_SOUNDS_OWNER} not found; skipping chown of {path}'
            )
            return
        try:
            if os.path.isdir(path):
                for root, dirs, files in os.walk(path):
                    os.chown(root, uid, gid)
                    for name in dirs:
                        os.chown(os.path.join(root, name), uid, gid)
                    for name in files:
                        os.chown(os.path.join(root, name), uid, gid)
            else:
                os.chown(path, uid, gid)
        except OSError as e:
            self.logger.warning(f'  chown failed for {path}: {e}')

    def _escribe_archivo_conf(self, archivo_info):
        nombre_archivo = archivo_info.get('archivo')
        contenido_archivo = archivo_info.get('content')
        parts = _relative_parts(nombre_archivo)
        if (
            not isinstance(contenido_archivo, str)
            or parts is None
            or len(parts) != 1
            or not parts[0].endswith('.conf')
        ):
            self.logger.error('nombre de conf rechazado: %s', nombre_archivo)
            return False
        try:
            dest = _prepare_file_under(CONF_FILES_PATH, parts[0])
            if dest is None:
                self.logger.error('ruta de conf rechazada: %s', nombre_archivo)
                return False
            with open(dest, 'w', encoding='utf-8') as handle:
                handle.write(contenido_archivo)
            if parts[0] == 'oml_moh.conf':
                self._ensure_moh_directories_from_conf(contenido_archivo)
            return True
        except Exception as e:
            self.logger.error('Error creating file: %s %s', nombre_archivo, e)
            return False

    def _escribe_audio_custom(self, archivo_info):
        nombre_archivo = archivo_info.get('archivo')
        try:
            contenido_bin = base64.b64decode(str(archivo_info.get('content')))
            dest = _audio_destination(nombre_archivo, create_dirs=True)
            if dest is None:
                self.logger.error('ruta de audio rechazada: %s', nombre_archivo)
                return
            with open(dest, 'wb') as handle:
                handle.write(contenido_bin)
            self._chown_omnileads(os.path.dirname(dest))
            self.logger.info('  File: %s copied', os.path.basename(dest))
        except Exception as e:
            self.logger.error('  Error creating file: %s %s', nombre_archivo, e)

    def _escribe_asterisk_sounds(self, archivo_info):
        language = archivo_info.get('language')
        nombre_archivo = archivo_info.get('archivo')
        try:
            if not isinstance(language, str) or _LANGUAGE_RE.fullmatch(language) is None:
                self.logger.error('idioma de sounds rechazado: %s', language)
                return
            parts = _relative_parts(nombre_archivo)
            if parts is None or len(parts) != 1:
                self.logger.error('nombre de sounds rechazado: %s', nombre_archivo)
                return
            contenido_bin = base64.b64decode(str(archivo_info.get('content')))
            files_path = _prepare_file_under(ASTERISK_SOUND_FILES, language)
            if files_path is None:
                self.logger.error('ruta de sounds rechazada: %s', language)
                return
            os.makedirs(files_path, exist_ok=True)
            if os.path.islink(files_path) or not _is_under(ASTERISK_SOUND_FILES, files_path):
                self.logger.error('ruta de sounds rechazada: %s', language)
                return
            tar_path = _prepare_file_under(files_path, parts[0])
            if tar_path is None:
                self.logger.error('ruta de tar rechazada: %s', nombre_archivo)
                return
            with open(tar_path, 'wb') as handle:
                handle.write(contenido_bin)
            try:
                _safe_extract_tar(tar_path, files_path)
            finally:
                if os.path.isfile(tar_path):
                    os.remove(tar_path)
            self._chown_omnileads(files_path)
            self.logger.info('Sounds of language : %s copied', language)
        except Exception as e:
            self.logger.error('Error creating language files: %s %s', language, e)

    def _delete_audio_custom(self, archivo_info):
        nombre_archivo = archivo_info.get('archivo')
        try:
            dest = _audio_destination(nombre_archivo, create_dirs=False)
            if dest is None or os.path.islink(dest) or not os.path.isfile(dest):
                self.logger.error('ruta de audio rechazada: %s', nombre_archivo)
                return
            os.remove(dest)
            self.logger.info('File: %s deleted', os.path.basename(dest))
        except Exception as e:
            self.logger.error('Error deleting file: %s %s', nombre_archivo, e)

    def _delete_playlist_files(self, archivo_info):
        playlist = archivo_info.get('archivo')
        try:
            if not _is_safe_segment(playlist):
                self.logger.error('playlist rechazada: %s', playlist)
                return
            root_real = os.path.realpath(MOH_AUDIO_FILES_PATH)
            playlist_path = os.path.join(root_real, playlist)
            if (
                os.path.islink(playlist_path)
                or not os.path.isdir(playlist_path)
                or os.path.dirname(os.path.realpath(playlist_path)) != root_real
            ):
                self.logger.error('ruta de playlist rechazada: %s', playlist)
                return
            shutil.rmtree(os.path.realpath(playlist_path))
            self.logger.info('Playlist: %s deleted', playlist)
        except Exception as e:
            self.logger.error('Error deleting playlist: %s %s', playlist, e)

    def _get_comando_regeneracion_asterisk(self, nombre_archivo):
        string_command = self.COMANDOS.get(nombre_archivo, False)
        if string_command:
            info = f'  -- El archivo {nombre_archivo} requiere ejecucion de: reload {string_command}'
            self.logger.info(info)
            return string_command
        else:
            self.logger.error(f'Comando no registrado para archivo: {nombre_archivo}')

    def _ejecutar_comandos(self, comandos):
        for comando in comandos:
            self._ejecutar_comando(comando)

    def _ejecutar_comando(self, comando):
        # Ejecutar el comando usando ARI
        self.logger.info(f'  -- Ejecutando reload: {comando}')
        success = self.ari.reload_module(comando)
        if success:
            self.logger.info(f'  -- {comando} recargado exitosamente')
        else:
            self.logger.error(f'  -- Error al recargar {comando}')

    def _json_string_a_lista(self, raw_string):
        res = {}
        try:
            lista_raw_strings = json.loads(raw_string)
            for data in lista_raw_strings:
                sanitized_json_string = str(data) \
                    .replace("'", "\"") \
                    .replace("\n", "\\n")
                json_data = json.loads(sanitized_json_string)
                if 'archivo' in json_data:
                    nombre_archivo = json_data.get('archivo')
                    data_previa = res.get(nombre_archivo, None)
                    if data_previa is None or data_previa['stream_id'] < json_data['stream_id']:
                        res[nombre_archivo] = json_data
        except Exception as e1:
            logger.error(e1)

        return list(res.values())


if __name__ == "__main__":
    ws_client = WebsocketClient(WSURL, logger)
    ws_client.start()
