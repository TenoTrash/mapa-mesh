#!/usr/bin/env python3
# -*- coding: utf-8 -*-

# =============================================================================
# mapa-mesh — v1.0
# Muestra nodos Meshtastic con GPS en un mapa local.
# =============================================================================

import os
import json
import time
import math
import queue
import signal
import statistics
import threading
import logging
import logging.handlers
from dataclasses import dataclass
from typing import Dict, Optional, List

from flask import Flask, Response, jsonify
from flask_socketio import SocketIO
from pubsub import pub

import meshtastic.serial_interface

import os as _os_log
_LOG_FILE = _os_log.path.join(_os_log.path.dirname(_os_log.path.abspath(__file__)), "mapa_mesh.log")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.StreamHandler(),                              # consola
        logging.handlers.RotatingFileHandler(                # archivo rotativo
            _LOG_FILE,
            maxBytes=5 * 1024 * 1024,   # 5 MB por archivo
            backupCount=3,               # hasta 3 archivos de backup
            encoding="utf-8",
        ),
    ]
)
log = logging.getLogger("mapa-mesh")
log.info(f"Log guardado en: {_LOG_FILE}")

# =============================================================================
#                               CONFIGURACION
# =============================================================================

SERIAL_PORT   = "/dev/ttyACM0"
BIND_HOST     = "0.0.0.0"
BIND_PORT     = 8080

# Coordenadas de TU nodo (sin GPS — editá esto cada vez que cambies de lugar)
HOME_LAT      = -34.6037   # editá con la ubicación de tu nodo
HOME_LON      = -58.3816

# Centro inicial del mapa y zoom
MAP_CENTER_LAT  = HOME_LAT
MAP_CENTER_LON  = HOME_LON
MAP_CENTER_ZOOM = 11

# Borrar nodos no escuchados después de N horas
PRUNE_AFTER_SEC = 36 * 60 * 60

# Ocultar la posición GPS (sin borrar el nodo) si no se recibe un fix fresco
# después de N horas — el nodo sigue en la lista, pero el pin desaparece.
GPS_STALE_AFTER_SEC = 36 * 60 * 60

# Ranking "nodo más viajero" (km recorridos = distancia acumulada entre fixes).
# Filtros para que el número tenga sentido:
#   • TRAVEL_MIN_MOVE_M: tramos más cortos que esto se consideran jitter de GPS
#     y NO se suman (un nodo quieto baila unos metros entre fixes).
#   • TRAVEL_MAX_GAP_SEC: si entre dos fixes pasó más tiempo que esto, no se
#     suma ese tramo — el nodo "reapareció" lejos sin que lo viéramos moverse.
TRAVEL_MIN_MOVE_M  = 30
TRAVEL_MAX_GAP_SEC = 60 * 60

# Resetear la NodeDB del nodo local (conectado por serial) cada N horas,
# para no acumular indefinidamente nodos/posiciones viejas en el firmware.
NODEDB_RESET_INTERVAL_SEC = 72 * 60 * 60

# =============================================================================
#         AUDITORÍA DE POSICIONES (POSITION_APP) — "GPS al pedo" vs real
# =============================================================================
# Diagnóstico de channel utilization: distingue nodos que inundan la red con
# POSITION_APP sin moverse de los que realmente se desplazan. Cada POSITION_APP
# se persiste en un archivo JSON-lines aparte (sobrevive al reinicio cada ~6 h);
# el endpoint /export/gps_audit.csv calcula métricas y clasifica por nodo.
#
# Todos los umbrales están acá arriba para tocarlos sin bucear el código.

_HERE = os.path.dirname(os.path.abspath(__file__))

GPS_AUDIT_FILE           = os.path.join(_HERE, "gps_audit.jsonl")  # un JSON por línea
GPS_AUDIT_RETENTION_DAYS = 7                 # se descartan registros más viejos
GPS_AUDIT_QUEUE_MAX      = 20000             # cola en memoria (si se llena, se descarta)
GPS_AUDIT_DEFAULT_WINDOW = "24h"
GPS_AUDIT_WINDOWS        = {                  # ?window=... aceptados
    "6h": 6 * 3600,
    "24h": 24 * 3600,
    "7d": 7 * 86400,
}
# Acceso: por defecto solo 127.0.0.1. Si se setea un token (no vacío), también
# responde con ?token=<GPS_AUDIT_TOKEN> desde cualquier IP. Expone patrones de
# movimiento de terceros: no lo abras sin querer.
GPS_AUDIT_TOKEN          = ""

# Umbrales de clasificación
AUDIT_FULL_PRECISION_BITS = 30      # ≥ esto (de 32) se considera "precisión completa"
AUDIT_JITTER_M            = 50.0    # con precisión completa, movimiento < esto = ruido
AUDIT_MIN_POS             = 6       # menos posiciones espontáneas → "insuficiente"
AUDIT_MIN_HOURS           = 3.0     # menos horas observadas → "insuficiente" (si no es móvil)
AUDIT_RATE_SPAM           = 2.0     # pos/h por encima = candidato a "gps_al_pedo"
AUDIT_MAX_SPEED_KMH       = 200.0   # tramo más rápido que esto = "salto_imposible"
AUDIT_MOVIL_NET_M         = 500.0   # desplazamiento neto con precisión completa → móvil
AUDIT_INDET_CELL_M        = 1000.0  # celda mayor a esto y sin cambio → "indeterminado"
AUDIT_GAP_SEC             = 3600    # tramos con hueco mayor a esto no cuentan

# Intervalo de polling del frontend (segundos)
POLL_REFRESH_SEC = 10

# Nodos cuyo channel utilization (chutil) se promedia en el panel de estadísticas
# (id → nombre de referencia, solo para el tooltip del panel)
CHUTIL_AVG_NODES = {
    "!b03bf066": "BMCC",
    "!7bd03b78": "Pupila",
    "!37d0a4a4": "LU5AGQ",
    "!699c2ed4": "Inx4",
    "!735d0a95": "T4BV",
    "!5c6a22c4": "LW4DEV",
    "!b6fc932b": "Pelky",
    "!3ccdc9c7": "LU1DBQ",
    "!a35a61a8": "Gliptomesh_base",
    "!a0481aef": "Colegiales 1",
    "!ef23fbc0": "Tortuga",
}

# =============================================================================
#                               MODELO DE DATOS
# =============================================================================

@dataclass
class MessageEntry:
    """Un mensaje de texto recibido."""
    from_id:    str
    from_name:  str   = ""
    channel:    int   = 0
    text:       str   = ""
    timestamp:  float = 0.0


@dataclass
class NodeEntry:
    node_id:    str
    short_name: str           = ""
    long_name:  str           = ""
    lat:        Optional[float] = None
    lon:        Optional[float] = None
    alt:        Optional[float] = None
    last_seen:  float         = 0.0
    first_seen: float         = 0.0   # primera vez que se vio el nodo en esta sesión (para tasa pqts/h)
    last_gps_seen: float      = 0.0   # último fix de posición válido (distinto de last_seen)
    rssi:       Optional[float] = None
    snr:        Optional[float] = None
    hops:       Optional[int]   = None
    dist_km:    Optional[float] = None
    role:       str           = ""   # ROUTER, ROUTER_LATE, CLIENT_MUTE, CLIENT, CLIENT_HIDDEN, etc.
    packets:    int           = 0    # paquetes recibidos de este nodo en esta sesión
    tel_packets: int          = 0    # paquetes de telemetría (TELEMETRY_APP) esta sesión
    gps_packets: int          = 0    # paquetes de posición/GPS (POSITION_APP) esta sesión
    info_packets: int         = 0    # paquetes de NodeInfo (NODEINFO_APP) esta sesión
    traceroute_reqs: int      = 0    # traceroutes ORIGINADOS por este nodo, oídos por aire (recepción; no requiere TX)
    dist_traveled_km: float   = 0.0  # km recorridos (distancia acumulada entre fixes) esta sesión
    ch_util:    Optional[float] = None  # channel utilization (%) — última lectura
    chutil_sum: float         = 0.0  # acumulador para el promedio de chutil de la sesión
    chutil_n:   int           = 0    # cantidad de lecturas de chutil acumuladas


# =============================================================================
#                               ESTADO GLOBAL
# =============================================================================

nodes_lock = threading.Lock()
nodes: Dict[str, NodeEntry] = {}

# Mensajes de texto recibidos (todos los canales)
messages_lock = threading.Lock()
messages: List[MessageEntry] = []
MAX_MESSAGES = 300  # cuántos mensajes conservar en memoria

state_lock    = threading.Lock()
last_packet_ts = 0.0
connected      = False
last_error     = ""

# Contadores de tráfico de la sesión (protegidos por state_lock)
pkt_known_msgs = 0   # mensajes de texto en canales que SÍ podemos descifrar
pkt_unknown_ch = 0   # paquetes cifrados de canales cuya clave NO tenemos
pkt_other      = 0   # resto de paquetes descifrados (posición, NodeInfo, telemetría…)

# ID del nodo local (conectado por serial). Se excluye del panel de estadísticas
# porque su tráfico propio distorsionaría los totales. None hasta conectar.
local_node_id: Optional[str] = None

# Referencia global a la interfaz Meshtastic
iface_lock  = threading.Lock()
iface_ref: Optional[meshtastic.serial_interface.SerialInterface] = None


# =============================================================================
#                               HELPERS
# =============================================================================

def now() -> float:
    return time.time()


def haversine_km(lat1, lon1, lat2, lon2) -> float:
    R = 6371.0088
    phi1, phi2 = math.radians(lat1), math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dl   = math.radians(lon2 - lon1)
    a    = math.sin(dphi/2)**2 + math.cos(phi1)*math.cos(phi2)*math.sin(dl/2)**2
    return R * 2 * math.atan2(math.sqrt(a), math.sqrt(1 - a))


def normalize_coord(x):
    if x is None:
        return None
    if isinstance(x, int):
        if abs(x) > 10_000_000:
            x = x / 1e7
        elif abs(x) > 1_000_000:
            x = x / 1e6
        else:
            x = float(x)
    else:
        x = float(x)
    # Descartar null island (0,0) — coordenadas inválidas típicas de GPS sin fix
    if abs(x) < 0.001:
        return None
    return x


def update_node(node_id: str, **kwargs):
    with nodes_lock:
        entry = nodes.get(node_id)
        if not entry:
            entry = NodeEntry(node_id=node_id, last_seen=now(), first_seen=now())
            nodes[node_id] = entry
        # Acumular km recorridos: distancia entre la posición previa y la nueva,
        # filtrando jitter de GPS (tramos muy cortos) y "saltos" tras un hueco
        # largo sin fixes. Se calcula ANTES de sobrescribir la posición vieja.
        new_lat = kwargs.get("lat")
        new_lon = kwargs.get("lon")
        if (new_lat is not None and new_lon is not None
                and entry.lat is not None and entry.lon is not None):
            try:
                tramo_km = haversine_km(entry.lat, entry.lon, new_lat, new_lon)
                gap = now() - entry.last_gps_seen
                if tramo_km * 1000 >= TRAVEL_MIN_MOVE_M and gap <= TRAVEL_MAX_GAP_SEC:
                    entry.dist_traveled_km += tramo_km
            except Exception:
                pass

        for k, v in kwargs.items():
            if hasattr(entry, k) and v is not None:
                setattr(entry, k, v)
        entry.last_seen = now()
        if kwargs.get("lat") is not None and kwargs.get("lon") is not None:
            entry.last_gps_seen = entry.last_seen
        # Acumular chutil para el promedio de la sesión por nodo
        cu = kwargs.get("ch_util")
        if cu is not None:
            entry.chutil_sum += cu
            entry.chutil_n   += 1
    return entry


def bump_packets(node_id: str, portnum: str = ""):
    """Cuenta un paquete recibido de node_id (crea el nodo si no existía).

    Además lleva contadores por tipo para los rankings "top telemetría" y
    "top GPS" del panel de estadísticas.
    """
    with nodes_lock:
        entry = nodes.get(node_id)
        if not entry:
            entry = NodeEntry(node_id=node_id, last_seen=now(), first_seen=now())
            nodes[node_id] = entry
        entry.packets += 1
        if portnum == "TELEMETRY_APP":
            entry.tel_packets += 1
        elif portnum == "POSITION_APP":
            entry.gps_packets += 1
        elif portnum == "NODEINFO_APP":
            entry.info_packets += 1
        entry.last_seen = now()


def prune_nodes():
    cutoff     = now() - PRUNE_AFTER_SEC
    gps_cutoff = now() - GPS_STALE_AFTER_SEC
    with nodes_lock:
        to_del = [nid for nid, e in nodes.items() if e.last_seen < cutoff]
        for nid in to_del:
            del nodes[nid]
            log.info(f"Nodo purgado por inactividad: {nid}")

        for nid, e in nodes.items():
            if e.lat is not None and e.last_gps_seen < gps_cutoff:
                e.lat = e.lon = e.alt = e.dist_km = None
                log.info(f"Posición GPS obsoleta descartada: {nid}")


def serialize_nodes() -> list:
    """Serializa todos los nodos para enviar al frontend."""
    with nodes_lock:
        result = []
        for nid, e in nodes.items():
            d = {
                "node_id":     e.node_id,
                "short_name":  e.short_name,
                "long_name":   e.long_name,
                "lat":         e.lat,
                "lon":         e.lon,
                "alt":         e.alt,
                "last_seen":   e.last_seen,
                "rssi":        e.rssi,
                "snr":         e.snr,
                "hops":        e.hops,
                "dist_km":     e.dist_km,
                "role":        e.role,
                "packets":     e.packets,
            }
            result.append(d)
    return result


def serialize_messages() -> list:
    """Serializa los últimos mensajes para enviar al frontend."""
    with messages_lock:
        return [
            {
                "from_id":   m.from_id,
                "from_name": m.from_name,
                "channel":   m.channel,
                "text":      m.text,
                "timestamp": m.timestamp,
            }
            for m in messages
        ]


# =============================================================================
#                       HANDLERS MESHTASTIC
# =============================================================================

def on_receive(packet: dict, interface):
    global last_packet_ts, pkt_known_msgs, pkt_unknown_ch, pkt_other

    with state_lock:
        last_packet_ts = now()

    from_id = str(packet.get("fromId") or packet.get("from") or "")
    if not from_id:
        return

    decoded  = packet.get("decoded") or {}
    portnum  = decoded.get("portnum", "")

    # Contar el paquete (cualquier tipo) para la estadística de nodo más activo,
    # y por tipo (telemetría / GPS) para los rankings top-3
    bump_packets(from_id, portnum)

    # Auditoría de posiciones: persistir cada POSITION_APP (no bloquea; usa cola)
    if portnum == "POSITION_APP":
        audit_enqueue_position(packet)

    # Traceroute: contamos los que ORIGINA cada nodo (request, sin requestId).
    # Es recepción pura: oímos el paquete por aire aunque nuestro TX esté apagado.
    # La respuesta (que SÍ trae requestId) no se cuenta para no duplicar.
    # Solo se cuentan si el nodo local es destino del traceroute (con TX on el
    # firmware entrega el request al cliente); traceroutes entre terceros no llegan.
    if portnum == "TRACEROUTE_APP" and not decoded.get("requestId"):
        with nodes_lock:
            e = nodes.get(from_id)
            if e is not None:
                e.traceroute_reqs += 1

    # ── Clasificación del paquete para estadísticas de tráfico ───────────────
    #   • TEXT_MESSAGE_APP descifrado → mensaje de canal conocido (tenemos la clave)
    #   • sin 'decoded' → paquete cifrado de un canal cuya clave no tenemos
    #   • cualquier otro portnum descifrado → "resto" (posición, NodeInfo, etc.)
    with state_lock:
        is_local = (local_node_id is not None and from_id == local_node_id)
        if not is_local:
            if portnum == "TEXT_MESSAGE_APP":
                pkt_known_msgs += 1
            elif decoded:
                pkt_other += 1
            else:
                pkt_unknown_ch += 1

    # ── NodeInfo — captura nombre y role ────────────────────────────────────
    if portnum == "NODEINFO_APP":
        user = decoded.get("user") or {}
        role = user.get("role")
        update_node(
            from_id,
            short_name = user.get("shortName") or None,
            long_name  = user.get("longName")  or None,
            role       = str(role) if role else None,
        )
        log.info(f"NodeInfo de {from_id}: role={role}")
        return

    # ── Mensaje de texto ─────────────────────────────────────────────────────
    if portnum == "TEXT_MESSAGE_APP":
        try:
            raw     = decoded.get("payload") or b""
            text_msg = raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else str(raw)
            channel  = packet.get("channel", 0)

            # Resolver nombre del remitente desde nodos conocidos
            with nodes_lock:
                sender = nodes.get(from_id)
                from_name = (sender.short_name or sender.long_name) if sender else ""
            from_name = from_name or from_id

            entry = MessageEntry(
                from_id   = from_id,
                from_name = from_name,
                channel   = channel,
                text      = text_msg,
                timestamp = now(),
            )
            with messages_lock:
                messages.append(entry)
                if len(messages) > MAX_MESSAGES:
                    messages.pop(0)

            log.info(f"Mensaje [{channel}] {from_name}: {text_msg}")
            socketio.emit("nodes_update", {"nodes": serialize_nodes(), "status": get_status(), "messages": serialize_messages()})
        except Exception as e:
            log.warning(f"Error procesando mensaje de texto: {e}")
        return

    # ── Paquete de posición ──────────────────────────────────────────────────
    rssi = packet.get("rxRssi")
    snr  = packet.get("rxSnr")

    hop_limit = packet.get("hopLimit")
    hop_start = packet.get("hopStart")
    hl = int(hop_limit) if hop_limit is not None else None
    hs = int(hop_start) if hop_start is not None else None
    hops = None
    if hl is not None:
        hops = (hs if hs is not None else 7) - hl
        if hops < 0:
            hops = None

    user = decoded.get("user") or {}
    pos  = decoded.get("position") or {}

    lat = normalize_coord(pos.get("latitude"))
    lon = normalize_coord(pos.get("longitude"))
    alt = float(pos.get("altitude")) if pos.get("altitude") is not None else None

    # Channel utilization desde telemetría (TELEMETRY_APP → deviceMetrics)
    tel = decoded.get("telemetry") or {}
    dm  = tel.get("deviceMetrics") or {}
    chu = dm.get("channelUtilization")
    ch_util = float(chu) if chu is not None else None

    dist_km = None
    if lat is not None and lon is not None:
        try:
            dist_km = haversine_km(HOME_LAT, HOME_LON, lat, lon)
        except Exception:
            pass

    update_node(
        from_id,
        short_name = user.get("shortName") or None,
        long_name  = user.get("longName")  or None,
        lat        = lat,
        lon        = lon,
        alt        = alt,
        rssi       = float(rssi) if rssi is not None else None,
        snr        = float(snr)  if snr  is not None else None,
        hops       = hops,
        dist_km    = dist_km,
        ch_util    = ch_util,
    )


def on_connection_changed(is_connected: bool):
    global connected
    with state_lock:
        connected = is_connected


# =============================================================================
#                        HILO MESHTASTIC
# =============================================================================

def meshtastic_thread():
    global iface_ref, last_error, local_node_id

    while True:
        try:
            on_connection_changed(False)
            with state_lock:
                last_error = ""

            log.info(f"Conectando a {SERIAL_PORT}...")
            iface = meshtastic.serial_interface.SerialInterface(
                devPath=SERIAL_PORT,
                debugOut=False,
            )

            with iface_lock:
                iface_ref = iface

            on_connection_changed(True)
            log.info("Conectado a Meshtastic.")

            # Identificar el nodo local para excluirlo del panel de estadísticas
            try:
                my_num = iface.myInfo.my_node_num
                with state_lock:
                    local_node_id = f"!{my_num:08x}"
                log.info(f"Nodo local: {local_node_id}")
            except Exception as e:
                log.warning(f"No se pudo determinar el nodo local: {e}")

            # Cargar datos iniciales desde la base de nodos local del dispositivo
            try:
                nodes_db = iface.nodesByNum or {}
                for num, rec in nodes_db.items():
                    nid  = f"!{num:08x}"
                    user = rec.get("user") or {}
                    pos  = rec.get("position") or {}
                    role = user.get("role")
                    lat  = normalize_coord(pos.get("latitude"))
                    lon  = normalize_coord(pos.get("longitude"))
                    dist_km = None
                    if lat is not None and lon is not None:
                        try:
                            dist_km = haversine_km(HOME_LAT, HOME_LON, lat, lon)
                        except Exception:
                            pass
                    dm  = rec.get("deviceMetrics") or {}
                    chu = dm.get("channelUtilization")
                    update_node(
                        nid,
                        short_name = user.get("shortName") or None,
                        long_name  = user.get("longName")  or None,
                        role       = str(role) if role else None,
                        lat        = lat,
                        lon        = lon,
                        dist_km    = dist_km,
                        ch_util    = float(chu) if chu is not None else None,
                    )
                log.info(f"Cargados {len(nodes_db)} nodos desde nodesByNum")
            except Exception as e:
                log.warning(f"Error cargando nodesByNum: {e}")

            try:
                pub.unsubscribe(on_receive, "meshtastic.receive")
            except Exception:
                pass
            pub.subscribe(on_receive, "meshtastic.receive")

            while True:
                prune_nodes()
                time.sleep(5)

        except Exception as e:
            on_connection_changed(False)
            with iface_lock:
                iface_ref = None
            with state_lock:
                last_error = str(e)
            log.error(f"Error Meshtastic: {e}. Reintentando en 5s...")
            time.sleep(5)


# =============================================================================
#                           FLASK + SOCKETIO
# =============================================================================

app      = Flask(__name__)
socketio = SocketIO(app, cors_allowed_origins="*", async_mode="threading")

# Contador de usuarios activos: cada cliente hace polling cada POLL_REFRESH_SEC.
# Registramos la última vez que cada IP hizo un GET /api/nodes.
# Si no pidió en los últimos 15s, se considera desconectado.
active_connections_lock = threading.Lock()
active_connections: dict = {}   # ip → last_seen timestamp
VIEWER_TIMEOUT_SEC = 15

# Permite reutilizar el puerto inmediatamente después de un reinicio
import socket as _socket
app.config["PROPAGATE_EXCEPTIONS"] = True
_reuse = getattr(_socket, "SO_REUSEPORT", None) or _socket.SO_REUSEADDR


def get_status() -> dict:
    with state_lock:
        age = (now() - last_packet_ts) if last_packet_ts else None
        known_msgs = pkt_known_msgs
        unknown_ch = pkt_unknown_ch
        other_pkts = pkt_other

    # RSSI y SNR promedio de nodos con datos
    rssi_vals, snr_vals = [], []
    top_active = None
    with nodes_lock:
        for e in nodes.values():
            if e.rssi is not None: rssi_vals.append(e.rssi)
            if e.snr  is not None: snr_vals.append(e.snr)

        # Nodo más activo (mayor cantidad de paquetes recibidos esta sesión),
        # excluyendo el nodo local conectado por serial.
        top = max(
            (e for e in nodes.values() if e.node_id != local_node_id),
            key=lambda e: e.packets,
            default=None,
        )
        if top is not None and top.packets > 0:
            top_active = {
                "node_id": top.node_id,
                "name":    top.short_name or top.long_name or top.node_id,
                "packets": top.packets,
            }

        # Top 3 de nodos que más telemetría / GPS mandan (excluye el nodo local)
        def _ranking(attr, per_hour=False):
            cands = sorted(
                (e for e in nodes.values()
                 if e.node_id != local_node_id and getattr(e, attr) > 0),
                key=lambda e: getattr(e, attr),
                reverse=True,
            )[:3]
            out = []
            for e in cands:
                v = getattr(e, attr)
                rec = {
                    "node_id": e.node_id,
                    "name":    e.short_name or e.long_name or e.node_id,
                    # redondea los valores flotantes (ej. km) para mostrar
                    "packets": round(v, 1) if isinstance(v, float) else v,
                }
                if per_hour:
                    # tasa paquetes/hora sobre el tiempo que el nodo lleva visto
                    # esta sesión; piso de 1 min para no inflar nodos recién vistos
                    hrs = max((now() - e.first_seen) / 3600.0, 1 / 60.0) if e.first_seen else None
                    rec["pph"] = round(v / hrs, 1) if hrs else None
                out.append(rec)
            return out

        top_tel    = _ranking("tel_packets", per_hour=True)
        top_gps    = _ranking("gps_packets", per_hour=True)
        top_info   = _ranking("info_packets", per_hour=True)
        top_travel = _ranking("dist_traveled_km")
        top_traceroute = _ranking("traceroute_reqs")

        # Promedio de channel utilization (de la sesión) por cada nodo seleccionado
        chutil_nodes = []
        for nid, name in CHUTIL_AVG_NODES.items():
            e = nodes.get(nid)
            avg = round(e.chutil_sum / e.chutil_n, 1) if (e and e.chutil_n > 0) else None
            chutil_nodes.append({"node_id": nid, "name": name, "avg": avg})

    avg_rssi = round(sum(rssi_vals) / len(rssi_vals), 1) if rssi_vals else None
    avg_snr  = round(sum(snr_vals)  / len(snr_vals),  1) if snr_vals  else None

    # Mensajes en las últimas 24hs
    cutoff_24h = now() - 86400
    with messages_lock:
        msgs_24h = sum(1 for m in messages if m.timestamp >= cutoff_24h)

    # Usuarios activos (conexiones SocketIO abiertas)
    with active_connections_lock:
        viewers = len(active_connections)

    return {
        "connected":           connected,
        "last_packet_age_sec": age,
        "last_error":          last_error or None,
        "refresh_sec":         POLL_REFRESH_SEC,
        "prune_after_sec":     PRUNE_AFTER_SEC,
        "avg_rssi":            avg_rssi,
        "avg_snr":             avg_snr,
        "msgs_24h":            msgs_24h,
        "viewers":             viewers,
        "top_active":          top_active,
        "top_tel":             top_tel,
        "top_gps":             top_gps,
        "top_info":            top_info,
        "top_travel":          top_travel,
        "top_traceroute":      top_traceroute,
        "pkt_known_msgs":      known_msgs,
        "pkt_unknown_ch":      unknown_ch,
        "pkt_other":           other_pkts,
        "chutil_nodes":        chutil_nodes,
    }


# =============================================================================
#              AUDITORÍA DE POSICIONES — captura, persistencia, análisis
# =============================================================================

_audit_q: "queue.Queue[dict]" = queue.Queue(maxsize=GPS_AUDIT_QUEUE_MAX)
_audit_file_lock = threading.Lock()   # serializa lecturas/escrituras del archivo
_audit_dropped = 0                    # registros perdidos por cola llena
_audit_last_prune = 0.0


def node_id_from_num(num) -> Optional[str]:
    """ID canónico de un nodo a partir del entero `from` del paquete."""
    if num is None:
        return None
    try:
        return f"!{int(num) & 0xFFFFFFFF:08x}"
    except (TypeError, ValueError):
        return None


def audit_enqueue_position(packet: dict):
    """Encola un POSITION_APP para persistir. NO bloquea on_receive: si la cola
    está llena descarta el registro y lleva la cuenta. Nunca lanza."""
    global _audit_dropped
    try:
        decoded = packet.get("decoded") or {}
        pos = decoded.get("position") or {}
        nid = node_id_from_num(packet.get("from"))
        if nid is None:
            return  # sin entero `from` no hay nodo que auditar

        def g(*keys):
            for k in keys:
                v = pos.get(k)
                if v is not None:
                    return v
            return None

        # requestId presente = este paquete es RESPUESTA a un pedido de posición
        req_id = decoded.get("requestId") if decoded.get("requestId") else None
        rec = {
            "ts":              round(now(), 2),
            "node_id":         nid,
            "lat_i":           g("latitudeI", "latitude_i"),
            "lon_i":           g("longitudeI", "longitude_i"),
            "precision_bits":  g("precisionBits", "precision_bits"),
            "location_source": g("locationSource", "location_source"),
            "fix_time":        g("time", "timestamp"),
            "sats":            g("satsInView", "sats_in_view"),
            "pdop":            g("PDOP", "pdop"),
            "hdop":            g("HDOP", "hdop"),
            "fix_quality":     g("fixQuality", "fix_quality"),
            "fix_type":        g("fixType", "fix_type"),
            "ground_speed":    g("groundSpeed", "ground_speed"),
            "ground_track":    g("groundTrack", "ground_track"),
            "seq":             g("seqNumber", "seq_number"),
            "hop_start":       packet.get("hopStart"),
            "hop_limit":       packet.get("hopLimit"),
            "rx_snr":          packet.get("rxSnr"),
            "is_response":     req_id is not None,
            "request_id":      req_id,
            "want_response":   bool(decoded.get("wantResponse")),
        }
        _audit_q.put_nowait(rec)
    except queue.Full:
        _audit_dropped += 1
    except Exception as e:
        log.debug(f"audit_enqueue_position error: {e}")


def _audit_write_recs(recs: list):
    """Agrega una lista de registros al archivo JSONL (1 por línea)."""
    if not recs:
        return
    with _audit_file_lock:
        with open(GPS_AUDIT_FILE, "a", encoding="utf-8") as f:
            for r in recs:
                f.write(json.dumps(r, ensure_ascii=False) + "\n")
            f.flush()


def _audit_prune_file():
    """Reescribe el archivo descartando registros más viejos que la retención."""
    global _audit_last_prune
    cutoff = now() - GPS_AUDIT_RETENTION_DAYS * 86400
    with _audit_file_lock:
        if not os.path.exists(GPS_AUDIT_FILE):
            _audit_last_prune = now()
            return
        kept = []
        try:
            with open(GPS_AUDIT_FILE, "r", encoding="utf-8") as f:
                for line in f:
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        r = json.loads(line)
                    except Exception:
                        continue
                    if r.get("ts", 0) >= cutoff:
                        kept.append(line)
        except Exception as e:
            log.warning(f"audit prune: error leyendo {GPS_AUDIT_FILE}: {e}")
            return
        tmp = GPS_AUDIT_FILE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            f.write("\n".join(kept) + ("\n" if kept else ""))
        os.replace(tmp, GPS_AUDIT_FILE)
    _audit_last_prune = now()
    log.info(f"audit prune: quedan {len(kept)} registros de posición")


def audit_writer_thread():
    """Hilo escritor: drena la cola en lotes y persiste a disco. Hace prune
    periódico de la retención. Es el único que escribe el archivo."""
    _audit_prune_file()
    batch = []
    while True:
        try:
            item = _audit_q.get(timeout=2.0)
            batch.append(item)
            # drenar lo que haya sin bloquear
            while len(batch) < 500:
                try:
                    batch.append(_audit_q.get_nowait())
                except queue.Empty:
                    break
            _audit_write_recs(batch)
            batch = []
        except queue.Empty:
            pass
        # prune una vez por hora
        if now() - _audit_last_prune > 3600:
            _audit_prune_file()


def audit_flush_remaining():
    """Drena lo que quede en la cola a disco (para SIGTERM / salida)."""
    batch = []
    try:
        while True:
            batch.append(_audit_q.get_nowait())
    except queue.Empty:
        pass
    _audit_write_recs(batch)


def _audit_load_window(window_sec: float) -> "Dict[str, list]":
    """Carga los registros dentro de la ventana, agrupados por node_id."""
    cutoff = now() - window_sec
    by_node: Dict[str, list] = {}
    with _audit_file_lock:
        if not os.path.exists(GPS_AUDIT_FILE):
            return by_node
        with open(GPS_AUDIT_FILE, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    r = json.loads(line)
                except Exception:
                    continue  # línea a medio escribir: la ignoramos
                if r.get("ts", 0) >= cutoff and r.get("node_id"):
                    by_node.setdefault(r["node_id"], []).append(r)
    return by_node


# ── Helpers de precisión / geometría ────────────────────────────────────────

def _trailing_zero_bits(v) -> int:
    v = abs(int(v))
    if v == 0:
        return 32
    c = 0
    while c < 32 and (v & 1) == 0:
        v >>= 1
        c += 1
    return c


def effective_precision(lat_i, lon_i, precision_bits) -> Optional[int]:
    """Precisión efectiva en bits. Si viene 1..31 la usamos; si no viene o es
    0/32 la inferimos contando bits bajos en cero de los enteros crudos."""
    if lat_i is None or lon_i is None:
        return None
    if precision_bits is not None and 0 < int(precision_bits) < 32:
        return int(precision_bits)
    zeros = min(_trailing_zero_bits(lat_i), _trailing_zero_bits(lon_i))
    return 32 - zeros


def cell_size_m(precision: int, lat_deg: float) -> float:
    """Lado (N-S, el mayor) de la celda de cuantización en metros."""
    step_deg = (2 ** (32 - precision)) * 1e-7
    return step_deg * 111320.0   # lat; lon = esto * cos(lat) ≤ lat


def _median_int(vals):
    return statistics.median(vals)


def audit_node_metrics(recs: list) -> dict:
    """Calcula todas las métricas de un nodo sobre su lista de registros
    (ya filtrada a la ventana). Devuelve además 'clase' y 'motivo'."""
    recs = sorted(recs, key=lambda r: r.get("ts", 0))
    n_total = len(recs)
    spont = [r for r in recs if not r.get("is_response")]
    n_spont = len(spont)

    # horas observadas (primer→último paquete, todos los tipos)
    ts_all = [r["ts"] for r in recs]
    span_s = (max(ts_all) - min(ts_all)) if n_total >= 2 else 0.0
    hours = span_s / 3600.0
    rate = (n_spont / hours) if hours > 0 else 0.0

    # intervalo mediano entre espontáneas
    ts_sp = sorted(r["ts"] for r in spont)
    intervals = [b - a for a, b in zip(ts_sp, ts_sp[1:])]
    median_interval = statistics.median(intervals) if intervals else None

    # posiciones con coordenadas (geometría sobre todas, con coords)
    pts = [(r, r.get("lat_i"), r.get("lon_i")) for r in recs
           if r.get("lat_i") is not None and r.get("lon_i") is not None]
    cells = {(li, lo) for _, li, lo in pts}
    celdas_distintas = len(cells)

    # fracción de posiciones idénticas a la anterior
    ident = 0
    prev = None
    for _, li, lo in [(r, r.get("lat_i"), r.get("lon_i")) for r in recs]:
        if prev is not None and li == prev[0] and lo == prev[1]:
            ident += 1
        prev = (li, lo)
    frac_ident = (ident / (n_total - 1)) if n_total >= 2 else 0.0

    # precisión efectiva predominante y tamaño de celda
    precs = [effective_precision(li, lo, r.get("precision_bits")) for r, li, lo in pts]
    precs = [p for p in precs if p is not None]
    eff_prec = None
    if precs:
        eff_prec = int(statistics.median(precs))
    lat_ref = (_median_int([li for _, li, _ in pts]) * 1e-7) if pts else 0.0
    cell_m = cell_size_m(eff_prec, lat_ref) if eff_prec is not None else None
    full = (eff_prec is not None and eff_prec >= AUDIT_FULL_PRECISION_BITS)
    move_thr = AUDIT_JITTER_M if full else (cell_m if cell_m else AUDIT_JITTER_M)

    # desplazamiento desde la mediana y radio de giro (centroide)
    desp_max_m = 0.0
    radio_giro_m = 0.0
    if pts:
        med_lat = _median_int([li for _, li, _ in pts]) * 1e-7
        med_lon = _median_int([lo for _, _, lo in pts]) * 1e-7
        mean_lat = (sum(li for _, li, _ in pts) / len(pts)) * 1e-7
        mean_lon = (sum(lo for _, _, lo in pts) / len(pts)) * 1e-7
        d_med, d_cen2 = [], []
        for _, li, lo in pts:
            la, latd = li * 1e-7, lo * 1e-7
            try:
                d_med.append(haversine_km(med_lat, med_lon, la, latd) * 1000)
                dc = haversine_km(mean_lat, mean_lon, la, latd) * 1000
                d_cen2.append(dc * dc)
            except Exception:
                pass
        desp_max_m = max(d_med) if d_med else 0.0
        radio_giro_m = math.sqrt(sum(d_cen2) / len(d_cen2)) if d_cen2 else 0.0

    # recorrido (tramos sobre umbral, gap ≤ GAP) y saltos imposibles
    recorrido_km = 0.0
    saltos_imposibles = 0
    max_speed_kmh = 0.0
    plausible_leg = False
    for (ra, lia, loa), (rb, lib, lob) in zip(pts, pts[1:]):
        dt = rb["ts"] - ra["ts"]
        if dt <= 0 or dt > AUDIT_GAP_SEC:
            continue
        try:
            d_km = haversine_km(lia * 1e-7, loa * 1e-7, lib * 1e-7, lob * 1e-7)
        except Exception:
            continue
        speed = d_km / (dt / 3600.0)
        max_speed_kmh = max(max_speed_kmh, speed)
        if speed > AUDIT_MAX_SPEED_KMH:
            saltos_imposibles += 1
        # Con precisión completa un tramo es movimiento si supera el jitter;
        # con precisión baja no hay jitter sub-celda, así que cualquier cambio
        # de celda (par lat_i/lon_i distinto) ya es un desplazamiento real.
        cell_changed = (lia, loa) != (lib, lob)
        is_move = (d_km * 1000 > AUDIT_JITTER_M) if full else cell_changed
        if is_move:
            recorrido_km += d_km
            if speed <= AUDIT_MAX_SPEED_KMH:
                plausible_leg = True

    # location_source predominante
    srcs = [r.get("location_source") for r in recs if r.get("location_source")]
    loc_src = None
    if srcs:
        loc_src = max(set(srcs), key=srcs.count)

    # ── Clasificación ──────────────────────────────────────────────────────
    moved_detectable = (desp_max_m > AUDIT_JITTER_M) if full else (celdas_distintas > 1)
    if full:
        movil = (desp_max_m > AUDIT_MOVIL_NET_M and plausible_leg
                 and recorrido_km * 1000 > AUDIT_MOVIL_NET_M)
    else:
        movil = (celdas_distintas >= 3 and plausible_leg
                 and cell_m is not None and recorrido_km * 1000 > 2 * cell_m)

    if n_spont < AUDIT_MIN_POS:
        clase = "insuficiente"
        motivo = f"solo {n_spont} pos espontáneas (<{AUDIT_MIN_POS})"
    elif (not full) and cell_m is not None and cell_m > AUDIT_INDET_CELL_M and celdas_distintas <= 1:
        clase = "indeterminado"
        motivo = (f"precisión {eff_prec}b: celda {cell_m:.0f}m > {AUDIT_INDET_CELL_M:.0f}m "
                  f"y sin cambio de celda; no alcanza para saber si se mueve")
    elif saltos_imposibles >= 2:
        clase = "jitter_gps"
        motivo = f"{saltos_imposibles} tramos a >{AUDIT_MAX_SPEED_KMH:.0f}km/h: fix malo, no movimiento"
    elif movil:
        clase = "movil_real"
        if full:
            motivo = f"desplazamiento {desp_max_m:.0f}m, recorrido {recorrido_km:.1f}km, velocidad plausible"
        else:
            motivo = f"{celdas_distintas} celdas en secuencia, recorrido {recorrido_km:.1f}km"
    elif hours < AUDIT_MIN_HOURS:
        clase = "insuficiente"
        motivo = f"solo {hours:.1f}h observadas (<{AUDIT_MIN_HOURS:.0f}h)"
    elif rate > AUDIT_RATE_SPAM and not moved_detectable:
        if loc_src == "LOC_MANUAL":
            clase = "posicion_fija_al_pedo"
            motivo = f"{rate:.1f} pos/h de una posición MANUAL que no cambia nunca"
        else:
            clase = "gps_al_pedo"
            why = "misma celda" if celdas_distintas <= 1 else f"desplazamiento {desp_max_m:.0f}m<{AUDIT_JITTER_M:.0f}m"
            motivo = f"{rate:.1f} pos/h sin movimiento ({why})"
    elif recorrido_km * 1000 > 3 * move_thr and desp_max_m < move_thr:
        clase = "jitter_gps"
        motivo = f"recorrido {recorrido_km:.1f}km pero sin desplazamiento neto ({desp_max_m:.0f}m)"
    else:
        clase = "normal"
        motivo = f"{rate:.1f} pos/h, sin alertas"

    return {
        "clase": clase,
        "motivo": motivo,
        "pos_total": n_total,
        "pos_espontaneas": n_spont,
        "horas_observadas": round(hours, 2),
        "pos_por_hora": round(rate, 2),
        "intervalo_mediano_s": round(median_interval) if median_interval is not None else "",
        "celdas_distintas": celdas_distintas,
        "desplazamiento_max_m": round(desp_max_m, 1),
        "radio_giro_m": round(radio_giro_m, 1),
        "recorrido_km": round(recorrido_km, 3),
        "max_speed_kmh": round(max_speed_kmh, 1),
        "saltos_imposibles": saltos_imposibles,
        "location_source": loc_src or "",
        "frac_identicas": round(frac_ident, 3),
        "precision_bits_efectiva": eff_prec if eff_prec is not None else "",
        "celda_m": round(cell_m, 1) if cell_m is not None else "",
    }


def _node_names(nid: str):
    """short_name, long_name, role de un nodo. Prueba el id canónico (!hex) y,
    por el bug del ID partido, también la clave decimal entera."""
    with nodes_lock:
        e = nodes.get(nid)
        if e is None and nid.startswith("!"):
            try:
                e = nodes.get(str(int(nid[1:], 16)))
            except ValueError:
                e = None
        if e is not None:
            return e.short_name or "", e.long_name or "", e.role or ""
    return "", "", ""


def _csv_safe(value):
    """
    Neutraliza CSV/Formula Injection (CWE-1236).
    Si un nombre de nodo remoto empieza con =, +, -, @, tab o CR, Excel/
    LibreOffice puede interpretarlo como fórmula al abrir el CSV exportado,
    permitiendo ejecución de comandos en la máquina de quien lo abre.
    Se neutraliza prefijando con un apóstrofo, igual que hace Google Sheets.
    """
    if value is None:
        return ""
    s = str(value)
    if s and s[0] in ("=", "+", "-", "@", "\t", "\r"):
        return "'" + s
    return s


@app.get("/export/nodes.csv")
def export_nodes_csv():
    """
    Exporta todos los nodos conocidos como CSV.
    Incluye lat/lon para permitir cálculo externo de convex hull y cobertura.
    Solo exporta nodos con GPS válido (lat y lon no nulos).
    """
    import io
    import csv
    import datetime

    rows = []
    with nodes_lock:
        for nid, e in nodes.items():
            if e.lat is None or e.lon is None:
                continue
            last_seen_str = datetime.datetime.fromtimestamp(e.last_seen).strftime("%Y-%m-%d %H:%M:%S")
            rows.append([
                last_seen_str,
                _csv_safe(e.node_id),
                _csv_safe(e.short_name),
                _csv_safe(e.long_name),
                _csv_safe(e.role),
                round(e.lat, 7),
                round(e.lon, 7),
                round(e.alt, 1) if e.alt is not None else "",
                e.rssi if e.rssi is not None else "",
                e.snr  if e.snr  is not None else "",
                e.hops if e.hops is not None else "",
                round(e.dist_km, 2) if e.dist_km is not None else "",
            ])

    output = io.StringIO()
    writer = csv.writer(output)
    writer.writerow([
        "last_seen", "node_id", "short_name", "long_name", "role",
        "lat", "lon", "alt_m",
        "rssi", "snr", "hops", "dist_km",
    ])
    writer.writerows(rows)

    resp = Response(output.getvalue(), mimetype="text/csv; charset=utf-8")
    resp.headers["Content-Disposition"] = 'attachment; filename="nodos_mesh.csv"'
    return resp


@app.get("/export/gps_audit.csv")
def export_gps_audit_csv():
    """
    Auditoría de posiciones por nodo: distingue "GPS al pedo" (manda seguido sin
    moverse) de desplazamiento real. Una fila por nodo, ordenada por pos/h desc.
    Acceso restringido: solo 127.0.0.1 o ?token=<GPS_AUDIT_TOKEN>.
    Parámetro ?window=6h|24h|7d (default 24h).
    """
    import io
    import csv
    from flask import request as flask_req

    # ── Control de acceso ───────────────────────────────────────────────────
    client_ip = flask_req.remote_addr or ""
    token_ok = bool(GPS_AUDIT_TOKEN) and flask_req.args.get("token") == GPS_AUDIT_TOKEN
    if client_ip not in ("127.0.0.1", "::1") and not token_ok:
        return Response("403 — acceso restringido (127.0.0.1 o token)\n",
                        status=403, mimetype="text/plain; charset=utf-8")

    win_key = flask_req.args.get("window", GPS_AUDIT_DEFAULT_WINDOW)
    win_sec = GPS_AUDIT_WINDOWS.get(win_key)
    if win_sec is None:
        return Response(f"400 — window inválida. Opciones: {', '.join(GPS_AUDIT_WINDOWS)}\n",
                        status=400, mimetype="text/plain; charset=utf-8")

    by_node = _audit_load_window(win_sec)

    rows = []
    for nid, recs in by_node.items():
        m = audit_node_metrics(recs)
        sn, ln, role = _node_names(nid)
        rows.append((m["pos_por_hora"], {
            "node_id": nid, "short_name": sn, "long_name": ln, "role": role, **m,
        }))
    rows.sort(key=lambda t: t[0], reverse=True)

    cols = [
        "node_id", "short_name", "long_name", "role", "clase", "motivo",
        "precision_bits_efectiva", "celda_m",
        "pos_total", "pos_espontaneas", "horas_observadas", "pos_por_hora",
        "intervalo_mediano_s", "celdas_distintas", "desplazamiento_max_m",
        "radio_giro_m", "recorrido_km", "max_speed_kmh", "saltos_imposibles",
        "location_source", "frac_identicas",
    ]
    text_cols = {"node_id", "short_name", "long_name", "role", "clase",
                 "motivo", "location_source"}

    output = io.StringIO()
    writer = csv.writer(output)
    writer.writerow(cols + ["ventana"])
    for _, d in rows:
        writer.writerow([
            (_csv_safe(d.get(c, "")) if c in text_cols else d.get(c, ""))
            for c in cols
        ] + [win_key])

    resp = Response(output.getvalue(), mimetype="text/csv; charset=utf-8")
    resp.headers["Content-Disposition"] = f'attachment; filename="gps_audit_{win_key}.csv"'
    return resp


@app.get("/logo")
def serve_logo():
    import os
    logo_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "logo_mesharg.png")
    if os.path.exists(logo_path):
        with open(logo_path, "rb") as f:
            data = f.read()
        return Response(data, mimetype="image/png")
    return Response("", status=404)


@app.get("/api/nodes")
def api_nodes():
    from flask import request as flask_req
    client_ip = flask_req.remote_addr or "unknown"
    if client_ip != "127.0.0.1":
        with active_connections_lock:
            active_connections[client_ip] = now()
        # Limpiar IPs que no pidieron en los últimos VIEWER_TIMEOUT_SEC
        cutoff = now() - VIEWER_TIMEOUT_SEC
        with active_connections_lock:
            stale = [ip for ip, ts in active_connections.items() if ts < cutoff]
            for ip in stale:
                del active_connections[ip]
    return jsonify({"status": get_status(), "nodes": serialize_nodes(), "messages": serialize_messages()})


@app.get("/")
def index():
    html = f"""<!doctype html>
<html lang="es">
<head>
  <meta charset="utf-8"/>
  <meta name="viewport" content="width=device-width, initial-scale=1"/>
  <title>mapa-mesh</title>
  <link rel="me" href="https://mas.to/@teno"/>
  <link rel="stylesheet"
    href="https://unpkg.com/leaflet@1.9.4/dist/leaflet.css"
    integrity="sha256-p4NxAoJBhIIN+hmNHrzRCf9tD/miZyoHS5obTRR9BMY=" crossorigin=""/>
  <style>
    *, *::before, *::after {{ box-sizing: border-box; margin: 0; padding: 0; }}

    :root {{
      --bg:       #0f1117;
      --surface:  #181c25;
      --border:   #252a38;
      --text:     #d4d8e8;
      --muted:    #5a6080;
      --accent:   #3b82f6;
      --ok:       #22c55e;
      --bad:      #ef4444;
      --mono:     "JetBrains Mono", "Fira Code", ui-monospace, monospace;
      --sans:     "Inter", system-ui, sans-serif;
    }}

    html, body {{ height: 100%; background: var(--bg); color: var(--text);
                  font-family: var(--sans); font-size: 15px; }}

    .wrap {{ display: flex; height: 100%; position: relative; }}

    /* ── MAPA ── */
    #map {{ flex: 1; }}

    /* ── SIDEBAR ── */
    #side {{
      width: 300px;
      background: var(--surface);
      border-left: 1px solid var(--border);
      display: flex;
      flex-direction: column;
      overflow: hidden;
    }}

    .side-header {{
      padding: 16px 16px 12px;
      border-bottom: 1px solid var(--border);
      flex-shrink: 0;
    }}

    .side-title {{
      font-size: 17px;
      font-weight: 700;
      letter-spacing: .03em;
      color: #fff;
      margin-bottom: 4px;
    }}

    .pill {{
      display: inline-block;
      padding: 3px 10px;
      border-radius: 999px;
      font-size: 13px;
      font-family: var(--mono);
      background: var(--border);
      color: var(--muted);
      margin-top: 4px;
    }}
    .pill.ok  {{ background: #14532d; color: var(--ok); }}
    .pill.bad {{ background: #450a0a; color: var(--bad); }}

    /* ── STATS BAR ── */
    .stats-bar {{
      display: flex;
      gap: 8px;
      padding: 10px 16px;
      border-bottom: 1px solid var(--border);
      flex-shrink: 0;
    }}
    .stat-box {{
      flex: 1;
      background: var(--bg);
      border: 1px solid var(--border);
      border-radius: 6px;
      padding: 8px 10px;
      text-align: center;
    }}
    .stat-num  {{ font-size: 22px; font-weight: 700; color: #fff; line-height: 1; }}
    .stat-lbl  {{ font-size: 12px; color: var(--muted); margin-top: 3px; }}

    /* ── LEYENDA DEL MAPA ── */
    .map-legend {{
      background: rgba(24, 28, 37, .9);
      color: var(--text);
      border: 1px solid var(--border);
      border-radius: 6px;
      padding: 6px 10px;
      font: 12px var(--sans);
      line-height: 1.2;
    }}
    .map-legend .ml-row {{ display: flex; align-items: center; gap: 8px; padding: 2px 0; }}
    .map-legend img {{ width: 12px; height: 20px; }}

    /* ── PANEL DE ESTADÍSTICAS (abajo-izquierda sobre el mapa) ── */
    .map-stats {{
      background: rgba(24, 28, 37, .9);
      color: var(--text);
      border: 1px solid var(--border);
      border-radius: 6px;
      padding: 8px 12px;
      font: 12px var(--sans);
      line-height: 1.3;
      max-width: 280px;
      box-shadow: 0 2px 8px rgba(0,0,0,.4);
    }}
    .map-stats .ms-title {{
      font-size: 10px;
      text-transform: uppercase;
      letter-spacing: .08em;
      color: var(--muted);
      margin-bottom: 4px;
    }}
    .map-stats .ms-row {{
      display: flex;
      align-items: baseline;
      justify-content: space-between;
      gap: 12px;
      padding: 2px 0;
    }}
    .map-stats .ms-lbl {{ color: var(--muted); }}
    .map-stats .ms-val {{ color: #fff; font-weight: 600; text-align: right; }}
    .map-stats .ms-val b {{ color: var(--accent); font-family: var(--mono); }}
    .map-stats .ms-empty {{ color: var(--muted); }}
    .map-stats .ms-sub {{
      font-size: 10px;
      text-transform: uppercase;
      letter-spacing: .06em;
      color: var(--muted);
      margin: 0 0 3px;
    }}
    /* Cada sección es un bloque, separado del anterior por una línea */
    .map-stats .ms-block {{
      border-top: 1px solid var(--border);
      margin-top: 7px;
      padding-top: 7px;
    }}
    .map-stats .ms-block:first-child {{ border-top: none; margin-top: 0; padding-top: 0; }}
    .map-stats .ms-click {{ cursor: pointer; border-radius: 4px; margin: 0 -4px; padding: 2px 4px; }}
    .map-stats .ms-click:hover {{ background: rgba(59,130,246,.18); }}
    /* Top 3 (telemetría / GPS): tipografía en blanco llamativo */
    .map-stats .ms-top-title {{ color: #fff; font-weight: 700; }}
    .map-stats .ms-top .ms-lbl {{ color: #fff; font-weight: 600; }}
    .map-stats .ms-top .ms-val {{ color: #fff; }}
    .map-stats .ms-top .ms-val b {{ color: #fff; }}

    /* ── BARRA SUPERIOR FLOTANTE (los 5 top-3) ── */
    #top-bar {{
      position: absolute;
      top: 8px;
      left: auto;
      right: 308px;            /* ancho del sidebar (300) + 8 de margen: queda a la derecha */
      max-width: calc(100% - 316px);
      z-index: 1000;
      display: flex;
      justify-content: flex-end;
      gap: 6px;
      align-items: stretch;
      overflow-x: auto;
      pointer-events: none;    /* el mapa sigue usable entre columnas */
    }}
    #top-bar .tb-col {{
      pointer-events: auto;
      flex: 0 0 auto;          /* al tamaño del contenido, no estiradas */
      min-width: 136px;        /* ~15% más ancho que antes (118px) */
      background: rgba(24, 28, 37, .92);
      border: 1px solid var(--border);
      border-radius: 6px;
      padding: 6px 8px;
      font: 11px var(--sans);
      line-height: 1.25;
      box-shadow: 0 2px 8px rgba(0,0,0,.4);
    }}
    #top-bar .tb-title {{
      font-size: 10px;
      text-transform: uppercase;
      letter-spacing: .05em;
      color: #fff;
      font-weight: 700;
      margin-bottom: 5px;
      white-space: nowrap;
    }}
    #top-bar .tb-row {{
      display: flex;
      align-items: baseline;
      justify-content: space-between;
      gap: 8px;
      padding: 1px 0;
    }}
    #top-bar .tb-name {{
      color: #fff;
      font-weight: 600;
      white-space: nowrap;
      overflow: hidden;
      text-overflow: ellipsis;
      flex: 1 1 auto;
      min-width: 0;
    }}
    #top-bar .tb-val {{ color: #fff; white-space: nowrap; flex-shrink: 0; }}
    #top-bar .tb-val b {{ font-family: var(--mono); }}
    #top-bar .tb-rate {{ color: var(--muted); white-space: nowrap; flex-shrink: 0; margin-left: 2px; }}
    #top-bar .tb-rate b {{ font-family: var(--mono); color: #cbd5e1; }}
    #top-bar .tb-empty {{ color: var(--muted); }}
    #top-bar .tb-click {{ cursor: pointer; border-radius: 4px; margin: 0 -4px; padding: 1px 4px; }}
    #top-bar .tb-click:hover {{ background: rgba(59,130,246,.18); }}

    /* ── LEGEND / EXPORT ── */
    .legend {{
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 8px;
      padding: 10px 16px;
      border-bottom: 1px solid var(--border);
      flex-shrink: 0;
    }}

    #node-search {{
      flex: 1;
      min-width: 0;
      background: var(--surface);
      border: 1px solid var(--accent);
      color: var(--text);
      border-radius: 4px;
      padding: 5px 9px;
      font: 12px var(--sans);
      outline: none;
      transition: border-color .15s, box-shadow .15s;
    }}
    #node-search::placeholder {{ color: var(--muted); }}
    #node-search:focus {{
      box-shadow: 0 0 0 2px rgba(59,130,246,.3);
    }}

    .hidden {{ display: none !important; }}

    /* ── LISTA ── */
    .list-label {{
      padding: 10px 16px 5px;
      font-size: 11px;
      text-transform: uppercase;
      letter-spacing: .08em;
      color: var(--muted);
      flex-shrink: 0;
    }}

    #list {{
      flex: 1;
      overflow-y: auto;
      padding: 0 8px 12px;
    }}
    #list::-webkit-scrollbar {{ width: 4px; }}
    #list::-webkit-scrollbar-thumb {{ background: var(--border); border-radius: 2px; }}

    .node-row {{
      padding: 10px 10px;
      border-bottom: 1px solid var(--border);
      cursor: pointer;
      border-radius: 6px;
      transition: background .12s;
    }}
    .node-row:hover {{ background: var(--bg); }}

    .node-id    {{ font-family: var(--mono); font-size: 12px; color: var(--accent); }}
    .node-name  {{ font-weight: 600; color: #fff; font-size: 15px; margin: 2px 0; }}
    .node-meta  {{ color: var(--muted); font-size: 13px; }}
    .no-gps     {{ opacity: .55; }}

    /* ── POPUP LEAFLET ── */
    .lf-popup {{
      font-family: var(--sans);
      font-size: 13px;
      color: #1e293b;
      min-width: 220px;
    }}
    .lf-popup .pid   {{ font-family: var(--mono); font-size: 12px; color: #64748b; }}
    .lf-popup .pname {{ font-size: 15px; font-weight: 700; margin: 2px 0 6px; }}
    .lf-popup .prow  {{ display: flex; justify-content: space-between; gap: 8px;
                        padding: 4px 0; border-bottom: 1px solid #f1f5f9; }}
    .lf-popup .prow:last-child {{ border: none; }}
    .lf-popup .pk    {{ color: #64748b; }}
    .lf-popup .pv    {{ font-weight: 600; color: #0f172a; text-align: right; }}

    /* ── PANEL MENSAJES ── */
    #msg-panel {{
      flex-shrink: 0;
      height: 30%;
      border-top: 2px solid var(--border);
      display: flex;
      flex-direction: column;
      background: var(--bg);
    }}
    .msg-header {{
      padding: 6px 12px;
      font-size: 11px;
      text-transform: uppercase;
      letter-spacing: .08em;
      color: var(--muted);
      border-bottom: 1px solid var(--border);
      flex-shrink: 0;
    }}
    #msg-list {{
      flex: 1;
      overflow-y: auto;
      padding: 6px 10px;
      display: flex;
      flex-direction: column;
    }}
    #msg-list::-webkit-scrollbar {{ width: 4px; }}
    #msg-list::-webkit-scrollbar-thumb {{ background: var(--border); border-radius: 2px; }}
    .msg-row {{
      padding: 5px 0;
      border-bottom: 1px solid var(--border);
      font-size: 12px;
      line-height: 1.4;
    }}
    .msg-row:last-child {{ border: none; }}
    .msg-meta {{
      font-size: 11px;
      color: var(--muted);
      margin-bottom: 1px;
    }}
    .msg-sender {{ color: var(--accent); font-family: var(--mono); font-size: 11px; }}
    .msg-ch     {{ color: var(--muted); font-size: 10px; margin-left: 4px; }}
    .msg-text   {{ color: var(--text); word-break: break-word; }}
  </style>
</head>
<body>
<div class="wrap">
  <div id="map"></div>
  <div id="top-bar"></div>
  <div id="side">

    <div class="side-header">
      <div style="display:flex;align-items:center;justify-content:space-between;gap:10px;">
        <div>
          <div class="side-title">mapa-mesh</div>
          <div id="conn" class="pill">conectando…</div>
        </div>
        <img src="/logo" alt="MeshArg"
             style="height:58px;width:58px;object-fit:contain;border-radius:8px;flex-shrink:0"/>
      </div>
    </div>

    <div class="stats-bar">
      <div class="stat-box">
        <div class="stat-num" id="st-total">0</div>
        <div class="stat-lbl">nodos</div>
      </div>
      <div class="stat-box">
        <div class="stat-num" id="st-gps">0</div>
        <div class="stat-lbl">con GPS</div>
      </div>
    </div>
    <div class="stats-bar">
      <div class="stat-box">
        <div class="stat-num" id="st-rssi" style="font-size:11px;font-weight:700;line-height:1.4">—</div>
        <div class="stat-num" id="st-snr"  style="font-size:11px;font-weight:700;line-height:1.4">—</div>
        <div class="stat-lbl">RSSI / SNR</div>
      </div>
      <div class="stat-box">
        <div class="stat-num" id="st-viewers">0</div>
        <div class="stat-lbl">viendo</div>
      </div>
      <div class="stat-box">
        <div class="stat-num" id="st-msgs24h">0</div>
        <div class="stat-lbl">msgs 24hs</div>
      </div>
    </div>

    <div class="legend">
      <input id="node-search" type="text" placeholder="Buscar nodo…"
             autocomplete="off" oninput="filterNodeList()">
      <a href="/export/nodes.csv" download title="Exportar nodos con GPS"
         style="font-size:11px;color:var(--muted);text-decoration:none;
                border:1px solid var(--border);border-radius:4px;padding:2px 8px;
                white-space:nowrap;transition:color .15s,border-color .15s"
         onmouseover="this.style.color='var(--text)';this.style.borderColor='var(--text)'"
         onmouseout="this.style.color='var(--muted)';this.style.borderColor='var(--border)'">
        ↓ nodos
      </a>
    </div>

    <div class="list-label">Nodos escuchados</div>
    <div id="list"></div>

    <div id="msg-panel">
      <div class="msg-header">Mensajes recibidos</div>
      <div id="msg-list"></div>
    </div>
  </div>
</div>

<script src="https://unpkg.com/leaflet@1.9.4/dist/leaflet.js"
  integrity="sha256-20nQCchB9co0qIjJZRGuk2/Z9VM+kNiyxNV1lvTlZBo=" crossorigin=""></script>
<script src="https://cdnjs.cloudflare.com/ajax/libs/socket.io/4.7.5/socket.io.min.js"></script>

<script>
// ─── Mapa ────────────────────────────────────────────────────────────────────
const HOME = [{MAP_CENTER_LAT}, {MAP_CENTER_LON}];
const map  = L.map('map').setView(HOME, {MAP_CENTER_ZOOM});

L.tileLayer('https://{{s}}.tile.openstreetmap.org/{{z}}/{{x}}/{{y}}.png', {{
  maxZoom: 19,
  attribution: '© OpenStreetMap contributors'
}}).addTo(map);

// ─── Estado ──────────────────────────────────────────────────────────────────
const markers = new Map();   // node_id → Leaflet marker
let   nodeIndex = {{}};        // snapshot plano: node_id → {{short_name, long_name, lat, lon}}

// ─── Íconos por role — misma gota de Leaflet, distinto color vía filtro CSS ──
//
// Leaflet usa un PNG azul hardcodeado. Para colorearlo sin reemplazar la imagen
// usamos filter CSS: hue-rotate + saturate sobre un divIcon que envuelve
// la imagen original de Leaflet.
//
// Azul default (sin filtro): CLIENT, CLIENT_HIDDEN, desconocido
// Rojo:                       ROUTER, ROUTER_LATE
// Amarillo:                   CLIENT_BASE
//
const LEAFLET_MARKER_URL = "https://unpkg.com/leaflet@1.9.4/dist/images/marker-icon.png";
const LEAFLET_SHADOW_URL = "https://unpkg.com/leaflet@1.9.4/dist/images/marker-shadow.png";

const FILTER_ROUTER      = "hue-rotate(-210deg) saturate(2)";
const FILTER_CLIENT_BASE = "hue-rotate(-150deg) saturate(2) brightness(1.15)";
const FILTER_CLIENT_MUTE = "hue-rotate(-90deg) saturate(2)";

function markerIcon(role) {{
  const r = (role || "").toUpperCase();

  // filtro CSS para llevar el azul de Leaflet a otro color
  // Azul Leaflet ≈ hue 210°
  // → Rojo:     hue-rotate(-210deg) saturate(2)
  // → Amarillo: hue-rotate(-150deg) saturate(2) brightness(1.1)
  let filter = null;
  if (r === "ROUTER" || r === "ROUTER_LATE") {{
    filter = FILTER_ROUTER;
  }} else if (r === "CLIENT_BASE") {{
    filter = FILTER_CLIENT_BASE;
  }} else if (r === "CLIENT_MUTE") {{
    filter = FILTER_CLIENT_MUTE;
  }}

  if (!filter) return null;  // null → Leaflet default sin tocar

  return L.divIcon({{
    className: "",
    html: `
      <div style="position:relative;width:25px;height:41px;">
        <img src="${{LEAFLET_MARKER_URL}}"
             style="width:25px;height:41px;filter:${{filter}}"
             draggable="false"/>
        <img src="${{LEAFLET_SHADOW_URL}}"
             style="position:absolute;top:0;left:-10px;width:41px;height:41px;opacity:.4;pointer-events:none"
             draggable="false"/>
      </div>`,
    iconSize:    [25, 41],
    iconAnchor:  [12, 41],
    popupAnchor: [1, -34],
    shadowSize:  [41, 41],
  }});
}}

// ─── Leyenda de colores de marcadores ────────────────────────────────────────
const legendCtl = L.control({{ position: "bottomright" }});
legendCtl.onAdd = function () {{
  const div = L.DomUtil.create("div", "map-legend");
  const rows = [
    [FILTER_ROUTER,      "Router"],
    [FILTER_CLIENT_BASE, "Client base"],
    [FILTER_CLIENT_MUTE, "Client mute"],
    ["none",             "Client / otro"],
  ];
  div.innerHTML = rows.map(([f, lbl]) => `
    <div class="ml-row">
      <img src="${{LEAFLET_MARKER_URL}}" style="filter:${{f}}" draggable="false"/>
      <span>${{lbl}}</span>
    </div>`).join("");
  L.DomEvent.disableClickPropagation(div);
  return div;
}};
legendCtl.addTo(map);

// ─── Panel de estadísticas (abajo-izquierda) ────────────────────────────────
// Diseñado para ir sumando más métricas: cada una es una fila ms-row.
const statsCtl = L.control({{ position: "bottomleft" }});
let statsDiv = null;
statsCtl.onAdd = function () {{
  statsDiv = L.DomUtil.create("div", "map-stats");
  statsDiv.innerHTML = '<div class="ms-empty">Sin datos aún</div>';
  L.DomEvent.disableClickPropagation(statsDiv);
  return statsDiv;
}};
statsCtl.addTo(map);

// Centra el mapa en la posición GPS de un nodo y abre su popup.
function focusNode(nodeId) {{
  const n = nodeIndex[nodeId];
  if (!n || n.lat == null || n.lon == null) return;
  map.setView([n.lat, n.lon], Math.max(map.getZoom(), 14));
  const e = markers.get(nodeId);
  (e?.mk || e)?.openPopup();
}}

// Barra superior flotante: los 5 top-3 lado a lado.
function renderTopBar(st) {{
  const bar = document.getElementById("top-bar");
  if (!bar) return;
  const cols = [
    ["Telemetría",    st.top_tel,        "pqts"],
    ["GPS",           st.top_gps,        "pqts"],
    ["NodeInfo",      st.top_info,       "pqts"],
    ["Km recorridos", st.top_travel,     "km"],
    ["Traceroute",    st.top_traceroute, "req"],
  ];
  bar.innerHTML = cols.map(([titulo, items, unidad]) => {{
    let rows = "";
    if (items && items.length) {{
      items.forEach((it, i) => {{
        const ni = nodeIndex[it.node_id];
        const hasPos = !!(ni && ni.lat != null && ni.lon != null);
        rows += `
        <div class="tb-row${{hasPos ? ' tb-click' : ''}}"${{hasPos ? ` onclick="focusNode('${{it.node_id}}')"` : ''}}>
          <span class="tb-name">${{i + 1}}. ${{escapeHtml(it.name)}}</span>
          <span class="tb-val"><b>${{it.packets}}</b> ${{unidad}}</span>${{it.pph != null ? `<span class="tb-rate"><b>${{it.pph}}</b>/h</span>` : ''}}
        </div>`;
      }});
    }} else {{
      rows = '<div class="tb-row"><span class="tb-empty">Sin datos aún</span></div>';
    }}
    return `<div class="tb-col"><div class="tb-title">Top 3 · ${{titulo}}</div>${{rows}}</div>`;
  }}).join("");
}}

function renderMapStats(st) {{
  if (!statsDiv) return;
  const blocks = [];   // cada bloque se separa del anterior con una línea

  // ── Bloque: Tráfico (nodo más activo + contadores de sesión) ─────────────
  {{
    let b = '<div class="ms-sub">Tráfico</div>';
    if (st.top_active) {{
      b += `
      <div class="ms-row">
        <span class="ms-lbl">Nodo más activo</span>
        <span class="ms-val">${{escapeHtml(st.top_active.name)}} · <b>${{st.top_active.packets}}</b> pqts</span>
      </div>`;
    }}
    const traffic = [
      ["Msgs. canales conocidos", st.pkt_known_msgs],
      ["Canales desconocidos",    st.pkt_unknown_ch],
      ["Resto de paquetes",       st.pkt_other],
    ];
    for (const [lbl, val] of traffic) {{
      if (val != null) {{
        b += `
      <div class="ms-row">
        <span class="ms-lbl">${{lbl}}</span>
        <span class="ms-val"><b>${{val}}</b></span>
      </div>`;
      }}
    }}
    blocks.push(b);
  }}

  // ── Bloque: ChUtil promedio por nodo (clickeable → va al GPS) ────────────
  if (st.chutil_nodes && st.chutil_nodes.length) {{
    let b = '<div class="ms-sub">ChUtil prom. por nodo</div>';
    for (const cn of st.chutil_nodes) {{
      const v  = cn.avg != null ? `<b>${{cn.avg}}</b> %` : "—";
      const ni = nodeIndex[cn.node_id];
      const hasPos = !!(ni && ni.lat != null && ni.lon != null);
      b += `
      <div class="ms-row${{hasPos ? ' ms-click' : ''}}"${{hasPos ? ` onclick="focusNode('${{cn.node_id}}')"` : ''}}>
        <span class="ms-lbl">${{escapeHtml(cn.name)}}</span>
        <span class="ms-val">${{v}}</span>
      </div>`;
    }}
    blocks.push(b);
  }}

  statsDiv.innerHTML = blocks.length
    ? blocks.map(b => `<div class="ms-block">${{b}}</div>`).join("")
    : '<div class="ms-empty">Sin datos aún</div>';
}}

// ─── Helpers ─────────────────────────────────────────────────────────────────
function fmtAge(sec) {{
  if (sec == null) return "n/a";
  sec = Math.floor(sec);
  if (sec < 60)  return sec + "s";
  const m = Math.floor(sec/60), s = sec%60;
  if (m < 60) return m + "m " + s + "s";
  const h = Math.floor(m/60); return h + "h " + (m%60) + "m";
}}

// Escapa cualquier texto antes de insertarlo en innerHTML.
// CRÍTICO: todo dato que viene del mesh (nombres, roles, mensajes, IDs de
// nodos remotos) es entrada no confiable — cualquier nodo en la red puede
// mandar un shortName/longName/mensaje con HTML o JS embebido. Sin esto,
// un nodo malicioso podría ejecutar script arbitrario en el navegador de
// quien mire el mapa (XSS).
function escapeHtml(str) {{
  if (str == null) return "";
  const div = document.createElement("div");
  div.textContent = String(str);
  return div.innerHTML;
}}

// ─── Buscador de nodos ──────────────────────────────────────────────────────
let nodeSearchQuery = "";

function matchesSearch(searchable) {{
  return !nodeSearchQuery || searchable.includes(nodeSearchQuery);
}}

function filterNodeList() {{
  nodeSearchQuery = document.getElementById("node-search").value.trim().toLowerCase();
  for (const row of document.getElementById("list").children) {{
    row.classList.toggle("hidden", !matchesSearch(row.dataset.search || ""));
  }}
}}

function popupHtml(n) {{
  const sn  = escapeHtml(n.short_name) || "—";
  const ln  = escapeHtml(n.long_name)  || "";
  const ago = fmtAge(Date.now()/1000 - n.last_seen);
  const rssi = n.rssi  != null ? n.rssi.toFixed(0)  + " dBm" : "?";
  const snr  = n.snr   != null ? n.snr.toFixed(2)   + " dB"  : "?";
  const hops = n.hops  != null ? n.hops              : "?";
  const dist = n.dist_km != null ? Math.round(n.dist_km) + " km" : "?";
  const pos  = (n.lat != null && n.lon != null)
    ? n.lat.toFixed(5) + ", " + n.lon.toFixed(5) : "sin posición";

  const roleEsc = escapeHtml(n.role);
  return `<div class="lf-popup">
    <div class="pid">${{escapeHtml(n.node_id)}}${{roleEsc ? ' · <span style="color:#94a3b8">' + roleEsc + '</span>' : ""}}</div>
    <div class="pname">${{sn}}${{ln ? " — " + ln : ""}}</div>
    <div class="prow"><span class="pk">RSSI</span><span class="pv">${{rssi}}</span></div>
    <div class="prow"><span class="pk">SNR</span><span class="pv">${{snr}}</span></div>
    <div class="prow"><span class="pk">Saltos radio</span><span class="pv">${{hops}}</span></div>
    <div class="prow"><span class="pk">Distancia</span><span class="pv">${{dist}}</span></div>
    <div class="prow"><span class="pk">Último</span><span class="pv">${{ago}}</span></div>
    <div class="prow"><span class="pk">Posición</span><span class="pv">${{pos}}</span></div>
  </div>`;
}}

function renderNodes(data) {{
  // Reconstruir índice plano para resolución de nombres en tooltips
  nodeIndex = {{}};
  for (const n of data) {{
    nodeIndex[n.node_id] = {{
      short_name: n.short_name,
      long_name:  n.long_name,
      lat:        n.lat,
      lon:        n.lon,
    }};
  }}

  // Stats
  const total  = data.length;
  const withGPS = data.filter(n => n.lat != null && n.lon != null).length;
  document.getElementById("st-total").textContent  = total;
  document.getElementById("st-gps").textContent    = withGPS;

  // Markers
  const seen = new Set();
  for (const n of data) {{
    if (n.lat == null || n.lon == null) continue;
    seen.add(n.node_id);
    const pos = [n.lat, n.lon];

    if (!markers.has(n.node_id)) {{
      const icon = markerIcon(n.role);
      const mk = icon
        ? L.marker(pos, {{ icon }}).addTo(map).bindPopup(popupHtml(n))
        : L.marker(pos).addTo(map).bindPopup(popupHtml(n));
      markers.set(n.node_id, {{ mk, role: n.role || "" }});
    }} else {{
      const entry = markers.get(n.node_id);
      const mk = entry.mk || entry;   // compat con markers previos sin wrapper
      mk.setLatLng(pos);
      mk.setPopupContent(popupHtml(n));
      // Si el role cambió, actualizar el ícono
      const prevRole = entry.role || "";
      if ((n.role || "") !== prevRole) {{
        const icon = markerIcon(n.role);
        if (icon) mk.setIcon(icon);
        if (entry.mk) entry.role = n.role || "";
      }}
    }}
  }}

  // Limpiar markers de nodos que desaparecieron
  for (const [id, entry] of markers.entries()) {{
    if (!seen.has(id)) {{
      const mk = entry.mk || entry;
      map.removeLayer(mk);
      markers.delete(id);
    }}
  }}

  // Lista sidebar — orden: más recientes abajo
  data.sort((a,b) => a.last_seen - b.last_seen);
  const list = document.getElementById("list");
  list.innerHTML = "";

  for (const n of data) {{
    const ago     = fmtAge(Date.now()/1000 - n.last_seen);
    const hasPos  = n.lat != null && n.lon != null;
    const rssi    = n.rssi  != null ? n.rssi.toFixed(0)  : "?";
    const snr     = n.snr   != null ? n.snr.toFixed(1)   : "?";
    const hops    = n.hops  != null ? n.hops              : "?";
    const dist    = n.dist_km != null ? Math.round(n.dist_km) + " km" : "?";

    const safeNodeId = escapeHtml(n.node_id);
    const safeName    = escapeHtml(n.short_name) || escapeHtml(n.long_name) || "(sin nombre)";

    const searchable = (n.node_id + " " + n.short_name + " " + n.long_name).toLowerCase();

    const div = document.createElement("div");
    div.className = "node-row" + (hasPos ? "" : " no-gps") + (matchesSearch(searchable) ? "" : " hidden");
    div.dataset.search = searchable;
    div.innerHTML = `
      <div class="node-id">${{safeNodeId}}</div>
      <div class="node-name">${{safeName}}</div>
      <div class="node-meta">
        ${{ago}} · RSSI ${{rssi}} · SNR ${{snr}} · H:${{hops}} · ${{dist}}
        ${{hasPos ? "" : " · <em>sin GPS</em>"}}
      </div>
    `;
    if (hasPos) {{
      div.onclick = () => {{
        map.setView([n.lat, n.lon], Math.max(map.getZoom(), 14));
        const e = markers.get(n.node_id); (e?.mk || e)?.openPopup();
      }};
    }}
    list.appendChild(div);
  }}

  // Auto-scroll al nodo más reciente solo si el usuario no está scrolleando
  if (!listUserScrolled) {{
    list.scrollTop = list.scrollHeight;
  }}
}}

function updateStatus(st) {{
  const el = document.getElementById("conn");
  if (!el) return;
  if (st.connected) {{
    const age = fmtAge(st.last_packet_age_sec);
    el.className = "pill ok";
    el.textContent = "Conectado · " + age;
  }} else {{
    el.className = "pill bad";
    el.textContent = "Desconectado" + (st.last_error ? ": " + st.last_error : "");
  }}

  // Segunda fila de stats
  const rssiEl = document.getElementById("st-rssi");
  const snrEl  = document.getElementById("st-snr");
  if (rssiEl) rssiEl.textContent = st.avg_rssi != null ? st.avg_rssi + " dBm" : "—";
  if (snrEl)  snrEl.textContent  = st.avg_snr  != null ? st.avg_snr  + " dB"  : "—";

  const viewEl = document.getElementById("st-viewers");
  if (viewEl) viewEl.textContent = st.viewers != null ? st.viewers : "—";

  const msgsEl = document.getElementById("st-msgs24h");
  if (msgsEl) msgsEl.textContent = st.msgs_24h != null ? st.msgs_24h : "—";

  // Barra superior flotante con los 5 top-3
  renderTopBar(st);

  // Panel de estadísticas sobre el mapa
  renderMapStats(st);
}}

function fmtTime(ts) {{
  if (!ts) return "";
  const d = new Date(ts * 1000);
  return d.getHours().toString().padStart(2,"0") + ":" +
         d.getMinutes().toString().padStart(2,"0") + ":" +
         d.getSeconds().toString().padStart(2,"0");
}}

// Scroll inteligente: auto-scroll al fondo, se suspende si el usuario sube
let msgUserScrolled  = false;
let listUserScrolled = false;

function initMsgScroll() {{
  const msgList = document.getElementById("msg-list");
  if (msgList) {{
    msgList.addEventListener("scroll", () => {{
      const atBottom = msgList.scrollHeight - msgList.scrollTop - msgList.clientHeight < 40;
      msgUserScrolled = !atBottom;
    }});
  }}

  const nodeList = document.getElementById("list");
  if (nodeList) {{
    nodeList.addEventListener("scroll", () => {{
      const atBottom = nodeList.scrollHeight - nodeList.scrollTop - nodeList.clientHeight < 40;
      listUserScrolled = !atBottom;
    }});
  }}
}}

function renderMessages(msgs) {{
  const list = document.getElementById("msg-list");
  if (!list) return;
  if (!msgs || msgs.length === 0) {{
    list.innerHTML = '<div style="color:var(--muted);font-size:12px;padding:8px 0">Sin mensajes aún</div>';
    return;
  }}

  // Ordenar cronológico: el más reciente queda abajo
  const sorted = [...msgs].sort((a, b) => a.timestamp - b.timestamp);
  list.innerHTML = "";

  for (const m of sorted) {{
    const div = document.createElement("div");
    div.className = "msg-row";
    const safeSender = escapeHtml(m.from_name) || escapeHtml(m.from_id);
    const safeText   = escapeHtml(m.text);
    const safeCh     = m.channel > 0 ? `<span class="msg-ch">ch${{escapeHtml(m.channel)}}</span>` : "";
    div.innerHTML = `
      <div class="msg-meta">
        <span class="msg-sender">${{safeSender}}</span>
        ${{safeCh}}
        <span style="float:right;color:var(--muted);font-size:10px">${{fmtTime(m.timestamp)}}</span>
      </div>
      <div class="msg-text">${{safeText}}</div>
    `;
    list.appendChild(div);
  }}

  // Auto-scroll al fondo solo si el usuario no está mirando mensajes anteriores
  if (!msgUserScrolled) {{
    list.scrollTop = list.scrollHeight;
  }}
}}

// Inicializar detector de scroll cuando el DOM esté listo
initMsgScroll();

// ─── Socket.IO — actualizaciones en tiempo real ───────────────────────────────
const socket = io();

socket.on("nodes_update", (payload) => {{
  updateStatus(payload.status || {{}});
  renderNodes(payload.nodes || []);
  renderMessages(payload.messages || []);
}});

// ─── Polling de fallback (si Socket.IO no está disponible) ───────────────────
async function poll() {{
  try {{
    const r    = await fetch("/api/nodes", {{ cache: "no-store" }});
    const data = await r.json();
    updateStatus(data.status || {{}});
    renderNodes(data.nodes  || []);
    renderMessages(data.messages || []);
  }} catch(e) {{
    document.getElementById("conn").className = "pill bad";
    document.getElementById("conn").textContent = "Error: " + e;
  }}
}}

poll();
setInterval(poll, {int(POLL_REFRESH_SEC * 1000)});
</script>
</body>
</html>"""
    return Response(html, mimetype="text/html")


# =============================================================================
#                   RESET PERIÓDICO DE LA NODEDB LOCAL
# =============================================================================
#
# Cada NODEDB_RESET_INTERVAL_SEC le pedimos al nodo conectado por serial que
# resetee su propia NodeDB (comando administrativo local, no viaja por RF).
# Así no acumula indefinidamente nodos/posiciones viejas en el firmware.
# El estado de la app (nodes dict) no se toca acá — se maneja con su propio
# pruning (prune_nodes) y se repuebla de entrada desde nodesByNum al reconectar.
#
# =============================================================================

def nodedb_reset_thread():
    """Hilo daemon que resetea la NodeDB del nodo local cada 72 horas."""
    while True:
        time.sleep(NODEDB_RESET_INTERVAL_SEC)
        with iface_lock:
            iface = iface_ref
        if iface is None:
            log.debug("Reset de NodeDB omitido: sin interfaz")
            continue
        try:
            iface.localNode.resetNodeDb()
            log.info("NodeDB del nodo local reseteada")
        except Exception as e:
            log.warning(f"Error reseteando NodeDB: {e}")


# =============================================================================
#                               MAIN
# =============================================================================

def main():
    # Hilo de conexión Meshtastic
    t_mesh = threading.Thread(target=meshtastic_thread, daemon=True)
    t_mesh.start()

    # Reset de NodeDB local cada 72 horas
    t_ndb = threading.Thread(target=nodedb_reset_thread, daemon=True, name="nodedb-reset")
    t_ndb.start()

    # Hilo escritor de la auditoría de posiciones (persiste la cola a disco)
    t_audit = threading.Thread(target=audit_writer_thread, daemon=True, name="gps-audit")
    t_audit.start()

    # Al recibir SIGTERM (reinicio cada ~6h), drenar lo que quede en la cola
    def _on_sigterm(signum, frame):
        log.info("SIGTERM: drenando auditoría de posiciones...")
        try:
            audit_flush_remaining()
        finally:
            os._exit(0)
    try:
        signal.signal(signal.SIGTERM, _on_sigterm)
    except (ValueError, OSError) as e:
        log.warning(f"No se pudo registrar SIGTERM: {e}")

    log.info(f"Servidor en https://{BIND_HOST}:{BIND_PORT}")
    import os as _ssl_os
    _SSL_CERT = _ssl_os.path.join(_ssl_os.path.dirname(_ssl_os.path.abspath(__file__)), "ssl", "mapa-mesh_hopto_org.pem")
    _SSL_KEY  = _ssl_os.path.join(_ssl_os.path.dirname(_ssl_os.path.abspath(__file__)), "ssl", "mapa-mesh.key")

    if _ssl_os.path.exists(_SSL_CERT) and _ssl_os.path.exists(_SSL_KEY):
        log.info(f"Usando certificado SSL: {_SSL_CERT}")
        _ssl_ctx = (_SSL_CERT, _SSL_KEY)
    else:
        log.warning("Certificados SSL no encontrados, usando adhoc (autofirmado)")
        _ssl_ctx = 'adhoc'

    socketio.run(app, host=BIND_HOST, port=BIND_PORT, debug=False, use_reloader=False, ssl_context=_ssl_ctx, allow_unsafe_werkzeug=True)


if __name__ == "__main__":
    main()
