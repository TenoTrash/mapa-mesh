#!/usr/bin/env python3
# -*- coding: utf-8 -*-

# =============================================================================
# mapa-mesh — v1.0
# Muestra nodos Meshtastic con GPS en un mapa local.
# =============================================================================

import time
import math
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
HOME_LAT      = -34.606615
HOME_LON      = -58.4355

# Centro inicial del mapa y zoom
MAP_CENTER_LAT  = HOME_LAT
MAP_CENTER_LON  = HOME_LON
MAP_CENTER_ZOOM = 11

# Borrar nodos no escuchados después de N horas
PRUNE_AFTER_SEC = 36 * 60 * 60

# Ocultar la posición GPS (sin borrar el nodo) si no se recibe un fix fresco
# después de N horas — el nodo sigue en la lista, pero el pin desaparece.
GPS_STALE_AFTER_SEC = 36 * 60 * 60

# Resetear la NodeDB del nodo local (conectado por serial) cada N horas,
# para no acumular indefinidamente nodos/posiciones viejas en el firmware.
NODEDB_RESET_INTERVAL_SEC = 72 * 60 * 60

# Intervalo de polling del frontend (segundos)
POLL_REFRESH_SEC = 10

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
    last_gps_seen: float      = 0.0   # último fix de posición válido (distinto de last_seen)
    rssi:       Optional[float] = None
    snr:        Optional[float] = None
    hops:       Optional[int]   = None
    dist_km:    Optional[float] = None
    role:       str           = ""   # ROUTER, ROUTER_LATE, CLIENT_MUTE, CLIENT, CLIENT_HIDDEN, etc.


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
            entry = NodeEntry(node_id=node_id, last_seen=now())
            nodes[node_id] = entry
        for k, v in kwargs.items():
            if hasattr(entry, k) and v is not None:
                setattr(entry, k, v)
        entry.last_seen = now()
        if kwargs.get("lat") is not None and kwargs.get("lon") is not None:
            entry.last_gps_seen = entry.last_seen
    return entry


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
    global last_packet_ts

    with state_lock:
        last_packet_ts = now()

    from_id = str(packet.get("fromId") or packet.get("from") or "")
    if not from_id:
        return

    decoded  = packet.get("decoded") or {}
    portnum  = decoded.get("portnum", "")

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
    )


def on_connection_changed(is_connected: bool):
    global connected
    with state_lock:
        connected = is_connected


# =============================================================================
#                        HILO MESHTASTIC
# =============================================================================

def meshtastic_thread():
    global iface_ref, last_error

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
                    update_node(
                        nid,
                        short_name = user.get("shortName") or None,
                        long_name  = user.get("longName")  or None,
                        role       = str(role) if role else None,
                        lat        = lat,
                        lon        = lon,
                        dist_km    = dist_km,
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

    # RSSI y SNR promedio de nodos con datos
    rssi_vals, snr_vals = [], []
    with nodes_lock:
        for e in nodes.values():
            if e.rssi is not None: rssi_vals.append(e.rssi)
            if e.snr  is not None: snr_vals.append(e.snr)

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
    }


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

    .wrap {{ display: flex; height: 100%; }}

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
        <div class="stat-lbl">msgs 6hs</div>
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
