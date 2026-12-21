"""
AISstream.io WebSocket 스크래퍼 - 백그라운드 상시 연결 + 캐시 방식

서버가 켜져 있는 동안 WebSocket 연결을 유지하며 수신되는 선박 위치를 메모리 캐시에 쌓아두고,
검색 시점에는 캐시에서 즉시 찾는다.

선박 찾는 방법 (정확도 높은 순):
  1) 콜사인 / IMO 번호 일치 — 도선예보(부산·마산·울산·여수)에 콜사인이 있으면 이것으로 찾는다.
     AIS 정적 메시지(ShipStaticData)에 콜사인·IMO가 실려 오므로 MMSI 기준으로 묶어 둔다.
  2) 선박명 완전 일치 (공백·기호 무시)
  같은 조건에 여러 척이 걸리면(동명 선박) 해당 항구에서 가장 가까운 배를 고른다.

예전에는 "이름 일부만 겹쳐도" 같은 배로 봤는데, 이름이 "0" 같은 짧은 배가 아무 선박에나
매칭되어 엉뚱한 위치(예: 포항 선박이 인천 앞바다)가 나오는 문제가 있어 없앴다.
"""

import asyncio
import json
import logging
import math
import os
import re
import time
import websockets

logger = logging.getLogger(__name__)
AISSTREAM_WS_URL = "wss://stream.aisstream.io/v0/stream"

# 동아시아 해역 (한국 전 연안 + 중국 연안 + 일본 전역)
EAST_ASIA_BOUNDING_BOX = [[18.0, 108.0], [46.0, 146.0]]

# ── Open Waters AIS (https://openwaters.io/ais/) ──
# AISstream 은 포항·부산·울산·마산·여수 근처에 수신기가 없어 위치가 거의 안 잡힌다(실측 0척).
# Open Waters 는 AISHub 의 한국 수신기 데이터를 함께 주므로 같은 항구에서 수백 척이 잡힌다.
# 개인 용도는 계정·키 없이 익명 접속 가능 (익명 한도: 구독 면적 100 제곱도, 연결 2개).
# 데이터를 화면에 보여줄 때는 출처 표기가 필요하다 → 결과에 attribution 을 담아 앱이 표시.
OPENWATERS_WS_URL = "wss://ais.openwaters.io/v1/stream"
# 한국 남부·동해안 + 제주·대마도 접근 해역: [최소위도, 최소경도, 최대위도, 최대경도] = 7×9 = 63 제곱도
OPENWATERS_BBOX = [31.5, 123.5, 38.5, 132.5]
OPENWATERS_ATTRIBUTION = "Open Waters AIS (https://openwaters.io/ais/) · AISHub (https://www.aishub.net)"

_LIVE_MAX_AGE_SEC = 30 * 60        # 30분 넘은 위치는 "실시간"으로 보지 않음
_CACHE_KEEP_SEC = 6 * 60 * 60      # 6시간 넘게 소식 없는 선박은 캐시에서 제거 (메모리 보호)
CACHE_KEEP_SEC = _CACHE_KEEP_SEC   # main.py 에서 "캐시에 남은 마지막 위치"를 꺼낼 때 쓰는 한도

# MMSI -> 선박 정보 (위치 + 정적 정보)
_SHIPS: dict[str, dict] = {}
# 이름/콜사인/IMO -> MMSI 집합 (빠른 조회용 색인)
_BY_NAME: dict[str, set] = {}
_BY_CALLSIGN: dict[str, set] = {}
_BY_IMO: dict[str, set] = {}

# 수신 통계 (/ais/status 에서 보여줌)
_STATS = {
    "connected": False,
    "connected_since": None,
    "reconnects": 0,
    "last_error": None,
    "messages_total": 0,
    "last_message_at": None,
    "recent": [],   # 최근 메시지 수신 시각 샘플(분당 수신량 계산용)
    "by_source": {},  # 데이터 출처별 수신 건수 (aisstream / openwaters:aishub ...)
    "openwaters": {"connected": False, "connected_since": None, "reconnects": 0, "last_error": None, "messages": 0},
}


def _parse_iso(ts: str) -> float | None:
    """'2026-11-30T01:35:58.397947983+00:00' 처럼 소수점 9자리 시각도 읽는다 (파이썬 기본 파서는 6자리까지만)."""
    if not ts:
        return None
    try:
        from datetime import datetime
        t = re.sub(r"(\.\d{6})\d+", r"\1", ts.replace("Z", "+00:00"))
        return datetime.fromisoformat(t).timestamp()
    except Exception:
        return None


# 한국 해역 밖에 있는 타겟 선박은 MMSI 로 따로 구독해서 전 세계 어디서든 따라간다
# (익명 한도: MMSI 10척. 지역 구독 면적과는 별개)
OPENWATERS_MAX_MMSI = 10
_ow_ws = None
_tracked_mmsis: list[int] = []


def _ow_subscription(snapshot: bool = True) -> dict:
    sub = {"type": "subscribe", "bbox": [OPENWATERS_BBOX], "snapshot": snapshot}
    if _tracked_mmsis:
        sub["mmsi"] = list(_tracked_mmsis)
    return sub


async def set_tracked_vessels(mmsis: list) -> bool:
    """추적할 타겟 선박 MMSI 목록을 바꾼다. 바뀌었으면 구독을 갱신(최근 위치도 다시 받음)."""
    global _tracked_mmsis
    clean = []
    for m in mmsis:
        try:
            v = int(m)
        except (TypeError, ValueError):
            continue
        if 100000000 <= v <= 999999999 and v not in clean:
            clean.append(v)
    clean = clean[:OPENWATERS_MAX_MMSI]
    if sorted(clean) == sorted(_tracked_mmsis):
        return False
    _tracked_mmsis = clean
    _STATS["openwaters"]["tracked_mmsi"] = list(clean)
    ws = _ow_ws
    if ws is not None:
        try:
            await ws.send(json.dumps(_ow_subscription(snapshot=True)))
            logger.info(f"Open Waters 타겟 추적 갱신: {clean}")
        except Exception as e:
            logger.warning(f"Open Waters 구독 갱신 실패(재연결 때 반영): {e}")
    return True


def in_korea_bbox(lat, lon) -> bool:
    b = OPENWATERS_BBOX
    return lat is not None and lon is not None and b[0] <= lat <= b[2] and b[1] <= lon <= b[3]


def resolve_mmsi(vessel_name: str, callsign: str = "", port: str = "",
                 known_mmsi: str = "") -> tuple[str | None, dict | None]:
    """선박명(+콜사인)으로 MMSI 와 알려진 위치를 찾는다. 캐시에 없으면 Open Waters 검색(15분 캐시).
    known_mmsi: 예전에 이 배로 확인됐던 MMSI. Open Waters 검색에 더 이상 안 나와도(오래 안 잡힌 배)
                이 번호로 계속 추적할 수 있게 한다."""
    cs, imo = parse_callsign_imo(callsign)
    mm = set()
    if imo:
        mm |= _BY_IMO.get(imo, set())
    if cs and not mm:
        mm |= _BY_CALLSIGN.get(cs, set())
    if not mm and len(_norm_name(vessel_name)) >= 3:
        mm |= _BY_NAME.get(_norm_name(vessel_name), set())
    center = PORT_COORDS.get(port)
    best = None
    for m in mm:
        s = _SHIPS.get(m)
        if not s:
            continue
        d = _distance_km(center, (s["lat"], s["lon"])) if (center and s["lat"] is not None) else 0
        if best is None or d < best[0]:
            best = (d, m, s)
    if best and (best[0] <= _OW_MAX_DISTANCE_KM or cs or imo):
        s = best[2]
        return best[1], {"lat": s["lat"], "lon": s["lon"], "updated_at": s["updated_at"]}
    r = openwaters_last_known(vessel_name, callsign=callsign, port=port, known_mmsi=known_mmsi)
    if r and r.get("mmsi"):
        return r["mmsi"], r
    known = str(known_mmsi or "").strip()
    if known.isdigit() and len(known) == 9:
        # 검색에는 안 나오지만 번호는 아는 배: 이름을 캐시에 등록해 두어야, 추적 중에 위치가 들어왔을 때
        # (위치 신호에는 선박명이 없다) 이름으로 찾을 수 있다.
        _seed_ship({"mmsi": known, "name": vessel_name, "callsign": parse_callsign_imo(callsign)[0]})
        return known, None
    return None, None


def _seed_ship(pr: dict):
    """Open Waters 검색 결과의 선박 정보(이름·콜사인·IMO)를 캐시에 등록 (위치는 넣지 않음 — 실시간만 위치로 씀)."""
    mmsi = str(pr.get("mmsi") or "").strip()
    if not mmsi:
        return
    ship = _SHIPS.get(mmsi)
    if ship is None:
        ship = {"mmsi": mmsi, "name": "", "callsign": "", "imo": "", "destination": "N/A",
                "eta": "N/A", "speed": "N/A", "course": "N/A", "heading": None,
                "nav_status": "N/A", "lat": None, "lon": None, "updated_at": 0, "seen": time.time()}
        _SHIPS[mmsi] = ship
    name = (pr.get("name") or "").strip()
    if name and not ship["name"]:
        ship["name"] = name
        _index(_BY_NAME, _norm_name(name), mmsi)
    cs = _norm_callsign(pr.get("callsign"))
    if cs and not ship["callsign"]:
        ship["callsign"] = cs
        _index(_BY_CALLSIGN, cs, mmsi)
    imo = str(pr.get("imo") or "")
    if imo.isdigit() and len(imo) == 7 and not ship["imo"]:
        ship["imo"] = imo
        _index(_BY_IMO, imo, mmsi)


async def start_openwaters_listener():
    """Open Waters 익명 스트림으로 한국 해역 + 추적 중인 타겟 선박(MMSI)을 구독한다.
    접속하자마자 최근 위치(snapshot)를 받고 이후 들어오는 위치를 계속 받는다. 끊어지면 자동 재연결."""
    global _ow_ws
    st = _STATS["openwaters"]
    backoff = 5
    while True:
        try:
            async with websockets.connect(OPENWATERS_WS_URL, ping_timeout=30, max_size=2**22, open_timeout=20) as ws:
                await ws.send(json.dumps(_ow_subscription(snapshot=True)))
                _ow_ws = ws
                st["connected"] = True
                st["connected_since"] = int(time.time())
                logger.info("Open Waters 연결 성공 - 한국 해역 수신 시작")
                backoff = 5
                async for raw in ws:
                    try:
                        ev = json.loads(raw)
                    except Exception:
                        continue
                    kind = ev.get("type")
                    if kind == "error":
                        st["last_error"] = str(ev.get("error"))[:200]
                        logger.error(f"Open Waters 오류 응답: {ev}")
                        continue
                    if kind != "event":
                        continue
                    try:
                        _handle_openwaters_event(ev)
                        st["messages"] += 1
                    except Exception:
                        continue
        except Exception as e:
            st["last_error"] = f"{type(e).__name__}: {e}"[:200]
            logger.error(f"Open Waters 연결 끊김, {backoff}초 후 재연결: {e}")
        _ow_ws = None
        st["connected"] = False
        st["reconnects"] += 1
        await asyncio.sleep(backoff)
        backoff = min(backoff * 2, 120)


def _handle_openwaters_event(ev: dict):
    """Open Waters 이벤트를 AISstream 형식으로 바꿔 같은 처리기로 넘긴다 (필드 이름이 같은 go-ais 형식)."""
    msg_type = ev.get("msg_type") or ""
    if msg_type not in ("PositionReport", "StandardClassBPositionReport", "ShipStaticData"):
        return
    message = ev.get("message") or {}
    converted = {
        "MessageType": msg_type,
        "MetaData": {
            "MMSI": ev.get("mmsi"),
            "ShipName": message.get("Name") if msg_type == "ShipStaticData" else "",
            "latitude": ev.get("lat"),
            "longitude": ev.get("lon"),
        },
        "Message": {msg_type: message},
    }
    src = "openwaters:" + str(ev.get("source") or "?")
    _handle_message(converted, ts=_parse_iso(ev.get("time")), source=src,
                    attribution=ev.get("attribution") or OPENWATERS_ATTRIBUTION)

# 항구 근처 수신 현황을 보기 위한 대략적인 항구 좌표
PORT_COORDS = {
    "포항": (36.03, 129.42),
    "마산": (35.10, 128.62),
    "부산": (35.08, 129.06),
    "울산": (35.48, 129.40),
    "여수": (34.76, 127.78),
}


def _norm_name(name: str) -> str:
    """대문자 + 영문/숫자만 남김 (공백·기호·AIS 패딩 '@' 제거)"""
    return re.sub(r"[^A-Z0-9]", "", (name or "").upper())


def _norm_callsign(cs: str) -> str:
    return re.sub(r"[^A-Z0-9]", "", (cs or "").upper())


def parse_callsign_imo(raw: str) -> tuple[str, str]:
    """도선예보의 콜사인 필드 → (콜사인, IMO). 예: '5BWT6(9302621)' → ('5BWT6', '9302621')"""
    raw = raw or ""
    imo = ""
    m = re.search(r"\b(\d{7})\b", raw)
    if m:
        imo = m.group(1)
        raw = raw.replace(m.group(0), " ")
    cs = _norm_callsign(re.sub(r"[()]", " ", raw))
    return cs, imo


def _index(table: dict, key: str, mmsi: str):
    if key:
        table.setdefault(key, set()).add(mmsi)


def _distance_km(a: tuple, b: tuple) -> float:
    lat1, lon1 = map(math.radians, a)
    lat2, lon2 = map(math.radians, b)
    h = math.sin((lat2 - lat1) / 2) ** 2 + math.cos(lat1) * math.cos(lat2) * math.sin((lon2 - lon1) / 2) ** 2
    return 6371 * 2 * math.asin(math.sqrt(h))


async def start_ais_listener():
    """서버 시작 시 백그라운드 태스크로 실행. 끊어지면 자동 재연결하며 영구 실행된다."""
    api_key = os.environ.get("AISSTREAM_API_KEY", "").strip()
    if not api_key:
        logger.warning("AISSTREAM_API_KEY 미설정 - AIS 실시간 위치 기능 비활성화")
        _STATS["last_error"] = "AISSTREAM_API_KEY 미설정"
        return

    subscribe_msg = {
        "APIKey": api_key,
        "MessageType": "subscribe",
        "BoundingBoxes": [EAST_ASIA_BOUNDING_BOX],
        "FilterMessageTypes": ["PositionReport", "StandardClassBPositionReport", "ShipStaticData"],
    }

    backoff = 5
    while True:
        try:
            async with websockets.connect(AISSTREAM_WS_URL, ping_timeout=30, max_size=2**20) as ws:
                await ws.send(json.dumps(subscribe_msg))
                _STATS["connected"] = True
                _STATS["connected_since"] = int(time.time())
                logger.info("AISstream 연결 성공 - 동아시아 해역 수신 시작")
                backoff = 5
                async for raw in ws:
                    try:
                        _handle_message(json.loads(raw))
                    except Exception:
                        continue
        except Exception as e:
            _STATS["last_error"] = f"{type(e).__name__}: {e}"[:200]
            logger.error(f"AISstream 연결 끊김, {backoff}초 후 재연결: {e}")
        _STATS["connected"] = False
        _STATS["reconnects"] += 1
        await asyncio.sleep(backoff)
        backoff = min(backoff * 2, 120)


def _handle_message(msg: dict, ts: float | None = None, source: str = "aisstream", attribution: str | None = None):
    """ts: 메시지가 실제로 송신된 시각(없으면 지금). Open Waters 의 snapshot 처럼 과거 위치가 섞여 올 때
    받은 시각이 아니라 실제 시각으로 기록해야 '실시간'으로 잘못 표시되지 않는다."""
    now = time.time()
    _STATS["messages_total"] += 1
    _STATS["by_source"][source] = _STATS["by_source"].get(source, 0) + 1
    _STATS["last_message_at"] = int(now)
    recent = _STATS["recent"]
    if _STATS["messages_total"] % 10 == 0:  # 10개당 1개만 기록해 메모리 절약
        recent.append(now)
        if len(recent) > 3000:
            del recent[:1000]
    if _STATS["messages_total"] % 5000 == 0:
        _prune(now)

    msg_type = msg.get("MessageType", "")
    meta = msg.get("MetaData", {}) or {}
    mmsi = str(meta.get("MMSI") or "").strip()
    if not mmsi:
        return

    ship = _SHIPS.get(mmsi)
    if ship is None:
        ship = {"mmsi": mmsi, "name": "", "callsign": "", "imo": "", "destination": "N/A",
                "eta": "N/A", "speed": "N/A", "course": "N/A", "heading": None,
                "nav_status": "N/A", "lat": None, "lon": None, "updated_at": 0, "seen": now}
        _SHIPS[mmsi] = ship
    ship["seen"] = now

    name = (meta.get("ShipName") or "").strip().strip("@").strip()
    if name and _norm_name(name) and _norm_name(name) != _norm_name(ship["name"]):
        ship["name"] = name
        _index(_BY_NAME, _norm_name(name), mmsi)

    if msg_type in ("PositionReport", "StandardClassBPositionReport"):
        pos = (msg.get("Message", {}) or {}).get(msg_type, {}) or {}
        lat, lon = meta.get("latitude"), meta.get("longitude")
        if isinstance(lat, (int, float)) and isinstance(lon, (int, float)) and abs(lat) <= 90 and abs(lon) <= 180 and not (lat == 0 and lon == 0):
            when = ts if (ts and ts <= now + 60) else now
            if when < (ship["updated_at"] or 0):
                return  # 이미 더 최근 위치가 있다 (다른 출처가 먼저 알려줌)
            ship["lat"], ship["lon"] = round(lat, 4), round(lon, 4)
            ship["updated_at"] = when
            ship["source"] = source
            ship["attribution"] = attribution
        sog, cog = pos.get("Sog"), pos.get("Cog")
        if isinstance(sog, (int, float)) and sog < 102.3:
            ship["speed"] = sog
        if isinstance(cog, (int, float)) and cog < 360:
            ship["course"] = cog
        th = pos.get("TrueHeading", 511)
        ship["heading"] = th if isinstance(th, (int, float)) and 0 <= th < 360 else None
        if msg_type == "PositionReport":
            ship["nav_status"] = _nav_status(pos.get("NavigationalStatus", 15))
    elif msg_type == "ShipStaticData":
        static = (msg.get("Message", {}) or {}).get("ShipStaticData", {}) or {}
        sname = (static.get("Name") or "").strip().strip("@").strip()
        if sname and _norm_name(sname) != _norm_name(ship["name"]):
            ship["name"] = sname
            _index(_BY_NAME, _norm_name(sname), mmsi)
        cs = _norm_callsign(static.get("CallSign"))
        if cs and cs != ship["callsign"]:
            ship["callsign"] = cs
            _index(_BY_CALLSIGN, cs, mmsi)
        imo = static.get("ImoNumber")
        if isinstance(imo, int) and 1000000 <= imo <= 9999999 and str(imo) != ship["imo"]:
            ship["imo"] = str(imo)
            _index(_BY_IMO, str(imo), mmsi)
        ship["eta"] = _format_eta(static.get("Eta", {}))
        dest = (static.get("Destination") or "").strip().strip("@").strip()
        if dest:
            ship["destination"] = dest


def _prune(now: float):
    """오래 소식 없는 선박을 캐시와 색인에서 제거"""
    keep = {str(m) for m in _tracked_mmsis}
    dead = [m for m, s in _SHIPS.items() if now - s.get("seen", 0) > _CACHE_KEEP_SEC and m not in keep]
    for m in dead:
        _SHIPS.pop(m, None)
    if dead:
        dead_set = set(dead)
        for table in (_BY_NAME, _BY_CALLSIGN, _BY_IMO):
            for k in list(table.keys()):
                table[k] -= dead_set
                if not table[k]:
                    del table[k]


def _to_result(ship: dict) -> dict:
    lat, lon = ship["lat"], ship["lon"]
    return {
        "position": f"{lat}°N, {lon}°E",
        "lat": lat,
        "lon": lon,
        "destination": ship["destination"],
        "map_url": f"https://www.marinetraffic.com/en/ais/details/ships/mmsi:{ship['mmsi']}",
        "speed": ship["speed"],
        "course": ship["course"],
        "heading": ship["heading"],
        "nav_status": ship["nav_status"],
        "eta": ship["eta"],
        "mmsi": ship["mmsi"],
        "ais_name": ship["name"],
        "updated_at": int(ship["updated_at"]),
        "source": ship.get("source") or "aisstream",
        "attribution": ship.get("attribution") or "aisstream.io",
    }


def get_vessel_info(vessel_name: str, timeout: int = 10, callsign: str = "", imo: str = "",
                    port: str = "", max_age_sec: float | None = None) -> dict | None:
    """캐시에서 선박의 최근 위치를 찾는다. (timeout 인자는 하위 호환용, 사용하지 않음)
    반환값의 match 필드: 'callsign' | 'imo' | 'name' — 어떤 기준으로 찾았는지.
    max_age_sec: 이 시간 안에 받은 위치만 인정. 기본은 "실시간" 기준(30분).
                 더 크게 주면 캐시에 남아 있는 몇 시간 전 위치도 돌려준다(마지막 위치용)."""
    if max_age_sec is None:
        max_age_sec = _LIVE_MAX_AGE_SEC
    now = time.time()
    candidates: list[tuple[str, str]] = []  # (mmsi, match_type)

    cs, imo_from_cs = parse_callsign_imo(callsign)
    imo = (imo or imo_from_cs or "").strip()
    if imo:
        candidates += [(m, "imo") for m in _BY_IMO.get(imo, ())]
    if cs and not candidates:
        candidates += [(m, "callsign") for m in _BY_CALLSIGN.get(cs, ())]
    if not candidates:
        key = _norm_name(vessel_name)
        if len(key) >= 3:  # 너무 짧은 이름은 오탐 위험이 커서 이름으로 찾지 않는다
            candidates += [(m, "name") for m in _BY_NAME.get(key, ())]

    live = []
    for mmsi, how in candidates:
        ship = _SHIPS.get(mmsi)
        if not ship or ship["lat"] is None:
            continue
        if now - ship["updated_at"] > max_age_sec:
            continue
        live.append((ship, how))
    if not live:
        return None

    # 동명 선박이 여러 척이면 해당 항구에서 가장 가까운 배
    center = PORT_COORDS.get(port)
    if center and len(live) > 1:
        live.sort(key=lambda t: _distance_km(center, (t[0]["lat"], t[0]["lon"])))
    else:
        live.sort(key=lambda t: -t[0]["updated_at"])
    ship, how = live[0]
    out = _to_result(ship)
    out["match"] = how
    if center:
        out["distance_km"] = round(_distance_km(center, (ship["lat"], ship["lon"])))
    return out


# ── Open Waters 마지막 위치 검색 (실시간 위치가 없을 때만) ──
_OW_LOOKUP_CACHE: dict[tuple, tuple[float, dict | None]] = {}
_OW_LOOKUP_TTL_SEC = 15 * 60           # 같은 선박은 15분에 한 번만 조회 (익명 한도: 분당 20회)
_OW_MAX_DISTANCE_KM = 3000             # 이름만 같은 배는 항구에서 이 거리 안(동아시아: 대만·중국 연안·일본)만 인정
                                       # 콜사인·IMO 가 일치하면 거리와 상관없이 같은 배로 본다


def openwaters_last_known(vessel_name: str, callsign: str = "", port: str = "",
                          known_mmsi: str = "") -> dict | None:
    """Open Waters 검색으로 선박의 마지막 위치를 찾는다 (몇 시간~며칠 전일 수 있음 → stale=True).
    이름이 정확히 같은 배 중 항구에서 가장 가까운 배, 콜사인이 있으면 콜사인이 같은 배를 우선."""
    key_name = _norm_name(vessel_name)
    if len(key_name) < 3:
        return None
    cache_key = (key_name, port)
    hit = _OW_LOOKUP_CACHE.get(cache_key)
    if hit and time.time() - hit[0] < _OW_LOOKUP_TTL_SEC:
        return hit[1]
    result = None
    try:
        import urllib.parse
        import urllib.request
        q = urllib.parse.quote(vessel_name.strip())
        center = PORT_COORDS.get(port)
        url = f"https://ais.openwaters.io/v1/vessels?q={q}"
        if center:
            url += f"&around={center[0]},{center[1]}"
        req = urllib.request.Request(url, headers={"User-Agent": "SparkMobile/1.0 (personal pilot schedule app)"})
        with urllib.request.urlopen(req, timeout=8) as r:
            feats = json.loads(r.read().decode()).get("features", [])
        cs, imo = parse_callsign_imo(callsign)
        cands = []
        for f in feats:
            pr = f.get("properties") or {}
            coords = (f.get("geometry") or {}).get("coordinates") or []
            if len(coords) < 2 or _norm_name(pr.get("name")) != key_name:
                continue
            lon, lat = coords[0], coords[1]
            dist = _distance_km(center, (lat, lon)) if center else 0
            same_id = bool((cs and _norm_callsign(pr.get("callsign")) == cs) or (imo and str(pr.get("imo") or "") == imo)
                           or (known_mmsi and str(pr.get("mmsi") or "") == str(known_mmsi)))
            if center and dist > _OW_MAX_DISTANCE_KM and not same_id:
                continue
            cands.append((0 if same_id else 1, dist, lat, lon, pr))
        if cands:
            cands.sort(key=lambda c: (c[0], c[1]))
            _, dist, lat, lon, pr = cands[0]
            seen = _parse_iso(pr.get("seen")) or 0
            _seed_ship(pr)
            sog, cog, hd = pr.get("sog"), pr.get("cog"), pr.get("heading")
            result = {
                "position": f"{round(lat, 4)}°N, {round(lon, 4)}°E",
                "lat": round(lat, 4), "lon": round(lon, 4),
                "destination": pr.get("destination") or "N/A",
                "map_url": f"https://www.marinetraffic.com/en/ais/details/ships/mmsi:{pr.get('mmsi')}",
                "speed": sog if isinstance(sog, (int, float)) else "N/A",
                "course": cog if isinstance(cog, (int, float)) and cog < 360 else "N/A",
                "heading": hd if isinstance(hd, (int, float)) and 0 <= hd < 360 else None,
                "nav_status": _nav_status(pr["nav_status"]) if isinstance(pr.get("nav_status"), int) else "N/A",
                "eta": pr.get("eta") or "N/A",
                "mmsi": str(pr.get("mmsi") or ""),
                "ais_name": pr.get("name") or "",
                "updated_at": int(seen),
                "near": pr.get("near"),
                "distance_km": round(dist) if center else None,
                "match": ("mmsi" if (known_mmsi and str(pr.get("mmsi") or "") == str(known_mmsi)
                                     and not (cs and _norm_callsign(pr.get("callsign")) == cs)) else "callsign")
                         if cands[0][0] == 0 else "name",
                "source": "openwaters:" + str(pr.get("source") or "?"),
                "attribution": OPENWATERS_ATTRIBUTION,
                "stale": True,
            }
    except Exception as e:
        logger.warning(f"Open Waters 검색 실패({vessel_name}): {e}")
        return hit[1] if hit else None  # 실패하면 이전 결과라도
    _OW_LOOKUP_CACHE[cache_key] = (time.time(), result)
    if len(_OW_LOOKUP_CACHE) > 500:
        for k in sorted(_OW_LOOKUP_CACHE, key=lambda k: _OW_LOOKUP_CACHE[k][0])[:200]:
            _OW_LOOKUP_CACHE.pop(k, None)
    return result


def ais_status() -> dict:
    """AIS 수신 상태 요약 (진단용)"""
    now = time.time()
    recent = _STATS["recent"]
    last_5min = sum(1 for t in recent if now - t <= 300) * 10
    fresh = [s for s in _SHIPS.values() if s["lat"] is not None and now - s["updated_at"] <= _LIVE_MAX_AGE_SEC]
    near = {}
    for p, c in PORT_COORDS.items():
        near[p] = sum(1 for s in fresh if _distance_km(c, (s["lat"], s["lon"])) <= 40)
    korea = sum(1 for s in fresh if 33.0 <= s["lat"] <= 38.7 and 124.5 <= s["lon"] <= 131.0)
    return {
        "connected": _STATS["connected"],
        "connected_since": _STATS["connected_since"],
        "reconnects": _STATS["reconnects"],
        "last_error": _STATS["last_error"],
        "messages_total": _STATS["messages_total"],
        "messages_last_5min": last_5min,
        "last_message_age_sec": int(now - _STATS["last_message_at"]) if _STATS["last_message_at"] else None,
        "ships_cached": len(_SHIPS),
        "ships_live_30min": len(fresh),
        "ships_live_korea": korea,
        "ships_live_within_40km_of_port": near,
        "with_callsign": sum(1 for s in _SHIPS.values() if s["callsign"]),
        "live_by_source": {src: sum(1 for s in fresh if s.get("source") == src) for src in {s.get("source") for s in fresh}},
        "messages_by_source": _STATS["by_source"],
        "openwaters": {k: v for k, v in _STATS["openwaters"].items()},
    }


def _format_eta(eta) -> str:
    if not eta:
        return "N/A"
    if isinstance(eta, str):
        return eta
    if isinstance(eta, dict):
        month = eta.get("Month", 0)
        day = eta.get("Day", 0)
        hour = eta.get("Hour", 0)
        minute = eta.get("Minute", 0)
        if month and day:
            return f"{month:02d}/{day:02d} {hour:02d}:{minute:02d} UTC"
    return str(eta)


def _nav_status(code: int) -> str:
    status_map = {
        0: "항행 중",
        1: "닻 내림",
        2: "조종 불능",
        3: "조종 제한",
        5: "계류 중",
        8: "예항 중",
        15: "미정의",
    }
    return status_map.get(code, f"상태 {code}")
