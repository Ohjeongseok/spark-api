"""
Spark Mobile - 선박 조회 API 서버
"""

from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
import psycopg2
import psycopg2.extras
import os
import asyncio
import json
import random
import logging
import re
import threading
import time
from datetime import datetime, timedelta, timezone
import firebase_admin
from firebase_admin import credentials, messaging
from scraper.pilot_station import get_pob_info, get_all_pob_info, clean_ship_name, yeosu_date_info
from scraper.marinetraffic import CACHE_KEEP_SEC, get_vessel_info, start_ais_listener, start_openwaters_listener, ais_status, openwaters_last_known, set_tracked_vessels, resolve_mmsi, in_korea_bbox

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

app = FastAPI(title="Spark Mobile API")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

DATABASE_URL = os.environ.get("DATABASE_URL", "")
SUPPORTED_PORTS = ["포항", "마산", "부산", "울산", "여수"]
MISSING_RESET_THRESHOLD = 3  # 예보 연속 미검출 n회 → 타겟 상태 초기화
REMIND_BEFORE_MIN = int(os.environ.get("REMIND_BEFORE_MIN", "60"))  # 도선 몇 분 전에 임박 알림을 보낼지
KST = timezone(timedelta(hours=9), "KST")  # 한국은 서머타임이 없어 고정 오프셋으로 충분

# /monitor가 겹쳐 실행되면(이전 실행이 아직 안 끝났는데 다음 호출이 오는 경우) 같은 알림이
# 두 번 갈 수 있으므로 한 번에 하나만 돌게 한다.
_monitor_lock = asyncio.Lock()
_monitor_task: asyncio.Task | None = None
_last_monitor: dict = {}
_server_started_at = time.time()

# ── 오래 연락 없는 사용자 정리 ──
# 앱을 지운 폰의 타겟은 서버에 계속 남는다. 30일 넘게 아무 연락이 없는 사용자 ID 중에서,
# 알림 토큰이 더는 유효하지 않은(= 앱이 지워진) 사용자만 지운다.
# - "연락": 새 앱의 15분 연동 점검, 위젯 갱신, 앱 사용 등 서버 호출
# - 옛 버전 앱은 앱을 열 때만 연락하므로, 지우기 직전에 Firebase 로 토큰을 검사(실제 발송 없음)해서
#   앱이 아직 깔려 있으면 지우지 않는다. 검사 결과가 애매하면(네트워크 오류 등) 지우지 않는다.
INACTIVE_DELETE_DAYS = 30
_CLEANUP_INTERVAL_SEC = 24 * 60 * 60      # 정리는 하루 한 번
_FLUSH_INTERVAL_SEC = 6 * 60 * 60         # 메모리에 모은 기록을 DB 에 쓰는 주기
_seen_pending: dict[str, float] = {}      # 아직 DB 에 안 쓴 "연락 옴" 기록
_last_flush = time.time()
_last_cleanup = 0.0
_last_cleanup_result: dict = {}
_persist_lock = threading.Lock()


def touch_user(user_id: str):
    """이 사용자의 폰이 살아 있다고 메모리에 기록 (DB 에는 6시간마다 한꺼번에 씀 → DB 를 깨우지 않음)."""
    if user_id:
        _seen_pending[user_id] = time.time()


def flush_persistent(force: bool = False) -> dict:
    """메모리에 모아둔 '연락 옴'·'마지막 위치' 기록을 DB 에 한꺼번에 저장."""
    global _last_flush
    if not force and time.time() - _last_flush < _FLUSH_INTERVAL_SEC:
        return {}
    with _persist_lock:
        seen = dict(_seen_pending)
        ais_rows = [(k, json.dumps(_ais_mem[k][0], ensure_ascii=False), _ais_mem[k][1]) for k in list(_ais_dirty) if k in _ais_mem]
        if not seen and not ais_rows:
            _last_flush = time.time()
            return {"users": 0, "ais": 0}
        with get_conn() as conn:
            with conn.cursor() as cur:
                if seen:
                    cur.executemany("""
                        INSERT INTO user_seen (user_id, last_seen) VALUES (%s, to_timestamp(%s) AT TIME ZONE 'UTC')
                        ON CONFLICT (user_id) DO UPDATE SET last_seen = GREATEST(user_seen.last_seen, EXCLUDED.last_seen)
                    """, list(seen.items()))
                if ais_rows:
                    cur.executemany("""
                        INSERT INTO ais_last_seen (vessel, data, seen_at) VALUES (%s, %s, %s)
                        ON CONFLICT (vessel) DO UPDATE SET data = EXCLUDED.data, seen_at = EXCLUDED.seen_at
                        WHERE ais_last_seen.seen_at <= EXCLUDED.seen_at
                    """, ais_rows)
            conn.commit()
        for u, t in seen.items():
            if _seen_pending.get(u) == t:
                _seen_pending.pop(u, None)
        for k, *_ in ais_rows:
            _ais_dirty.discard(k)
        _last_flush = time.time()
        print(f"💾 일괄 저장: 사용자 {len(seen)}명, 마지막 위치 {len(ais_rows)}척")
        return {"users": len(seen), "ais": len(ais_rows)}


def token_alive(token: str) -> bool | None:
    """알림 토큰이 아직 유효한지 Firebase 로 확인 (dry_run: 실제로 보내지 않음).
    True=앱 설치됨, False=앱 삭제됨/잘못된 토큰, None=확인 불가(그럴 땐 지우지 않는다)."""
    if not token:
        return False           # 토큰이 아예 없으면 알림도 못 받는 상태
    if not _firebase_initialized:
        return None            # Firebase 를 못 쓰면 판단 보류 (지우지 않음)
    try:
        messaging.send(messaging.Message(token=token, data={"ping": "1"}), dry_run=True)
        return True
    except (messaging.UnregisteredError, messaging.SenderIdMismatchError):
        return False
    except Exception as e:
        if type(e).__name__ in ("InvalidArgumentError",) and "token" in str(e).lower():
            return False
        print(f"토큰 확인 불가(지우지 않음): {type(e).__name__}: {e}")
        return None


def cleanup_inactive_users(force: bool = False) -> dict:
    """30일 넘게 연락 없고, 알림 토큰도 무효인 사용자의 타겟·토큰 삭제 (하루 한 번)."""
    global _last_cleanup, _last_cleanup_result
    now = time.time()
    if not force and now - _last_cleanup < _CLEANUP_INTERVAL_SEC:
        return _last_cleanup_result
    _last_cleanup = now
    flush_persistent(force=True)  # 메모리에만 있던 "연락 옴" 기록부터 반영
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT u.user_id,
                       COALESCE(f.token, (SELECT t.fcm_token FROM targets t
                                          WHERE t.user_id = u.user_id AND COALESCE(t.fcm_token, '') <> '' LIMIT 1))
                FROM user_seen u LEFT JOIN fcm_tokens f ON f.user_id = u.user_id
                WHERE u.last_seen < NOW() - (%s || ' days')::interval
            """, (str(INACTIVE_DELETE_DAYS),))
            stale = cur.fetchall()
    to_delete, kept_alive, unknown = [], [], []
    for uid, token in stale:
        alive = token_alive(token) if token else False
        if alive is True:
            kept_alive.append(uid)
        elif alive is False:
            to_delete.append(uid)
        else:
            unknown.append(uid)
    deleted_targets = 0
    with get_conn() as conn:
        with conn.cursor() as cur:
            if kept_alive:  # 앱이 아직 깔려 있음 → 살아 있는 것으로 기록하고 유지
                cur.execute("UPDATE user_seen SET last_seen = NOW() WHERE user_id = ANY(%s)", (kept_alive,))
            if to_delete:
                cur.execute("DELETE FROM targets WHERE user_id = ANY(%s)", (to_delete,))
                deleted_targets = cur.rowcount
                cur.execute("DELETE FROM fcm_tokens WHERE user_id = ANY(%s)", (to_delete,))
                cur.execute("DELETE FROM user_seen WHERE user_id = ANY(%s)", (to_delete,))
                cur.execute("DELETE FROM user_settings WHERE user_id = ANY(%s)", (to_delete,))
        conn.commit()
    if to_delete:
        invalidate_targets_cache()
        print(f"🧹 {INACTIVE_DELETE_DAYS}일 무연락 + 앱 삭제 확인 {len(to_delete)}명, 타겟 {deleted_targets}개 정리")
    _last_cleanup_result = {"at": int(now), "users": len(to_delete), "targets": deleted_targets,
                            "kept_alive": len(kept_alive), "unknown_kept": len(unknown)}
    return _last_cleanup_result


# 점검용 타겟 목록 메모리 캐시.
# Neon 무료 DB는 5분간 쿼리가 없으면 잠들고, 깨어 있는 시간만큼 월 100 CU-시간에서 차감된다.
# 10분마다 점검할 때마다 DB를 읽으면 DB가 거의 잠들지 못하므로, 타겟 목록은 메모리에 두고
# 타겟/토큰이 바뀔 때(= 이 서버의 API를 통해서만 바뀜)만 다시 읽는다.
# DB에는 실제로 알림을 보냈을 때만 쓴다.
_targets_cache: list[dict] | None = None
_missing: dict[tuple, int] = {}  # (user, port, vessel) -> 예보 연속 미검출 횟수 (메모리만)


def invalidate_targets_cache():
    global _targets_cache
    _targets_cache = None


def _load_targets() -> list[dict]:
    global _targets_cache
    if _targets_cache is None:
        with get_conn() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
                # 타겟 저장 시점에 FCM 토큰이 아직 없었던 경우(앱 첫 실행 직후)를 위해
                # fcm_tokens 테이블의 최신 토큰으로 보완한다.
                # 알림 토큰이 없는 타겟도 함께 읽어 둔다 → 앱의 타겟 목록·위젯도 DB 없이 메모리에서 응답.
                # (알림 점검은 토큰이 있는 타겟만 대상으로 한다)
                cur.execute("""
                    SELECT t.id, t.user_id, t.port, t.vessel, t.last_key,
                           COALESCE(NULLIF(t.fcm_token, ''), f.token) AS fcm_token,
                           t.reminded_for, COALESCE(t.missing_count, 0) AS missing_count
                    FROM targets t
                    LEFT JOIN fcm_tokens f ON f.user_id = t.user_id
                    ORDER BY t.id
                """)
                _targets_cache = [dict(r) for r in cur.fetchall()]
        print(f"📥 타겟 목록 DB에서 다시 읽음: {len(_targets_cache)}개")
    return _targets_cache

# Firebase Admin SDK 초기화
_firebase_initialized = False

def init_firebase():
    global _firebase_initialized
    if _firebase_initialized:
        return True
    try:
        cred_json = os.environ.get("FIREBASE_CREDENTIALS", "")
        if not cred_json:
            print("⚠️  FIREBASE_CREDENTIALS 환경변수 없음 - 푸시 알림 비활성화")
            return False
        cred_dict = json.loads(cred_json)
        cred = credentials.Certificate(cred_dict)
        firebase_admin.initialize_app(cred)
        _firebase_initialized = True
        print("✅ Firebase Admin SDK 초기화 완료")
        return True
    except Exception as e:
        print(f"❌ Firebase 초기화 실패: {e}")
        return False


def get_conn():
    return psycopg2.connect(DATABASE_URL)


def init_db():
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                CREATE TABLE IF NOT EXISTS targets (
                    id SERIAL PRIMARY KEY,
                    user_id TEXT NOT NULL,
                    port TEXT NOT NULL,
                    vessel TEXT NOT NULL,
                    last_key TEXT,
                    fcm_token TEXT,
                    UNIQUE(user_id, port, vessel)
                )
            """)
            # 예보가 연속으로 몇 번 안 보였는지. 일정 횟수 이상이면 last_key를 비워
            # 같은 선박이 다시 잡힐 때 "변경"이 아니라 "등록" 알림이 가도록 한다.
            cur.execute("ALTER TABLE targets ADD COLUMN IF NOT EXISTS missing_count INTEGER DEFAULT 0")
            # 임박 알림을 이미 보낸 작업일시. 작업일시가 바뀌면(연기 등) 새 시각 기준으로 다시 알린다.
            cur.execute("ALTER TABLE targets ADD COLUMN IF NOT EXISTS reminded_for TEXT")
            # 선박별 마지막으로 잡힌 AIS 위치. AIS 캐시는 메모리라 서버가 재시작되거나
            # 선박이 수신 범위를 벗어나면 사라지므로, "마지막으로 본 위치"를 DB에 남겨둔다.
            cur.execute("""
                CREATE TABLE IF NOT EXISTS ais_last_seen (
                    vessel TEXT PRIMARY KEY,
                    data TEXT NOT NULL,
                    seen_at DOUBLE PRECISION NOT NULL
                )
            """)
            # 사용자별 마지막 연락 시각 (30일 무연락 정리용)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS user_seen (
                    user_id TEXT PRIMARY KEY,
                    last_seen TIMESTAMP NOT NULL DEFAULT NOW()
                )
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS fcm_tokens (
                    user_id TEXT PRIMARY KEY,
                    token TEXT NOT NULL,
                    updated_at TIMESTAMP DEFAULT NOW()
                )
            """)
            # 사용자별 알림 설정: 변경 알림에서 뺄 항목(쉼표로 구분, 예: "pilot,tug")
            cur.execute("""
                CREATE TABLE IF NOT EXISTS user_settings (
                    user_id TEXT PRIMARY KEY,
                    muted_fields TEXT NOT NULL DEFAULT '',
                    updated_at TIMESTAMP DEFAULT NOW()
                )
            """)
            # 기록이 없는 기존 사용자는 "지금 연락 옴"으로 등록 → 배포 직후 누구도 지워지지 않고 30일 유예
            cur.execute("""
                INSERT INTO user_seen (user_id, last_seen)
                SELECT DISTINCT user_id, NOW() FROM targets
                UNION
                SELECT user_id, NOW() FROM fcm_tokens
                ON CONFLICT (user_id) DO NOTHING
            """)
        conn.commit()


# ── AIS 마지막 위치 보존 ──────────────────────

def _vessel_key(name: str) -> str:
    return (name or "").strip().upper().replace(" ", "")


# 선박별 마지막 AIS 위치 (메모리). 서버 시작 시 DB 에서 한 번 읽고, 바뀐 것만 6시간마다 저장.
_ais_mem: dict[str, tuple[dict, float]] = {}
_ais_dirty: set[str] = set()


def load_ais_memory():
    """서버 시작 시 DB 의 마지막 위치 기록을 메모리로 불러온다 (한 번만)."""
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT vessel, data, seen_at FROM ais_last_seen")
            rows = cur.fetchall()
    for vessel, data, seen_at in rows:
        try:
            _ais_mem[vessel] = (json.loads(data), float(seen_at))
        except Exception:
            continue
    print(f"📥 마지막 위치 기록 {len(_ais_mem)}척 불러옴")


def remember_ais(vessel: str, ais: dict | None):
    """실시간 AIS가 잡혔을 때 마지막 위치로 기억 (메모리만, DB 는 일괄 저장 때)."""
    if not ais or ais.get("lat") is None or ais.get("lon") is None:
        return
    key = _vessel_key(vessel)
    seen_at = float(ais.get("updated_at") or time.time())
    old = _ais_mem.get(key)
    if old and old[1] >= seen_at:
        return
    _ais_mem[key] = (dict(ais), seen_at)
    _ais_dirty.add(key)


def load_last_ais(vessel: str) -> dict | None:
    """실시간 AIS가 없을 때 보여줄 마지막 위치. stale=True 와 updated_at(수신 시각)을 붙여준다."""
    hit = _ais_mem.get(_vessel_key(vessel))
    if not hit:
        return None
    data = dict(hit[0])
    data["updated_at"] = int(hit[1])
    data["stale"] = True
    return data


# 이보다 오래된 "마지막 위치"는 보여주지 않는다 (기본 3일)
LAST_AIS_MAX_AGE_SEC = float(os.environ.get("LAST_AIS_MAX_AGE_DAYS", "3")) * 86400


def lookup_ais(vessel: str, port: str = "", pob: dict | None = None) -> tuple[dict | None, dict | None]:
    """(실시간 ais, 마지막 위치 last_ais). 실시간이 있으면 저장하고 last_ais는 None.
    도선예보(pob)에 콜사인이 있으면 이름보다 콜사인/IMO로 먼저 찾는다 (동명 선박·오매칭 방지)."""
    pob = pob or {}
    name = str(pob.get("ship_name") or vessel)
    callsign = str(pob.get("callsign") or "")
    ais = get_vessel_info(name, callsign=callsign, port=port)
    if not ais and name.strip().upper() != vessel.strip().upper():
        ais = get_vessel_info(vessel, callsign=callsign, port=port)
    if ais:
        remember_ais(vessel, ais)
        return ais, None

    # 실시간(30분 이내) 위치가 없으면, 아래 셋 중 가장 최근 것을 "마지막 위치"로 쓴다.
    # 1) 서버가 직접 받은 신호 중 캐시에 남아 있는 것 (30분~6시간 전)
    recent = get_vessel_info(name, callsign=callsign, port=port, max_age_sec=CACHE_KEEP_SEC)
    if recent:
        remember_ais(vessel, recent)
    # 2) 예전에 받아서 기억해 둔 위치 (1번을 방금 기억했으면 그것이 들어 있다)
    last = load_last_ais(vessel)
    # 3) Open Waters 검색 결과. 예전에 확인된 MMSI 가 있으면 같은 번호의 배를 우선한다(동명 선박 방지).
    try:
        ow = openwaters_last_known(clean_ship_name(name) or name, callsign=callsign, port=port,
                                   known_mmsi=str((last or {}).get("mmsi") or ""))
    except Exception:
        ow = None
    if ow and (not last or (ow.get("updated_at") or 0) > (last.get("updated_at") or 0)):
        last = ow
    # 너무 오래된 위치는 지금 위치와 무관할 가능성이 커서 보여주지 않는다 → 앱에는 "AIS 신호 없음"으로 표시.
    # (기억해 둔 기록과 MMSI 는 지우지 않으므로 추적은 계속된다)
    if last and time.time() - (last.get("updated_at") or 0) > LAST_AIS_MAX_AGE_SEC:
        last = None
    return None, last


def record_target_position(vessel: str, port: str, pob: dict | None = None):
    """점검 때마다 호출: 타겟 선박이 서버 캐시에 잡혀 있으면 그 위치를 기억해 둔다.
    예전에는 누가 앱·위젯을 열어 조회할 때만 기억했기 때문에, 아무도 보지 않는 동안 지나간 위치는 남지 않았다."""
    pob = pob or {}
    name = str(pob.get("ship_name") or clean_ship_name(vessel) or vessel)
    pos = get_vessel_info(name, callsign=str(pob.get("callsign") or ""), port=port, max_age_sec=CACHE_KEEP_SEC)
    if pos:
        remember_ais(vessel, pos)


# ── 항구 예보 공유 캐시 ────────────────────
# 여러 사람의 위젯·검색·항구 현황이 같은 항구를 동시에 찾아도 도선사회 사이트는 5분에 한 번만 조회한다.
_SCHEDULE_TTL_SEC = 300
_SCHEDULE_FAIL_TTL_SEC = 30   # 사이트 장애로 빈 목록이면 30초만 기억 (너무 자주 재시도하지 않게)
_sched_cache: dict[str, tuple[float, list]] = {}
_sched_locks: dict[str, threading.Lock] = {p: threading.Lock() for p in SUPPORTED_PORTS}


def cached_all_pob(port: str) -> list[dict]:
    lock = _sched_locks.setdefault(port, threading.Lock())
    with lock:  # 같은 항구를 동시에 요청하면 한 번만 조회하고 나머지는 결과를 기다린다
        hit = _sched_cache.get(port)
        if hit:
            ttl = _SCHEDULE_TTL_SEC if hit[1] else _SCHEDULE_FAIL_TTL_SEC
            if time.time() - hit[0] < ttl:
                return list(hit[1])
        try:
            vessels = get_all_pob_info(port) or []
        except Exception as e:
            print(f"{port} 예보 조회 실패: {e}")
            vessels = []
        if not vessels and hit and hit[1] and time.time() - hit[0] < 30 * 60:
            # 사이트가 잠깐 실패하면 30분 이내의 직전 목록을 계속 쓴다
            _sched_cache[port] = (time.time() - _SCHEDULE_TTL_SEC + _SCHEDULE_FAIL_TTL_SEC, hit[1])
            return list(hit[1])
        _sched_cache[port] = (time.time(), vessels)
        return list(vessels)


def find_pob_in(vessels: list[dict], vessel: str) -> dict | None:
    v = clean_ship_name(vessel).upper()
    for item in vessels or []:
        if v and v in str(item.get("ship_name", "")).upper():
            return item
    return None


# ── 도선예보 변경 내용 요약 ────────────────────

_CHANGE_LABELS = [
    ("pilot_time", "작업일시"),
    ("status", "상태"),
    ("from_to", "From→To"),
    ("berth", "선석/비고"),
    ("pilot", "도선사"),
    ("tug", "예선"),
    ("berth_side", "접현"),
    ("draft", "흘수"),
    ("agent", "대리점"),
    ("note", "특이사항"),
]


def _clean(v) -> str:
    return " ".join(str(v if v is not None else "").split())


def summarize_pob(pob: dict) -> str:
    """등록 알림용 한 줄 요약: 작업일시 · 상태 · From→To · 대리점"""
    parts = [_clean(pob.get(k)) for k in ("pilot_time", "status", "from_to")]
    agent = agent_text(pob)
    if agent:
        parts.append(agent)
    return " · ".join(p for p in parts if p and p != "N/A")


def agent_text(pob: dict) -> str:
    """알림에 붙일 "대리점 OO" (대리점 정보가 없으면 빈 문자열)"""
    agent = _clean((pob or {}).get("agent"))
    return f"대리점 {agent}" if agent and agent not in ("N/A", "-") else ""


# 사용자가 "이 항목이 바뀐 것은 알리지 않기"로 고를 수 있는 항목.
# 작업일시(pilot_time)는 이 앱의 핵심이라 끌 수 없다.
MUTABLE_FIELDS = [f for f, _ in _CHANGE_LABELS if f != "pilot_time"]

# 사용자별 제외 항목 (메모리). 서버 시작 시 DB 에서 한 번 읽고, 설정을 바꿀 때만 DB 에 쓴다.
_muted_fields: dict[str, frozenset] = {}


def load_user_settings():
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT user_id, muted_fields FROM user_settings")
            rows = cur.fetchall()
    _muted_fields.clear()
    for user_id, muted in rows:
        fields = frozenset(f for f in (muted or "").split(",") if f in MUTABLE_FIELDS)
        if fields:
            _muted_fields[user_id] = fields
    print(f"📥 알림 설정 불러옴: {len(_muted_fields)}명")


def _only_date_added(before: str, after: str) -> bool:
    """예전 기록에는 날짜가 없고, 새 값은 같은 시각 앞에 날짜(MM-DD)만 붙은 경우인가"""
    m = re.fullmatch(r"\d{1,2}-\d{1,2}(?:\(불확실\))? (.+)", after)
    if not m or re.match(r"\d{1,2}-\d{1,2} ", before):
        return False
    old = {"AM:AM": "AM", "PM:PM": "PM"}.get(before, before)
    return old == m.group(1)


def describe_changes(old_key: str, pob: dict, muted: frozenset = frozenset()) -> str:
    """이전 상태(JSON 문자열)와 현재 예보를 비교해 무엇이 바뀌었는지 설명한다.
    muted: 사용자가 알림에서 뺀 항목. 그 항목만 바뀌었으면 빈 문자열 → 알림 없이 기록만 갱신된다."""
    try:
        old = json.loads(old_key) if old_key else {}
    except Exception:
        old = {}
    if not isinstance(old, dict):
        old = {}
    changes = []
    for field, label in _CHANGE_LABELS:
        if field in muted:
            continue  # 사용자가 알림에서 뺀 항목
        if field not in old and old:
            continue  # 예전 기록에 없던 항목(새로 추가된 필드)은 변경으로 보지 않는다
        before, after = _clean(old.get(field)), _clean(pob.get(field))
        if before == after:
            continue
        if field == "agent" and (not after or before.startswith(after + " ")):
            continue  # 대리점 표기 정리(여수·광양 "팬스코 광양" → "팬스코", 부산 선사 칸 제외)는 변경으로 보지 않는다
        if field == "pilot_time":
            if _only_date_added(before, after):
                continue  # 여수·광양: 표기에 날짜만 새로 붙은 것 (13:30 → 12-18 13:30, PM:PM → 12-19 PM)
            if before.replace("(불확실)", "") == after.replace("(불확실)", ""):
                continue  # 날짜·시각은 그대로이고 "(불확실)" 표시만 붙거나 떨어진 것
        if before and after:
            changes.append(f"{label} {before} → {after}")
        elif after:
            changes.append(f"{label} {after}")
        else:
            changes.append(f"{label} 삭제")
    return "\n".join(changes[:4])


# ── 도선 임박 알림 ──────────────────────────

def parse_pilot_time(raw: str, now: datetime | None = None) -> datetime | None:
    """항구마다 다른 작업일시 표기를 KST 시각으로 바꾼다.
    "11-11 08:30"(포항), "11일 08:00"(마산), "2026-11-11 10:00 +"(부산), "오늘/내일 10:00"(울산), "09:30"(여수)"""
    if not raw:
        return None
    now = now or datetime.now(KST)
    t = re.search(r"(\d{1,2}):(\d{2})", raw)
    if not t:
        return None
    hh, mm = int(t.group(1)), int(t.group(2))
    if hh > 23 or mm > 59:
        return None
    year, month, day = now.year, now.month, now.day
    full = re.search(r"(\d{4})-(\d{1,2})-(\d{1,2})", raw)
    md = re.search(r"(?<!\d)(\d{1,2})-(\d{1,2})(?!\d)", raw)
    d_only = re.search(r"(\d{1,2})일", raw)
    try:
        if full:
            year, month, day = int(full.group(1)), int(full.group(2)), int(full.group(3))
            return datetime(year, month, day, hh, mm, tzinfo=KST)
        if md:
            month, day = int(md.group(1)), int(md.group(2))
            if month == 1 and now.month == 12:
                year += 1  # 연말에 올라온 다음 해 1월 예보
            return datetime(year, month, day, hh, mm, tzinfo=KST)
        if d_only:
            day = int(d_only.group(1))
            if day < now.day - 15:  # 월말에 올라온 다음 달 초 예보
                month, year = (1, year + 1) if month == 12 else (month + 1, year)
            return datetime(year, month, day, hh, mm, tzinfo=KST)
        base = datetime(year, month, day, hh, mm, tzinfo=KST)
        if "내일" in raw:
            return base + timedelta(days=1)
        if "오늘" not in raw and base < now - timedelta(hours=12):
            # 날짜 없이 시각만 있는 경우(여수): 한참 지난 시각이면 다음 날 작업으로 본다
            return base + timedelta(days=1)
        return base
    except ValueError:
        return None


def maybe_send_reminder(target: dict, pob: dict, fcm_token: str) -> str | None:
    """작업일시가 REMIND_BEFORE_MIN 분 이내로 다가왔고 아직 알리지 않았으면 임박 알림을 보낸다."""
    pilot_time = _clean(pob.get("pilot_time"))
    when = parse_pilot_time(pilot_time)
    if not when:
        return None
    minutes = (when - datetime.now(KST)).total_seconds() / 60
    if not (0 <= minutes <= REMIND_BEFORE_MIN):
        return None
    if (target.get("reminded_for") or "") == pilot_time:
        return None  # 이 작업일시로는 이미 알림

    vessel, port = target["vessel"], target["port"]
    left = max(1, int(round(minutes)))
    title = f"⏰ {clean_ship_name(vessel) or vessel} 도선 {left}분 전"
    parts = [f"{port}항", when.strftime("%H:%M")] + [
        _clean(pob.get(k)) for k in ("status", "from_to") if _clean(pob.get(k)) not in ("", "N/A")
    ]
    if agent_text(pob):
        parts.append(agent_text(pob))
    body = " · ".join(parts)
    send_push_notification(fcm_token, title, body, {"port": port, "vessel": vessel},
                           channel_id="pilot_imminent_channel")
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "UPDATE targets SET reminded_for = %s WHERE user_id = %s AND port = %s AND vessel = %s",
                (pilot_time, target["user_id"], port, vessel),
            )
        conn.commit()
    target["reminded_for"] = pilot_time  # 메모리 캐시도 갱신
    print(f"⏰ {vessel}({port}) 도선 {left}분 전 알림 발송")
    return f"reminded_{left}min"


# ── 푸시 알림 전송 ──────────────────────────

def send_push_notification(fcm_token: str, title: str, body: str, data: dict = None, channel_id: str = None):
    if not _firebase_initialized:
        print("Firebase 미초기화 - 알림 전송 건너뜀")
        return False
    try:
        # 도선예보 "등록"과 "변경"은 서로 다른 알림음을 쓴다.
        # Android 8+ 에서는 채널 생성 시점에 고정된 소리가 우선 적용되므로
        # (앱에서 pilot_registered_channel / schedule_changed_channel 을 미리 만들어둠)
        # channel_id 로 구분해서 보내고, 구버전 Android를 위해 sound 필드도 함께 지정한다.
        android_notification_kwargs = {"priority": "high"}
        if channel_id:
            android_notification_kwargs["channel_id"] = channel_id
            android_notification_kwargs["sound"] = channel_id.replace("_channel", "")
        else:
            android_notification_kwargs["sound"] = "default"

        message = messaging.Message(
            notification=messaging.Notification(title=title, body=body),
            data={k: str(v) for k, v in (data or {}).items()},
            token=fcm_token,
            android=messaging.AndroidConfig(
                priority="high",
                notification=messaging.AndroidNotification(**android_notification_kwargs),
            ),
        )
        response = messaging.send(message)
        print(f"✅ 푸시 발송 성공: {response}")
        return True
    except Exception as e:
        print(f"❌ 푸시 발송 실패: {e}")
        return False


@app.on_event("startup")
async def startup():
    try:
        init_db()
    except Exception as e:
        print(f"DB 초기화 실패: {e}")
    try:
        load_ais_memory()
    except Exception as e:
        print(f"마지막 위치 기록 불러오기 실패: {e}")
    try:
        load_user_settings()
    except Exception as e:
        print(f"알림 설정 불러오기 실패: {e}")
    init_firebase()
    # AIS 백그라운드 리스너: 서버가 켜져 있는 동안 계속 한반도 연안 AIS 신호를
    # 수신해서 캐시에 쌓아둔다. 검색 시점에는 이 캐시를 즉시 조회하므로
    # 매 요청마다 새로 연결해서 짧게 기다리는 것보다 훨씬 빠르고 적중률이 높다.
    asyncio.create_task(start_ais_listener())
    # Open Waters: 한국 항구 근처 위치(AISHub 수신기)를 받는다. AISstream 과 같은 캐시에 합쳐진다.
    asyncio.create_task(start_openwaters_listener())


@app.on_event("shutdown")
def shutdown():
    """재배포·종료 때 메모리에만 있던 기록을 잃지 않도록 저장."""
    try:
        flush_persistent(force=True)
    except Exception as e:
        print(f"종료 시 저장 실패: {e}")


# ── 타겟 모니터링 (외부 스케줄러가 10분마다 호출) ──────────

async def _monitor_in_background():
    global _last_monitor
    started = time.time()
    try:
        async with _monitor_lock:
            result = await _run_monitor()
        _last_monitor = {"finished_at": int(time.time()), "seconds": round(time.time() - started, 1), **result}
    except Exception as e:
        _last_monitor = {"finished_at": int(time.time()), "error": str(e)}
        print(f"❌ 백그라운드 점검 실패: {e}")


@app.api_route("/monitor", methods=["GET", "HEAD", "POST"])
async def monitor_targets(wait: bool = False):
    """UptimeRobot 등이 주기적으로 호출. 점검은 오래 걸릴 수 있어(사이트 스크래핑) 기본은 뒤에서 돌리고
    바로 200을 돌려준다 — 그래야 모니터링 서비스가 타임아웃을 '서버 다운'으로 오인하지 않는다.
    ?wait=1 이면 점검이 끝날 때까지 기다렸다가 결과를 돌려준다 (수동 확인용)."""
    global _monitor_task
    if wait:
        if _monitor_lock.locked():
            return {"checked": 0, "results": [], "skipped": "이전 점검이 아직 실행 중"}
        async with _monitor_lock:
            return await _run_monitor()
    if _monitor_task is not None and not _monitor_task.done():
        return {"status": "running", "last": _last_monitor}
    _monitor_task = asyncio.create_task(_monitor_in_background())
    return {"status": "started", "last": _last_monitor}


async def update_tracked_vessels(targets: list[dict], by_port: dict):
    """타겟 선박 중 한국 해역 밖(또는 위치 미상)인 배의 MMSI 를 찾아 Open Waters 에서 따로 추적한다."""
    loop = asyncio.get_event_loop()
    seen, cands = set(), []
    now = datetime.now(KST)
    for t in targets:
        key = (t["port"], clean_ship_name(t["vessel"]).upper())
        if key in seen:
            continue
        seen.add(key)
        pob = find_pob_in(by_port.get(t["port"]) or [], t["vessel"]) or {}
        name = str(pob.get("ship_name") or clean_ship_name(t["vessel"]) or t["vessel"])
        try:
            record_target_position(t["vessel"], t["port"], pob)  # 지금 잡혀 있으면 마지막 위치로 기억
        except Exception as e:
            print(f"타겟 위치 기록 실패({t['vessel']}): {e}")
        known = str((load_last_ais(t["vessel"]) or {}).get("mmsi") or "")
        mmsi, pos = await loop.run_in_executor(None, resolve_mmsi, name, str(pob.get("callsign") or ""), t["port"], known)
        if not mmsi:
            continue
        if pos and in_korea_bbox(pos.get("lat"), pos.get("lon")) and time.time() - (pos.get("updated_at") or 0) < 6 * 3600:
            continue  # 이미 한국 해역 구독으로 잡히는 배
        when = parse_pilot_time(_clean(pob.get("pilot_time")), now)
        cands.append((when.timestamp() if when else float("inf"), mmsi))
    cands.sort()
    await set_tracked_vessels([m for _, m in cands])


async def _run_monitor():
    results = []
    try:
        try:
            await asyncio.get_event_loop().run_in_executor(None, cleanup_inactive_users)
        except Exception as e:
            print(f"무연락 사용자 정리 실패(점검은 계속): {e}")
        try:
            await asyncio.get_event_loop().run_in_executor(None, flush_persistent)
        except Exception as e:
            print(f"일괄 저장 실패(다음에 재시도): {e}")
        all_targets = await asyncio.get_event_loop().run_in_executor(None, _load_targets)
        targets = [t for t in all_targets if t.get("fcm_token")]  # 알림을 보낼 수 있는 타겟만
        print(f"🔍 타겟 {len(targets)}개 확인 중...")
        if not targets:
            return {"checked": 0, "results": []}

        # 항구별 예보는 한 번씩만 긁는다 (같은 항구에 타겟이 여러 척이어도 1회).
        # 도선사회 사이트 요청 수가 타겟 수와 무관하게 최대 항구 수(5)로 고정된다.
        loop = asyncio.get_event_loop()
        ports = sorted({t["port"] for t in targets})
        schedules = await asyncio.gather(
            *[loop.run_in_executor(None, cached_all_pob, p) for p in ports],
            return_exceptions=True,
        )
        by_port = {}
        for p, sch in zip(ports, schedules):
            if isinstance(sch, Exception) or not sch:
                by_port[p] = None  # 사이트 장애/빈 응답: 이번 회차는 판단 보류
                print(f"⚠️ {p} 예보 조회 실패/빈 목록: {sch if isinstance(sch, Exception) else 'empty'}")
            else:
                by_port[p] = sch

        # 한국 해역 밖에 있는 타겟 선박은 MMSI 로 따로 추적 (도선 시간이 가까운 배부터 최대 10척)
        try:
            await update_tracked_vessels(targets, by_port)
        except Exception as e:
            print(f"타겟 선박 추적 갱신 실패(점검은 계속): {e}")

        def find_pob(port: str, vessel: str):
            # 예전에 "선명+부가표기"(예: 'XXX(2J)')로 등록된 타겟도 찾도록 순수 선명으로 비교
            v = clean_ship_name(vessel).upper()
            for item in by_port.get(port) or []:
                if v and v in str(item.get("ship_name", "")).upper():
                    return item
            return None

        for target in targets:
            try:
                user_id = target['user_id']
                port = target['port']
                vessel = target['vessel']
                last_key = target.get('last_key') or ''
                fcm_token = target['fcm_token']
                mkey = (user_id, port, vessel)

                if by_port.get(port) is None:
                    results.append({"vessel": vessel, "status": "port_unavailable"})
                    continue

                pob = find_pob(port, vessel)

                if not pob:
                    # 연속 3회(≈30분) 이상 예보에서 안 보이면 예보가 내려간 것으로 보고 상태를 초기화한다.
                    # (다음에 다시 올라오면 "변경"이 아니라 "등록" 알림이 가도록). 횟수는 메모리에만 센다.
                    missing = _missing.get(mkey, 0) + 1
                    _missing[mkey] = missing
                    if missing >= MISSING_RESET_THRESHOLD and last_key:
                        with get_conn() as conn:
                            with conn.cursor() as cur:
                                cur.execute(
                                    "UPDATE targets SET last_key = '', missing_count = 0 WHERE user_id = %s AND port = %s AND vessel = %s",
                                    (user_id, port, vessel)
                                )
                            conn.commit()
                        target['last_key'] = ''
                        _missing.pop(mkey, None)
                        print(f"🧹 {vessel}({port}) 예보 {missing}회 연속 미검출 → 상태 초기화")
                    results.append({"vessel": vessel, "status": "no_data", "missing_count": missing})
                    continue

                _missing.pop(mkey, None)
                current_key = json.dumps(pob, ensure_ascii=False, sort_keys=True)

                muted = _muted_fields.get(user_id, frozenset())
                if current_key != last_key and last_key and not describe_changes(last_key, pob, muted):
                    # 알림 대상 항목(작업일시·상태·From→To·선석 등)은 그대로이고 표기만 바뀐 경우
                    # (예: 서버 업데이트로 선명 정리·특이사항 추가), 또는 사용자가 알림에서 뺀 항목
                    # (예: 도선사·예선)만 바뀐 경우 → 알림 없이 기록만 갱신
                    with get_conn() as conn:
                        with conn.cursor() as cur:
                            cur.execute(
                                "UPDATE targets SET last_key = %s WHERE user_id = %s AND port = %s AND vessel = %s",
                                (current_key, user_id, port, vessel)
                            )
                        conn.commit()
                    target['last_key'] = current_key
                    entry = {"vessel": vessel, "status": "no_change", "silent_update": True}
                elif current_key != last_key:
                    if last_key == '':
                        title = f"🚢 {clean_ship_name(vessel) or vessel} 도선예보 등록"
                        summary = summarize_pob(pob)
                        body = f"{port}항 · {summary}" if summary else f"{port} 항구 도선예보가 등록됐습니다"
                        channel_id = "pilot_registered_channel"
                    else:
                        title = f"🔔 {clean_ship_name(vessel) or vessel} 도선예보 변경"
                        # 무엇이 바뀌었는지(예: 작업일시 14:00 → 16:30)를 본문에 보여준다
                        body = describe_changes(last_key, pob, muted) or f"{port} 항구 도선예보 내용이 변경됐습니다"
                        # 대리점이 바뀐 게 아니면 맨 아래에 현재 대리점을 붙인다 (어느 배인지 알아보기 쉽게)
                        if agent_text(pob) and "대리점 " not in body:
                            body += "\n" + agent_text(pob)
                        channel_id = "schedule_changed_channel"

                    send_push_notification(fcm_token, title, body, {
                        "port": port,
                        "vessel": vessel,
                    }, channel_id=channel_id)

                    with get_conn() as conn:
                        with conn.cursor() as cur:
                            cur.execute(
                                "UPDATE targets SET last_key = %s, missing_count = 0 WHERE user_id = %s AND port = %s AND vessel = %s",
                                (current_key, user_id, port, vessel)
                            )
                        conn.commit()
                    target['last_key'] = current_key

                    print(f"✅ {vessel}({port}) 변경 감지 → 푸시 발송")
                    entry = {"vessel": vessel, "status": "pushed"}
                else:
                    entry = {"vessel": vessel, "status": "no_change"}

                # 도선 임박 알림 (변경 알림과 별개로 판단)
                try:
                    reminder = maybe_send_reminder(target, pob, fcm_token)
                    if reminder:
                        entry["reminder"] = reminder
                except Exception as e:
                    print(f"임박 알림 판단 실패({vessel}): {e}")
                results.append(entry)

            except Exception as e:
                print(f"❌ {target['vessel']} 체크 실패: {e}")
                results.append({"vessel": target['vessel'], "status": "error", "error": str(e)})

    except Exception as e:
        print(f"❌ 모니터링 오류: {e}")
        invalidate_targets_cache()  # DB 연결 문제 등이면 다음 회차에 다시 읽도록
        raise HTTPException(status_code=500, detail=str(e))

    return {"checked": len(results), "results": results}


@app.api_route("/", methods=["GET", "HEAD"])
def root():
    # UptimeRobot 등 무료 플랜 모니터링 서비스는 HEAD 요청으로 상태를 체크하는데,
    # HEAD를 명시적으로 허용하지 않으면 405가 나서 "다운"으로 오탐지된다.
    return {"status": "ok", "message": "Spark Mobile API"}


@app.get("/health/{user_id}")
async def health(user_id: str):
    """폰이 15분마다 부르는 연동 상태 확인.
    DB를 매번 깨우지 않도록 메모리의 타겟 목록(점검용 캐시)만 본다. 캐시가 비어 있을 때만 DB를 한 번 읽는다.
    - db_ok: DB에서 타겟 목록을 읽을 수 있는지
    - targets: 알림 토큰과 함께 등록돼 있어서 실제로 알림이 갈 수 있는 이 사용자의 타겟 수
    - monitor_age_sec: 알림 점검(/monitor)이 마지막으로 끝난 뒤 지난 시간 (서버 재시작 직후면 null)"""
    now = time.time()
    await asyncio.get_event_loop().run_in_executor(None, touch_user, user_id)
    db_ok, db_error, mine = True, None, []
    try:
        rows = await asyncio.get_event_loop().run_in_executor(None, _load_targets)
        mine = [{"port": r["port"], "vessel": r["vessel"]} for r in rows
                if r.get("user_id") == user_id and r.get("fcm_token")]
    except Exception as e:
        db_ok, db_error = False, str(e)[:120]
        invalidate_targets_cache()
    finished = _last_monitor.get("finished_at")
    return {
        "ok": True,
        "server_time": int(now),
        "uptime_sec": int(now - _server_started_at),
        "db_ok": db_ok,
        "db_error": db_error,
        "targets": len(mine),
        "target_list": mine,
        "monitor_age_sec": int(now - finished) if finished else None,
        "monitor_error": _last_monitor.get("error"),
    }


@app.get("/ais/status")
def get_ais_status():
    """AIS 수신 상태 (연결 여부, 수신량, 항구 근처에서 잡히는 선박 수) — 진단용"""
    return ais_status()


@app.get("/ports")
def get_ports():
    return {"ports": SUPPORTED_PORTS}


@app.get("/schedule/{port}")
async def get_schedule(port: str):
    """지정 항구의 도선예보 전체 목록 (타겟 등록 없이 바로 조회)"""
    port_key = None
    for p in SUPPORTED_PORTS:
        if p.upper() == port.upper():
            port_key = p
            break

    if not port_key:
        raise HTTPException(status_code=400, detail=f"지원하지 않는 항구: {port}")

    loop = asyncio.get_event_loop()
    vessels = await loop.run_in_executor(None, cached_all_pob, port_key)

    out = {"port": port_key, "count": len(vessels), "vessels": vessels}
    if port_key == "여수":
        out["date_info"] = dict(yeosu_date_info)  # 날짜를 어떻게 정했는지 (점검용)
    return out


@app.get("/search/{port}/{vessel}")
async def search_vessel(port: str, vessel: str):
    port = port.upper()
    vessel = vessel.upper()

    if port not in [p.upper() for p in SUPPORTED_PORTS]:
        raise HTTPException(status_code=400, detail=f"지원하지 않는 항구: {port}")

    loop = asyncio.get_event_loop()
    # 도선예보를 먼저 받아서, 거기 있는 콜사인으로 AIS를 찾는다 (AIS 조회는 메모리 캐시라 즉시 끝남)
    port_key = next((p for p in SUPPORTED_PORTS if p.upper() == port), port)
    vessels = await loop.run_in_executor(None, cached_all_pob, port_key)
    pob = find_pob_in(vessels, vessel)
    ais, last_ais = await loop.run_in_executor(None, lookup_ais, vessel, port_key, pob)

    return {
        "port": port,
        "vessel": vessel,
        "pob": pob,
        "ais": ais,            # 최근 30분 이내 실시간 위치 (없으면 null)
        "last_ais": last_ais,  # 실시간이 없을 때: 마지막으로 잡혔던 위치 (stale=true, updated_at 포함)
    }


# ── FCM 토큰 등록 ──────────────────────────

class FcmTokenRequest(BaseModel):
    user_id: str
    token: str


@app.post("/fcm-token")
def register_fcm_token(req: FcmTokenRequest):
    touch_user(req.user_id)
    try:
        with get_conn() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    INSERT INTO fcm_tokens (user_id, token, updated_at)
                    VALUES (%s, %s, NOW())
                    ON CONFLICT (user_id)
                    DO UPDATE SET token = EXCLUDED.token, updated_at = NOW()
                """, (req.user_id, req.token))
                cur.execute("""
                    UPDATE targets SET fcm_token = %s WHERE user_id = %s
                """, (req.token, req.user_id))
            conn.commit()
        invalidate_targets_cache()
        return {"success": True, "message": "FCM 토큰 등록 완료"}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


# ── 알림 설정 ──────────────────────────────

class SettingsRequest(BaseModel):
    user_id: str
    muted_fields: list[str] = []   # 변경 알림에서 뺄 항목 (예: ["pilot", "tug"])


def _settings_view(user_id: str) -> dict:
    return {
        "muted_fields": sorted(_muted_fields.get(user_id, frozenset())),
        # 앱이 화면을 그릴 때 쓰는 전체 항목 (작업일시는 끌 수 없으므로 빠져 있다)
        "fields": [{"key": f, "label": label} for f, label in _CHANGE_LABELS if f in MUTABLE_FIELDS],
    }


@app.get("/settings/{user_id}")
def get_settings(user_id: str):
    touch_user(user_id)
    return _settings_view(user_id)


@app.post("/settings")
def save_settings(req: SettingsRequest):
    """변경 알림에서 뺄 항목을 저장한다. 알 수 없는 항목과 작업일시는 무시한다."""
    touch_user(req.user_id)
    fields = frozenset(f for f in req.muted_fields if f in MUTABLE_FIELDS)
    if fields == _muted_fields.get(req.user_id, frozenset()):
        return {"success": True, **_settings_view(req.user_id)}  # 그대로면 DB 를 깨우지 않는다
    try:
        with get_conn() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    INSERT INTO user_settings (user_id, muted_fields, updated_at)
                    VALUES (%s, %s, NOW())
                    ON CONFLICT (user_id)
                    DO UPDATE SET muted_fields = EXCLUDED.muted_fields, updated_at = NOW()
                """, (req.user_id, ",".join(sorted(fields))))
            conn.commit()
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))
    if fields:
        _muted_fields[req.user_id] = fields
    else:
        _muted_fields.pop(req.user_id, None)
    return {"success": True, **_settings_view(req.user_id)}


# ── 테스트용 푸시 발송 ──────────────────────

class PushTestRequest(BaseModel):
    user_id: str
    title: str = "🚢 테스트 알림"
    body: str = "Spark 푸시 알림 테스트입니다"
    channel_id: str | None = None  # pilot_registered_channel / schedule_changed_channel / pilot_imminent_channel
    delay_sec: int = 0             # 앱을 닫고 소리를 들어볼 수 있게 잠시 뒤에 보낸다 (최대 30초)


_TEST_CHANNELS = {"pilot_registered_channel", "schedule_changed_channel", "pilot_imminent_channel"}


async def _send_test_later(token: str, req: PushTestRequest, delay: int):
    await asyncio.sleep(delay)
    await asyncio.get_event_loop().run_in_executor(
        None, lambda: send_push_notification(token, req.title, req.body, {"test": "1"},
                                             channel_id=req.channel_id if req.channel_id in _TEST_CHANNELS else None))


@app.post("/push-test")
async def push_test(req: PushTestRequest):
    """알림 테스트. 앱이 열려 있으면 안드로이드가 알림창에 띄우지 않으므로,
    앱의 테스트 버튼은 delay_sec 을 줘서 사용자가 홈 화면으로 나간 뒤 도착하게 한다."""
    try:
        def find_token():
            with get_conn() as conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT token FROM fcm_tokens WHERE user_id = %s", (req.user_id,))
                    return cur.fetchone()
        row = await asyncio.get_event_loop().run_in_executor(None, find_token)
        if not row:
            raise HTTPException(status_code=404, detail="이 기기의 알림 토큰이 서버에 없어요. 앱을 다시 열어주세요")
        delay = max(0, min(int(req.delay_sec or 0), 30))
        if delay:
            asyncio.create_task(_send_test_later(row[0], req, delay))
            return {"success": True, "scheduled_in_sec": delay}
        channel = req.channel_id if req.channel_id in _TEST_CHANNELS else None
        success = await asyncio.get_event_loop().run_in_executor(
            None, lambda: send_push_notification(row[0], req.title, req.body, {"test": "1"}, channel_id=channel))
        return {"success": success, "token_preview": row[0][:20] + "..."}
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


# ── 타겟 CRUD ──────────────────────────────

class TargetRequest(BaseModel):
    user_id: str
    port: str
    vessel: str
    fcm_token: str = ""


@app.post("/targets")
def add_target(req: TargetRequest):
    touch_user(req.user_id)
    try:
        with get_conn() as conn:
            with conn.cursor() as cur:
                # xmax = 0 이면 새 행(INSERT), 아니면 기존 행 갱신(UPDATE) — 앱이
                # "등록됨"과 "이미 등록된 선박"을 구분해서 안내할 수 있게 created 플래그를 준다.
                # 기존 토큰이 비어 있지 않은데 빈 토큰이 오면 덮어쓰지 않는다.
                cur.execute("""
                    INSERT INTO targets (user_id, port, vessel, fcm_token)
                    VALUES (%s, %s, %s, %s)
                    ON CONFLICT (user_id, port, vessel)
                    DO UPDATE SET fcm_token = COALESCE(NULLIF(EXCLUDED.fcm_token, ''), targets.fcm_token)
                    RETURNING (xmax = 0) AS created
                """, (req.user_id, req.port.upper(), req.vessel.upper(), req.fcm_token))
                created = bool(cur.fetchone()[0])
            conn.commit()
        invalidate_targets_cache()
        return {"success": True, "created": created}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.delete("/targets")
def remove_target(req: TargetRequest):
    touch_user(req.user_id)
    try:
        with get_conn() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "DELETE FROM targets WHERE user_id=%s AND port=%s AND vessel=%s",
                    (req.user_id, req.port.upper(), req.vessel.upper())
                )
                deleted = cur.rowcount > 0
            conn.commit()
        invalidate_targets_cache()
        return {"success": deleted}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/targets/{user_id}")
def get_targets(user_id: str):
    """이 사용자의 타겟 목록 (메모리 캐시에서 응답 — DB 를 깨우지 않음)"""
    touch_user(user_id)
    try:
        rows = [dict(r) for r in _load_targets() if r.get("user_id") == user_id]
        return {"targets": rows}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/targets/{user_id}/details")
async def get_target_details(user_id: str):
    """타겟 목록 + 각 선박의 도선예보/AIS 위치를 한 번에 돌려준다.
    (타겟 탭 카드와 '전체 지도' 화면용 — 선박마다 /search를 따로 부르지 않아도 된다)"""
    touch_user(user_id)
    loop = asyncio.get_event_loop()
    try:
        # 메모리 캐시에서 응답 (DB 를 깨우지 않음)
        all_rows = await loop.run_in_executor(None, _load_targets)
        rows = [dict(r) for r in all_rows if r.get("user_id") == user_id]
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

    # 항구별 예보는 공유 캐시 (여러 사람이 동시에 불러도 사이트는 5분에 한 번)
    ports = sorted({r["port"] for r in rows if r["port"] in SUPPORTED_PORTS})
    schedules = await asyncio.gather(*[loop.run_in_executor(None, cached_all_pob, p) for p in ports])
    by_port = dict(zip(ports, schedules))

    def find_pob(port: str, vessel: str):
        return find_pob_in(by_port.get(port, []), vessel)

    pobs = [find_pob(r["port"], r["vessel"]) for r in rows]
    ais_pairs = await asyncio.gather(*[
        loop.run_in_executor(None, lookup_ais, r["vessel"], r["port"], pob) for r, pob in zip(rows, pobs)
    ])

    targets = []
    for r, pob, (ais, last_ais) in zip(rows, pobs, ais_pairs):
        targets.append({
            "port": r["port"],
            "vessel": r["vessel"],
            "watching": bool(r.get("last_key")),
            "pob": pob,
            "ais": ais,
            "last_ais": last_ais,
        })
    return {"targets": targets}
