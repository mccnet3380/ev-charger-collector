"""EV charger collector.

Runs every 5 minutes (Render cron):
  1. Once a day (or when the DB is empty): full charger info sync (getChargerInfo).
  2. Every run: status changes of the last 10 minutes (getChargerStatus) -> apply_status.
  3. Every run: record_sample() -> per-station weekday/weekend 30-min availability counters.

Env:
  DATA_GO_KR_KEY        data.go.kr "일반 인증키" (Decoding key)
  SUPABASE_URL          https://<ref>.supabase.co
  SUPABASE_SERVICE_KEY  service_role key (server only, never in the app)
"""
import gzip
import json
import os
import sys
import time
from datetime import datetime, timedelta, timezone

import requests

API = "https://apis.data.go.kr/B552584/EvCharger"
KEY = os.environ["DATA_GO_KR_KEY"]
SB_URL = os.environ["SUPABASE_URL"].rstrip("/")
SB_KEY = os.environ["SUPABASE_SERVICE_KEY"]
ROWS = 9999
INFO_EVERY = timedelta(hours=24)
CHUNK = 2000

SB_HEADERS = {"apikey": SB_KEY, "Content-Type": "application/json"}
if SB_KEY.startswith("eyJ"):  # 예전 형식(JWT) service_role 키만 Bearer로도 보낸다. 새 sb_secret_ 키는 apikey 헤더만.
    SB_HEADERS["Authorization"] = f"Bearer {SB_KEY}"

INFO_FIELDS = ["statId", "statNm", "addr", "location", "lat", "lng", "useTime", "busiId", "busiNm",
               "busiCall", "zcode", "zscode", "kind", "kindDetail", "parkingFree", "note", "floorNum",
               "floorType", "chgerId", "chgerType", "output", "method", "stat", "statUpdDt", "nowTsdt",
               "lastTsdt", "lastTedt"]
STATUS_FIELDS = ["statId", "chgerId", "stat", "statUpdDt", "nowTsdt", "lastTsdt", "lastTedt"]


def log(*a):
    print(datetime.now(timezone(timedelta(hours=9))).strftime("%H:%M:%S"), *a, flush=True)


def clean(v):
    return v.strip() if isinstance(v, str) else ("" if v is None else str(v))


def api_pages(op, extra):
    """Yield item lists page by page. Counts calls."""
    page, calls = 1, 0
    while True:
        params = {"serviceKey": KEY, "pageNo": page, "numOfRows": ROWS, "dataType": "JSON", **extra}
        r = None
        for attempt in range(3):
            try:
                r = requests.get(f"{API}/{op}", params=params, timeout=120)
                calls += 1
                r.raise_for_status()
                data = r.json()
                break
            except Exception as e:  # noqa: BLE001
                log(f"{op} page {page} attempt {attempt + 1} failed: {e!r} body={(r.text[:200] if r is not None else '')}")
                if attempt == 2:
                    raise
                time.sleep(5)
        code = clean(data.get("resultCode"))
        if code not in ("00", ""):
            raise RuntimeError(f"{op} resultCode={code} msg={data.get('resultMsg')}")
        items = (data.get("items") or {}).get("item") or []
        if isinstance(items, dict):
            items = [items]
        total = int(clean(data.get("totalCount")) or 0)
        yield items, calls
        if page * ROWS >= total or not items:
            return
        page += 1


def rpc(name, payload):
    r = requests.post(f"{SB_URL}/rest/v1/rpc/{name}", headers=SB_HEADERS, json=payload, timeout=300)
    if r.status_code >= 300:
        raise RuntimeError(f"rpc {name} {r.status_code}: {r.text[:300]}")
    return r.json()


def sb_get(path):
    r = requests.get(f"{SB_URL}/rest/v1/{path}", headers=SB_HEADERS, timeout=60)
    r.raise_for_status()
    return r.json()


def sb_insert(table, row):
    h = dict(SB_HEADERS, Prefer="return=representation")
    r = requests.post(f"{SB_URL}/rest/v1/{table}", headers=h, json=row, timeout=60)
    r.raise_for_status()
    return r.json()[0]


def sb_patch(table, rid, row):
    r = requests.patch(f"{SB_URL}/rest/v1/{table}?id=eq.{rid}", headers=SB_HEADERS, json=row, timeout=60)
    r.raise_for_status()


def run_logged(kind, fn):
    run = sb_insert("collector_runs", {"kind": kind})
    try:
        calls, rows = fn()
        sb_patch("collector_runs", run["id"], {"finished_at": datetime.now(timezone.utc).isoformat(),
                                                "api_calls": calls, "rows_in": rows})
        log(kind, "ok calls", calls, "rows", rows)
    except Exception as e:  # noqa: BLE001
        sb_patch("collector_runs", run["id"], {"finished_at": datetime.now(timezone.utc).isoformat(),
                                                "error": repr(e)[:1000]})
        log(kind, "FAILED", repr(e))
        raise


def info_due():
    last = sb_get("collector_runs?kind=eq.info&error=is.null&finished_at=not.is.null"
                  "&select=finished_at&order=finished_at.desc&limit=1")
    if not last:
        return True
    t = datetime.fromisoformat(last[0]["finished_at"].replace("Z", "+00:00"))
    return datetime.now(timezone.utc) - t > INFO_EVERY


def sync_info():
    started = datetime.now(timezone.utc)
    calls = rows = 0
    buf = []
    for items, calls in api_pages("getChargerInfo", {}):
        for it in items:
            if clean(it.get("limitYn")) == "Y" or clean(it.get("delYn")) == "Y":
                continue  # 외부인 이용 불가 / 삭제된 충전기는 저장하지 않음
            buf.append({k: clean(it.get(k)) for k in INFO_FIELDS})
            if len(buf) >= CHUNK:
                rows += rpc("upsert_info", {"p": buf})
                buf = []
    if buf:
        rows += rpc("upsert_info", {"p": buf})
    # 이번 동기화에 안 나온 충전기(철거·제한 전환)는 지운다. 여유 1시간.
    pruned = rpc("prune_stale", {"before_ts": (started - timedelta(hours=1)).isoformat()})
    log("pruned", pruned)
    return calls, rows


def sync_status():
    calls = rows = 0
    for items, calls in api_pages("getChargerStatus", {"period": 10}):
        batch = [{k: clean(it.get(k)) for k in STATUS_FIELDS} for it in items]
        for i in range(0, len(batch), CHUNK):
            rows += rpc("apply_status", {"p": batch[i:i + CHUNK]})
    return calls, rows


def sample():
    n = rpc("record_sample", {})
    return 0, n


def upload(path, obj, max_age):
    """공개 버킷 ev/에 gzip JSON을 덮어쓴다. 앱은 이 파일만 내려받는다."""
    body = gzip.compress(json.dumps(obj, ensure_ascii=False, separators=(",", ":")).encode("utf-8"), 9)
    h = {"apikey": SB_KEY, "Content-Type": "application/gzip", "x-upsert": "true",
         "cache-control": f"max-age={max_age}"}
    if SB_KEY.startswith("eyJ"):
        h["Authorization"] = f"Bearer {SB_KEY}"
    r = requests.post(f"{SB_URL}/storage/v1/object/ev/{path}", headers=h, data=body, timeout=120)
    if r.status_code >= 300:
        raise RuntimeError(f"upload {path} {r.status_code}: {r.text[:300]}")
    return len(body)


def stations_missing():
    r = requests.head(f"{SB_URL}/storage/v1/object/public/ev/stations.json.gz", timeout=30)
    return r.status_code != 200


def export_stations():
    data = rpc("export_stations", {})
    size = upload("stations.json.gz", data, 3600)
    log("stations.json.gz", len(data["s"]), "stations", size, "bytes")
    return 0, len(data["s"])


def export_status():
    data = rpc("export_status", {})
    n = 0
    for z, obj in data["z"].items():
        upload(f"status/{z}.json.gz", {"t": data["t"], "s": obj}, 60)
        n += len(obj)
    upload("meta.json.gz", {"t": data["t"], "zones": sorted(data["z"].keys())}, 60)
    return 0, n


def main():
    info_ran = False
    if info_due():
        run_logged("info", sync_info)
        info_ran = True
    run_logged("status", sync_status)
    run_logged("sample", sample)
    if info_ran or stations_missing():
        run_logged("export_stations", export_stations)
    run_logged("export_status", export_status)


if __name__ == "__main__":
    try:
        main()
    except Exception:  # noqa: BLE001
        sys.exit(1)
