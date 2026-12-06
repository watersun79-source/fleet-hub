#!/usr/bin/env python3
"""fleet_push.py — 오라클 호기(1·2호기) 상태를 Cloudflare Worker(pickle-fleet-hub)로 밀어 넣는다.

설계 원칙
  · 표준 라이브러리만 쓴다(호기마다 pip 설치 없음).
  · 개인정보 0건: 화이트리스트 필드만 보낸다(호스트 별칭·CPU·메모리·디스크·동기화·테스트 결과).
  · 실패해도 조용히 0으로 끝난다(크론 로그만 남김). 허브가 죽어도 호기 작업에는 영향 없음.
  · 방향은 호기 → 허브 단방향(outbound)이다. 호기에 인바운드 포트·방화벽 구멍을 열지 않는다.

사용
  fleet_push.py --id h1 --role oracle-1            # 평소(크론)
  fleet_push.py --id h2 --role oracle-2 --dry-run  # 보낼 내용만 확인
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request

BASE = "/home/ubuntu/pickle-memory"
TOKEN_FILE = "/home/ubuntu/.fleet-hub-token"

ALLOWED = {
    "id", "role", "cpu_pct", "mem_used_mb", "mem_total_mb", "load1",
    "disk_pct", "uptime_s", "workers_ok", "tests_ok", "head", "sync_age_s",
    "a1_ready", "note",
    "4ai_round", "4ai_turn", "4ai_progress", "4ai_consensus", "4ai_reward", "4ai_agents",
}


def read_mem():
    used = total = None
    try:
        with open("/proc/meminfo") as f:
            info = {}
            for line in f:
                k, v = line.split(":", 1)
                info[k] = int(v.strip().split()[0])
        total = info.get("MemTotal")
        avail = info.get("MemAvailable", info.get("MemFree", 0))
        if total is not None:
            used = total - avail
    except Exception:
        pass
    return used, total


def read_cpu_pct(interval: float = 1.0):
    """/proc/stat 두 스냅샷(1초 간격)으로 CPU 사용률(%)을 구한다."""
    def snap():
        with open("/proc/stat") as f:
            vals = [int(x) for x in f.readline().split()[1:]]
        idle = vals[3] + (vals[4] if len(vals) > 4 else 0)  # idle + iowait
        return idle, sum(vals)

    try:
        i1, t1 = snap()
        time.sleep(interval)
        i2, t2 = snap()
        dt, di = t2 - t1, i2 - i1
        if dt <= 0:
            return None
        return round((1 - di / dt) * 100, 1)
    except Exception:
        return None


def read_uptime():
    try:
        with open("/proc/uptime") as f:
            return int(float(f.read().split()[0]))
    except Exception:
        return None


def read_fleet_status():
    p = os.path.join(BASE, "fleet-status.json")
    try:
        with open(p) as f:
            return json.load(f)
    except Exception:
        return {}


def read_4ai():
    """4-AI 허브 상태 요약 — 현재 턴·합의·보상(개인정보 없음)."""
    try:
        with open("/home/ubuntu/4ai-hub/state.json") as f:
            st = json.load(f)
    except Exception:
        return {}
    pl = st.get("pipeline") or {}
    rw = st.get("reward") or {}
    out = {}
    if st.get("round_id"):
        out["4ai_round"] = str(st["round_id"])[:60]
    if pl.get("current"):
        out["4ai_turn"] = str(pl["current"])[:20]
    if pl.get("progress"):
        out["4ai_progress"] = str(pl["progress"])[:10]
    if st.get("consensus_score") is not None:
        out["4ai_consensus"] = float(st["consensus_score"])
    if st.get("rl_4ai_reward") is not None:
        out["4ai_reward"] = float(st["rl_4ai_reward"])
    agents = (rw.get("live_agents") or []) + (rw.get("local_agents") or [])
    if agents:
        out["4ai_agents"] = ",".join(sorted(set(agents)))[:60]
    return out


def read_head() -> str:
    """저장소의 현재 HEAD(12자) — 실패하면 빈 문자열."""
    try:
        out = subprocess.run(
            ["git", "-C", os.path.expanduser("~/pickle-memory/repo"), "rev-parse", "--short=12", "HEAD"],
            capture_output=True, text=True, timeout=5)
        return out.stdout.strip()[:12] if out.returncode == 0 else ""
    except Exception:  # noqa: BLE001 - 상태 카드가 회차를 막지 않는다
        return ""


def build_payload(node_id: str, role: str) -> dict:
    used, total = read_mem()
    try:
        load1 = round(os.getloadavg()[0], 2)
    except Exception:
        load1 = None
    try:
        du = shutil.disk_usage("/")
        disk_pct = round(du.used / du.total * 100, 1)
    except Exception:
        disk_pct = None

    fs = read_fleet_status()
    # fleet-status.json 구조가 달라도 안전하게 '있으면 넣는다'
    tests = fs.get("tests") or {}
    workers = fs.get("workers") or {}
    sync = fs.get("sync") or {}

    p = {
        "id": node_id,
        "role": role,
        "cpu_pct": read_cpu_pct(),
        "load1": load1,
        "disk_pct": disk_pct,
        "uptime_s": read_uptime(),
        "host": socket.gethostname()[:40],
    }
    if used is not None:
        p["mem_used_mb"] = round(used / 1024)
    if total is not None:
        p["mem_total_mb"] = round(total / 1024)
    if isinstance(tests.get("ok"), bool):
        p["tests_ok"] = tests["ok"]
    if isinstance(workers.get("all_ok"), bool):
        p["workers_ok"] = workers["all_ok"]
    # HEAD 는 fleet-status.json(매시 sync 산출물)이 아니라 지금 저장소에서 직접 읽는다 —
    # 5분 fastpull 로 커밋이 먼저 움직이면 허브 /status 의 head 가 최대 1시간 낡는다(2026-12-06 실측).
    head = read_head() or sync.get("local_head") or ""
    if head:
        p["head"] = str(head)[:12]
    # 마지막 sync 시각(파일 mtime)으로 경과 초 계산
    try:
        st = os.stat(os.path.join(BASE, "fleet-status.json"))
        p["sync_age_s"] = int(time.time() - st.st_mtime)
    except Exception:
        pass
    if os.path.exists(os.path.expanduser("~/a1-created.flag")):
        p["a1_ready"] = True
    p.update(read_4ai())
    return {k: v for k, v in p.items() if k in ALLOWED and v is not None}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--id", required=True, help="h1 / h2 (영소문자·숫자·- _)")
    ap.add_argument("--role", default="oracle", help="표시용 역할 이름")
    ap.add_argument("--url", default=os.environ.get("HUB_URL", ""), help="허브 주소(예: https://x.workers.dev)")
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()

    payload = build_payload(args.id.lower(), args.role)
    if args.dry_run:
        print(json.dumps(payload, ensure_ascii=False, indent=2))
        return 0

    url = (args.url or "").rstrip("/")
    if not url:
        print("fleet_push: HUB_URL 없음 — 건너뜀", file=sys.stderr)
        return 0
    try:
        with open(TOKEN_FILE) as f:
            token = f.read().strip()
    except Exception:
        print("fleet_push: 토큰 파일 없음 — 건너뜀", file=sys.stderr)
        return 0

    req = urllib.request.Request(
        url + "/push",
        data=json.dumps(payload).encode(),
        headers={
            "content-type": "application/json",
            "authorization": "Bearer " + token,
            # Cloudflare Browser Integrity Check 는 UA 없는 요청을 403(1010)으로 막는다.
            "user-agent": "pickle-fleet-push/1.0 (+oracle-cron)",
        },
        method="POST",
    )
    started = time.time()
    try:
        with urllib.request.urlopen(req, timeout=15) as r:
            body = r.read(400).decode(errors="replace")
            print(f"fleet_push {args.id} {r.status} {int((time.time()-started)*1000)}ms {body}")
            return 0 if 200 <= r.status < 300 else 1
    except urllib.error.HTTPError as e:
        print(f"fleet_push {args.id} HTTP {e.code} {e.read(200).decode(errors='replace')}", file=sys.stderr)
        return 1
    except Exception as e:
        print(f"fleet_push {args.id} 실패: {e}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
