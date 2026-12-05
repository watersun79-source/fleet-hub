#!/usr/bin/env python3
"""render_deploy.py — Render Free 웹서비스(pickle-fleet-view)를 API 로 만든다.

  RENDER_API_KEY=rnd_... python3 deploy/render_deploy.py --hub https://pickle-fleet-hub.<sub>.workers.dev
  RENDER_API_KEY=... python3 deploy/render_deploy.py --status      # 현재 상태

공개 저장소 URL 배포라 Git 연동(OAuth)이 필요 없다. plan=free, 카드 없음.
Render 무료 웹서비스는 15분 무트래픽이면 자므로, 워커 cron 이 5분마다 깨운다.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import urllib.error
import urllib.request

API = "https://api.render.com/v1"
REPO = "https://github.com/watersun79-source/fleet-hub"
NAME = "pickle-fleet-view"
OUT = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "deployed-render.json")


def call(method, path, key, body=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(API + path, data=data, method=method)
    req.add_header("authorization", "Bearer " + key)
    req.add_header("accept", "application/json")
    if data:
        req.add_header("content-type", "application/json")
    try:
        with urllib.request.urlopen(req, timeout=90) as r:
            raw = r.read().decode()
            return r.status, (json.loads(raw) if raw.strip() else {})
    except urllib.error.HTTPError as e:
        raw = e.read().decode(errors="replace")
        try:
            return e.code, json.loads(raw)
        except Exception:
            return e.code, {"raw": raw[:800]}


def find_service(key):
    st, res = call("GET", "/services?limit=50", key)
    if st != 200:
        return None, res
    for item in res if isinstance(res, list) else []:
        svc = item.get("service", item)
        if svc.get("name") == NAME:
            return svc, res
    return None, res


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--hub", default=os.environ.get("HUB_URL", ""))
    ap.add_argument("--status", action="store_true")
    args = ap.parse_args()
    key = os.environ.get("RENDER_API_KEY", "")
    if not key:
        print("RENDER_API_KEY 없음", file=sys.stderr)
        return 2

    svc, raw = find_service(key)
    if args.status or svc:
        if svc:
            print(json.dumps({
                "id": svc.get("id"), "name": svc.get("name"), "suspended": svc.get("suspended"),
                "url": (svc.get("serviceDetails") or {}).get("url"),
                "plan": (svc.get("serviceDetails") or {}).get("plan"),
                "region": (svc.get("serviceDetails") or {}).get("region"),
            }, ensure_ascii=False, indent=2))
        else:
            print("서비스 없음", json.dumps(raw, ensure_ascii=False)[:400])
        return 0

    if not args.hub:
        print("--hub (워커 주소) 필요", file=sys.stderr)
        return 2

    st, owners = call("GET", "/owners?limit=20", key)
    if st != 200 or not owners:
        print("owner 조회 실패", st, json.dumps(owners, ensure_ascii=False)[:400], file=sys.stderr)
        return 1
    owner_id = (owners[0].get("owner") or owners[0]).get("id")
    print("owner:", owner_id)

    body = {
        "type": "web_service",
        "name": NAME,
        "ownerId": owner_id,
        "repo": REPO,
        "branch": "main",
        "rootDir": "render",
        "autoDeploy": "no",
        "envVars": [{"key": "HUB_URL", "value": args.hub.rstrip("/")}],
        "serviceDetails": {
            "env": "node",
            "plan": "free",
            "region": "singapore",
            "healthCheckPath": "/health",
            "envSpecificDetails": {
                "buildCommand": "npm install --omit=dev",
                "startCommand": "node server.js",
            },
        },
    }
    st, res = call("POST", "/services", key, body)
    if st not in (200, 201):
        print("생성 실패", st, json.dumps(res, ensure_ascii=False)[:1200], file=sys.stderr)
        return 1
    svc = res.get("service", res)
    url = (svc.get("serviceDetails") or {}).get("url", "")
    print("생성:", svc.get("id"), url)
    with open(OUT, "w") as f:
        json.dump({"id": svc.get("id"), "url": url, "hub": args.hub}, f, ensure_ascii=False, indent=2)
    print("기록:", OUT)
    return 0


if __name__ == "__main__":
    sys.exit(main())
