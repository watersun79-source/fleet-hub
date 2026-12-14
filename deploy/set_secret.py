#!/usr/bin/env python3
"""set_secret.py — Worker 시크릿 하나를 API 로 넣거나 지운다(토큰 값을 화면 · 로그 · 인자에 남기지 않는다).

  CF_API_TOKEN=... python3 deploy/set_secret.py --name FOURAI_TOKEN_MUSE --from-file /workspace/recovery/.muse-token
  CF_API_TOKEN=... python3 deploy/set_secret.py --name FOURAI_TOKEN_MUSE --delete        # 폐기
  CF_API_TOKEN=... python3 deploy/set_secret.py --list                                    # 이름만 확인
  python3 deploy/set_secret.py --new-token-file /workspace/recovery/.muse-token          # 64자 hex 새로 만들기

왜 필요한가: `cf_deploy.py` 는 `--code-only` 면 시크릿을 그대로 두고, 전체 배포는 4AI 토큰 파일을 함께 민다.
슬롯 하나만 넣거나 **교체 · 폐기**할 때는 이 스크립트를 쓴다(교체는 값만 바꾸면 옛 토큰이 바로 죽는다).

값은 파일(기본 600)에서 읽는다 — `--value` 로 넘길 수 있지만 셸 기록에 남으므로 권하지 않는다.
"""
from __future__ import annotations

import argparse
import json
import os
import secrets
import sys
import urllib.error
import urllib.request
from pathlib import Path

API = "https://api.cloudflare.com/client/v4"
NAME = "pickle-fleet-hub"
ACCOUNT = os.environ.get("CF_ACCOUNT_ID", "23ded43818894c2544f28cce5a0adbe3")


def call(method: str, path: str, token: str, body=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(API + path, data=data, method=method)
    req.add_header("authorization", "Bearer " + token)
    if data is not None:
        req.add_header("content-type", "application/json")
    try:
        with urllib.request.urlopen(req, timeout=60) as r:
            return r.status, json.loads(r.read().decode() or "{}")
    except urllib.error.HTTPError as e:
        txt = e.read().decode(errors="replace")
        try:
            return e.code, json.loads(txt)
        except Exception:
            return e.code, {"raw": txt[:400]}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--name", help="시크릿 이름(예: FOURAI_TOKEN_MUSE)")
    ap.add_argument("--from-file", type=Path, help="값이 든 파일(읽고 나서 지우지 않는다 — 부르는 쪽이 지운다)")
    ap.add_argument("--value", help="값 직접(권하지 않음 — 셸 기록에 남는다)")
    ap.add_argument("--delete", action="store_true", help="그 시크릿을 지운다(폐기)")
    ap.add_argument("--list", action="store_true", help="시크릿 이름만 본다")
    ap.add_argument("--new-token-file", type=Path, help="64자 hex 토큰을 새로 만들어 이 파일(600)에 쓴다")
    ap.add_argument("--account", default=ACCOUNT)
    args = ap.parse_args()

    if args.new_token_file:
        p: Path = args.new_token_file
        if p.exists():
            print(f"{p} 가 이미 있다 — 덮어쓰지 않는다(교체하려면 먼저 옮겨 둘 것)", file=sys.stderr)
            return 1
        p.write_text(secrets.token_hex(32))
        os.chmod(p, 0o600)
        print(f"새 64자 hex 토큰을 {p} (600) 에 썼다 — 값은 출력하지 않는다")
        return 0

    token = os.environ.get("CF_API_TOKEN", "").strip()
    if not token:
        print("CF_API_TOKEN 이 없다", file=sys.stderr)
        return 1
    if not args.name and not args.list:
        print("--name 이 필요하다", file=sys.stderr)
        return 1

    if args.list:
        st, res = call("GET", f"/accounts/{args.account}/workers/scripts/{NAME}/secrets", token)
        names = [x.get("name") for x in (res.get("result") or [])]
        print(st, names)
        return 0 if st == 200 else 1

    if args.delete:
        st, res = call("DELETE", f"/accounts/{args.account}/workers/scripts/{NAME}/secrets/{args.name}", token)
        print("삭제", st, bool(res.get("success")))
        return 0 if st == 200 and res.get("success") else 1

    value = args.value
    if value is None and args.from_file:
        value = args.from_file.read_text().strip()
    if not value:
        print("값이 없다 — --from-file 또는 --value", file=sys.stderr)
        return 1
    st, res = call("PUT", f"/accounts/{args.account}/workers/scripts/{NAME}/secrets", token,
                   {"name": args.name, "text": value, "type": "secret_text"})
    print("시크릿", args.name, st, bool(res.get("success")))
    return 0 if st == 200 and res.get("success") else 1


if __name__ == "__main__":
    raise SystemExit(main())
