#!/usr/bin/env python3
"""cf_deploy.py — Cloudflare Workers(pickle-fleet-hub) 배포를 API 로 직접 한다.
npx wrangler 없이 표준 라이브러리만 쓴다(작업공간 RAM 이 작아서).

  CF_API_TOKEN=... python3 deploy/cf_deploy.py            # 전체 배포
  CF_API_TOKEN=... python3 deploy/cf_deploy.py --status    # 현재 상태만
  CF_API_TOKEN=... python3 deploy/cf_deploy.py --code-only # 코드 · 바인딩 · cron 만(시크릿은 그대로)

변수(RENDER_URL · LLM_DAILY_CAP)는 명시값(--render-url · 환경 변수) > 지금 올라가 있는 값 >
worker/wrangler.toml [vars] 순서로 정한다. 그래서 다시 배포해도 Render 주소가 지워지지 않는다.
Render 깨우기를 끄려면 --render-url off.

토큰 필요 권한: Account > Workers Scripts:Edit, Workers KV Storage:Edit, Account Settings:Read
(대시보드 템플릿 "Edit Cloudflare Workers" 로 충분)
"""
from __future__ import annotations

import argparse
import json
import os
import re
import secrets
import sys
import urllib.error
import urllib.request
import uuid
from pathlib import Path

API = "https://api.cloudflare.com/client/v4"
ROOT = Path(__file__).resolve().parent.parent
SCRIPT = ROOT / "worker" / "src" / "index.js"
CHATROOM_JS = ROOT / "worker" / "src" / "chatroom_html.js"   # T274: AI 단톡방 HTML 모듈(sync_chatroom.py 생성)
TOKEN_FILE = ROOT / ".hub-token"
WRANGLER = ROOT / "worker" / "wrangler.toml"
NAME = "pickle-fleet-hub"
_OFF = ("off", "none", "-")
# 원격 브라우저 · 공용 기억 메모 중계(Durable Object). 무료 플랜은 SQLite 저장소 클래스만 — 처음 한 번 이주가 필요하다.
RELAY_CLASS = "BrowserRelay"
RELAY_TAG = "v1-relay"
# T29 실시간 푸시(SSE) — 연결을 들고 있는 두 번째 DO 클래스. 이주 태그로 한 번만 만든다.
EVENTS_CLASS = "FleetEventHub"
EVENTS_TAG = "v2-events"


def call(method: str, path: str, token: str, body=None, ctype="application/json", raw: bytes | None = None):
    url = API + path
    data = raw if raw is not None else (json.dumps(body).encode() if body is not None else None)
    req = urllib.request.Request(url, data=data, method=method)
    req.add_header("authorization", "Bearer " + token)
    if data is not None:
        req.add_header("content-type", ctype)
    try:
        with urllib.request.urlopen(req, timeout=60) as r:
            return r.status, json.loads(r.read().decode() or "{}")
    except urllib.error.HTTPError as e:
        txt = e.read().decode(errors="replace")
        try:
            return e.code, json.loads(txt)
        except Exception:
            return e.code, {"raw": txt[:800]}


def multipart(fields: dict, files: dict):
    """fields: {name: (value, ctype)}, files: {name: (filename, bytes, ctype)}"""
    boundary = "----pickle" + uuid.uuid4().hex
    out = bytearray()
    for name, (value, ctype_) in fields.items():
        out += f"--{boundary}\r\n".encode()
        out += f'Content-Disposition: form-data; name="{name}"\r\n'.encode()
        out += f"Content-Type: {ctype_}\r\n\r\n".encode()
        out += value.encode() + b"\r\n"
    for name, (filename, content, ctype_) in files.items():
        out += f"--{boundary}\r\n".encode()
        out += f'Content-Disposition: form-data; name="{name}"; filename="{filename}"\r\n'.encode()
        out += f"Content-Type: {ctype_}\r\n\r\n".encode()
        out += content + b"\r\n"
    out += f"--{boundary}--\r\n".encode()
    return bytes(out), f"multipart/form-data; boundary={boundary}"


def toml_var(name: str) -> str:
    """worker/wrangler.toml [vars] 의 문자열 값(없으면 "")."""
    try:
        txt = WRANGLER.read_text(encoding="utf-8")
    except OSError:
        return ""
    m = re.search(r'^\s*' + re.escape(name) + r'\s*=\s*"([^"]*)"', txt, re.M)
    return m.group(1) if m else ""


def live_vars(acct: str, token: str) -> dict:
    """지금 올라가 있는 스크립트의 plain_text 변수. 처음 배포거나 못 읽으면 빈 dict."""
    st, res = call("GET", f"/accounts/{acct}/workers/scripts/{NAME}/settings", token)
    if st != 200 or not isinstance(res, dict):
        return {}
    out = {}
    for b in ((res.get("result") or {}).get("bindings") or []):
        if b.get("type") == "plain_text" and isinstance(b.get("text"), str):
            out[b.get("name")] = b["text"]
    return out


def live_migration_tag(acct: str, token: str):
    """올라가 있는 스크립트의 Durable Object 이주 태그. 스크립트가 없으면 "", 못 읽으면 None."""
    st, res = call("GET", f"/accounts/{acct}/workers/scripts", token)
    if st != 200 or not isinstance(res, dict):
        return None
    for item in res.get("result") or []:
        if isinstance(item, dict) and item.get("id") == NAME:
            return item.get("migration_tag") or ""
    return ""


def relay_metadata(tag) -> dict | None:
    """이주 태그가 RELAY_TAG 가 아니면 SQLite 클래스 만들기 이주를 붙인다(한 번만)."""
    if tag == RELAY_TAG:
        return None
    mig = {"new_tag": RELAY_TAG, "new_sqlite_classes": [RELAY_CLASS]}
    if tag:
        mig["old_tag"] = tag
    return mig


def events_metadata(tag) -> dict | None:
    """이주 태그가 EVENTS_TAG 가 아니면 FleetEventHub 만들기 이주를 붙인다(한 번만).

    아직 DO 가 하나도 없는 스크립트(tag == "")면 두 클래스를 한 이주로 만든다.
    태그를 못 읽었으면(None) 이미 적용됐을 수 있어 이주를 붙이지 않는다(올리기가 거부하면
    부르는 쪽이 이주 없이 한 번 더 올린다).
    """
    if tag == EVENTS_TAG or tag is None:
        return None
    mig = {"new_tag": EVENTS_TAG}
    if tag:
        mig["old_tag"] = tag
        mig["new_sqlite_classes"] = [EVENTS_CLASS]
    else:
        mig["new_sqlite_classes"] = [RELAY_CLASS, EVENTS_CLASS]
    return mig


def pick_var(name: str, given, live: dict, default: str) -> tuple[str, str]:
    """(값, 출처) — 명시값 > 지금 올라가 있는 값(비어 있지 않을 때) > wrangler.toml 기본값.
    예전에는 명시값이 없으면 빈 값을 올려, --code-only 재배포마다 RENDER_URL 이 지워졌다."""
    if given is not None and str(given).strip() != "":
        g = str(given).strip()
        return ("", "명시(off)") if g.lower() in _OFF else (g, "명시")
    if live.get(name):
        return live[name], "기존 값 유지"
    return default, "wrangler.toml"


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--status", action="store_true")
    ap.add_argument("--account", default=os.environ.get("CF_ACCOUNT_ID", ""))
    ap.add_argument("--render-url", default=os.environ.get("RENDER_URL") or None,
                    help="Render 주소. 안 주면 지금 값을 유지, 처음이면 wrangler.toml 값. off 면 끈다")
    ap.add_argument("--llm-daily-cap", default=os.environ.get("LLM_DAILY_CAP") or None,
                    help="/4ai/v1/chat/completions 하루 상한. 안 주면 지금 값을 유지, 처음이면 wrangler.toml 값")
    ap.add_argument("--code-only", action="store_true",
                    help="스크립트 · 바인딩 · cron 만 올린다. 기존 시크릿(HUB_TOKEN · FOURAI_*)은 건드리지 않는다")
    ap.add_argument("--no-relay", action="store_true",
                    help="원격 브라우저 중계(Durable Object BrowserRelay) 바인딩 없이 올린다")
    ap.add_argument("--new-hub-token", action="store_true",
                    help="처음 배포일 때만: .hub-token 이 없으면 새 HUB_TOKEN 을 만든다")
    args = ap.parse_args()

    token = os.environ.get("CF_API_TOKEN", "")
    if not token:
        print("CF_API_TOKEN 이 없다", file=sys.stderr)
        return 2

    acct = args.account
    if not acct:
        st, res = call("GET", "/accounts", token)
        if st != 200 or not res.get("success"):
            print(f"계정 조회 실패 {st} {res}", file=sys.stderr)
            return 1
        accts = res.get("result") or []
        if not accts:
            print("계정이 없다", file=sys.stderr)
            return 1
        acct = accts[0]["id"]
        print(f"account: {accts[0].get('name','?')} {acct}")

    if args.status:
        for p in (f"/accounts/{acct}/workers/scripts/{NAME}",
                  f"/accounts/{acct}/workers/scripts/{NAME}/schedules",
                  f"/accounts/{acct}/workers/subdomain"):
            st, res = call("GET", p, token)
            print(p, st, json.dumps(res.get("result"), ensure_ascii=False)[:600])
        return 0

    # 1) 계정 workers.dev 서브도메인
    st, res = call("GET", f"/accounts/{acct}/workers/subdomain", token)
    sub = (res.get("result") or {}).get("subdomain") if st == 200 else None
    if not sub:
        candidate = "pickle-" + secrets.token_hex(3)
        st, res = call("PUT", f"/accounts/{acct}/workers/subdomain", token, {"subdomain": candidate})
        sub = (res.get("result") or {}).get("subdomain") if st == 200 else None
        print(f"workers.dev 서브도메인 생성: {sub} ({st})")
    else:
        print(f"workers.dev 서브도메인: {sub}")

    # 2) KV 네임스페이스 확보
    st, res = call("GET", f"/accounts/{acct}/storage/kv/namespaces?per_page=100", token)
    kv_id = ""
    for ns in (res.get("result") or []):
        if ns.get("title") == "FLEET_KV":
            kv_id = ns["id"]
    if not kv_id:
        st, res = call("POST", f"/accounts/{acct}/storage/kv/namespaces", token, {"title": "FLEET_KV"})
        if st != 200 or not res.get("success"):
            print(f"KV 생성 실패 {st} {res}", file=sys.stderr)
            return 1
        kv_id = res["result"]["id"]
        print(f"KV 생성: {kv_id}")
    else:
        print(f"KV 기존: {kv_id}")

    # 3) 스크립트 업로드(모듈 + 바인딩) — plain_text 변수는 지금 값을 이어받는다.
    live = live_vars(acct, token)
    render_url, render_src = pick_var("RENDER_URL", args.render_url, live, toml_var("RENDER_URL"))
    if render_url and not render_url.startswith("https://"):
        print(f"RENDER_URL 은 https 주소여야 한다: {render_url}", file=sys.stderr)
        return 2
    cap, cap_src = pick_var("LLM_DAILY_CAP", args.llm_daily_cap, live, toml_var("LLM_DAILY_CAP") or "30")
    print(f"RENDER_URL: {render_url or '(없음 — Render 깨우기 꺼짐)'} ({render_src})")
    print(f"LLM_DAILY_CAP: {cap} ({cap_src})")
    metadata = {
        "main_module": "index.js",
        "compatibility_date": "2026-11-01",
        "bindings": [
            {"type": "kv_namespace", "name": "FLEET_KV", "namespace_id": kv_id},
            {"type": "plain_text", "name": "RENDER_URL", "text": render_url},
            {"type": "plain_text", "name": "LLM_DAILY_CAP", "text": str(cap)},
            # Workers AI — /4ai/v1/chat/completions 가 쓴다(하루 상한으로 무료 사용량 안).
            {"type": "ai", "name": "AI"},
        ],
        # 이미 저장된 시크릿은 새 버전에도 그대로 둔다 — 다시 넣지 않아도 끊기지 않는다.
        "keep_bindings": ["secret_text", "secret_key"],
    }
    if not args.no_relay:
        metadata["bindings"].append({"type": "durable_object_namespace", "name": "RELAY", "class_name": RELAY_CLASS})
        metadata["bindings"].append({"type": "durable_object_namespace", "name": "EVENTS", "class_name": EVENTS_CLASS})
        tag = live_migration_tag(acct, token)
        mig = events_metadata(tag)   # v2-events 가 v1-relay 를 이어받는다(old_tag)
        if mig:
            metadata["migrations"] = mig
        print(f"중계 DO: {RELAY_CLASS} · 실시간 DO: {EVENTS_CLASS} (이주 {'추가 ' + mig['new_tag'] if mig else '이미 적용'})")

    # T274: 배포 전에 피클 미니앱 AI 단톡방 HTML 원본을 Worker 모듈로 자동 동기화한다.
    try:
        sys.path.insert(0, str(Path(__file__).resolve().parent))
        import sync_chatroom  # noqa: E402
        sr = sync_chatroom.sync()
        if sr.get("ok"):
            print(f"단톡방 HTML 동기화: {'갱신' if sr.get('changed') else '그대로'} sha256={sr.get('sha256','')[:12]} ({sr.get('bytes')}B)")
        else:
            print(f"단톡방 HTML 동기화 건너뜀: {sr.get('skipped')} (커밋된 chatroom_html.js 사용)")
    except Exception as e:  # noqa: BLE001
        print(f"단톡방 HTML 동기화 실패(무시하고 기존 모듈로 진행): {type(e).__name__}: {e}")
    if not CHATROOM_JS.exists():
        print(f"업로드 실패: {CHATROOM_JS} 가 없다 — python3 deploy/sync_chatroom.py 를 먼저 실행", file=sys.stderr)
        return 1

    def upload(meta):
        body, ctype = multipart(
            {"metadata": (json.dumps(meta), "application/json")},
            {"index.js": ("index.js", SCRIPT.read_bytes(), "application/javascript+module"),
             "chatroom_html.js": ("chatroom_html.js", CHATROOM_JS.read_bytes(), "application/javascript+module")},
        )
        return call("PUT", f"/accounts/{acct}/workers/scripts/{NAME}", token, ctype=ctype, raw=body)

    st, res = upload(metadata)
    if (st != 200 or not res.get("success")) and "migrations" in metadata \
            and "migration" in json.dumps(res, ensure_ascii=False).lower():
        # 태그를 못 읽어 이미 적용된 이주를 또 붙였을 때 — 이주 없이 한 번 더
        print("이주가 이미 적용된 것 같다 — 이주 없이 다시 올린다")
        metadata.pop("migrations")
        st, res = upload(metadata)
    if st != 200 or not res.get("success"):
        print(f"업로드 실패 {st} {json.dumps(res, ensure_ascii=False)[:1200]}", file=sys.stderr)
        return 1
    print("업로드 OK")

    if args.code_only:
        print("시크릿: 그대로 둠(--code-only)")
        return _finish(acct, token, sub, kv_id)

    # 4) 시크릿 HUB_TOKEN — 토큰 파일이 없으면 새로 만들지 않는다.
    #    (새 토큰을 올리면 오라클 호기의 /push 가 401 로 끊긴다. 처음 배포일 때만 --new-hub-token.)
    if not TOKEN_FILE.exists() and args.new_hub_token:
        TOKEN_FILE.write_text(secrets.token_hex(32))
        os.chmod(TOKEN_FILE, 0o600)
    if TOKEN_FILE.exists():
        st, res = call("PUT", f"/accounts/{acct}/workers/scripts/{NAME}/secrets", token,
                       {"name": "HUB_TOKEN", "text": TOKEN_FILE.read_text().strip(), "type": "secret_text"})
        print("시크릿:", st, res.get("success"))
    else:
        print("시크릿 HUB_TOKEN: 토큰 파일이 없어 그대로 둠")

    # 4b) 4-AI 허브 시크릿 — recovery/4ai-tokens.md(600) 의 값
    tok_path = Path("/workspace/recovery/4ai-tokens.md")
    fourai = {}
    if tok_path.exists():
        try:
            fourai = json.loads(tok_path.read_text(encoding="utf-8").split("\n\n")[-1])
        except (ValueError, IndexError):
            fourai = {}
    mapping = {"FOURAI_ORACLE_TOKEN": "oracle", "FOURAI_TOKEN_CHATGPT": "chatgpt",
               "FOURAI_TOKEN_GEMINI": "gemini", "FOURAI_TOKEN_CLAUDE": "claude",
               "FOURAI_TOKEN_PICKLE": "pickle"}
    for var, key in mapping.items():
        if not fourai.get(key):
            continue
        st, res = call("PUT", f"/accounts/{acct}/workers/scripts/{NAME}/secrets", token,
                       {"name": var, "text": fourai[key], "type": "secret_text"})
        print(f"시크릿 {var}:", st, bool(res.get("success")))

    return _finish(acct, token, sub, kv_id)


def _finish(acct: str, token: str, sub, kv_id: str) -> int:
    # 5) cron
    st, res = call("PUT", f"/accounts/{acct}/workers/scripts/{NAME}/schedules", token,
                   [{"cron": "*/10 * * * *"}])  # 10분(KV 무료 쓰기 한도 절약)
    print("cron:", st, res.get("success"), json.dumps(res.get("result"))[:200])

    # 6) workers.dev 열기
    st, res = call("POST", f"/accounts/{acct}/workers/scripts/{NAME}/subdomain", token, {"enabled": True})
    print("workers.dev:", st, res.get("success"))

    url = f"https://{NAME}.{sub}.workers.dev" if sub else "(subdomain 미확인)"
    print("\nURL:", url)
    (ROOT / "deployed.json").write_text(json.dumps({
        "account_id": acct, "kv_id": kv_id, "subdomain": sub, "url": url, "name": NAME,
    }, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
