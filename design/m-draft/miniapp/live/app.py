# 피클 미니앱 백엔드 — 허브 공개 읽기 주소를 대신 읽어 준다.
# 피클 미니앱은 바깥 주소 요청(fetch · 스크립트)이 모두 막히고 같은 폴더의 이 백엔드(fetch("api/..."))만 부를 수 있다.
# 읽기 전용 · 토큰 없음 · 허브의 공개 읽기(PUBLIC_READ) 주소만 · 15초 동안 같은 값은 다시 묻지 않는다.
import json, time, urllib.parse, urllib.request
from flask import Flask, Response, request

app = Flask(__name__)
HUB = "https://pickle-fleet-hub.watersun79.workers.dev"
PATHS = {"glance": "/4ai/glance", "board": "/4ai/board", "state": "/4ai/state", "series": "/4ai/series",
         "brief": "/4ai/brief", "usage": "/usage", "status": "/status"}
TTL, _cache = 15, {}


def _out(body, code=200, stale=False):
    h = {"Cache-Control": "no-store"}
    if stale:
        h["X-Stale"] = "1"
    return Response(body, status=code, mimetype="application/json", headers=h)


@app.route("/api/<name>", methods=["GET"])
def hub(name):
    path = PATHS.get(name)
    if not path:
        return _out(json.dumps({"ok": False, "error": "unknown"}), 404)
    q = urllib.parse.urlencode([(k, v) for k, v in request.args.items(multi=True)][:8])
    key, now = name + "?" + q, time.time()
    hit = _cache.get(key)
    if hit and now - hit[0] < TTL:
        return _out(hit[1])
    try:
        req = urllib.request.Request(HUB + path + ("?" + q if q else ""), headers={"User-Agent": "pickle-miniapp/1", "Accept": "application/json"})
        with urllib.request.urlopen(req, timeout=8) as r:
            body = r.read(512 * 1024)
        json.loads(body)  # JSON 이 아니면 쓰지 않는다
        _cache[key] = (now, body)
        return _out(body)
    except Exception as e:  # 허브에 못 닿으면 마지막 값, 그것도 없으면 까닭
        if hit:
            return _out(hit[1], stale=True)
        return _out(json.dumps({"ok": False, "error": (type(e).__name__ + ": " + str(e))[:160]}, ensure_ascii=False), 502)


if __name__ == "__main__":
    app.run(host="127.0.0.1", port=5000)
