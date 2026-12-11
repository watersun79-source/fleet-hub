# 피클 미니앱 작동판: 기본 초안 36의 실제 페이지(m-page.html — /4ai/glance 를 읽는다)에
# 미니앱 맞춤(위 피클 메뉴 자리 · 아래 입력 칸 52px 실제 크기)과 허브 절대 주소만 덧붙인다.
# 누르면 열리는 서브 화면 · 입력 칸 보내기는 다음 단계 — 지금은 눌러도 아무 일 없음.
import sys, re
src, out = sys.argv[1], sys.argv[2]
s = open(src, encoding="utf-8").read()
HOST = "pickle-fleet-hub.watersun79.workers.dev"

def rep(old, new, n=1):
    global s
    assert s.count(old) == n, (old, s.count(old))
    s = s.replace(old, new)

rep("<title>4-AI 한눈에</title>", "<title>4-AI 한눈에 — 피클 미니앱</title>")
CSS = """
/* ── 피클 미니앱(작동판) — 위 = 피클 메뉴 자리(--top), 아래 = 입력 칸 + 홈 막대 자리(--rb). 값은 맞춤 스크립트가 넣는다 */
.cbar{min-height:52px;gap:4px;padding:4px 5px 4px 4px;border-radius:26px}.cb{width:44px;height:44px}.cb svg{width:26px;height:26px}.cb.plus svg{width:28px;height:28px}
.cbar textarea{padding:0 6px;height:24px;font-size:17px;font-size:clamp(13px,calc(6.5vw - 7.5px),17px)}
body{padding:calc(var(--top,0px) + 8px) 12px calc(var(--rb,62px) + 2px)}
.cmp{zoom:var(--iz,1);padding-bottom:calc(var(--sbp,0px) + 4px)} /* 입력 칸은 늘 실제 크기 */
.chev,#tog,#more{display:none!important}
html,body{overflow-x:hidden}.card{overflow:hidden}.card>*,.jobb>*,.res>*{min-width:0;max-width:100%} /* 넘쳐도 옆으로 밀리지 않게 */
body *{pointer-events:none!important;-webkit-user-select:none;user-select:none} /* 누르는 서브 화면은 다음 단계 */
#diag{position:fixed;z-index:7;left:12px;right:12px;top:38%;margin:0;padding:10px 12px;border-radius:12px;background:var(--card);color:var(--ink);font:12px/1.45 ui-monospace,Menlo,monospace;white-space:pre-wrap;word-break:break-all;box-shadow:0 1px 6px rgba(0,0,0,.12)}
#err{position:fixed;z-index:6;left:0;right:0;bottom:calc(var(--rb,62px) + 2px);width:max-content;max-width:calc(100% - 24px);margin:0 auto;padding:3px 10px;border-radius:10px;background:var(--card);box-shadow:0 1px 4px rgba(0,0,0,.14)}
</style>"""
i = s.index("</style>"); s = s[:i] + CSS[:-len("</style>")] + s[i:]
FIT = """var HUB = location.hostname === "%s" ? "" : "https://%s"; // 브라우저 미리보기 등 다른 주소에서는 허브 절대 주소(허브가 CORS 허용)
  // 피클 미니앱(pickle-artifact:)은 바깥 주소가 모두 막혀 같은 폴더 백엔드(app.py)가 대신 읽는다: /4ai/glance → api/glance
  var API = /^pickle/.test(location.protocol) || /[?&]api=1/.test(location.search);
  function hubURL(p) { return API ? "api/" + String(p).replace(/^\\/(4ai\\/)?/, "").replace(/\\.json(?=$|\\?)/, "") : HUB + p; }
  // 미니앱 맞춤: 확대 비율 = (화면 높이 − 위 피클 메뉴 − 아래 홈 막대 − 입력 칸 62) ÷ 카드들 716(가장 긴 요약), 폭 360 비율보다 크지 않게(0.65~1.3배)
  var MW = 360, MC = 716, MB = 62;
  function mq(n) { var m = new RegExp("[?&]" + n + "=([0-9]+)").exec(location.search); return m ? +m[1] : null; }
  function mins() { var e = document.createElement("div"); e.style.cssText = "position:fixed;visibility:hidden;padding:env(safe-area-inset-top,0px) 0 env(safe-area-inset-bottom,0px)"; document.documentElement.appendChild(e); var c = getComputedStyle(e), r = [parseFloat(c.paddingTop) || 0, parseFloat(c.paddingBottom) || 0]; e.remove(); return r; }
  function fitMini() {
    var d = document.documentElement; d.style.zoom = ""; var w = innerWidth, h = innerHeight; if (!w || !h) return;
    var i = mins(), T = mq("top"), S = mq("bottom");
    // 위: 웹 보기가 화면 전체면(피클 메뉴가 위에 떠 있음) 상태 막대 + 메뉴 자리를 비우고, 화면보다 짧으면(피클 메뉴 아래에서 시작 — 실제 피클 앱) 비우지 않는다
    if (T === null) T = h >= screen.height - 2 ? Math.max(i[0], 47) + 63 : i[0];
    // 아래: 안전 영역 값이 없어도 홈 막대 있는 아이폰이면 34px(실제 피클 앱은 값을 주지 않는다)
    if (S === null) { S = i[1]; if (!S && /iPhone/.test(navigator.userAgent) && screen.height >= 812) S = 34; }
    var k = Math.round(Math.max(0.65, Math.min(1.3, w / MW, (h - T - S - MB) / MC)) * 1000) / 1000;
    d.style.zoom = String(k); d.setAttribute("data-fit", String(k));
    d.style.setProperty("--top", (T / k).toFixed(1) + "px"); d.style.setProperty("--rb", ((S + MB) / k).toFixed(1) + "px");
    d.style.setProperty("--sbp", S + "px"); d.style.setProperty("--iz", String(1 / k)); d.style.setProperty("--vh", ((h - T - S) / k).toFixed(1) + "px"); d.style.setProperty("--pst", Math.max(i[0], 47) + "px");
  }
  fitMini();
  window.addEventListener("resize", fitMini);
  // 연결 진단(2026-12-11 피클 미니앱에서 "끊김") — 처음 불러오기가 실패했을 때만, 화면에만 보여 준다(어디에도 보내지 않음)
  var CSPV = [], diagOn = false;
  document.addEventListener("securitypolicyviolation", function (v) { var t = (v.effectiveDirective || v.violatedDirective) + " ← " + String(v.blockedURI || "").replace(/^https?:\\/\\//, "").slice(0, 32); if (CSPV.indexOf(t) < 0) CSPV.push(t); });
  function diag(e) {
    if (diagOn) return; diagOn = true;
    var u = hubURL("/4ai/glance"), R = { f: "실패 · " + String(e && e.message || e).slice(0, 40) }, box = document.createElement("pre");
    box.id = "diag"; document.body.appendChild(box);
    function br() { var n = []; try { n = Object.getOwnPropertyNames(window).filter(function (k) { return /pickle|bridge|native|webview|flutter|android|host|sdk|mini/i.test(k); }); } catch (_) {}
      if (window.webkit && window.webkit.messageHandlers) n.push("webkit.messageHandlers"); if (window.parent !== window) n.push("parent"); return n.slice(0, 8).join(", ") || "없음"; }
    function show() { var i = mins(); box.textContent = ["연결 진단 — 이 화면을 찍어 보내 줘",
      "fetch: " + R.f, "no-cors: " + (R.n || "…"), "XHR: " + (R.x || "…"), "script: " + (R.s || "…"),
      "막은 규칙: " + (CSPV.length ? CSPV.slice(0, 3).join(" | ") : "없음"),
      "읽는 곳: " + u, "주소: " + (location.origin || "?") + " (" + location.protocol + ")" + (window.top !== window ? " · 액자 안" : ""),
      "화면: " + innerWidth + "×" + innerHeight + " / " + screen.width + "×" + screen.height + " · 안전 " + i[0] + "/" + i[1] + " · ×" + document.documentElement.getAttribute("data-fit"),
      "다리: " + br()].join("\\n"); }
    show();
    try { fetch(u, { mode: "no-cors", cache: "no-store" }).then(function () { R.n = "됨(주소는 열림)"; }, function (x) { R.n = "실패 · " + String(x && x.message || x).slice(0, 30); }).then(show); } catch (x) { R.n = "예외 · " + x; show(); }
    try { var q = new XMLHttpRequest(); q.open("GET", u); q.timeout = 8000; q.onload = function () { R.x = "됨 · " + q.status + " · " + String(q.responseText || "").slice(0, 70); show(); }; q.onerror = function () { R.x = "실패"; show(); }; q.ontimeout = function () { R.x = "시간 초과"; show(); }; q.send(); } catch (x) { R.x = "예외 · " + x; show(); }
    try { var sc = document.createElement("script"); sc.src = u + "?diag=1"; sc.onload = function () { R.s = "불러짐"; show(); }; sc.onerror = function () { R.s = "막힘 또는 실패"; show(); }; document.head.appendChild(sc); } catch (x) { R.s = "예외 · " + x; show(); }
    setTimeout(show, 9000);
  }""" % (HOST, HOST)
rep('  fitScreen(true);\n  window.addEventListener("resize", function () { fitScreen(false); });', "  " + FIT)
rep('fetch("/4ai/glance", { cache: "no-store" })', 'fetch(hubURL("/4ai/glance"), { cache: "no-store" })')
rep('    }).catch(function () {\n      $("err").hidden = false;', '    }).catch(function (e) {\n      if (!last) diag(e);\n      $("err").hidden = false;')
# 아이폰(WebKit)은 <button> 을 flex 상자로 쓰면 안쪽이 카드 폭을 안 따른다(2026-12-11 피클 실제 화면: 결론 · 할 일 글이 카드 밖으로,
# 확정/미검증 막대 · 차례 줄이 짧아짐) — 미니앱은 아직 누를 것이 없으니 카드 버튼을 div 로 바꾼다(모양 · 아이디 · 클래스 그대로)
for b in ['<button type="button" class="card tile tap" id="srvs"></button>', '<button type="button" class="card tile tap" id="tcell"></button>',
          '<button type="button" class="jobb tap" id="job"></button>', '<button type="button" class="card res tap" id="res"></button>']:
    rep(b, b.replace('<button type="button" ', '<div ').replace('</button>', '</div>'))
rep('el("button", "card ai tap"', 'el("div", "card ai tap"')
rep('el("button", "sc tap")', 'el("div", "sc tap")', 2)
rep('function getJSON(u) { return fetch(u, {', 'function getJSON(u) { return fetch(String(u).charAt(0) === "/" ? hubURL(u) : u, {')
if len(sys.argv) > 3 and sys.argv[3] == "preview":
    j = open(sys.argv[4], encoding="utf-8").read()
    pk_css = re.search(r"const PK_CSS = `(.*?)`;", j, re.S).group(1); pk_html = re.search(r"const PK_HTML = `(.*?)`;", j, re.S).group(1)
    rep("<title>4-AI 한눈에 — 피클 미니앱</title>", "<title>4-AI 한눈에 — 피클 미니앱 · 피클 메뉴 미리보기</title>")
    i = s.index("</style>"); s = s[:i] + pk_css + "\n" + s[i:]
    rep("</body>", pk_html + "\n</body>")
open(out, "w", encoding="utf-8").write(s)
print(len(s.encode()))
