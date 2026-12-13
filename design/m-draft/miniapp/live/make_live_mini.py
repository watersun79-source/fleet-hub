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
header,.row2,.card.job{margin-bottom:calc(6px + var(--xg,0px))} /* 빈칸 없이: 남는 높이를 카드 사이에 */
#srvs,#tcell{justify-content:space-between} /* 서버 · 할 일: 높이가 다르면 남는 칸을 줄 사이에 고르게(아래에 몰리지 않게) */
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
  function edges() { // [위 자리, 아래 자리] 화면 px
    var i = mins(), h = innerHeight, T = mq("top"), S = mq("bottom");
    // 위: 웹 보기가 화면 전체면(피클 메뉴가 위에 떠 있음) 상태 막대 + 메뉴 자리를 비우고, 화면보다 짧으면(피클 메뉴 아래에서 시작 — 실제 피클 앱) 비우지 않는다
    if (T === null) T = h >= screen.height - 2 ? Math.max(i[0], 47) + 63 : i[0];
    // 아래: 안전 영역 값이 없어도 홈 막대 있는 아이폰이면 34px(실제 피클 앱은 값을 주지 않는다)
    if (S === null) { S = i[1]; if (!S && /iPhone/.test(navigator.userAgent) && screen.height >= 812) S = 34; }
    return [T, S, i[0]];
  }
  function setK(k, e) {
    var d = document.documentElement; d.style.zoom = String(k); d.setAttribute("data-fit", String(k));
    d.style.setProperty("--top", (e[0] / k).toFixed(1) + "px"); d.style.setProperty("--rb", ((e[1] + MB) / k).toFixed(1) + "px");
    d.style.setProperty("--sbp", e[1] + "px"); d.style.setProperty("--iz", String(1 / k)); d.style.setProperty("--vh", ((innerHeight - e[0] - e[1]) / k).toFixed(1) + "px");
    d.style.setProperty("--pst", Math.max(e[2], 47) + "px");
  }
  // 처음(데이터 전): 가장 긴 요약(카드 716px) 기준
  function fitMini() {
    var w = innerWidth, h = innerHeight; if (!w || !h) return; var e = edges();
    setK(Math.round(Math.max(0.65, Math.min(1.3, w / MW, (h - e[0] - e[1] - MB) / MC)) * 1000) / 1000, e);
  }
  // 빈칸 없이(2026-12-12 사용자: "빈칸없이 수정해줘"): 그린 뒤 실제 카드 높이를 재서 결론 카드가 입력 칸 바로 위까지 오는 가장 큰 비율을 찾는다.
  // 비율이 커지면 폭이 좁아져 글줄이 늘 수 있으므로 반 나누기로 찾는다(높이 × 비율은 비율이 클수록 커진다). 폭 360px 보다 좁아지지 않게(0.65~1.3배).
  function fitFill() {
    var w = innerWidth, h = innerHeight, hd = document.querySelector("header"), rs = document.getElementById("res");
    if (!w || !h || !hd || !rs || !rs.firstChild) return;
    var e = edges(), room = h - e[0] - e[1] - MB, cur = parseFloat(document.documentElement.getAttribute("data-fit")) || 0;
    var fl = document.querySelector(".flow");
    function need(k) { setK(k, e); equal(); var u = hd.offsetHeight / 56 || 1;
      if (fl && fl.scrollWidth > fl.clientWidth + 1) return 1e9; // 차례 줄(질문 아래 넷)이 잘리면 그 비율은 안 된다
      return ((rs.offsetTop + rs.offsetHeight - hd.offsetTop) / u + 16) * k; } // 위 8 + 아래 8
    var lo = 0.65, hi = Math.min(1.3, w / MW);
    if (need(hi) <= room) lo = hi; else for (var n = 0; n < 9; n++) { var m = (lo + hi) / 2; if (need(m) <= room) lo = m; else hi = m; }
    var k = Math.floor(lo * 1000) / 1000;
    if (cur && Math.abs(k - cur) < 0.004 && need(cur) <= room) k = cur; // 1분마다 새로 그릴 때 조금씩 출렁이지 않게
    document.documentElement.style.setProperty("--xg", "0px");
    var left = (room - need(k)) / k; // 글줄이 바뀌는 경계라 비율로 다 못 채운 나머지(CSS px) → 카드 사이 네 칸에 나눠 넣는다(한 칸 최대 10px)
    if (left > 1) document.documentElement.style.setProperty("--xg", Math.min(10, Math.floor(left / 4 * 10) / 10) + "px");
  }
  // 카드 안 빈칸 없이(2026-12-12 사용자: "카드 안 빈칸도 없애줘"): 같은 줄 AI 두 칸의 요약 줄 수를 짧은 쪽에 맞춘다(긴 쪽은 … — 다 보기는 누르는 서브 화면에서).
  // 두 칸 높이가 같아져 안쪽 빈칸이 없어지고, 줄어든 높이만큼 위 fitFill 이 글자를 키운다.
  function equal() {
    var ws = document.querySelectorAll("#ais .ai .ln.wk"), hd = document.querySelector("header"); if (!ws.length || !hd) return;
    var lh = 21 * (hd.offsetHeight / 56 || 1), i, j;
    for (i = 0; i < ws.length; i++) { ws[i].style.webkitLineClamp = ""; ws[i].style.maxHeight = ""; }
    for (i = 0; i + 1 < ws.length; i += 2) {
      var n = Math.max(1, Math.min(3, Math.round(ws[i].offsetHeight / lh), Math.round(ws[i + 1].offsetHeight / lh)));
      for (j = i; j < i + 2; j++) { ws[j].style.webkitLineClamp = String(n); ws[j].style.maxHeight = n * 21 + "px"; ws[j].style.overflow = "hidden"; }
    }
    // 서버 · 할 일 줄: 할 일 칸이 짧으면 할 일 글을 위에서부터 두 줄까지 펴서 채운다. 조금 넘치면 서버 칸이 줄 사이를 고르게 벌린다(한 줄보다 작은 나머지가 할 일 칸 가운데 구멍으로 남지 않게)
    var sv = document.getElementById("srvs"), tc = document.getElementById("tcell"); if (!sv || !tc) return;
    var its = tc.querySelectorAll(".tls .tl1");
    for (i = 0; i < its.length; i++) { var sp = its[i].lastElementChild; its[i].style.alignItems = ""; if (sp) sp.removeAttribute("style"); }
    function nat(x) { x.style.alignSelf = "start"; var v = x.offsetHeight; x.style.alignSelf = ""; return v; }
    for (i = 0; i < its.length && nat(tc) < nat(sv) - 4; i++) {
      var t = its[i].lastElementChild; if (!t) continue;
      its[i].style.alignItems = "flex-start";
      t.style.cssText = "white-space:normal;display:-webkit-box;-webkit-box-orient:vertical;-webkit-line-clamp:2;overflow:hidden;word-break:keep-all;overflow-wrap:anywhere";
    }
  }
  fitMini();
  window.addEventListener("resize", function () { fitMini(); fitFill(); });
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
rep('render(g); tick();', 'render(g); tick(); fitFill();')
rep('function getJSON(u) { return fetch(u, {', 'function getJSON(u) { return fetch(String(u).charAt(0) === "/" ? hubURL(u) : u, {')
# 2026-12-12 09:33 사용자(피클 앱 실제 화면 · 판 T4): ① AI 반지 남음 → 사용(쓴 %) ② 글이 오른쪽으로 넘침 → 카드 안에서 말줄임 · 가로 스크롤 금지
# ③ 결론 카드: 확정 · 미검증 수를 '결론 … 7/9' 머리줄로, 아래 막대 · 범례 삭제 ④ 칸 간격 · 안쪽 여백 통일(12px 14px), 상태 칩 높이 20px 고정
rep('  function quotaRing(a, size, w) { var l = leftOf(a); return ring(l === null ? 0 : l, a.color, size, w, l === null ? "?" : l + "%", l === null ? "미확인" : "남음"); }',
    '  function usedOf(a) { return a.ring === null || a.ring === undefined ? null : Math.max(0, Math.min(100, Math.round(a.ring))); }\n'
    '  function quotaRing(a, size, w) { var u = usedOf(a); return ring(u === null ? 0 : u, a.color, size, w, u === null ? "?" : u + "%", u === null ? "미확인" : "사용"); }')
rep('(leftOf(aW) === null ? "" : " " + leftOf(aW) + "% 남음")', '(usedOf(aW) === null ? "" : " " + usedOf(aW) + "% 사용")')
rep('" · 남은 한도 " + (leftOf(a) === null ? "확인 안 됨" : leftOf(a) + "%")', '" · 한도 사용 " + (usedOf(a) === null ? "확인 안 됨" : usedOf(a) + "%")')
rep('      add(rv, el("span", "rk", "결론"), rbig);',
    '      add(rv, el("span", "rk", "결론"), el("span", "rcn", "확정 " + (ct.confirmed || 0) + " · 미검증 " + (ct.unverified || 0) + (ct.conflicts ? " · 충돌 " + ct.conflicts : "")), rbig);')
rep('      if (trd.length > 1) rv.appendChild(spark(trd, 140, 26, R.reward_max || 9));\n', '')
rep('      res.appendChild(segbar(ct));\n', '')
T4 = """
/* T4(12-12): 결론 머리줄 = 결론 · 확정/미검증 수 · 점수 · 등급 */
.rv .rcn{flex:1 1 auto;min-width:0;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;font-size:14px;font-weight:500;color:var(--ink2)}
.rv .rbig,.rv>.st{flex:none}
/* T4: 넘침 — 칸 밖으로 안 나가게, 화면 가로 스크롤 없게 */
html,body{max-width:100%;overflow-x:hidden}.row2>*,.card,.jobb{min-width:0;max-width:100%;overflow:hidden}
.ai .ln,.ai .rs,.ai .pg>span:last-child,.l1 span,.l2 span,.res .q,#tcell .tl1>span:last-child,.sc .v{overflow:hidden;text-overflow:ellipsis}
/* T4: 칸 간격 · 안쪽 여백 통일 — 카드 안 12px 14px, 카드 사이 위아래 · 좌우 같은 간격 */
.card.ai,.card.tile,#srvs.tile.card,.jobb,.card.res{padding:12px 14px}
.row2{gap:calc(8px + var(--xg,0px))}header,.row2,.card.job{margin-bottom:calc(8px + var(--xg,0px))}
/* T4: 상태 칩 높이 20px 고정 */
.st,.chip{height:20px;line-height:20px;padding-top:0!important;padding-bottom:0!important;box-sizing:border-box}
</style>"""
i = s.index("</style>"); s = s[:i] + T4[:-len("</style>")] + s[i:]
if len(sys.argv) > 3 and sys.argv[3] == "preview":
    j = open(sys.argv[4], encoding="utf-8").read()
    pk_css = re.search(r"const PK_CSS = `(.*?)`;", j, re.S).group(1); pk_html = re.search(r"const PK_HTML = `(.*?)`;", j, re.S).group(1)
    rep("<title>4-AI 한눈에 — 피클 미니앱</title>", "<title>4-AI 한눈에 — 피클 미니앱 · 피클 메뉴 미리보기</title>")
    i = s.index("</style>"); s = s[:i] + pk_css + "\n" + s[i:]
    rep("</body>", pk_html + "\n</body>")
open(out, "w", encoding="utf-8").write(s)
print(len(s.encode()))
