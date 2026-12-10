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
body *{pointer-events:none!important;-webkit-user-select:none;user-select:none} /* 누르는 서브 화면은 다음 단계 */
#err{position:fixed;z-index:6;left:0;right:0;bottom:calc(var(--rb,62px) + 2px);width:max-content;max-width:calc(100% - 24px);margin:0 auto;padding:3px 10px;border-radius:10px;background:var(--card);box-shadow:0 1px 4px rgba(0,0,0,.14)}
</style>"""
i = s.index("</style>"); s = s[:i] + CSS[:-len("</style>")] + s[i:]
FIT = """var HUB = location.hostname === "%s" ? "" : "https://%s"; // 미니앱은 다른 주소에서 열리므로 허브 절대 주소(허브가 CORS 허용)
  // 미니앱 맞춤: 확대 비율 = (화면 높이 − 위 피클 메뉴 − 아래 홈 막대 − 입력 칸 62) ÷ 카드들 716(가장 긴 요약), 폭 360 비율보다 크지 않게(0.65~1.3배)
  var MW = 360, MC = 716, MB = 62;
  function mq(n) { var m = new RegExp("[?&]" + n + "=([0-9]+)").exec(location.search); return m ? +m[1] : null; }
  function mins() { var e = document.createElement("div"); e.style.cssText = "position:fixed;visibility:hidden;padding:env(safe-area-inset-top,0px) 0 env(safe-area-inset-bottom,0px)"; document.documentElement.appendChild(e); var c = getComputedStyle(e), r = [parseFloat(c.paddingTop) || 0, parseFloat(c.paddingBottom) || 0]; e.remove(); return r; }
  function fitMini() {
    var d = document.documentElement; d.style.zoom = ""; var w = innerWidth, h = innerHeight; if (!w || !h) return;
    var i = mins(), T = mq("top"), S = mq("bottom");
    if (T === null) T = Math.max(i[0], 47) + 63; // 상태 막대 + 피클 메뉴
    if (S === null) { S = i[1]; if (!S && /iPhone/.test(navigator.userAgent) && screen.height >= 812 && h >= screen.height - 1) S = 34; } // 홈 막대
    var k = Math.round(Math.max(0.65, Math.min(1.3, w / MW, (h - T - S - MB) / MC)) * 1000) / 1000;
    d.style.zoom = String(k); d.setAttribute("data-fit", String(k));
    d.style.setProperty("--top", (T / k).toFixed(1) + "px"); d.style.setProperty("--rb", ((S + MB) / k).toFixed(1) + "px");
    d.style.setProperty("--sbp", S + "px"); d.style.setProperty("--iz", String(1 / k)); d.style.setProperty("--vh", ((h - T - S) / k).toFixed(1) + "px"); d.style.setProperty("--pst", Math.max(i[0], 47) + "px");
  }
  fitMini();
  window.addEventListener("resize", fitMini);""" % (HOST, HOST)
rep('  fitScreen(true);\n  window.addEventListener("resize", function () { fitScreen(false); });', "  " + FIT)
rep('fetch("/4ai/glance", { cache: "no-store" })', 'fetch(HUB + "/4ai/glance", { cache: "no-store" })')
rep('function getJSON(u) { return fetch(u, {', 'function getJSON(u) { return fetch((String(u).charAt(0) === "/" ? HUB : "") + u, {')
if len(sys.argv) > 3 and sys.argv[3] == "preview":
    j = open(sys.argv[4], encoding="utf-8").read()
    pk_css = re.search(r"const PK_CSS = `(.*?)`;", j, re.S).group(1); pk_html = re.search(r"const PK_HTML = `(.*?)`;", j, re.S).group(1)
    rep("<title>4-AI 한눈에 — 피클 미니앱</title>", "<title>4-AI 한눈에 — 피클 미니앱 · 피클 메뉴 미리보기</title>")
    i = s.index("</style>"); s = s[:i] + pk_css + "\n" + s[i:]
    rep("</body>", pk_html + "\n</body>")
open(out, "w", encoding="utf-8").write(s)
print(len(s.encode()))
