// 피클 미니앱용 정적 화면: 기본 초안(36)을 폭 360px 로 그린 뒤 DOM 을 그대로 떠서
// 스크립트 · 시트 · 명령 칸 · 화살표를 빼고, 쓰는 CSS 만 남기고, 화면 맞춤 몇 줄만 붙인다.
const { chromium } = require("playwright"); const fs = require("fs");
(async () => {
  const src = process.argv[2], out = process.argv[3], preview = process.argv[4] === "preview";
  const b = await chromium.launch();
  const c = await b.newContext({ viewport: { width: 360, height: 2000 }, isMobile: true, hasTouch: true });
  const p = await c.newPage(); await p.goto("file://" + src); await p.waitForSelector(".ai"); await p.waitForTimeout(400);
  // 아래 입력 칸 키우기(2026-12-11 사용자: "아래 채팅창 좀더 키워") — 46 → 58px, 단추 40 → 50px, 글자 16 → 18px
  await p.addStyleTag({ content: ".cbar{min-height:52px;gap:4px;padding:4px 5px 4px 4px;border-radius:26px}.cb{width:44px;height:44px}.cb svg{width:26px;height:26px}.cb.plus svg{width:28px;height:28px}" });
  const r = await p.evaluate(() => {
    const d = document;
    d.documentElement.style.zoom = ""; d.documentElement.removeAttribute("data-fit");
    // 기능 없는 화면: 명령 칸 · 시트 · 음성 · 표 · 오류 · 초안 표시 · 화살표 빼기
    ["#cpm", "#cmsg", "#vc", "#sheet", "#tog", "#more", "#err", ".draftnote", "#ago", "script", "noscript", "template"].forEach((s) => d.querySelectorAll(s).forEach((e) => e.remove()));
    d.querySelectorAll(".chev").forEach((e) => e.remove());
    // 명령 칸은 모양만(입력 · 버튼 기능 없음): textarea → 안내 글
    const ta = d.getElementById("cin"); if (ta) { const ph = d.createElement("span"); ph.className = "cph"; ph.textContent = ta.getAttribute("placeholder") || "4-AI에게 한 번에…"; ta.replaceWith(ph); }
    d.querySelectorAll("dialog,[hidden]").forEach((e) => e.remove());
    // 누르는 것처럼 보이지 않게 button → div (이름 · 역할 글은 그대로)
    d.querySelectorAll("button").forEach((bt) => { const v = d.createElement("div"); for (const a of bt.attributes) if (!/^(type|aria-expanded|aria-controls|aria-haspopup|disabled)$/.test(a.name)) v.setAttribute(a.name, a.value); while (bt.firstChild) v.appendChild(bt.firstChild); bt.replaceWith(v); });
    d.querySelectorAll(".tap").forEach((e) => e.classList.remove("tap"));
    d.querySelectorAll("[tabindex]").forEach((e) => e.removeAttribute("tabindex"));
    // 쓰는 CSS 만 남기기(밝음 · 어두움 둘 다)
    const used = (sel) => { try { const s = sel.replace(/::?(before|after|placeholder|marker|selection|-webkit-[a-z-]+)/g, "").replace(/:(hover|active|focus|focus-visible|focus-within|visited|checked|disabled|empty|not\([^)]*\))/g, "").trim(); return !s || !!d.querySelector(s); } catch (e) { return true; } };
    const keep = (rules) => { const o = []; for (const ru of rules) {
      if (ru.type === 1) { const sels = ru.selectorText.split(",").filter((x) => /^(:root|html|body|\*)/.test(x.trim()) || used(x.trim())); if (sels.length) o.push(sels.join(",") + "{" + ru.style.cssText + "}"); }
      else if (ru.type === 4) { const inner = keep(ru.cssRules); if (inner.length) o.push("@media " + ru.media.mediaText + "{" + inner.join("") + "}"); }
      else if (ru.type === 7) { if (d.documentElement.outerHTML.indexOf(ru.name) >= 0) o.push(ru.cssText); }
      else o.push(ru.cssText); } return o; };
    const H = Math.ceil(d.getElementById("res").getBoundingClientRect().bottom) + 8; // 맨 위 여백 8 + 카드들 + 아래 여백 8
    const B = Math.ceil(d.getElementById("cmp").getBoundingClientRect().height); // 명령 칸(홈 막대 자리 빼고)
    let css = []; for (const sh of d.styleSheets) css = css.concat(keep(sh.cssRules));
    d.querySelectorAll("style").forEach((e) => e.remove());
    return { B, css: css.join("\n"), body: d.body.innerHTML.replace(/<!--[\s\S]*?-->/g, "").replace(/\n\s*/g, "\n").trim(), H };
  });
  await b.close();
  // 피클 앱 위 메뉴(미리보기 전용 — 피클에 넣는 m-mini.html 에는 없다): 왼쪽 ≡ · 가운데 캐릭터 · 오른쪽 …
  const PK_CSS = `.pk{position:fixed;left:0;right:0;top:0;z-index:9;zoom:var(--iz,1);height:calc(var(--pst,47px) + 63px);pointer-events:none;background:linear-gradient(to bottom,var(--bg) 82%,transparent)}
.pk .pb{position:absolute;top:calc(var(--pst,47px) + 6px);width:44px;height:44px;border-radius:50%;display:grid;place-items:center;background:rgba(120,120,128,.12);color:var(--ink)}
.pk .pb svg{width:20px;height:20px;fill:none;stroke:currentColor;stroke-width:2.2;stroke-linecap:round}
.pk .pl{left:16px}.pk .pr{right:16px}.pk .pr svg{fill:currentColor;stroke:none}
.pk .pc{left:50%;margin-left:-22px;background:var(--card);box-shadow:0 1px 6px rgba(0,0,0,.12)}
.pk .mo{width:30px;height:25px;border-radius:9px;background:linear-gradient(180deg,#5cb8ff,#2f86f0);display:flex;align-items:center;justify-content:center;gap:5px;box-shadow:inset 0 -2px 3px rgba(0,0,0,.12)}
.pk .mo i{display:block;width:5px;height:9px;border-radius:3px;background:#111;box-shadow:inset 1px 1px 0 rgba(255,255,255,.55)}`;
  const PK_HTML = `<div class="pk" aria-hidden="true"><span class="pb pl"><svg viewBox="0 0 20 20"><path d="M4 7h12M4 13h12"/></svg></span><span class="pb pc"><span class="mo"><i></i><i></i></span></span><span class="pb pr"><svg viewBox="0 0 20 20"><circle cx="4" cy="10" r="1.9"/><circle cx="10" cy="10" r="1.9"/><circle cx="16" cy="10" r="1.9"/></svg></span></div>`;
  const fit = `(function(){var W=360,C=${r.H},B=${r.B},d=document.documentElement,q=location.search;
function p(n){var m=new RegExp("[?&]"+n+"=([0-9]+)").exec(q);return m?+m[1]:null}
function ins(){var e=document.createElement("div");e.style.cssText="position:fixed;visibility:hidden;padding:env(safe-area-inset-top,0px) 0 env(safe-area-inset-bottom,0px)";d.appendChild(e);var s=getComputedStyle(e),r=[parseFloat(s.paddingTop)||0,parseFloat(s.paddingBottom)||0];e.remove();return r}
function fit(){d.style.zoom="";var w=innerWidth,h=innerHeight;if(!w||!h)return;var i=ins(),T=p("top"),S=p("bottom");if(T===null)T=h>=screen.height-2?Math.max(i[0],47)+63:i[0];if(S===null){S=i[1];if(!S&&/iPhone/.test(navigator.userAgent)&&screen.height>=812)S=34}
var k=Math.round(Math.max(.65,Math.min(1.3,w/W,(h-T-S-B)/C))*1000)/1000;d.style.zoom=String(k);d.style.setProperty("--top",(T/k).toFixed(1)+"px");d.style.setProperty("--rb",((S+B)/k).toFixed(1)+"px");d.style.setProperty("--sbp",S+"px");d.style.setProperty("--iz",String(1/k));d.style.setProperty("--pst",Math.max(i[0],47)+"px")}
fit();addEventListener("resize",fit)})();`;
  const html = `<!DOCTYPE html>
<html lang="ko">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1, viewport-fit=cover">
<meta name="color-scheme" content="light dark">
<title>4-AI 대시보드 — 피클 미니앱 전체 화면(기능 없음)${preview ? " · 피클 메뉴 미리보기" : ""}</title>
<style>
${r.css}
/* 피클 미니앱 전체 화면: 위 = 피클 메뉴 자리(--top), 아래 = 명령 칸 + 홈 막대 자리(--bot) — 값은 아래 스크립트가 확대 비율에 맞춰 넣는다 */
body{padding:calc(var(--top,0px) + 8px) 12px calc(var(--rb,${r.B}px) + 2px)} /* 결론 카드 아래 6 + 2 = 8px 띄움 */
.cmp{zoom:var(--iz,1);padding-bottom:calc(var(--sbp,0px) + 4px)} /* 입력 칸은 늘 실제 크기 */
${preview ? PK_CSS : ""}
.cbar .cph{flex:1;min-width:0;padding:0 6px;font:17px/1.3 -apple-system,system-ui,sans-serif;font-size:clamp(13px,calc(6.5vw - 7.5px),17px);color:var(--ink2);white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
</style>
</head>
<body>
${r.body}${preview ? PK_HTML : ""}
<script>${fit}</script>
</body>
</html>
`;
  fs.writeFileSync(out, html);
  console.log(JSON.stringify({ H: r.H, bytes: Buffer.byteLength(html) }));
})();
