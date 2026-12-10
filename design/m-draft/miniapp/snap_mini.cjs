// 피클 미니앱용 정적 화면: 기본 초안(36)을 폭 360px 로 그린 뒤 DOM 을 그대로 떠서
// 스크립트 · 시트 · 명령 칸 · 화살표를 빼고, 쓰는 CSS 만 남기고, 화면 맞춤 몇 줄만 붙인다.
const { chromium } = require("playwright"); const fs = require("fs");
(async () => {
  const src = process.argv[2], out = process.argv[3];
  const b = await chromium.launch();
  const c = await b.newContext({ viewport: { width: 360, height: 2000 }, isMobile: true, hasTouch: true });
  const p = await c.newPage(); await p.goto("file://" + src); await p.waitForSelector(".ai"); await p.waitForTimeout(400);
  const r = await p.evaluate(() => {
    const d = document;
    d.documentElement.style.zoom = ""; d.documentElement.removeAttribute("data-fit");
    // 기능 없는 화면: 명령 칸 · 시트 · 음성 · 표 · 오류 · 초안 표시 · 화살표 빼기
    ["#cmp", "#vc", "#sheet", "#tog", "#more", "#err", ".draftnote", "#ago", "script", "noscript", "template"].forEach((s) => d.querySelectorAll(s).forEach((e) => e.remove()));
    d.querySelectorAll(".chev").forEach((e) => e.remove());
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
    const H = Math.ceil(d.getElementById("res").getBoundingClientRect().bottom) + 8; // 맨 아래 카드 + 아래 여백 8
    let css = []; for (const sh of d.styleSheets) css = css.concat(keep(sh.cssRules));
    d.querySelectorAll("style").forEach((e) => e.remove());
    return { css: css.join("\n"), body: d.body.innerHTML.replace(/<!--[\s\S]*?-->/g, "").replace(/\n\s*/g, "\n").trim(), H };
  });
  await b.close();
  const fit = `(function(){var W=360,H=${r.H},d=document.documentElement,q=/[?&]top=(\\d+)/.exec(location.search);if(q)d.style.setProperty("--sat",q[1]+"px");
function ins(){var e=document.createElement("div");e.style.cssText="position:fixed;visibility:hidden;padding:var(--sat) 0 var(--sab)";d.appendChild(e);var s=getComputedStyle(e),v=(parseFloat(s.paddingTop)||0)+(parseFloat(s.paddingBottom)||0);e.remove();return v}
function fit(){var w=innerWidth,h=innerHeight;if(!w||!h)return;var k=Math.max(.7,Math.min(1.3,w/W,h/(H+ins())));d.style.zoom=String(Math.round(k*1000)/1000)}
fit();addEventListener("resize",fit)})();`;
  const html = `<!DOCTYPE html>
<html lang="ko">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1, viewport-fit=cover">
<meta name="color-scheme" content="light dark">
<title>4-AI 대시보드 — 피클 미니앱용(기능 없음)</title>
<style>
${r.css}
body{padding:calc(var(--sat) + 8px) 12px calc(var(--sab) + 8px)}
</style>
</head>
<body>
${r.body}
<script>${fit}</script>
</body>
</html>
`;
  fs.writeFileSync(out, html);
  console.log(JSON.stringify({ H: r.H, bytes: Buffer.byteLength(html) }));
})();
