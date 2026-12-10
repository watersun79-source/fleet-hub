// 여러 폰 크기로 m-draft.html(또는 인자로 준 파일)을 열어 본다: 첫 화면이 한 장에 드는지 · 시트 다섯이 드는지 · 칩 · 상태 줄 글자가 잘리는지.
// 새 폰이 생기면 LIST 에 Playwright 기기 이름을 더한다. 실행: node design/m-draft/check-devices.cjs
const { chromium, devices } = require("playwright");
const LIST = ["iPhone 12 Pro", "iPhone SE (3rd gen)", "iPhone 15", "iPhone 15 Pro Max", "Galaxy S24", "Galaxy S8", "Pixel 7", "Galaxy S9+"];
(async () => {
  const b = await chromium.launch(); const out = [];
  for (const name of LIST) {
    const ctx = await b.newContext({ ...devices[name], deviceScaleFactor: 2, colorScheme: "light" });
    const p = await ctx.newPage(); const errs = []; p.on("pageerror", (e) => errs.push(String(e)));
    await p.goto("file://" + require("path").resolve(process.argv[2] || require("path").join(__dirname, "m-draft.html"))); await p.waitForSelector(".ai"); await p.waitForTimeout(300);
    const m = await p.evaluate(() => {
      const t = document.querySelector("#tcell").getBoundingClientRect(), s = document.querySelector(".sum").getBoundingClientRect();
      const probe = document.elementFromPoint(window.innerWidth - 30, Math.min(window.innerHeight - 2, t.bottom - 4));
      return { w: innerWidth, h: innerHeight, k: document.documentElement.getAttribute("data-fit") || "1", bottom: Math.round(t.bottom),
               sumW: Math.round(s.width), probe: probe ? (probe.closest("#tcell") ? "tcell" : probe.tagName) : null,
               chipClip: [...document.querySelectorAll(".sc span")].some((e) => e.scrollWidth > e.clientWidth + 1),
               hscroll: document.documentElement.scrollWidth > innerWidth + 1,
               pgClip: [...document.querySelectorAll(".ai .pg, .ai .pg *, .sc, .sc *, .ov, .ov *, #ago, .steps i, .srvst, .lg, .lg *")].filter((e) => e.scrollWidth > e.clientWidth + 1).map((e) => e.className || e.tagName).slice(0, 3).join("|") || "-" };
    });
    const fits = [];
    for (const sel of [".ai >> nth=2", "#job", "#res", "#srvs", "#tcell"]) {
      await p.click(sel); await p.waitForSelector("dialog[open]"); await p.waitForTimeout(500);
      fits.push(await p.evaluate(() => { const s = document.getElementById("sbody"), d = document.querySelector("dialog[open]").getBoundingClientRect();
        return (s ? s.scrollHeight <= s.clientHeight + 1 : true) && d.bottom <= innerHeight + 1 && d.top >= 0; }));
      await p.click("#sdone"); await p.waitForTimeout(250);
    }
    
    out.push({ name, ...m, fitsScreen: m.bottom <= m.h, sheets: fits.every(Boolean) ? "ok" : fits.join(","), errs: errs.length });
    await ctx.close();
  }
  console.table(out); await b.close();
})();
