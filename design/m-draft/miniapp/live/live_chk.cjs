const { chromium } = require("playwright"); const fs = require("fs");
const S = __dirname, URLG = "https://pickle-fleet-hub.watersun79.workers.dev/4ai/glance";
(async () => {
  const px = process.env.HTTPS_PROXY || process.env.https_proxy;
  const b = await chromium.launch(px ? { proxy: { server: px } } : {}); const rows = [];
  const L = [["iPhone 12 Pro", 390, 844, ""], ["iPhone SE", 375, 667, ""], ["iPhone 15 Pro Max", 430, 932, "?top=122&bottom=34"], ["Galaxy S9+", 320, 658, ""], ["Pixel 7", 412, 915, "?top=90"]];
  const UA = "Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Mobile/15E148";
  for (const [name, w, h, q] of L) for (const mode of ["worst", "sample", "live", "fail"]) {
    const c = await b.newContext({ viewport: { width: w, height: h }, screen: { width: w, height: h }, isMobile: true, hasTouch: true, deviceScaleFactor: 1, userAgent: name.startsWith("iPhone") ? UA : undefined, ignoreHTTPSErrors: true });
    const p = await c.newPage(); const errs = []; p.on("pageerror", (e) => errs.push(String(e)));
    if (mode === "worst" || mode === "sample") await p.route(URLG, (r) => { const g = JSON.parse(fs.readFileSync(S + "/glance_" + mode + ".json")); g.at = new Date().toISOString(); r.fulfill({ status: 200, contentType: "application/json", headers: { "access-control-allow-origin": "*" }, body: JSON.stringify(g) }); });
    if (mode === "fail") await p.route(URLG, (r) => r.abort());
    await p.goto("file://" + S + "/m-live.html" + q); await p.waitForTimeout(mode === "live" ? 4000 : 800);
    const r = await p.evaluate(() => { const z = Math.round, g = (s) => document.querySelector(s).getBoundingClientRect();
      const res = g("#res"), bar = g(".cbar"), hd = g("header"), err = document.getElementById("err");
      const clipL = [...document.querySelectorAll(".sc .v, .ai .nm, .ai .rs, .ai .pg *, .ov *, .hp *, .sg *, .tst *, .flow, .rv, .seg i")].filter((e) => e.scrollWidth > e.clientWidth + 1); const clip = clipL.map((e) => e.className || e.tagName).join(",");
      return { k: document.documentElement.getAttribute("data-fit"), hdr: z(hd.top), gap: z(bar.top - res.bottom), barH: z(bar.height), barBot: z(bar.bottom), scroll: document.scrollingElement.scrollHeight > innerHeight + 1, clip, ptx: document.getElementById("ptx").textContent, err: err.hidden ? "" : err.textContent, ai: [...document.querySelectorAll(".ai")].length };
    });
    rows.push({ name, mode, ...r, errs: errs.length });
    if (name === "iPhone 12 Pro") await p.screenshot({ path: `${S}/live-${mode}.png` });
    await c.close();
  }
  console.table(rows); await b.close();
})();
