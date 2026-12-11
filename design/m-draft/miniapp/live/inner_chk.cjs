const { chromium } = require("playwright"); const fs = require("fs"); const S = __dirname, URLG = "https://pickle-fleet-hub.watersun79.workers.dev/4ai/glance";
const UA = "Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Mobile/15E148";
(async () => { const px = process.env.HTTPS_PROXY; const b = await chromium.launch(px ? { proxy: { server: px } } : {});
  for (const [nm, w, h, sh] of [["피클 앱 12 Pro", 390, 735, 844], ["SE", 375, 667, 667], ["Pixel 7", 412, 915, 915]]) for (const mode of ["worst", "sample", "live", "mixed"]) {
    const c = await b.newContext({ viewport: { width: w, height: h }, screen: { width: w, height: sh }, isMobile: true, hasTouch: true, userAgent: nm === "Pixel 7" ? undefined : UA, ignoreHTTPSErrors: true });
    const p = await c.newPage(); const errs = []; p.on("pageerror", (e) => errs.push(String(e)));
    if (mode !== "live") await p.route(URLG, (r) => { const g = JSON.parse(fs.readFileSync(S + "/glance_" + (mode === "mixed" ? "worst" : mode) + ".json")); g.at = new Date().toISOString();
      if (mode === "mixed") { g.ais[0].job = "이번 회차 기다림"; g.ais[0].more = null; g.ais[3].job = "검증: 짧은 일"; g.ais[3].more = null; }
      r.fulfill({ status: 200, contentType: "application/json", headers: { "access-control-allow-origin": "*" }, body: JSON.stringify(g) }); });
    await p.goto("file://" + S + "/m-live.html"); await p.waitForTimeout(mode === "live" ? 4000 : 900);
    const r = await p.evaluate(() => { const z = (v) => Math.round(v), R = (e) => e.getBoundingClientRect();
      const ai = [...document.querySelectorAll("#ais .ai")].map((c) => z(R(c).bottom - R(c.querySelector(".pg")).bottom) + "/" + c.querySelector(".ln.wk").style.webkitLineClamp);
      const tile = ["srvs", "tcell"].map((id) => { const c = document.getElementById(id), l = c.lastElementChild; return z(R(c).bottom - R(l).bottom); });
      return { k: document.documentElement.getAttribute("data-fit"), ai: ai.join(" "), tile: tile.join(" "), gap: z(R(document.querySelector(".cbar")).top - R(document.getElementById("res")).bottom), scroll: document.scrollingElement.scrollHeight > innerHeight + 1 }; });
    console.log(nm, mode, JSON.stringify(r), errs.length);
    if (nm === "피클 앱 12 Pro") await p.screenshot({ path: `${S}/inner-${mode}.png` });
    await c.close(); }
  await b.close(); })();
