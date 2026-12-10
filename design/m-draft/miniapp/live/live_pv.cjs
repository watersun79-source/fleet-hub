const { chromium } = require("playwright"); const fs = require("fs"); const S = __dirname;
(async () => { const px = process.env.HTTPS_PROXY; const b = await chromium.launch(px ? { proxy: { server: px } } : {});
  const UA = "Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Mobile/15E148";
  for (const [mode, cs, out] of [["live", "light", "live-pv-light.png"], ["live", "dark", "live-pv-dark.png"], ["worst", "light", "live-pv-worst.png"]]) {
    const c = await b.newContext({ viewport: { width: 390, height: 844 }, screen: { width: 390, height: 844 }, isMobile: true, hasTouch: true, deviceScaleFactor: 2, userAgent: UA, colorScheme: cs, ignoreHTTPSErrors: true });
    const p = await c.newPage(); const errs = []; p.on("pageerror", (e) => errs.push(String(e)));
    if (mode === "worst") await p.route("https://pickle-fleet-hub.watersun79.workers.dev/4ai/glance", (r) => { const g = JSON.parse(fs.readFileSync(S + "/glance_worst.json")); g.at = new Date().toISOString(); r.fulfill({ status: 200, contentType: "application/json", headers: { "access-control-allow-origin": "*" }, body: JSON.stringify(g) }); });
    await p.goto("file://" + S + "/m-live-preview.html"); await p.waitForTimeout(mode === "live" ? 4000 : 800);
    console.log(out, JSON.stringify(await p.evaluate(() => ({ k: document.documentElement.getAttribute("data-fit"), hdr: Math.round(document.querySelector("header").getBoundingClientRect().top), menuBot: Math.round(document.querySelector(".pk").getBoundingClientRect().bottom), ptx: document.getElementById("ptx").textContent }))), errs.length);
    await p.screenshot({ path: S + "/" + out }); await c.close(); }
  await b.close(); })();
