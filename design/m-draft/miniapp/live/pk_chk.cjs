const { chromium } = require("playwright"); const fs = require("fs"); const S = __dirname, URLG = "https://pickle-fleet-hub.watersun79.workers.dev/4ai/glance";
const UA = "Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Mobile/15E148";
(async () => { const px = process.env.HTTPS_PROXY; const b = await chromium.launch(px ? { proxy: { server: px } } : {}); const rows = [];
  const cases = [["피클 앱(메뉴 아래 735)", 390, 735, 844], ["전체 화면 844", 390, 844, 844], ["SE 피클 앱(아래 557)", 375, 557, 667]];
  for (const [nm, w, h, sh] of cases) for (const [file, mode] of [["m-live.html", "worst"], ["m-live.html", "live"], ["m-live.html", "fail"], ["m-live-csp.html", "csp"], ["m-mini.html", "static"]]) {
    if (nm !== cases[0][0] && (mode === "csp" || mode === "live")) continue;
    const c = await b.newContext({ viewport: { width: w, height: h }, screen: { width: w, height: sh }, isMobile: true, hasTouch: true, deviceScaleFactor: 1, userAgent: UA, ignoreHTTPSErrors: true });
    const p = await c.newPage(); const errs = []; p.on("pageerror", (e) => errs.push(String(e).slice(0, 60)));
    if (mode === "worst") await p.route(URLG, (r) => { const g = JSON.parse(fs.readFileSync(S + "/glance_worst.json")); g.at = new Date().toISOString(); r.fulfill({ status: 200, contentType: "application/json", headers: { "access-control-allow-origin": "*" }, body: JSON.stringify(g) }); });
    if (mode === "fail") await p.route(URLG + "*", (r) => r.abort());
    await p.goto("file://" + S + "/" + file); await p.waitForTimeout(mode === "live" || mode === "csp" || mode === "fail" ? 5000 : 800);
    const r = await p.evaluate(() => { const z = Math.round, g = (s) => document.querySelector(s).getBoundingClientRect(); const res = g("#res"), bar = g(".cbar"), hd = g("header"), dg = document.getElementById("diag");
      return { k: document.documentElement.getAttribute("data-fit"), hdr: z(hd.top), gap: z(bar.top - res.bottom), barBot: z(bar.bottom), scroll: document.scrollingElement.scrollHeight > innerHeight + 1, ptx: (document.getElementById("ptx") || {}).textContent || "", diag: dg ? dg.textContent.split("\n").slice(1, 6).join(" ; ") : "" }; });
    rows.push({ nm, mode, ...r, errs: errs.join("|") });
    if (nm === cases[0][0] && (mode === "worst" || mode === "csp")) await p.screenshot({ path: `${S}/pk-${mode}.png` });
    await c.close(); }
  for (const r of rows) console.log(JSON.stringify(r)); await b.close(); })();
