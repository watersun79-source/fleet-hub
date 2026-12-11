const { chromium } = require("playwright"); const S = __dirname;
const UA = "Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Mobile/15E148";
(async () => { const b = await chromium.launch(); 
  for (const [nm, port] of [["백엔드 정상", 5051], ["백엔드가 허브 못 닿음", 5052]]) {
    const c = await b.newContext({ viewport: { width: 390, height: 735 }, screen: { width: 390, height: 844 }, isMobile: true, hasTouch: true, userAgent: UA, deviceScaleFactor: 2 });
    const p = await c.newPage(); const errs = [], reqs = []; p.on("pageerror", (e) => errs.push(String(e))); p.on("request", (r) => reqs.push(r.url().replace(/^https?:\/\/[^/]+/, "")));
    // 피클처럼 CSP 로 바깥 주소를 막는다(같은 곳만)
    await p.route("**/", async (r) => { const res = await r.fetch(); r.fulfill({ response: res, headers: { ...res.headers(), "content-security-policy": "default-src 'self' 'unsafe-inline'; connect-src 'self'" } }); });
    await p.goto(`http://127.0.0.1:${port}/?api=1`); await p.waitForTimeout(5000);
    const r = await p.evaluate(() => ({ ptx: document.getElementById("ptx").textContent, ai: document.querySelectorAll(".ai").length, hdr: Math.round(document.querySelector("header").getBoundingClientRect().top), barBot: Math.round(document.querySelector(".cbar").getBoundingClientRect().bottom), diag: (document.getElementById("diag") || {}).textContent || "" }));
    console.log(nm, JSON.stringify({ ...r, diag: r.diag.split("\n").slice(1, 4).join(" ; "), reqs: [...new Set(reqs)].join(" "), errs: errs.length }));
    await p.screenshot({ path: `${S}/api-${port}.png` }); await c.close(); }
  await b.close(); })();
