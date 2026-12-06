// pickle-fleet-view — Render Free 웹서비스(사람이 보는 상태판)
// 하는 일: 허브(Cloudflare Worker)의 /status 를 읽어 카드 한 장으로 보여 준다. 저장소·DB·비밀 없음.
// 무료 인스턴스는 15분 무트래픽이면 자므로, Worker 크론이 5분마다 이 서비스를 ping 해 깨워 둔다.
import http from "node:http";

const PORT = process.env.PORT || 10000;
const HUB_URL = (process.env.HUB_URL || "").replace(/\/+$/, "");

async function fetch4ai() {
  if (!HUB_URL) return null;
  try {
    const ctrl = new AbortController();
    const t = setTimeout(() => ctrl.abort(), 8000);
    const r = await fetch(HUB_URL + "/4ai/state", { signal: ctrl.signal });
    clearTimeout(t);
    if (!r.ok) return null;
    return await r.json();
  } catch (e) {
    return null;
  }
}

async function fetchStatus() {
  if (!HUB_URL) return { error: "HUB_URL not set" };
  try {
    const ctrl = new AbortController();
    const t = setTimeout(() => ctrl.abort(), 8000);
    const r = await fetch(HUB_URL + "/status", { signal: ctrl.signal });
    clearTimeout(t);
    if (!r.ok) return { error: `hub HTTP ${r.status}` };
    return await r.json();
  } catch (e) {
    return { error: String(e).slice(0, 200) };
  }
}

const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));

function fourCard(st) {
  const pl = st.pipeline || {};
  const order = pl.order || ["chatgpt", "claude", "gemini", "pickle"];
  const turns = pl.turns || [];
  const byAgent = Object.fromEntries(turns.map((t) => [t.agent, t]));
  const chips = order.map((a, i) => {
    const t = byAgent[a] || {};
    const current = pl.current === a;
    const done = t.status === "handed_off" || t.status === "submitted" || t.status === "skipped";
    const bg = done ? "#34c759" : current ? "#ff9f0a" : "#d1d1d6";
    return `<span class="chip" style="border-color:${bg}">
      <span class="dot" style="background:${bg}"></span>${i + 1}. ${esc(a)}
      <span class="muted">${esc(t.status || "waiting")}</span></span>`;
  }).join(" ");
  const conf = (st.confirmed || []).slice(0, 3).map((c) =>
    `<li>${esc(c.text || c.key)} <span class="muted">(${esc((c.agents || []).join(","))})</span></li>`).join("");
  const rw = st.rl_4ai_reward;
  const reward = rw == null ? "-" : `${rw}/9`;
  const when = st.at ? esc(st.at) : "-";
  return `<div class="card">
  <h2>4-AI 협업 <span class="muted">1 ChatGPT → 2 Claude → 3 Gemini → 4 피클</span></h2>
  <div class="chips">${chips}</div>
  <div class="kv"><span class="muted">진행</span><span>${esc(pl.progress || "-")} · 현재 ${esc(pl.current || "완료")}</span></div>
  <div class="kv"><span class="muted">합의 점수</span><span>${st.consensus_score == null ? "-" : esc(st.consensus_score)}</span></div>
  <div class="kv"><span class="muted">강화학습 보상</span><span>${esc(reward)}</span></div>
  <div class="kv"><span class="muted">회차</span><span>${esc(st.round_id || "-")} · ${when}</span></div>
  ${conf ? `<ul class="conf">${conf}</ul>` : ""}
</div>`;
}

function page(status, four) {
  const nodes = status.nodes || {};
  const rows = Object.entries(nodes).map(([id, n]) => {
    const dot = n.ok ? "#34c759" : "#ff3b30";
    const age = n.age_s == null ? "-" : `${Math.floor(n.age_s / 60)}분 ${n.age_s % 60}초 전`;
    const mem = n.mem_used_mb && n.mem_total_mb ? `${n.mem_used_mb}/${n.mem_total_mb}MB` : "-";
    return `<tr>
      <td><span class="dot" style="background:${dot}"></span>${esc(id)}</td>
      <td>${esc(n.role || "-")}</td>
      <td>${n.cpu_pct ?? "-"}${n.cpu_pct != null ? "%" : ""}</td>
      <td>${esc(mem)}</td>
      <td>${n.disk_pct ?? "-"}${n.disk_pct != null ? "%" : ""}</td>
      <td>${n.tests_ok === true ? "통과" : n.tests_ok === false ? "실패" : "-"}</td>
      <td>${esc(n.head || "-")}</td>
      <td>${esc(age)}</td>
    </tr>`;
  }).join("");

  const render = status.render
    ? `${status.render.last_ok_age_s == null ? "기록 없음" : Math.floor(status.render.last_ok_age_s / 60) + "분 전 ping 성공"}`
    : "설정 안 됨";
  const when = status.now ? new Date(status.now * 1000).toLocaleString("ko-KR", { timeZone: "Asia/Seoul" }) : "-";

  return `<!doctype html><html lang="ko"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>PICKLE FLEET</title>
<style>
  :root{color-scheme:light}
  body{margin:0;padding:20px;background:#f2f2f7;font-family:-apple-system,BlinkMacSystemFont,"Segoe UI",Roboto,sans-serif;color:#1c1c1e}
  h1{font-size:20px;margin:0 0 4px}
  .sub{font-size:13px;color:#8e8e93;margin-bottom:16px}
  .card{background:#fff;border-radius:16px;padding:16px;box-shadow:0 1px 3px rgba(0,0,0,.08);margin-bottom:14px;overflow-x:auto}
  table{width:100%;border-collapse:collapse;font-size:13px}
  th{text-align:left;color:#8e8e93;font-weight:600;padding:6px 8px;white-space:nowrap}
  td{padding:8px;border-top:1px solid #f2f2f7;white-space:nowrap}
  .dot{display:inline-block;width:8px;height:8px;border-radius:50%;margin-right:6px}
  .kv{display:flex;justify-content:space-between;font-size:14px;padding:6px 0}
  .muted{color:#8e8e93}
  .err{color:#ff3b30;font-size:13px;word-break:break-all}
  h2{font-size:16px;margin:0 0 10px}
  h2 .muted{font-size:12px;font-weight:400}
  .chips{display:flex;flex-wrap:wrap;gap:8px;margin-bottom:8px}
  .chip{display:inline-flex;align-items:center;gap:6px;border:1px solid #d1d1d6;border-radius:999px;padding:4px 10px;font-size:13px}
  .conf{margin:8px 0 0 18px;padding:0;font-size:13px;line-height:1.5}
</style></head><body>
<h1>PICKLE FLEET</h1>
<div class="sub">오라클 1·2호기 · GitHub Actions 상태 중계</div>
${status.error ? `<div class="card err">허브 응답 오류: ${esc(status.error)}</div>` : ""}
<div class="card">
  <table>
    <tr><th>노드</th><th>역할</th><th>CPU</th><th>RAM</th><th>디스크</th><th>테스트</th><th>HEAD</th><th>마지막 수신</th></tr>
    ${rows || `<tr><td colspan="8" class="muted">아직 들어온 상태가 없습니다.</td></tr>`}
  </table>
</div>
${four ? fourCard(four) : `<div class="card"><div class="kv"><span class="muted">4-AI 협업</span><span>아직 상태 없음</span></div></div>`}
<div class="card">
  <div class="kv"><span class="muted">Render 깨우기</span><span>${esc(render)}</span></div>
  <div class="kv"><span class="muted">허브 시각(KST)</span><span>${esc(when)}</span></div>
  <div class="kv"><span class="muted">침묵 판정</span><span>${status.stale_after_s ? Math.floor(status.stale_after_s / 60) + "분" : "-"}</span></div>
</div>
</body></html>`;
}

http.createServer(async (req, res) => {
  if (req.url === "/health") {
    res.writeHead(200, { "content-type": "application/json" });
    return res.end(JSON.stringify({ ok: true, ts: Math.floor(Date.now() / 1000) }));
  }
  const [status, four] = await Promise.all([fetchStatus(), fetch4ai()]);
  res.writeHead(200, { "content-type": "text/html; charset=utf-8", "cache-control": "no-store" });
  res.end(page(status, four));
}).listen(PORT, "0.0.0.0", () => console.log(`fleet-view on ${PORT} hub=${HUB_URL || "(unset)"}`));
