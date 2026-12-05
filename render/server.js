// pickle-fleet-view — Render Free 웹서비스(사람이 보는 상태판)
// 하는 일: 허브(Cloudflare Worker)의 /status 를 읽어 카드 한 장으로 보여 준다. 저장소·DB·비밀 없음.
// 무료 인스턴스는 15분 무트래픽이면 자므로, Worker 크론이 5분마다 이 서비스를 ping 해 깨워 둔다.
import http from "node:http";

const PORT = process.env.PORT || 10000;
const HUB_URL = (process.env.HUB_URL || "").replace(/\/+$/, "");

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

function page(status) {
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
  const status = await fetchStatus();
  res.writeHead(200, { "content-type": "text/html; charset=utf-8", "cache-control": "no-store" });
  res.end(page(status));
}).listen(PORT, "0.0.0.0", () => console.log(`fleet-view on ${PORT} hub=${HUB_URL || "(unset)"}`));
