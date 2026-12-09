// pickle-fleet-view — Render Free 웹서비스(사람이 보는 상태판)
// 하는 일: 허브(Cloudflare Worker)의 /status 를 읽어 카드 한 장으로 보여 준다. 저장소·DB·비밀 없음.
// 사용량 카드(2026-12-10): 모든 AI 무료 한도 · 서버 — Worker /usage 가 있으면 그것(피클 앱 % 포함), 없으면 /4ai/state 의 usage.
// 무료 인스턴스는 15분 무트래픽이면 자므로, Worker 크론이 5분마다 이 서비스를 ping 해 깨워 둔다.
import http from "node:http";
import { pathToFileURL } from "node:url";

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

// /usage 는 Worker 새 코드에만 있다 — 404 · 오류면 null(상태의 usage 로 그린다)
async function fetchUsage() {
  if (!HUB_URL) return null;
  try {
    const ctrl = new AbortController();
    const t = setTimeout(() => ctrl.abort(), 8000);
    const r = await fetch(HUB_URL + "/usage", { signal: ctrl.signal });
    clearTimeout(t);
    if (!r.ok) return null;
    const j = await r.json();
    return j && Array.isArray(j.ai) ? j : null;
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

const WHO = { chatgpt: "ChatGPT", claude: "Claude", gemini: "Gemini", pickle: "피클", cloudflare: "Cloudflare",
  github: "GitHub", neon: "Neon", kaggle: "Kaggle", colab: "Colab", oracle: "오라클", other: "기타" };
const WINDOW = { day_utc: "하루", day_pt: "하루", day_kst: "하루", day_kst_04: "하루", week_utc: "주", month_utc: "달", self: "스스로 알림",
  "7d": "최근 7일" };
const kst = (iso) => (iso ? String(iso).slice(5, 16).replace("T", " ") : "-");

// 사용량 카드 — usage: Worker /usage 응답 또는 상태의 usage(같은 ai · hot · server 모양)
export function usageCard(usage) {
  if (!usage || !Array.isArray(usage.ai) || !usage.ai.length) {
    return `<div class="card"><h2>사용량 <span class="muted">모든 AI · 서버</span></h2>
  <div class="muted">허브가 아직 사용량을 올리지 않았다</div></div>`;
  }
  const at = usage.at ? Date.parse(usage.at) : NaN;
  const age = Number.isFinite(usage.age_s) ? usage.age_s : Number.isFinite(at) ? Math.max(0, Math.round((Date.now() - at) / 1000)) : null;
  const ageTxt = age == null ? "" : age < 3600 ? `${Math.floor(age / 60)}분 전` : `${Math.floor(age / 3600)}시간 전`;
  const hot = (usage.hot || []).slice(0, 8).map((h) =>
    `<span class="chip" style="border-color:#ff9f0a"><span class="dot" style="background:#ff9f0a"></span>${esc(h)}</span>`).join(" ");
  const tracked = usage.ai.filter((i) => i.tracked && Number(i.limit) > 0)
    .sort((a, b) => (Number(b.pct) || 0) - (Number(a.pct) || 0));
  const rows = tracked.map((i) => {
    const pct = Math.max(0, Math.min(100, Number(i.pct) || 0));
    const col = i.state === "resting" || i.state === "red" || pct >= 95 ? "#ff3b30" : pct >= 70 ? "#ff9f0a" : "#34c759";
    const fig = i.source === "self" ? `${pct}%` : `${esc(i.used)}/${esc(i.limit)}`;
    const wins = Array.isArray(i.windows) && i.windows.length
      ? " · " + i.windows.map((w) => `${esc(w.name)} ${esc(w.pct)}%${w.resets_at ? `(${esc(kst(w.resets_at))})` : ""}`).join(" · ") : "";
    const when = i.source === "self" ? `알림 ${esc(String(i.reported_at || "").slice(11, 16))}${wins}` : `${esc(WINDOW[i.window] || i.window || "")}`;
    return `<div class="urow">
    <div class="kv"><span><b>${esc(WHO[i.who] || i.who)}</b> <span class="muted">${esc(i.label || i.id)}</span></span>
      <span>${fig} · ${pct}%${i.state === "resting" ? " 쉼" : ""}</span></div>
    <div class="bar"><div style="width:${pct}%;background:${col}"></div></div>
    <div class="muted small">${when} · 초기화 ${esc(kst(i.resets_at))}</div>
  </div>`;
  }).join("");
  const rest = usage.ai.filter((i) => !(i.tracked && Number(i.limit) > 0));
  // 허브 상태에는 피클 앱 칸이 없다(Worker 가 붙인다) — 새 Worker 전에도 초기화 시각은 보이게
  if (!usage.ai.some((i) => i.who === "pickle")) rest.unshift({ who: "pickle", label: "피클 앱 하루 사용량", why: "04:00 KST 초기화" });
  const untracked = rest.map((i) => {
    const bits = [];
    if (i.who === "pickle" && i.resets_at) bits.push(`초기화 ${String(i.resets_at).slice(11, 16)}`);
    if (i.why) bits.push(i.why);
    return `${esc(i.label || i.id)}${bits.length ? ` (${esc(bits.join(" · "))})` : ""}`;
  }).join(" · ");
  const s = usage.server || {};
  const srv = [["메모리", s.mem_pct, "%"], ["스왑", s.swap_pct, "%"], ["디스크", s.disk_pct, "%"], ["CPU steal", s.steal_pct, "%"],
    ["load", s.load1, ""], ["가동", s.uptime_d, "일"]]
    .filter((x) => typeof x[1] === "number").map((x) => `${x[0]} <b>${esc(x[1])}${x[2]}</b>`).join(" · ");
  const nodes = usage.nodes && typeof usage.nodes === "object" ? Object.entries(usage.nodes)
    .map(([id, n]) => `${esc(id)} 메모리 ${n.mem_pct ?? "-"}% · 디스크 ${n.disk_pct ?? "-"}%`).join(" / ") : "";
  return `<div class="card">
  <h2>사용량 <span class="muted">모든 AI · 서버 · 허브 기록 ${esc(ageTxt || "-")}${usage.node ? " · " + esc(usage.node) : ""}</span></h2>
  ${hot ? `<div class="chips">${hot}</div>` : `<div class="kv"><span class="muted">70% 넘은 것</span><span>없음</span></div>`}
  ${rows || `<div class="muted">센 항목이 없다</div>`}
  ${srv ? `<div class="kv"><span class="muted">허브 서버</span><span>${srv}</span></div>` : ""}
  ${nodes ? `<div class="kv"><span class="muted">호기</span><span>${nodes}</span></div>` : ""}
  ${untracked ? `<div class="muted small" style="margin-top:6px">미측정(0 아님): ${untracked}</div>` : ""}
</div>`;
}

export function page(status, four, usage) {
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
  .urow{padding:6px 0;border-top:1px solid #f2f2f7}
  .urow .kv{padding:2px 0;gap:8px}
  .bar{background:#e5e5ea;border-radius:4px;height:8px;margin:4px 0}
  .bar div{height:8px;border-radius:4px}
  .small{font-size:12px;line-height:1.5}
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
${usageCard(usage || (four && four.usage))}
<div class="card">
  <div class="kv"><span class="muted">Render 깨우기</span><span>${esc(render)}</span></div>
  <div class="kv"><span class="muted">허브 시각(KST)</span><span>${esc(when)}</span></div>
  <div class="kv"><span class="muted">침묵 판정</span><span>${status.stale_after_s ? Math.floor(status.stale_after_s / 60) + "분" : "-"}</span></div>
</div>
</body></html>`;
}

export const server = http.createServer(async (req, res) => {
  if (req.url === "/health") {
    res.writeHead(200, { "content-type": "application/json" });
    return res.end(JSON.stringify({ ok: true, ts: Math.floor(Date.now() / 1000) }));
  }
  const [status, four, usage] = await Promise.all([fetchStatus(), fetch4ai(), fetchUsage()]);
  res.writeHead(200, { "content-type": "text/html; charset=utf-8", "cache-control": "no-store" });
  res.end(page(status, four, usage));
});
if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  server.listen(PORT, "0.0.0.0", () => console.log(`fleet-view on ${PORT} hub=${HUB_URL || "(unset)"}`));
}
