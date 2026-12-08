// 로컬 검증: KV/DB 를 흉내 내고 워커의 fetch/scheduled 를 그대로 돌린다.
// 실행: node test/local.test.mjs
import worker from "../src/index.js";

function makeKV() {
  const m = new Map();
  return {
    _m: m,
    async get(k) { return m.has(k) ? m.get(k) : null; },
    async put(k, v) { m.set(k, String(v)); },
    async delete(k) { m.delete(k); },
    _writes() { return m.size; },
  };
}

const env = { FLEET_KV: makeKV(), HUB_TOKEN: "test-token-123", RENDER_URL: "" };
let pass = 0, fail = 0;
function check(name, cond, extra = "") {
  if (cond) { pass++; console.log(`ok   ${name}`); }
  else { fail++; console.log(`FAIL ${name} ${extra}`); }
}

const base = "https://hub.test";

// 1) 기본 응답
let r = await worker.fetch(new Request(base + "/"), env);
check("GET / 200", r.status === 200);
r = await worker.fetch(new Request(base + "/health"), env);
let j = await r.json();
check("GET /health ok", r.status === 200 && j.ok === true);

// 2) 인증 없는 push 는 거절
r = await worker.fetch(new Request(base + "/push", { method: "POST", body: "{}" }), env);
check("POST /push without token -> 401", r.status === 401, `got ${r.status}`);

// 3) 틀린 토큰 거절
r = await worker.fetch(new Request(base + "/push", {
  method: "POST", headers: { authorization: "Bearer wrong-token-xx" }, body: "{}",
}), env);
check("POST /push wrong token -> 401", r.status === 401, `got ${r.status}`);

// 4) 정상 push + 화이트리스트 밖 필드 제거
r = await worker.fetch(new Request(base + "/push", {
  method: "POST",
  headers: { authorization: "Bearer test-token-123", "content-type": "application/json" },
  body: JSON.stringify({
    id: "h1", role: "oracle-1", cpu_pct: 93.4, mem_used_mb: 402, mem_total_mb: 960,
    workers_ok: true, tests_ok: true, head: "2b22c15", sync_age_s: 61,
    email: "should-be-dropped", phone: "010-0000-0000",
    "4ai_turn": "claude", "4ai_progress": "2/4", "4ai_reward": 8.1, "4ai_round": "r4-x",
  }),
}), env);
j = await r.json();
check("POST /push ok", r.status === 200 && j.ok === true, JSON.stringify(j));
const stored = JSON.parse(env.FLEET_KV._m.get("node:h1"));
check("화이트리스트 밖 필드 제거", stored.email === undefined && stored.phone === undefined, JSON.stringify(stored));
check("허용 필드 보존", stored.cpu_pct === 93.4 && stored.head === "2b22c15");
check("4ai 미러 필드 보존", stored["4ai_turn"] === "claude" && stored["4ai_reward"] === 8.1, JSON.stringify(stored));

// 5) 두 번째 노드 + 잘못된 id 거절
r = await worker.fetch(new Request(base + "/push", {
  method: "POST", headers: { authorization: "Bearer test-token-123" },
  body: JSON.stringify({ id: "h2", role: "oracle-2", cpu_pct: 41 }),
}), env);
check("POST /push h2", r.status === 200);
r = await worker.fetch(new Request(base + "/push", {
  method: "POST", headers: { authorization: "Bearer test-token-123" },
  body: JSON.stringify({ id: "BAD ID!", cpu_pct: 1 }),
}), env);
check("잘못된 id 거절", r.status === 400, `got ${r.status}`);

// 6) 본문 상한
r = await worker.fetch(new Request(base + "/push", {
  method: "POST", headers: { authorization: "Bearer test-token-123" },
  body: JSON.stringify({ id: "h1", note: "x".repeat(5000) }),
}), env);
check("큰 본문 거절", r.status === 413, `got ${r.status}`);

// 7) /status 집계
r = await worker.fetch(new Request(base + "/status"), env);
j = await r.json();
check("/status 두 노드", Object.keys(j.nodes).length === 2, JSON.stringify(Object.keys(j.nodes || {})));
check("/status ok=true", j.nodes.h1.ok === true && typeof j.nodes.h1.age_s === "number");
check("/status render 없음(RENDER_URL 미설정)", j.render === null);

// 8) 오래된 노드는 침묵 처리
const old = JSON.parse(env.FLEET_KV._m.get("node:h2"));
old.recv_ts = Math.floor(Date.now() / 1000) - 3600;
env.FLEET_KV._m.set("node:h2", JSON.stringify(old));
r = await worker.fetch(new Request(base + "/status"), env);
j = await r.json();
check("1시간 지난 노드 ok=false", j.nodes.h2.ok === false);

// 9) scheduled(tick) 실행
let ticked = null;
await worker.scheduled({}, env, { waitUntil: (p) => { ticked = p; } });
await ticked;
const last = JSON.parse(env.FLEET_KV._m.get("last_tick"));
check("tick 기록", last && typeof last.ts === "number");
check("tick 침묵 목록에 h2", Array.isArray(last.stale) && last.stale.includes("h2"), JSON.stringify(last.stale));

// 10) keepalive(RENDER_URL 비었을 때)
r = await worker.fetch(new Request(base + "/keepalive"), env);
j = await r.json();
check("keepalive skip(URL 없음)", j.render && j.render.skipped === "no RENDER_URL", JSON.stringify(j.render));

// 12) 4-AI 허브 — 공개 읽기·잠긴 쓰기·PII 치환·오라클 수거
const fenv = {
  FLEET_KV: makeKV(),
  HUB_TOKEN: "test-token-123",
  FOURAI_ORACLE_TOKEN: "oracle-token-456",
  FOURAI_TOKEN_CHATGPT: "agent-chatgpt-1",
  FOURAI_TOKEN_GEMINI: "agent-gemini-1",
  FOURAI_TOKEN_CLAUDE: "agent-claude-1",
  FOURAI_TOKEN_PICKLE: "agent-pickle-1",
};

r = await worker.fetch(new Request(base + "/4ai/health"), fenv);
j = await r.json();
check("4ai health 200", r.status === 200 && j.ok === true && j.queued === 0, JSON.stringify(j));

r = await worker.fetch(new Request(base + "/4ai/state"), fenv);
check("4ai state 없을 때 404", r.status === 404, `got ${r.status}`);

// 오라클만 상태 게시
r = await worker.fetch(new Request(base + "/4ai/state", {
  method: "POST", headers: { authorization: "Bearer wrong" }, body: "{}",
}), fenv);
check("4ai state 무토큰 401", r.status === 401, `got ${r.status}`);

r = await worker.fetch(new Request(base + "/4ai/state", {
  method: "POST",
  headers: { authorization: "Bearer oracle-token-456", "content-type": "application/json" },
  body: JSON.stringify({ state: { round_id: "r4-1", at: "2026-12-06T05:00:00Z", quorum: "1/4",
    consensus_score: 0.5, rl_4ai_reward: 4.5, conflicts: [] } }),
}), fenv);
j = await r.json();
check("4ai state 게시", r.status === 200 && j.ok === true && j.round_id === "r4-1", JSON.stringify(j));

r = await worker.fetch(new Request(base + "/4ai/state"), fenv);
j = await r.json();
check("4ai state 공개 읽기", j.round_id === "r4-1" && j.rl_4ai_reward === 4.5);

r = await worker.fetch(new Request(base + "/4ai/history?n=5"), fenv);
j = await r.json();
check("4ai history", Array.isArray(j.items) && j.items[0].round_id === "r4-1");

// 같은 회차를 여러 번 게시해도 history 는 한 줄로 유지된다(중복 제거) — 2026-12-06 실측 5중복 회귀
for (let i = 0; i < 4; i++) {
  await worker.fetch(new Request(base + "/4ai/state", {
    method: "POST",
    headers: { authorization: "Bearer oracle-token-456", "content-type": "application/json" },
    body: JSON.stringify({ state: { round_id: "r4-1", at: "2026-12-06T05:00:00Z", quorum: "1/4",
      consensus_score: 0.5, rl_4ai_reward: 4.5, conflicts: [] } }),
  }), fenv);
}
r = await worker.fetch(new Request(base + "/4ai/history?n=20"), fenv);
j = await r.json();
check("4ai history 중복 없음(같은 회차 5회 게시)", Array.isArray(j.items) && j.items.length === 1,
  JSON.stringify(j.items));

// KV 에 이미 쌓여 있던 중복도 읽기에서 걸러진다
await fenv.FLEET_KV.put("4ai:history", JSON.stringify([
  { round_id: "r4-2", at: "2026-12-06T06:00:00Z", reward: 7 },
  { round_id: "r4-2", at: "2026-12-06T06:00:00Z", reward: 7 },
  { round_id: "r4-1", at: "2026-12-06T05:00:00Z", reward: 4.5 },
]));
r = await worker.fetch(new Request(base + "/4ai/history?n=20"), fenv);
j = await r.json();
check("4ai history 기존 중복 읽기 제거", j.items.length === 2 && j.items[0].round_id === "r4-2",
  JSON.stringify(j.items));

// 제출 — 에이전트 토큰 필요, 본문 PII 치환
const subBody = JSON.stringify({
  agent: "gemini", claims: [{ key: "k", text: "연락 010-0000-0000 메일 a@b.com", status: "확정", confidence: 0.8 }],
});
r = await worker.fetch(new Request(base + "/4ai/submit", { method: "POST", body: subBody }), fenv);
check("4ai submit 무토큰 401", r.status === 401, `got ${r.status}`);

r = await worker.fetch(new Request(base + "/4ai/submit", {
  method: "POST", headers: { authorization: "Bearer agent-gemini-1" }, body: subBody,
}), fenv);
j = await r.json();
check("4ai submit 정상", r.status === 200 && j.ok === true && j.agent === "gemini", JSON.stringify(j));

r = await worker.fetch(new Request(base + "/4ai/submit", {
  method: "POST", headers: { authorization: "Bearer agent-claude-1" }, body: subBody,
}), fenv);
check("4ai submit 토큰/에이전트 불일치 403", r.status === 403, `got ${r.status}`);

r = await worker.fetch(new Request(base + "/4ai/submit", {
  method: "POST", headers: { authorization: "Bearer agent-gemini-1" }, body: JSON.stringify({ agent: "gemini", claims: [] }),
}), fenv);
check("4ai submit 빈 claims 422", r.status === 422, `got ${r.status}`);

// 오라클 수거 + ack 후 사라짐
r = await worker.fetch(new Request(base + "/4ai/inbox?ack=1&limit=10", {
  headers: { authorization: "Bearer oracle-token-456" },
}), fenv);
j = await r.json();
check("4ai inbox 수거", j.items.length === 1 && j.items[0].body.agent === "gemini", JSON.stringify(j));
check("4ai inbox PII 치환", !JSON.stringify(j.items).includes("010-0000-0000") && !JSON.stringify(j.items).includes("a@b.com"));

r = await worker.fetch(new Request(base + "/4ai/inbox?ack=1", {
  headers: { authorization: "Bearer oracle-token-456" },
}), fenv);
j = await r.json();
check("4ai inbox ack 후 비움", j.items.length === 0 && j.remaining === 0);

r = await worker.fetch(new Request(base + "/4ai/guide", {
  method: "POST", headers: { authorization: "Bearer oracle-token-456" }, body: JSON.stringify({ markdown: "# guide\nhello" }),
}), fenv);
check("4ai guide 게시", r.status === 200);
r = await worker.fetch(new Request(base + "/4ai/guide"), fenv);
check("4ai guide 공개 읽기", (await r.text()).includes("hello"));

// 13) MCP 원격 서버(/mcp) — JSON-RPC 2.0 Streamable HTTP
const MCPH = { "content-type": "application/json", accept: "application/json, text/event-stream" };
const mcpPost = (body, headers = MCPH) =>
  worker.fetch(new Request(base + "/mcp", { method: "POST", headers, body: typeof body === "string" ? body : JSON.stringify(body) }), fenv);
const rpc = (id, method, params) => ({ jsonrpc: "2.0", id, method, ...(params ? { params } : {}) });

r = await worker.fetch(new Request(base + "/mcp", { method: "OPTIONS" }), fenv);
check("mcp OPTIONS 204 + CORS", r.status === 204 && r.headers.get("access-control-allow-origin") === "*", `got ${r.status}`);

r = await worker.fetch(new Request(base + "/mcp"), fenv);
j = await r.json();
check("mcp GET 안내(200, 405 아님)", r.status === 200 && String(j.transport).includes("streamable") && j.tools.length === 6, JSON.stringify(j).slice(0, 300));
check("mcp GET 6도구 이름", j.tools.map((t) => t.name).join(",") === "get_4ai_state,get_4ai_guide,get_fleet_status,submit_4ai_turn,get_4ai_brief,ack_pickle_inbox");

r = await mcpPost(rpc(1, "initialize", { protocolVersion: "2025-03-26", capabilities: {}, clientInfo: { name: "t", version: "0" } }));
j = await r.json();
check("mcp initialize 2025-03-26 에코", j.result && j.result.protocolVersion === "2025-03-26", JSON.stringify(j).slice(0, 300));
check("mcp initialize serverInfo/capabilities", j.result.serverInfo.name === "pickle-fleet-hub" && !!j.result.capabilities.tools && typeof j.result.instructions === "string");
check("mcp initialize CORS", r.headers.get("access-control-allow-origin") === "*" && r.headers.get("content-type").includes("application/json"));

r = await mcpPost(rpc(2, "initialize", { protocolVersion: "2024-11-05", capabilities: {} }));
j = await r.json();
check("mcp initialize 2024-11-05 에코", j.result.protocolVersion === "2024-11-05", JSON.stringify(j).slice(0, 200));
r = await mcpPost(rpc(3, "initialize", { protocolVersion: "1999-01-01", capabilities: {} }));
j = await r.json();
check("mcp initialize 미지원 버전 → 기본값", j.result.protocolVersion === "2025-03-26", JSON.stringify(j).slice(0, 200));

r = await mcpPost({ jsonrpc: "2.0", method: "notifications/initialized" });
check("mcp notifications/initialized 202 본문없음", r.status === 202 && (await r.text()) === "", `got ${r.status}`);

r = await mcpPost(rpc(4, "tools/list"));
j = await r.json();
check("mcp tools/list 6개", j.result.tools.length === 6);
check("mcp tools/list 스키마", j.result.tools.every((t) => t.name && t.description && t.inputSchema && t.inputSchema.type === "object"));
check("mcp submit 도구는 token 인자", JSON.stringify(j.result.tools.find((t) => t.name === "submit_4ai_turn").inputSchema).includes("token"));

r = await mcpPost(rpc(5, "tools/call", { name: "get_4ai_state", arguments: {} }));
j = await r.json();
const stRes = j.result;
check("mcp get_4ai_state", !!stRes && !stRes.isError && stRes.structuredContent.ok === true && stRes.structuredContent.round_id === "r4-1", JSON.stringify(j).slice(0, 300));
check("mcp get_4ai_state 내용 파싱", JSON.parse(stRes.content[0].text).round_id === "r4-1" && stRes.content[0].type === "text");
check("mcp get_4ai_state 합의·보상 요약", stRes.structuredContent.consensus_score === 0.5 && stRes.structuredContent.rl_4ai_reward === 4.5 && Array.isArray(stRes.structuredContent.history));

r = await mcpPost(rpc(6, "tools/call", { name: "get_4ai_state", arguments: { include_full_state: true } }));
j = await r.json();
check("mcp get_4ai_state full", j.result.structuredContent.state && j.result.structuredContent.state.round_id === "r4-1");

r = await mcpPost(rpc(7, "tools/call", { name: "get_4ai_guide", arguments: {} }));
j = await r.json();
check("mcp get_4ai_guide", j.result.structuredContent.guide_markdown.includes("hello") && j.result.structuredContent.submit_schema.claims.length === 1);

// 호기 상태는 별도 KV(fenv)라 push 로 넣어 둔다
for (const n of [{ id: "h1", cpu_pct: 88, mem_used_mb: 500, mem_total_mb: 960, tests_ok: true, load1: 1.2, "4ai_turn": "claude" }, { id: "h2", cpu_pct: 42 }]) {
  await worker.fetch(new Request(base + "/push", { method: "POST", headers: { authorization: "Bearer test-token-123" }, body: JSON.stringify(n) }), fenv);
}
r = await mcpPost(rpc(8, "tools/call", { name: "get_fleet_status", arguments: {} }));
j = await r.json();
check("mcp get_fleet_status 두 노드", !!j.result.structuredContent.nodes.h1 && !!j.result.structuredContent.nodes.h2);
check("mcp get_fleet_status 요약", j.result.structuredContent.summary.length === 2 && j.result.structuredContent.summary[0].cpu_pct === 88);
r = await mcpPost(rpc(9, "tools/call", { name: "get_fleet_status", arguments: { node: "h2" } }));
j = await r.json();
check("mcp get_fleet_status 노드 필터", Object.keys(j.result.structuredContent.nodes).join(",") === "h2");

// get_4ai_brief · /4ai/brief — 매시 감시를 ~1KB 한 장으로(KV 쓰기 0)
{
  const saved = await fenv.FLEET_KV.get("4ai:state");
  await fenv.FLEET_KV.put("4ai:state", JSON.stringify({
    round_id: "r-brief", pipeline_at: new Date().toISOString(),
    pipeline: { progress: "2/4", current: "gemini", turns: [] },
    confirmed: Array.from({ length: 30 }, (_, i) => ({ key: `k${i}`, text: "x".repeat(300) })),
    hub: {
      build: "abc123def456", in_sync: true, last_selfupdate: { at: "2026-12-08T05:00:00+00:00", action: "updated" },
      doctor: { level: "warn", codes: ["warn:tests_failing:h1"] },
      quota: { claude_routine_runs: { used: 5, limit: 22, state: "green" },
               gemini_flash: { used: 18, limit: 18, state: "resting", rest_until: "2026-12-08T08:00+00:00" } },
      daily: { day: "2026-12-07", pipelines: 40, turns: { claude: { done: 20, overdue: 9 } } },
    },
  }));
  r = await worker.fetch(new Request(base + "/4ai/brief"), fenv);
  const raw = await r.text();
  j = JSON.parse(raw);
  check("brief 200 · 작다(2KB 미만, 전체 상태는 9KB+)", r.status === 200 && raw.length < 2000, `len=${raw.length}`);
  check("brief 수준: 노드 침묵이면 critical, 아니면 의사 warn", j.level === (j.why.length ? "critical" : "warn") && !j.why.includes("state_stale"), JSON.stringify(j.why));
  check("brief 배포 · 의사 · 파이프라인", j.hub.build === "abc123def456" && j.hub.selfupdate.startsWith("updated") && j.doctor.codes[0] === "warn:tests_failing:h1" && j.pipeline.current === "gemini");
  check("brief 한도 한 줄", j.quota.claude_routine_runs === "5/22 green" && j.quota.gemini_flash.startsWith("18/18 resting ~"));
  check("brief 노드 요약", !!j.nodes.h1 && "age_s" in j.nodes.h1 && "tests_ok" in j.nodes.h1);
  check("brief 어제 요약", j.daily && j.daily.day === "2026-12-07");
  r = await worker.fetch(new Request(base + "/4ai/brief?daily=0"), fenv);
  j = await r.json();
  check("brief daily=0 이면 뺀다", !("daily" in j));
  r = await mcpPost(rpc(30, "tools/call", { name: "get_4ai_brief", arguments: { include_daily: false } }));
  j = await r.json();
  check("mcp get_4ai_brief", j.result && !j.result.isError && j.result.structuredContent.hub.in_sync === true && !("daily" in j.result.structuredContent), JSON.stringify(j).slice(0, 300));
  await fenv.FLEET_KV.put("4ai:state", JSON.stringify({ round_id: "r-old", pipeline_at: "2026-12-01T00:00:00+09:00" }));
  r = await worker.fetch(new Request(base + "/4ai/brief"), fenv);
  j = await r.json();
  check("brief 묵은 상태는 critical", j.level === "critical" && j.why.includes("state_stale"), JSON.stringify(j.why));
  if (saved === null) fenv.FLEET_KV._m.delete("4ai:state"); else await fenv.FLEET_KV.put("4ai:state", saved);
}

// 자가 치유(auto_healed) · 피클 인수인계(pickle_inbox) · 받기(ack) · 모바일 대시보드(/4ai/dash)
{
  const saved = await fenv.FLEET_KV.get("4ai:state");
  const savedAck = await fenv.FLEET_KV.get("4ai:pickle_ack");
  await fenv.FLEET_KV.put("4ai:state", JSON.stringify({
    round_id: "r-heal", pipeline_at: new Date().toISOString(), rl_4ai_reward: 7.5, reward_max: 9,
    pipeline: { order: ["chatgpt", "claude", "gemini", "pickle"], status: "running", progress: "2/4", current: "gemini", question: "q",
      turns: [{ agent: "chatgpt", status: "skipped", skip_reason: "backoff;skip_now", completed_at: "2026-12-08T18:00:00+09:00" },
              { agent: "claude", status: "done", completed_at: "2026-12-08T18:10:00+09:00" },
              { agent: "gemini", status: "waiting" }, { agent: "pickle", status: "waiting" }] },
    hub: {
      quota: { claude_routine_runs: { used: 5, limit: 22, state: "green" } },
      heal: { count_24h: { bridge_timeout: 2 }, recurring: ["bridge_timeout"], flags: { bridge_backoff: "2026-12-08T10:00:00+00:00" },
              last: [1, 2, 3, 4, 5].map((i) => ({ at: "2026-12-08T09:0" + i + ":00+00:00", code: "bridge_timeout", action: "bridge_backoff:10m", ok: true, n: 1 })) },
      pickle_inbox: { node: "h1", pending: 9, by_level: { info: 8, critical: 1 }, ack_upto: 6, acked: 0, dropped: 0,
                      items: [{ seq: 1, at: "2026-12-08T09:00:00+00:00", kind: "heal", level: "info", text: "x", n: 1 }],
                      urgent: [{ seq: 9, at: "2026-12-08T09:30:00+00:00", kind: "doctor", level: "critical", text: "y", n: 1 }] },
    },
  }));
  r = await worker.fetch(new Request(base + "/4ai/brief"), fenv);
  j = await r.json();
  check("brief auto_healed: 수 · 되풀이 · 깃발 · 마지막 3건", j.auto_healed && j.auto_healed.count_24h.bridge_timeout === 2 &&
    j.auto_healed.recurring[0] === "bridge_timeout" && !!j.auto_healed.flags.bridge_backoff && j.auto_healed.last.length === 3, JSON.stringify(j.auto_healed));
  check("brief pickle_inbox + 받기 안내", j.pickle_inbox && j.pickle_inbox.pending === 9 && j.pickle_inbox.ack_received === null &&
    j.pickle_inbox.ack_hint.includes('seq: 6') && j.pickle_inbox.urgent[0].level === "critical", JSON.stringify(j.pickle_inbox));

  const ackPost = (body, tok) => worker.fetch(new Request(base + "/4ai/pickle/ack", {
    method: "POST", headers: tok ? { authorization: `Bearer ${tok}` } : {}, body: JSON.stringify(body),
  }), fenv);
  r = await ackPost({ node: "h1", seq: 3 });
  check("ack 토큰 없으면 401", r.status === 401);
  r = await ackPost({ node: "h1", seq: 3 }, "agent-chatgpt-1");
  check("ack 피클 아닌 슬롯은 401", r.status === 401);
  r = await ackPost({ node: "h9", seq: 3 }, "agent-pickle-1");
  check("ack 잘못된 호기 400", r.status === 400);
  r = await ackPost({ node: "h1", seq: 0 }, "agent-pickle-1");
  check("ack 잘못된 순번 400", r.status === 400);
  r = await ackPost({ node: "h1", seq: 3 }, "agent-pickle-1");
  j = await r.json();
  check("ack 저장", r.status === 200 && j.stored === true && j.seq === 3 && JSON.parse(fenv.FLEET_KV._m.get("4ai:pickle_ack")).h1 === 3, JSON.stringify(j));
  let size0 = fenv.FLEET_KV._m.get("4ai:pickle_ack");
  r = await ackPost({ node: "h1", seq: 2 }, "agent-pickle-1");
  j = await r.json();
  check("ack 낮거나 같은 순번은 다시 쓰지 않는다", j.stored === false && fenv.FLEET_KV._m.get("4ai:pickle_ack") === size0);
  r = await ackPost({ node: "h1", seq: 9 }, "agent-pickle-1");
  j = await r.json();
  check("ack 공개 묶음 밖(9 > ack_upto 6)은 6으로 — 보지 못한 항목을 지우지 않게", j.seq === 6 && j.capped === true && j.stored === true, JSON.stringify(j));
  r = await ackPost({ node: "h2", seq: 4 }, "oracle-token-456");
  j = await r.json();
  check("ack 오라클 토큰도 된다(다른 호기는 줄이지 않음)", j.ok && j.seq === 4 && j.capped === false);
  r = await worker.fetch(new Request(base + "/4ai/health"), fenv);
  j = await r.json();
  check("/4ai/health pickle_ack", j.pickle_ack && j.pickle_ack.h1 === 6 && j.pickle_ack.h2 === 4, JSON.stringify(j));
  r = await worker.fetch(new Request(base + "/4ai/brief"), fenv);
  j = await r.json();
  check("brief 받은 순번 표시", j.pickle_inbox.ack_received === 6);

  r = await mcpPost(rpc(40, "tools/call", { name: "ack_pickle_inbox", arguments: { node: "h1", seq: 5, token: "agent-gemini-1" } }));
  j = await r.json();
  check("mcp ack_pickle_inbox 피클 토큰만", j.result && j.result.isError === true && j.result.structuredContent.error === "unauthorized", JSON.stringify(j).slice(0, 300));
  await fenv.FLEET_KV.delete("4ai:pickle_ack");
  r = await mcpPost(rpc(41, "tools/call", { name: "ack_pickle_inbox", arguments: { node: "h1", seq: 5, token: "agent-pickle-1" } }));
  j = await r.json();
  check("mcp ack_pickle_inbox 저장 · 토큰 되돌리지 않음", j.result && !j.result.isError && j.result.structuredContent.seq === 5 &&
    !JSON.stringify(j).includes("agent-pickle-1"), JSON.stringify(j).slice(0, 300));

  r = await worker.fetch(new Request(base + "/4ai/dash"), fenv);
  const html = await r.text();
  check("/4ai/dash HTML · CSP · 캐시 없음", r.status === 200 && r.headers.get("content-type").startsWith("text/html") &&
    r.headers.get("content-security-policy").includes("default-src 'none'") && r.headers.get("cache-control") === "no-store");
  check("/4ai/dash 카드 · 같은 출처 JSON · innerHTML 없음", html.includes("4-AI 라운드") && html.includes("오라클 1·2호기") &&
    html.includes("자가 치유") && html.includes("피클 인수인계") && html.includes('fetch("/4ai/dash.json"') && !html.includes("innerHTML"));
  check("/4ai/dash 비밀값 · 외부 주소 없음", !html.includes("token") && !/https?:\/\/(?!www\.w3\.org)/.test(html));
  r = await worker.fetch(new Request(base + "/4ai/dash.json"), fenv);
  j = await r.json();
  check("/4ai/dash.json 라운드 · 차례", j.round.order.length === 4 && j.round.turns[0].reason === "backoff;skip_now" && j.round.reward === 7.5, JSON.stringify(j.round));
  check("/4ai/dash.json 한도 · 호기 · 치유 · 큐 · llm", j.quota_detail.claude_routine_runs.used === 5 && "h1" in j.node_detail &&
    j.heal.last.length === 5 && j.pickle_inbox.pending === 9 && typeof j.llm.used === "number" && !("daily" in j), JSON.stringify(Object.keys(j)));
  check("/4ai/dash.json 호기 메모리 %", j.node_detail.h1.mem_pct === Math.round(1000 * 500 / 960) / 10 && j.node_detail.h2.mem_pct === null, JSON.stringify(j.node_detail));

  if (saved === null) fenv.FLEET_KV._m.delete("4ai:state"); else await fenv.FLEET_KV.put("4ai:state", saved);
  if (savedAck === null) fenv.FLEET_KV._m.delete("4ai:pickle_ack"); else await fenv.FLEET_KV.put("4ai:pickle_ack", savedAck);
}

// submit_4ai_turn — 토큰 없음 → isError
r = await mcpPost(rpc(10, "tools/call", { name: "submit_4ai_turn", arguments: { agent: "claude", claims: [{ key: "k", text: "v" }] } }));
j = await r.json();
check("mcp submit 무토큰 isError", j.result.isError === true && j.result.structuredContent.error === "unauthorized", JSON.stringify(j).slice(0, 300));

// arguments.token 로 제출 → 큐 적재 + PII 치환 + 토큰 비노출
r = await mcpPost(rpc(11, "tools/call", { name: "submit_4ai_turn", arguments: {
  agent: "claude", token: "agent-claude-1", canonical_sha: "abc",
  claims: [{ key: "mcp.test", text: "연락 010-1234-5678 메일 x@y.com", status: "확정", confidence: 0.9 }],
} }));
j = await r.json();
check("mcp submit token 인자 정상", j.result.isError !== true && j.result.structuredContent.ok === true && j.result.structuredContent.agent === "claude", JSON.stringify(j).slice(0, 400));
check("mcp submit 응답에 토큰 없음", !JSON.stringify(j).includes("agent-claude-1"));

// Authorization 헤더 경로도 동작
r = await mcpPost(rpc(12, "tools/call", { name: "submit_4ai_turn", arguments: { claims: [{ key: "mcp.hdr", text: "h" }] } }), { ...MCPH, authorization: "Bearer agent-gemini-1" });
j = await r.json();
check("mcp submit 헤더 인증", j.result.structuredContent.ok === true && j.result.structuredContent.agent === "gemini", JSON.stringify(j).slice(0, 400));

// 본문 agent 와 토큰 불일치 → isError
r = await mcpPost(rpc(13, "tools/call", { name: "submit_4ai_turn", arguments: { agent: "gemini", token: "agent-pickle-1", claims: [{ key: "k", text: "v" }] } }));
j = await r.json();
check("mcp submit 토큰/에이전트 불일치 isError", j.result.isError === true && j.result.structuredContent.error === "agent_token_mismatch", JSON.stringify(j).slice(0, 300));

// 큐에 2건 적재 · PII 치환 확인
r = await worker.fetch(new Request(base + "/4ai/inbox?ack=1&limit=10", { headers: { authorization: "Bearer oracle-token-456" } }), fenv);
j = await r.json();
check("mcp 제출이 오라클 인박스에 도착", j.items.length === 2 && j.items.some((i) => i.body.submission_id), JSON.stringify(j).slice(0, 300));
check("mcp 제출 PII 치환", !JSON.stringify(j.items).includes("010-1234-5678") && !JSON.stringify(j.items).includes("x@y.com"));

// 오류 처리
r = await mcpPost(rpc(14, "tools/call", { name: "nope", arguments: {} }));
j = await r.json();
check("mcp 없는 도구 -32602", j.error && j.error.code === -32602);
r = await mcpPost(rpc(15, "no/such/method"));
j = await r.json();
check("mcp 없는 메서드 -32601", j.error && j.error.code === -32601);
r = await mcpPost("{not json");
j = await r.json();
check("mcp 잘못된 JSON -32700", j.error && j.error.code === -32700);
r = await mcpPost([rpc(16, "ping"), rpc(17, "tools/list")]);
j = await r.json();
check("mcp 배치 2건", Array.isArray(j) && j.length === 2 && j[0].result && j[1].result.tools.length === 6);
r = await worker.fetch(new Request(base + "/mcp/", { method: "POST", headers: MCPH, body: JSON.stringify(rpc(18, "ping")) }), fenv);
check("mcp 후행 슬래시 허용", r.status === 200 && (await r.json()).result !== undefined);

// 13) 4-AI 무료 모델 중계(Workers AI) — 오라클 토큰 · 모델 허용 목록 · 응답 모양 정리 · 하루 상한
{
  const calls = [];
  let reply = { response: "{\"claims\":[]}" };
  const aienv = { ...fenv, FLEET_KV: makeKV(), LLM_DAILY_CAP: "2",
    AI: { async run(model, input) { calls.push({ model, input }); if (reply instanceof Error) throw reply; return reply; } } };
  const llm = (body, auth = "Bearer oracle-token-456", e = aienv) => worker.fetch(new Request(base + "/4ai/v1/chat/completions", {
    method: "POST", headers: auth ? { authorization: auth } : {}, body: typeof body === "string" ? body : JSON.stringify(body) }), e);
  const msgs = [{ role: "system", content: "s" }, { role: "user", content: "u" }];

  r = await llm({ messages: msgs }, "Bearer agent-chatgpt-1");
  check("llm 슬롯 토큰 거절 401", r.status === 401 && calls.length === 0, `got ${r.status}`);
  r = await llm({ messages: msgs }, null);
  check("llm 토큰 없음 401", r.status === 401);
  r = await worker.fetch(new Request(base + "/4ai/v1/chat/completions"), aienv);
  check("llm GET 405", r.status === 405);
  r = await llm({ messages: msgs }, "Bearer oracle-token-456", { ...fenv, FLEET_KV: makeKV() });
  check("llm AI 바인딩 없음 503", r.status === 503 && (await r.json()).error === "ai_binding_missing");
  r = await llm({ model: "@cf/meta/llama-paid", messages: msgs });
  check("llm 허용 밖 모델 400", r.status === 400 && calls.length === 0);
  r = await llm({ messages: [{ role: "tool", content: "x" }] });
  check("llm 이상한 role 400", r.status === 400);
  r = await llm({ messages: [{ role: "user", content: "x".repeat(40001) }] });
  check("llm 너무 긴 본문 413", r.status === 413 && calls.length === 0);

  r = await llm({ messages: msgs, max_tokens: 99999, response_format: { type: "json_object" }, reasoning_effort: "low" });
  j = await r.json();
  check("llm response 문자열 → choices", r.status === 200 && j.choices[0].message.content === "{\"claims\":[]}", JSON.stringify(j));
  check("llm 기본 모델 gpt-oss-120b", calls[0].model === "@cf/openai/gpt-oss-120b" && j.model === "@cf/openai/gpt-oss-120b");
  check("llm max_tokens 상한 2048", calls[0].input.max_tokens === 2048);
  check("llm gpt-oss 에는 JSON 모드(response_format)를 빼고 보냄(Workers AI JSON 모드 미지원)",
    calls[0].input.response_format === undefined && j.json_mode === false, JSON.stringify(calls[0].input));
  check("llm 사용량 1/2", j.quota.used === 1 && j.quota.cap === 2);

  reply = { choices: [{ message: { content: "A" } }] };
  r = await llm({ messages: msgs });
  j = await r.json();
  check("llm choices 모양 그대로", r.status === 200 && j.choices[0].message.content === "A");

  r = await llm({ messages: msgs });
  j = await r.json();
  check("llm 하루 상한 429 · 모델 안 부름", r.status === 429 && j.error === "daily_cap" && calls.length === 2, JSON.stringify(j));

  const e2 = { ...aienv, FLEET_KV: makeKV(), LLM_DAILY_CAP: "" };
  reply = { output: [{ type: "reasoning", content: [{ text: "생각" }] }, { type: "message", content: [{ type: "output_text", text: "B" }] }] };
  r = await llm({ messages: msgs }, "Bearer oracle-token-456", e2);
  j = await r.json();
  check("llm output 배열에서 message 글만", r.status === 200 && j.choices[0].message.content === "B" && j.quota.cap === 30);
  reply = new Error("boom");
  r = await llm({ messages: msgs }, "Bearer oracle-token-456", e2);
  j = await r.json();
  check("llm 모델 오류 502 · 실패도 센다", r.status === 502 && j.error === "ai_error");
  reply = {};
  r = await llm({ messages: msgs }, "Bearer oracle-token-456", e2);
  check("llm 빈 응답 502", r.status === 502);
  r = await worker.fetch(new Request(base + "/4ai/health"), e2);
  j = await r.json();
  check("/4ai/health llm 사용량", j.llm && j.llm.used === 3 && j.llm.cap === 30 && j.llm.ai_binding === true, JSON.stringify(j.llm));
}

// 13) KV 쓰기 한도 · 쓰기 절감 — 2026-12-07 05:52 KST 실측(/push · POST /4ai/state 500 error code 1101)
{
  function countingKV({ failPut = null } = {}) {
    const m = new Map();
    const kv = {
      _m: m, puts: 0, deletes: 0,
      async get(k) { return m.has(k) ? m.get(k) : null; },
      async put(k, v) { if (failPut) throw new Error(failPut); kv.puts++; m.set(k, String(v)); },
      async delete(k) { if (failPut) throw new Error(failPut); kv.deletes++; m.delete(k); },
    };
    return kv;
  }
  const H = (tok) => ({ authorization: `Bearer ${tok}`, "content-type": "application/json" });
  const mk = (kv) => ({ FLEET_KV: kv, HUB_TOKEN: "test-token-123", FOURAI_ORACLE_TOKEN: "oracle-token-456",
    FOURAI_TOKEN_GEMINI: "agent-gemini-1", RENDER_URL: "" });
  const push = (e, body) => worker.fetch(new Request(base + "/push", { method: "POST", headers: H("test-token-123"), body: JSON.stringify(body) }), e);
  const postState = (e, state) => worker.fetch(new Request(base + "/4ai/state", { method: "POST", headers: H("oracle-token-456"), body: JSON.stringify({ state }) }), e);
  const tickOnce = async (e) => { let p = null; await worker.scheduled({}, e, { waitUntil: (x) => { p = x; } }); return p; };

  // (a) 한도 초과 — 1101 대신 503 + 실제 문구 + Retry-After, 읽기는 그대로
  const dead = mk(countingKV({ failPut: "KV put() limit exceeded for the day." }));
  dead.FLEET_KV._m.set("4ai:state", JSON.stringify({ round_id: "r-old", pipeline_at: "2026-12-07T05:34:04+09:00" }));
  r = await push(dead, { id: "probe", cpu_pct: 1 });
  j = await r.json();
  check("한도 초과 push → 503 kv_write_failed(1101 아님)", r.status === 503 && j.error === "kv_write_failed" && j.quota === true, JSON.stringify(j));
  check("503 에 실제 오류 문구 · 다음 초기화까지 Retry-After", j.detail.includes("limit exceeded") && Number(r.headers.get("retry-after")) === j.retry_after_s && j.retry_after_s > 0 && j.retry_after_s <= 86400);
  r = await postState(dead, { round_id: "r-new", at: "x" });
  j = await r.json();
  check("한도 초과 POST /4ai/state → 503", r.status === 503 && j.op === "put" && j.key === "4ai", JSON.stringify(j));
  r = await worker.fetch(new Request(base + "/4ai/state"), dead);
  j = await r.json();
  check("한도 초과여도 GET /4ai/state 읽기 전용으로 동작", r.status === 200 && j.round_id === "r-old");
  r = await worker.fetch(new Request(base + "/status"), dead);
  check("한도 초과여도 GET /status 200", r.status === 200);
  let threw = false;
  try { await tickOnce(dead); } catch { threw = true; }
  check("한도 초과여도 cron tick 이 예외를 던지지 않음", !threw);
  r = await worker.fetch(new Request(base + "/health"), dead);
  j = await r.json();
  check("/health 에 마지막 KV 쓰기 오류", j.kv_last_error && j.kv_last_error.quota === true, JSON.stringify(j));
  const other = mk(countingKV({ failPut: "network connection lost" }));
  r = await push(other, { id: "h1", cpu_pct: 1 });
  j = await r.json();
  check("한도 밖 KV 오류는 quota=false · 60초 뒤 재시도", r.status === 503 && j.quota === false && j.retry_after_s === 60, JSON.stringify(j));
  const broken = { ...mk(countingKV()), FLEET_KV: { async get() { throw new Error("boom-get"); } } };
  r = await worker.fetch(new Request(base + "/status"), broken);
  j = await r.json();
  check("그 밖의 예외도 1101 대신 500 JSON + 문구", r.status === 500 && j.error === "exception" && j.detail.includes("boom-get"), JSON.stringify(j));

  // (b) 노드 기록 — 9분에 한 번, 중요 필드가 바뀌면 바로
  const realNow = Date.now;
  let fake = Date.UTC(2026, 11, 7, 0, 0, 0);
  Date.now = () => fake;
  try {
    const e = mk(countingKV());
    r = await push(e, { id: "h1", cpu_pct: 90, head: "abc", "4ai_turn": "chatgpt" });
    j = await r.json();
    const w0 = e.FLEET_KV.puts;
    check("첫 push 는 기록", j.stored === true && w0 === 2, `puts=${w0}`);
    fake += 5 * 60 * 1000;
    r = await push(e, { id: "h1", cpu_pct: 95, head: "abc", "4ai_turn": "chatgpt" });
    j = await r.json();
    check("5분 뒤 같은 push 는 KV 에 안 씀", j.stored === false && e.FLEET_KV.puts === w0 && j.next_write_in_s === 240, JSON.stringify(j));
    r = await worker.fetch(new Request(base + "/status"), e);
    j = await r.json();
    check("안 쓴 동안에도 침묵 아님(age 300 < 1200)", j.nodes.h1.ok === true && j.nodes.h1.age_s === 300);
    fake += 60 * 1000;
    r = await push(e, { id: "h1", cpu_pct: 95, head: "abc", "4ai_turn": "claude" });
    j = await r.json();
    check("4ai 차례가 바뀌면 바로 기록", j.stored === true && e.FLEET_KV.puts === w0 + 1);
    fake += 9 * 60 * 1000;
    r = await push(e, { id: "h1", cpu_pct: 80, head: "abc", "4ai_turn": "claude" });
    j = await r.json();
    check("9분 지나면 다시 기록", j.stored === true);

    // (c) tick — 바뀔 때 · 1시간마다만
    const t = mk(countingKV());
    await tickOnce(t);
    const tw = t.FLEET_KV.puts;
    fake += 10 * 60 * 1000;
    await tickOnce(t);
    check("tick: 바뀐 것 없으면 안 씀", t.FLEET_KV.puts === tw, `puts=${t.FLEET_KV.puts}`);
    t.FLEET_KV._m.set("nodes", JSON.stringify(["h9"]));
    t.FLEET_KV._m.set("node:h9", JSON.stringify({ id: "h9", recv_ts: Math.floor(fake / 1000) - 3600 }));
    await tickOnce(t);
    check("tick: 침묵 목록이 바뀌면 씀", t.FLEET_KV.puts === tw + 1);
    fake += 61 * 60 * 1000;
    await tickOnce(t);
    check("tick: 1시간 심장박동", t.FLEET_KV.puts === tw + 2);

    // (d) 4ai 상태 — pipeline_at 만 다르면 30분 안에는 안 씀 · history 는 줄이 바뀔 때만
    const s4 = mk(countingKV());
    const iso = (ms) => new Date(ms).toISOString();
    const st = { round_id: "r1", at: "a1", quorum: "2/4", consensus_score: 0.8, rl_4ai_reward: 7, conflicts: [], pipeline: { progress: "0/4" } };
    r = await postState(s4, { ...st, pipeline_at: iso(fake) });
    j = await r.json();
    check("상태 첫 게시는 state · history 둘 다", j.stored && j.history_stored && s4.FLEET_KV.puts === 2, JSON.stringify(j));
    fake += 10 * 60 * 1000;
    r = await postState(s4, { ...st, pipeline_at: iso(fake) });
    j = await r.json();
    check("pipeline_at 만 바뀐 게시는 쓰지 않음", !j.stored && !j.history_stored && s4.FLEET_KV.puts === 2, JSON.stringify(j));
    r = await postState(s4, { ...st, pipeline: { progress: "1/4" }, pipeline_at: iso(fake) });
    j = await r.json();
    check("진행이 바뀌면 state 만 씀(history 줄은 그대로)", j.stored && !j.history_stored && s4.FLEET_KV.puts === 3, JSON.stringify(j));
    fake += 31 * 60 * 1000;
    r = await postState(s4, { ...st, pipeline: { progress: "1/4" }, pipeline_at: iso(fake) });
    j = await r.json();
    check("30분 지나면 같은 상태도 심장박동으로 씀", j.stored === true && s4.FLEET_KV.puts === 4);

    // (e) 빈 ack 는 쓰지 않는다 · 같은 안내문은 다시 쓰지 않는다
    r = await worker.fetch(new Request(base + "/4ai/inbox?ack=1", { headers: H("oracle-token-456") }), s4);
    j = await r.json();
    check("빈 큐 ack → KV 쓰기 0", j.ok && j.items.length === 0 && s4.FLEET_KV.puts === 4 && s4.FLEET_KV.deletes === 0);
    for (let i = 0; i < 2; i++) {
      await worker.fetch(new Request(base + "/4ai/guide", { method: "POST", headers: H("oracle-token-456"), body: JSON.stringify({ markdown: "# 안내" }) }), s4);
    }
    check("같은 안내문은 한 번만 씀", s4.FLEET_KV.puts === 5);

    // (f) 하루 모의 — 노드 2대 5분 push · cron 10분(Render 30분마다 깨우기) · 허브 10분 게시(30분마다 진행 변화) · 제출 20건
    const day = { ...mk(countingKV()), RENDER_URL: "https://render.test" };
    const realFetch = globalThis.fetch;
    let dayPings = 0;
    globalThis.fetch = async () => { dayPings++; return new Response("ok", { status: 200 }); };
    const start = fake = Date.UTC(2026, 11, 8, 0, 0, 0);
    let progress = 0, submitted = 0;
    for (let m = 0; m < 24 * 60; m += 5) {
      fake = start + m * 60 * 1000;
      const turn = ["chatgpt", "claude", "gemini", "pickle"][Math.floor(m / 30) % 4];
      for (const id of ["h1", "h2"]) await push(day, { id, cpu_pct: 90 + (m % 7), head: "e45ab37", "4ai_turn": turn, "4ai_progress": `${Math.floor(m / 30) % 4}/4` });
      if (m % 10 === 0) {
        await tickOnce(day);
        if (m % 30 === 0) progress++;
        await postState(day, { ...st, round_id: `r${Math.floor(m / 120)}`, pipeline: { progress }, pipeline_at: iso(fake) });
        await worker.fetch(new Request(base + "/4ai/inbox?ack=1", { headers: H("oracle-token-456") }), day);
      }
      if (m % 70 === 0 && submitted < 20) {
        submitted++;
        await worker.fetch(new Request(base + "/4ai/submit", { method: "POST", headers: H("agent-gemini-1"),
          body: JSON.stringify({ agent: "gemini", claims: [{ key: "k", text: "t", status: "확정" }] }) }), day);
      }
    }
    globalThis.fetch = realFetch;
    const total = day.FLEET_KV.puts + day.FLEET_KV.deletes;
    console.log(`     하루 모의 KV 쓰기: put ${day.FLEET_KV.puts} · delete ${day.FLEET_KV.deletes} · Render 깨우기 ${dayPings}회 (예전 코드 추정 ≈ 1,300)`);
    check("하루 모의 Render 깨우기 48회(30분마다) · render:last_ping_ts 안 씀",
      dayPings === 48 && !day.FLEET_KV._m.has("render:last_ping_ts"), `pings=${dayPings}`);
    check("하루 모의 KV 쓰기 < 1,000(무료 한도) · 여유 25% 이상", day.FLEET_KV.puts < 750 && day.FLEET_KV.deletes < 750, `puts=${day.FLEET_KV.puts}`);
  } finally {
    Date.now = realNow;
  }
}

// 14) Render 깨우기 — 크론 시각으로 30분마다, KV 는 성공 시각(render:last_ok)만
{
  const realFetch = globalThis.fetch;
  const pings = [];
  let up = true;
  globalThis.fetch = async (u) => { pings.push(String(u)); return new Response(up ? "ok" : "down", { status: up ? 200 : 503 }); };
  const kv = makeKV();
  let puts = 0;
  const put0 = kv.put.bind(kv);
  kv.put = async (k, v) => { puts++; return put0(k, v); };
  const renv = { FLEET_KV: kv, HUB_TOKEN: "test-token-123", RENDER_URL: "https://render.test" };
  const at = (h, m) => Date.UTC(2026, 11, 8, h, m, 0);
  const tickAt = async (ms) => { let p = null; await worker.scheduled({ scheduledTime: ms }, renv, { waitUntil: (x) => { p = x; } }); await p; return JSON.parse(kv._m.get("last_tick") || "null"); };
  try {
    let lt = await tickAt(at(22, 0));
    check("Render: :00 크론에 깨움", pings.length === 1 && pings[0] === "https://render.test" && lt.render.ok === true, JSON.stringify(lt && lt.render));
    check("Render: 성공 시각만 KV 에(last_ping_ts 안 씀)", kv._m.has("render:last_ok") && !kv._m.has("render:last_ping_ts"));
    const p0 = puts;
    await tickAt(at(22, 10));
    await tickAt(at(22, 20));
    check("Render: :10 · :20 은 안 깨움 · KV 쓰기 0", pings.length === 1 && puts === p0, `pings=${pings.length} puts=${puts - p0}`);
    await tickAt(at(22, 30));
    check("Render: :30 에 다시 깨움 · last_ok 1건만 씀", pings.length === 2 && puts === p0 + 1, `puts=${puts - p0}`);
    up = false;
    lt = await tickAt(at(23, 0));
    check("Render: 실패로 바뀌면 last_tick 에 적음", lt.render_ok === false && lt.render.ok === false, JSON.stringify(lt));
    const p1 = puts;
    await tickAt(at(23, 30));
    check("Render: 계속 실패면 다시 안 적음", puts === p1, `puts=${puts - p1}`);
    up = true;
    lt = await tickAt(at(24, 0));
    check("Render: 회복되면 적음", lt.render_ok === true);
    r = await worker.fetch(new Request(base + "/status"), renv);
    j = await r.json();
    check("/status render.url · last_ok_age_s", j.render && j.render.url === "https://render.test" && typeof j.render.last_ok_age_s === "number", JSON.stringify(j.render));
    const none = { FLEET_KV: makeKV(), HUB_TOKEN: "x", RENDER_URL: "" };
    let p = null;
    await worker.scheduled({ scheduledTime: at(22, 0) }, none, { waitUntil: (x) => { p = x; } });
    await p;
    check("Render: 주소 없으면 skipped no RENDER_URL(옛 «throttled» 오해 없앰)",
      JSON.parse(none.FLEET_KV._m.get("last_tick")).render.skipped === "no RENDER_URL");
  } finally {
    globalThis.fetch = realFetch;
  }
}

// 11) 없는 경로
r = await worker.fetch(new Request(base + "/nope"), env);
check("404", r.status === 404);

console.log(`\n${pass} passed, ${fail} failed`);
process.exit(fail ? 1 : 0);
