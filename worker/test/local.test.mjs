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

// 11) 없는 경로
r = await worker.fetch(new Request(base + "/nope"), env);
check("404", r.status === 404);

console.log(`\n${pass} passed, ${fail} failed`);
process.exit(fail ? 1 : 0);
