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
check("mcp GET 안내(200, 405 아님)", r.status === 200 && String(j.transport).includes("streamable") && j.tools.length === 4, JSON.stringify(j).slice(0, 300));
check("mcp GET 4도구 이름", j.tools.map((t) => t.name).join(",") === "get_4ai_state,get_4ai_guide,get_fleet_status,submit_4ai_turn");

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
check("mcp tools/list 4개", j.result.tools.length === 4);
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
check("mcp 배치 2건", Array.isArray(j) && j.length === 2 && j[0].result && j[1].result.tools.length === 4);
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
  check("llm max_tokens 상한 2048 · JSON 모드 전달", calls[0].input.max_tokens === 2048 && calls[0].input.response_format.type === "json_object");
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

// 11) 없는 경로
r = await worker.fetch(new Request(base + "/nope"), env);
check("404", r.status === 404);

console.log(`\n${pass} passed, ${fail} failed`);
process.exit(fail ? 1 : 0);
