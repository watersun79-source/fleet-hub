/**
 * pickle-fleet-hub — Cloudflare Worker (Free plan)
 *
 * 역할: 오라클 1·2호기 / GitHub Actions 의 상태를 모아 두는 중계소.
 *  - POST /push   (Bearer HUB_TOKEN)  각 노드가 5~10분마다 자기 상태를 밀어 넣는다(KV 기록은 노드당 9분에 한 번).
 *  - GET  /status                     모아 둔 상태 + 마지막 수신 후 경과 초.
 *  - GET  /health                     살아있는지.
 *  - GET  /keepalive                  Render 무료 웹서비스 깨우기(ping) 1회.
 *  - cron (10분마다)                  Render ping + 노드 침묵 감시(기록은 바뀔 때 · 1시간마다).
 *  - POST /mcp    (MCP)               원격 MCP 서버(JSON-RPC 2.0 Streamable HTTP).
 *                                     initialize / tools/list / tools/call — Claude 웹 커넥터·데스크톱·Claude Code 가
 *                                     복붙 없이 4-AI 허브 상태를 읽고 턴을 제출한다.
 *
 * 개인정보 없음: 화이트리스트 필드만 저장한다(호스트 별칭·CPU·메모리·디스크·동기화 시각).
 * 무료 한도: 요청 10만/일, CPU 10ms/호출, KV 쓰기 1천/일(00:00 UTC 초기화).
 *   2026-12-07 05:52 KST 실측: 하루 쓰기 예산 ≈ 1,300건(노드 576 · tick 288 · 4ai 상태 288 · 빈 ack 144)
 *   → fetch 경로 put 이 예외로 죽어 /push · POST /4ai/state 가 500(1101). 그래서
 *   · 모든 KV 쓰기는 kvPut/kvDel 로 — 실패하면 1101 대신 503 + 실제 오류 문구(detail) + retry_after_s.
 *   · 노드 기록 9분에 한 번(중요 필드가 바뀌면 바로), tick 기록은 바뀔 때 · 1시간마다, 4ai 상태는
 *     pipeline_at 만 바뀐 게시를 건너뜀(30분 심장박동), history 는 줄이 바뀔 때만, 빈 ack 는 쓰지 않음.
 *   예산(5분 push 기준): 노드 ≈ 320 · tick ≈ 30 · 4ai ≈ 150~250 · 제출·LLM ≈ 100 → 약 600~700/일.
 */

const HUB_URL = "https://pickle-fleet-hub.watersun79.workers.dev";
const STALE_SEC = 20 * 60;          // 20분 넘게 소식 없으면 침묵으로 본다
const MAX_BODY = 4096;              // push 본문 상한
const ALLOWED_FIELDS = [
  "id", "role", "cpu_pct", "mem_used_mb", "mem_total_mb", "load1",
  "disk_pct", "uptime_s", "workers_ok", "tests_ok", "head", "sync_age_s",
  "a1_ready", "note",
  "4ai_round", "4ai_turn", "4ai_progress", "4ai_consensus", "4ai_reward", "4ai_agents",
];

function json(obj, status = 200) {
  return new Response(JSON.stringify(obj), {
    status,
    headers: { "content-type": "application/json; charset=utf-8", "cache-control": "no-store" },
  });
}

function text(s, status = 200) {
  return new Response(s, { status, headers: { "content-type": "text/plain; charset=utf-8" } });
}

function nowSec() { return Math.floor(Date.now() / 1000); }

// 타이밍 공격을 피하려고 길이부터 맞춘 뒤 비교한다.
function tokenOk(header, expected) {
  if (!expected) return false;
  const given = (header || "").replace(/^Bearer\s+/i, "");
  if (given.length !== expected.length) return false;
  let diff = 0;
  for (let i = 0; i < given.length; i++) diff |= given.charCodeAt(i) ^ expected.charCodeAt(i);
  return diff === 0;
}

function sanitize(body) {
  const out = {};
  for (const k of ALLOWED_FIELDS) {
    if (body[k] === undefined || body[k] === null) continue;
    const v = body[k];
    if (typeof v === "string") out[k] = v.slice(0, 160);
    else if (typeof v === "number" && Number.isFinite(v)) out[k] = Math.round(v * 100) / 100;
    else if (typeof v === "boolean") out[k] = v;
  }
  return out;
}

// ── 4-AI 통합 협업 허브 (/4ai/*) ─────────────────────────────────────────────
// 오라클이 10분마다 폴링해 가져가고, 합의 결과를 다시 올린다. 오라클 인바운드 포트는 열지 않는다.
const FOURAI_MAX = 16384;          // 제출 1건 본문 상한
const FOURAI_STATE_MAX = 32768;    // 합의 상태 상한
const FOURAI_QUEUE_CAP = 200;      // 밀린 제출 상한
const FOURAI_HISTORY_CAP = 20;
const FOURAI_AGENTS = [
  ["chatgpt", "FOURAI_TOKEN_CHATGPT"],
  ["gemini", "FOURAI_TOKEN_GEMINI"],
  ["claude", "FOURAI_TOKEN_CLAUDE"],
  ["pickle", "FOURAI_TOKEN_PICKLE"],
];

function scrubText(s) {
  return String(s)
    .replace(/01[016789][-\s.]?\d{3,4}[-\s.]?\d{4}/g, "[PII:phone]")
    .replace(/\b\d{6}[-\s]?\d{7}\b/g, "[PII:rrc]")
    .replace(/\b(?:\d{4}[-\s]?){3}\d{4}\b/g, "[PII:card]")
    .replace(/[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}/g, "[PII:email]");
}

function scrubDeep(v, depth = 0) {
  if (depth > 6) return null;
  if (typeof v === "string") return scrubText(v).slice(0, 4000);
  if (typeof v === "number" || typeof v === "boolean" || v === null) return v;
  if (Array.isArray(v)) return v.slice(0, 40).map((x) => scrubDeep(x, depth + 1));
  if (typeof v === "object") {
    const out = {};
    for (const [k, x] of Object.entries(v).slice(0, 40)) out[scrubText(k).slice(0, 80)] = scrubDeep(x, depth + 1);
    return out;
  }
  return null;
}

function agentForToken(header, env) {
  for (const [agent, varName] of FOURAI_AGENTS) {
    if (tokenOk(header, env[varName])) return agent;
  }
  if (tokenOk(header, env.FOURAI_AGENT_TOKEN)) return "shared";
  return null;
}

async function fouraiQueue(env) {
  try {
    const raw = await env.FLEET_KV.get("4ai:queue");
    const arr = raw ? JSON.parse(raw) : [];
    return Array.isArray(arr) ? arr : [];
  } catch {
    return [];
  }
}

// 같은 회차(round_id + at) 항목은 한 번만 남긴다. 오라클은 한 회차를 여러 번 POST /4ai/state 로
// 밀기 때문에 예전에는 같은 줄이 5번씩 쌓였다(2026-12-06 실측: 5중복). 읽기·쓰기 양쪽에 적용한다.
function dedupeHistory(arr) {
  const seen = new Set();
  const out = [];
  for (const it of arr) {
    if (!it || typeof it !== "object") continue;
    const key = `${it.round_id ?? ""}|${it.at ?? ""}`;
    if (seen.has(key)) continue;
    seen.add(key);
    out.push(it);
  }
  return out;
}

async function fouraiHistory(env) {
  try {
    const raw = await env.FLEET_KV.get("4ai:history");
    const arr = raw ? JSON.parse(raw) : [];
    return Array.isArray(arr) ? dedupeHistory(arr) : [];
  } catch {
    return [];
  }
}

async function nodeIds(env) {
  const raw = await env.FLEET_KV.get("nodes");
  if (!raw) return [];
  try { const a = JSON.parse(raw); return Array.isArray(a) ? a : []; } catch { return []; }
}

// ── KV 쓰기 — 무료 한도 안에서, 실패해도 Worker 가 예외(1101)로 죽지 않게 ───────────────
const NODE_MIN_WRITE_S = 9 * 60;    // 같은 노드 기록은 9분에 한 번(5분 push 면 한 번 걸러, 10분 push 면 매번)
const NODE_KEY_FIELDS = ["role", "workers_ok", "tests_ok", "head", "a1_ready", "note",
  "4ai_round", "4ai_turn", "4ai_progress"];   // 이 값이 바뀌면 9분을 기다리지 않고 바로 쓴다
const TICK_HEARTBEAT_S = 60 * 60;   // tick 기록은 침묵 목록 · DB 결과가 바뀌거나 1시간마다
const RENDER_EVERY_S = 30 * 60;     // Render 깨우기 간격 — 크론 시각으로 정해 KV 에 따로 적지 않는다
const STATE_HEARTBEAT_S = 30 * 60;  // 4ai 상태가 pipeline_at 만 다르면 30분에 한 번만 다시 쓴다
let lastKvError = null;             // 이 isolate 가 본 마지막 KV 쓰기 오류(진단용 · 최선 노력)

class KvWriteError extends Error {
  constructor(info) { super(info.detail); this.name = "KvWriteError"; this.info = info; }
}

function kvQuotaError(msg) { return /limit exceeded|free usage limit|10048|quota/i.test(String(msg || "")); }

function secondsToUtcMidnight(nowMs = Date.now()) {
  const d = new Date(nowMs);
  const next = Date.UTC(d.getUTCFullYear(), d.getUTCMonth(), d.getUTCDate() + 1);
  return Math.max(1, Math.ceil((next - nowMs) / 1000));
}

async function kvWrite(env, op, key, value, opts) {
  try {
    if (op === "delete") await env.FLEET_KV.delete(key);
    else if (opts) await env.FLEET_KV.put(key, value, opts);
    else await env.FLEET_KV.put(key, value);
  } catch (e) {
    const detail = scrubText(String((e && e.message) || e)).slice(0, 200);
    lastKvError = { ts: nowSec(), op, key: String(key).split(":")[0], detail, quota: kvQuotaError(detail) };
    throw new KvWriteError(lastKvError);
  }
}
function kvPut(env, key, value, opts) { return kvWrite(env, "put", key, value, opts); }
function kvDel(env, key) { return kvWrite(env, "delete", key); }

function kvFailResponse(info) {
  const retry = info.quota ? secondsToUtcMidnight() : 60;
  const res = json({ ok: false, error: "kv_write_failed", op: info.op, key: info.key, detail: info.detail,
    quota: info.quota, retry_after_s: retry }, 503);
  res.headers.set("retry-after", String(retry));
  return res;
}

function sameJson(a, b) { return JSON.stringify(a) === JSON.stringify(b); }
function withoutPipelineAt(obj) {
  if (!obj || typeof obj !== "object") return obj;
  const { pipeline_at: _ignored, ...rest } = obj;
  return rest;
}

async function fouraiSubmit(authHeader, body, env) {
  const who = agentForToken(authHeader, env);
  if (!who) return { status: 401, body: { error: "unauthorized" } };
  if (!body || typeof body !== "object") return { status: 400, body: { error: "bad_body" } };
  if (JSON.stringify(body).length > FOURAI_MAX) return { status: 413, body: { error: "body_too_large" } };
  if (who !== "shared" && body.agent && String(body.agent).toLowerCase() !== who) {
    return { status: 403, body: { error: "agent_token_mismatch" } };
  }
  const agent = who === "shared" ? String(body.agent || "").toLowerCase() : who;
  if (!FOURAI_AGENTS.some(([a]) => a === agent)) return { status: 400, body: { error: "agent_unknown" } };
  if (!Array.isArray(body.claims) || body.claims.length === 0 || body.claims.length > 20) {
    return { status: 422, body: { error: "claims_invalid" } };
  }
  const recv = nowSec();
  const subId = String(body.submission_id || `w-${recv}-${agent}-${Math.random().toString(16).slice(2, 8)}`).slice(0, 80);
  const clean = scrubDeep({ ...body, agent, submission_id: subId });
  const key = `4ai:q:${String(recv).padStart(10, "0")}-${agent}-${Math.random().toString(16).slice(2, 8)}`;
  await kvPut(env, key, JSON.stringify({ received_ts: recv, body: clean }));
  const queue = await fouraiQueue(env);
  queue.push(key);
  if (queue.length > FOURAI_QUEUE_CAP) {
    const drop = queue.splice(0, queue.length - FOURAI_QUEUE_CAP);
    for (const k of drop) await kvDel(env, k);
  }
  await kvPut(env, "4ai:queue", JSON.stringify(queue));
  return { status: 200, body: { ok: true, submission_id: subId, agent, queued: true } };
}

async function handlePush(request, env) {
  if (!tokenOk(request.headers.get("authorization"), env.HUB_TOKEN)) {
    return json({ error: "unauthorized" }, 401);
  }
  const raw = await request.text();
  if (raw.length > MAX_BODY) return json({ error: "body_too_large" }, 413);
  let body;
  try { body = JSON.parse(raw); } catch { return json({ error: "bad_json" }, 400); }
  const rec = sanitize(body);
  const id = (rec.id || "").toLowerCase();
  if (!/^[a-z0-9_-]{1,24}$/.test(id)) return json({ error: "bad_id" }, 400);

  const record = { ...rec, id, recv_ts: nowSec() };
  let prev = null;
  try { prev = JSON.parse((await env.FLEET_KV.get(`node:${id}`)) || "null"); } catch { prev = null; }
  if (prev && typeof prev === "object") {
    const age = record.recv_ts - (Number(prev.recv_ts) || 0);
    const keyChanged = NODE_KEY_FIELDS.some((f) => !sameJson(prev[f], record[f]));
    if (!keyChanged && age >= 0 && age < NODE_MIN_WRITE_S) {
      // 같은 노드의 잦은 심장박동은 KV 에 쓰지 않는다 — 침묵 판정(20분)은 9분 기록으로 충분하다.
      return json({ ok: true, id, stored: false, recv_ts: prev.recv_ts, next_write_in_s: NODE_MIN_WRITE_S - age });
    }
  }
  await kvPut(env, `node:${id}`, JSON.stringify(record));

  const ids = await nodeIds(env);
  if (!ids.includes(id)) {
    ids.push(id);
    await kvPut(env, "nodes", JSON.stringify(ids.sort()));
  }
  return json({ ok: true, id, stored: true, recv_ts: record.recv_ts });
}

async function buildStatus(env) {
  const ids = await nodeIds(env);
  const now = nowSec();
  const nodes = {};
  for (const id of ids) {
    const raw = await env.FLEET_KV.get(`node:${id}`);
    if (!raw) continue;
    let rec;
    try { rec = JSON.parse(raw); } catch { continue; }
    const age = now - (rec.recv_ts || 0);
    nodes[id] = { ...rec, age_s: age, ok: age <= STALE_SEC };
  }
  const renderUrl = env.RENDER_URL || "";
  const renderLast = Number(await env.FLEET_KV.get("render:last_ok") || 0);
  return {
    ok: true,
    now: now,
    stale_after_s: STALE_SEC,
    nodes,
    render: renderUrl
      ? { url: renderUrl, last_ok_ts: renderLast || null, last_ok_age_s: renderLast ? now - renderLast : null }
      : null,
  };
}

async function pingRender(env) {
  if (!env.RENDER_URL) return { skipped: "no RENDER_URL" };
  const started = Date.now();
  try {
    const r = await fetch(env.RENDER_URL, { method: "GET", redirect: "follow" });
    const ms = Date.now() - started;
    if (r.ok) { try { await kvPut(env, "render:last_ok", String(nowSec())); } catch { /* 깨우기는 이미 됐다 */ } }
    return { ok: r.ok, status: r.status, ms };
  } catch (e) {
    return { ok: false, error: String(e).slice(0, 160) };
  }
}

// 이 크론 시각에 Render 를 깨울 차례인가 — 10분 크론의 :00 · :30 회차(30분에 1번).
// 예전에는 마지막 깨운 시각을 KV(render:last_ping_ts)에 적어 간격을 쟀는데, 그게 하루 58건을 썼다.
function renderDue(slotSec) {
  return Math.floor(slotSec / 600) % Math.round(RENDER_EVERY_S / 600) === 0;
}

async function tick(env, slotSec) {
  const res = { ts: nowSec(), render: null, stale: [], db: null };
  // 1) Render 무료 웹서비스는 15분 무트래픽이면 잔다.
  //    워크스페이스 무료 인스턴스 시간이 750h/월 하나뿐이라 상시 가동(720h)은 다른 서비스를 굶긴다.
  //    그래서 30분에 1번만 깨워 콜드스타트를 줄이고, 소모는 월 30시간 안쪽으로 둔다.
  const now = res.ts;
  const slot = Number.isFinite(slotSec) ? slotSec : now;
  if (!env.RENDER_URL) {
    res.render = { skipped: "no RENDER_URL" };
  } else if (renderDue(slot)) {
    res.render = await pingRender(env);
  } else {
    res.render = { skipped: "not_due", every_s: RENDER_EVERY_S };
  }

  // 2) 노드 침묵 감시
  const st = await buildStatus(env);
  for (const [id, n] of Object.entries(st.nodes)) if (!n.ok) res.stale.push(id);

  // 3) D1 이 붙어 있으면 이력 한 줄(선택 사항)
  if (env.DB) {
    try {
      await env.DB.prepare(
        "INSERT INTO fleet_ticks (ts, render_ok, stale_nodes, node_count) VALUES (?, ?, ?, ?)"
      ).bind(res.ts, res.render && res.render.ok ? 1 : 0, res.stale.join(","), Object.keys(st.nodes).length).run();
      res.db = "ok";
    } catch (e) {
      res.db = String(e).slice(0, 160);
    }
  }
  // 4) 기록 — 침묵 목록 · DB 결과가 바뀌었거나 1시간이 지났을 때만(10분 cron 이 매번 쓰면 144건/일).
  let prev = null;
  try { prev = JSON.parse((await env.FLEET_KV.get("last_tick")) || "null"); } catch { prev = null; }
  // Render 는 깨울 때마다가 아니라 성공 · 실패가 뒤바뀔 때만 적는다(성공 시각은 render:last_ok 가 맡는다).
  const pinged = !!(res.render && res.render.ok !== undefined);
  res.render_ok = pinged ? !!res.render.ok : (prev && prev.render_ok !== undefined ? prev.render_ok : null);
  const changed = !prev || !sameJson(prev.stale, res.stale) || prev.db !== res.db ||
    (prev.render_ok ?? null) !== res.render_ok;
  if (changed || now - (Number(prev.ts) || 0) >= TICK_HEARTBEAT_S) {
    await kvPut(env, "last_tick", JSON.stringify(res));
    res.stored = true;
  } else {
    res.stored = false;
  }
  return res;
}

// ── MCP(Model Context Protocol) 원격 서버 — /mcp ─────────────────────────────
// JSON-RPC 2.0 Streamable HTTP. 세션·SSE 없이 매 요청 완결형(stateless) — Workers 무료 티어에 맞춘다.
// Claude 웹 커넥터는 헤더 인증을 못 넣으므로 submit_4ai_turn 은 arguments.token 도 받는다.
const SERVER_NAME = "pickle-fleet-hub";
const SERVER_VERSION = "1.0.0";
const MCP_SUPPORTED = ["2025-06-18", "2025-03-26", "2024-11-05"];
const MCP_DEFAULT = "2025-03-26";
const MCP_MAX = 32768;              // MCP 요청 본문 상한

const CORS_HEADERS = {
  "access-control-allow-origin": "*",
  "access-control-allow-methods": "GET, POST, OPTIONS, DELETE",
  "access-control-allow-headers": "content-type, authorization, accept, mcp-protocol-version, mcp-session-id, last-event-id",
  "access-control-expose-headers": "mcp-session-id, mcp-protocol-version",
  "access-control-max-age": "86400",
};

function mcpJson(obj, status = 200) {
  return new Response(JSON.stringify(obj), {
    status,
    headers: { ...CORS_HEADERS, "content-type": "application/json; charset=utf-8", "cache-control": "no-store" },
  });
}
function rpcOk(id, result) { return { jsonrpc: "2.0", id, result }; }
function rpcErr(id, code, message) {
  return { jsonrpc: "2.0", id: id === undefined ? null : id, error: { code, message } };
}
function mcpNoContent(status = 202) { return new Response(null, { status, headers: CORS_HEADERS }); }
function clip(s, n = 400) { const t = s === undefined || s === null ? "" : String(s); return t.length > n ? t.slice(0, n) + "…" : t; }
function toolResult(payload, isError = false) {
  return {
    content: [{ type: "text", text: JSON.stringify(payload, null, 1) }],
    structuredContent: payload,
    isError,
  };
}

const MCP_TOOLS = [
  {
    name: "get_4ai_state",
    title: "4-AI 파이프라인 현재 상태",
    description:
      "4-AI 통합 협업 허브의 현재 라운드 상태를 읽는다. 다음에 답할 AI(pipeline.current), 진행도, " +
      "pipeline_handoff(앞 턴이 넘긴 [확정]·[미검증]·[다음 할 일]), 합의 점수·강화학습 보상, 최근 회차 이력을 돌려준다. " +
      "인증 없이 누구나 읽는다. 턴을 제출하기 전에 먼저 이것으로 내 차례인지 확인한다.",
    inputSchema: {
      type: "object",
      properties: {
        history_limit: { type: "integer", minimum: 1, maximum: 10, default: 5, description: "최근 회차 요약을 몇 개까지 볼지" },
        include_full_state: { type: "boolean", default: false, description: "true 면 원본 state JSON 전체(최대 32KB)를 함께 넣는다" },
      },
      additionalProperties: false,
    },
    annotations: { readOnlyHint: true, destructiveHint: false, openWorldHint: false },
  },
  {
    name: "get_4ai_guide",
    title: "4-AI 참여 규칙·제출 스키마",
    description:
      "4-AI 허브 참여 규칙(순서 1 ChatGPT → 2 Claude → 3 Gemini → 4 피클)과 제출 JSON 스키마, " +
      "합의·보상 계산 방식을 마크다운으로 돌려준다. 제출 형식을 모를 때 읽는다. 인증 불필요.",
    inputSchema: { type: "object", properties: {}, additionalProperties: false },
    annotations: { readOnlyHint: true, destructiveHint: false, openWorldHint: false },
  },
  {
    name: "get_fleet_status",
    title: "오라클 1·2호기 실시간 상태",
    description:
      "오라클 Always Free 1·2호기의 마지막 상태(CPU·메모리·디스크·load·업타임·테스트·동기화 시각)와 " +
      "마지막 수신 후 경과 초, 침묵(20분) 판정을 돌려준다. 인증 불필요.",
    inputSchema: {
      type: "object",
      properties: {
        node: { type: "string", enum: ["h1", "h2"], description: "한 호기만 볼 때 지정한다. 생략하면 둘 다" },
      },
      additionalProperties: false,
    },
    annotations: { readOnlyHint: true, destructiveHint: false, openWorldHint: false },
  },
  {
    name: "submit_4ai_turn",
    title: "4-AI 턴 제출",
    description:
      "내 4-AI 턴 산출물(claims)을 허브 큐에 넣는다. 오라클이 10분 이내에 그 턴으로 반영한다. " +
      "인증: HTTP Authorization: Bearer <내 슬롯 토큰> 또는 arguments.token. " +
      "헤더를 못 넣는 클라이언트(Claude 웹 커넥터)는 token 인자를 쓴다. " +
      "개인정보(전화·주민번호·카드·이메일)는 저장 전에 [PII:kind] 로 치환된다. 순서가 아니면 오라클이 거절한다.",
    inputSchema: {
      type: "object",
      properties: {
        agent: { type: "string", enum: ["chatgpt", "claude", "gemini", "pickle"], description: "제출하는 AI 슬롯" },
        token: { type: "string", description: "내 슬롯 토큰. Authorization 헤더를 쓸 수 없을 때만 넣는다. 응답에 되돌려주지 않는다." },
        claims: {
          type: "array", minimum: 1, maximum: 20,
          description: "주장 목록(1~20개). status 는 확정·미검증·가설 중 하나, 발췌가 직접 뒷받침할 때만 확정.",
          items: {
            type: "object",
            properties: {
              key: { type: "string", description: "짧고 안정적인 이름 (예: memory.hot_limit)" },
              text: { type: "string", description: "주장 한 문장" },
              status: { type: "string", enum: ["확정", "미검증", "가설"] },
              confidence: { type: "number", minimum: 0, maximum: 1 },
              stance: { type: "string", enum: ["support", "refute"] },
              refutes: { type: "array", items: { type: "string" } },
              evidence: { type: "array", items: { type: "object" } },
            },
            required: ["key", "text"],
            additionalProperties: true,
          },
        },
        canonical_sha: { type: "string", description: "읽은 기준본 지문(state.canonical_sha)" },
        submission_id: { type: "string", description: "같은 id 는 한 번만 센다. 생략하면 서버가 만든다." },
        created_at: { type: "string" },
        next_actions: { type: "array", items: { type: "string" } },
        notes: { type: "string" },
      },
      required: ["claims"],
      additionalProperties: false,
    },
    annotations: { readOnlyHint: false, destructiveHint: false, idempotentHint: true, openWorldHint: false },
  },
  {
    name: "get_4ai_brief",
    title: "허브 한 장 요약(감시용)",
    description:
      "4-AI 허브 전체를 ~1KB 한 장으로 돌려준다: level(ok·warn·critical)과 이유, 호기별 생존·시험·HEAD, " +
      "배포(build·in_sync·selfupdate), 허브 의사 코드, 파이프라인 진행, 무료 한도 사용량, 어제 하루 요약(daily). " +
      "매시 감시는 이것 하나로 충분하다 — get_4ai_state(include_full_state) · get_fleet_status 는 level 이 ok 가 아닐 때만. 인증 불필요.",
    inputSchema: {
      type: "object",
      properties: {
        include_daily: { type: "boolean", default: true, description: "false 면 어제 하루 요약(daily)을 뺀다(더 짧게)" },
      },
      additionalProperties: false,
    },
    annotations: { readOnlyHint: true, destructiveHint: false, openWorldHint: false },
  },
  {
    name: "ack_pickle_inbox",
    title: "피클 인수인계 받기",
    description:
      "get_4ai_brief 의 pickle_inbox 를 읽은 뒤 부른다 — 그 호기(node) 큐를 seq(= pickle_inbox.ack_upto)까지 받은 것으로 적는다. " +
      "오라클이 다음 회차(1호기 10분 · 2호기 30분)에 그 순번까지 지운다. 공개된 묶음의 ack_upto 를 넘는 순번은 ack_upto 로 줄인다" +
      "(보지 못한 항목은 지워지지 않는다). 인증: 피클 슬롯 토큰(Authorization 헤더 또는 arguments.token).",
    inputSchema: {
      type: "object",
      properties: {
        node: { type: "string", enum: ["h1", "h2"], description: "pickle_inbox.node" },
        seq: { type: "integer", minimum: 1, description: "pickle_inbox.ack_upto" },
        token: { type: "string", description: "피클 슬롯 토큰. Authorization 헤더를 쓸 수 없을 때만. 응답에 되돌려주지 않는다." },
      },
      required: ["node", "seq"],
      additionalProperties: false,
    },
    annotations: { readOnlyHint: false, destructiveHint: false, idempotentHint: true, openWorldHint: false },
  },
];

async function toolGet4aiState(args, env) {
  const limit = Math.max(1, Math.min(10, Number(args.history_limit ?? 5) || 5));
  const queue = await fouraiQueue(env);
  const hist = (await fouraiHistory(env)).slice(0, limit);
  const raw = await env.FLEET_KV.get("4ai:state");
  const base = { hub: HUB_URL, fetched_at: new Date().toISOString(), queued: queue.length };
  if (!raw) {
    return toolResult({ ...base, ok: false, error: "no_state_yet", hint: "오라클이 첫 라운드를 게시하면 채워진다. 지금은 /4ai/guide 로 규칙만 읽을 수 있다." });
  }
  let state;
  try { state = JSON.parse(raw); } catch { return toolResult({ ...base, ok: false, error: "bad_state" }, true); }
  const pl = state.pipeline && typeof state.pipeline === "object" ? state.pipeline : {};
  const list = (arr) => (Array.isArray(arr) ? arr.slice(0, 8).map((c) => ({
    key: c && c.key, text: clip(c && c.text, 400), status: c && c.status,
    consensus: c && c.consensus, agents: c && Array.isArray(c.agents) ? c.agents : undefined,
  })) : []);
  const payload = {
    ...base,
    ok: true,
    round_id: state.round_id ?? null,
    question: state.question ?? null,
    at: state.at ?? null,
    quorum: state.quorum ?? null,
    consensus_score: state.consensus_score ?? null,
    rl_4ai_reward: state.rl_4ai_reward ?? null,
    reward_max: state.reward_max ?? null,
    pipeline: {
      order: pl.order ?? null, status: pl.status ?? null, progress: pl.progress ?? null,
      current: pl.current ?? null, current_role: pl.current_role ?? null,
      question: pl.question ?? undefined,
      turns: Array.isArray(pl.turns)
        ? pl.turns.map((t) => ({ seq: t.seq, agent: t.agent, status: t.status, mode: t.mode, completed_at: t.completed_at }))
        : undefined,
    },
    pipeline_handoff: state.pipeline_handoff ?? null,
    next_actions: Array.isArray(state.next_actions) ? state.next_actions.slice(0, 8).map((x) => clip(x, 300)) : [],
    confirmed: list(state.confirmed),
    unverified: list(state.unverified),
    conflicts: Array.isArray(state.conflicts)
      ? { count: state.conflicts.length, items: state.conflicts.slice(0, 5).map((c) => ({ key: c && c.key, text: clip(c && c.text, 300) })) }
      : null,
    agent_reliability: state.agent_reliability ?? null,
    promoted: state.promoted ?? null,
    history: hist,
  };
  if (args.include_full_state === true) payload.state = state;
  return toolResult(payload);
}

async function toolGet4aiGuide(env) {
  const md = await env.FLEET_KV.get("4ai:guide");
  const payload = {
    hub: HUB_URL,
    fetched_at: new Date().toISOString(),
    ok: true,
    order: ["chatgpt", "claude", "gemini", "pickle"],
    submit_schema: {
      agent: "chatgpt|claude|gemini|pickle",
      canonical_sha: "state.canonical_sha",
      claims: [{ key: "주제.항목", text: "한 문장", status: "확정|미검증|가설", confidence: "0.0~1.0", stance: "support|refute", evidence: [{ kind: "doc", ref: "파일:줄", excerpt: "…" }] }],
      next_actions: ["다음 회차에 확인할 것"],
    },
    guide_markdown: md || "# 4-AI hub\n\n참여 안내가 아직 게시되지 않았다. get_4ai_state 로 상태를 읽어라.\n",
  };
  return toolResult(payload);
}

// 한 장 요약 — 피클 AI 의 매시 감시가 get_4ai_state(전체 ~32KB) + get_fleet_status 대신 이것 하나(~1KB)를
// 읽게 한다(2026-12-08). KV 읽기만(쓰기 0). 같은 내용은 /status · /4ai/state 로 이미 공개돼 있어 인증이 없다.
const BRIEF_STATE_STALE_S = 50 * 60;  // 회차 게시는 10분 크론 + 30분 심장박동 — 50분 넘게 묵으면 위급
async function readState(env) {
  try { return JSON.parse((await env.FLEET_KV.get("4ai:state")) || "null"); } catch { return null; }
}

async function readPickleAck(env) {
  try {
    const v = JSON.parse((await env.FLEET_KV.get("4ai:pickle_ack")) || "null");
    return v && typeof v === "object" ? v : null;
  } catch { return null; }
}

// 자가 치유 이력(허브 four_ai_hub/heal.py 가 게시한 hub.heal) — 지난 24시간 무늬별 수 · 되풀이 · 켜진 깃발 · 마지막 3건.
function briefHeal(hub) {
  const h = hub.heal && typeof hub.heal === "object" ? hub.heal : null;
  if (!h) return null;
  return {
    count_24h: h.count_24h && typeof h.count_24h === "object" ? h.count_24h : {},
    recurring: Array.isArray(h.recurring) ? h.recurring.slice(0, 8) : [],
    flags: h.flags && typeof h.flags === "object" ? h.flags : {},
    last: Array.isArray(h.last) ? h.last.slice(0, 3) : [],
  };
}

// 피클 인수인계 큐(허브 four_ai_hub/handoff.py 가 게시한 hub.pickle_inbox) + 피클이 이미 받았다고 한 순번.
function briefInbox(hub, ack) {
  const b = hub.pickle_inbox && typeof hub.pickle_inbox === "object" ? hub.pickle_inbox : null;
  if (!b) return null;
  const node = typeof b.node === "string" ? b.node : null;
  const acked = ack && node && Number.isInteger(ack[node]) ? ack[node] : null;
  return { ...b, ack_received: acked, ack_hint: b.pending ? `ack_pickle_inbox {node: "${node}", seq: ${b.ack_upto}}` : null };
}

async function buildBrief(env, includeDaily = true, preState, preStatus) {
  const st = preStatus || await buildStatus(env);
  const state = preState !== undefined ? preState : await readState(env);
  const hub = state && state.hub && typeof state.hub === "object" ? state.hub : {};
  const pl = state && state.pipeline && typeof state.pipeline === "object" ? state.pipeline : {};
  const nodes = {};
  for (const [id, n] of Object.entries(st.nodes)) {
    nodes[id] = {
      ok: n.ok === true, age_s: n.age_s, tests_ok: n.tests_ok ?? null,
      head: n.head ? String(n.head).slice(0, 12) : null, cpu_pct: n.cpu_pct ?? null, disk_pct: n.disk_pct ?? null,
    };
  }
  const quota = {};
  for (const [k, q] of Object.entries(hub.quota && typeof hub.quota === "object" ? hub.quota : {})) {
    if (q && typeof q === "object") quota[k] = `${q.used}/${q.limit} ${q.state}${q.rest_until ? " ~" + q.rest_until : ""}`;
  }
  const at = state && state.pipeline_at ? Date.parse(state.pipeline_at) : NaN;
  const stateAge = Number.isFinite(at) ? Math.max(0, Math.round((Date.now() - at) / 1000)) : null;
  const doctor = hub.doctor && typeof hub.doctor === "object"
    ? { level: hub.doctor.level ?? null, codes: Array.isArray(hub.doctor.codes) ? hub.doctor.codes.slice(0, 10) : [] }
    : null;
  const why = [];
  for (const [id, n] of Object.entries(nodes)) if (!n.ok) why.push(`node_silent:${id}`);
  if (!state) why.push("no_state");
  else if (stateAge === null || stateAge > BRIEF_STATE_STALE_S) why.push("state_stale");
  let level = why.length ? "critical" : "ok";
  if (level === "ok" && doctor && (doctor.level === "warn" || doctor.level === "critical")) level = doctor.level;
  const last = hub.last_selfupdate && typeof hub.last_selfupdate === "object" ? hub.last_selfupdate : {};
  const out = {
    ok: true, now: st.now, level, why,
    nodes,
    hub: {
      build: hub.build ?? null, in_sync: hub.in_sync ?? null,
      selfupdate: last.action ? `${last.action} ${last.at || ""}`.trim() : null, lease: hub.lease ?? null,
    },
    doctor,
    pipeline: {
      round_id: state ? state.round_id ?? null : null, progress: pl.progress ?? null, current: pl.current ?? null,
      state_age_s: stateAge,
    },
    quota,
    render_age_s: st.render ? st.render.last_ok_age_s ?? null : null,
  };
  out.auto_healed = briefHeal(hub);
  out.pickle_inbox = briefInbox(hub, hub.pickle_inbox ? await readPickleAck(env) : null);
  if (includeDaily) out.daily = hub.daily ?? null;
  return out;
}

// 피클 받기 — 그 호기 큐를 seq 까지 받은 것으로 적는다(KV 쓰기는 순번이 오를 때만 1건).
// 공개된 묶음(hub.pickle_inbox)이 그 호기 것이면 ack_upto 를 넘지 않게 줄인다 — 보지 못한 항목을 지우지 않게.
async function pickleAck(env, node, seq) {
  if (node !== "h1" && node !== "h2") return { status: 400, body: { ok: false, error: "bad_node" } };
  let n = Number(seq);
  if (!Number.isInteger(n) || n < 1 || n > 1e9) return { status: 400, body: { ok: false, error: "bad_seq" } };
  const state = await readState(env);
  const pub = state && state.hub && state.hub.pickle_inbox;
  let capped = false;
  if (pub && pub.node === node && Number.isInteger(pub.ack_upto) && n > pub.ack_upto) { n = pub.ack_upto; capped = true; }
  const cur = (await readPickleAck(env)) || {};
  if (Number.isInteger(cur[node]) && cur[node] >= n) {
    return { status: 200, body: { ok: true, node, seq: n, stored: false, capped } };
  }
  cur[node] = n;
  cur.at = new Date().toISOString();
  await kvPut(env, "4ai:pickle_ack", JSON.stringify(cur));
  return { status: 200, body: { ok: true, node, seq: n, stored: true, capped,
    note: "오라클이 다음 회차(1호기 10분 · 2호기 30분)에 그 순번까지 지운다" } };
}

async function toolAckPickleInbox(args, request, env) {
  const headerTok = (request.headers.get("authorization") || "").replace(/^Bearer\s+/i, "").trim();
  const argTok = typeof args.token === "string" ? args.token.trim() : "";
  const token = headerTok || argTok;
  if (agentForToken(`Bearer ${token}`, env) !== "pickle") {
    return toolResult({ ok: false, error: "unauthorized", hint: "피클 슬롯 토큰(FOURAI_TOKEN_PICKLE)이 필요하다." }, true);
  }
  const out = await pickleAck(env, String(args.node || ""), args.seq);
  return toolResult({ hub: HUB_URL, ...out.body }, out.status !== 200);
}

async function toolGet4aiBrief(args, env) {
  return toolResult({ hub: HUB_URL, fetched_at: new Date().toISOString(), ...(await buildBrief(env, args.include_daily !== false)) });
}

async function toolGetFleetStatus(args, env) {
  const st = await buildStatus(env);
  const pick = typeof args.node === "string" ? String(args.node).toLowerCase() : "";
  const nodes = pick && st.nodes[pick] ? { [pick]: st.nodes[pick] } : st.nodes;
  const payload = {
    hub: HUB_URL,
    fetched_at: new Date().toISOString(),
    ok: true,
    now: st.now,
    stale_after_s: st.stale_after_s,
    nodes,
    summary: Object.entries(nodes).map(([id, n]) => ({
      id, ok: n.ok === true, age_s: n.age_s, cpu_pct: n.cpu_pct ?? null,
      load1: n.load1 ?? null, mem_used_mb: n.mem_used_mb ?? null, mem_total_mb: n.mem_total_mb ?? null,
      tests_ok: n.tests_ok ?? null, workers_ok: n.workers_ok ?? null, head: n.head ?? null,
      turn_4ai: n["4ai_turn"] ?? null, progress_4ai: n["4ai_progress"] ?? null, reward_4ai: n["4ai_reward"] ?? null,
    })),
    render: st.render,
  };
  if (pick && !st.nodes[pick]) payload.note = `노드 '${pick}' 의 상태가 아직 없다`;
  return toolResult(payload);
}

async function toolSubmit4aiTurn(args, request, env) {
  const headerTok = (request.headers.get("authorization") || "").replace(/^Bearer\s+/i, "").trim();
  const argTok = typeof args.token === "string" ? args.token.trim() : "";
  const token = headerTok || argTok;
  if (!token) {
    return toolResult({
      ok: false, error: "unauthorized", hub: HUB_URL,
      hint: "Authorization: Bearer <슬롯 토큰> 헤더나 arguments.token 이 필요하다. 토큰은 사람이 각 AI 에게 따로 준다.",
    }, true);
  }
  const body = {};
  for (const k of ["agent", "claims", "canonical_sha", "submission_id", "created_at", "next_actions", "notes", "round_id", "meta"]) {
    if (args[k] !== undefined) body[k] = args[k];
  }
  const out = await fouraiSubmit(`Bearer ${token}`, body, env);
  if (out.status !== 200) {
    return toolResult({ ok: false, hub: HUB_URL, status: out.status, ...out.body }, true);
  }
  // 차례 안내: 오라클은 자기 차례가 아니면 큐에서 거절한다. 미리 알려 준다.
  let turn = null;
  try {
    const raw = await env.FLEET_KV.get("4ai:state");
    const st = raw ? JSON.parse(raw) : null;
    const pl = st && st.pipeline ? st.pipeline : null;
    if (pl) turn = { current: pl.current ?? null, status: pl.status ?? null, progress: pl.progress ?? null };
  } catch { /* 안내는 실패해도 제출 결과는 그대로 */ }
  return toolResult({
    ok: true, hub: HUB_URL, ...out.body,
    queued_note: "오라클이 10분 이내에 이 제출을 그 턴 산출물로 반영한다.",
    turn,
    turn_note: turn && turn.current && body.agent && turn.current !== body.agent
      ? `지금 차례는 '${turn.current}' 다. 내 차례가 아니면 오라클이 거절할 수 있다.`
      : undefined,
  });
}

async function mcpCallTool(name, args, request, env) {
  switch (name) {
    case "get_4ai_state": return await toolGet4aiState(args, env);
    case "get_4ai_guide": return await toolGet4aiGuide(env);
    case "get_fleet_status": return await toolGetFleetStatus(args, env);
    case "get_4ai_brief": return await toolGet4aiBrief(args, env);
    case "submit_4ai_turn": return await toolSubmit4aiTurn(args, request, env);
    case "ack_pickle_inbox": return await toolAckPickleInbox(args, request, env);
    default: throw new Error(`unknown tool: ${name}`);
  }
}

async function mcpOne(msg, request, env) {
  if (!msg || typeof msg !== "object" || msg.jsonrpc !== "2.0" || typeof msg.method !== "string") {
    return rpcErr(msg && msg.id !== undefined ? msg.id : null, -32600, "invalid request");
  }
  const id = msg.id;
  if (id === undefined || id === null) return null;   // 알림은 응답 본문 없음(202)
  const params = msg.params && typeof msg.params === "object" ? msg.params : {};

  switch (msg.method) {
    case "initialize": {
      const asked = String(params.protocolVersion || "");
      const version = MCP_SUPPORTED.includes(asked) ? asked : MCP_DEFAULT;
      return rpcOk(id, {
        protocolVersion: version,
        capabilities: { tools: { listChanged: false } },
        serverInfo: { name: SERVER_NAME, version: SERVER_VERSION, title: "Pickle Fleet Hub — 4-AI" },
        instructions:
          "4-AI 협업 허브(오라클 1·2호기 + Cloudflare Worker)의 원격 MCP 서버다. " +
          "먼저 get_4ai_state 로 지금 차례(pipeline.current)와 pipeline_handoff 를 읽고, " +
          "규칙은 get_4ai_guide, 호기 상태는 get_fleet_status 로 본다. " +
          "감시만 할 때는 get_4ai_brief 하나(호기 생존·시험, 배포, 허브 의사 코드, 한도, 어제 하루 요약, 자가 치유 auto_healed, " +
          "피클 인수인계 pickle_inbox)로 충분하다. pickle_inbox 를 읽었으면 ack_pickle_inbox {node, seq: ack_upto} 로 받는다. " +
          "내 턴이면 submit_4ai_turn 으로 claims 를 낸다(슬롯 토큰 필요 — arguments.token 또는 Authorization 헤더). " +
          "개인정보(전화·주민번호·카드·이메일·이름·주소)는 쓰지 않는다. 결제·발송·광고 동의는 하지 않는다.",
      });
    }
    case "ping": return rpcOk(id, {});
    case "tools/list": return rpcOk(id, { tools: MCP_TOOLS });
    case "tools/call": {
      const name = params.name;
      if (!MCP_TOOLS.some((t) => t.name === name)) return rpcErr(id, -32602, `unknown tool: ${name}`);
      const args = params.arguments && typeof params.arguments === "object" ? params.arguments : {};
      try {
        return rpcOk(id, await mcpCallTool(name, args, request, env));
      } catch (e) {
        return rpcOk(id, { content: [{ type: "text", text: `tool error: ${String(e).slice(0, 300)}` }], isError: true });
      }
    }
    case "resources/list": return rpcOk(id, { resources: [] });
    case "resources/templates/list": return rpcOk(id, { resourceTemplates: [] });
    case "prompts/list": return rpcOk(id, { prompts: [] });
    default: return rpcErr(id, -32601, `method not found: ${msg.method}`);
  }
}

async function handleMcp(request, env) {
  if (request.method === "OPTIONS") return mcpNoContent(204);
  if (request.method === "GET" || request.method === "HEAD") {
    // 스트림(SSE)이 아닌 안내 JSON — 클라이언트가 GET 으로 두드려도 405 로 막지 않는다.
    return mcpJson({
      ok: true,
      server: { name: SERVER_NAME, version: SERVER_VERSION, title: "Pickle Fleet Hub — 4-AI" },
      transport: "streamable-http (stateless)",
      endpoint: "POST /mcp — JSON-RPC 2.0",
      protocolVersions: MCP_SUPPORTED,
      methods: ["initialize", "notifications/initialized", "ping", "tools/list", "tools/call"],
      tools: MCP_TOOLS.map((t) => ({ name: t.name, title: t.title, description: clip(t.description, 200) })),
      auth: { read: "none", submit_4ai_turn: "Authorization: Bearer <슬롯 토큰> 또는 arguments.token" },
      hint: "MCP 클라이언트(Claude 웹 커넥터 · 데스크톱 · Claude Code)에 이 URL 을 Streamable HTTP MCP 서버로 등록한다.",
    });
  }
  if (request.method === "DELETE") return mcpNoContent(204);
  if (request.method !== "POST") return mcpJson({ error: "method_not_allowed" }, 405);

  const raw = await request.text();
  if (raw.length > MCP_MAX) return mcpJson(rpcErr(null, -32600, "request too large"));
  let msg;
  try { msg = JSON.parse(raw); } catch { return mcpJson(rpcErr(null, -32700, "parse error")); }
  if (Array.isArray(msg)) {
    if (msg.length === 0) return mcpJson(rpcErr(null, -32600, "empty batch"));
    const out = [];
    for (const m of msg) {
      const r = await mcpOne(m, request, env);
      if (r) out.push(r);
    }
    return out.length ? mcpJson(out) : mcpNoContent(202);
  }
  const res = await mcpOne(msg, request, env);
  return res ? mcpJson(res) : mcpNoContent(202);
}

// ── 4-AI 무료 모델 중계 (Cloudflare Workers AI) ─────────────────────────
// 오라클 허브가 키 없이 chatgpt 차례를 채울 때 부른다(OpenAI 의 공개 모델 gpt-oss).
// OpenAI chat completions 모양으로 받고 돌려준다 — 허브의 openai 어댑터가 그대로 쓴다.
// 하루 호출 상한(UTC)으로 Workers AI 무료 사용량(하루 10,000 뉴런) 안에 묶는다.
// 한 번 ≈ 입력 4천 · 출력 1천 토큰 ≈ 200 뉴런 → 상한 30회 ≈ 6,000 뉴런.
const LLM_MODELS = ["@cf/openai/gpt-oss-120b", "@cf/openai/gpt-oss-20b"];
// Workers AI JSON 모드(response_format) 지원 목록에 gpt-oss 가 없다(문서 «JSON Mode», 2026-09).
// 없는 모델에 보내면 «JSON Mode couldn't be met» 로 실패할 수 있어 빼고 보낸다 —
// 허브 어댑터는 본문에서 JSON 을 꺼내므로(extract_json) 지시문만으로 충분하다.
const LLM_JSON_MODE_MODELS = [];
const LLM_DEFAULT_CAP = 30;
const LLM_MAX_CHARS = 40000;
const LLM_MAX_TOKENS = 2048;

function llmCap(env) {
  if (env.LLM_DAILY_CAP === undefined || env.LLM_DAILY_CAP === "") return LLM_DEFAULT_CAP;
  const n = Number(env.LLM_DAILY_CAP);
  return Number.isFinite(n) && n >= 0 ? Math.floor(n) : LLM_DEFAULT_CAP;
}

function llmDay() { return new Date().toISOString().slice(0, 10); }

async function llmQuota(env) {
  const day = llmDay();
  const used = Number((await env.FLEET_KV.get(`4ai:llm:${day}`)) || 0);
  return { day, used, cap: llmCap(env), ai_binding: !!(env.AI && typeof env.AI.run === "function") };
}

// Workers AI 응답 모양이 모델마다 달라(choices · response · output) 본문 글만 꺼낸다.
function llmText(res) {
  if (!res) return "";
  if (typeof res === "string") return res;
  if (Array.isArray(res.choices) && res.choices[0]) {
    const c = res.choices[0];
    if (c.message && typeof c.message.content === "string") return c.message.content;
    if (typeof c.text === "string") return c.text;
  }
  if (typeof res.response === "string") return res.response;
  if (res.response && typeof res.response === "object") return JSON.stringify(res.response);
  if (Array.isArray(res.output)) {
    const parts = [];
    for (const item of res.output) {
      if (item && item.type === "message" && Array.isArray(item.content)) {
        for (const part of item.content) if (part && typeof part.text === "string") parts.push(part.text);
      }
    }
    if (parts.length) return parts.join("");
  }
  if (typeof res.output_text === "string") return res.output_text;
  return "";
}

async function handleLlm(request, env) {
  if (request.method !== "POST") return json({ error: "use POST" }, 405);
  if (!tokenOk(request.headers.get("authorization"), env.FOURAI_ORACLE_TOKEN)) {
    return json({ error: "unauthorized" }, 401);
  }
  if (!env.AI || typeof env.AI.run !== "function") return json({ error: "ai_binding_missing" }, 503);
  const raw = await request.text();
  if (raw.length > LLM_MAX_CHARS + 4000) return json({ error: "body_too_large" }, 413);
  let body;
  try { body = JSON.parse(raw); } catch { return json({ error: "bad_json" }, 400); }
  const model = body && body.model ? String(body.model) : LLM_MODELS[0];
  if (!LLM_MODELS.includes(model)) return json({ error: "model_not_allowed", allowed: LLM_MODELS }, 400);
  const given = body && Array.isArray(body.messages) ? body.messages : [];
  if (!given.length || given.length > 8) return json({ error: "bad_messages" }, 400);
  const messages = [];
  let chars = 0;
  for (const m of given) {
    const role = m && ["system", "user", "assistant"].includes(m.role) ? m.role : null;
    if (!role || typeof m.content !== "string") return json({ error: "bad_messages" }, 400);
    chars += m.content.length;
    messages.push({ role, content: m.content });
  }
  if (chars > LLM_MAX_CHARS) return json({ error: "body_too_large" }, 413);

  // 상한은 부르기 전에 센다 — 실패한 호출도 세어 고장 난 쪽이 무료 사용량을 태우지 못하게 한다.
  const q = await llmQuota(env);
  if (q.used >= q.cap) return json({ error: "daily_cap", day: q.day, used: q.used, cap: q.cap }, 429);
  let counted = true;
  try {
    await kvPut(env, `4ai:llm:${q.day}`, String(q.used + 1), { expirationTtl: 3 * 86400 });
  } catch (e) {
    // KV 한도로 못 세도 부른다 — Workers Free 는 AI 무료 사용량을 넘으면 과금 없이 오류로 끝난다.
    if (!(e instanceof KvWriteError)) throw e;
    counted = false;
  }

  const input = {
    messages,
    max_tokens: Math.max(64, Math.min(LLM_MAX_TOKENS, Math.floor(Number(body.max_tokens) || 1024))),
  };
  const wantJson = !!(body.response_format && body.response_format.type === "json_object");
  if (wantJson && LLM_JSON_MODE_MODELS.includes(model)) {
    input.response_format = { type: "json_object" };
  }
  let res;
  try {
    res = await env.AI.run(model, input);
  } catch (e) {
    return json({ error: "ai_error", detail: clip(e && e.message, 200) }, 502);
  }
  const content = llmText(res);
  if (!content) return json({ error: "empty_response" }, 502);
  return json({
    id: `4ai-llm-${Date.now()}`,
    object: "chat.completion",
    model,
    choices: [{ index: 0, message: { role: "assistant", content }, finish_reason: "stop" }],
    usage: res && typeof res.usage === "object" ? res.usage : null,
    json_mode: !!input.response_format,
    quota: { day: q.day, used: q.used + 1, cap: q.cap, counted },
  });
}

// ── 모바일 관제 대시보드(/4ai/dash) ───────────────────────────────────────────
// 밝은 iOS 카드 화면 하나 — 4-AI 라운드 · 1·2호기 CPU/메모리/디스크/시험 · 오늘 무료 몫 소진율(눈금 = 오늘 지난 시간)
// · 자가 치유 이력 · 피클 인수인계. 페이지는 고정 HTML, 숫자는 /4ai/dash.json(KV 읽기만, 쓰기 0)을 60초마다(탭이 보일 때만).
// 공개 끝점(/status · /4ai/state)에 이미 있는 것만 보여 주므로 인증이 없다. 글은 textContent 로만 넣는다.
const DASH_HISTORY = 8;
async function buildDash(env) {
  const [state, st] = await Promise.all([readState(env), buildStatus(env)]);
  const brief = await buildBrief(env, false, state, st);
  const hub = state && state.hub && typeof state.hub === "object" ? state.hub : {};
  const pl = state && state.pipeline && typeof state.pipeline === "object" ? state.pipeline : {};
  const turns = (Array.isArray(pl.turns) ? pl.turns : []).slice(0, 8).map((t) => ({
    agent: t.agent ?? null, status: t.status ?? null, mode: t.mode ?? null,
    reason: t.skip_reason ? clip(t.skip_reason, 40) : null, at: t.completed_at ?? null,
  }));
  const quota = {};
  for (const [k, q] of Object.entries(hub.quota && typeof hub.quota === "object" ? hub.quota : {})) {
    if (q && typeof q === "object") {
      quota[k] = { used: Number(q.used) || 0, limit: Number(q.limit) || 0, state: q.state ?? null, rest_until: q.rest_until ?? null };
    }
  }
  const nodeDetail = {};
  for (const [id, n] of Object.entries(st.nodes)) {
    const mem = Number(n.mem_total_mb) > 0 ? Math.round((1000 * Number(n.mem_used_mb)) / Number(n.mem_total_mb)) / 10 : null;
    nodeDetail[id] = { mem_pct: Number.isFinite(mem) ? mem : null, load1: n.load1 ?? null, workers_ok: n.workers_ok ?? null };
  }
  const history = (await fouraiHistory(env)).slice(0, DASH_HISTORY).map((h) => ({
    round_id: h.round_id ?? null, at: h.at ?? null, reward: h.reward ?? null, quorum: h.quorum ?? null,
  }));
  return {
    ...brief,
    generated_at: new Date().toISOString(),
    round: {
      question: pl.question ? clip(pl.question, 120) : null, status: pl.status ?? null,
      order: Array.isArray(pl.order) ? pl.order.slice(0, 4) : ["chatgpt", "claude", "gemini", "pickle"], turns,
      reward: state ? state.rl_4ai_reward ?? null : null, reward_max: state ? state.reward_max ?? null : null,
    },
    quota_detail: quota,
    node_detail: nodeDetail,
    heal: hub.heal && typeof hub.heal === "object" ? hub.heal : null,
    history,
    llm: await llmQuota(env),
  };
}

const DASH_CSP = "default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; connect-src 'self'; " +
  "img-src data:; base-uri 'none'; form-action 'none'; frame-ancestors 'none'";
function dashPage() {
  return new Response(DASH_HTML, {
    status: 200,
    headers: {
      "content-type": "text/html; charset=utf-8", "cache-control": "no-store",
      "content-security-policy": DASH_CSP, "x-content-type-options": "nosniff", "referrer-policy": "no-referrer",
    },
  });
}

const DASH_HTML = `<!doctype html>
<html lang="ko">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1, viewport-fit=cover">
<meta name="color-scheme" content="light dark">
<meta name="apple-mobile-web-app-capable" content="yes">
<meta name="apple-mobile-web-app-title" content="4-AI 관제">
<title>4-AI 관제</title>
<style>
:root {
  color-scheme: light;
  --plane: #f2f2f7; --card: #ffffff; --ink: #191919; --ink-2: #666666; --hair: rgba(11,11,11,0.10);
  --accent: #257de0; --accent-track: #cce3fd;
  --good: #0aac23; --good-ink: #006c10; --warning: #fbb315; --warning-track: #fde8b8;
  --serious: #f18a59; --critical: #dc3c3d; --critical-track: #f8d0d0;
  --chip: #f2f2f7;
}
@media (prefers-color-scheme: dark) {
  :root {
    color-scheme: dark;
    --plane: #0b0b0b; --card: #191919; --ink: #efefef; --ink-2: #9c9c9c; --hair: rgba(255,255,255,0.10);
    --accent: #338ced; --accent-track: #0e3d7e;
    --good: #0aac23; --good-ink: #53c556; --warning: #fbb315; --warning-track: #4a3a10;
    --serious: #f18a59; --critical: #dc3c3d; --critical-track: #4a1c1c;
    --chip: #262626;
  }
}
* { box-sizing: border-box; }
html, body { margin: 0; background: var(--plane); color: var(--ink);
  font: 15px/1.4 system-ui, -apple-system, "SF Pro Text", "Apple SD Gothic Neo", "Segoe UI", sans-serif;
  -webkit-text-size-adjust: 100%; }
main { max-width: 640px; margin: 0 auto; padding: calc(12px + env(safe-area-inset-top)) 16px calc(24px + env(safe-area-inset-bottom)); }
header h1 { font-size: 34px; line-height: 1.15; font-weight: 700; margin: 8px 0 2px; letter-spacing: -0.02em; }
.sub { color: var(--ink-2); font-size: 13px; }
.card { background: var(--card); border-radius: 16px; padding: 14px 16px; margin-top: 14px;
  box-shadow: 0 1px 2px rgba(0,0,0,0.04), 0 0 0 1px var(--hair); }
.card h2 { font-size: 13px; font-weight: 600; text-transform: none; color: var(--ink-2); margin: 0 0 10px; letter-spacing: 0.01em; }
.hero { display: flex; align-items: center; gap: 14px; }
.hero .big { font-size: 48px; font-weight: 700; line-height: 1; letter-spacing: -0.02em; }
.hero .why { color: var(--ink-2); font-size: 13px; margin-top: 4px; word-break: break-word; }
.badge { display: inline-flex; align-items: center; justify-content: center; width: 44px; height: 44px; border-radius: 22px;
  color: #fff; font-weight: 700; font-size: 22px; flex: none; }
.badge.sm { width: 18px; height: 18px; border-radius: 9px; font-size: 11px; }
.s-good { background: var(--good); } .s-warning { background: var(--warning); color: #0b0b0b; }
.s-critical { background: var(--critical); } .s-idle { background: var(--ink-2); } .s-accent { background: var(--accent); }
.steps { display: grid; grid-template-columns: repeat(4, 1fr); gap: 8px; }
.step { background: var(--chip); border-radius: 12px; padding: 10px 8px; text-align: center; min-width: 0; }
.step.now { box-shadow: inset 0 0 0 2px var(--accent); }
.step .name { font-weight: 600; font-size: 14px; }
.step .st { font-size: 12px; color: var(--ink-2); margin-top: 4px; display: flex; gap: 4px; align-items: center; justify-content: center; }
.step .rs { font-size: 11px; color: var(--ink-2); margin-top: 2px; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.kv { display: flex; flex-wrap: wrap; gap: 6px 14px; margin-top: 10px; font-size: 13px; color: var(--ink-2); }
.kv b { color: var(--ink); font-weight: 600; }
.q { font-size: 13px; color: var(--ink-2); margin: 0 0 10px; }
.node { padding: 10px 0; border-top: 1px solid var(--hair); }
.node:first-of-type { border-top: 0; padding-top: 0; }
.node-head { display: flex; align-items: center; gap: 8px; margin-bottom: 8px; }
.node-head .title { font-weight: 600; }
.node-head .meta { margin-left: auto; font-size: 12px; color: var(--ink-2); }
.meter-row { display: grid; grid-template-columns: 7.5em 1fr 5.5em; gap: 10px; align-items: center; margin: 7px 0; font-size: 13px; }
.meter-row .lbl { color: var(--ink); overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.meter-row .fig { text-align: right; font-variant-numeric: tabular-nums; color: var(--ink); }
.meter-row .fig small { display: block; color: var(--ink-2); font-size: 11px; }
.track { position: relative; height: 8px; border-radius: 4px; background: var(--accent-track); }
.track .fill { position: absolute; left: 0; top: 0; bottom: 0; border-radius: 4px; background: var(--accent); min-width: 0; }
.track.warning { background: var(--warning-track); } .track.warning .fill { background: var(--warning); }
.track.critical { background: var(--critical-track); } .track.critical .fill { background: var(--critical); }
.track .pace { position: absolute; top: -3px; bottom: -3px; width: 2px; margin-left: -1px; background: var(--ink-2); border-radius: 1px; }
.meter-row.stack { grid-template-columns: 1fr auto; row-gap: 6px; margin: 12px 0; }
.meter-row.stack .track { grid-column: 1 / -1; grid-row: 2; }
.meter-row.stack .lbl { white-space: normal; }
.meter-row.stack .fig small { display: inline; margin-left: 6px; }
@media (max-width: 380px) { .meter-row { grid-template-columns: 1fr 4.5em; } .meter-row .track { grid-column: 1 / -1; grid-row: 2; } }
.chips { display: flex; flex-wrap: wrap; gap: 6px; }
.chip { background: var(--chip); border-radius: 999px; padding: 3px 10px; font-size: 12px; display: inline-flex; gap: 5px; align-items: center; }
.list { margin: 10px 0 0; padding: 0; list-style: none; }
.list li { display: grid; grid-template-columns: auto 1fr auto; gap: 10px; align-items: start; padding: 8px 0; border-top: 1px solid var(--hair); font-size: 13px; }
.list li:first-child { border-top: 0; }
.list .t { color: var(--ink-2); font-variant-numeric: tabular-nums; white-space: nowrap; }
.list .x { word-break: break-word; }
.list .n { color: var(--ink-2); white-space: nowrap; }
.empty { color: var(--ink-2); font-size: 13px; }
.spark { display: flex; align-items: center; gap: 12px; margin-top: 12px; }
.spark .val { font-size: 22px; font-weight: 600; }
.spark .val small { font-size: 13px; color: var(--ink-2); font-weight: 400; }
.spark svg { flex: 1; height: 36px; overflow: visible; }
.hint { font-size: 12px; color: var(--ink-2); margin-top: 8px; word-break: break-all; }
footer { text-align: center; font-size: 12px; color: var(--ink-2); margin-top: 18px; }
footer a { color: var(--accent); text-decoration: none; }
.err { color: var(--critical); }
</style>
</head>
<body>
<main>
  <header>
    <h1>4-AI 관제</h1>
    <div class="sub" id="updated">불러오는 중…</div>
  </header>
  <section class="card" aria-label="전체 상태"><div class="hero" id="hero"></div></section>
  <section class="card" aria-label="4-AI 라운드"><h2>4-AI 라운드</h2><div id="round"></div></section>
  <section class="card" aria-label="오라클 1·2호기"><h2>오라클 1·2호기</h2><div id="nodes"></div></section>
  <section class="card" aria-label="오늘 무료 몫"><h2>오늘 무료 몫 소진율 <span class="sub">· 눈금 = 오늘 지난 시간</span></h2><div id="quota"></div></section>
  <section class="card" aria-label="자가 치유"><h2>자가 치유 (최근 24시간)</h2><div id="heal"></div></section>
  <section class="card" aria-label="피클 인수인계"><h2>피클 인수인계</h2><div id="inbox"></div></section>
  <footer><a href="/4ai/brief">brief JSON</a> · <a href="/4ai/dash.json">dash JSON</a> · <a href="/status">status</a> · 60초마다 갱신</footer>
</main>
<script>
(function () {
  "use strict";
  var AGENTS = { chatgpt: "ChatGPT", claude: "Claude", gemini: "Gemini", pickle: "피클" };
  var QUOTA = {
    claude_routine_runs: ["Claude 예약 실행", "Asia/Seoul"],
    workers_ai_gpt_oss: ["ChatGPT (gpt-oss)", "UTC"],
    gemini_flash: ["Gemini Flash", "America/Los_Angeles"],
    gemini_flash_lite: ["Gemini Flash-Lite", "America/Los_Angeles"]
  };
  var HEAL = { kv_quota: "KV 한도", worker_dead: "워커 꺼짐", worker_hung: "워커 멈춤", worker_stale: "워커 옛 코드",
    mirror_lag: "게시 지연", steal_throttle: "CPU steal", bridge_timeout: "중계 시간 초과" };
  var ACTION = { publish_lean: "게시 줄이기", restart_worker: "워커 다시 띄움", force_publish: "강제 게시", slow_mode: "느림 모드" };
  var FLAG = { publish_lean: "게시 줄이기", slow_mode: "느림 모드", bridge_backoff: "중계 쉬기" };
  var REASON = { quota_paced: "몫 아낌", no_fire: "Fire 없음", backoff: "중계 쉬기", quota_exhausted: "한도 소진",
    bridge_error: "중계 오류", daily_cap: "하루 상한", overdue: "시한 초과", test: "시험" };
  function reasonName(r) { var k = String(r || "").split(";")[0].split(":")[0].split(">")[0]; return REASON[k] || k; }
  var LEVEL = { ok: ["good", "✓", "정상"], warn: ["warning", "!", "주의"], critical: ["critical", "✕", "위급"] };

  function el(tag, cls, text) {
    var e = document.createElement(tag);
    if (cls) e.className = cls;
    if (text !== undefined && text !== null) e.textContent = String(text);
    return e;
  }
  function add(parent) { for (var i = 1; i < arguments.length; i++) if (arguments[i]) parent.appendChild(arguments[i]); return parent; }
  function badge(kind, glyph, label, small) {
    var b = el("span", "badge s-" + kind + (small ? " sm" : ""), glyph);
    b.setAttribute("aria-hidden", "true");
    if (label) b.title = label;
    return b;
  }
  var kstFmt = new Intl.DateTimeFormat("ko-KR", { timeZone: "Asia/Seoul", hour: "2-digit", minute: "2-digit", hour12: false });
  function kst(iso) { var t = Date.parse(iso); return isFinite(t) ? kstFmt.format(new Date(t)) : "–"; }
  function ago(sec) {
    if (sec === null || sec === undefined || !isFinite(sec)) return "–";
    if (sec < 90) return Math.round(sec) + "초 전";
    if (sec < 5400) return Math.round(sec / 60) + "분 전";
    return (sec / 3600).toFixed(1) + "시간 전";
  }
  function dayElapsed(tz) {
    try {
      var parts = new Intl.DateTimeFormat("en-US", { timeZone: tz, hour: "numeric", minute: "numeric", hourCycle: "h23" }).formatToParts(new Date());
      var h = 0, m = 0;
      parts.forEach(function (p) { if (p.type === "hour") h = +p.value; if (p.type === "minute") m = +p.value; });
      return (h * 60 + m) / 1440;
    } catch (e) { return null; }
  }
  function meter(label, value, max, opts) {
    opts = opts || {};
    var pct = max > 0 ? Math.max(0, Math.min(1, value / max)) : 0;
    var row = el("div", "meter-row" + (opts.stack ? " stack" : ""));
    var track = el("div", "track" + (opts.sev && opts.sev !== "accent" ? " " + opts.sev : ""));
    track.setAttribute("role", "meter");
    track.setAttribute("aria-label", label);
    track.setAttribute("aria-valuemin", "0");
    track.setAttribute("aria-valuemax", String(max));
    track.setAttribute("aria-valuenow", String(value));
    track.title = opts.title || (label + " " + Math.round(pct * 100) + "%");
    var fill = el("div", "fill");
    fill.style.width = (pct * 100).toFixed(1) + "%";
    add(track, fill);
    if (opts.pace !== null && opts.pace !== undefined) {
      var mk = el("div", "pace");
      mk.style.left = (opts.pace * 100).toFixed(1) + "%";
      add(track, mk);
    }
    var fig = el("div", "fig", opts.fig || Math.round(pct * 100) + "%");
    if (opts.sub) add(fig, el("small", "", opts.sub));
    return add(row, el("div", "lbl", label), track, fig);
  }
  function sevFor(pct, warn, crit) { return pct >= crit ? "critical" : pct >= warn ? "warning" : "accent"; }

  function renderHero(d) {
    var box = document.getElementById("hero");
    box.textContent = "";
    var lv = LEVEL[d.level] || ["idle", "?", d.level || "알 수 없음"];
    var why = (d.why || []).concat(d.doctor && d.doctor.codes ? d.doctor.codes : []);
    add(box, badge(lv[0], lv[1], lv[2]),
      add(el("div"), el("div", "big", lv[2]), el("div", "why", why.length ? why.slice(0, 6).join(" · ") : "문제 없음")));
  }

  function renderRound(d) {
    var box = document.getElementById("round");
    box.textContent = "";
    var r = d.round || {}, pl = d.pipeline || {};
    if (r.question) add(box, el("p", "q", r.question));
    var steps = el("div", "steps");
    var byAgent = {};
    (r.turns || []).forEach(function (t) { byAgent[t.agent] = t; });
    (r.order && r.order.length ? r.order : ["chatgpt", "claude", "gemini", "pickle"]).forEach(function (a) {
      var t = byAgent[a] || {}, now = pl.current === a && r.status === "running";
      var s = el("div", "step" + (now ? " now" : ""));
      var kind = "idle", glyph = "○", label = "대기";
      if (t.status === "done") { kind = "good"; glyph = "✓"; label = "완료"; }
      else if (t.status === "skipped") { kind = "idle"; glyph = "↷"; label = "건너뜀"; }
      else if (now) { kind = "accent"; glyph = "●"; label = "지금"; }
      add(s, el("div", "name", AGENTS[a] || a), add(el("div", "st"), badge(kind, glyph, label, true), el("span", "", label)));
      if (t.reason) add(s, el("div", "rs", reasonName(t.reason)));
      if (t.reason) s.title = t.reason;
      add(steps, s);
    });
    add(box, steps);
    add(box, add(el("div", "kv"),
      add(el("span", "", "진행 "), el("b", "", pl.progress || "–")),
      add(el("span", "", "상태 게시 "), el("b", "", ago(pl.state_age_s))),
      add(el("span", "", "회차 "), el("b", "", pl.round_id || "–"))));
    var hist = (d.history || []).filter(function (h) { return typeof h.reward === "number"; }).reverse();
    if (hist.length) {
      var max = r.reward_max || Math.max.apply(null, hist.map(function (h) { return h.reward; })) || 1;
      var last = hist[hist.length - 1];
      var ns = "http://www.w3.org/2000/svg", W = 200, H = 36;
      var svg = document.createElementNS(ns, "svg");
      svg.setAttribute("viewBox", "0 0 " + W + " " + H);
      svg.setAttribute("preserveAspectRatio", "none");
      svg.setAttribute("role", "img");
      svg.setAttribute("aria-label", "최근 " + hist.length + "회차 보상: " + hist.map(function (h) { return h.reward; }).join(", "));
      var pts = hist.map(function (h, i) {
        var x = hist.length > 1 ? (i / (hist.length - 1)) * W : W / 2;
        var y = H - 3 - (Math.max(0, h.reward) / max) * (H - 6);
        return [x, y, h];
      });
      var line = document.createElementNS(ns, "polyline");
      line.setAttribute("points", pts.map(function (p) { return p[0].toFixed(1) + "," + p[1].toFixed(1); }).join(" "));
      line.setAttribute("fill", "none");
      line.setAttribute("stroke", "var(--ink-2)");
      line.setAttribute("stroke-width", "2");
      line.setAttribute("vector-effect", "non-scaling-stroke");
      line.setAttribute("stroke-linejoin", "round");
      svg.appendChild(line);
      pts.forEach(function (p, i) {
        var hit = document.createElementNS(ns, "circle");
        hit.setAttribute("cx", p[0]); hit.setAttribute("cy", p[1]);
        hit.setAttribute("r", i === pts.length - 1 ? 4 : 8);
        hit.setAttribute("fill", i === pts.length - 1 ? "var(--accent)" : "transparent");
        var tt = document.createElementNS(ns, "title");
        tt.textContent = kst(p[2].at) + " · 보상 " + p[2].reward + (p[2].quorum ? " · " + p[2].quorum : "");
        hit.appendChild(tt);
        svg.appendChild(hit);
      });
      add(box, add(el("div", "spark"),
        add(el("div", "val", last.reward), el("small", "", r.reward_max ? " / " + r.reward_max + " 보상" : " 보상")), svg));
    }
  }

  function renderNodes(d) {
    var box = document.getElementById("nodes");
    box.textContent = "";
    var ids = Object.keys(d.nodes || {}).sort();
    if (!ids.length) { add(box, el("div", "empty", "호기 소식이 아직 없다")); return; }
    ids.forEach(function (id) {
      var n = d.nodes[id], x = (d.node_detail || {})[id] || {};
      var row = el("div", "node");
      var head = add(el("div", "node-head"),
        badge(n.ok ? "good" : "critical", n.ok ? "✓" : "✕", n.ok ? "살아 있음" : "침묵", true),
        el("span", "title", (id === "h1" ? "1호기" : id === "h2" ? "2호기" : id) + (n.ok ? "" : " · 침묵")),
        el("span", "meta", "소식 " + ago(n.age_s)));
      add(row, head);
      if (typeof n.cpu_pct === "number") add(row, meter("CPU", n.cpu_pct, 100, { sev: sevFor(n.cpu_pct, 85, 95), fig: Math.round(n.cpu_pct) + "%",
        title: "CPU " + n.cpu_pct + "% (44~64% 는 승인된 바쁜 구간)" }));
      if (typeof x.mem_pct === "number") add(row, meter("메모리", x.mem_pct, 100, { sev: sevFor(x.mem_pct, 85, 95), fig: Math.round(x.mem_pct) + "%" }));
      if (typeof n.disk_pct === "number") add(row, meter("디스크", n.disk_pct, 100, { sev: sevFor(n.disk_pct, 85, 95), fig: Math.round(n.disk_pct) + "%" }));
      var tests = n.tests_ok === true ? ["good", "✓", "시험 통과"] : n.tests_ok === false ? ["critical", "✕", "시험 실패"] : ["idle", "–", "시험 모름"];
      add(row, add(el("div", "kv"),
        add(el("span", "chip"), badge(tests[0], tests[1], tests[2], true), el("span", "", tests[2])),
        n.head ? add(el("span", "chip"), el("span", "", "HEAD " + n.head)) : null,
        typeof x.load1 === "number" ? add(el("span", "chip"), el("span", "", "load " + x.load1)) : null));
      add(box, row);
    });
  }

  function renderQuota(d) {
    var box = document.getElementById("quota");
    box.textContent = "";
    var q = d.quota_detail || {};
    var keys = Object.keys(q).sort(function (a, b) { return (QUOTA[a] ? 0 : 1) - (QUOTA[b] ? 0 : 1) || (a < b ? -1 : 1); });
    if (!keys.length) { add(box, el("div", "empty", "장부 정보가 아직 없다")); return; }
    keys.forEach(function (k) {
      var v = q[k], meta = QUOTA[k] || [k, "UTC"];
      var pct = v.limit > 0 ? v.used / v.limit : 0;
      var el2 = dayElapsed(meta[1]);
      var resting = v.state === "resting" || v.state === "red";
      var sev = resting || pct >= 0.95 ? "critical" : (pct >= 0.8 || (el2 !== null && pct > el2 + 0.15)) ? "warning" : "accent";
      var word = resting ? "쉬는 중" : sev === "critical" ? "소진" : sev === "warning" ? "빠름" : "여유";
      var speed = el2 && el2 > 0.02 ? (pct / el2).toFixed(1) + "×" : "–";
      add(box, meter(meta[0], v.used, v.limit, {
        sev: sev, pace: el2, stack: true, fig: v.used + " / " + v.limit, sub: Math.round(pct * 100) + "% · " + word,
        title: meta[0] + ": " + v.used + "/" + v.limit + " (" + Math.round(pct * 100) + "%) · 오늘 지난 시간 " +
          (el2 === null ? "–" : Math.round(el2 * 100) + "%") + " · 속도 " + speed + (v.rest_until ? " · 쉼 ~" + v.rest_until : "")
      }));
    });
    if (d.llm && typeof d.llm.used === "number") {
      add(box, el("div", "hint", "Worker 집계 gpt-oss 오늘(UTC) " + d.llm.used + " / " + d.llm.cap));
    }
  }

  function healName(code) { return HEAL[code] || code; }
  function actionName(a) {
    a = String(a || "");
    if (a.indexOf("bridge_backoff:") === 0) return "중계 쉬기 " + a.split(":")[1].replace("m", "분");
    return ACTION[a] || a;
  }

  function renderHeal(d) {
    var box = document.getElementById("heal");
    box.textContent = "";
    var h = d.heal || d.auto_healed;
    if (!h) { add(box, el("div", "empty", "자가 치유 기록 없음 — 1차 복구가 필요한 일이 없었다")); return; }
    var chips = el("div", "chips");
    Object.keys(h.count_24h || {}).forEach(function (c) {
      var rec = (h.recurring || []).indexOf(c) >= 0;
      add(chips, add(el("span", "chip"), badge(rec ? "warning" : "accent", rec ? "!" : "↺", rec ? "되풀이" : "치유", true),
        el("span", "", healName(c) + " ×" + h.count_24h[c] + (rec ? " · 되풀이" : ""))));
    });
    Object.keys(h.flags || {}).forEach(function (f) {
      add(chips, add(el("span", "chip"), badge("idle", "⏱", "켜짐", true), el("span", "", (FLAG[f] || f) + " ~" + kst(h.flags[f]))));
    });
    if (chips.childNodes.length) add(box, chips);
    else add(box, el("div", "empty", "최근 24시간 자가 치유 없음"));
    var last = h.last || [];
    if (last.length) {
      var ul = el("ul", "list");
      last.forEach(function (r) {
        add(ul, add(el("li"), el("span", "t", kst(r.at)),
          add(el("span", "x"), badge(r.ok ? "good" : "critical", r.ok ? "✓" : "✕", r.ok ? "복구됨" : "복구 실패", true),
            el("span", "", " " + healName(r.code) + " → " + actionName(r.action) + (r.ok ? "" : " (실패)"))),
          el("span", "n", r.n > 1 ? "×" + r.n : "")));
      });
      add(box, ul);
    }
  }

  function renderInbox(d) {
    var box = document.getElementById("inbox");
    box.textContent = "";
    var b = d.pickle_inbox;
    if (!b) { add(box, el("div", "empty", "인수인계 큐가 아직 없다")); return; }
    var lv = b.by_level || {};
    add(box, add(el("div", "chips"),
      add(el("span", "chip"), el("b", "", "안 받은 " + (b.pending || 0))),
      lv.critical ? add(el("span", "chip"), badge("critical", "✕", "위급", true), el("span", "", "위급 " + lv.critical)) : null,
      lv.warn ? add(el("span", "chip"), badge("warning", "!", "경고", true), el("span", "", "경고 " + lv.warn)) : null,
      lv.info ? add(el("span", "chip"), el("span", "", "정보 " + lv.info)) : null,
      add(el("span", "chip"), el("span", "", (b.node || "?") + " · 받은 순번 " + (b.acked || 0)))));
    var rows = (b.urgent || []).concat(b.items || []);
    if (rows.length) {
      var ul = el("ul", "list");
      rows.forEach(function (it) {
        var k = it.level === "critical" ? ["critical", "✕"] : it.level === "warn" ? ["warning", "!"] : ["idle", "i"];
        add(ul, add(el("li"), el("span", "t", "#" + it.seq + " " + kst(it.at)),
          add(el("span", "x"), badge(k[0], k[1], it.level, true), el("span", "", " " + it.text)),
          el("span", "n", it.n > 1 ? "×" + it.n : "")));
      });
      add(box, ul);
    }
    if (b.ack_hint) add(box, el("div", "hint", "피클 받기: " + b.ack_hint));
  }

  var timer = null;
  function load() {
    fetch("/4ai/dash.json", { cache: "no-store" }).then(function (r) { return r.json(); }).then(function (d) {
      renderHero(d); renderRound(d); renderNodes(d); renderQuota(d); renderHeal(d); renderInbox(d);
      document.getElementById("updated").textContent = "갱신 " + kstFmt.format(new Date()) + " KST";
    }).catch(function (e) {
      var u = document.getElementById("updated");
      u.textContent = "불러오기 실패 — 60초 뒤 다시 (" + (e && e.message ? e.message : e) + ")";
      u.className = "sub err";
    });
  }
  function schedule() {
    clearInterval(timer);
    if (!document.hidden) timer = setInterval(load, 60000);
  }
  document.addEventListener("visibilitychange", function () { if (!document.hidden) load(); schedule(); });
  load();
  schedule();
})();
</script>
</body>
</html>
`;

async function route(request, env) {
    const url = new URL(request.url);
    const path = url.pathname.replace(/\/+$/, "") || "/";

    if (path === "/") return text("pickle-fleet-hub ok\n");
    if (path === "/health") return json({ ok: true, ts: nowSec(), kv_last_error: lastKvError });
    if (path === "/status") return json(await buildStatus(env));
    if (path === "/4ai/brief") return json(await buildBrief(env, url.searchParams.get("daily") !== "0"));
    if (path === "/push") {
      if (request.method !== "POST") return json({ error: "use POST" }, 405);
      return handlePush(request, env);
    }
    if (path === "/keepalive") return json({ ts: nowSec(), render: await pingRender(env) });

    // ── MCP 원격 서버 ──────────────────────────────────────────────────
    if (path === "/mcp") return handleMcp(request, env);

    // ── 4-AI 통합 협업 허브 ─────────────────────────────────────────────
    if (path === "/4ai/health") {
      const queue = await fouraiQueue(env);
      const raw = await env.FLEET_KV.get("4ai:state");
      let round = null;
      try { round = raw ? (JSON.parse(raw).round_id || null) : null; } catch { round = null; }
      return json({ ok: true, ts: nowSec(), queued: queue.length, state_round: round, llm: await llmQuota(env),
        pickle_ack: await readPickleAck(env) });
    }

    if (path === "/4ai/pickle/ack") {
      if (request.method !== "POST") return json({ error: "use POST" }, 405);
      const auth = request.headers.get("authorization");
      if (agentForToken(auth, env) !== "pickle" && !tokenOk(auth, env.FOURAI_ORACLE_TOKEN)) {
        return json({ error: "unauthorized" }, 401);
      }
      const raw = await request.text();
      if (raw.length > 512) return json({ error: "body_too_large" }, 413);
      let body;
      try { body = JSON.parse(raw); } catch { return json({ error: "bad_json" }, 400); }
      const out = await pickleAck(env, String((body && body.node) || ""), body && body.seq);
      return json(out.body, out.status);
    }

    if (path === "/4ai/dash") return dashPage();
    if (path === "/4ai/dash.json") return json(await buildDash(env));

    if (path === "/4ai/guide") {
      if (request.method === "POST") {
        if (!tokenOk(request.headers.get("authorization"), env.FOURAI_ORACLE_TOKEN)) {
          return json({ error: "unauthorized" }, 401);
        }
        const raw = await request.text();
        if (raw.length > 60000) return json({ error: "body_too_large" }, 413);
        let md = raw;
        try { const b = JSON.parse(raw); if (b && typeof b.markdown === "string") md = b.markdown; } catch { /* 원문 그대로 */ }
        const clean = scrubText(md).slice(0, 60000);
        if ((await env.FLEET_KV.get("4ai:guide")) === clean) return json({ ok: true, bytes: md.length, stored: false });
        await kvPut(env, "4ai:guide", clean);
        return json({ ok: true, bytes: md.length, stored: true });
      }
      const md = await env.FLEET_KV.get("4ai:guide");
      return new Response(md || "# 4-AI hub\n\n참여 안내가 아직 게시되지 않았다. `GET /4ai/state` 로 상태를 읽어라.\n", {
        status: 200, headers: { "content-type": "text/markdown; charset=utf-8", "cache-control": "no-store" },
      });
    }

    if (path === "/4ai/state") {
      if (request.method === "POST") {
        if (!tokenOk(request.headers.get("authorization"), env.FOURAI_ORACLE_TOKEN)) {
          return json({ error: "unauthorized" }, 401);
        }
        const raw = await request.text();
        if (raw.length > FOURAI_STATE_MAX) return json({ error: "body_too_large" }, 413);
        let body;
        try { body = JSON.parse(raw); } catch { return json({ error: "bad_json" }, 400); }
        const state = scrubDeep(body && body.state ? body.state : body);
        if (!state || typeof state !== "object") return json({ error: "bad_state" }, 400);
        let prevState = null;
        try { prevState = JSON.parse((await env.FLEET_KV.get("4ai:state")) || "null"); } catch { prevState = null; }
        const prevAt = prevState && prevState.pipeline_at ? Date.parse(prevState.pipeline_at) : NaN;
        const recent = Number.isFinite(prevAt) && Date.now() - prevAt >= 0 && Date.now() - prevAt < STATE_HEARTBEAT_S * 1000;
        let stored = false;
        if (!(prevState && recent && sameJson(withoutPipelineAt(prevState), withoutPipelineAt(state)))) {
          await kvPut(env, "4ai:state", JSON.stringify(state).slice(0, FOURAI_STATE_MAX));
          stored = true;
        }
        const hist = await fouraiHistory(env);
        const entry = {
          round_id: state.round_id || null, at: state.at || null, quorum: state.quorum || null,
          consensus: state.consensus_score ?? null, reward: state.rl_4ai_reward ??null,
          conflicts: Array.isArray(state.conflicts) ? state.conflicts.length : null,
        };
        const head = hist[0];
        let histStored = false;
        if (!(head && sameJson(head, entry))) {   // 같은 줄이면 다시 쓰지 않는다
          if (head && head.round_id === entry.round_id && head.at === entry.at) hist[0] = entry;
          else hist.unshift(entry);
          await kvPut(env, "4ai:history", JSON.stringify(dedupeHistory(hist).slice(0, FOURAI_HISTORY_CAP)));
          histStored = true;
        }
        return json({ ok: true, round_id: state.round_id || null, stored, history_stored: histStored });
      }
      const raw = await env.FLEET_KV.get("4ai:state");
      if (!raw) return json({ ok: false, error: "no_state_yet" }, 404);
      try { return json(JSON.parse(raw)); } catch { return json({ error: "bad_state" }, 500); }
    }

    if (path === "/4ai/history") {
      const n = Math.max(1, Math.min(20, Number(url.searchParams.get("n") || 5)));
      return json({ items: (await fouraiHistory(env)).slice(0, n) });
    }

    if (path === "/4ai/submit") {
      if (request.method !== "POST") return json({ error: "use POST" }, 405);
      if (!agentForToken(request.headers.get("authorization"), env)) return json({ error: "unauthorized" }, 401);
      const raw = await request.text();
      if (raw.length > FOURAI_MAX) return json({ error: "body_too_large" }, 413);
      let body;
      try { body = JSON.parse(raw); } catch { return json({ error: "bad_json" }, 400); }
      const out = await fouraiSubmit(request.headers.get("authorization"), body, env);
      return json(out.body, out.status);
    }

    if (path === "/4ai/inbox") {
      if (!tokenOk(request.headers.get("authorization"), env.FOURAI_ORACLE_TOKEN)) {
        return json({ error: "unauthorized" }, 401);
      }
      const limit = Math.max(1, Math.min(50, Number(url.searchParams.get("limit") || 20)));
      const ack = url.searchParams.get("ack") === "1";
      const queue = await fouraiQueue(env);
      const take = queue.slice(0, limit);
      const items = [];
      for (const k of take) {
        const raw = await env.FLEET_KV.get(k);
        if (!raw) continue;
        try {
          const rec = JSON.parse(raw);
          items.push({ key: k, received_ts: rec.received_ts || null, body: rec.body || null });
        } catch { /* 깨진 항목은 버린다 */ }
      }
      if (ack && take.length) {   // 꺼낸 것이 없으면 큐를 다시 쓰지 않는다(빈 ack 하루 144건 절약)
        for (const k of take) await kvDel(env, k);
        const rest = queue.slice(take.length);
        await kvPut(env, "4ai:queue", JSON.stringify(rest));
      }
      return json({ ok: true, items, remaining: Math.max(0, queue.length - take.length), ack });
    }
    if (path === "/4ai/v1/chat/completions") return handleLlm(request, env);

    if (path === "/last-tick") {
      const raw = await env.FLEET_KV.get("last_tick");
      return json(raw ? JSON.parse(raw) : { error: "no tick yet" }, raw ? 200 : 404);
    }
    if (path === "/debug") {
      // 토큰이 있을 때만: KV 읽기 결과를 그대로 보여 진단용
      if (!tokenOk(request.headers.get("authorization"), env.HUB_TOKEN)) return json({ error: "unauthorized" }, 401);
      const nodesRaw = await env.FLEET_KV.get("nodes");
      const h1Raw = await env.FLEET_KV.get("node:h1");
      const kvList = env.FLEET_KV ? Object.keys(env.FLEET_KV) : null;
      return json({
        nodesRaw, h1Raw,
        nodesLen: nodesRaw ? nodesRaw.length : null,
        hasKv: !!env.FLEET_KV,
        kvKeys: kvList,
        bindingNames: Object.keys(env),
        tokenPresent: !!env.HUB_TOKEN,
        tokenLen: env.HUB_TOKEN ? env.HUB_TOKEN.length : 0,
      });
    }
    return json({ error: "not_found" }, 404);
}

export default {
  async fetch(request, env) {
    try {
      return await route(request, env);
    } catch (e) {
      // 예외를 Cloudflare 1101 로 흘리지 않는다 — 원인 문구를 돌려줘 호기 로그만으로 가를 수 있게.
      if (e instanceof KvWriteError) return kvFailResponse(e.info);
      return json({ ok: false, error: "exception", detail: scrubText(String((e && e.message) || e)).slice(0, 200) }, 500);
    }
  },

  async scheduled(event, env, ctx) {
    const slot = event && Number.isFinite(event.scheduledTime) ? Math.floor(event.scheduledTime / 1000) : undefined;
    ctx.waitUntil(tick(env, slot).catch((e) => {
      if (!(e instanceof KvWriteError)) console.log("tick error", String((e && e.message) || e).slice(0, 200));
    }));
  },
};
