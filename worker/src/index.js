/**
 * pickle-fleet-hub — Cloudflare Worker (Free plan)
 *
 * 역할: 오라클 1·2호기 / GitHub Actions 의 상태를 모아 두는 중계소.
 *  - POST /push   (Bearer HUB_TOKEN)  각 노드가 5분마다 자기 상태를 밀어 넣는다.
 *  - GET  /status                     모아 둔 상태 + 마지막 수신 후 경과 초.
 *  - GET  /health                     살아있는지.
 *  - GET  /keepalive                  Render 무료 웹서비스 깨우기(ping) 1회.
 *  - cron (5분마다)                   Render ping + 노드 침묵 감시.
 *
 * 개인정보 없음: 화이트리스트 필드만 저장한다(호스트 별칭·CPU·메모리·디스크·동기화 시각).
 * 무료 한도: 요청 10만/일, CPU 10ms/호출, KV 쓰기 1천/일 → 5분 cron(288회/일) × 노드 2대 = 576쓰기/일.
 */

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

async function fouraiHistory(env) {
  try {
    const raw = await env.FLEET_KV.get("4ai:history");
    const arr = raw ? JSON.parse(raw) : [];
    return Array.isArray(arr) ? arr : [];
  } catch {
    return [];
  }
}

async function nodeIds(env) {
  const raw = await env.FLEET_KV.get("nodes");
  if (!raw) return [];
  try { const a = JSON.parse(raw); return Array.isArray(a) ? a : []; } catch { return []; }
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
  await env.FLEET_KV.put(`node:${id}`, JSON.stringify(record));

  const ids = await nodeIds(env);
  if (!ids.includes(id)) {
    ids.push(id);
    await env.FLEET_KV.put("nodes", JSON.stringify(ids.sort()));
  }
  return json({ ok: true, id, recv_ts: record.recv_ts });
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
    if (r.ok) await env.FLEET_KV.put("render:last_ok", String(nowSec()));
    return { ok: r.ok, status: r.status, ms };
  } catch (e) {
    return { ok: false, error: String(e).slice(0, 160) };
  }
}

async function tick(env) {
  const res = { ts: nowSec(), render: null, stale: [], db: null };
  // 1) Render 무료 웹서비스는 15분 무트래픽이면 잔다.
  //    워크스페이스 무료 인스턴스 시간이 750h/월 하나뿐이라 상시 가동(720h)은 다른 서비스를 굶긴다.
  //    그래서 25분에 1번만 깨워 콜드스타트를 줄이고, 소모는 월 30시간 안쪽으로 둔다.
  const now = res.ts;
  const lastPing = Number((await env.FLEET_KV.get("render:last_ping_ts")) || 0);
  if (env.RENDER_URL && now - lastPing >= 1500) {
    res.render = await pingRender(env);
    await env.FLEET_KV.put("render:last_ping_ts", String(now));
  } else {
    res.render = { skipped: "throttled", since_last_s: lastPing ? now - lastPing : null };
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
  await env.FLEET_KV.put("last_tick", JSON.stringify(res));
  return res;
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const path = url.pathname.replace(/\/+$/, "") || "/";

    if (path === "/") return text("pickle-fleet-hub ok\n");
    if (path === "/health") return json({ ok: true, ts: nowSec() });
    if (path === "/status") return json(await buildStatus(env));
    if (path === "/push") {
      if (request.method !== "POST") return json({ error: "use POST" }, 405);
      return handlePush(request, env);
    }
    if (path === "/keepalive") return json({ ts: nowSec(), render: await pingRender(env) });

    // ── 4-AI 통합 협업 허브 ─────────────────────────────────────────────
    if (path === "/4ai/health") {
      const queue = await fouraiQueue(env);
      const raw = await env.FLEET_KV.get("4ai:state");
      let round = null;
      try { round = raw ? (JSON.parse(raw).round_id || null) : null; } catch { round = null; }
      return json({ ok: true, ts: nowSec(), queued: queue.length, state_round: round });
    }

    if (path === "/4ai/guide") {
      if (request.method === "POST") {
        if (!tokenOk(request.headers.get("authorization"), env.FOURAI_ORACLE_TOKEN)) {
          return json({ error: "unauthorized" }, 401);
        }
        const raw = await request.text();
        if (raw.length > 60000) return json({ error: "body_too_large" }, 413);
        let md = raw;
        try { const b = JSON.parse(raw); if (b && typeof b.markdown === "string") md = b.markdown; } catch { /* 원문 그대로 */ }
        await env.FLEET_KV.put("4ai:guide", scrubText(md).slice(0, 60000));
        return json({ ok: true, bytes: md.length });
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
        await env.FLEET_KV.put("4ai:state", JSON.stringify(state).slice(0, FOURAI_STATE_MAX));
        const hist = await fouraiHistory(env);
        hist.unshift({
          round_id: state.round_id || null, at: state.at || null, quorum: state.quorum || null,
          consensus: state.consensus_score ?? null, reward: state.rl_4ai_reward ??null,
          conflicts: Array.isArray(state.conflicts) ? state.conflicts.length : null,
        });
        await env.FLEET_KV.put("4ai:history", JSON.stringify(hist.slice(0, FOURAI_HISTORY_CAP)));
        return json({ ok: true, round_id: state.round_id || null });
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
      const who = agentForToken(request.headers.get("authorization"), env);
      if (!who) return json({ error: "unauthorized" }, 401);
      const raw = await request.text();
      if (raw.length > FOURAI_MAX) return json({ error: "body_too_large" }, 413);
      let body;
      try { body = JSON.parse(raw); } catch { return json({ error: "bad_json" }, 400); }
      if (!body || typeof body !== "object") return json({ error: "bad_body" }, 400);
      if (who !== "shared" && body.agent && String(body.agent).toLowerCase() !== who) {
        return json({ error: "agent_token_mismatch" }, 403);
      }
      const agent = who === "shared" ? String(body.agent || "").toLowerCase() : who;
      if (!FOURAI_AGENTS.some(([a]) => a === agent)) return json({ error: "agent_unknown" }, 400);
      if (!Array.isArray(body.claims) || body.claims.length === 0 || body.claims.length > 20) {
        return json({ error: "claims_invalid" }, 422);
      }
      const recv = nowSec();
      const subId = String(body.submission_id || `w-${recv}-${agent}-${Math.random().toString(16).slice(2, 8)}`).slice(0, 80);
      const clean = scrubDeep({ ...body, agent, submission_id: subId });
      const key = `4ai:q:${String(recv).padStart(10, "0")}-${agent}-${Math.random().toString(16).slice(2, 8)}`;
      await env.FLEET_KV.put(key, JSON.stringify({ received_ts: recv, body: clean }));
      const queue = await fouraiQueue(env);
      queue.push(key);
      if (queue.length > FOURAI_QUEUE_CAP) {
        const drop = queue.splice(0, queue.length - FOURAI_QUEUE_CAP);
        for (const k of drop) await env.FLEET_KV.delete(k);
      }
      await env.FLEET_KV.put("4ai:queue", JSON.stringify(queue));
      return json({ ok: true, submission_id: subId, agent, queued: true });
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
      if (ack) {
        for (const k of take) await env.FLEET_KV.delete(k);
        const rest = queue.slice(take.length);
        await env.FLEET_KV.put("4ai:queue", JSON.stringify(rest));
      }
      return json({ ok: true, items, remaining: Math.max(0, queue.length - take.length), ack });
    }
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
  },

  async scheduled(_event, env, ctx) {
    ctx.waitUntil(tick(env));
  },
};
