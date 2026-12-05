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
    if (typeof v === "string") out[k] = v.slice(0, 120);
    else if (typeof v === "number" && Number.isFinite(v)) out[k] = Math.round(v * 100) / 100;
    else if (typeof v === "boolean") out[k] = v;
  }
  return out;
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
  // 1) Render 무료 웹서비스는 15분 무트래픽이면 잔다 → 5분마다 깨워 둔다.
  res.render = await pingRender(env);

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
    if (path === "/last-tick") {
      const raw = await env.FLEET_KV.get("last_tick");
      return json(raw ? JSON.parse(raw) : { error: "no tick yet" }, raw ? 200 : 404);
    }
    return json({ error: "not_found" }, 404);
  },

  async scheduled(_event, env, ctx) {
    ctx.waitUntil(tick(env));
  },
};
