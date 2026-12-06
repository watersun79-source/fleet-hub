// 실제 MCP 클라이언트(SDK)로 라이브 /mcp 를 검증한다 — 로컬 테스트가 흉내 내는 핸드셰이크를
// 진짜 클라이언트 코드로 한 번 더 확인하는 용도.
//
// 준비:  npm install @modelcontextprotocol/sdk
// 실행:  node test/mcp-client-live.mjs [MCP URL]
//        기본값 https://pickle-fleet-hub.watersun79.workers.dev/mcp
//
// 확인 항목: initialize(serverInfo/capabilities) → tools/list(4개) → get_4ai_state/get_4ai_guide/
//            get_fleet_status → submit_4ai_turn(토큰 없음 → isError). 제출은 큐에 넣지 않는다.
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";

const url = new URL(process.argv[2] || "https://pickle-fleet-hub.watersun79.workers.dev/mcp");
const client = new Client({ name: "pickle-fleet-hub-check", version: "1.0.0" });
await client.connect(new StreamableHTTPClientTransport(url));

const info = client.getServerVersion();
console.log("server:", info.name, info.version, JSON.stringify(client.getServerCapabilities()));
const tools = (await client.listTools()).tools;
console.log("tools:", tools.map((t) => t.name).join(","));
if (tools.length !== 4) throw new Error(`도구 4개가 아니다: ${tools.length}`);

const state = JSON.parse((await client.callTool({ name: "get_4ai_state", arguments: { history_limit: 2 } })).content[0].text);
console.log("state:", state.round_id, "consensus", state.consensus_score, "reward", state.rl_4ai_reward, "queued", state.queued);

const fleet = JSON.parse((await client.callTool({ name: "get_fleet_status", arguments: {} })).content[0].text);
console.log("fleet:", fleet.summary.map((n) => `${n.id}:ok=${n.ok},age=${n.age_s}s`).join(" "));

const guide = JSON.parse((await client.callTool({ name: "get_4ai_guide", arguments: {} })).content[0].text);
console.log("guide bytes:", guide.guide_markdown.length);

const noTok = await client.callTool({ name: "submit_4ai_turn", arguments: { agent: "claude", claims: [{ key: "k", text: "v" }] } });
console.log("submit without token isError:", noTok.isError === true);
if (noTok.isError !== true) throw new Error("무토큰 제출이 거절되지 않았다");

await client.close();
console.log("CLIENT OK");
