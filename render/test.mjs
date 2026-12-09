// 상태판 사용량 카드 검증: node render/test.mjs (네트워크 없이)
import { usageCard, page } from "./server.js";

let pass = 0, fail = 0;
const check = (name, cond, extra = "") => { if (cond) { pass++; console.log("ok  ", name); } else { fail++; console.log("FAIL", name, extra); } };

const usage = {
  at: new Date(Date.now() - 5 * 60 * 1000).toISOString(), node: "h1",
  hot: ["gemini_flash 16/18 (89%)", "pickle_app 100%"],
  ai: [
    { id: "gemini_flash", who: "gemini", label: "Gemini Flash", window: "day_pt", resets_at: "2026-12-10T17:00+09:00", tracked: true, limit: 18, used: 16, pct: 89, state: "resting" },
    { id: "workers_ai_gpt_oss", who: "chatgpt", label: "gpt-oss", window: "day_utc", resets_at: "2026-12-10T09:00+09:00", tracked: true, limit: 30, used: 6, pct: 20, state: "green" },
    { id: "pickle_app", who: "pickle", label: "피클 앱 하루 사용량", window: "day_kst_04", resets_at: "2026-12-11T04:00+09:00", tracked: true, limit: 100, used: 100, pct: 100, state: "red", source: "self", reported_at: "2026-12-10T05:10+09:00" },
    { id: "kaggle_gpu_hours", who: "kaggle", label: "Kaggle GPU 시간", window: "week_utc", tracked: false, limit: 27, why: "API 없음" },
    { id: "x<script>", who: "other", label: "<img src=x>", tracked: false, limit: 1 },
  ],
  server: { mem_pct: 30.2, swap_pct: 15.8, disk_pct: 18.6, steal_pct: 75.7, load1: 5.52, uptime_d: 6.8 },
};
const html = usageCard(usage);
check("hot 칩", html.includes("gemini_flash 16/18 (89%)") && html.includes("pickle_app 100%"));
check("% 큰 순서(피클 100 → gemini 89 → gpt-oss 20)", html.indexOf("피클 앱") < html.indexOf("Gemini Flash") && html.indexOf("Gemini Flash") < html.indexOf("gpt-oss"));
check("스스로 알림은 % · 알림 시각", html.includes("<span>100% · 100%</span>") && html.includes("알림 05:10"));
check("쉬는 한도 표시", html.includes("89% 쉼"));
check("미측정은 숫자 없이 이유와", html.includes("미측정(0 아님)") && html.includes("Kaggle GPU 시간 (API 없음)") && !html.includes("04:00 KST 초기화"));
const noPk = usageCard({ ...usage, ai: usage.ai.filter((i) => i.who !== "pickle") });
check("상태 usage 에 피클 칸이 없어도 초기화 시각", noPk.includes("피클 앱 하루 사용량 (04:00 KST 초기화)"));
const pkWhy = usageCard({ ...usage, ai: [{ id: "pickle_app", who: "pickle", label: "피클 앱 하루 사용량", tracked: false, limit: null,
  resets_at: "2026-12-11T04:00+09:00", why: "피클이 report_usage 로 알리기 전" }] });
check("Worker 피클 칸: 초기화 시각 · 까닭 둘 다", pkWhy.includes("피클 앱 하루 사용량 (초기화 04:00 · 피클이 report_usage 로 알리기 전)"));
check("서버 줄", html.includes("CPU steal <b>75.7%</b>") && html.includes("메모리 <b>30.2%</b>"));
check("이스케이프", !html.includes("<img src=x>") && html.includes("&lt;img src=x&gt;"));
check("허브 기록 몇 분 전", /허브 기록 [45]분 전/.test(html));
check("사용량 없으면 안내", usageCard(null).includes("아직 사용량을 올리지 않았다"));
const full = page({ nodes: {} }, { pipeline: {}, usage }, null);
check("page: /usage 없으면 상태의 usage", full.includes("사용량 <span") && full.includes("Gemini Flash"));
const full2 = page({ nodes: {} }, { pipeline: {}, usage }, { ...usage, ai: [usage.ai[1]], nodes: { h2: { mem_pct: 40, disk_pct: 20 } } });
check("page: /usage 가 있으면 그것을 먼저", !full2.includes("Gemini Flash") && full2.includes("h2 메모리 40%"));
const kc = usageCard({ ...usage, ai: [
  { id: "kaggle_gpu_hours", who: "kaggle", label: "Kaggle GPU 시간(허브가 돌린 것 · 최근 7일)", tracked: true, limit: 27, used: 1.5, pct: 6, state: "green", window: "7d", source: "relay" },
  { id: "colab", who: "colab", label: "Colab 무료 런타임", tracked: false, limit: null, why: "구글이 무료 한도를 공개 안 함" }] });
check("캐글 GPU(최근 7일) · 코랩 미측정", kc.includes("<b>Kaggle</b>") && kc.includes("1.5/27") && kc.includes("최근 7일") &&
  kc.includes("Colab 무료 런타임 (구글이 무료 한도를 공개 안 함)"));
const cw = usageCard({ ...usage, ai: [{ id: "claude_app", who: "claude", label: "Claude 구독 사용량", tracked: true, limit: 100, used: 82, pct: 82,
  state: "yellow", source: "self", reported_at: "2026-12-10T02:10+09:00", resets_at: "2026-12-10T05:00+09:00",
  windows: [{ name: "5h", pct: 82, resets_at: "2026-12-10T05:00+09:00" }, { name: "7d", pct: 31, resets_at: "2026-12-14T09:00+09:00" }] }] });
check("창별(5h · 7d) % 와 초기화", cw.includes("5h 82%(12-10 05:00)") && cw.includes("7d 31%(12-14 09:00)") && cw.includes("<b>Claude</b>"));
console.log(`\n${pass} passed, ${fail} failed`);
process.exit(fail ? 1 : 0);
