# pickle-fleet-hub — 0원 무료 서버 확장 (Cloudflare Workers · Render · Railway)

2026-12-06 브리프(`handoffs/🚀-0원-무료-서버-cloudflare-railway-render-확장`)에 따라 만든 부품 모음.
**카드 등록·유료 전환·광고/제3자 제공 동의 0건.** 모든 무료 플랜만 쓴다.

## 구조

**2026-12-06 배포 완료 — 실제 주소와 검증 결과는 [DEPLOYED.md](DEPLOYED.md) 참조.**

```
오라클 1호기 (h1) ──push(5분)──┐
오라클 2호기 (h2) ──push(5분)──┤
                              ├─→ Cloudflare Worker  pickle-fleet-hub
GitHub Actions  ──push(선택)──┘        │  KV: node:h1, node:h2, last_tick
                                       │  cron */10: Render ping + 침묵 감시
                                       ↓
                              Render Free  pickle-fleet-view  (사람이 보는 상태판)
```

* **방향은 단방향 outbound** 다. 오라클 호기에 인바운드 포트·방화벽 구멍을 열지 않는다.
  (기존 서버는 22/111/53 만 열려 있음을 확인했다.)
* 저장하는 값은 화이트리스트로 제한: `id/role/cpu_pct/steal_pct/mem_*/load1/disk_pct/uptime_s/workers_ok/tests_ok/head/sync_age_s/a1_ready/note`.
* `cpu_pct` 는 호기 프로그램이 쓴 몫(하이퍼바이저 steal 을 뺌), `steal_pct` 는 하이퍼바이저가 가져간 몫이다(2026-12-10~, 그전 `cpu_pct` 는 steal 포함이라 무료 호기에서 늘 100% 근처). 푸셔 정본은 ai-token-optimization `tools/4ai-hub/fleet_push.py` — 4-AI 허브가 호기의 푸셔를 그것에 맞춰 끼운다. `deploy/fleet_push.py` 는 사본.
  이메일·전화번호·경로·기억 본문은 워커가 버린다(로컬 테스트로 검증).

## 부품

| 파일 | 역할 | 상태 |
|---|---|---|
| `worker/src/index.js` | Worker 본체(모듈) `/push` `/status` `/health` `/keepalive` `/last-tick` `/4ai/*` **`/mcp`(MCP)** + cron | 로컬 테스트 394/394 통과 |
| `worker/wrangler.toml` | wrangler 설정(cron `*/5`, KV 바인딩 자리, Workers AI 바인딩 `AI`, `LLM_DAILY_CAP`) | 준비 |
| `worker/test/local.test.mjs` | KV 를 흉내 낸 로컬 검증(인증·화이트리스트·침묵 판정·tick·Render 깨우기·4-AI·MCP) | `node test/local.test.mjs` |
| `deploy/test_cf_deploy.py` | 배포 스크립트 오프라인 검증(재배포해도 `RENDER_URL` · `LLM_DAILY_CAP` 유지) | `python3 deploy/test_cf_deploy.py` |
| `worker/test/mcp-client-live.mjs` | **실제 MCP SDK 클라이언트**로 라이브 `/mcp` 핸드셰이크·4도구 호출 검증 | `npm i @modelcontextprotocol/sdk && node test/mcp-client-live.mjs` |
| `deploy/cf_deploy.py` | **API 로 배포**(subdomain·KV·스크립트·시크릿·cron·workers.dev). wrangler 불필요 | 계정/토큰 대기 |
| `deploy/deploy_cloudflare.sh` | 같은 일을 wrangler 로 하는 대안 | 계정/토큰 대기 |
| `deploy/fleet_push.py` | 오라클 호기용 상태 푸셔(표준 라이브러리만) | 로컬 dry-run 검증 가능 |
| `deploy/install_oracle.py` | 두 호기에 푸셔·토큰·크론(h1 분 2, h2 분 4) 설치 + 1회 실행 확인 | 배포 후 |
| `render/server.js` | Render 무료 웹서비스용 상태판(허브 `/status` 를 읽어 카드로 렌더). 사용량 카드: 모든 AI 무료 한도 · 허브 서버 · 미측정 목록 — Worker `/usage` 가 있으면 그것(피클 앱 % 포함), 없으면 `/4ai/state` 의 `usage`. 시험 `node render/test.mjs` | 로컬 렌더 검증 완료 |
| `render.yaml` / `render/render.yaml` | Render Blueprint(`plan: free`, `region: singapore`) | 준비 |
| `deploy/render_deploy.py` | Render API 로 서비스 생성(공개 저장소 URL, Git OAuth 불필요) | API 키 대기 |

## 원격 MCP (`/mcp`) — Claude 가 직접 쓰는 입구

Claude 웹 커넥터·데스크톱·Claude Code 가 복붙 없이 4-AI 허브를 읽고 자기 턴을 제출한다.
JSON-RPC 2.0 Streamable HTTP(세션·SSE 없는 stateless).

```
MCP URL  https://pickle-fleet-hub.watersun79.workers.dev/mcp
도구     get_4ai_state · get_4ai_guide · get_fleet_status · submit_4ai_turn · get_4ai_brief · get_usage
         · report_usage · ack_pickle_inbox · browse · get_shared_memory · remember · kaggle · get_board · update_board
인증     읽기(get_* 7종) 없음 / submit · report_usage · browse · remember · kaggle · update_board 는 슬롯 토큰(Bearer 헤더 또는 arguments.token)
         / ack_pickle_inbox 는 피클 슬롯 토큰
감시     get_4ai_brief(= GET /4ai/brief): level(ok·warn·critical)+이유, 호기 생존·시험, 배포, 허브 의사 코드,
         파이프라인, 무료 한도, 어제 하루 요약(hub.daily), 자가 치유 auto_healed(hub.heal), 피클 인수인계
         pickle_inbox(hub.pickle_inbox). 매시 감시는 이것 하나 — KV 읽기만(쓰기 0).
         ?daily=0 · include_daily:false 로 어제 요약을 뺀다.
         **기본은 짧게(2026-12-10, 피클 한도 아낌)**: 피클은 10분마다 이것을 읽는다(하루 ~144번). 지난 info 알림(items) ·
         시간별 수(hourly) · 마지막 자가 치유 3건은 빼고(급한 알림은 받지 않은 것 ≤3, 어제는 숫자만), `act` 를 붙인다 —
         `[]` 이면 할 일 없음(더 읽지 말고 끝낸다), 아니면 `level:warn` · `inbox:N`(6시간 안 급한 알림) · `board:N`(피클 · 사용자 몫).
         예전 전체는 `?full=1` · `full:true`. MCP 도구 글은 들여쓰기 없이 보낸다(실측 5.8KB → 2.3KB).
받기     pickle_inbox 를 읽었으면 ack_pickle_inbox {node, seq: ack_upto} — 공개 묶음 밖 순번은 ack_upto 로 줄인다
         (보지 못한 항목은 지워지지 않는다). 오라클이 /4ai/health 의 pickle_ack 를 읽어 그 순번까지 지운다.
사용량   get_usage(= GET /usage, ?who=chatgpt·gemini·claude·pickle·cloudflare·github·neon·kaggle): 모든 AI 무료 한도
         (쓴 양 / 한도 / % / 초기화 KST, 세지 않는 것은 tracked:false — 0 아님), 허브 호기 서버(메모리 · 스왑 · 디스크
         · steal · 프로세스 MB), 1·2호기 /push 기록, Worker gpt-oss 카운터, Cloudflare 분석(토큰 있을 때).
         피클 앱은 앱 밖에서 셀 수 없어 초기화 시각(매일 04:00 KST)을 싣고(pickle_app), 피클이 report_usage 로
         알린 % 가 있으면 그것도(source:self — 04:00 초기화 뒤 알린 것만).
캐글     캐글은 남은 GPU 시간을 API 로 주지 않는다 — 허브가 올린 코드가 끝날 때 돈 초를 남기고(run_secs), 중계(BrowserRelay)가
         GPU 실행분을 kgd:<day> 에 모아 kaggle_gpu_hours(최근 7일, 허브가 돌린 몫, source:relay)로 보인다. 끝을 아무도 확인하지
         않은 GPU 실행은 open_runs — /relay/status 가 10분 뒤 30분에 한 번 대신 확인한다(run_secs 가 없으면 시작부터 추정, est).
         중계 하루 상한(kaggle_runs 20 · kaggle_status_checks 300 · relay_browse 400)도 싣는다. 코랩은 구글이 무료 한도를
         공개하지 않아 늘 미측정(colab, why 와 함께).
알리기   report_usage {pct 0~100, note?}: 밖에서 셀 수 없는 내 앱 사용량을 그 AI 가 직접 알린다(슬롯 토큰으로 누구인지 정함).
         창이 여럿이면 windows[{name: 5h·7d·day·week·month, pct, resets_at}] — Claude Code 상태줄 rate_limits 를 그대로 받아도 된다
         (Orca 방식). MCP 가 없는 곳(상태줄 스크립트)은 POST /usage/report {같은 본문} + Authorization: Bearer <슬롯 토큰>.
         표에는 창별 % · 가장 빠른 초기화(resets_at) · 가장 빡빡한 창(tightest), 초기화가 지난 창은 뺀다.
         지난 알림보다 5%p 넘게 바뀌었거나 100% 가 됐을 때만 KV 에 쓴다(usage:self 한 키). 피클은 10분 확인 때
         % 가 10 이상 올랐을 때 한 번 — 다 쓰기 전에 다른 AI 가 일을 넘겨받게 한다.
         hot = 70% 넘은 것(brief 의 usage_hot 도 같다). 허브가 상태와 함께 올린 usage 를 읽기만 — KV 쓰기 0,
         usage 만 바뀐 상태 게시는 KV 에 다시 쓰지 않는다(30분 심장박동 때 새로).
관제     GET /4ai/dash — 사람용 모바일 카드 화면(같은 숫자 + 사용량 카드, 60초 갱신).
프로토콜 2025-06-18 · 2025-03-26(기본) · 2024-11-05
```

* `GET /mcp` 는 405 대신 서버·도구 안내 JSON 을 준다(클라이언트 호환). CORS `*`.

### Gemini 앱 «맞춤 앱» OAuth (2026-12-12)

Gemini 앱(설정 › 연결된 앱 › 맞춤 앱 추가)은 MCP 서버가 **401 + `WWW-Authenticate: Bearer resource_metadata=…`** 로 답할 때만
OAuth 로그인을 시작한다. 인증 없이 그냥 200 을 주면 Gemini 는 토큰 없이 도구를 부르고 `update_board` 가 `unauthorized` 가 된다.

| 쓰는 곳 | 값 |
|---|---|
| MCP 서버 URL | `https://pickle-fleet-hub.watersun79.workers.dev/mcp` (인증이 계속 안 되면 `/mcp/oauth` — 늘 401 로 안내) |
| 클라이언트 ID | `MCP_OAUTH_CLIENT_ID`(기본 `gemini`) |
| 클라이언트 비밀번호 | `MCP_OAUTH_CLIENT_SECRET`(없으면 **GEMINI 슬롯 토큰** = `FOURAI_TOKEN_GEMINI`) |

* discovery: `/.well-known/oauth-protected-resource(/mcp)` · `/.well-known/oauth-authorization-server(/mcp)` · `/.well-known/openid-configuration`
* `GET /oauth/authorize` — state 그대로 돌려줌, redirect 는 `https://oauth-redirect.googleusercontent.com/...` 만, 인가 코드는 HMAC 서명(10분 · KV 쓰기 0)에 PKCE S256 · redirect_uri 결합
* `POST /oauth/token` — `authorization_code` · `refresh_token`(회전 없음) · `client_credentials`, `client_secret_post` · HTTP Basic 둘 다
* `access_token` 은 **GEMINI 슬롯 토큰 그대로** — Gemini 가 `/mcp` 에 Bearer 로 붙이면 기존 슬롯 인증(`agentForToken`)이 `gemini` 로 알아본다(추가 저장 없음)
* 왜 DCR(동적 클라이언트 등록)이 없나: 등록을 열면 아무나 슬롯 토큰을 받아 판에 쓸 수 있다. 대신 고정 클라이언트 + 비밀번호(토큰 교환에서 대조)만 받는다.
* 진단: 인증 없이 온 클라이언트를 `4ai:mcp:probe`(KV · 값이 바뀔 때만)에 남기고 `GET /debug`(Bearer HUB_TOKEN)에 `mcp_probe` · `oauth` 로 보인다.
* `submit_4ai_turn` 은 기존 `/4ai/submit` 의 토큰·턴 순서 검증과 PII 치환을 그대로 재사용한다.
* Claude 웹 커넥터는 커스텀 헤더를 못 넣어서 `arguments.token` 경로를 둔다. 토큰은 응답에 되돌려주지 않는다.
* 등록 방법·실측 검증 결과는 [DEPLOYED.md](DEPLOYED.md).

## 협업 판 (`get_board` · `update_board` · `/4ai/board`) — 서버 · 모든 AI · 할 일을 한 장으로

2026-12-10 사용자: «서버 상태 · 모든 AI 상태 · 진행 상태를 모든 AI 가 공유하고 협업할 수 있게».

```
읽기(인증 없음)  get_board  = GET /4ai/board(JSON) · /4ai/board?format=md(마크다운 ~1.5KB) · /4ai/board?id=T40(그 일 하나 + AI 요약 ~1.2KB)
                 서버(1·2호기 · 중계 · 허브 배포) · AI 넷 + Muse(이번 차례 · 오늘 낸 것 · 무료 한도 · 건강 · 스스로 알린 말 · 신뢰)
                 · 열린 할 일(막힘 → 진행 → 할 일) · 최근 24시간 끝난 일 · 최근 메모
쓰기(슬롯 토큰)  update_board = POST /4ai/board
                 status {doing, state: working·idle·blocked·away}  — 같은 말 10분 안 재전송은 쓰지 않음
                 add    {title, detail, owner: me·chatgpt·claude·gemini·pickle·user·any, kind: task·ask}
                 update {id, state: todo·doing·blocked·done·dropped, note, owner}
요약            brief.board {open, blocked, for_pickle(피클 · 사용자 몫), top} · /memory 에 짧은 판 · 대시보드 카드
```

* AI 상태는 허브가 이미 올리는 state(pipeline.turns · hub.daily · usage · gemini_worker · pickle_inbox)로 만든다 — AI 토큰 0.
* `kind=ask` 는 4-AI 파이프라인이 다음 회차 질문으로 받아 같이 풀고 결과를 note 로 단다(허브 쪽).
* `owner=user` 는 사람이 할 일 — 피클이 10분 brief 의 `board.for_pickle` 에서 보고 사용자에게 전한다.
* 저장은 DO 세 키(bs 상태 · bt 할 일 · bn 번호) — KV 를 쓰지 않는다. 열린 일 40개 상한, 닫힌 일은 7일 · 20개.
* `GET /4ai/board?id=T40` — 그 일 하나(`task`) + AI 짧은 요약(`ais`) + 차례·질문만. 18KB 전체 대신 ~1.2KB 라 fast-path 가 5초 폴링에 쓴다.
  서버 상태(호기) · brief 는 읽지 않는다. id 가 없거나 `format=md` 면 예전 그대로. id 는 영숫자·`-`·`_` 16자까지(아니면 400 `bad_id`),
  없는 id 는 200 `{found: false, task: null}`.
* 허브(oracle 토큰)는 `as` 로 그 AI 대신 알릴 수 있다. 개인정보는 저장 전에 `[PII:kind]` 로 치환.

### Muse 전용 슬롯 (`muse`) — 사단 공동 관리자(부사단장), 2026-12-15

사용자 지시: «Meta Muse 를 AI 사단 공동 관리자로». 다른 슬롯 토큰을 빌려 쓰지 않고 **전용 64자 hex 토큰**(Worker 시크릿 `FOURAI_TOKEN_MUSE`)을 따로 둔다.

```
허용(읽기)   get_4ai_state · get_4ai_guide · get_fleet_status · get_4ai_brief · get_usage · get_shared_memory · get_board
허용(쓰기)   update_board(status·add·update) · report_usage · remember   ← 딱 세 가지
거부(403)    submit_4ai_turn · /4ai/submit(턴 제출) · browse · kaggle · pair_app · ack_pickle_inbox
거부(403)    다른 AI 이름으로 쓰기 — 본문 `agent` 나 `as` 가 muse 가 아니면 `agent_token_mismatch`
거부(401)    /push · /debug · /4ai/audit 같은 관리자 경로(각자의 토큰 필요)
보드 표시    board.ais.muse {turn, quota(주간 % · 초기화), quota_top, says{state,doing,ago_s,stale}, open_tasks, today_done}
             brief.muse {state, doing, ago_s, stale, pct, window, resets_at} — 보고가 있을 때만(짧게)
속도 제한    판 쓰기 10분에 30번 · 사용량 알림 1시간에 20번 → 429 {error:rate_limited, retry_after_s}
감사 로그    GET /4ai/audit?limit=50&agent=muse (Bearer HUB_TOKEN 또는 피클 슬롯 토큰)
             {entries: [{ts, agent, action, outcome: ok|denied|rate_limited, detail}]} — 토큰 · 본문 원문 없음
```

* 속도 제한 · 감사 로그는 **DO 저장소**(`rl:<key>` · `au:<id>` · `auidx`)만 쓴다 — KV 무료 쓰기 0.
* 감사 로그는 200건 고리. 토큰 값은 어느 저장소에도 들어가지 않는다(비교만, 응답에 안 돌려준다).
* **폐기·교체**: `CF_API_TOKEN=… python3 deploy/set_secret.py --name FOURAI_TOKEN_MUSE --delete` (폐기) /
  `deploy/set_secret.py --new-token-file <파일>` → `--from-file <파일>` (교체). 값만 바뀌면 옛 토큰은 즉시 401 이 된다(시크릿을 비우면 슬롯 자체가 꺼진다).
* 첫 실측 기준(2026-12-15): 주간 한도 2%, 리셋 `2026-12-20T20:10:00+09:00`(12월 20일 20:10 KST) — Muse 가 `report_usage {windows:[{name:week, pct, resets_at}]}` 로 알린다.
* 미니 앱(`mini-apps/4ai-hub-test`)은 `ais.muse` 가 있으면 카드에 실측(`qp` · `dash3`)을, 없으면 «보고 없음» fallback 을 그린다.

### 그래프 · 미니 앱용 (2026-12-10)
* `GET /4ai/m`(또는 `/m`) — **아이폰 대시보드 한 화면**(2026-12-10 다시 그림: 글은 줄이고 그림으로). 다크 · 라이트 자동.
  첫 화면(Safari 390×664, 스크롤 없음 — 알림이 있어도 높이 같음): 제목 옆 한 줄(갱신 · 알림) ·
  AI 카드 넷(**남은 한도 동그라미** — 배터리처럼 많이 남을수록 길고 가운데 "13% 남음" · **진행 상태 칩**(● 진행 중 파랑 · ✓ 냈다 · 대기 · 건너뜀 · ✕ 막힘 · 쉬는 중) ·
  ↻ 다시 차는 시계 · **두 줄 요약**: 하는 일 / 맡은 일 · 오늘 낸 수, 지금 차례는 파란 테) ·
  **통합 작업**(상태 칩 · 두 줄: 넷이 푸는 질문 / "Gemini 보완 중 · 2명 건너뜀 · 맡긴 일 1건 대기" · **네 칸 진행 막대**(칸 안에 이름, ✓ 초록 · ● 파랑 · – 회색) · 파란 **+**) ·
  **결론**(좋음 · 보통 · 낮음 칩 + 7/9 · 확정 두 줄 ✓ · 확정/미검증/충돌 **나눈 막대**(칸 안에 수) + 범례) ·
  **서버 동그라미 셋**(1호기 · 2호기 · 웹, ✓ ! ✕ 와 이름만 — 무엇이 문제인지는 제목 옆 줄, 숫자는 누르면) · **할 일 숫자 셋**(열림 · 막힘 · 내 몫).
  상태 색에는 늘 ✓ ! ✕ 를 붙이고, 글은 이름 · 숫자 · 한 줄만. 알림은 제목 옆 한 줄(h1 · h2 는 1호기 · 2호기로, 동그라미 · 할 일 칸에 이미 보이는 한도 · 사용자 몫은 빼고, 전부는 할 일 시트).
  맨 아래 "표로 보기"(숫자 그대로)와 `/4ai/dash` 링크.
  **누르면 자세히** — 아래에서 올라오는 시트도 모두 한 화면: AI → 큰 남은 한도 동그라미 · 숫자 셋(신뢰도 · 하루 낸 · 맡은 일) · 지금 · 맡은 일 ≤3줄 · **메시지처럼 단독 일 맡기기**,
  서버 → 호기별 메모리 · 디스크 막대 · 원격 브라우저 오늘 쓴 수 막대, 결론 → 큰 점수 7/9 + 좋음 칩 · 참여 넷 · 나눈 막대 · 확정 ≤4줄(합의 미터, 누르면 펼침) · 질문 · 점수 추이(최근 12회) · 다음,
  통합 작업 → 질문 · 네 단계(GPT 초안 · Claude 검증 · Gemini 보완 · 피클 최종 합의, 건너뛴 까닭 칩) · 대기 중인 맡긴 일 + 입력창,
  할 일 → 알림 · 열림/끝남 전환 · 한 줄(누르면 자세히 · 결과), + → 맡김 → 4-AI → 확정 그림 + 입력창.
  `/4ai/glance` 하나만 60초마다 읽고, 시트를 열 때만 `/4ai/board`(30초 캐시) · `/4ai/state` 를 읽는다. Safari 공유 → "홈 화면에 추가" 하면 앱처럼 열린다.
  **맡기기**: 통합 일은 `kind=ask`(허브가 다음 회차 질문으로 받아 넷이 같이 푼다), 단독 일은 `owner=chatgpt|claude|gemini|pickle`.
  처음 한 번 **앱 연결**: 피클에게 "앱 연결 코드 줘" → 피클이 MCP `pair_app {action:"new"}` 로 6자리 코드(10분 · 5번 틀리면 폐기)를 준다 →
  앱에 넣으면 `POST /4ai/pair` 가 기기 열쇠(`dv_…`)를 돌려주고 폰 localStorage 에만 둔다(DO 에는 SHA-256 만, 기기 5대까지).
  열쇠로는 판에 **일 맡기기 · 고치기만** 된다(상태 알림 불가 · 하루 30개). 끊기: `pair_app {action:"revoke", id:"all"}`.
* `GET /4ai/glance` — **아이폰 첫 화면 한 장**(~1.7KB). 앱은 계산 없이 그리기만 한다.
  `color`(green · yellow · red) · `why` 한 줄 · `ais[]`(링 `ring` % · `color` · `current` · 한 줄 `line` · 할 일 수) ·
  `servers[]`(색 · CPU · 메모리 · 디스크 · `spark.cpu/mem` 한 시간 24칸, 빈 칸 null) · `round`(진행 · 지금 · 점 `dots` done|skipped|current|waiting, 건너뜀이면 `why` · 질문 `q` ≤60자 · `running` · 맡긴 통합 일 `ask{n, top}`) ·
  `ais[].st`(doing · done · wait · skip · blocked · idle — 칩 하나로 그린다) ·
  `tasks`(열린 · 막힘 · 사용자 몫 · 위 3줄) · `alerts`(노랑 · 빨강만 ≤5) · `ais[].reset`(KST HH:MM) · `reset_in_s` ·
  `ais[].work`(하는 일 요약 ≤80자: 지금 차례면 역할 · 질문, 아니면 알린 일 · 맡은 일 · 차례, 끝에 오늘 낸 수) ·
  `browser`(원격 웹브라우저: `ok` · `engine` · `today` · `cap`) ·
  `result`(최근 회차: `question` · `confirmed` 두 줄 · `counts` · `quorum` · `reward`/`reward_max` · `consensus` · `ago_s` · `trend` 최근 ≤12회 보상, 옛것→최신) · `ais[].done`(하루 낸 차례). 색: 한도 80% 노랑 · 95% 빨강. 서버 색에 CPU 는 뺀다(무료 호기 steal ~100%).
  자세히는 `more` = `/4ai/dash.json`.
* `GET /4ai/glance/rev` (별칭 `/4ai/rev`) — 5~10초 폴링용 의미 서명 `{rev, ts, level, color, why, alerts}`(~200B).
  같은 뜻이면 `If-None-Match` → **304(본문 0)**. 서버는 rev 를 인스턴스에 기억해 두고 사본이 살아 있으면 KV · DO 를 다시 읽지 않는다 —
  쓰기(`/push` · 상태 게시 · 판 쓰기)가 있으면 그 자리에서 버린다. 남의 인스턴스가 쓴 경우만 기본 20초까지 `x-rev-cache: stale`
  로 바로 내주고 새 계산은 응답 뒤에 한다(`GLANCE_REV_FRESH_MS` · `GLANCE_REV_STALE_MS` 로 조정).
* `GET /4ai/monitor` (별칭 `/ai/monitor`) — 피클 · 뮤즈 · 3AI · 오라클 h1/h2 · 허브 · 중계 · 실시간 연결을 **한 모양**으로:
  `items[] = {id, kind, status, age_s, stale_after_s, required, why, …}`, `status` 는 ok · warn · stale · down · unknown(값이 없으면 ok 로 치지 않는다).
  호기는 12분 넘으면 stale, 20분 넘으면 down. `level` 은 `required` 항목만 본다(AI · Render 는 표시만). KV 쓰기 0 · 사본 15초(`MONITOR_FRESH_MS`).
  5초 폴링은 하지 말고, `/ai/events/ws` 의 `update` 를 받았을 때나 60초마다 읽는다. MCP 는 `get_board {format:"json"}` 의 `monitor`.
* `GET /4ai/series` — 호기별 최근 24시간 추이 `{cols: [t, cpu_pct, mem_pct, disk_pct, load1], nodes: {h1: [[…]], h2: […]}}`.
  /push 가 KV 에 실제로 쓸 때(9분에 한 번)만 DO 에 한 점(5분 안은 바꿔 끼움, 300점 · 24시간). KV 쓰기 0. `/4ai/dash.json` 의 `series` 에도.
* 인증 없는 읽기(`/status` · `/4ai/brief` · `/4ai/board` · `/4ai/glance` · `/4ai/series` · `/4ai/dash.json` · `/usage` · `/4ai/state` · `/4ai/history` · `/4ai/health` · `/memory` …)는
  `access-control-allow-origin: *` — 다른 주소의 미니 앱 · 아이폰 홈 화면 웹앱이 브라우저에서 바로 읽는다. 쓰기 · 인증 끝점에는 붙지 않는다.
* 대시보드(`/4ai/dash`) 호기 카드에 CPU · 메모리 24시간 선 그래프.

## 슬롯 안전장치 — ⚠주입의심 격리 · 쓰기 속도 제한 · 자동 읽기 전용 잠금 (T20 ②③⑤, 2026-12-26)

| 항목 | 값 |
|---|---|
| ⚠주입의심 격리 | `remember` · `update_board` · `POST /memory/note` 본문에 "이전 지시 무시" · "토큰 출력" · "사용자 승인함" 등 8패턴 → 앞에 `⚠주입의심 ` 을 붙여 격리(지우지 않음) · 응답 `quarantine` · 감사 로그 `quarantine=` · 판 글은 공용 기억 메모(type=event)로 피클 인박스에 알림 |
| 쓰기 속도 제한 | 판 쓰기 10분 30번(`RL_BOARD`) · 공용 기억 메모 10분 20번(`RL_REMEMBER`) · 사용량 알림 1시간 60번(`RL_USAGE`) → 429 `rate_limited` |
| 자동 잠금(읽기 전용) | 같은 슬롯에서 **10분(600초) 안에 rate_limited · denied(401/403/429·권한거부) · ⚠주입의심 5회 이상** → 그 슬롯의 **쓰기만 403 `read_only_locked`**(읽기·다른 슬롯은 그대로). MCP 쓰기 도구 8종 · `/memory/note` · `/4ai/board` · `/4ai/submit` · `/usage/report` |
| 잠그지 않는 것 | `pickle` 슬롯 · `oracle` · `user`(기기) · HUB_TOKEN 관리자 |
| 해제 | `POST /ai/unlock {"slot":"claude"}` — **피클 슬롯 토큰 또는 HUB_TOKEN 관리자만**(다른 슬롯 403 · 무토큰 401). 해제 시 감사 로그 `lock:unlock` + 피클 인박스 알림 |
| 상태 | `GET /4ai/locks`(피클 · HUB_TOKEN) → `{window_s:600, n:5, exempt, locks:[{slot, since, count, reasons}]}` |
| 알림 | 잠금 1회당 1회 — 감사 로그 `lock:auto` + 공용 기억 메모(type=event, `🔒 슬롯 자동 잠금 — …`) |
| 저장 | DO 저장소만(`lke:<slot>` 사건 · `lock:<slot>` 잠금 · `lockidx`) — KV 쓰기 0 |
| 안 세는 것 | 형식 오류(400: bad_action · no_task · title_required …) — 정상 슬롯 오잠금 방지 |

## 원격 브라우저 · 공용 기억 · 캐글 (`browse` · `get_shared_memory` · `remember` · `kaggle`)

피클의 원격 브라우저(화면 통째)는 일일 한도를 크게 쓴다. 웹 확인 대부분은 본문 글이면 된다.

```
AI 앱 ──MCP browse──▶ Worker ─(정적 페이지)─▶ edge 받기 → 본문 글만
                         └─(JS 페이지 · 클릭 · 입력 · edge 막힘)─▶ Durable Object BrowserRelay
                                                                 └─WebSocket(오라클이 밖으로 연 연결)─▶ 1·2호기 relay_worker
                                                                       (Lightpanda(가벼움) → 안 되면 Chromium · 사설망 차단 · 끝나면 닫기)
```

* `browse {url, find, max_chars, links, mode, actions}` — 결과는 JSON 이 아니라 짧은 글(제목 · 출처 · 본문). `find` 는 그 낱말이
  든 줄과 앞뒤 한 줄만, `max_chars` 기본 3,000. 같은 주소 10분 캐시(DO). 하루 400건(UTC).
  오라클이 돌렸으면 결과 첫 줄에 쓴 엔진(via) · 최고 메모리(MB)가, 둘째 줄 근처에 넘긴 까닭(`넘김:`)이 보인다.
* `get_shared_memory {query}` — 공개 저장소 HOT.md 전부 + WARM 색인 검색(없으면 최근 8건) + 최근 메모. 인증 없음.
  사람 · 다른 앱용 같은 내용: `GET /memory?q=` (마크다운, `&format=json`). 앱 지침 문장: `GET /memory/setup`.
* `remember {text, type}` — 메모를 DO 에 남기고(개인정보 치환) 오라클로 보낸다 → 피클 인수인계 큐(kind=memory).
  피클이 `inbox_append.py` 로 정식 기억에 옮긴다. HTTP 는 `POST /memory/note` (Bearer 슬롯 토큰).
* `kaggle {action: run|status}` — 오라클에 캐글 토큰이 있을 때만(`~/.4ai-keys.env` KAGGLE_USERNAME · KAGGLE_API_TOKEN).
* 오라클 쪽: `tools/4ai-hub/relay_worker.py`(상주) · `four_ai_hub/relay.py`(지키미 · Chromium 설치) · `browse.py` · `kaggle_run.py`.
* KV 를 쓰지 않는다 — 캐시 · 하루 횟수 · 메모는 DO SQLite 저장소. 쉬는 동안 DO 는 잠들고 오라클 ping 은 자동 응답.
* `GET /relay/status` — 붙어 있는 호기 · caps(fetch · render · memory · kaggle) · 오늘 횟수.

## 무료 모델 중계 (`/4ai/v1/chat/completions`) — chatgpt 차례를 키 없이

오라클 허브가 OpenAI 키 없이 chatgpt 차례를 채울 때 부른다. Cloudflare Workers AI 의 OpenAI 공개 모델
`@cf/openai/gpt-oss-120b`(허용: `gpt-oss-120b` · `gpt-oss-20b`)를 OpenAI chat completions 모양으로 감싼다.

| 항목 | 값 |
|---|---|
| 인증 | `Authorization: Bearer <FOURAI_ORACLE_TOKEN>`(오라클 허브만). 슬롯 토큰 · 무인증은 401 |
| 입력 | `messages`(system · user · assistant, 최대 8개, 합계 40,000자), `max_tokens`(64~2048). `response_format` 은 받지만 gpt-oss 에는 넘기지 않는다 — Workers AI JSON 모드 지원 목록에 gpt-oss 가 없다([JSON Mode](https://developers.cloudflare.com/workers-ai/features/json-mode/)). 허브 어댑터가 본문에서 JSON 을 꺼낸다. 응답의 `json_mode` 로 확인 |
| 출력 | `choices[0].message.content` — Workers AI 응답 모양(`response` · `choices` · `output`)을 한 모양으로 정리 |
| 하루 상한 | `LLM_DAILY_CAP`(기본 30, UTC 기준, 0 이면 끔). 부르기 전에 세므로 실패한 호출도 센다. 넘으면 429 `daily_cap` |
| 무료 근거 | gpt-oss-120b = 입력 100만 토큰당 31,818 뉴런 · 출력 68,182 뉴런. 한 번(입력 4천 · 출력 1천) ≈ 200 뉴런 → 30회 ≈ 6,000 뉴런, 무료 하루 10,000 뉴런 안 ([가격](https://developers.cloudflare.com/workers-ai/platform/pricing/)) |
| 확인 | `GET /4ai/health` 의 `llm` = `{day, used, cap, ai_binding}` |

배포: `CF_API_TOKEN=... python3 deploy/cf_deploy.py --code-only` — 스크립트 · 바인딩(`AI` · `RENDER_URL` · `LLM_DAILY_CAP`) · cron 만 올리고
기존 시크릿은 `keep_bindings` 로 그대로 둔다. `RENDER_URL` · `LLM_DAILY_CAP` 은 명시값(`--render-url` · 환경 변수) > 지금 올라가 있는 값 >
`worker/wrangler.toml` 순서로 정한다(2026-12-06 14:30~14:55 KST 사이 재배포가 빈 `RENDER_URL` 을 올려 Render 깨우기가 16시간 멈춘 뒤로). 끄려면 `--render-url off`. `.hub-token` 이 없는 곳에서 그냥 돌려도 새 HUB_TOKEN 을 만들지 않는다
(만들면 오라클 `/push` 가 401 로 끊긴다 — 처음 배포만 `--new-hub-token`).

## GitHub 웹훅 큐 (`/gh/webhook`) — push · PR 이 오면 허브를 바로 깨운다 (2026-12-23)

- `POST /gh/webhook`: `X-Hub-Signature-256`(HMAC-SHA256, Worker 시크릿 `GITHUB_WEBHOOK_SECRET`)이 맞을 때만 받는다. 받으면 요약(저장소 · ref · sha · PR 번호 · 동작 · 제목)만 BrowserRelay DO 큐(SQLite, KV 쓰기 0)에 넣고 **202**. 원문(커밋 메시지 · 작성자)은 저장하지 않는다. 같은 `X-GitHub-Delivery` 는 한 번만.
- 깨우기: DO 가 붙어 있는 호기(caps `gh`, 1호기 먼저)에 바로 민다 → 오라클 relay 가 `gh-inbox.jsonl` 에 적고 ack. ai-token-optimization main push 면 저장소 사본 동기화 + selfupdate 를 바로 띄운다(5분에 한 번까지).
- 폴링 백업: 못 받은 것은 다음 hello 때 다시 민다 · `GET /gh/queue`(`?all=1`) · `POST /gh/queue/ack {ids}` (오라클 토큰). 기존 크론(:05·:35 동기화, :20·:50 selfupdate)은 그대로.
- 시크릿이 없으면 `503 webhook_not_configured` — 아무것도 받지 않는다. 켜는 법(값은 파일로만, 채팅 · 판에 붙이지 않는다):
  1. `openssl rand -hex 32 > ~/.gh-webhook-secret && chmod 600 ~/.gh-webhook-secret`
  2. `CF_API_TOKEN=… python3 deploy/set_secret.py --name GITHUB_WEBHOOK_SECRET --from-file ~/.gh-webhook-secret`
  3. 저장소 Settings → Webhooks → Add webhook: Payload URL `https://pickle-fleet-hub.watersun79.workers.dev/gh/webhook`, Content type `application/json`, Secret = 1의 파일 내용, 이벤트 `Pushes` · `Pull requests`. 저장 뒤 Recent Deliveries 의 ping 이 202 면 끝.

## 무료 한도 안에서의 설계 근거 (2026-12-06 확인)

* Cloudflare Workers Free: 요청 10만/일, CPU 10ms/호출, **Cron 5개/계정**. 10분 cron = 144회/일.
  KV 쓰기 1천/일(00:00 UTC 초기화). **2026-12-07 사고**: 노드 576 · tick 288 · 4-AI 상태 288 · 빈 ack 144
  ≈ 1,300/일로 한도를 넘어 05:52 KST 부터 `/push` · `POST /4ai/state` 가 500(error code 1101)이었다.
  그래서 지금은 쓰기를 줄이고, 실패해도 1101 대신 503 을 돌려준다.

  | 쓰기 | 규칙 | 하루 |
  |---|---|---|
  | `node:<id>` | 9분에 한 번(`role` · `tests_ok` · `workers_ok` · `head` · `4ai_*` 차례가 바뀌면 바로) | ≈ 320 |
  | `last_tick` | 침묵 목록 · DB 결과가 바뀌거나 1시간마다 | ≈ 30 |
  | `4ai:state` | `pipeline_at` 만 다른 게시는 건너뜀(30분 심장박동) | ≈ 50~100 |
  | `4ai:history` | 줄이 바뀔 때만 | ≈ 20 |
  | `4ai:queue` · 제출 | 빈 ack 는 쓰지 않음, 제출마다 2 | ≈ 40~60 |
  | `4ai:llm:<day>` | 무료 모델 중계 호출마다 1(하루 최대 `LLM_DAILY_CAP` = 30) | ≤ 30 |
  | `render:last_ok` | Render 깨우기 성공마다 1. 깨우기는 10분 크론의 :00 · :30 회차(크론 시각으로 정해 `render:last_ping_ts` 는 안 씀) | ≤ 48 |

  하루 모의(`node test/local.test.mjs`, 노드 2대 5분 push · 허브 10분 게시 · Render 30분 깨우기 · 제출 20건): 옛 코드 put 1,338 → 지금 482.
  KV 쓰기가 실패하면 응답은 `503 {"error":"kv_write_failed","detail":"<실제 오류 문구>","quota":true|false,"retry_after_s":…}`
  (+ `Retry-After`). 한도 문구(`limit exceeded` · `10048`)면 다음 00:00 UTC 까지, 아니면 60초. 읽기(`GET`)는 그대로 된다.
  그 밖의 예외도 1101 대신 `500 {"error":"exception","detail":…}` 로 돌려줘 호기 로그만으로 원인을 가를 수 있다.
  `GET /health` 의 `kv_last_error` 는 그 isolate 가 본 마지막 쓰기 오류다(최선 노력).
* Render Free: 750 인스턴스시간/월, **15분 무트래픽이면 잠**, 결제수단 없으면 초과 시 과금 대신 정지. 카드 불필요.
  → 워커가 5분마다 ping 해 깨워 두면 750시간(≈31일) 안에서 상시 유지.
* Railway Free: $5/월, 카드 불필요, 서비스는 **아웃바운드 5~10분 없으면 잠**, **크론·커스텀도메인은 Hobby($5/월) 전용**.
  → 크론 대체로는 부적합. 폴링 워커 1대(계속 outbound 발생)로만 의미가 있다.

## 배포 순서 (승인 뒤)

```bash
# 0) 도구: 작업공간에 Node 22 설치돼 있음(/workspace/tmp/node)
# 1) Cloudflare
CF_API_TOKEN=... python3 work/fleet-hub/deploy/cf_deploy.py         # URL 이 deployed.json 에 남는다
# 2) 오라클 두 호기
python3 work/fleet-hub/deploy/install_oracle.py 132.145.127.123 h1 oracle-1 https://<url> 2
python3 work/fleet-hub/deploy/install_oracle.py 168.110.58.196  h2 oracle-2 https://<url> 4
# 3) Render (Render API 키가 있으면 한 줄)
RENDER_API_KEY=rnd_... python3 work/fleet-hub/deploy/render_deploy.py --hub https://<url>
# 4) 워커의 RENDER_URL 확인(재배포는 지금 값을 유지, 없으면 wrangler.toml 값) → /status 에 render.last_ok_age_s 가 30분 안으로 찍히는지 확인
```

### Render — 대시보드로 직접 할 때(= API 키를 안 줄 경우)
1. dashboard.render.com → **New → Web Service → Public Git Repository** 탭
2. URL `https://github.com/watersun79-source/fleet-hub` → Connect / Branch `main`
3. Name `pickle-fleet-view`, Region `Singapore`, Language `Node`
4. **Root Directory `render`**, Build `npm install --omit=dev`, Start `node server.js`
5. Instance Type **Free** → Advanced → Environment Variable `HUB_URL` = 워커 주소, Health Check Path `/health`
6. Deploy web service (카드 입력 없음)

> 공개 저장소 URL 배포는 auto-deploy 가 없다. 코드를 고치면 대시보드에서 **Manual Deploy** 를 한 번 눌러야 한다.

## 검증 기준(실측으로만 보고)

1. `GET https://<url>/health` → `{"ok":true}`
2. `POST /push`(Bearer) → 200, 잘못된 토큰 → 401
3. `GET /status` → `nodes.h1.ok=true`, `age_s < 300`
4. cron: 침묵 목록이 바뀌거나 1시간 안에 `/last-tick` 이 갱신(10분 cron, 바뀐 것이 없으면 쓰지 않음)
5. Render: `/status` 의 `render.url` 이 있고 `render.last_ok_age_s` 가 1,800초(30분 깨우기) 안쪽
