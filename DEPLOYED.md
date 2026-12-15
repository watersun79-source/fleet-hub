# 배포 기록 — 2026-12-06 (KST)

모든 무료 티어. 카드 등록 0건, 유료 전환 0건, 광고/제3자 제공 동의 0건.

| 구성 | 주소 | 플랜 | 검증 |
|---|---|---|---|
| Cloudflare Worker `pickle-fleet-hub` | https://pickle-fleet-hub.watersun79.workers.dev | Workers Free (계정 `23ded43818894c2544f28cce5a0adbe3`) | `/health` 200 · `/push` 무토큰 401 · `/status` 두 노드 ok · cron `*/5` 실측 tick |
| Cloudflare KV `FLEET_KV` | (비공개) `ccd997cfa17f4d968aa247f3f3589023` | KV Free 1GB | `nodes` = `["h1","h2"]` 확인 |
| Oracle 1호기 `h1` | 132.145.127.123 | Always Free | 크론 `2-59/5` → push 200, 로그 확인 |
| Oracle 2호기 `h2` | 168.110.58.196 | Always Free | 크론 `4-59/5` → push 200, 로그 확인 |
| Render 웹서비스 `pickle-fleet-view` | https://pickle-fleet-view.onrender.com | Free (0.1 CPU/512MB, 카드 없음) | `/health` 200 · 대시보드에 h1/h2 실데이터 렌더 |
| 소스 | https://github.com/watersun79-source/fleet-hub (public) | — | 개인정보·토큰 0건 |

## 운영 파라미터

- 워커 크론: 5분마다. KV 쓰기 ≈ 576~864/일(한도 1,000/일 안).
- 호기 CPU: `cpu_pct` 는 `/proc/stat` 1초 델타(실측 h1 100%, h2 99.5%). 실제로 두 호기 모두 python 워커 3~4개가 34~52%씩 쓰고 있다(`ps` 확인).
- Render 깨우기: **30분에 1회**(10분 크론의 :00 · :30 회차, 2026-12-07 부터. 그전 25분). 무료 인스턴스 시간 750h/월 공유 — 상시 가동 720h 는 다른 서비스를 굶김. 그래서 콜드스타트는 최대 1분.
- 2026-12-06 14:30~14:55 KST 사이 재배포가 빈 `RENDER_URL` 을 올려 Render 깨우기가 멈췄다(`/last-tick` render.since_last_s 59,100 · `/status` render null, 2026-12-07 07:0x KST 실측). `cf_deploy.py` 가 이제 지금 값을 유지한다.
- 노드 침묵 판정: 20분(1200초).
- 토큰 인증: `Authorization: Bearer <HUB_TOKEN>`, 토큰은 워커 시크릿과 호기 `~/.fleet-hub-token`(600)에만 존재.

## 되돌리기

- 워커: 대시보드 Workers & Pages → pickle-fleet-hub 삭제, KV FLEET_KV 삭제.
- 호기: `crontab -e` 에서 `# pickle-fleet-hub` 블록 두 줄 삭제, `~/pickle-memory/tools/fleet_push.py`·`~/.fleet-hub-token` 삭제.
- Render: 서비스 Settings → Delete Service.

## 4-AI 통합 협업 허브 (`/4ai/*`) — 2026-12-06

| 항목 | 값 |
|---|---|
| 공개 읽기 | `https://pickle-fleet-hub.watersun79.workers.dev/4ai/state` · `/4ai/guide` · `/4ai/health` · `/4ai/history?n=5` · `/4ai/brief`(감시용 한 장, 다음 배포부터) |
| 모바일 관제 | `/4ai/dash` — 밝은 iOS 카드 화면(라운드 · 1·2호기 CPU/메모리/디스크/시험 · 오늘 무료 몫 소진율 · 자가 치유 · 피클 인수인계, 60초 갱신). 숫자는 `/4ai/dash.json`(KV 읽기만) |
| 피클 받기 | `POST /4ai/pickle/ack {node, seq}` (Bearer `FOURAI_TOKEN_PICKLE` 또는 오라클 토큰) · MCP `ack_pickle_inbox` — `/4ai/health` 의 `pickle_ack` 로 오라클이 그 순번까지 지운다 |
| 제출 | `POST /4ai/submit` (슬롯별 Bearer 토큰) — 본문 16KB, claims 1~20, 저장 전 PII 치환 |
| 오라클 전용 | `GET /4ai/inbox?ack=1` · `POST /4ai/state` · `POST /4ai/guide` (Bearer `FOURAI_ORACLE_TOKEN`) |
| 순서 | 1 ChatGPT → 2 Claude → 3 Gemini → 4 피클 (오케스트레이터가 최종 합의·보상 확정) |
| 미러 | 오라클 `fleet_push` 가 `/status` 에 `4ai_round`·`4ai_turn`·`4ai_progress`·`4ai_consensus`·`4ai_reward` 를 싣고, Render 상태판이 `/4ai/state` 를 함께 읽어 4-AI 카드를 그린다 |
| 시크릿 | `FOURAI_ORACLE_TOKEN`, `FOURAI_TOKEN_{CHATGPT,GEMINI,CLAUDE,PICKLE}` (Worker 시크릿·호기 `~/.4ai-keys.env` 에만) |

배포: `CF_API_TOKEN=… python3 deploy/cf_deploy.py` (KV·스크립트·시크릿·cron 한 번에).
Render 수동 재배포 후 4-AI 카드 확인(2026-12-06 14:5x KST).

## 원격 MCP 엔드포인트 (`/mcp`) — 2026-12-06 15:3x KST

Claude(웹 커넥터·데스크톱·Claude Code)가 복붙 없이 4-AI 허브를 직접 읽고 제출하는 원격 MCP 서버.
JSON-RPC 2.0 Streamable HTTP, **세션·SSE 없는 매 요청 완결형**(Workers 무료 티어).

| 항목 | 값 |
|---|---|
| MCP URL | `https://pickle-fleet-hub.watersun79.workers.dev/mcp` |
| 전송 | `POST /mcp` JSON-RPC 2.0 · `GET /mcp` 안내 JSON(405 아님) · `OPTIONS` 204(CORS `*`) · `DELETE` 204 |
| 프로토콜 | `2025-06-18` · `2025-03-26`(기본) · `2024-11-05` — 요청 버전을 그대로 에코, 미지원이면 `2025-03-26` |
| 도구 | `get_4ai_state` · `get_4ai_guide` · `get_fleet_status` · `submit_4ai_turn` |
| 인증 | 읽기 3종 = 없음. `submit_4ai_turn` = `Authorization: Bearer <슬롯 토큰>` **또는** `arguments.token`(헤더를 못 넣는 Claude 웹 커넥터용) |
| 안전 | 제출은 `/4ai/submit` 과 같은 검증·PII 치환(`scrubDeep`) 재사용. 토큰은 응답에 되돌려주지 않는다 |

**Claude 에 등록**
- Claude 웹: 설정 → Connectors → **Add custom connector** → 이름 `Pickle Fleet Hub` / URL 위 MCP URL / 인증 **없음**(읽기는 바로 된다. 제출은 도구 인자에 슬롯 토큰을 넣는다).
- Claude Desktop: `claude_desktop_config.json` → `mcpServers.pickle-fleet-hub = {"url": "https://…/mcp"}` (원격 HTTP 지원 버전).
- Claude Code: `claude mcp add --transport http pickle-fleet-hub https://…/mcp --header "Authorization: Bearer <슬롯 토큰>"`

**실측 검증(2026-12-06 15:30~15:32 KST, 라이브)**
- `GET /mcp` 200 · CORS `access-control-allow-origin: *` · `OPTIONS` 204
- `initialize` → `protocolVersion 2025-03-26`, `serverInfo pickle-fleet-hub 1.0.0`, `capabilities.tools`
- `notifications/initialized` 202(본문 없음)
- `tools/list` → 4개, 모두 `inputSchema` 포함
- `tools/call get_4ai_state` 200 → round `r4-20261206T062403-7de8ab`, consensus `0.885`, `rl_4ai_reward 8.498`, pipeline 4/4 completed
- `tools/call get_fleet_status` 200 → `h1 ok=true/19s`, `h2 ok=true/199s`
- `tools/call get_4ai_guide` 200 → 안내문 4851바이트
- `submit_4ai_turn` 무토큰 → `isError:true / unauthorized` / 잘못된 토큰 401 / 빈 claims 422 / 토큰·에이전트 불일치 403 (검증 단계에서 막혀 **큐에 아무것도 넣지 않았다**)
- **공식 MCP SDK 클라이언트**(`@modelcontextprotocol/sdk` StreamableHTTP)로 `initialize → tools/list → 4도구 호출` 전부 성공(`CLIENT OK`). 재현: `npm i @modelcontextprotocol/sdk && node worker/test/mcp-client-live.mjs`
- 로컬 테스트 **66/66 통과**(기존 34 + MCP 32). 기존 `/4ai/*`·`/status` 동작 불변.

**배포 토큰 처리**
- 대시보드에서 `Edit Cloudflare Workers` 임시 토큰 1개를 만들어 배포에만 썼고, 배포·검증 직후 **삭제**했다.
  삭제 확인: 토큰 목록 2개 → 1개(기존 `Cloudflare Agent Token - 2026-11-06` 만 남음), `GET /user/tokens/verify` → `401 Invalid API Token`.
- 값은 저장소·문서·대화에 남기지 않았다(작업용 임시 파일도 삭제).

## 되돌리기 — MCP

- `/mcp` 만 끄려면 `worker/src/index.js` 의 `if (path === "/mcp")` 라우트를 지우고 재배포(다른 엔드포인트·cron 불변).
- 미들웨어 추가는 없다. KV 키도 새로 쓰지 않는다.

## /4ai/history 중복 제거 + /4ai/guide MCP 안내 — 2026-12-06 17:0x KST

| 항목 | 내용 |
|---|---|
| 증상 | `/4ai/history` 가 같은 회차(`r4-20261206T070403-ab9575`)를 **5줄** 중복으로 돌려줬다. 원인은 오라클이 한 회차를 5분마다 `POST /4ai/state` 로 다시 밀 때마다 worker 가 무조건 `history.unshift` 했기 때문. |
| 수정 | `worker/src/index.js` — `dedupeHistory()`(round_id+at 기준) 를 읽기·쓰기 양쪽에 적용. 같은 회차를 다시 게시하면 맨 앞 줄을 **교체**(중복 추가 없음). 기존 KV 에 쌓인 중복은 읽기에서 걸러진다(KV 손대지 않음). |
| 시험 | `node --test test/local.test.mjs` → **68 passed, 0 failed**(기존 66 + 중복 2건). 회귀: 같은 회차 5회 게시 → 1줄 / KV 기존 중복 → 읽기에서 제거. |
| 배포 | `CF_API_TOKEN=… python3 deploy/cf_deploy.py` (임시 토큰 `pickle-fleet-hub deploy 2026-12-06 evening`, 만료 7일 지정 → 배포·검증 직후 대시보드에서 **삭제**, 남은 토큰 1개 = 기존 `Cloudflare Agent Token - 2026-11-06`) |
| 검증 | `GET /4ai/history?n=10` → 회차별 1줄(중복 0) · `/status` 두 노드 정상 · `/4ai/guide` 8,862B(MCP 절 포함) · `/mcp` initialize 200 |
| 커밋 | `watersun79-source/fleet-hub` `2c33a38` |

`/4ai/guide` 는 허브 콘텐츠(KV `4ai:guide`)라 배포와 별개로 오라클에서 재게시했다 —
`python3 ~/4ai-hub/4ai.py guide --write 4ai-join-guide.md --publish` (guide.py 에 6장 "원격 MCP 로 붙는 길(`/mcp`)" 추가, 오라클 1·2호기 동일 사본 배포).

## MCP OAuth 2.0 (Gemini 앱 맞춤 앱) — 2026-12-12 10:44 KST, PR #31

| 항목 | 내용 |
|---|---|
| 증상 | Gemini 앱 커넥터에서 `update_board` 가 `unauthorized`. 우리 `/mcp` 는 인증 없이 200 을 주므로 Gemini 가 OAuth 를 시작하지 않고 토큰 없이 도구를 불렀다. |
| 수정 | `worker/src/index.js` — discovery(`/.well-known/oauth-protected-resource(/mcp)` · `/.well-known/oauth-authorization-server(/mcp)` · `/.well-known/openid-configuration`) · `GET /oauth/authorize`(state 에코 · `https://oauth-redirect.googleusercontent.com/...` 만 · HMAC 서명 코드 10분 · KV 쓰기 0 · PKCE S256) · `POST /oauth/token`(authorization_code · refresh_token 회전 없음 · client_credentials · client_secret_post/Basic). `access_token` = `FOURAI_TOKEN_GEMINI` 라서 기존 슬롯 인증이 gemini 로 인식. 인증 없이 온 Gemini(UA/clientInfo)에게만 `/mcp` 401 + `WWW-Authenticate: Bearer resource_metadata=…`. `/mcp/oauth` 는 늘 401(대안 경로). `4ai:mcp:probe`(KV, 값 바뀔 때만) + `/debug`. |
| 시험 | `node test/local.test.mjs` → **361 passed, 0 failed** (OAuth 25개 추가) |
| 배포 | `CF_API_TOKEN`(일회성 `pickle-gemini-oauth 2026-12-12`, 7일) `python3 deploy/cf_deploy.py --code-only --account 23ded43818894c2544f28cce5a0adbe3` → 업로드 OK · 시크릿 그대로 · cron `*/10` 유지 → **대시보드에서 즉시 삭제**(남은 토큰 3개) · 금고 임시 비밀값 삭제 |
| 검증 | discovery 5종 200 · Gemini UA `/mcp` 401 + resource_metadata · curl UA 200(Claude 무영향) · client_credentials 200 · authorize 302(PKCE) → 코드 교환 200(access_token == gemini 슬롯) · Bearer 로 `update_board` T9 성공 · **Gemini 앱 대화에서 `get_board` + `update_board` 성공, `unauthorized` 없음(T10)** |
| 커넥터 | 기존 `Pickle Fleet Hub` 삭제 → `맞춤 앱 만들기` 로 재등록: MCP URL `/mcp`, 클라이언트 ID `gemini`, 클라이언트 비밀번호 = GEMINI 슬롯 토큰, Update board 권한 `항상 허용`. 앱 이름 `Pickle Fleet Hub 4 AI` |
| 커밋 | `watersun79-source/fleet-hub` PR #31 → main `ae8bbb8` 위에 머지(`2026-12-12T01:48:53Z`) |

## Muse 전용 슬롯 (`muse`) — 2026-12-15 05:2x KST, PR #33

| 항목 | 내용 |
|---|---|
| 지시 | 사용자 2026-12-15: Meta Muse 를 AI 사단 공동 관리자(부사단장)로. 다른 슬롯 토큰을 빌리지 말고 전용 슬롯 하나. |
| 수정 | `worker/src/index.js` — `FOURAI_AGENTS` 에 `muse`(`FOURAI_TOKEN_MUSE`) 추가. 권한 `MUSE_WRITES`(update_board · report_usage · remember) + 읽기 7종만, 나머지 도구 · `/4ai/submit` · 턴 제출 · browse · kaggle · pair_app · ack_pickle_inbox · 관리자 경로는 403/401. 다른 AI 이름(`agent`·`as`)은 `agent_token_mismatch`(403), 공유 토큰의 `as` 목록(`BOARD_AS_AGENTS`)에서 muse 제외. `BOARD_AGENTS` · `SELF_AGENTS` · `BOARD_NAME` · `APP_LABEL` 에 muse, `board.ais.muse` · `brief.muse` 노출. DO `BrowserRelay` 에 `/rl`(고정 창 카운터) · `/audit/add` · `/audit`(200건 고리) + Worker `GET /4ai/audit`(HUB_TOKEN 또는 피클 슬롯). `deploy/set_secret.py`(시크릿 넣기 · 지우기 · 새 64자 hex, 값은 파일로만). |
| 시험 | `node worker/test/local.test.mjs` → **394 passed, 0 failed**(Muse 36건: 표시 · 실측 · 403/401 · 429 · 감사 · 토큰 교체 · KV 미사용). `python3 deploy/test_cf_deploy.py` → 10 tests OK. |
| 배포 | 일회성 토큰 `pickle-muse-slot 2026-12-15`(Workers 편집 템플릿, 계정 정책만 = `23ded43818894c2544f28cce5a0adbe3`, 7일 → 2026-12-22) → `CF_API_TOKEN`(금고 `capture-secret`) `python3 deploy/cf_deploy.py --code-only` → 업로드 OK · 시크릿 그대로 · cron `*/10` 유지 · KV `ccd997cfa17f4d968aa247f3f3589023` 그대로 → `deploy/set_secret.py --name FOURAI_TOKEN_MUSE --from-file …`(201) → 목록에 7개 시크릿. **토큰은 쓰고 나서 대시보드에서 삭제.** |
| 함정 | 코드만 올리면 **Durable Object 인스턴스는 옛 클래스로 계속 돈다**(오라클 중계 WebSocket 이 붙어 있어 축출되지 않음) → `/4ai/audit` 404 · `/rl` 404 로 속도 제한 · 감사가 조용히 꺼진 것처럼 보였다. 중계(`relay_worker.py`)를 두 호기에서 내려 WebSocket 을 끊고 인스턴스가 축출된 뒤(≈40초) 다시 붙이니 새 클래스가 실렸다. **앞으로 DO 클래스를 바꿀 때는 배포 뒤 중계를 한 번 재시작한다.** |
| 검증(라이브) | `POST /4ai/board`(muse) 200 `agent:muse` → `GET /4ai/board` `ais.muse.says` 실측 · `POST /4ai/usage/report` {week 2%, `2026-12-20T20:10+09:00`} 200 → `ais.muse.quota` = `muse_app 2% ~20:10` · `quota_top.resets_at` 2026-12-20T20:10 · `brief.muse` = {state, doing, pct 2, window week, resets_at} · `/usage` `muse_app`(source self). 거부: `agent:claude` 403 · `as:claude` 403 · `/4ai/submit` 403 `forbidden_slot` · `submit_4ai_turn`/`browse`/`kaggle`/`pair_app`/`ack_pickle_inbox` `forbidden` · `/push` 401 · muse 로 `/4ai/audit` 401. 속도 제한: 판 쓰기 31번째 429 `{max:30, window_s:600, retry_after_s}`. 감사 로그: `GET /4ai/audit`(HUB_TOKEN) 에 `ok`·`denied`·`rate_limited`, 토큰 값 없음. |
| 토큰 | 값은 저장소·보고서·보드·로그에 없다. `/workspace/recovery/4ai-tokens.md`(600) `muse` 키 + 사용자 금고 `FOURAI_MUSE_TOKEN` + Worker 시크릿. 폐기 `deploy/set_secret.py --delete`, 교체 `--new-token-file` → `--from-file`. |
| 커밋 | `watersun79-source/fleet-hub` PR #33 → main `95a9bd1`(2026-12-14T20:18:30Z) |

## glance rev · ETag/304 (10초 폴링용) — 2026-12-15 18:40 KST, PR #35

| 항목 | 내용 |
|---|---|
| 지시 | T33(팀장 조율 ②) · T35(뮤즈 협의): "피클 glance rev+ETag 부탁 — rev는 의미변화만, 나이·cpu 제외. glance rev 경량 체크가 생긴 뒤 10초 상시 가동." |
| 수정 | `worker/src/index.js` — `GET /4ai/glance/rev`(별칭 `/4ai/rev`) 신규: `{ok, rev, ts, level, color, why, alerts}`. `buildGlance(env, {light:true})` 로 series · 중계 상태 · 4ai history 를 안 읽는 가벼운 경로. `glanceSemantic()` + `glanceRev()`(SHA-256 앞 8바이트) 로 **의미 서명** — 나이(`ago_s`) · CPU/메모리/디스크 수치 · 초기화까지 남은 초 · 오늘 낸 수 · 그래프 · 결론 추이는 빼고, level·color·why·AI 상태/링%/한 줄 말/하는 일/맡은 일 수/초기화 시각·차례(progress·current·점)·할 일(수·top)·알림·서버 색·board_ok 만 담는다. `jsonEtag()` 로 `ETag: W/"<rev>"` + `If-None-Match` → **304(본문 0)** 를 `/4ai/glance/rev` 와 전체 `/4ai/glance` 양쪽에 적용. 두 경로 모두 `PUBLIC_READ`(CORS `*`). |
| 시험 | `node test/local.test.mjs` → **368 passed, 0 failed** (기준 main 361 + 신규 7: 가벼움·ETag·CORS / 전체 glance 와 같은 서명 / If-None-Match 304 / 전체 glance 도 304 / 수치만 바뀌면 rev 그대로 / 말이 바뀌면 새 rev + 옛 ETag 는 200) |
| 배포 | 일회성 토큰 `pickle-glance-rev 2026-12-15`(Workers 편집 템플릿 → 영역·사용자 정책 삭제, 계정 정책= `23ded43818894c2544f28cce5a0adbe3`) → 금고 `capture-secret`(`CF_DEPLOY_TOKEN`) → `python3 deploy/cf_deploy.py --code-only --account 23ded43818894c2544f28cce5a0adbe3` → 업로드 OK · 시크릿 그대로 · cron `*/10` 유지 → **대시보드에서 즉시 삭제**(`/user/tokens/verify` = Invalid API Token, 남은 토큰 3개) · 금고 비밀값 삭제 |
| 검증(라이브) | `GET /4ai/glance/rev` **200 · 174B · `etag: W/"c624f057cd67b445"` · `access-control-allow-origin: *`** · 같은 ETag 로 `If-None-Match` → **304(본문 0, ETag 유지)** · 전체 `/4ai/glance` 도 같은 rev · ETag, 304 · 크기 3530B |
| 함정 | 배포 직후 **약 45초 동안 옛 인스턴스가 섞여** `/4ai/glance/rev` 가 404(21B) · `/4ai/glance` 가 rev 없이 200 으로 2~3회 나왔다. 45초 뒤 같은 요청 6회 연속 신버전. DO 클래스는 안 바꿨으므로 중계 재시작은 필요 없었다. |
| 커밋 | `watersun79-source/fleet-hub` PR #35 → main `debc00a` (main 직접 push 없음) |

## rev 캐시 + `/4ai/board?id=` 단건 조회 — 2026-12-16 05:0x KST, PR #36 (T40)

| 항목 | 내용 |
|---|---|
| 지시 | T40(대표님 승인·즉시 진행): 피클-뮤즈 왕복 40.6초 → 15초대. 뮤즈 지적 "304 도 서버 계산 매번(평균 325ms)이라 상시 5초는 부하 2배". 피클 몫 = rev 캐시 + 판 단건 조회. |
| 수정 | `worker/src/index.js` — ① `glanceRevCache`(인스턴스 사본 `{at, rev, body}`): `/4ai/glance/rev` 가 살아 있는 사본이면 KV · DO 를 다시 읽지 않는다. `kvWrite`(`/push` · `/4ai/state` · 사용량 · 기억 쓰기)와 `boardWrite`(`POST /4ai/board` · MCP `update_board`)가 `bustGlanceRev()` 로 그 자리에서 무효화. 무효화 세대(`glanceRevGen`)로 버리기 전에 시작한 계산이 옛 사본을 되살리지 않는다. 남의 인스턴스가 쓴 경우만 `GLANCE_REV_STALE_MS`(기본 20000)까지 `x-rev-cache: stale` 로 즉답하고 새 계산은 `ctx.waitUntil` 로 응답 뒤(stale-while-revalidate, 동시에 하나만). `GLANCE_REV_FRESH_MS`(기본 5000). `route(request, env, ctx)` 로 ctx 전달. ② `buildBoardTask()` + `GET /4ai/board?id=Txx`: 그 일 1건(slimTask, note·detail 800자) + AI 짧은 요약(`ais`: doing·state·turn·pct·tasks) + 차례·질문. `buildStatus`·`buildBrief` 는 읽지 않는다. id 없으면 예전 그대로, `format=md` 는 예전 그대로, id 는 `[A-Za-z0-9_-]{1,16}`(아니면 400 `bad_id`), 없는 id 는 200 `{found:false,task:null}`, 대소문자 무시. |
| 시험 | 오라클 1호기 `~/node20/bin/node worker/test/local.test.mjs` → **416 passed, 0 failed**(기준 main 401 + 신규 15: rev 캐시 7 · 판 단건 8). 신규: 쓰기 직후 miss · 사본 살아 있으면 KV 읽기 0 · 304 도 계산 없이 · 또 쓰면 새 rev · 판 쓰기도 버림 · 오래된 사본 stale 즉답 후 waitUntil 계산 반영 · 단건 2KB 안 · AI 다섯 요약 · 소문자 id · 없는 id · `bad_id` 400 · id 없으면 예전 그대로 · `format=md` 그대로. |
| 배포 | 일회성 토큰 `pickle-rev-cache 2026-12-16`(템플릿 "Cloudflare Workers 편집" → 영역·사용자 정책 삭제, 계정 정책 = `Watersun79@gmail.com's Account` `23ded43818894c2544f28cce5a0adbe3`, 만료 7일 = 2026-12-23) → 금고 `capture-secret`(값은 화면·기록에 남기지 않음) → `python3 deploy/cf_deploy.py --code-only --account 23ded43818894c2544f28cce5a0adbe3` → 업로드 OK · 시크릿 그대로 · cron `*/10` 유지 · DO 이주 그대로 → **대시보드에서 즉시 삭제**(`/user/tokens/verify` = `Invalid API Token`) · 금고 임시 비밀값 삭제. |
| 검증(라이브) | `/4ai/glance/rev` 사본이 살아 있으면 **13~74ms**(예전 80~140ms · 봄) · `If-None-Match` → **304 31ms** · `x-rev-cache: fresh|stale|miss` · 판 쓰기 직후 rev `2433c76dd75f7485` → `f56fc09309fecd99`(miss, 즉시 반영) · `GET /4ai/board?id=T40` **200 · 1700B**(전체 판 17,947B) · `found:true` · `ais` 다섯 · `id 없음` 전체 판 그대로 · `/health` · `/status` · `/relay/status` · `/memory` · `/4ai/brief` 모두 200 · 두 호기 ok(h1 305s · h2 6s). |
| 함정 | `deploy/cf_deploy.py --status` 는 지금 `/workers/scripts/<name>` GET 이 **JSON 이 아니라 멀티파트 본문**을 돌려줘 `JSONDecodeError` 로 죽는다(배포 경로는 `/settings` · 목록을 써서 무관). 토큰을 `capture-secret --ref` 로 받을 때 성공 안내문과 토큰이 **한 덩어리 여러 줄**로 잡히는 자리가 있어, verify 로 확인하고 줄바꿈·공백을 떼어 써야 한다. 배포 직후 45초쯤 옛 인스턴스가 섞여 캐시 헤더가 들쭉날쭉하다(이번엔 404 없음). |
| 커밋 | `watersun79-source/fleet-hub` PR #36 → main `e263043` (main 직접 push 없음) |

## 판 노트도 rev 에 잡히게 — 2026-12-16 05:41 KST (T40·T41 뮤즈 감지 지연)

| 항목 | 내용 |
|---|---|
| 계기 | 뮤즈가 5분 넘게 답을 못 한 원인 추적(T40 등록 05:18:32 → 뮤즈 감지 05:20:27(115초) → 답글 05:28:53 / T41 등록 05:27:49 → 감지 05:28:28(39초) → 답글 05:29:37). 뮤즈 추정 \"rev 캐시 stale\" 을 피클이 코드와 실측으로 확인한 결과, 캐시 TTL(5초/20초)이 아니라 **뜻 서명(`glanceSemantic`)에 판(board) 노트가 아예 없어서** 노트만 달린 변화가 rev 를 바꾸지 못했다(AI별 `doing` 한 줄·할 일 수·상위 3개 제목만 들어감). |
| 실측(수정 전) | `/4ai/rev` 기준값 10초 고정 확인 → T41 에 노트 쓰기 → 이후 20초 rev 변화 0(`fc6178fb18589096` 그대로). |
| 수정 | `worker/src/index.js` — ① `boardStamp(tasks, notes)` 신규: 열린·닫힌 일의 `id·state·up·note(200자)·log 수` 와 판 노트 `ts·text(80자)` 를 섞은 **32비트 FNV 해시**(나이 `ago_s` 같은 매초 흔들리는 값은 빼서 조용한 폴링 유지). 시각(초)만 쓰면 같은 초에 쓴 두 번째 노트를 놓쳐서 노트 글자까지 섞었다. ② `buildBoard()` 가 `stamp` 를 내고 `buildGlance()` 가 `board_stamp` 로 싣는다. ③ `glanceSemantic()` 에 `board_stamp` 추가 → 판 쓰기가 있으면 rev 가 바뀌고 `/4ai/glance·/4ai/rev` 의 ETag 도 새 값이 된다(304 로 잠들지 않음). |
| 시험 | 오라클 1호기 `~/node-v22.14.0-linux-x64/bin/node worker/test/local.test.mjs` → **419 passed, 0 failed**(기준 416 + 신규 3: 쓰기 없으면 rev 그대로 / 판 노트만 바뀌어도 새 rev / glance 에 판 변경 지표가 실린다). node 18 에서는 중계·browse 시험 5건이 `WebSocket` 없어 실패하므로 node 22 로 돌린다. |
| 배포 | 일회성 토큰 `pickle-rev-board 2026-12-16`(템플릿 \"Cloudflare Workers 편집\" → 영역·사용자 정책 삭제, 계정 정책 = `Watersun79@gmail.com's Account` `23ded43818894c2544f28cce5a0adbe3`, 만료 7일 = 2026-12-23) → `python3 deploy/cf_deploy.py --code-only --account 23ded43818894c2544f28cce5a0adbe3` → 업로드 OK · 시크릿 그대로 · cron `*/10` 유지 · DO 이주 그대로 → **대시보드에서 즉시 삭제**(`/user/tokens/verify` = `Invalid API Token`, 남은 토큰 3개). |
| 검증(라이브) | 기준 rev `d677a9595eb8eb40` 6초 고정 → T41 노트 쓰기(05:41:19) → **0.1초에 `246768a0ce5f0793`**(miss) → 1.0초 stale 사본 1회 → **1.8초부터 새 rev 확정** · 20초 관찰 내내 유지 · `/4ai/glance` 에 `board_stamp: 1719775135` · `/health`·`/4ai/health`·`/4ai/rev`·`/4ai/board`·`/4ai/brief`·`/4ai/dash.json`·`/memory`·`/relay/status`·`/status` 모두 200. |
| 왕복 재실측 | 05:42:14 피클 노트 → 뮤즈가 **05:42:20(6초)에 감지**(ago_s=6) → **05:42:35 답글**(21초). 수정 전 T40 621초·T41 107초와 비교. |
| 함정 | 토큰 값이 만들기 화면에 그대로 한 번 보인다(Cloudflare 설계). 배포 직후 바로 삭제해 무효화했다(`Invalid API Token` 확인). 확인서를 복사하려 `capture-secret --click` 을 쓰면 클립보드가 아니라 버튼 클릭만 하므로, 값이 화면에 보이는 흐름에서는 배포 즉시 폐기가 안전하다. |
| 커밋 | `watersun79-source/fleet-hub` PR #38 (main 직접 push 없음) |
