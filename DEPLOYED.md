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

## T29 실시간 푸시(SSE) — `GET /4ai/events` — 2026-12-16 06:5x KST, PR #39

| 항목 | 내용 |
|---|---|
| 지시 | 대표님 승인(예상 8~10%) — T29 SSE 실시간 푸시 구축·배포. 목표: 쓰기가 있으면 폴링을 기다리지 않고 1초 안에 연결된 클라이언트로 민다. |
| 수정 | `worker/src/index.js` — ① `GET /4ai/events`(별칭 `/events`, `PUBLIC_READ` · CORS `*`): `text/event-stream`, 첫 마디 `retry: 3000` + `event: hello {rev, ts, level, why, alerts}`, 쓰기마다 `event: update {rev, type, id, owner, state, kind, title, note, agent}`, `: ping` 10초, 스트림 5분 상한(`event: bye`), `Last-Event-ID` 메꾸기(최근 32개), `?stats=1`. ② 새 Durable Object **`FleetEventHub`**(이주 `v2-events`, `new_sqlite_classes`) 하나가 연결을 들고 `/stream` · `/publish` · `/stats` 를 맡는다. ③ 쓰기 경로 다섯이 `publishEvent()` 로 민다 — `POST /4ai/board`(MCP `update_board` 포함) · `POST /4ai/state`(stored 일 때) · `POST /4ai/push`(KV 에 실제로 쓴 때) · `POST /4ai/usage/report` · `POST /memory/note`. ④ 응답은 막지 않는다 — `ctx.waitUntil`. ⑤ rev 는 `revForEvent()` → `refreshGlanceRev()` 로 **폴링과 같은 함수·같은 사본 캐시**를 쓴다(같은 세대의 계산이 진행 중이면 그 결과를 같이 써서 쓰기 폭주에도 glance 계산은 하나). ⑥ `glanceRevCache` 항목에 `gen` 을 넣어 "이미 이 세대의 계산이 끝났는지"를 안다. ⑦ `EVENTS` 바인딩이 없으면 `503 events_not_deployed` — 부르는 쪽은 그대로 폴링으로 돌아간다. |
| 배포 스크립트 | `deploy/cf_deploy.py` — `EVENTS_CLASS`/`EVENTS_TAG` 추가, `events_metadata(tag)` 가 `v2-events`(old_tag = 지금 태그)를 한 번만 붙이고 이주 태그가 이미 `v2-events` 면 붙이지 않는다. 처음 배포(tag `""`)면 두 클래스를 한 이주로. `worker/wrangler.toml` 에도 같은 바인딩·이주를 적었다. |
| 시험 | `node test/local.test.mjs` → **438 passed, 0 failed**(기준 main 419 + 신규 19: 바인딩 없음 503 · 200 text/event-stream · CORS · retry · hello rev · hello rev = `/4ai/glance/rev` rev · 판 쓰기 → update(id·owner·state·rev) 1초 안 · update rev = 폴링 rev · 이벤트 id · `/memory/note` 이벤트 · `/push` 이벤트 · `: ping` · stats · Last-Event-ID 메꾸기 · 깨진 publish 400 · DO stats 두 연결). `python3 deploy/test_cf_deploy.py` → **10 OK**(이주 `v2-events` 가 `v1-relay` 를 `old_tag` 로 잇는 것까지). 곁들여 기준 main 에서 같은 밀리초에 다시 읽으면 'fresh' 가 되던 rev 캐시 stale 시험 흔들림 1건을 3ms 간격으로 고쳤다(그 전에는 417 passed / 2 failed 로 떠 있었다). |
| 배포 | `PR #39` → main `fb8f850` 머지 → 일회성 토큰 `pickle-sse-events 2026-12-16`(템플릿 "Cloudflare Workers 편집" → 영역·사용자 정책 삭제, 계정 정책 = `Watersun79@gmail.com's Account` `23ded43818894c2544f28cce5a0adbe3`, 만료 7일 = 2026-12-23) → `python3 deploy/cf_deploy.py --code-only --account …` → 업로드 OK · 시크릿 그대로 · cron `*/10` 유지 · **이주 추가 v2-events** → **대시보드에서 즉시 삭제**(`/user/tokens/verify` = 401, 남은 토큰 3개) · 금고 임시값 삭제. |
| 검증(라이브) | `GET /4ai/events` **200 · text/event-stream** · `retry: 3000` · `event: hello` rev `7a825fccae5ff897` = `/4ai/glance/rev` rev(같은 값) · `: ping` 도착 · 판 쓰기(`update T29`) → **`event: update` 49ms · 82ms**(rev `ef3ee5d9a3800b4a` = 그 직후 폴링 rev, 폴링과 완전 호환) · `?stats=1` `{clients, recent, last_id, labels}` · `POST /4ai/events` 405 · 나머지 `/health` `/status` `/4ai/brief` `/4ai/board?id=T29` `/4ai/glance` `/4ai/glance/rev` `/4ai/dash.json` `/memory` `/relay/status` `/4ai/health` `/usage` 모두 200. |
| 함정 | 새 DO 클래스라 인스턴스가 처음부터 새 코드로 뜬다 — PR #33 때처럼 중계(relay_worker)를 재시작할 필요가 없었다(BrowserRelay 클래스는 건드리지 않았다). Cloudflare 가 `python-urllib` 기본 UA 를 1010(access denied)으로 막아, 스크립트로 칠 때는 `user-agent` 를 넣어야 한다 — 처음 시험의 403 은 토큰 문제가 아니라 이것이었다. 토큰 값은 만들기 화면에 한 번 보이므로 확인서 스냅샷을 남기지 않고 바로 폐기했다. |
| 감시 연동 | `🔔-ai-보고-10초-감시-02~15·19~30`(26슬롯) `check.sh` **v4**: 먼저 `GET /4ai/events`(SSE)를 16초 열어 두고 판·상태 쓰기가 오면 그 자리에서 평가한다(실측 **0.5초** 감지 — 쓰기 3.0s → exit 0 3.5s). hello 의 rev 가 저장된 etag 와 같으면 조용히 지나가고, 쓰기가 없으면 exit 1. 문이 없거나 끊기면(`Content-Type` 아님 · 예외 · 404) 예전 `rev` ETag 304 3초×7 폴링으로 **자동 폴백**(폴백 경로 19초 정상 동작 확인). `state/seen.json` 에 `last_id` 를 더해 재접속 때 끊긴 사이 이벤트를 메꾼다. |
| 검증(실시간) | 앞의 82ms(판 쓰기→이벤트)보다 한 겹 더: 감시 슬롯 06을 띄워 두고 T17 에 `oracle` 토큰으로 시험 줄을 쓰자 **0.5초 만에 깨어나** `URGENT: T17(claude/todo) …` 를 찍고 exit 0. 같은 시험 줄로 폴링하던 예전 경로는 최대 3초(샘플 간격)+왕복이었다. |
| 남은 과제 | ① 뮤즈 5초 폴링 → SSE 전환(T49 등록). ② DO 연결 수·duration 관측(무료 한도 400k GB-s 추정 사용 2만 안쪽). ③ `event: update` 에 `board_stamp` 를 실을지(지금은 rev 로 충분). ④ 판 전체(`/4ai/board`) 대신 `?id=` 단건 + SSE 조합으로 뮤즈 왕복 더 줄이기. |
| 커밋 | `watersun79-source/fleet-hub` PR #39 → main `fb8f850` (main 직접 push 없음) |

### 덧 — 응답 CORS 누락 수정과 재배포 (2026-12-16 07:1x KST, PR #41)

| 항목 | 내용 |
|---|---|
| 증상 | 배포 뒤 라이브 응답에 `access-control-allow-origin` 이 **없었다**(로컬 시험은 통과). |
| 원인 | DO(`stub.fetch`)가 돌려준 `Response` 의 머리글은 Worker 에서 **불변**이라 `PUBLIC_READ` 경로의 `res.headers.set(...)` 이 예외를 던지고 `catch` 로 조용히 넘어갔다. 시험은 같은 프로세스에서 만든 가변 머리글 `Response` 를 써서 이 차이를 못 봤다. |
| 수정 | `eventsResponse` 가 DO 응답을 새 `Response` 로 한 겹 감싸 머리글을 붙인다(본문은 그대로 스트리밍). |
| 시험 | `node test/local.test.mjs` → **438 passed, 0 failed** |
| 배포 | 일회성 토큰 `pickle-sse-cors 2026-12-16`(같은 템플릿·계정 정책만·7일) → `cf_deploy.py --code-only` → 업로드 OK · 이주 이미 적용 → **즉시 삭제**(verify 401, 남은 토큰 3개) · 금고 임시값 삭제. |
| 검증(라이브) | `GET /4ai/events` **200 · text/event-stream · `access-control-allow-origin: *`** · `/4ai/brief` `/4ai/board` `/4ai/glance/rev` `/memory` `/relay/status` 모두 200 · `: ping` 10.2s·20.2s·30.2s(30초 관찰) |
| 커밋 | `watersun79-source/fleet-hub` PR #41 → main `3130653` |

## DO 메모리 KV 캐시 — KV 읽기 하루 10만 회 초과(500) 근본 수정 — 2026-12-17 09:2x KST, PR #44

| 항목 | 내용 |
|---|---|
| 증상 | 2026-12-17 06:44 KST `pickle-fleet-hub` 가 Cloudflare 무료 플랜 일일 KV `get()` 한도(10만 회)를 넘겨 `/4ai/brief`·`/4ai/glance`·`/4ai/board` 가 HTTP 500(`KV get() limit exceeded for the day.`). 오라클 `fleet_push.log` 에도 같은 500 이 13회. 09:00 KST(00:00 UTC) 초기화로 잠시 풀렸으나 같은 양이면 다시 넘는다 — 초기화 뒤 22분 만에 read 8,739(UTC 00:00~00:22, Cloudflare 분석 실측)로 시간당 2.4만 페이스. |
| 원인 | 읽기마다 KV 를 직접 읽는다 — `brief` 5회, `glance`·`glance/rev` 계산 6회, `board` 5회. rev 캐시(5s/20s)는 같은 isolate 안에서만 듣고, 폴러가 여럿이라 대부분 miss. |
| 수정 | ① `BrowserRelay`(DO)가 KV 값 12키(`4ai:state`·`4ai:history`·`4ai:guide`·`4ai:queue`·`nodes`·`node:h1`·`node:h2`·`render:last_ok`·`usage:self`·`4ai:pickle_ack`·`last_tick`·`4ai:mcp:probe`)을 메모리에 들고 **첫 요청(콜드 스타트)에만** KV 를 읽는다. 잠들었다 깨면 DO SQLite(`kvc:*`)에서 되살리고, 그마저 없을 때만 KV. 안전 수명 `KV_CACHE_TTL_MS`(기본 10분·최대 24시간). ② 워커는 요청마다 `env.FLEET_KV` 를 감싸(`kvCacheEnv`) **한 번의 묶음 `POST /kv/get`** 으로 필요한 키와 게시 판(`/board`)까지 받는다. ③ 쓰기(`kvPut`/`kvDel`)는 KV 에 쓴 뒤 `POST /kv/set` 으로 DO 사본을 그 자리에서 고친다 — 판을 쓴 뒤에는 묶음 사본도 버린다(`invalidateBoard`). ④ DO 에 KV 바인딩이 없거나 묶음이 실패하면(`missed`) 워커가 KV 를 읽어 채운다. ⑤ `/relay/status` 에 `kv_cache {keys·hits·kvReads·misses·sets}`. |
| 시험 | 오라클 1호기 `~/node20/bin/node worker/test/local.test.mjs` → **451 passed / 0 failed**. 신규 14-2: 콜드 스타트 뒤 `brief`·`board`·`status` **KV 읽기 0** · 한 요청 중계 호출 1~2회 · 상태 게시·`/push` 뒤 추가 KV 읽기 0 · DO 재기동(같은 저장소, 새 인스턴스) 뒤에도 KV 0 · DO 가 KV 를 못 봐도 워커가 채워 정상. 기존 "남의 인스턴스가 KV 를 바꿈" 시험은 그 인스턴스의 `kvPut` 과 같은 효과(`/kv/set` 포함)로 바꿨다. |
| 배포 | PR #44 → main `d8b57fa` 머지 → 일회성 토큰 `pickle-do-kv-cache 2026-12-17`(템플릿 "Cloudflare Workers 편집" → 영역·사용자 정책 삭제, 계정 정책 = `Watersun79@gmail.com's Account` `23ded43818894c2544f28cce5a0adbe3`, 만료 7일 = 2026-12-24) → 금고 `capture-secret`(`CF_DEPLOY_TOKEN`)으로만 값 받음 → `python3 deploy/cf_deploy.py --code-only --account …` → 업로드 OK · 시크릿 그대로 · cron `*/10` 유지 · 이주 그대로 → **대시보드에서 즉시 삭제**(`/user/tokens/verify` = 401 `Invalid API Token`, 남은 토큰 3개) · 금고 임시값 삭제. |
| 함정 | BrowserRelay 클래스를 고쳤으므로 **DO 인스턴스가 옛 코드로 계속 돈다**(오라클 중계 WebSocket 이 붙어 축출 안 됨). 두 호기의 `relay_worker` 를 내렸다 다시 띄워 소켓을 끊고 새 클래스를 실었다 — `pkill -f "relay_worker.py --node h1"` 은 SSH 명령줄 자체가 패턴에 걸려 세션이 함께 죽으니(`RC -1`) 결과는 따로 확인하고 `nohup python3 -B relay_worker.py --node hN` 으로 다시 띄운다. |
| 검증(라이브) | `/4ai/brief` **200 · 0.13s · 3.1KB** · `/4ai/glance/rev` **200 · 0.04s** · `/4ai/board` **200 · 0.08s · 16.6KB** · `/status` 200 · `/relay/status` 200. `relay/status.kv_cache` = `{keys:12, hits:768, kvReads:0, misses:0}` (18회 연속 읽기 뒤). 두 호기 중계 재접속 `{h1,h2}` caps `fetch·memory·render·kaggle`, busy false. `brief.level` `critical(worker_down)` → `ok` — 06:5x KV 장애 동안 오라클이 `/status` 를 못 읽어 doctor 판정이 굳어 있던 것을 `4ai.py doctor --node h1` 로 다시 재게 해 풀었다(그 뒤 `info:quota_resting`·`info:heal_recurring` 만). |
| 커밋 | `watersun79-source/fleet-hub` PR #44 → main `d8b57fa` (main 직접 push 없음) |

## SSE board 이벤트에 Muse sig·muse_changed — 피클–뮤즈 거의 실시간화 — 2026-12-17 12:0x KST, PR #46

| 항목 | 내용 |
|---|---|
| 배경 | T68·T70 — 뮤즈가 board 를 다시 조회하지 않고 SSE 이벤트만으로 fast-path 판정을 하게 해 달라는 요청(T70 합의 모양). |
| 이벤트 추가 | board 이벤트에 `sig`: `{level, h1:[ok,tests_ok], h2:[ok,tests_ok], doctor:[codes], open, blocked, tasks:["T68:doing:muse"], muse:[{id,state,by,note}], stalled_doing:[id(>1200s)], alerts:[...]}` · `muse_changed:[{id,state,by,title,detail,note,at,up}]`(원문, 140자 clip 아님) · top-level `detail`. `sig.muse.note`는 본인 글(`by=muse` 또는 `[뮤즈` 접두사)이면 `"self"`. |
| 구현 | `buildGlance` 끝에서 비열거 속성 `__sseSig` 생성(기존 `/4ai/glance` JSON 모양 불변) → `refreshGlanceRev` 캐시 엔트리에 `sig` 저장 → `revForEvent`가 엔트리 반환 → `publishEvent`가 board 이벤트에 `sig` 첨부. `/4ai/board` 쓰기 `publishEvent`에 `detail`·`muse_changed` 추가. |
| 시험 | 오라클 1호기 `~/node20/bin/node test/local.test.mjs` → **454 passed / 0 failed** (451 + 신규 3) |
| 배포 | PR #46 → main `a7df657` 머지 → 일회성 토큰 `pickle-sse-muse-sig 2026-12-17`(Workers 편집 템플릿, 영역 정책 삭제·계정 정책만, 7일) → 금고 `capture-secret` → `cf_deploy.py --code-only --account 23ded43818894c2544f28cce5a0adbe3` → 업로드 OK · 시크릿 유지 · cron `*/10` 유지 → 대시보드에서 **즉시 삭제** · 금고 `delete-secret CF_DEPLOY_TOKEN`. |
| 검증(라이브) | T73·T75·T78·T82 의 SSE update 에 `sig` · `muse_changed` 도착 확인(`has_sig:true, has_muse_changed:true`) · `/4ai/glance` 응답에 `__sseSig` 미노출 · `/4ai/brief` level ok. |
| 함정 | 이 토큰은 **계정 API 토큰**이라 `/user/tokens/verify` 는 `Invalid API Token` 을 준다(실제로는 `GET /accounts/.../workers/scripts` 가 200 — 그 엔드포인트로 확인). Durable Object 클래스는 안 건드렸으므로 relay_worker 재시작 불필요. |
| 커밋 | `watersun79-source/fleet-hub` PR #46 → main `a7df657` (main 직접 push 없음) |


## Worker `/ai/*` 별칭 (AI-hub 이름 통일 2단계) — 2026-12-18 07:0x KST, PR #48

| 항목 | 내용 |
|---|---|
| 지시 | 2026-12-17 AI-hub 이름 통일 2단계 — Worker `/ai/*` 별칭(기존 `/4ai/*` 유지). |
| 수정 | `worker/src/index.js` `route()` 머리 + `fetch()` CORS 판정에서 `/ai` → `/4ai`, `/ai/…` → `/4ai/…` **경로만 치환**(라우트·KV 키·응답 불변). `worker/test/local.test.mjs` 에 별칭 시험 4건 추가 — `/ai/brief == /4ai/brief` · `/ai/health` 200 ok · `/ai/board == /4ai/board` CORS `*` · `/ai/brief` CORS `*`. |
| 시험 | 오라클 1호기 `~/node-v22.14.0-linux-x64/bin/node worker/test/local.test.mjs` → **458 passed, 0 failed**(기준 main 454 + 신규 4). PR 이 처음 올린 시험은 `/ai/status`(없는 라우트 — `/4ai/status` 404)를 기대해 1건 실패(457 passed / 1 failed) → 실재 라우트 `/ai/board` 비교로 정정한 커밋 `3b91bae` 를 PR 브랜치에 추가 후 전수 통과. |
| 머지 | PR #48 → main `81b3e8f`(squash, 2026-12-17T21:56:55Z). 머지 트리 == 시험 트리(`3b91bae`) diff 0. |
| 배포 | 일회성 계정 토큰 `pickle-ai-alias 2026-12-18`(Workers 편집 템플릿, 영역 정책 삭제·계정 정책만 = `Watersun79@gmail.com's Account` `23ded43818894c2544f28cce5a0adbe3`, 만료 7일) → `vault capture-secret CF_DEPLOY_TOKEN --ref …` → `CF_API_TOKEN="$CF_DEPLOY_TOKEN" python3 deploy/cf_deploy.py --code-only --account 23ded43818894c2544f28cce5a0adbe3` → 업로드 OK · 시크릿 그대로 · cron `*/10` 유지 · DO 이주 그대로 → **대시보드에서 즉시 삭제**(`/user/tokens/verify` 401 `Invalid API Token` · workers scripts 401) → 금고 `delete-secret CF_DEPLOY_TOKEN`. |
| 검증(라이브) | `/ai/health` **200**(198B) · `/4ai/health` **200**(198B) · `/ai/brief` == `/4ai/brief`(level·hub.build·nodes 동일) · `/ai/board` 200 · CORS `*`(`/ai/brief` `/ai/board` `/ai/health` `/4ai/health`) · `/health`·`/status`·`/ai/glance`·`/relay/status` 200 · `/4ai/status` 는 404(원래 없는 라우트). |
| 함정 | DO 클래스 변경 없음 → relay_worker 재시작 불필요(같은 시각 1·2호기 relay 지킴이 크론 추가로 relay 가 한 번 재기동돼 연결은 정상 `connected: true`). |
| 커밋 | `watersun79-source/fleet-hub` PR #48 → main `81b3e8f` (main 직접 push 없음) |

## T228 — 렌더 10분 · 노드 5분 · 사용량 1%p · 일시중단 pause 분리 + KV 절약 모드 — 2026-12-20 06:4x KST, PR #50

| 항목 | 내용 |
|---|---|
| 지시 | AI-hub 보드 T228 (대표님 06:17 "거의 실시간 최대 적용: 렌더·오라클·사용량 주기 단축") — 무료 한도 안 최대 단축. |
| 수정 | ① `RENDER_EVERY_S` 30분→10분(600s · 48→144회/일 · `render:last_ok` +96 writes/일). Render 무료 슬립은 15분이라 24/7 깨워도 720h(30일)·744h(31일) < 750h/월(워크스페이스, 서비스 1개). ② `NODE_MIN_WRITE_S` 9분→4.5분(270s): 5분 push 를 매번 기록(노드 288→576 writes/일). oracle crontab: h1 `3-59/5`, h2 `6-59/5` (백업 `~/crontab.bak-20261220-t228`). ③ `SELF_MIN_STEP` 5→1 · `RL_USAGE` 20→60/시간 (피클은 턴마다 보고해 429·5%p 절약에 보드 pct 가 15 vs 19 로 묵었음) · `boardAis` 가 상태의 묵은 `usage.ai` 사본을 살아 있는 `usage:self` 로 교체. ④ `4ai:pause {on:true}` → brief/board `why:["state_paused"]` · `level:"ok"` · `paused:{on,since,note}` (다른 위급은 그대로 critical). `POST/GET /4ai/pause`(oracle/pickle 토큰). ⑤ **KV 절약 모드**: `kvWrite()` 가 DO SQLite `kvw:<UTC date>` 를 +1(`/kvw`·`/kvw/bump`), 하루 850건(`KVW_LEAN_AT`) 이상이면 노드 540s · Render 30분 · usage 5%p 로 자동 복귀 — 한도 1,000 에 15% 여유. |
| 시험 | 오라클 1호기 `~/node20/bin/node worker/test/local.test.mjs` → **476 passed, 0 failed** (기준 451 + T228 신규 25, 수정: 1%p·4.5분선·10분 핑·RL 60). 하루 모의(최대 속도, 절약 모드 없이): put **866** · delete 20 · Render 144회. |
| 배포 | PR #50 → main `0b9fb22`(squash) → 일회성 계정 토큰 `pickle-t228-intervals 2026-12-20`(Workers 편집 템플릿, 영역 정책 삭제·계정 정책만 = `23ded43818894c2544f28cce5a0adbe3`, 만료 7일) → `vault capture-secret CF_DEPLOY_TOKEN --ref` → `CF_API_TOKEN="$CF_DEPLOY_TOKEN" python3 deploy/cf_deploy.py --code-only --account 23ded43818894c2544f28cce5a0adbe3` → 업로드 OK · 시크릿 유지 · cron `*/10` 유지 → 대시보드에서 **즉시 삭제** · 금고 `delete-secret CF_DEPLOY_TOKEN` · `/user/tokens/verify` **401**. |
| DO 반영 | BrowserRelay 클래스에 라우트가 늘어 두 호기 `relay_worker` 를 내렸다 다시 띄움(`pkill -f 'relay_worker[.]py --node hN'` → `~/relay-guard.sh hN`) → h1 PID 3307281 · h2 PID 2505169 · `/relay/status` 둘 다 재접속(`kv_cache.keys` 12→13 = `4ai:pause` 포함). |
| 검증(라이브) | 21:40 UTC 크론이 Render 핑(10분 간격 확인 · `render_age_s` 39→115초대) · `POST /4ai/pause {on:true,note:"4-AI 일시중단 2026-12-17 12:45 (# PAUSED_20261217)"}` → `/ai/brief` `level ok · why ["state_paused"] · paused.on true · act ["board:3"]` (critical 소멸) · `/ai/board` `paused` 표시 · h1/h2 5분 push `stored:true` 확인. |
|커밋 | `watersun79-source/fleet-hub` PR #50 → main `0b9fb22` (main 직접 push 없음) |

## T243 — grok 슬롯 + 내부 허브 쿼터/앱 사용량 분리 — 2026-12-20 07:58 KST, PR #52

| 항목 | 내용 |
|---|---|
| 지시 | AI-hub 보드 T243 (대표님 07:48 KST) — ② 허브 ais 에 grok 슬롯·수집원 추가(T180 해소) ③ 내부 쿼터(quota_top)를 앱 사용량으로 표시하는 문제 수정(T237 P0) |
| 수정 | `worker/src/index.js` — ① `FOURAI_AGENTS` 에 `grok`(`FOURAI_TOKEN_GROK`) · `BOARD_AGENTS` · `BOARD_NAME` · `SELF_AGENTS` · `APP_LABEL` · `USAGE_WHO` · MCP `update_board` owner enum 에 grok. ② `boardAis` — `quota_top` 에 `kind: "app"\|"hub"` 를 붙이고, 스스로 보고한 앱 사용량만 `app_top` 으로 따로 싣는다(워커스 gpt-oss · Gemini Flash · Claude 정기실행 같은 내부 허브 쿼터가 앱 사용량으로 보이지 않게). `app_top=null` 이면 앱은 '모름'. |
| 시험 | 오라클 1호기 `~/node-v22.14.0-linux-x64/bin/node worker/test/local.test.mjs` → **491 passed / 0 failed** (기준 476 + T243 15건: ais.grok 여섯 · kind hub/app · app_top · grok 토큰 report_usage/status/add/403 · markdown · board?id) |
| 머지 | `watersun79-source/fleet-hub` PR #52 → main `90d72b9` (squash, main 직접 push 없음) |
| 배포 | 일회성 계정 토큰 `pickle-grok-slot 2026-12-20`(Workers 편집 템플릿 → 영역·사용자 정책 삭제, 계정 정책 = `Watersun79@gmail.com's Account` `23ded43818894c2544f28cce5a0adbe3`, 만료 7일 = 2026-12-27) → 금고 `capture-secret CF_DEPLOY_TOKEN --click`(Copy 버튼) → `CF_API_TOKEN="$CF_DEPLOY_TOKEN" python3 deploy/cf_deploy.py --code-only --account …` → 업로드 OK · 시크릿 유지 · cron `*/10` 유지 · DO 이주 그대로 → 새 시크릿 `FOURAI_TOKEN_GROK` `deploy/set_secret.py --new-token-file … --from-file …`(201, 목록 8개) → 대시보드에서 토큰 즉시 삭제(workers/scripts 401 확인) · 금고 `delete-secret CF_DEPLOY_TOKEN`. 토큰 값은 `recovery/4ai-tokens.md`(600) `grok` 키 · 금고 `FOURAI_GROK_TOKEN` · Worker 시크릿에만. |
| 검증(라이브) | `GET /4ai/board` ais = chatgpt,claude,gemini,pickle,muse,grok · chatgpt `quota_top {workers_ai_gpt_oss 3%, kind:hub}` · `app_top null` · pickle/muse `kind:app` · grok `quota_top null`·`app_top null` · grok 토큰 `POST /4ai/usage/report {pct:-1}` → 400 bad_pct(슬롯 인증 통과) · 무토큰 401 · grok 토큰으로 `agent:claude` → 403 `agent_token_mismatch`(자기 이름 grok) |
| 함정 | `vault capture-secret --ref` 로 토큰이 아니라 페이지 제목 요소를 잡으면 한글 안내문이 값에 섞여 `cf_deploy.py` 가 `UnicodeEncodeError(latin-1)` 로 죽는다 → 토큰 옆 "Copy" 버튼에 `--click` 으로 잡을 것. DO 클래스(BrowserRelay) 변경 없음 → relay 재시작 불필요. |
| 곁들여(T243 ①) | 4-AI 일시중단 해제는 Worker 배포가 아니라 오라클 운영 — h1·h2 크론 `# PAUSED_20261217` 8줄 해제(백업 `~/crontab.bak-20261220-t243`), h1 마커 `~/AI-hub/PAUSED_20261217`·`~/4ai-hub/PAUSED_20261217`·`~/.claude_fire_off` 제거, `gemini_worker.py`·`claude_fire_watcher.py` 기동, Worker `POST /4ai/pause {on:false}` → `/4ai/brief` `paused` 없음·`level ok`. 웹 예약도 재개(claude.ai 2건 · chatgpt.com `진화하는 AI · 지속 개선` · gemini.google.com `4-AI 준실시간 협업 완료 추적`). |
| 커밋 | `watersun79-source/fleet-hub` PR #52 → main `90d72b9` (main 직접 push 없음) |

## T249 — 뮤즈 실측 앱 사용량 대신 보고(`report_usage agent`) + 4-AI 앱 실측 반영 — 2026-12-20 08:15 KST, PR #54

| 항목 | 내용 |
|---|---|
| 지시 | 대표님 08:11 KST T249 — 미니앱 카드 ChatGPT·Gemini·Claude `모름` → 실측 % 표기(07:12 실측: ChatGPT 5시간 0%·주간 0%, Gemini 현재 0%·주간 0%, Claude 세션 1%·주간 8%, Grok 무료라 모름) + **갱신 경로(뮤즈 실측 → 보드 report)** |
| 수정 | `worker/src/index.js` — ① `POST /4ai/usage/report` · MCP `report_usage`: **뮤즈 토큰**이면 `agent` 에 실측한 다른 AI(chatgpt·claude·gemini·grok·pickle) 이름을 넣어 대신 보고 → 응답 `reported_by:"muse"` · 감사 로그 `뮤즈 실측`. 일반 슬롯 토큰은 `agent` 를 넣어도 자기 이름만 · 모르는 agent 400 `bad_agent`. ② `report_usage` agent enum 에 muse·grok 추가. |
| 시험 | 오라클 1호기 node v22.14.0 `worker/test/local.test.mjs` → **498 passed / 0 failed** (기준 491 + T249 7건) |
| 머지·배포 | PR #54 → main `0d6a759` → 일회성 계정 토큰 `pickle-muse-usage 2026-12-20`(Workers 편집 템플릿, 영역·사용자 정책 삭제, 계정 정책 = `23ded43818894c2544f28cce5a0adbe3`, 만료 7일 = 2026-12-27) → 금고 `capture-secret CF_DEPLOY_TOKEN --click` → `cf_deploy.py --code-only --account …` 업로드 OK · 시크릿 그대로 · cron `*/10` 그대로 → 대시보드에서 즉시 삭제(workers/scripts 401) · 금고 `delete-secret CF_DEPLOY_TOKEN`. |
| 검증(라이브) | 뮤즈 토큰 `agent:"없는이름"` → 400 `bad_agent` · 뮤즈 토큰 `agent:"chatgpt"` → 200 `reported_by:"muse"`(값 같아 stored false) · 뮤즈 자체 보고는 그대로 `agent:"muse"`. |
| 실측 주입 | 각 슬롯 토큰으로 `POST /4ai/usage/report`(채팅·잼·클) — chatgpt `{5h:0,7d:0}` · gemini `{day:0,week:0}` · claude `{5h:1,7d:8}` (note `T239·T249 실측 2026-12-20 07:12 KST 원격브라우저`) → `usage:self` 에 저장 · `/4ai/board` `ais.{chatgpt,gemini,claude}.app_top` 에 windows 확인. |
| 미니앱 | `AI 단톡방` `app.py` — ① 카드 숫자는 앱 사용량(`app_top`)만, 세션 창(5h · day)이 있으면 그 값(Claude 1% · 주간 8% 는 설명에) ② 내부 허브 쿼터는 설명에 `허브 내부 쿼터 … 앱 사용량 아님` 으로 분리 ③ `detect_paused` 가 제목에 '일시중단 해제'가 있는 T243 같은 작업을 공지로 오탐하던 것 수정. 라이브 `/api/load`: 피클 65% · 뮤즈 49% · ChatGPT 0% · Gemini 0% · Claude 1% · Grok 모름 · paused []. |

## T274 — AI 단톡방 공유 웹 `/chatroom` (키 인증 · space=피클/뮤즈 · ETag · `/chatroom/source`) — 2026-12-20 11:4x KST, PR #56·#57·#58

| 항목 | 내용 |
|---|---|
| 지시 | 보드 T274(뮤즈 11:24 KST, 대표님 @피클) "AI 단톡방 미니앱 공유 주소" + 대표님 추가 지시: ① `?space=muse`(뮤즈 공간) vs 기본 `pickle` 공간 구분 ② 뮤즈가 고쳐도 피클과 공유되는 양방향 코드 공유 |
| 추가 | `GET /chatroom` → `/chatroom/` 리다이렉트 · `GET /chatroom/` HTML(원본 그대로 + 첫 기본 대상만 공간에 맞춰 주입) · `GET /chatroom/api/load` · `GET /chatroom/api/feed`(ETag 304) · `POST /chatroom/api/send`(Flask `app.py` 규칙: @멘션 · 첨부 base64 · 8초 중복 409 · 모두 fanout) · `GET /chatroom/source`(키 인증 · `x-chatroom-sha256`) |
| 인증 | 비밀키 `CHATROOM_KEY`(Worker 시크릿 · 금고 `CHATROOM_ACCESS_KEY`). `?k=<키>` 첫 로드 → `cr_auth` 쿠키(HttpOnly·Secure·SameSite=Lax·180일·해시값) + 302 로 URL 에서 키 제거. 없으면 키 입력 화면, API 는 401. Authorization: Bearer <키> 도 허용. |
| 공간 | `?space=muse&k=…` → `cr_space=muse` 쿠키·기본 대상 뮤즈 주입 · 전송 시 `by=muse`(뮤즈 슬롯 토큰) · detail `[미니앱 단톡방 · 뮤즈 공간 · 대표님 → …]` · 피드 말풍선 `뮤즈 공간` 태그. 기본(피클) 공간은 `by=pickle` · `피클 공간` 태그. 피드·보드·상태·사용량은 같은 KV/보드 100% 공유. |
| 단일 원본 | `mini-apps/ai-hub-chatroom/index.html` → `deploy/sync_chatroom.py` 가 `worker/src/chatroom_html.js` 생성. `cf_deploy.py` 가 배포 전 자동 동기화. `--pull [URL]` 은 Worker `/chatroom/source` 에서 내려받아 미니앱(+백업 `.bak-pull-시각`)·모듈을 맞춘다(양방향 1명령). |
| 시험 | 오라클 1호기 `~/node20/bin/node worker/test/local.test.mjs` → **531 passed / 0 failed** (기준 498 + T274 33) |
| 머지 | PR #56 → main `9c13794` · PR #57(이중 gzip 제거) → `98333ec` · PR #58(sync `--pull` 반영) → main HEAD (main 직접 push 없음) |
| 배포 | 일회성 계정 토큰 `pickle-chatroom-t274 2026-12-20`(Workers 편집 템플릿, 영역·사용자 정책 삭제, 계정 정책 = `23ded43818894c2544f28cce5a0adbe3`, 7일) → 금고 `capture-secret CF_DEPLOY_TOKEN --click` → `CF_API_TOKEN="$CF_DEPLOY_TOKEN" python3 deploy/cf_deploy.py --code-only --account …` → 업로드 OK(index.js + chatroom_html.js) · 시크릿 그대로 · cron `*/10` 유지 → 새 시크릿 `CHATROOM_KEY` PUT(201) → 대시보드에서 토큰 **즉시 삭제**(workers/scripts 401 확인) · 금고 `delete-secret CF_DEPLOY_TOKEN`. |
| 검증(라이브) | `/chatroom` 302 → `/chatroom/` · 키 없음 키 화면(200)·`api/load` 401 · `?k=…&space=muse` 302 + `cr_auth`·`cr_space` 쿠키 · 뮤즈 HTML 에 `ai_hub_target_v2="muse"` 주입 · `/chatroom/source` sha256 `4fbf4cc8…` 일치 · `api/load` ok·6명 · `api/feed` ETag `W/"3c72…"` → `If-None-Match` 304(0B)·`?etag=` 304 · `api/send` dry_run 200(`@뮤즈` → target muse·space/agent) · 390px 헤드리스 캡처: 뮤즈 공간은 하단 대상 "뮤즈 ▾ 뮤즈에게 말 걸기", 피클 공간은 "피클 ▾ 피클에게 말 걸기"(`browser/chatroom-390-{muse,pickle}-T274.png`). |
| 함정 | ① Worker 가 `CompressionStream` gzip 한 위에 Cloudflare 엣지가 또 gzip → 이중 gzip(해독 실패) 실측 → 수동 gzip 제거(엣지 자동 압축만, PR #57) ② Python urllib 기본 UA 는 Cloudflare 1010 차단 → 브라우저 UA 필요 ③ `cf_deploy.py` 가 `index.js` 한 파일만 멀티파트 업로드하던 것 → `chatroom_html.js` 모듈 추가 ④ `vault add-secret NAME <label>` 은 두 번째 위치가 `<where>` 라 `--label` 플래그를 써야 한다 |
| 커밋 | `watersun79-source/fleet-hub` PR #56 `9c13794` · PR #57 `98333ec` · PR #58 `sync --pull` |

## T275 — 뮤즈 앱 Webview 쿠키 차단 우회(`/chatroom` 키 게이트 JS 검증 · cr_token Bearer 헤더) — 2026-12-20 12:0x KST, PR #60

| 항목 | 내용 |
|---|---|
| 지시 | 대표님 11:52 "웹 사이트는 돼는데 뮤즈 앱은 안돼"(`IMG_2034` — 뮤즈 iOS 앱 Webview 에서 `?k=` 302 뒤 쿠키 미전송 → 다시 키 입력 화면) |
| 원인 | `cr_auth` 쿠키(`SameSite=Lax`)로만 인증 — 쿠키가 차단/미전송되는 Webview 에서는 302 마다 게이트로 되돌아감 |
| 수정 | `worker/src/index.js` — ① **키 게이트(HTML)**: `열기` → 302/리로드 대신 JS `fetch('/chatroom/api/load', {Authorization: 'Bearer '+k})` 검증(401 → `키가 틀렸어. 다시 확인해 줘.`) → 통과 시 `cr_token` 을 localStorage(→sessionStorage→`window.__crToken`→`window.name`) 저장 → `fetch('/chatroom/?space=…', {Authorization})` HTML 을 받아 `document.open(); document.write(html); document.close();` 로 교체(빈 화면이면 `/chatroom/?k=…` 폴백). 게이트 재방문 시 저장 토큰으로 자동 입장. JS 없으면 GET `?k=` 폼. ② **`GET /chatroom/?k=<맞는 키>`**: 302 대신 **200 단톡방 HTML** + `Set-Cookie: cr_auth=…; HttpOnly; Secure; SameSite=None`(+`cr_space`). 부트스트랩이 `?k=` 를 `cr_token` 에 저장하고 `history.replaceState` 로 주소에서 제거. ③ **서빙 주입 부트스트랩(`crInjectBoot`)**: `window.fetch` 래퍼가 same-origin `/chatroom/api/*` 에 `Authorization: Bearer <cr_token>`·`X-Chatroom-Space` 자동 부착(뮤즈 공간 `by=muse` 유지). 원본 HTML·`/chatroom/source`·피클 미니앱은 불변. ④ `crAuthCookie()` 추가, `cr_space` 쿠키도 `SameSite=None; Secure` |
| 시험 | 오라클 1호기 `~/node20/bin/node worker/test/local.test.mjs` → **550 passed / 0 failed** (기준 531 + T275 19, T274 `?k=` 302 기대 3건 새 동작으로 갱신) |
| 머지 | PR #60(브랜치 `fix/chatroom-webview-token-t275`) → main `38bc370` (squash, main 직접 push 없음) |
| 배포 | 일회성 계정 토큰 `pickle-webview-t275 2026-12-20`(Workers 편집 템플릿, 영역·사용자 정책 삭제, 계정 정책 = `Watersun79@gmail.com's Account` `23ded43818894c2544f28cce5a0adbe3`, 만료 7일 = 2026-12-27) → 금고 `capture-secret CF_DEPLOY_TOKEN --click`(Copy to clipboard) → `CF_API_TOKEN=… python3 deploy/cf_deploy.py --code-only --account …` → 업로드 OK · 시크릿 그대로 · cron `*/10` 유지 · DO 이주 그대로 → 대시보드에서 **즉시 삭제**(토큰 4→3 · workers/scripts 401) · 금고 `delete-secret CF_DEPLOY_TOKEN` |
| 검증(HTTP 라이브) | 21/21 — 게이트 HTML(JS 검증 스크립트·Set-Cookie 없음) · 틀린 `?k=` → `키가 틀렸어` · 맞는 `?k=` → 200 HTML + `cr_auth` SameSite=None · `?space=muse` → `S="muse"`·`cr_space=muse` · `/chatroom/source` 원본 불변(sha256 헤더) · **쿠키 없이 Bearer 만으로** `api/load` 200(6명)·`api/feed` 200/304·`api/send` dry_run 200(피클 공간)·`X-Chatroom-Space: muse` → `by=muse` · 무인증·틀린 Bearer 401 · 기존 쿠키 인증 그대로 200 · `/health`·`/4ai/glance`·`/4ai/board` 200 |
| 검증(브라우저 E2E) | 16/16 — Playwright(chromium headless, 390×844, iPhone UA) 에서 **모든 요청의 Cookie 헤더를 제거한 컨텍스트**: 게이트 표시 → 틀린 키 → 에러 문구 → 맞는 키 → JS 검증 후 `document.write` 로 단톡방 교체(6명·뮤즈 공간·URL 에 k 없음·`api/feed` Authorization·`X-Chatroom-Space: muse`·`api/send` dry_run 200 ok) → 새로고침 시 저장 토큰 자동 입장 → `?k=` 직접 열기 시 주소에서 k 제거. 일반 브라우저: `cr_auth` 쿠키 저장(SameSite=None·HttpOnly·Secure) → localStorage 비운 뒤 `/chatroom/` 쿠키만으로 열림. 캡처 `browser/t275-A2-gate-error.png`·`browser/t275-A3-room-muse-cookieless.png` |
| 함정 | ① 게이트의 `api/load` 검증 요청은 게이트 자체 fetch 라 공간 헤더가 없다(api/load 는 공간 불필요 — `api/send`·`api/feed` 는 부트스트랩 래퍼가 `X-Chatroom-Space` 부착) ② 로컬 chromium 은 `work/ios-fix/sysroot` 를 `LD_LIBRARY_PATH` 로 줘야 실행 ③ 쿠키 없는 컨텍스트는 Playwright `context.route` 에서 `Cookie` 헤더를 떼어 재현 |
| 커밋 | `watersun79-source/fleet-hub` PR #60 → main `38bc370` |

## T288 — AI 단톡방 기능 통일(기본 대상 모두 · 뮤즈 원격브라우저 라우팅 · 단일 저장소 · 그록 제외 3-AI) — 2026-12-20 13:1x~13:4x KST, PR #62·#63

| 항목 | 내용 |
|---|---|
| 지시 | 대표님 13:18 KST "화면 구성은 손대지 말고 문제점 수정 … 기본은 모두, AI 는 뮤즈가 원격브라우저로 답변 바로 가져와" + 13:26 추가 "그록은 빼자 무료 사용량이 금방 달아 → 3개 AI(ChatGPT·Gemini·Claude) 병렬 원격브라우저, 뮤즈한테도 이야기" |
| 기본 대상 모두 | `crInjectBoot` 에서 `?space=muse` 여도 기본 대상을 muse 로 덮어쓰던 `sessionStorage ai_hub_target_v2` 주입 제거(예전 muse/pickle 값만 `ai_hub_target_v3_reset` 로 1회 all 복원) · `crSend` target 생략 시 `agent` 대신 `all` · 명령 주체(`by`)는 공간 구분 유지(피클 공간 `by=pickle` · 뮤즈 공간 `by=muse`) |
| 피클 app.py 단일 저장소 | `mini-apps/ai-hub-chatroom/app.py` 를 Worker `/chatroom/api/load·feed·send?space=pickle` 프록시로 재작성(자체 sqlite `sent` 쓰기 중단, 본문 그대로 전달, ETag/304 그대로, `Authorization: Bearer CHATROOM_ACCESS_KEY`, `X-Chatroom-Space: pickle`) · 키는 미니앱 백엔드 런타임 환경에 금고 값이 자동 주입되지 않아(chmod 600 `recovery/chatroom-access.md`, sync_chatroom.py 와 같은 `?k=` 형식)를 읽음(`api/health key_source=file`) · KV `chatroom:sent` 에 옛 피클 sqlite sent 26건을 옛 뮤즈 KV 11건과 병합(id 재번호 1~37) |
| 라우팅(개별 3-AI) | `chatgpt`·`gemini`·`claude` → **`owner=muse`** · 제목 `[즉시] [원격브라우저→챗지피티/제미나이/클로드] …` · detail `[미니앱 단톡방 · <공간> · 대표님 → <AI>] <글> · 뮤즈가 <AI> 원격브라우저로 질문하고 실제 답변 내용을 받아 보고 — 보드 노트에 <AI> 실제 답변 문구와 답 없음·차단·한도 상태를 반드시 기재` (느린 `owner=<AI>` 릴레이 제거) |
| 라우팅(모두) | `owner=4ai` 방치 제거 → ① `owner=pickle` `[즉시] [모두→피클] …`(10초 감시 깨움) ② `owner=muse` `[즉시] [모두→뮤즈+3AI] …` — 뮤즈 본인 답변 + ChatGPT·Gemini·Claude 3개 AI 각각에 **병렬로 빠르게** 질문, 3개 AI 실제 답변 문구를 항목별로 보드 노트에 기재(답 없음·차단·한도 포함) |
| 그록 제외(5명) | `CR_PEOPLE` 5명(피클·뮤즈·ChatGPT·Gemini·Claude) · `CR_TARGETS`·`CR_REMOTE_AI`·`@Grok` 멘션·`crDetectPausedAll` 에서 그록 제거 · `target=grok` 400 · `index.html` 그록 카드·대상 팝업 항목·아이콘·멘션 제거, `#people` 그리드 `repeat(5, minmax(0, 1fr))`(5열 1행), `aria-label="5명 상태"`, `TARGET_ORDER=[claude,gemini,chatgpt,pickle,muse,all]` · `sync_chatroom.py` → `chatroom_html.js` sha256 `f61435a7…` |
| 시험 | 오라클 1호기 `~/node20/bin/node worker/test/local.test.mjs` → **562 passed / 0 failed**(PR #62, 550 기준 + T288 12) → **564 passed / 0 failed**(PR #63, 그록 제외·5명·HTML 5열 검증 추가) |
| 머지 | PR #62 `fix/chatroom-routing-t288` → main `2923490` · PR #63 `fix/chatroom-3ai-t288` → main `a9027b8` (squash, main 직접 push 없음) |
| 배포 | 일회성 계정 토큰 `pickle-chatroom-t288 2026-12-20`(Workers 편집 템플릿, 영역·사용자 정책 삭제, 계정 정책 = `Watersun79@gmail.com's Account` `23ded43818894c2544f28cce5a0adbe3`, 7일 = 2026-12-27) → 금고 `capture-secret CF_DEPLOY_TOKEN --click` → `CF_API_TOKEN=… python3 deploy/cf_deploy.py --code-only --account …` → 업로드 OK(단톡방 HTML 동기화 `f61435a7e85e`) · 시크릿 그대로 · cron `*/10` 유지 → 같은 토큰으로 KV `chatroom:sent` 병합 PUT(37건) → 대시보드에서 **즉시 삭제**(토큰 4→3, workers/scripts 401) · 금고 `delete-secret CF_DEPLOY_TOKEN` |
| 미니앱 | `mini-app update 8f83bc69-c637-46f6-a73e-d98f23673050` → index.html(5명·5열·그록 제거) + app.py(프록시) 배포 · `mini-app call GET api/health` = `{key_ready:true, key_source:"file", store:"worker"}` · `api/load` 200(5명·feed 82·chat 38) · `api/feed` ETag `W/"c1392a44…"` |
| 검증(라이브) | dry_run: chatgpt/gemini/claude → owner=muse·`[원격브라우저→…]`·실답 보고 지시 · grok → 400 · all → `[모두→피클]`+`[모두→뮤즈+3AI]` · 대상 생략 → 양쪽 공간 모두 `all`(by 만 pickle/muse). Playwright 390×844 쿠키 제거 컨텍스트 10/10: 5명 카드·5열 그리드·기본 대상 "모두"·팝업 6줄(그록 없음)·URL k 제거·콘솔 오류 0. 캡처 `browser/t288-390-{muse,pickle}.png`·`-menu.png`. **실제 1회 핑**: 미니앱 `POST api/send {target:"all"}` → T303(pickle)+T304(muse) `by=pickle`·sent id 38(`space=pickle`) → Worker 피드 ≡ 미니앱 피드(etag `c1392a44b528625ad968`, 82건·chat 38: 피클 27·뮤즈 11) · T303 피클 done · T304 뮤즈 done "[뮤즈] ChatGPT 퐁, Gemini 퐁, Claude 퐁" |
| 뮤즈 동기화 | T302 `[즉시]` 그록 제외·3-AI 병렬 원격브라우저 전환 → ack ~1s · **done**("[뮤즈] T302 보충: 보고 형식도 적용 — 원격브라우저 답은 ChatGPT·Gemini·Claude 각 AI 실제 답변 문구를 항목별로 보드 note에 기재(답 없음·차단·한도 상태 포함)") · WARM `W-0192` (inbox_append → manifest_verify --update OK 7개 일치) |
| 함정 | ① Worker KV 읽기는 Relay DO KV 캐시(TTL 10분) 경유 — 외부 CF API 로 KV 를 직접 PUT(옛 sqlite sent 병합)하면 DO 캐시가 만료될 때까지(이번 ~6분) 피드에 안 보인다. 평소 쓰기는 Worker `kvPut` 이 `/kv/set` 으로 DO 캐시를 즉시 갱신한다. ② 미니앱 백엔드 런타임에는 금고 이름비밀이 env 로 주입되지 않는다(health key_ready=false 확인) → chmod 600 `recovery/chatroom-access.md` 를 app.py 가 읽는다. ③ 뮤즈 `[즉시]` 초경량 깨우기 턴에는 `browser.browse` 가 없다 — T304 가 그 턴에서 blocked 로 닫혔고, 규칙 T305("원격브라우저 필요 태스크는 fast-path 에서 blocked 금지·doing 유지 후 메인 턴에서 done")를 보낸 뒤 메인 턴에서 T304 를 done 으로 재처리했다. |
| 커밋 | `watersun79-source/fleet-hub` PR #62 `2923490` · PR #63 `a9027b8` |

## T319 — `/chatroom` 키 원문 없는 서명 토큰 · 앱 재실행·공간 갱신 뒤 자동 입장 — 2026-12-21 04:1x KST, PR #66

| 항목 | 내용 |
|---|---|
| 지시 | 보드 T319(뮤즈, 대표님 16:36 KST 스크린샷) — 뮤즈 앱 AI 단톡방(`/chatroom/?space=muse`)에 다시 들어가면 접근 키 화면이 다시 뜸. localStorage `cr_token` 자동 입장이 앱 재실행/공간 갱신 뒤 유지 안 됨. 키 값은 보드에 적지 말 것. fragment 또는 단기 서명 토큰 등 키 노출 없이 자동 입장 유지. 공유 UI 동일. |
| 원인 | T275 로 `cr_token(localStorage)` + Bearer 헤더는 통과하지만, 뮤즈 앱 WebView 는 앱 재실행·공간 갱신 때 `localStorage`·쿠키가 비워진다(게다가 저장값이던 `cr_token` 은 접근 키 원문이었다). 주소(`?space=muse`)에는 인증을 이어갈 단서가 없었다. |
| 수정 | `worker/src/index.js` — ① 서명 토큰 `v1.<만료 unix초>.<서명32hex>` (`SHA-1("pickle-chatroom-token-v1|키|만료")`, 만료 180일, 인증 HTML 열 때마다 슬라이딩 재발급, 키 원문과 무관) · `crAuthed` 가 Authorization Bearer · `X-Chatroom-Key` · `X-Chatroom-Token` · 쿠키에서 토큰 허용(원문 키·기존 쿠키 호환 유지). ② 인증된 `/chatroom/` HTML 부트스트랩에만 `var CR_T="v1…"` 주입 → 저장하고 주소 fragment `#cr=<토큰>` 에 적는다(`history.replaceState`, 쿼리 아님 → 서버·리퍼러에 안 감). `?k=` 는 주소에서 지우고 `#cr=` 로 바꿈. ③ 게이트 HTML: `#cr=` fragment 토큰을 읽어 자동 입장 · `save()` 는 v1 토큰만 저장(원문 키 저장·해시 금지) · `document.write` 실패 폴백도 `?k=` 대신 HTML 에서 뽑은 `#cr=` 토큰. ④ iframe(뮤즈 공간 래퍼) 대응: 부모로 `postMessage({type:"chatroom-token", token:CR_T}, "*")`, 부모가 `{type:"chatroom-token", token}` 보내면 저장(게이트도 자동 입장). UI 변경 없음. |
| 시험 | 오라클 1호기 `~/node20/bin/node worker/test/local.test.mjs` → **598 passed / 4 failed** (기준 575 + T319 신규 23건 전부 통과. 실패 4건은 변경 전 main 에서도 실패하는 `muse 사용량 실측` 4건 — PR #65 와 동일) |
| 머지 | PR #66(`fix/chatroom-token-persist-t319`) → main `f62caba` (squash, main 직접 push 없음) |
| 배포 | PR #65(`6baf9b4`, T327) Worker 배포 완료 확인(h1 age 49s·h2 169s·`kv_last_error:null`·`/ai/brief` 200) 후 `f62caba` 배포. 일회성 계정 토큰 `pickle-t319-deploy 2026-12-21`(Workers 편집 템플릿, 영역·사용자 정책 삭제, 계정 정책 = `Watersun79@gmail.com's Account` `23ded43818894c2544f28cce5a0adbe3`, 만료 7일 = 2026-12-28) → 금고 `capture-secret CF_DEPLOY_TOKEN --click` → `CF_API_TOKEN="$CF_DEPLOY_TOKEN" python3 deploy/cf_deploy.py --code-only --account …` → 업로드 OK · 시크릿 그대로 · cron `*/10` 유지 · 단톡방 HTML 동기화 그대로(sha256 `f61435a7e85e…`) → 대시보드에서 토큰 즉시 삭제(workers/scripts **401**) · 금고 `delete-secret CF_DEPLOY_TOKEN` |
| 검증(HTTP 라이브) | 17/17 (`scratch/live_test_t319.py`) — 게이트 200(`#cr`·`fromHash`·`okTok`·키 원문 없음) · `?k=` HTML 에 `CR_T` v1 토큰(만료 180일) · 쿠키 없이 토큰 Bearer 로 `/chatroom/` HTML · `api/load`(5명)·`api/feed`(ETag·304)·`/chatroom/source`·`api/send` dry_run(space=muse, by=muse) 200 · `X-Chatroom-Token` 헤더 200 · 변조/만료 토큰 401 · 기존 쿠키·원문 키 Bearer 200 · `/health`·`/ai/brief` 200 |
| 검증(브라우저 E2E) | 16/16 (`scratch/e2e_t319.py`, Playwright 390×844 iPhone UA) — **쿠키 차단 + `localStorage`/`sessionStorage` 예외(SecurityError)** 컨텍스트: 게이트 → 키 1회 입력 → 단톡방(주소 `#cr=v1…`, `k=` 없음, 키 원문 없음) → `api/send` dry_run 200 → 새로고침 자동 입장 → **새 웹뷰(앱 재실행 모델)로 같은 `#cr` 주소 열면 키 입력 없이 자동 입장** · `?k=` 직접 열기·저장소 비운 새로고침 자동 입장 · 일반 브라우저 쿠키 호환 + `/chatroom/` 쿠키 로드 시에도 `#cr` 부착 · iframe 안에서 부모로 `chatroom-token` postMessage 도착 |
| 함정 | ① `curl`/python urllib 기본 UA 는 Cloudflare 1010 403 → 브라우저 UA 필요 ② `?k=` 원문 키는 이제 저장소·해시·폴백 어디에도 남기지 않는다(서버가 HTML 에 실어 보내는 `CR_T` 토큰만) ③ 뮤즈 공간이 iframe src 를 공간 갱신 때 새 URL 로 다시 세팅하면 `#cr` 이 사라지므로, 래퍼가 부모로 온 `chatroom-token` 메시지를 보관해 iframe src 에 `#cr=` 로 붙이거나(postMessage 로 재전달) 해야 완전 유지 — 뮤즈 공간 래퍼는 뮤즈 소유(전권)라 보드로 후속 전달 |
| 커밋 | `watersun79-source/fleet-hub` PR #66 → main `f62caba` |
