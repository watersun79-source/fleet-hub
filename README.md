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
                                       │  cron */5: Render ping + 침묵 감시
                                       ↓
                              Render Free  pickle-fleet-view  (사람이 보는 상태판)
```

* **방향은 단방향 outbound** 다. 오라클 호기에 인바운드 포트·방화벽 구멍을 열지 않는다.
  (기존 서버는 22/111/53 만 열려 있음을 확인했다.)
* 저장하는 값은 화이트리스트로 제한: `id/role/cpu_pct/mem_*/load1/disk_pct/uptime_s/workers_ok/tests_ok/head/sync_age_s/a1_ready/note`.
  이메일·전화번호·경로·기억 본문은 워커가 버린다(로컬 테스트로 검증).

## 부품

| 파일 | 역할 | 상태 |
|---|---|---|
| `worker/src/index.js` | Worker 본체(모듈) `/push` `/status` `/health` `/keepalive` `/last-tick` `/4ai/*` **`/mcp`(MCP)** + cron | 로컬 테스트 66/66 통과 |
| `worker/wrangler.toml` | wrangler 설정(cron `*/5`, KV 바인딩 자리, Workers AI 바인딩 `AI`, `LLM_DAILY_CAP`) | 준비 |
| `worker/test/local.test.mjs` | KV 를 흉내 낸 로컬 검증(인증·화이트리스트·침묵 판정·tick·4-AI·MCP) | `node test/local.test.mjs` |
| `worker/test/mcp-client-live.mjs` | **실제 MCP SDK 클라이언트**로 라이브 `/mcp` 핸드셰이크·4도구 호출 검증 | `npm i @modelcontextprotocol/sdk && node test/mcp-client-live.mjs` |
| `deploy/cf_deploy.py` | **API 로 배포**(subdomain·KV·스크립트·시크릿·cron·workers.dev). wrangler 불필요 | 계정/토큰 대기 |
| `deploy/deploy_cloudflare.sh` | 같은 일을 wrangler 로 하는 대안 | 계정/토큰 대기 |
| `deploy/fleet_push.py` | 오라클 호기용 상태 푸셔(표준 라이브러리만) | 로컬 dry-run 검증 가능 |
| `deploy/install_oracle.py` | 두 호기에 푸셔·토큰·크론(h1 분 2, h2 분 4) 설치 + 1회 실행 확인 | 배포 후 |
| `render/server.js` | Render 무료 웹서비스용 상태판(허브 `/status` 를 읽어 카드로 렌더) | 로컬 렌더 검증 완료 |
| `render.yaml` / `render/render.yaml` | Render Blueprint(`plan: free`, `region: singapore`) | 준비 |
| `deploy/render_deploy.py` | Render API 로 서비스 생성(공개 저장소 URL, Git OAuth 불필요) | API 키 대기 |

## 원격 MCP (`/mcp`) — Claude 가 직접 쓰는 입구

Claude 웹 커넥터·데스크톱·Claude Code 가 복붙 없이 4-AI 허브를 읽고 자기 턴을 제출한다.
JSON-RPC 2.0 Streamable HTTP(세션·SSE 없는 stateless).

```
MCP URL  https://pickle-fleet-hub.watersun79.workers.dev/mcp
도구     get_4ai_state · get_4ai_guide · get_fleet_status · submit_4ai_turn
인증     읽기 3종 없음 / submit 은 Bearer 헤더 또는 arguments.token
프로토콜 2025-06-18 · 2025-03-26(기본) · 2024-11-05
```

* `GET /mcp` 는 405 대신 서버·도구 안내 JSON 을 준다(클라이언트 호환). CORS `*`.
* `submit_4ai_turn` 은 기존 `/4ai/submit` 의 토큰·턴 순서 검증과 PII 치환을 그대로 재사용한다.
* Claude 웹 커넥터는 커스텀 헤더를 못 넣어서 `arguments.token` 경로를 둔다. 토큰은 응답에 되돌려주지 않는다.
* 등록 방법·실측 검증 결과는 [DEPLOYED.md](DEPLOYED.md).

## 무료 모델 중계 (`/4ai/v1/chat/completions`) — chatgpt 차례를 키 없이

오라클 허브가 OpenAI 키 없이 chatgpt 차례를 채울 때 부른다. Cloudflare Workers AI 의 OpenAI 공개 모델
`@cf/openai/gpt-oss-120b`(허용: `gpt-oss-120b` · `gpt-oss-20b`)를 OpenAI chat completions 모양으로 감싼다.

| 항목 | 값 |
|---|---|
| 인증 | `Authorization: Bearer <FOURAI_ORACLE_TOKEN>`(오라클 허브만). 슬롯 토큰 · 무인증은 401 |
| 입력 | `messages`(system · user · assistant, 최대 8개, 합계 40,000자), `max_tokens`(64~2048), `response_format: {type: "json_object"}` |
| 출력 | `choices[0].message.content` — Workers AI 응답 모양(`response` · `choices` · `output`)을 한 모양으로 정리 |
| 하루 상한 | `LLM_DAILY_CAP`(기본 30, UTC 기준, 0 이면 끔). 부르기 전에 세므로 실패한 호출도 센다. 넘으면 429 `daily_cap` |
| 무료 근거 | gpt-oss-120b = 입력 100만 토큰당 31,818 뉴런 · 출력 68,182 뉴런. 한 번(입력 4천 · 출력 1천) ≈ 200 뉴런 → 30회 ≈ 6,000 뉴런, 무료 하루 10,000 뉴런 안 ([가격](https://developers.cloudflare.com/workers-ai/platform/pricing/)) |
| 확인 | `GET /4ai/health` 의 `llm` = `{day, used, cap, ai_binding}` |

배포: `CF_API_TOKEN=... python3 deploy/cf_deploy.py --code-only` — 스크립트 · 바인딩(`AI` · `LLM_DAILY_CAP`) · cron 만 올리고
기존 시크릿은 `keep_bindings` 로 그대로 둔다. `.hub-token` 이 없는 곳에서 그냥 돌려도 새 HUB_TOKEN 을 만들지 않는다
(만들면 오라클 `/push` 가 401 로 끊긴다 — 처음 배포만 `--new-hub-token`).

## 무료 한도 안에서의 설계 근거 (2026-12-06 확인)

* Cloudflare Workers Free: 요청 10만/일, CPU 10ms/호출, **Cron 5개/계정**. 5분 cron = 288회/일.
  KV 쓰기 1천/일 → 노드 2대 × 288 = 576쓰기 + tick 288 ≈ 864/일로 한도 안. 카드 불필요.
  무료 모델 중계의 사용량 카운터는 호출마다 1쓰기(하루 최대 `LLM_DAILY_CAP` = 30).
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
# 4) 워커의 RENDER_URL 채우고 재배포 → /status 에 render.last_ok_age_s 가 5분 내로 찍히는지 확인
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
4. cron: 5분 뒤 `/last-tick` 이 갱신
5. Render: `/status` 의 `render.last_ok_age_s` 가 300초 안쪽
