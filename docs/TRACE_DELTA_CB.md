# W3C traceparent · 보드 경량 Delta Sync · lazy 서킷 브레이커 (2026-12-29)

세 가지 모두 **opt-in · 하위 호환 100% · 타이머 0개** 다. 헤더·`have`·새 경로를 쓰지 않는 기존 클라이언트(`muse-vm`, `oracle-muse-wake`, 피클, 클로드, ChatGPT, Gemini, 폰 미니앱)는 응답 본문·기존 필드·프레임 모양이 한 글자도 다르지 않다. 새로 붙는 것은 **모든 응답의 `traceparent` 머리글**(비파괴), publish 이벤트의 `trace_id`/`traceparent`, 새 경로 `/ai/board/sync`(또는 `action:"sync"`), `GET /ai/events?stats=1`의 `cb_open_count`/`cb_states` 뿐이다.

## 1. W3C `traceparent` 전 구간 추적

### 형식 (엄격)

```
00-<trace_id 32hex>-<span_id 16hex>-<flags 2hex>
```

- 소문자 hex 만. 버전은 `00` 만(다른 버전·`ff` 거부). `trace_id`·`span_id` all-zero 거부. 뒤에 꼬리가 붙은 값(`…-01-extra`) 거부. 앞뒤 공백만 다듬는다.
- 위조·형식 오류는 조용히 버리고 **새 trace 를 발급**한다(요청을 거절하지 않는다 — 추적 헤더는 인증 수단이 아니다).

### 순수 헬퍼 (`worker/src/index.js` export)

| 이름 | 반환 |
| --- | --- |
| `parseTraceparent(value)` | 유효하면 `{version, traceId, spanId, flags, traceparent}` · 아니면 `null` |
| `createTraceparent({traceId?, spanId?, flags?})` | 새 `00-<32hex>-<16hex>-<2hex>` (기본 flags `01` · all-zero 금지) |
| `deriveChildTraceparent(parent, {spanId?})` | 같은 `trace_id`·`flags` + **새 `span_id`**(부모와 다름). 부모가 없거나 잘못되면 새로 발급 |
| `traceIdOf(traceparent)` | `traceId` 또는 `null` |

### 요청 → 응답

- `worker.fetch` 맨 앞에서 응답용 `traceparent` 를 한 번 정한다.
  - 들어온 `traceparent` 가 유효하면 → `deriveChildTraceparent` (trace_id 유지, 새 span_id).
  - 없거나 위조면 → `createTraceparent()`.
- 모든 응답(성공·404·예외 500 포함)에 `traceparent: <응답용>` 머리글을 단다(101 WebSocket 업그레이드처럼 불변 머리글인 경우만 조용히 건너뜀).
- 공개 읽기(`PUBLIC_READ`) 응답에는 `access-control-expose-headers: traceparent` 를 함께 보내 브라우저 JS 도 읽을 수 있다.

### 이벤트·보드 변경 메타데이터 전파

- `publishEvent(env, ctx, ev, traceparent)` 가 이벤트 본문에 선택 필드를 싣는다(기존 필드 이름·타입 불변):
  - `trace_id` — 32hex
  - `traceparent` — 요청 trace 의 **자식 span** (`deriveChildTraceparent(응답용 traceparent)`)
- 실리는 곳: `board`(보드 쓰기) · `state`(허브 상태 게시) · `note`(메모) · `node`(호기 push) · `usage` · `gh` publish 전부.
- 보드 쓰기(`POST /ai/board`) 응답 본문에도 `trace_id`·`traceparent` 가 덧붙는다(성공 시 · 기존 필드 그대로).
- DO 내부 `/publish` 호출의 HTTP 헤더에도 같은 `traceparent` 를 단다.
- 전달 모양:
  - SSE/full WS 프레임(`renderSse`)은 이벤트 객체 전체를 싣므로 `trace_id`·`traceparent` 가 그대로 따라간다.
  - wake 1줄(`wakeLine`·`wakeBurstLine`)은 이벤트에 `trace_id` 가 **있을 때만** `trace_id`·`traceparent` 를 덧붙인다. 추적 필드가 없는 이벤트는 예전 모양 `{type,seq,kind,at[,count,first_seq]}` 그대로다.
- 피클 → `AI-hub` → 오라클 → 뮤즈: 뮤즈/Oracle 쪽 헤더 전달(`muse_wake_relay.py` 등)은 별도 작업 범위다. 이 PR 은 Worker 안(요청 → 이벤트 → 수신 클라이언트)까지 끊김 없이 잇는다.

## 2. 보드 경량 Delta Sync (`have` diff)

기존 `GET /ai/board` · `GET /ai/board?id=` · `?format=md` 는 **본문 100% 그대로**다(응답 머리글 `traceparent` 만 새로 붙음).

### 새 opt-in 경로

- `POST /ai/board/sync` 본문 `{have: [[id, rev], ...]}`
- 또는 기존 경로에서 `POST /ai/board` 본문 `{action:"sync", have: [...]}` (동작·응답 동일)
- 읽기 전용(공개 읽기와 같은 권한 · 토큰 없음) · 최대 본문 16KB · `have` 최대 500쌍 · `have` 쌍은 `[id, rev]` 외에 `{id, rev}` 도 받는다.
- CORS: `access-control-allow-origin: *` · `access-control-expose-headers: traceparent`.

### `rev` 계산

`taskRev(task)` = FNV-1a 32bit(8hex, 예 `a1b2c3d4`). 섞는 값:

```
id | up(updated_at 초) | state | owner | lease_epoch | by | kind | title | note | detail
```

같은 task 는 언제 계산해도 같은 rev 이고, 위 값 중 하나라도 바뀌면 달라진다. `ago_s` 같은 매초 흔들리는 값은 넣지 않는다.

### 응답

```json
{ "ok": true, "synced": true, "upserts": [ { "id": "T12", "rev": "1a2b3c4d", "up": 1798600000, "...": "slimTask 필드" } ],
  "deletes": ["T99"], "total_tasks": 34, "saved_bytes_hint": 9123 }
```

| 경우 | upserts | deletes |
| --- | --- | --- |
| `have` 생략 또는 `[]` | 서버의 모든 task (slimTask + `rev` + `up`) | `[]` |
| `have` 에 있고 rev 가 같은 task | 넣지 않음 | — |
| `have` 에 없거나 rev 가 다른 task | 넣음(신규·변경) | — |
| `have` 에만 있고 서버에 없는 id | — | 넣음 |
| 모든 rev 가 같음 | `[]` | `[]` (또는 서버에 없는 id 만) |

- `total_tasks` — 서버 `board.tasks` 전체 수(열린 일 + 보관 중인 닫힌 일).
- `saved_bytes_hint` — `have` 를 보냈을 때 `JSON.stringify(전체 tasks)` − `JSON.stringify(upserts)` (음수는 0). `have` 가 비었으면 0.
- `have` 가 배열이 아니면 400 `bad_have`. board 를 못 읽으면 503 `board_unavailable`.

## 3. lazy 서킷 브레이커 (`CLOSED → OPEN → HALF_OPEN`)

### 클래스 (`CircuitBreaker` export)

```js
new CircuitBreaker({ name, errorThreshold = 5, cooldownMs = 30000, maxProbes = 4 })
```

- **타이머(`setTimeout`/`alarm`) 0개** — 모든 전이는 호출 시점의 `now`(기본 `Date.now()`)로만 계산한다.
- `allow(now)` — 호출해도 되는지. CLOSED → true. OPEN → false(쿨다운 전). 쿨다운이 지났으면 lazy 로 HALF_OPEN 으로 전이하고 probe 를 하나 내준다.
- `onSuccess(now)` / `onFailure(now)` — 호출 결과 기록.
- `reset()` — CLOSED · failures 0 · budget 1 로 초기화.
- `evaluate(now)` / `snapshot(now)` — 전이 평가 · 읽기 전용 스냅샷 `{name, state, failures, probe_budget, probes_used, level, trips}`.

| 상태 | 전이 |
| --- | --- |
| CLOSED | 연속 실패 `errorThreshold`(기본 5) → OPEN. 성공 1회면 failures 0 |
| OPEN | `cooldownMs`(기본 30초) 전 `allow` false → 지나면 HALF_OPEN |
| HALF_OPEN | probe budget **1 → 2 → 4** 점진 복구. 현재 단계의 probe 를 모두 성공하면 다음 단계(2배, 최대 4), 4 단계를 다 채우면 CLOSED. 한 번이라도 실패하면 즉시 OPEN(다시 1 부터 · 쿨다운 재시작) |
| HALF_OPEN (응답 없는 probe) | 예약한 probe 가 결과 없이 소진된 채 `cooldownMs` 가 지나면 같은 단계에서 probe 를 다시 내준다 |

### 공용 레지스트리 (워커 아이솔레이트 메모리)

```js
export const circuitBreakers  // { relay, chatgpt, claude, gemini } — 모두 CircuitBreaker
export function breakerSnapshot(now)  // { cb_open_count, cb_states: { relay:"closed", chatgpt:"closed", claude:"closed", gemini:"closed" } }
export function resetCircuitBreakers()
```

실제로 쓰는 곳:

- `relay` — `relayCall` (BrowserRelay DO 호출) 이 감싼다. `allow` 가 false 면 relay 를 부르지 않고 `{ok:false, error:"circuit_open", target:"relay"}` 를 돌려준다. 실패로 세는 것은 전송 예외 · HTTP 5xx · JSON 파싱 실패만. 사업 오류(`no_task` · `stale_lease` … 정상 JSON 응답)는 성공으로 센다.
- `chatgpt` — `handleLlm`(Workers AI gpt-oss 중계). `allow` 가 false 면 503 `{error:"circuit_open", target:"chatgpt"}` 로 끝내고 AI 를 부르지 않는다(쿼터도 소모하지 않는다). `env.AI.run` 예외 · 빈 응답 → 실패, 정상 응답 → 성공.
- `claude` · `gemini` — 인스턴스만 등록(다음 라운드의 호출 지점 연결용). 지금은 외부 호출 지점이 없어 상태가 CLOSED 로 남는다.

### `GET /ai/events?stats=1` 새 칸 (기존 칸 이름·타입 변경 없음)

- `cb_open_count` — 지금 OPEN 인 target 수(쿨다운이 지나 lazy 평가로 HALF_OPEN 이 된 것은 세지 않는다).
- `cb_states` — `{ relay, chatgpt, claude, gemini } → "closed" | "open" | "half_open"`.

기존 `ws_clients` · `ws_wake` · `ws_unsynced` · `ws_labels` · `ws_debounce_*` · `ws_outbox_*` · `ws_dlq*` · `recent` · `last_id` 등은 그대로다.

## 4. DO 내부 호출(`stub.fetch()`) 점검 — 무엇을 바꿨고 무엇을 유지했나

### 조사한 지점 (2026-12-29 기준 `worker/src/index.js`)

| 지점 | 경로 | 성격 |
| --- | --- | --- |
| `relayCall` | `https://relay` + path | JSON 요청/응답 (DO `BrowserRelay`) |
| `publishEvent` | `https://events/publish` | JSON POST (DO `FleetEventHub`) |
| `eventsResponse` (`?stats=1`) · `readEventStats` | `https://events/stats` | JSON GET |
| `eventsResponse` (SSE) | `https://events/stream?…` | **스트림 Response 본문 passthrough** |
| `eventsWsResponse` | `https://events/ws?…` | **101 WebSocket 업그레이드 passthrough** |
| `/relay/connect` | `https://relay/connect?…` | **101 WebSocket 업그레이드 passthrough** |
| `boardEvent` · 각종 `relayCall` | `https://relay/*` | JSON 요청/응답 |

### 적용한 경량화

- `eventsDoFetch(stub, path, init)` 헬퍼 하나로 DO 내부 호출의 URL 조립을 모았다(`publish` · `stats` · `stream` · `readEventStats`). publish 호출에는 `traceparent` 머리글을 실어 호출 추적이 DO 안까지 보인다.
- 이벤트 publish 는 여전히 **실제 변경이 있을 때만** 일어난다(기존 절약 로직 그대로). stats 는 요청 시 1회만 DO 를 깬다.
- 새 기능(델타 sync 응답 · traceparent · 서킷 브레이커)은 **DO 호출을 늘리지 않는다** — 브레이커는 워커 모듈 메모리에서 동작하고, sync 는 기존 `readBoard` 를 그대로 쓴다.

### HTTP `stub.fetch()` 를 유지한 경계 (의도적)

1. **WebSocket 업그레이드(101)** — `/relay/connect` · `/events/ws` 는 `Upgrade` 요청과 `101 + webSocket` 응답(또는 Hibernation `acceptWebSocket`)을 그대로 넘겨야 한다. typed RPC 는 101 핸드셰이크를 표현할 수 없다.
2. **SSE 스트림 passthrough** — `/events/stream` 은 `TransformStream` 응답 본문을 그대로 흘려보낸다. RPC 반환값은 직렬화 복사라 스트림 핸드오프에 맞지 않는다.
3. **로컬 시험 하네스 · 바인딩 모양** — `worker/test/local.test.mjs` 와 `wrangler.toml` 은 `[[durable_objects.bindings]]` + `stub.fetch()` 모양이다. 테스트의 DO 흉내(`{ fetch: … }`)와 `BrowserRelay`/`FleetEventHub` 는 `fetch(request)` 만 구현한다. typed RPC(`stub.method()`)로 바꾸면 시험 하네스와 기존 배포 바인딩 계약을 함께 바꿔야 한다.
4. **무료 티어 · CPU** — DO 호출 수 자체를 줄이는 것이 이득이고, 경로별 호출은 이미 최소(변경 시 publish 1회)다. RPC 로 바꿔도 요청 과금 단위는 줄지 않는다.

### 다음 라운드 후보 (`[미검증]`)

- Cloudflare `compatibility_date` `2026-11-01` 이라 DO RPC(`stub.publish()` 같은 메서드 직접 호출)는 문법상 가능하나, publish/stats 같은 JSON 경로만 골라 옮기려면 테스트 하네스·이주 검증이 선행돼야 한다. WS/SSE 는 계속 fetch 로 남는다.
- DO `Lifecycle`/pending I/O 유지(2026-10-01 이후)는 장기 대기보다 Hibernation+Alarm 을 유지하는 현 설계를 바꾸지 않는다.

## 5. 검증 (로컬)

- `node --check worker/src/index.js` 통과
- `node worker/test/local.test.mjs` — **944 passed, 0 failed** (기존 879 + 신규 65)
  - 19-D TRACE: 파싱·위조 거부 11종 · 자식 span · 응답 헤더 echo · 이벤트/보드 메타데이터 전파 · wake 1줄 선택 필드 · trace 없는 이벤트 하위 호환
  - 19-E DELTA: 빈 `have`/생략/변경 없음 0건/부분 변경/삭제 id/`action:"sync"`/`bad_have` · 기존 `GET /ai/board`·`?id=` 무변경
  - 19-F CB: CLOSED→OPEN→HALF_OPEN `1→2→4` 점진 복구 · HALF_OPEN 실패 재개방 · 응답 없는 probe · `reset()` · 레지스트리 4 target · `/ai/events?stats=1` 노출 · relayCall 5xx 차단 · LLM 중계 차단
- `python3 deploy/test_cf_deploy.py` — 10 tests OK

## 6. `[미검증]` · 한계

- 서킷 브레이커 상태는 **워커 아이솔레이트 메모리**다. 여러 아이솔레이트/POP 에서는 각자 따로 세고, 아이솔레이트가 재활용되면 CLOSED 로 돌아간다(타이머 0 · 저장 쓰기 0 우선의 의도된 선택).
- 뮤즈·오라클 클라이언트가 `traceparent` 헤더를 실제로 붙여 보내고 `have` 델타 sync 를 쓰도록 바꾸는 일은 이 PR 범위 밖이다(서버 쪽 준비 완료 · 기존 방식 그대로 가능).
- 배포 뒤 라이브 실측(`/health` · `/ai/events?stats=1` · `POST /ai/board` sync · `traceparent` 응답 헤더) 결과는 PR 보고에 남긴다.
