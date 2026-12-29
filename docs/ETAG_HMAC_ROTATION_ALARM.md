# `/ai/board` ETag 304 · HMAC 키 무중단 교체(previous) · Outbox 조건부 alarm() (2026-12-30)

세 가지 모두 **opt-in · 하위 호환 100%** 다. 헤더를 안 붙이거나 새 환경 변수를 비워 두면 기존 클라이언트(`muse-vm`, `oracle-muse-wake`, 피클, 클로드, ChatGPT, Gemini, 폰 미니앱)는 한 글자도 다르게 동작하지 않는다.

## 1. `GET /ai/board` ETag + `If-None-Match` → `304 Not Modified`

- 응답 본문에서 **매초 흔들리는 시각·나이 칸만** 빼고(최상위 `at` · `*ago_s` · `*age_s` · `render_age_s` · `state_age_s`), 키를 정렬한 결정적 JSON 을 SHA-256 → 앞 20hex **강한 ETag** `"<20hex>"`.
  - 판 내용·상태가 그대로면 몇 번을 불러도 같은 값. 본문의 `at`(ms) · `ago_s` 가 달라도 ETag 는 그대로다.
  - 일(`tasks` · `done` · `notes`), `stamp`, `level`, `why`, 서버 상태 등 안정 필드가 바뀌면 ETag 가 바뀐다.
- `GET /ai/board`(및 별칭 `/4ai/board` · `/board`) 200 응답 머리글:

| 헤더 | 값 |
| --- | --- |
| `ETag` | `"<20hex>"` (강한 ETag) |
| `Cache-Control` | `private, no-cache` |
| `Access-Control-Expose-Headers` | `traceparent, etag` (브라우저 JS 가 `res.headers.get("etag")` 로 읽을 수 있게) |

- 요청에 `If-None-Match` 가 있고 그 ETag 와 맞으면(또는 `*`, `W/"<20hex>"` 약한 형식, 쉼표 목록 중 하나) → **`304 Not Modified`** · 빈 본문 · 같은 `ETag` · 같은 `Cache-Control` · CORS(`access-control-allow-origin: *`) · `traceparent` 유지.
- 안 맞든 헤더가 없든 → 예전과 **같은 200 JSON 본문**(새 필드 없음).
- `?id=T##` 한 건 조회 · `?format=md` 마크다운 응답은 예전 그대로(ETag 없음).
- 순수 헬퍼: `boardEtagOf(board)` (export).

```bash
curl -sI https://pickle-fleet-hub.watersun79.workers.dev/ai/board | grep -i etag      # ETag: "…20hex…"
curl -s -o /dev/null -w '%{http_code}\n' -H 'If-None-Match: "<20hex>"' \
  https://pickle-fleet-hub.watersun79.workers.dev/ai/board                             # 304
```

## 2. 무중단 HMAC 키 교체 — `HMAC_SECRET_PREVIOUS` (+ 선택 `kid`)

기존 PR #84 봉투(`X-Fleet-Sig` · `X-Fleet-Ts` · `X-Fleet-Nonce`, `HMAC_REQUIRED` 기본 **off**)는 그대로다.

| 환경 변수 | 뜻 | 기본 |
| --- | --- | --- |
| `HMAC_SECRET` (없으면 `FLEET_HMAC_SECRET`) | **현재** 서명·검증 키 | 없음 → 헤더가 붙어 오면 401 `hmac_secret_missing` |
| `HMAC_SECRET_PREVIOUS` (없으면 `FLEET_HMAC_SECRET_PREVIOUS`) | **이전** 키 — 검증에만 허용 | 없음(빈 값) → 예전과 100% 동일 |

- **서명은 current 로만** 한다(`hmacSignEnvelope` 변경 없음 · 클라이언트 서명 방식 그대로).
- **검증은 current → previous 순서로 둘 다 시도**한다. 각 시도는 `crypto.subtle.verify`(상수시간 비교). 하나라도 맞으면 통과하고 결과에 `key: "current" | "previous"` · `kid`(비밀에서 파생한 8hex — 비밀 원문 아님)가 실린다.
- 시각 창(`HMAC_WINDOW_S`, 기본 ±10초) · nonce 재사용(`hmac_replay`) 검사는 previous 로 맞은 경우에도 똑같이 돈다.
- `previous` 가 비어 있거나 `current` 와 같으면 예전과 100% 같다(current 한 번만 시도).
- **선택 `kid`** — 기존 `X-Fleet-Sig` 형식(hex · `sha256=<hex>` · `v1=<hex>`)에 조각 `kid=<8hex>` 를 덧붙이거나 `X-Fleet-Kid` 헤더로 보낼 수 있다(예: `v1=<hex>;kid=ab12cd34`, `kid=ab12cd34;v1=<hex>`). `hmacKidOf(secret)` = `SHA-256("fleet-hmac-kid:" + secret)` 앞 4바이트 hex.
  - 아는 키의 kid 와 맞으면 그 키만 시도한다. 헤더 `X-Fleet-Kid` 가 있으면 서명 조각보다 우선.
  - 어느 키의 kid 도 아니면 401 **`hmac_bad_kid`**. kid 없이 서명만 오면 예전처럼 두 키를 모두 시도.
- 순수 헬퍼: `verifyHmacEnvelope({ secret, previousSecret, …, kid })`, `hmacKidOf(secret)`, `parseHmacSig(raw)` (export).

**교체 절차(무중단)**: ① 새 키를 `HMAC_SECRET` 에, 옛 키를 `HMAC_SECRET_PREVIOUS` 에 넣어 배포 → 옛·새 서명 클라이언트 모두 통과 → ② 클라이언트를 새 키로 옮김 → ③ `HMAC_SECRET_PREVIOUS` 를 비워 배포.

## 3. `FleetEventHub` 조건부 Outbox `alarm()` (deadman 선알람)

Durable Object `alarm()` 핸들러를 **Outbox 가 밀렸을 때만** 쓴다. 평상시(`outbox.length === 0`)에는 알람을 절대 걸지 않는다 → hibernation 영향 0.

| 시점 | 동작 |
| --- | --- |
| `outboxAdd` (전달 실패 적재) | outbox 가 비어 있지 않을 때만 `armOutboxAlarm()` — `storage.setAlarm(now + delay)`. **이미 더 이른 알람이 있으면 `setAlarm` 쓰기를 생략**한다(`getAlarm() <= target`). 빈 outbox 면 무장 안 함 |
| 지연(첫 무장) | `EVENTS_OUTBOX_ALARM_MS` 기본 **15초** (env 로 조정, 10ms~300s) |
| `alarm()` 진입 — outbox 없음 | 아무것도 안 걸고 `clearOutboxAlarm()` (알람이 있으면 지운다) → `action: "cleared"` |
| `alarm()` 진입 — outbox 있음 | ① **deadman 선알람** `setAlarm(now + EVENTS_OUTBOX_DEADMAN_MS)` 기본 **30초** → ② `retryOutbox()` → ③ 아래 분기 |
| ③ 아직 남음 + 횟수 남음 | 항목별 `alarmTries` 를 하나 올려 `ev:outbox` 에 저장. `alarmTries < EVENTS_OUTBOX_MAX_ATTEMPTS`(기본 3)이면 다음 재시도 예약 — **15s → 30s → 60s** 백오프(`EVENTS_OUTBOX_ALARM_MAX_MS` 상한, 기본 60s) → `action: "rescheduled"` |
| ③ 횟수 소진 | `deleteAlarm()` → `action: "exhausted"` (남은 항목은 outbox 에 그대로 — 다음 `publish` · `wsConnect` 가 재시도) |
| ③ 다 비움 | `deleteAlarm()` → `action: "drained"` — DO 가 깨끗이 잔다 |
| ② `retryOutbox()` 가 예외 | deadman 선알람(+30초)을 그대로 남기고 `action: "deadman_error"` — isolate 가 죽어도 30초 뒤 다시 깬다 |

- 통계: `GET /ai/events?stats=1` 에 **`ws_outbox_alarm_armed` (boolean)** 추가 — 지금 알람이 걸려 있는지(`storage.getAlarm() !== null`). 기존 칸은 한 글자도 바뀌지 않는다. 알람 API 가 없는 저장소(옛 fake · 시험)에서는 `false`.
- 환경 변수: `EVENTS_OUTBOX_ALARM_MS`(15s) · `EVENTS_OUTBOX_ALARM_MAX_MS`(60s) · `EVENTS_OUTBOX_DEADMAN_MS`(30s) · 기존 `EVENTS_OUTBOX_MAX_ATTEMPTS`(3) 를 알람 재시도 횟수 상한으로 함께 쓴다.

## 시험

`worker/test/local.test.mjs` 20-A(ETag) · 20-B(HMAC previous/kid) · 20-C(alarm 조건부 무장 · deadman · 백오프 · 소진 · drain · 예외 · stats) — 1065 passed, 0 failed.
