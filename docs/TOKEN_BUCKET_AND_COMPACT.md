# FleetEventHub — Per-Agent Token Bucket(타이머 0개) · DO 저장소 압축 TTL (2026-12-30)

둘 다 **옵트인/관대한 기본값 · 하위 호환 100%** 다. 정상 다중 에이전트 트래픽은 버킷에 걸리지 않고,
`GET /ai/events?stats=1` 의 기존 칸(PR #83–#90)은 이름·타입·뜻 하나도 바뀌지 않는다.

## 1. 타이머 0개 Per-Agent Token Bucket (`FleetEventHub.publish()`)

- **경과 시간 충전만 쓴다** — `setInterval`/`setTimeout` 없음. `${Δt × ratePerSec}` 로 요청이 올 때만 토큰을 채우므로
  DO hibernation 을 100% 보존한다.
- **keyed by `source`** — 이벤트의 `source`(문자열 앞 64자)가 버킷 키다. 없거나 비면 `"_default"`.
  한 source 가 버킷을 비워도 다른 source 는 그대로다(서로 독립).
- **관대한 기본값** — `EVENTS_RATE_PER_SEC = 10`(초당 보충) · `EVENTS_RATE_BURST = 60`(버킷 최대).
  `env.EVENTS_RATE_PER_SEC` · `env.EVENTS_RATE_BURST` 로 조정, `env.EVENTS_RATE_ENABLED = "0"` 이면 완전히 끈다.
- **거절은 그 source 만** — 버킷이 비면 이벤트를 저장·방송하지 않고 HTTP **`429`**
  `{ ok:false, error:"rate_limited", source, retry_after_ms }` + 헤더 **`Retry-After`**(초 · `ceil(retry_after_ms/1000)` · 최소 1).
- **관리자 replay 예외** — `publish(ev, {replay:true})`(DLQ 재전송, PR #90)는 버킷을 건너뛴다. 버킷이 비어도 복구가 막히지 않는다.
- 버킷 상태는 인스턴스 메모리의 `Map`(상한 256 source · 넘으면 가장 오래된 키부터)이고 hibernation 뒤에는 꽉 찬 버킷으로 다시 시작한다.
- 내보내는 순수 헬퍼: `tokenBucketTake(bucket, now, ratePerSec, burst, cost = 1)` → `{ ok, bucket:{tokens,last}, retry_after_ms }`.
  - 새 버킷(`null`/`undefined`)은 `burst` 꽉 찬 상태로 시작.
  - `Δt = Math.max(0, now - last)` — 시계가 뒤로 가도 토큰이 줄지 않는다(단조 경과 시간).
  - 충전량은 `burst` 를 넘지 않는다. 부족하면 충전분을 보존한 채 `retry_after_ms = max(1, ceil(((cost - tokens) * 1000) / ratePerSec))`.
  - 입력 객체를 바꾸지 않는다(순수).
- 새 통계 칸: `ws_rate_limited`(이번 인스턴스에서 429 로 거절한 publish 수 · 0 에서 시작).

## 2. DO 저장소 명시적 압축·보존 TTL — `POST /ai/events/compact`

인증은 `POST /ai/events/dlq/replay` 와 같은 `Authorization: Bearer <HUB_TOKEN 또는 슬롯 토큰>`. 없으면 401.
별칭 `/4ai/events/compact`.

```json
{}                                         // 기본 TTL: EVENTS_RECENT_TTL_MS = 24h
{"max_age_ms": 3600000}                    // recent·dlq 모두 이보다 오래된 항목 제거
{"max_items": 10}                          // recent 를 최신 10건으로 (최소 1건 · 비어 있지 않으면 0으로 만들지 않는다)
{"max_age_ms": 3600000, "dlq_max_age_ms": 600000}   // dlq 는 따로
```

- **`recent`**: 이벤트 시각(`ts` 초 → `at` ISO → `n` ms)이 `now - max_age_ms` 보다 오래된 것을 지운다.
  시각을 알 수 없는 이벤트는 지우지 않는다. `max_items` 를 주면 남은 것을 최신 `max_items` 건(최소 1)으로 줄인다.
- **`dlq`**: `dlqAt`(초)이 `now - dlq_max_age_ms`(생략 시 `max_age_ms`) 보다 오래된 항목을 지운다.
- **누적 카운터는 그대로** — `ws_dlq_count` · `ws_dropped_seq` · `ws_dlq_replayed` 는 지워지지 않는다.
- 지운 것이 있으면 `ev:state`(recent) · `ev:outbox`(dlq · 누적)를 저장하고, `recent` 가 바뀌면 dedup 고리를 남은 recent 에서 다시 채운다
  (`ensureLoaded` 와 같은 규칙 — 지워진 이벤트의 멱등성 키는 사라진다). 지운 것이 없으면 저장소에 쓰지 않는다.
- 응답: `{ ok:true, removed_recent, removed_dlq, kept_recent, kept_dlq, max_age_ms, dlq_max_age_ms, ws_compacted_total }`.
- 새 통계 칸: `ws_compacted_total`(압축으로 지운 항목 누적 수 · 0 에서 시작 · `ev:outbox` 에 저장).

| 상태 | `error` | 언제 |
| --- | --- | --- |
| 200 | — | 압축 결과 |
| 400 | `bad_json` / `bad_body` | 본문이 JSON 이 아님 / 객체가 아님 |
| 401 | `unauthorized` | 토큰 없음/틀림 |
| 405 | `use_POST` | POST 아님 |
| 413 | `too_large` | 본문 4 KiB 초과 |
| 503 | `events_not_deployed` / `events_unreachable` | DO 바인딩 없음 / 닿지 못함 |

## 3. 검증

```
node --check worker/src/index.js
node worker/test/local.test.mjs        # 1136 passed, 0 failed
python3 deploy/test_cf_deploy.py
```
