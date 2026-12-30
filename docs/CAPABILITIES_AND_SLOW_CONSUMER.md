# HELLO Capability Negotiation & 4409 SLOW_CONSUMER (PR #95, 2026-12-31)

`FleetEventHub` 의 wake WebSocket 에 **HELLO 능력 협상**(`capabilities`)과 **`bufferedAmount` 3단계 백프레셔**를 더한다.
둘 다 100% 추가형 · 하위 호환이다.

## 1. HELLO capability negotiation

`wakeHello(hello, latest)` 가 만드는 `?mode=wake` hello JSON 1줄에 서버가 아는 기능 목록을 항상 싣는다.

```json
{"type":"hello","mode":"wake","latest":123,"capabilities":["ack","sync","gap_first","tombstone","debounce","idempotency","backpressure_4409"]}
```

- `export const WS_CAPABILITIES = ["ack", "sync", "gap_first", "tombstone", "debounce", "idempotency", "backpressure_4409"]`
- 클라이언트가 hello 로 보낸 `capabilities` 는 서버 목록으로 덮어쓴다(협상 결과는 서버가 정한다).
- 클라이언트는 모르는 값을 무시하면 된다 — 필드가 추가돼도 기존 파서는 그대로 동작한다.
- 레거시(비-wake) SSE hello(`event: hello\ndata: …`)는 예전과 한 글자도 다르지 않다.
- `hello` 쿼리 파라미터가 없는 wake 연결은 예전처럼 첫 마디를 보내지 않는다.

## 2. 3단계 `bufferedAmount` 백프레셔 + 4409

`export const WS_BACKPRESSURE_CLOSE_WATER = 8 * 1024 * 1024` (env `WS_BACKPRESSURE_CLOSE_WATER`, `1..64 MiB` 클램프).

| `ws.bufferedAmount` | 동작 |
| --- | --- |
| 없음(undefined) | 예전과 100% 같다 — 즉시 `ws.send` |
| `<= highWater` (기본 4 MiB) | 예전과 같다 — 즉시 `ws.send` |
| `> highWater` 이고 `<= closeWater` | 예전(PR #90)과 같다 — outbox 로 미루고(`reason=backpressure`, `ws_backpressure_deferred` +1) 소켓은 열어 둔다 |
| `> closeWater` (기본 8 MiB) | outbox 로 미루고(`reason=slow_consumer`) · `tombstoneSocket(ws, "slow_consumer", 4409)` 로 첨부를 톰스톤 처리 후 **`close(4409, "slow_consumer")`** · `ws_slow_consumer_closed` +1 · `wsSend` 는 `false` 반환 |

- 4409 로 닫힌 클라이언트는 재연결 후 `sync(afterSeq)` / gap-first replay 로 밀린 것을 다시 받는다(이벤트는 outbox 에 남아 있다).
- `tombstoneSocket(ws, reason = "replaced", code = 1012)` — 기존 호출(`dedupe` 재연결 · `evictOldest`)은 그대로 `1012 "replaced"` 이다.
- `ws_superseded_tombstoned` 는 superseded(`1012`) 톰스톤만 센다. slow consumer 는 `ws_slow_consumer_closed` 로 따로 센다.
- `wsSend` 반환값: 정상 `"sent"` · 실패 `"failed"` · 보류 `"deferred"` · slow consumer 종료 `false`.
- wake 디바운스 flush(`flushWake`) 경로도 같은 `wsSend` 를 쓰므로 같은 가드가 걸린다.
- **PR #96 (2026-12-31)**: `retryOutbox()` 경로에도 같은 닫기 상한 가드가 걸린다 — outbox 재전송 때 `bufferedAmount > closeWater` 인 피어는 시도하지 않고 `tombstoneSocket(ws, "slow_consumer", 4409)` + `ws_slow_consumer_closed` +1, 항목은 `attempts` 를 늘리지 않고 outbox 에 남는다(`ws_backpressure_deferred` 는 늘지 않는다). `highWater < bufferedAmount <= closeWater` 는 예전처럼 보류만(`ws_backpressure_deferred` +1 · 소켓 유지). 다른 건강한 피어가 받으면 outbox 항목은 지워지고 `outboxRetried` +1. `ws_superseded_tombstoned`(`1012` 전용)는 그대로다.

## 관측 — `/ai/events?stats=1`

- 새 칸: `ws_slow_consumer_closed` (이번 isolate 에서 4409 로 닫은 느린 소비자 수)
- 기존 칸 그대로: `ws_backpressure_deferred`, `ws_superseded_tombstoned`, `ws_clients`, `ws_unsynced` …

## 바뀌지 않은 것

- PR #83~#94 동작 전부: gap-first replay, 톰스톤(`1012 replaced`), outbox/DLQ, 토큰 버킷, nonce, debounce, ack/sync.
- 비-wake SSE hello · `?dedupe=0|false` · 빈 slot 연결.

## 시험 (`node worker/test/local.test.mjs` → 1216 passed, 0 failed · PR #96 후)

신규 `16-WSR` 블록 4건 (PR #96 · `retryOutbox()` 4409 가드):
- 단일 WS `bufferedAmount` 9 MiB(> 8 MiB) → `retryOutbox()` 가 4409 `slow_consumer` 톰스톤 종료 · `ws_slow_consumer_closed` 1 · `ws_superseded_tombstoned` 0 · `ws_backpressure_deferred` 0 · outbox 항목 유지 · `attempts` 0 · `outbox_retried` 0.
- 두 피어(느린 피어 9 MiB · 건강한 피어) → 느린 피어만 4409 · 건강한 피어가 같은 이벤트를 받음 · outbox 비움 · `outbox_retried` 1.
- 경계 `bufferedAmount == closeWater`(8 MiB) → 보류만(`ws_backpressure_deferred` 1 · `ws_slow_consumer_closed` 0 · 소켓 생존 · outbox 유지).

`16-WSH` 블록 16건 (PR #95):
- `WS_BACKPRESSURE_CLOSE_WATER` 기본 8 MiB · `WS_CAPABILITIES` 목록 7개.
- wake hello 에 `capabilities` 전체 · 클라이언트가 보낸 값 무시 · `hello={}` 최소형에도 실림 · hello 없는 연결은 첫 마디 없음 · 레거시 SSE hello 불변.
- env `WS_BACKPRESSURE_CLOSE_WATER` 클램프(기본 8 MiB · 2048 · 0→1 · 거대값→64 MiB).
- `highWater < bufferedAmount <= closeWater` → 보류만(소켓 유지 · `ws_backpressure_deferred` 1 · `ws_slow_consumer_closed` 0 · outbox `backpressure`).
- 경계 `bufferedAmount == closeWater` → 닫지 않고 보류.
- `bufferedAmount > closeWater` → 4409 `slow_consumer` 톰스톤 close · outbox `slow_consumer` · `ws_slow_consumer_closed` 1 · `ws_superseded_tombstoned` 0 · `ws_clients` 0.
- 디바운스 flush 경로에서도 4409 close · outbox `slow_consumer`.
- `bufferedAmount` undefined → 즉시 전송 · 소켓 생존.
- `wsSend` 반환값 `"sent"` / `"deferred"` / `false`.
- `tombstoneSocket` 기본 코드 `1012` · `reason` 기본 `"replaced"` · superseded 카운터만 +1.
- 워커 경유 `GET /ai/events?stats=1` 에 `ws_slow_consumer_closed` 노출.
