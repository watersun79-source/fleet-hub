# WebSocket Close-Code 관측 (PR #97, 2027-01-01)

`FleetEventHub.webSocketClose(ws, code, reason, wasClean)` 가 피어의 close code 를 기록해
`/ai/events?stats=1` 에서 릴레이 v12 의 `1001 "sigterm_drain"` drain 과 비정상 단절 `1006` 을 수치로 구분한다.
100% 추가형 · 하위 호환 — 기존 close 동작(`clearWake` → `safeClosePeer`)과 기존 stats 필드는 그대로다.

## 기록하는 것

`webSocketClose(ws, code, reason, wasClean)` 호출 순서:

1. `this.clearWake(ws)` (기존 그대로)
2. `this.recordWsClose(ws, code, reason, wasClean)` (신규)
3. `safeClosePeer(ws, code, reason)` (기존 그대로)

`recordWsClose`:

- close code 키: 유효한 숫자 코드는 `String(Math.trunc(code))`, 숫자가 아니거나 없으면 `"unknown"`.
- `this.wsCloseCodes`: code 문자열 → 횟수. **키 16개 상한("other" 포함)** — 개별 코드 키 15개 + `"other"` 1개. "other" 몫을 남겨 두고, 넘치는 새 코드는 `"other"` 에 합산한다(메모리 무한 증가 방지).
- `this.wsCloseTotal += 1`
- `this.wsLastClose = { code, reason, wasClean, at, slot }`
  - `code`: `Math.trunc` 한 숫자 또는 `null`
  - `reason`: `String(reason || "").slice(0, 64)` (64자 절단)
  - `wasClean`: `Boolean(wasClean)`
  - `at`: `Date.now()` (ms)
  - `slot`: `ws.deserializeAttachment()` 의 `slot` (안전하게 읽음 · 없으면 `null`)
- 토큰·비밀값은 기록하지 않는다.

## `/ai/events?stats=1` 응답 (추가 필드)

| 필드 | 내용 |
| --- | --- |
| `ws_close_total` | 이번 isolate 에서 관측한 close 누적 수 |
| `ws_close_codes` | `{ "1001": 3, "1006": 1, "other": 2, ... }` (최대 16키) |
| `ws_last_close` | 마지막 close `{ code, reason, wasClean, at, slot }` 또는 `null` |

기존 필드(`ws_superseded_tombstoned`, `ws_slow_consumer_closed`, `ws_clients`, `ws_unsynced` …)는 변하지 않는다.
