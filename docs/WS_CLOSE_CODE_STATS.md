# WebSocket Close-Code 관측 (PR #97, 2027-01-01) · 배치 영속화 (PR #98, 2027-01-01) · flush 60s 기본값 (PR #119, 2027-01-01)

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
| `ws_close_total` | 누적 close 수 (PR #98 부터 저장소 `ws_close_stats` 에 영속 — 재시작 뒤에도 유지) |
| `ws_close_codes` | `{ "1001": 3, "1006": 1, "other": 2, ... }` (최대 16키) |
| `ws_last_close` | 마지막 close `{ code, reason, wasClean, at, slot }` 또는 `null` |
| `ws_close_dirty` | PR #98: 아직 `ws_close_stats` 로 저장되지 않은 close 가 있는지 |
| `ws_close_persisted` | PR #98: 저장소 복원이 끝났고 dirty 가 없어 저장값과 일치하는지 (`loaded && !dirty`) |
| `ws_close_flushes` | PR #98: 이번 isolate 에서 `ws_close_stats` 를 쓴 횟수 |
| `ws_close_flush_ms` | PR #119: 현재 적용 중인 close 통계 배치 알람 주기(ms) — 기본 `60000` |

기존 필드(`ws_superseded_tombstoned`, `ws_slow_consumer_closed`, `ws_clients`, `ws_unsynced` …)는 변하지 않는다.

## 배치 영속화 (PR #98)

DO(Durable Object) 하이버네이션·재시작 뒤에도 close 집계가 유지되도록 스토리지 키 1개에 지연 저장한다.

- 키: `ws_close_stats` = `{ total, codes, last, at }` (`total` · `codes`(16키 cap + `"other"`) · `last` 그대로).
- `recordWsClose()` 는 매번 `storage.put` 하지 않는다 — `wsCloseDirty = true` 만 세우고, 알람이 없으면
  `EVENTS_WS_CLOSE_FLUSH_MS`(PR #119: 기본 60000ms = 60초, 10~300000 클램프) 뒤로 `setAlarm` 1회. 잇단 close 는 이 한 번의 알람에 묶여
  `alarm()` 에서 `storage.put` **1회**만 일어난다(새 타이머 0개).
- 이미 걸린 알람(기존 outbox 재시도 알람 등)이 있으면 `setAlarm` 을 다시 쓰지 않고 그 알람을 공유한다 — outbox 스케줄 불변.
  알람이 울리면 `alarm()` 이 ① close 통계 dirty flush → ② nonce 만료 청소 → ③ 기존 outbox 재시도 순서로 처리한다.
- 복원: `/stats` 와 `alarm()` 첫 진입에서 `storage.get("ws_close_stats")` 로 한 번만 읽는다(singleflight).
  복원 전에 들어온 close 는 같은 16키 cap 규칙으로 합산하고 `total = saved.total + 신규` 로 병합한다(덮어쓰기 없음 ·
  `last` 는 신규 close 가 있으면 신규, 없으면 저장값).
- 저장 실패 시 `wsCloseDirty` 를 되돌리고, 알람이 지워지는 경로면 dirty 인 동안 알람을 다시 무장해 다음에 재시도한다.
- `ws_close_total` 의 의미가 "이번 isolate" 에서 "저장된 누적 + 이번 isolate" 로 바뀐다(응답 필드 이름·모양은 그대로).

## 배치 주기 60초 (PR #119)

2027-01-01 19:03 KST 라이브 실측: `/ai/events?stats=1` 의 `ws_alarm_total`·`ws_close_flushes` 가
18:49 108 → 19:03 185 (**14분 만에 +77회, 분당 5.5회**). 짧은 간격 알람 깨움(`8000ms`)이 원인이었다.

- `FleetEventHub.wsCloseFlushMs()` 기본값 `8000ms` → **`60000ms`(60초)**, 상한 `60000ms` → **`300000ms`(5분)**.
  - `clampInt(EVENTS_WS_CLOSE_FLUSH_MS, 10, 300000, 60000)` — 환경변수를 지정하면 그 값(10~300000 클램프)을 그대로 쓰므로 하위 호환 100%.
- 바뀐 것은 기본 주기·상한 두 상수뿐: outbox 알람 공유, `flushWsCloseStats()`, `loadWsCloseStats()`, dirty/복원 병합 로직은 그대로.
- `/ai/events?stats=1` 에 `ws_close_flush_ms` 1키 추가(현재 적용 중인 배치 주기 — 배포 확인용 · 저장소 쓰기 0).
- Cloudflare Durable Objects 권장(Rules of Durable Objects): 초 단위 짧은 알람 깨움을 피하고 진단 통계는 60초 단위로 배치 영속화.
