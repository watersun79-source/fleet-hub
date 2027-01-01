# DO alarm(alarmInfo) 재시도 관측 (PR #100, 2027-01-01)

`FleetEventHub.alarm(alarmInfo)` 가 Cloudflare Durable Object 가 넘겨주는 `alarmInfo`(`{ retryCount, isRetry }`)를 읽어
알람 재시도·오류를 `/ai/events?stats=1` 에서 관측할 수 있게 한다.
100% 추가형 · 하위 호환 — 알람 처리 순서·반환 요약·`setAlarm`/`deleteAlarm` 스케줄·재시도 동작은 그대로다.

## 배경

- Cloudflare DO 문서(`durable-objects/api/base`): `alarm()` 이 **미포착 예외**로 실패하면 런타임이
  `2s` 부터 지수 백오프로 **최대 6회** 다시 호출하며 `alarm(alarmInfo)` 로 `{ retryCount, isRetry }` 를 넘긴다.
  (`retryCount` = 0 부터 증가, `isRetry` = 첫 호출이 아니면 `true`.)
- 이 값을 버리면 poison-pill 알람(반복 실패)과 정상 재시도가 로그·통계에 전혀 드러나지 않는다.

## 동작

`alarm(alarmInfo)` 진입 시(본문 실행 전):

- `wsAlarmTotal += 1` — 이번 isolate 에서 `alarm()` 이 불린 누적 횟수.
- `alarmInfo.isRetry === true` 이면 `wsAlarmRetries += 1`.
- `wsAlarmLastRetryCount = alarmInfo.retryCount` (유한한 0 초과 수면 `Math.floor`, 없거나 0 이하면 `0`).
- 본문은 `runAlarm()` 으로 그대로 실행한다(기존 순서: close 통계 dirty flush → nonce 만료 청소 → outbox 재시도/재예약/소진/삭제).
- **최상위 예외**는 `recordAlarmError(e)` 로 메시지를 기록한 뒤 **그대로 다시 던진다** — Cloudflare 백오프 재시도가 원래대로 일어난다.
- `retryOutbox()` 내부 예외(기존에 `deadman_error` 로 반환하던 경로)도 같은 `recordAlarmError(e)` 로 기록한다(반환·deadman 동작 불변).
- `recordAlarmError(e)`: `scrubText()` 로 전화번호·이메일 등을 `[PII:*]` 로 마스킹 → 공백 정리 → **120자 캡**.
  빈 메시지는 기록하지 않는다. 성공 호출은 직전 오류를 지우지 않는다(`last_error` 는 마지막으로 포착한 예외).

관측 전용 — **추가 스토리지 쓰기 0 · 새 알람/타이머 0**. 네 카운터는 이번 isolate 메모리 값이라 hibernation·재시작 뒤 0 으로 돌아간다.

## `/ai/events?stats=1` 응답 (추가 필드)

| 필드 | 내용 |
| --- | --- |
| `ws_alarm_total` | 이번 isolate 에서 `alarm()` 이 불린 누적 횟수 |
| `ws_alarm_retries` | `alarmInfo.isRetry === true` 로 재시도된 횟수 |
| `ws_alarm_last_retry_count` | 마지막 `alarm()` 의 `alarmInfo.retryCount` (없으면 `0`) |
| `ws_alarm_last_error` | 마지막으로 포착한 알람 예외 메시지(PII 마스킹 · 120자 캡) 또는 `null` |

기존 필드(`ws_close_total`, `ws_close_codes`, `ws_last_close`, `ws_close_dirty`, `ws_close_persisted`, `ws_close_flushes`,
`ws_attachment_errors`, `ws_last_pong_age_s`, `ws_superseded_tombstoned`, `ws_slow_consumer_closed`, `ws_clients`, `ws_unsynced` …)는 변하지 않는다.

## 시험 (`16-WAL`, `worker/test/local.test.mjs`)

1. 기본 `/stats` → 네 필드 초기값(0·0·0·`null`) · 기존 필드 유지.
2. 정상 `alarm()` → total 1 · retries 0 · last 0 · error `null` · `action: "cleared"` · `storage.put` 0.
3. `alarm({ isRetry: true, retryCount: 2 })` → total 2 · retries 1 · last 2 · 동작 그대로.
4. 이어서 `alarm({ isRetry: false, retryCount: 0 })` → total 3 · retries 1 · last 0.
5. `retryOutbox` 예외 → `ok:false · deadman_error` 유지 + `ws_alarm_last_error`.
6. 최상위 예외 → 그대로 throw(재시도 보존) + 120자 캡 · counter/retryCount 선기록.
7. 오류 메시지 PII 마스킹 → `[PII:phone]` · `[PII:email]`.
8. 워커 경유 `GET /ai/events?stats=1` → 네 필드 노출 · `ws_close_total` · `ws_unsynced: 0` · `ws_close_persisted` 계약 유지.
9. 남은 outbox 재예약 `alarm({ isRetry: true, retryCount: 2 })` → `rescheduled` · 카운터 누적 · 마지막 오류 보존.
