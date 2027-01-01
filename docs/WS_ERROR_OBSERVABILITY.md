# DO webSocketError(ws, error) 관측 (PR #101, 2027-01-01)

`FleetEventHub.webSocketError(ws, error)` 가 지금까지 버리던 `error` 인자와 소켓 슬롯을 기록해
`/ai/events?stats=1` 에서 관측할 수 있게 한다.
100% 추가형 · 하위 호환 — `clearWake(ws)` 와 `ws.close(1011, "error")` 동작·순서는 그대로다.

## 배경

- Cloudflare DO Hibernation WebSocket API(`webSocketError(ws, error)`)는 소켓 오류 시 `error` 를 넘기지만,
  기존 구현 `async webSocketError(ws) { this.clearWake(ws); try { ws.close(1011, "error"); } catch (_) {} }` 는
  인자를 통째로 버려 어떤 오류가 몇 번 났는지 로그·통계에 전혀 드러나지 않았다.
- 같은 워커의 다른 DO 클래스(`BrowserRelay`, index.js ~4985)는 통계 표면이 없어 손대지 않았다(영향 범위 최소화).
  `FleetEventHub` 만 `/stats` 로 관측치를 노출한다.

## 동작

`webSocketError(ws, error)`:

1. `recordWsError(ws, error)` — `clearWake(ws)` **전에** 첨부에서 슬롯을 안전하게 읽는다.
   - `wsErrorsTotal += 1` — 이번 isolate 에서 `webSocketError` 가 불린 누적 횟수.
   - 슬롯: `ws.deserializeAttachment().slot` (문자열) → `scrubText` → 공백 정리 → **24자 캡**(접속 때 슬롯 규칙과 동일).
     첨부 없음·`throw`·빈 슬롯 → `wsLastErrorSlot = null`.
   - 메시지: `error` 가 문자열이면 그 값, 객체면 `error.message`, 숫자/불리언은 문자열화, 그 밖(미정의·null·빈 메시지)은 `"unknown_error"`.
     `scrubText()` 로 전화번호·이메일 등을 `[PII:*]` 마스킹 → 공백 정리 → **120자 캡** → `wsLastError`.
2. `this.clearWake(ws)` — 기존 그대로(멱등).
3. `try { ws.close(1011, "error"); } catch (_) {}` — 기존 그대로. 뒤따르는 `webSocketClose` 도 안전하다.

관측 전용 — **추가 스토리지 쓰기 0 · 새 알람/타이머 0**. 세 값은 이번 isolate 메모리 값이라 hibernation·재시작 뒤 초기값으로 돌아간다.

## `/ai/events?stats=1` 응답 (추가 필드)

| 필드 | 내용 |
| --- | --- |
| `ws_errors_total` | 이번 isolate 에서 `webSocketError` 가 불린 누적 횟수 (기본 `0`) |
| `ws_last_error` | 마지막 오류 메시지(PII 마스킹 · 공백 정리 · 120자 캡 · 비면 `"unknown_error"`) 또는 `null` |
| `ws_last_error_slot` | 마지막 오류가 난 소켓 슬롯(24자 캡) 또는 `null` |

기존 필드(`ws_alarm_total`, `ws_alarm_retries`, `ws_alarm_last_retry_count`, `ws_alarm_last_error`,
`ws_close_total`, `ws_close_codes`, `ws_last_close`, `ws_close_dirty`, `ws_close_persisted`, `ws_close_flushes`,
`ws_attachment_errors`, `ws_last_pong_age_s`, `ws_clients`, `ws_unsynced` …)는 변하지 않는다.

## 시험 (`16-WSE`, `worker/test/local.test.mjs`)

1. 기본 `/stats` → `ws_errors_total 0` · `ws_last_error null` · `ws_last_error_slot null` · 기존 필드 유지.
2. `webSocketError(ws, Error)` → total 1 · 공백 정리된 메시지 · 슬롯 기록 · `clearWake` 실행(wakeBuf 소거·done 콜백) · `close(1011, "error")` · `storage.put` 0.
3. 같은 소켓에 다시 호출 → total 2 · 마지막 메시지 갱신 · close 2회 호출(clearWake 멱등).
4. PII 마스킹 → `[PII:phone]` · `[PII:email]` 치환, 원문 미포함.
5. 120자 캡 → 길이 120 · 앞부분 보존 · 꼬리 잘림.
6. `error` 미정의 → `"unknown_error"` · 슬롯 없음/첨부 `throw` → 슬롯 `null` · 문자열 error 처리 · `error` 인자 없는 기존 호출 형태 안전.
7. 워커 경유 `GET /ai/events?stats=1` → 새 3필드 + 기존 `ws_alarm_*` · `ws_close_*` · `ws_attachment_errors` · `ws_unsynced: 0` 유지.
