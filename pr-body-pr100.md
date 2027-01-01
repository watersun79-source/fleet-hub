## 요약

`notes/realtime-architecture-research-2027-01-01.md` 9차 심층 조사(#4)에서 찾은 Cloudflare DO `alarm(alarmInfo)` 재시도 관측을 `FleetEventHub` 에 추가한다.
100% 추가형 · 하위 호환 — 알람 처리 순서·반환 요약·스케줄·재시도 동작은 그대로다.

| 항목 | 변경 | 하위 호환 |
| --- | --- | --- |
| `FleetEventHub.alarm(alarmInfo)` | `alarmInfo?.isRetry` · `alarmInfo?.retryCount` 를 읽어 이번 isolate 의 `wsAlarmTotal` · `wsAlarmRetries` · `wsAlarmLastRetryCount` 를 갱신. 기존 본문은 `runAlarm()` 으로 그대로 실행 | 동작 동일 · 관측만 추가 |
| 최상위 예외 처리 | `alarm()` 본문에서 빠져나온 예외는 `recordAlarmError(e)` 로 기록 후 **그대로 다시 throw** — CF DO 의 2s 시작 지수 백오프(최대 6회) 재시도 보존 | 재시도 동작 불변 |
| `recordAlarmError(e)` | `scrubText()`(전화번호·이메일 → `[PII:*]`) + 공백 정리 + **120자 캡**. `retryOutbox` 내부 예외(기존 `deadman_error` 경로)도 같은 기록 | 신규 헬퍼 |
| `/ai/events?stats=1` | `ws_alarm_total` · `ws_alarm_retries` · `ws_alarm_last_retry_count` · `ws_alarm_last_error` 추가 | 기존 필드 전부 그대로 |

## 왜

Cloudflare DO 문서(`durable-objects/api/base`): `alarm()` 이 미포착 예외로 실패하면 런타임이 `{ retryCount, isRetry }` 를 넘기며 2s 부터 지수 백오프로 최대 6회 재호출한다.
이 값을 버리면 반복 실패(poison-pill) 알람이 통계·로그에 드러나지 않는다. 추가 스토리지 쓰기 0 · 새 타이머 0 으로 관측만 더한다(이번 isolate 메모리 카운터 — hibernation 뒤 0).

## 검증

- `node --check worker/src/index.js` ✅
- `node worker/test/local.test.mjs` → **1254 passed, 0 failed** (신규 `16-WAL` 블록 9건)
  1. 기본 `/stats` → `ws_alarm_total 0 · ws_alarm_retries 0 · ws_alarm_last_retry_count 0 · ws_alarm_last_error null` · 기존 필드 유지.
  2. 정상 `alarm()` → total 1 · retries 0 · last_retry_count 0 · error null · `action: "cleared"` · `storage.put` 0.
  3. `alarm({ isRetry: true, retryCount: 2 })` → total 2 · retries 1 · last 2 · 기존 동작(`cleared`) 그대로.
  4. 이어서 정상 `alarm({ isRetry: false, retryCount: 0 })` → total 3 · retries 1 유지 · last 0.
  5. `retryOutbox` 예외 → 기존 `ok:false · deadman_error` 유지 + `ws_alarm_last_error` 기록.
  6. 최상위 예외 → 그대로 throw(재시도 보존) · counter/retryCount 선기록 · 오류 **120자 캡**(앞부분 보존, `-TAIL` 잘림).
  7. 오류 메시지 PII 마스킹 → 전화번호·이메일이 `[PII:phone]` · `[PII:email]` 로 치환.
  8. 워커 경유 `GET /ai/events?stats=1` → 네 필드 노출 · `ws_close_total` · `ws_unsynced: 0` · `ws_close_persisted` · `ws_attachment_errors` 계약 유지.
  9. 남은 outbox 재예약 `alarm({ isRetry: true, retryCount: 2 })` → `rescheduled` · 카운터 누적 · 마지막 오류 보존.
- `python3 deploy/test_cf_deploy.py` → Ran 10 tests, OK
- 문서: `docs/WS_ALARM_OBSERVABILITY.md`
