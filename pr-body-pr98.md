## 요약

PR #97 이 추가한 `FleetEventHub` 의 인메모리 close 통계(`ws_close_total` · `ws_close_codes` · `ws_last_close`)를 Durable Object `storage` 키 `ws_close_stats` 에 **배치(지연) 영속화**한다. 추가형 · 하위 호환 — 기존 stats 필드와 close 동작(`clearWake` → `recordWsClose` → `safeClosePeer`)은 그대로다.

| 항목 | 변경 | 하위 호환 |
| --- | --- | --- |
| `FleetEventHub` 생성자 | `wsCloseDirty` · `wsCloseLoaded` · `wsCloseLoadPromise` · `wsCloseFlushCount` · `wsCloseAlarmPending` | 신규 필드 |
| `recordWsClose()` | close 마다 `storage.put` 금지 — `wsCloseDirty = true` 후 알람이 없으면 `setAlarm(now + EVENTS_WS_CLOSE_FLUSH_MS)`(기본 8000ms · 10~60000 클램프) 1회. 잇단 close 는 한 알람에 묶임 | close 동작 동일 |
| `loadWsCloseStats()` / `mergeWsCloseStats()` | `/stats` · `alarm()` 첫 진입에서 `storage.get("ws_close_stats")` singleflight 복원. 복원 전 들어온 close 는 같은 16키 cap + `"other"` 규칙으로 합산(`total = saved.total + 신규` · `last` 는 신규 우선) — 덮어쓰기 없음 | 신규 헬퍼 |
| `flushWsCloseStats()` | dirty 일 때만 `ws_close_stats = { total, codes, last, at }` **1회 put**. 실패 시 dirty 복원 | 신규 헬퍼 |
| `alarm()` | ① close 통계 dirty flush → ② nonce 만료 청소 → ③ 기존 outbox 재시도(그대로). 이미 걸린 알람(outbox 등)은 공유하며 `setAlarm` 을 다시 쓰지 않음. 알람이 지워지는 경로에서 dirty 면 재무장 | outbox 스케줄 불변 |
| `/ai/events?stats=1` | `ws_close_dirty`, `ws_close_persisted`, `ws_close_flushes` 추가 | 기존 필드 전부 그대로 |

## 왜

PR #97 배포 직후 `ws_close_total=20` 이 00:31 KST 에 `7` 로 초기화되며 실측된 `"1001": 1`(`sigterm_drain`)이 DO 하이버네이션과 함께 유실됐다. `notes/realtime-architecture-research-2026-12-31.md` 의 Alarm-Based Batched Persistence(`giteshsarvaiya/crdt-rooms`) 패턴을 적용해, close 마다 `storage.put` 하지 않고 dirty 플래그 + 기존 조건부 alarm 공유/지연 flush 로 쓰기 폭증 없이 집계를 유지한다. 새 타이머 0개.

## 검증

- `node --check worker/src/index.js` ✅
- `node worker/test/local.test.mjs` → **1237 passed, 0 failed** (신규 `16-WCP` 블록 13건)
  1. close 5건 누적 → 즉시 put 0회 · `ws_close_dirty true` · alarm 1회 무장(≈8s) · `ws_close_flushes 0`.
  2. `alarm()` → `ws_close_stats` 1회 put `{total:5, codes:{1001:4,1006:1}, last 1006 gone}` · dirty false · persisted true · alarm 삭제.
  3. dirty 아닌 두 번째 `alarm()` 은 다시 쓰지 않음(put 1회 유지).
  4. 재시작(새 인스턴스) `/stats` → `ws_close_total 5` · `ws_close_codes` · `ws_last_close` 복원.
  5. 재시작 뒤 close 1건 → 복원 5 + 1 = 6 · flush put 1회.
  6. 로드 중 close 2건 선착 → 저장 5 + 신규 2 = 7 병합(덮어쓰기 없음) · last 는 신규.
  7. 병합 뒤 `alarm()` flush → 저장값 total 7.
  8. 기존 outbox 알람이 있으면 close 가 `setAlarm`/시각을 건드리지 않음.
  9. 공존 `alarm()` → close 통계 flush + outbox 재시도 로직 그대로(`rescheduled` · pending 1).
  10. put 실패 → dirty 유지 · persisted false · `alarm()` 재무장 → 다음 `alarm()` 에 저장 성공.
  11. 16키 cap + `"other"` 가 재시작 복원 뒤에도 유지 · 복원 뒤 새 코드는 `"other"` 합산.
- `python3 deploy/test_cf_deploy.py` → Ran 10 tests, OK
- 문서: `docs/WS_CLOSE_CODE_STATS.md` (배치 영속화 절 추가)
