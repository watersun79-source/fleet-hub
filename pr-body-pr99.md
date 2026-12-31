## 요약

`notes/realtime-architecture-research-2027-01-01.md` 8차 심층 조사에서 찾은 두 가지 비중복 DO WebSocket 개선을 `FleetEventHub` 에 추가한다. 100% 추가형 · 하위 호환 — 기존 stats 필드와 소켓 처리 순서는 그대로다.

| 항목 | 변경 | 하위 호환 |
| --- | --- | --- |
| `FleetEventHub.safeSerializeAttachment(ws, att)` | DO 첨부 16,384바이트 초과 · 런타임 오류 throw 시 채널이 fatal-channel error 로 죽지 않게 모든 `serializeAttachment` 호출(`wsConnect` · `tombstoneSocket` · `webSocketMessage` 의 hello·mode·ack·sync)을 감싼다. 실패 시 `wsAttachmentErrors += 1` · `false` 반환, 호출부는 그대로 계속 | 신규 헬퍼 · 성공 동작 동일 |
| `FleetEventHub.wsLastPongAges(wsList)` | `/stats` 생성 시 `ctx.getWebSocketAutoResponseTimestamp(ws)`(무비용 · DO 깨움/storage.put 없음)로 살아 있는 wake 소켓(slot 있음 · 톰스톤/CLOSING 제외)의 마지막 edge auto-pong 경과 초를 소수 1자리로 계산. `Date`/숫자(epoch ms·초) 허용, `null`·API 미지원·예외는 조용히 건너뜀(전부 없으면 `{}`) | 신규 헬퍼 |
| `/ai/events?stats=1` | `ws_attachment_errors` · `ws_last_pong_age_s` 추가 | 기존 필드 전부 그대로 |

## 왜

1. `serializeAttachment` 는 16 KiB 초과 시 throw 하며 `webSocketMessage()` 밖으로 새면 fatal-channel error 가 된다(anolilab/lunora `shard-do` 패턴). 모든 호출을 안전 가드로 묶어 실패해도 채널이 살아남게 한다.
2. `setWebSocketAutoResponse("ping","pong")` 로 edge 가 자동 응답한 마지막 시각을 `getWebSocketAutoResponseTimestamp(ws)` 로 무료 조회할 수 있다. wake 릴레이의 생존(liveness)을 DO 깨움·저장 쓰기 없이 `/stats` 에서 관측한다.

## 검증

- `node --check worker/src/index.js` ✅
- `node worker/test/local.test.mjs` → **1245 passed, 0 failed** (신규 `16-WSA` 블록 8건)
  1. 기본 `/stats` → `ws_attachment_errors 0` · API 미지원 상태에서 `ws_last_pong_age_s {}` · 기존 필드 유지.
  2. `serializeAttachment` 4회 throw(hello·mode·ack·sync) → `webSocketMessage` 예외 없이 생존 · `ws_attachment_errors 4` · 응답 프레임(mode·acked·synced) 전송 · 첨부 변경 없음.
  3. `tombstoneSocket` 도 throw 에 예외 없이 생존 — `close(1012, replaced)` · `ws_attachment_errors 5` · `ws_superseded_tombstoned 1`.
  4. `/stats` 에 `ws_attachment_errors 5` 노출.
  5. `wsConnect` 경로 serializeAttachment 실패에도 예외 없이 101 · 태그 `wsa-conn` · `ws_attachment_errors 6`.
  6. `getWebSocketAutoResponseTimestamp` Date(12s)/숫자 ms(5.5s) → `ws_last_pong_age_s` 소수 1자리 정확 노출 · null·슬롯없음·비wake·톰스톤·CLOSING·예외 제외.
  7. 관측 비용 0 — timestamp 조회는 wake·슬롯 소켓 4개에만 · `storage.put` 0회 · `ws_clients 6` · `ws_wake 5`.
  8. 워커 경유 `GET /ai/events?stats=1` → `ws_attachment_errors` · `ws_last_pong_age_s` · 기존 `ws_close_*` 계약 유지.
- `python3 deploy/test_cf_deploy.py` → Ran 10 tests, OK
- 문서: `docs/WS_ATTACHMENT_GUARD_AUTOPONG.md`
