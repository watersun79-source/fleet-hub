# 첨부 직렬화 안전 가드 · auto-pong 시각 관측 (PR #99, 2027-01-01)

`FleetEventHub`(Worker `worker/src/index.js`)의 WebSocket 첨부(`serializeAttachment`) 쓰기를 안전 헬퍼로 감싸고,
`ctx.getWebSocketAutoResponseTimestamp(ws)` 로 wake 소켓의 마지막 edge auto-pong 경과를 무비용으로 노출한다.
100% 추가형 · 하위 호환 — 기존 stats 필드와 소켓 처리 순서는 그대로다.

## 1) `safeSerializeAttachment(ws, att)` — 16 KiB 상한 · 런타임 오류 안전 가드

- Cloudflare Durable Object 의 `ws.serializeAttachment()` 는 직렬화 크기가 **16,384 바이트**를 넘거나 런타임 오류가 나면 throw 하고,
  `webSocketMessage()` 밖으로 새면 **fatal-channel error** 로 소켓 처리가 죽는다(`anolilab/lunora` `shard-do` 패턴).
- `FleetEventHub` 안의 모든 `serializeAttachment` 호출을 `this.safeSerializeAttachment(ws, att)` 로 통일:
  - `wsConnect()` 새 소켓 첨부, `tombstoneSocket()`, `webSocketMessage()` 의 `hello` · `mode`/`wake` · `ack` · `sync` 경로.
  - 성공 `true` · 실패 `false`. 실패 시 `this.wsAttachmentErrors += 1` 만 하고, 호출부(`clearWake` · `close` · 응답 프레임 · ack 커서 저장 등)는
    예외 없이 그대로 이어서 실행된다. 실패한 첨부는 변경되지 않는다.
- `/ai/events?stats=1` 에 `ws_attachment_errors` (이번 isolate 에서의 실패 횟수 · 숫자) 추가.

## 2) `ws_last_pong_age_s` — `getWebSocketAutoResponseTimestamp(ws)` 무비용 liveness 관측

- `state.setWebSocketAutoResponse(new WebSocketRequestResponsePair("ping", "pong"))` 로 edge 가 자동 응답한 마지막 시각을
  `ctx.getWebSocketAutoResponseTimestamp(ws)`(`Date | null`)로 조회할 수 있다.
- `/stats` 생성 시 살아 있는 **wake 소켓**(`slot` 있음 · `wsSocketInfo()` 가 톰스톤 `replaced` 와 CLOSING/CLOSED 를 이미 제외)만 골라
  `{ "<slot>": age_s }` 로 노출한다. `age_s` = `Date.now()` 와의 경과 초, **소수 1자리**(음수는 0 으로 클램프).
- 반환값은 `Date` 와 숫자(epoch ms · 1e12 미만이면 epoch 초) 모두 허용. `null` · API 미지원 · 호출 예외는 조용히 건너뛴다(전부 없으면 `{}`).
- DO 를 깨우는 작업이나 `storage.put`·알람·타이머 추가 없음 — `/stats` 한 번의 동기 조회뿐이다.

## `/ai/events?stats=1` 응답 (추가 필드)

| 필드 | 내용 |
| --- | --- |
| `ws_attachment_errors` | 이번 isolate 에서 `serializeAttachment` 가 throw 한 횟수 (실패해도 채널은 생존) |
| `ws_last_pong_age_s` | `{ "<slot>": age_s }` — 살아 있는 wake 소켓별 마지막 edge auto-pong 경과 초(소수 1자리) · 미지원/없음이면 `{}` |

기존 필드(`ws_close_total`, `ws_close_codes`, `ws_last_close`, `ws_close_dirty`, `ws_close_persisted`, `ws_close_flushes`,
`ws_superseded_tombstoned`, `ws_slow_consumer_closed`, `ws_clients`, `ws_unsynced` …)는 변하지 않는다.
