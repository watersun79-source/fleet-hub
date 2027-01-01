# WS 실시간 liveness · 팬아웃 정밀화 (PR #114, 2027-01-01)

`FleetEventHub` 의 WebSocket 연결 상태를 **모든 슬롯이 빠짐없이** 실시간으로 보이게 하고, 팬아웃 지연의 직전 1건을
p50/p95/max 와 함께 노출한다. 100% 추가형 · 하위 호환 — **추가 저장소 쓰기 0 · 새 타이머 0 · 기존 필드/프레임/ETag/L1/L2 무변경**.

## 1) `ws_auto_response_enabled` (boolean)

- `FleetEventHub` 생성자에서 `state.setWebSocketAutoResponse(new WebSocketRequestResponsePair("ping", "pong"))` 를
  **실제로 등록했을 때만** `true`. `WebSocketRequestResponsePair` 가 없거나 `setWebSocketAutoResponse` 가 없거나 throw 하면 `false`.
- 왜 필요했나: `ws_last_pong_age_s` 가 비는 이유가 "auto-response 미등록"인지 "클라이언트가 ping 을 안 보냄"인지
  한 필드로 가른다.

## 2) `ws_last_activity_age_s` — 모든 연결 슬롯의 idle 나이(초, 소수 1자리)

- `{ "<slot>": age_s }` — `wsSocketInfo()` 의 살아 있는 슬롯 소켓(톰스톤 `replaced`·CLOSING/CLOSED 제외, wake·full **모두**)을 빠짐없이 담는다.
- 슬롯마다 아래 시각 재료 중 **가장 최근 것 하나**를 골라 `(Date.now() - 최근) / 1000`, 소수 1자리(음수는 0 클램프):
  1. `ws_last_pong_age_s` 의 edge auto-pong 경과(wake 소켓 · `wsLastPongAges()` 가 이미 조회한 값을 그대로 넘겨받는다 → 플랫폼 timestamp 조회 횟수는 기존과 동일)
  2. 첨부(`deserializeAttachment`)의 기존 시각: `since`(ms) · `hello` · `ackedAt` · `syncedAt`(초)
  3. 이번 인스턴스가 직접 받은 `webSocketMessage` 시각 — 인메모리 `wsInboundAt` (`Map<slot, ms>`, FIFO 상한 `WS_INBOUND_MAX_SLOTS = 128`, 저장소 쓰기 0)
- 시각 재료가 하나도 없는 슬롯만 뺀다. 익명(슬롯 없음) 연결은 슬롯 키가 없어 제외한다.
- **왜 기존 `ws_last_pong_age_s` 로는 부족했나**: `ws_last_pong_age_s` 는 wake 소켓 중 `getWebSocketAutoResponseTimestamp(ws)` 가
  값을 주는 소켓(= 글자 `ping` 프레임을 보낸 소켓)만 담는다. 라이브에서 `muse-vm` 은 연결은 살아 있지만(ws_labels · ws_wake 에 잡힘)
  auto-pong 타임스탬프가 없어 그 맵에 안 나온다 — `ping` 프레임을 보내지 않아서다. `ws_last_activity_age_s` 는 첨부의 `since`/`hello`/`ackedAt`/`syncedAt`
  과 인메모리 수신 시각으로 그런 슬롯까지 덮는다.
- 비용: `/stats` 한 번의 동기 조회뿐. hibernation 뒤에는 메모리가 비므로 첨부 시각과(auto-pong 은 플랫폼이 보관) auto-pong 이 다시 메운다.

## 3) `ws_fanout_ms_last` — 직전 팬아웃 1회 ms

- `recordFanoutMs(ms)` 가 받아들인 **마지막 표본 1건**(소수 둘째 자리 반올림 · 표본 없으면 `null`).
- `ws_fanout_ms_p50` / `ws_fanout_ms_p95` / `ws_fanout_ms_max` 와 같은 링 버퍼 64칸 위에서, 거절값(음수·NaN·Infinity·비숫자)은 `last` 도 바꾸지 않는다.

## `/ai/events?stats=1` 응답 (추가 필드)

| 필드 | 내용 |
| --- | --- |
| `ws_auto_response_enabled` | 이번 인스턴스에서 `ping`→`pong` auto-response 를 등록했는지 (boolean) |
| `ws_last_activity_age_s` | `{ "<slot>": age_s }` — 살아 있는 모든 슬롯 소켓의 마지막 활동 경과 초 (소수 1자리) |
| `ws_fanout_ms_last` | 직전 팬아웃 표본 1건 (ms · 소수 둘째 자리 · 표본 없으면 `null`) |

기존 필드(`ws_last_pong_age_s`, `ws_fanout_ms_p50/p95/max`, `ws_fanout_samples/total`, `ws_unsynced`, `ws_errors_total`,
`ws_epoch`, `ws_close_total` …)와 `publish()` 팬아웃 동작·프레임 모양은 변하지 않는다.

## 시험 (`16-WRL`, `worker/test/local.test.mjs`)

1. `WS_INBOUND_MAX_SLOTS === 128` · 새 허브 기본 `/stats` — `ws_auto_response_enabled false · ws_last_activity_age_s {} · ws_fanout_ms_last null` · 저장소 쓰기 0.
2. `ws_auto_response_enabled` — pair 등록 성공 시 `true`(`ping`→`pong` 1회) · `setWebSocketAutoResponse` throw 시 `false` · pair 미정의 시 `false`(등록 시도 0).
3. `ws_fanout_ms_last` — 0.5 → `0.5` · 3.14159 → `3.14` · 거절값은 `last` 불변 · 2 → `2` · 1..80 뒤 `80`(p50 48 · p95 77 · max 80 그대로).
4. `ws_last_activity_age_s` — 살아 있는 슬롯 6개 전부: auto-pong 없는 wake(≈60s, since) · pong 12s · full 30s · `ackedAt` ≈4s · `hello`/`syncedAt` 중 최신 ≈20s · 미래 시각 0 클램프 · 익명·톰스톤·CLOSING 제외.
5. 기존 `ws_last_pong_age_s` 계약 그대로 — auto-pong 타임스탬프가 있는 wake 소켓 하나만 · 플랫폼 timestamp 조회 3회 · `storage.put` 0.
6. 인메모리 수신 — 메시지 전 1시간 → `ping` 수신 뒤 ≈0s · `pong` 응답 그대로 · `wsInboundAt` FIFO 상한 128(오래된 슬롯부터 버림).
7. 워커 경유 `GET /ai/events?stats=1` — 새 필드 + 기존 필드 유지.
