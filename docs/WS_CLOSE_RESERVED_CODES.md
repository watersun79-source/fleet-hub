# 예약 종료코드(1005·1006·1015) reciprocate 스킵 가드 (PR #118, 2027-01-01)

원인: [cloudflare/partykit#394](https://github.com/cloudflare/partykit/pull/394) (`merged 2026-04-28`, `ec0c93da`).
close frame 없이 끝난 예약 종료코드 **`1005`(no status received) · `1006`(abnormal closure) · `1015`(TLS handshake)** 에 대해
`ws.close(code, reason)` 을 되돌려 보내면 죽은 트랜스포트에 쓰기를 예약해 비동기
`Network connection lost` unhandled rejection 또는 `InvalidAccessError` 가 난다.

라이브 실측(`2027-01-01 18:21 KST`) `/ai/events?stats=1`:
`ws_close_codes: {"1000": 6220, "1001": 10, "1005": 3058, "1006": 165, "1012": 1}` ·
`ws_last_close: {"code": 1005, "reason": "", "wasClean": true, "slot": "muse-vm"}` — 전체 close 의 약 34%(3224/9454)가 예약 코드다.

## 동작

`webSocketClose(ws, code, reason[, wasClean])` (FleetEventHub · BrowserRelay):

1. `clearWake(ws)` (기존 그대로)
2. close 통계 기록 (`recordWsClose`, FleetEventHub — 기존 그대로)
3. `closeQuietly(ws, code, reason)`:
   - `isReservedCloseCode(code)` = `code === 1005 || code === 1006 || code === 1015` 이면 **`ws.close()` 조차 호출하지 않고** 건너뛴다(`true` 반환).
   - 그 밖의 코드는 기존 `safeClosePeer` 그대로: 보낼 수 있는 코드(`1000·1001·1002·1003·1007..1011·3000..4999`)는
     reason 을 UTF-8 120바이트 이하로 줄여 `ws.close(code, reason)`, 그 밖의 비전송 코드(1004 등)는 코드 없이 `ws.close()` (try/catch).
   - 스킵해도 상태 정리·통계 기록은 그대로 남는다 — `ws_close_codes` 의 `1005`/`1006`/`1015` 분포는 계속 관측된다.

`FleetEventHub.webSocketClose` 는 `closeQuietly` 가 `true`(스킵)일 때 `wsCloseReciprocateSkipped` 를 +1 한다.

## `/ai/events?stats=1` 추가 필드 (1키)

| 필드 | 내용 |
| --- | --- |
| `ws_close_reciprocate_skipped` | 이번 isolate 에서 예약 코드(1005·1006·1015)라 close reciprocate 를 건너뛴 수 (인스턴스 메모리 · 저장소 쓰기 0 · 기본 0) |

기존 `ws_close_total` · `ws_close_codes` · `ws_last_close` · `ws_close_dirty` · `ws_close_persisted` · `ws_close_flushes` ·
`ws_clients` · `ws_unsynced` · `ws_errors_total` 등은 이름·모양 그대로다.

## 다른 `ws.close(` 호출부 (전수 확인)

| 위치 | 코드 | 성격 |
| --- | --- | --- |
| `BrowserRelay.connect` | `1012 "replaced"` | 새 연결이 기존 노드 소켓 교체 — 유효 코드 |
| `tombstoneSocket` | `1012 "replaced"` / `4409 "slow_consumer"` | 슬롯 교체·느린 소비자 격리 — 유효 코드 |
| `wsMaxBufferedDrop` | `4409 "slow_consumer_buffered"` | 백프레셔 하드 캡 — 유효 코드 |
| `wsSend` · 팬아웃 · outbox | `1011 "send_failed"` | 전송 실패 정리 — 유효 코드 |
| `webSocketError` | `1011 "error"` | 오류 정리 — 유효 코드 |

피어가 보낸 close 코드를 되돌려 보내는 곳은 `safeClosePeer`(→ `closeQuietly`) 뿐이라, 예약 코드 스킵은 이 한 곳에서 끝난다.

## 시험

`worker/test/local.test.mjs` — `16-WCC` 23건 + 기존 R7·WSC 의 1006/1015 단언을 새 동작(close 미호출)으로 갱신.
`node worker/test/local.test.mjs` 1638 passed, 0 failed.
