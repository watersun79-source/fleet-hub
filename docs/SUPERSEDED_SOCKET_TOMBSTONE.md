# Superseded Socket Tombstone & CLOSING Guard (PR #94, 2026-12-31)

`FleetEventHub` 가 같은 `slot` 재연결(`dedupe`) · 정원 초과(`evictOldest`)로 옛 WebSocket 을 `close(1012, "replaced")` 할 때,
**닫기 전에 첨부를 톰스톤으로 덮어쓰고** CLOSING/CLOSED 소켓을 모든 스캔에서 건너뛴다.

## 문제
Cloudflare 의 `ctx.getWebSockets()` 는 `ws.close(1012, "replaced")` 뒤에도 TCP FIN 이 끝날 때까지 그 소켓을
**`CLOSING`(readyState 2) 상태로 계속 돌려준다.** 옛 소켓은 첨부(`slot` · `wake` · `ackedSeq` …)를 그대로 들고 있으므로,
그 짧은 사이에 wake/broadcast/ack 가 끼면:

- `wsSocketInfo()` 가 톰스톤(대체된) 소켓을 살아 있는 것으로 세어 `ws_clients` · `ws_wake` · `ws_unsynced` 가 부풀고,
- broadcast · wake fan-out 이 이미 대체된 소켓에 프레임을 보내고(또는 send 실패 → outbox 오염),
- 늦게 도착한 `{"type":"ack","seq":N}` 이 `ev:ack:<slot>` 을 덮어쓰거나 `{"type":"sync"}` 가 replay 를 다시 트리거할 수 있었다.

## 바뀐 것 — `worker/src/index.js` (`FleetEventHub`)
1. **`tombstoneSocket(ws, reason = "replaced")`** 헬퍼 추가.
   - `serializeAttachment({ slot: "", replaced: true, replacedAt: Date.now(), wake: false, synced: false })` — 슬롯 소유권을 즉시 소거.
   - `this.clearWake(ws)` → `ws.close(1012, reason)`.
   - `wsSupersededTombstoned` 를 +1.
   - `wsConnect` 의 `dedupe` 루프와 `evictOldest()` 가 이 헬퍼를 쓴다.
2. **`wsSocketInfo()` 스킵 가드** — 모든 스캔(`ws_clients` · `ws_wake` · `ws_unsynced` · `ws_labels` · publish broadcast ·
   wake fan-out · `notifyGap` · `outboxReceivers` · `retryOutbox` · `evictOldest` · `stream()` 정원 검사)이 이 목록을 쓰므로 한 곳에서 막힌다.
   - `att.replaced === true` 인 소켓은 제외.
   - `typeof ws.readyState === "number" && ws.readyState >= 2`(CLOSING=2 · CLOSED=3) 인 소켓은 첨부와 무관하게 제외.
3. **`webSocketMessage(ws, raw)` 가드** — 맨 앞에서 `deserializeAttachment().replaced === true` 또는 `readyState >= 2` 인 소켓의 메시지는 전부 버린다.
   늦은 `ack` 은 `ev:ack:<slot>` 을 덮어쓰지 못하고 `acked` 응답도 못 보내며, 늦은 `sync` · `ping` 도 처리하지 않는다.
4. **관측** — `/ai/events?stats=1` 에 `ws_superseded_tombstoned`(이번 isolate 에서 톰스톤한 superseded 소켓 수) 추가.

## 바뀌지 않은 것
- `?dedupe=0|false` — 예전과 100% 같다(같은 slot 둘 다 유지 · 톰스톤 없음 · 카운터 불변).
- 빈 `slot`(익명) 연결 — 서로 건드리지 않는다.
- 1012 `"replaced"` close 코드·이유, `ev:ack:<slot>` 이어받기(fallback), wake 디바운스, outbox/DLQ, gap-first replay 그대로.
- 기존 `stats` 칸 이름·타입 그대로(새 칸 하나만 추가).

## 시험 (`node worker/test/local.test.mjs` → 1196 passed, 0 failed)
- `16-WST` 블록 신규 18건:
  - 같은 slot 재연결 → 옛 소켓 첨부가 `{slot:"", replaced:true, replacedAt, wake:false, synced:false}` · 1012 `"replaced"` · 새 소켓 생존.
  - `getWebSockets()` 가 CLOSING(readyState 2) 톰스톤 소켓을 계속 돌려줘도 `ws_clients` · `ws_wake` · `ws_labels` · `wsSocketInfo()` · broadcast · wake fan-out 에서 제외.
  - 톰스톤 소켓의 늦은 `ack` → `ev:ack:<slot>` 불변 · `acked` 응답 0 · `ws_acked` 불변. 늦은 `sync` · `ping` 도 무시.
  - `readyState: 2`(CLOSING) 소켓은 톰스톤 첨부가 없어도 `wsSocketInfo()` · broadcast · 메시지 처리에서 제외.
  - `?dedupe=0` / `?dedupe=false` → 레거시 유지(톰스톤 0 · 카운터 불변).
  - `evictOldest()` → 가장 오래된 소켓 톰스톤 + 1012 · 카운터 +1 · `wsSocketInfo()` 63.
  - `ws_superseded_tombstoned` 가 재연결마다 증가하고 `GET /ai/events?stats=1` (워커 경유)에도 실린다.
