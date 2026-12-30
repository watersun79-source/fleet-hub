# Gap-First Replay (PR #93, 2026-12-31)

`FleetEventHub` 의 WebSocket `{"type":"sync","afterSeq":N}` 응답 순서를 **gap 판정 먼저**로 바꾼다.
(참고: `openswarm-ai/openswarm` `9be2d87` — "in-buffer tail 을 보내기 전에 gap 여부를 먼저 검사".)

## 문제
예전에는 `sync` 가 먼저 `recent` 링 버퍼에서 `e.n > afterSeq` 인 이벤트를 **부분 tail 로 다 보낸 뒤에야**
`gap` 을 계산했다. gap 이면:

- 어차피 클라이언트가 HTTP pull 로 전체 재동기화를 해야 하므로 부분 tail 은 wake 프레임·대역폭만 낭비.
- 부분 tail 을 받은 클라이언트가 커서를 조금 옮겨 둔 채 gap 을 인지하는 사이가 생겨, 유실 구간을 놓칠 위험이 있다.

## 바뀐 것 — `if (m.type === "sync")`
1. `oldest` · `latest` · `gapEvicted` · `gapDropped` · `gap` 를 **replay 루프보다 먼저** 계산한다.
   - `gapEvicted`: `n > 0 && afterSeq < (oldest ?? n)` — recent 창이 afterSeq 직후 이벤트를 이미 덮어씀.
   - `gapDropped`: `droppedSeq > 0 && afterSeq < droppedSeq` — Outbox 오버플로·재시도 초과로 DLQ 에 버려진 이벤트가 뒤에 있음.
2. **Gap-First 규칙** — `gap === true && afterSeq > 0`:
   - 부분 tail replay 를 하지 않는다 → `replayed = 0`.
   - 먼저 gap 프레임을 보낸다:
     - wake 소켓: JSON 1줄 `{"type":"gap","oldest_seq":<oldest>,"reason":"evicted"|"dropped","requested_seq":<requestedSeq>}`
     - full(레거시 SSE) 소켓: `event: gap\ndata: <같은 JSON>\n\n` (`id:` 없음 — 커서를 거짓 전진시키지 않는다)
     - `reason` = `gapDropped ? "dropped" : "evicted"` (둘 다면 dropped)
   - 그다음 `synced` 프레임:
     ```json
     {"type":"synced","synced":true,"afterSeq":N,"latest":…,"oldest":…,"replayed":0,"gap":true,
      "gap_first_skipped":true,"oldest_seq":…,"requested_seq":…}
     ```
   - gap 프레임을 실제로 보냈으면 `ws_gap_sent` · `ws_gap_first_skipped` 를 +1.
3. **gap 이 아니면** (`gap === false`) 예전 그대로 replay → `synced(gap:false, gap_first_skipped:false)`.
   gap 프레임은 나가지 않는다.

## `afterSeq === 0` 을 레거시로 남기는 이유
`afterSeq: 0` 은 "커서 없음 = 첫 연결" 을 뜻한다. 이때는 `gapEvicted` 가 참이 되기 쉽지만(가장 오래된 seq > 0),
클라이언트가 잃을 커서 자체가 없으므로 recent 전부를 보내는 예전 동작이 곧 초기 스냅샷이다.
그래서 **`gapFirst = gap && afterSeq > 0`** 로 제한하고, `afterSeq === 0`(명시 0 · afterSeq 생략 뒤 ackedSeq 없음)은
예전처럼 recent 전부를 replay 하고 `gap:true, gap_first_skipped:false` 로 답한다. gap 프레임은 보내지 않으며 카운터도 오르지 않는다.
`gap_first_skipped:false` 는 "레거시 replay 를 했다"는 구분 표시다.

## 바뀌지 않은 것
- `synced` 의 기존 칸(`type` · `synced` · `afterSeq` · `latest` · `oldest` · `replayed` · `gap` · `oldest_seq` · `requested_seq`) 이름·형식 그대로. `gap_first_skipped` 만 새 불리언.
- 라이브 드롭 알림 `notifyGap()` — gap 중인 소켓(synced:true)에 대한 즉시 `{"type":"gap",oldest_seq,reason}`(키 3개) 그대로.
- 레거시 `event: gap` · `afterSeq` 생략 시 `ackedSeq` fallback · 첨부 `synced/afterSeq/syncedAt` 그대로.
- 기존 클라이언트는 `synced.gap === true` 를 받으면 어차피 HTTP pull 로 폴백하므로 동작 변화 없음(부분 tail 만 안 옴).

## 관측 — `/ai/events?stats=1`
| 필드 | 뜻 |
| --- | --- |
| `ws_gap_first_skipped` | 이번 isolate 에서 gap-first 로 부분 tail replay 를 건너뛴 sync 응답 수 |
| `ws_gap_sent` | (기존) 이번 isolate 에서 WS 소켓에 실제로 보낸 gap 프레임 수 — gap-first sync 프레임도 여기 포함 |

기존 칸(`ws_clients` · `ws_unsynced` · `ws_gap_sent` · `ws_dropped_seq` …)은 그대로.

## 시험 (`node worker/test/local.test.mjs`)
- 19-H 블록(PR #93): stale afterSeq>0 · gapEvicted(wake) → 부분 tail 0 · gap 먼저 · `synced(gap:true, replayed:0, gap_first_skipped:true)` · `ws_gap_sent`/`ws_gap_first_skipped` +1 · `/ai/events?stats=1` 노출,
  fresh afterSeq(창 안) → 정상 replay · `gap:false` · gap 프레임 없음,
  stale afterSeq>0 · gapDropped → gap 먼저(`reason:"dropped"`) · `replayed:0`,
  `afterSeq:0` → 레거시 유지(recent 전부 replay · `gap_first_skipped:false` · 카운터 그대로).
- 19-G(PR #91) 블록 중 gap 응답을 보던 단언은 gap-first 계약으로 갱신(`replayed:0` · gap 프레임 먼저 · 카운터 누적값).
- WSX-6 도 같은 계약으로 갱신.
