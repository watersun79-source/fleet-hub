# FleetEventHub WS — wake 디바운스(burst coalescing) · 명시적 ack(seq) 커서 (2026-12-29)

`GET /4ai/events/ws` 의 **wake 모드**에 두 가지를 더한다. SSE(`/4ai/events`) · 기본 WS(옵션 없음) · `hello` · `pong` · `synced` · sync replay 는 그대로다.

## 1. wake 디바운스 (burst coalescing)

| 항목 | 값 |
| --- | --- |
| 대상 | `?mode=wake` 또는 `{"type":"mode","mode":"wake"}` 소켓의 **live wake** 만 |
| trailing-edge | 마지막 이벤트 뒤 **200ms** (`EVENTS_WAKE_DEBOUNCE_MS`, env 로 시험 시 줄임) |
| maxWait | 첫 이벤트부터 **1000ms** (`EVENTS_WAKE_MAXWAIT_MS`) — 계속 이어져도 이 안에는 1줄 |
| 끄기 | `?debounce=0` 또는 `?debounce=false` → 예전처럼 publish 즉시 1줄씩 |

- 1건이면 예전과 **같은 모양**: `{"type":"wake","seq":N,"kind":"board","at":"…"}` (200ms 늦게).
- 2건 이상 묶이면: `{"type":"wake","seq":<최신>,"kind":<최신>,"at":<최신>,"count":K,"first_seq":<처음>}` — 받은 쪽은 최신 `seq` 로 HTTP pull 한 번이면 된다(중간 이벤트는 `sync`/`afterSeq` replay 로 손실 없이 읽힌다).
- sync replay · 연결 때 `?last_id=` 메꾸기 · `resume` · `hello` · `pong` · `synced` 는 **묶지 않는다**(즉시).
- 묶음 대기 중에 `sync` 가 오면 replay 가 latest 까지 덮으므로 보류분을 버린다(중복 wake 0).
- **Durable Objects Hibernation**: 보류 타이머(`setTimeout`)가 남아 있는 동안 DO 는 잠들지 않는다. 묶음 창(≤ maxWait) 동안만 `state.waitUntil(promise)` 로 깨어 있게 하고, flush · 취소(`sync`/`mode=full`/닫힘/dedupe 교체)에서 promise 를 즉시 resolve 해 다시 잠들 수 있게 한다. 그래도 배포·eviction 으로 보류분이 사라지면 wake 1줄을 잃을 뿐 — 클라이언트는 HTTP pull · 다음 wake · `sync` 로 복구한다(wake 는 본문 없는 신호).

## 2. 명시적 `ack(seq)` 커서

| 보내는 것 | 응답 / 효과 |
| --- | --- |
| `{"type":"ack","seq":N}` | 슬롯의 `ackedSeq` 를 **단조 증가**로 기록(역행·중복·잘못된 seq 는 무시) → `{"type":"acked","slot":"…","seq":<현재 커서>}` |
| `{"type":"sync"}` (afterSeq 생략) | `afterSeq` fallback = 슬롯 `ackedSeq` (없으면 0 = 예전과 같다) |
| `{"type":"sync","afterSeq":N}` | 명시값 그대로 사용(예전과 같다 — fallback 보다 우선) |

- 기록 위치: 소켓 첨부(`serializeAttachment`, hibernation 뒤에도 남는다) + DO 저장소 `ev:ack:<slot>`(비어 있지 않은 slot 만, 전진할 때만 1회 쓰기). 같은 slot 이 재연결하면 새 소켓 첨부가 저장소 커서를 이어받는다.
- 빈 slot(익명) 소켓은 첨부에만 기록하고 저장소는 건드리지 않는다.
- `ackedSeq` 는 "여기까지 처리했다"는 클라이언트의 커서일 뿐, 서버가 이벤트를 지우거나 replay 창을 바꾸지는 않는다.

## 3. `/4ai/events?stats=1` 새 칸 (기존 칸 이름·타입 변경 없음)

`ws_debounce_on`(현재 wake 묶음 켜진 소켓 수) · `ws_debounce_pending`(보류 중인 묶음 수) · `ws_debounced`(이번 인스턴스에서 접은 wake 줄 수) · `ws_acked`(이번 인스턴스에서 커서가 전진한 ack 수) · `ws_acked_seq`({slot: ackedSeq}).

## 4. 하위 호환

- 기본 WS · SSE · `resume` · `sync` · `last_id` · `?mode=wake&debounce=0` 은 이전과 같은 프레임.
- wake 기본 연결만 live wake 가 최대 200ms 늦게 1줄로 묶인다(내용·순서 손실 없음, 단건 모양 동일).
- 공개 주소 `eventsWsResponse` 가 `debounce`·`dedupe` 끄기 스위치를 DO 까지 넘긴다(이전에는 `dedupe=0` 이 공개 주소에서 전달되지 않았다).
