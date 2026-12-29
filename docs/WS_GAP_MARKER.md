# FleetEventHub — 침묵 없는 명시적 `gap` 마커 (2026-12-30)

유실 가능 경로(링 버퍼 eviction · Outbox 오버플로/재시도 초과 DLQ 드롭)마다 서버가 **조용히 잃지 않고** `gap` 을 알린다.
`yuviib/harness-way` 의 gap-aware 원칙을 `FleetEventHub` 에 하위 호환 100% 로 얹는다. 기존 프레임 모양·필드 이름·타입은 그대로다.

## 1. `synced` 응답 — `gap:true` · `oldest_seq` · `requested_seq`

`{"type":"sync","afterSeq":N}` 에 대한 `{"type":"synced", ...}` 1줄에 두 칸을 더한다(기존 `afterSeq · latest · oldest · replayed · gap` 불변).

| 유실 경로 | 판정 | 결과 |
| --- | --- | --- |
| 링 버퍼 eviction | `afterSeq < oldest`(recent 창이 afterSeq 직후 이벤트를 이미 덮어씀) | `gap:true` |
| Outbox 드롭 | `afterSeq < droppedSeq`(Outbox 오버플로 · evicted · max_attempts 로 DLQ 로 간 이벤트의 최대 seq) | `gap:true` |

- `oldest_seq` = 지금 replay 가능한 가장 오래된 seq(= 기존 `oldest` 와 같은 값, recent 가 비면 `null`).
- `requested_seq` = 클라이언트가 요청한 커서. `afterSeq` 를 생략하면 실제 적용한 커서(슬롯 `ackedSeq` fallback · 없으면 0).
- `gap:true` 를 받은 클라이언트는 HTTP pull(`/4ai/board` 등)로 전체 상태를 다시 읽는다 — 기존 `gap` 계약 그대로.

## 2. 라이브 드롭 — 명시적 `gap` 프레임

이벤트 하나가 DLQ 로 드롭될 때(`dlqPush` — `outbox_full` · `evicted` · `max_attempts`), 지금 살아 있는 소켓에 즉시 알린다.

- **wake 소켓** → JSON 1줄 `{"type":"gap","oldest_seq":<recent 최고령 seq>,"reason":"outbox_full|evicted|max_attempts"}` (키 3개).
- **full(레거시 SSE) 소켓** → `event: gap\ndata: {"type":"gap","oldest_seq":…,"reason":…}\n\n` — `id:` 는 싣지 않는다(클라이언트 커서를 거짓 전진시키지 않는다).
- sync 전(`synced:false`) 소켓은 건너뛴다 — `sync` 응답의 `gap:true` 로 이미 알게 된다.
- 서버는 드롭된 이벤트 중 가장 큰 seq 를 `droppedSeq` 로 두고 DO 저장소 `ev:outbox` 에 함께 저장한다(hibernation 뒤에도 되살아난다).

## 3. `/ai/events?stats=1` 새 칸 (기존 칸 이름·타입 불변)

`ws_gap_sent`(정수 · 이번 인스턴스에서 WS 소켓에 보낸 `gap` 프레임 수 · 기본 0) · `ws_dropped_seq`(정수 · `droppedSeq` · 기본 0).

## 4. 하위 호환

- `gap` · `oldest_seq` · `requested_seq` 를 모르는 클라이언트: `synced` 의 기존 칸은 그대로이고, 모르는 `{"type":"gap"}` 줄은 기존 프로토콜의 "모르는 type 은 무시" 규칙으로 흘러간다.
- options 없는 기본 연결 · SSE · `hello` · `pong` · `resume` · `last_id` · ack · wake 디바운스 · Outbox/DLQ 동작은 이전과 같다.
