# Per-Socket Topic Subscription Multiplexing (PR #106, 2027-01-01)

`FleetEventHub` WebSocket hibernation 첨부(`att.topics`)에 소켓별 주제(topic) 구독 목록을 들고,
`publish()` 팬아웃에서 이벤트 `kind` 와 맞지 않는 소켓은 **보내기 전에** 건너뛴다
(`asynclucas/tv-time` + `partysub` 패턴). **추가형 · 하위 호환 100%** — `?topics=` 도 `subscribe` 도 안 쓰는
기존 소켓은 `["*"]`(모든 이벤트) 그대로라 예전과 한 글자도 다르지 않다. 저장소 쓰기 0 · 새 타이머 0.

## 1. 주제(topic) 규칙

| 항목 | 값 |
| --- | --- |
| 정규화 | `trim()` → 소문자 → 허용 문자 `[a-z0-9_.*:-]` 만 → 최대 32자 (`WS_TOPIC_MAX_LEN`) |
| 잘못된 값 | 허용 밖 문자·빈 문자열·비문자열은 그 주제만 **버린다**(다른 주제는 그대로) |
| 소켓당 최대 | `MAX_WS_TOPICS = 16` (초과분은 조용히 버림) |
| 기본값 | `?topics=` 없음/빈 값 → `["*"]` (전부 · 예전과 같다) |
| 와일드카드 | `"*"` = 전부 · `t.endsWith(":*")` 또는 `t.endsWith(".*")` = 접두 일치 (`board:*` ↔ `board:update`, `board.*` ↔ `board.update`) |

- 이벤트 `kind` 는 `eventKindOf(e)`: `e.type` → `e.kind` → `e.topic` → `e.event` → `"event"` 순.
  허브 이벤트는 `type` 이 kind(`board` · `node` · `pipe` · `gh` · `usage` · `state` · `note`)라 wake 1줄의 `kind` 와 같은 규칙이다.
- `topicMatches(topics, kind)`: `topics` 가 없거나(undefined/null) 빈 배열이거나 `"*"` 를 품으면 `true` · 정확 일치 `t === kind` · 접두 와일드카드.
- 소켓 첨부 기준 `socketTopicsAllow(att, kind)`: 첨부에 `topics` 키가 **없는** 옛 소켓(배포 전 hibernation 포함)은 전부 받는다(하위 호환 100%).
  첨부에 `topics` 가 있고 **빈 배열**이면 아무것도 받지 않는다 — `unsubscribe` 로 비었다고 `"*"` 로 되넓히지 않는다.

## 2. 연결 · 메시지

- **초기 구독**: `GET /ai/events/ws?slot=<name>&topics=board,node` (쉼표 구분 · 워커 라우터가 DO 까지 `topics` 를 넘긴다).
  `wsConnect()` 가 `att.topics = wsTopicsFromQuery(topics)` 로 기존 첨부에 한 칸 더해 `safeSerializeAttachment()` 로 쓴다(연결 때 이미 하는 1회 · 추가 쓰기 없음).
  `?topics=` 에 유효한 주제가 하나도 없으면 `[]`(아무것도 안 받음) — 잘못된 값이 조용히 "전부"로 넓어지지 않게 한다.
- **동적 구독** (`webSocketMessage`):
  - `{"type":"subscribe","topics":["board","node"]}` → 현재 목록에 **합집합**(최대 16개) → 바뀐 경우에만 첨부를 다시 쓴다(변화 없으면 `serializeAttachment` 호출 0).
  - `{"type":"unsubscribe","topics":["node"]}` → 제거. 모두 없어지면 `topics: []` (아무것도 안 받음 — `"*"` 로 안 되돌린다).
  - 응답은 둘 다 `{"type":"subscribed","topics":[...]}` (지금 이 소켓의 주제 목록).
  - `topics` 는 배열 또는 쉼표 문자열 모두 받는다. 잘못된 값은 그 항목만 버림.

## 3. 팬아웃 · 관측

- `publish()` 루프: `synced === false` 다음으로 `wsTopicsAllow(x, ekind)` 를 보고, 맞지 않으면 **문자열을 만들기 전에** 건너뛴다
  → `wsTopicFiltered`(`ws_topic_filtered`) +1. 그래서 토픽 필터가 있어도 **Serialize-Once(PR #105) 유지** — 모양별 직렬화는 여전히 `publish` 1회에 최대 2회(full 1 + wake 1).
- `retryOutbox()` 재전송·`resume`/`sync` replay·`last_id` 메꾸기도 같은 `wsTopicsAllow` 로 거른다(구독 안 한 이벤트는 밀지도 다시 보내지도 않는다).
- wake 디바운스(`queueWake`): 토픽이 맞는 이벤트만 묶는다. `flushWake()` 는 보내기 직전 첨부의 `topics` 를 다시 보고, 묶여 있는 사이 `unsubscribe` 로 맞지 않게 되면 보내지 않는다(outbox 로도 안 간다).
  디바운스에 묶인 소켓은 여러 kind 를 받는 게 아니라, 각 소켓에 맞는 이벤트만 들어간다(기본 `["*"]` wake 클라이언트는 예전과 같다).
- SSE 클라이언트(`/ai/events` 스트림)는 토픽과 무관하게 전부 받는다(변경 없음).
- `/ai/events?stats=1`(DO `/stats`)에 `ws_topic_filtered` 추가(이번 인스턴스에서 토픽 불일치로 건너뛴 소켓 전송 수 · 기본 0 · hibernation 에서 0 으로 돌아간다).
  `ws_fanout_serialized` · `ws_clients` · `ws_unsynced` 등 기존 칸은 그대로.

## 4. 시험 (`16-WTM`, `worker/test/local.test.mjs`)

- **A) 단위**: `normalizeWsTopic`(소문자·공백·허용 문자·32자 캡) · `parseWsTopics`(중복·잘못된 값 제거 · 16 캡) · `topicMatches`(없음/빈/`*`/정확/`:*`/`.*`) · `eventKindOf` · `socketTopicsAllow`(옛 소켓 · 빈 배열) · `wsTopicsFromQuery`.
- **B) FleetEventHub**: 새 허브 `ws_topic_filtered` 0 · 기본 소켓 `["*"]` 가 `board`·`node`·`pipe` 모두 수신 · `?topics=board,node` 는 `board`·`node` 만(`pipe` skip → `ws_topic_filtered` +1 · `ws_fanout_serialized` 는 kind 마다 1회) ·
  wake 기본/토픽 소켓 · `subscribe`(합집합 · 잘못된 문자 버림 · `subscribed` 응답 · 바뀔 때만 첨부 재기록 · 변화 없으면 0회) · `unsubscribe`(제거 · 응답 · 재기록 0/1) ·
  전부 해제 → `[]` 로 아무것도 안 받음(`*` 로 안 넓힘) · `subscribe ["*"]` 로 복귀 · 16개 캡 · `?topics=` 24개 → 16 캡 · 잘못된 초기값 → 유효분만/`[]` · 빈 `?topics=` → `["*"]` ·
  `board:*`/`board.*` 와일드카드 · 첨부에 `topics` 없는 옛 소켓은 전부 수신 · 혼합 필터에서 Serialize-Once 정확히 2(full 1 + wake 1) · 디바운스 토픽 일관(묶인 사이 unsubscribe → flush 안 함).
- **C) 워커 경유**: `/ai/events/ws?topics=board,node` → 101 + DO 첨부 `topics` · `/ai/events?stats=1` → `ws_topic_filtered` · `ws_clients` · `ws_unsynced` · `ws_fanout_serialized` 노출.
