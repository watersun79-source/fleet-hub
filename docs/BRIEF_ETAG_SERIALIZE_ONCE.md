# `/ai/brief` Hash ETag → 304 + Serialize-Once Fanout (PR #105, 2027-01-01)

뮤즈가 실측한 실제 틈(T641): `/ai/board` 는 `304 · 0B` 를 돌려주는데 `/ai/brief` 는 매 폴링마다 `200 · 2.7KB`.
그 틈을 `/ai/brief`(별칭 `/4ai/brief`)의 **내용 해시 ETag + If-None-Match 304** 로 막고,
`FleetEventHub.publish()` 팬아웃에서 **이벤트 JSON 을 소켓 수와 무관하게 한 번만 직렬화**(Serialize-Once, `anolilab/lunora` 패턴)한다.
100% 추가형 · 하위 호환 — 헤더 없는 기존 호출자는 예전과 똑같은 `200` 본문을 받는다(본문에 새 필드 없음).

## 1. `/ai/brief` ETag · 304

- `/ai/board` 와 **같은 규약**을 쓴다:
  - 응답 본문에서 매 요청마다 흔들리는 칸만 빼고 — 최상위 벽시계 `now` · `at`, 어느 깊이든 `ago_s` · `age_s` · `render_age_s` · `state_age_s` —
    키를 정렬한 결정적 JSON 을 SHA-256 → 앞 20hex **강한 ETag** `"<20hex>"`.
  - `200` 응답: `ETag` + `Cache-Control: private, no-cache` + `Content-Type: application/json; charset=utf-8`. 본문은 예전과 한 글자도 다르지 않다.
  - `If-None-Match` 가 그 ETag 와 맞으면(또는 `*` · 약한 형식 `W/<etag>` · 쉼표 목록 중 하나) **`304 Not Modified` · 빈 본문(0B) · 같은 ETag · 같은 Cache-Control**.
  - `304` 에도 CORS(`access-control-allow-origin: *`, `access-control-expose-headers: …, etag`)와 `traceparent` 가 그대로 붙는다.
- **무엇을 해시에 넣나**: 실제로 보낼 응답 본문(기본은 `compactBrief`, `?full=1` 은 전체 brief). 시각·나이 칸만 빼므로
  - 뜻이 그대로면 몇 번을 불러도 같은 ETag → 다음 초의 `now`·`age_s` 가 달라져도 `304`.
  - `level` · `why` · `nodes[].ok/head` · `doctor` · `quota` · `pipeline.round_id/progress` · `board` · `pickle_inbox`(pending·urgent) · `act` · `daily` 가 바뀌면 새 ETag → `200` + 새 본문.
  - `?full=1` 과 `?daily=0` 은 본문이 다르므로 해시도 저절로 달라진다(변형별 ETag).
  - 안쪽 `at`(긴급 알림 시각 등)은 뜻이므로 **빼지 않는다** — 최상위 `at`/`now` 만 뺀다.
- 구현: `briefEtagOf()` · `briefEtagResponse()` (`worker/src/index.js`, `boardEtagOf`/`boardEtagResponse` 옆).
  `If-None-Match` 판정은 `/ai/board` 와 같은 `ifNoneMatchHit()` 헬퍼를 재사용한다.
- 바뀐 점: `/4ai/brief` 응답의 `Cache-Control` 이 `no-store` → `private, no-cache`(중간 캐시가 저장은 하되 쓸 때마다 ETag 로 재검증). 헤더 없는 호출자는 여전히 200 + 본문.

## 2. Serialize-Once Fanout — `FleetEventHub.publish()`

- `publish()` 팬아웃 루프에서 모양별 문자열을 **지연 초기화로 한 번만** 만든다:
  - `fullText()` — SSE 클라이언트와 full WS 소켓이 함께 쓰는 `renderSse(e)` 한 덩이.
  - `wakeTextOf()` — wake 소켓이 쓰는 `wakeLineOnce(e)` 1줄.
  - 소켓이 늘어도 `publish()` 한 번에 직렬화는 **최대 2회(full 1 + wake 1)**. 보낼 곳이 없으면 0회(예전엔 wake 만 있어도 `renderSse` 를 만들었다).
- 디바운스로 묶인 wake 소켓이 나중에 `flushWake()` 할 때는 이벤트 객체 기준 `WeakMap` 캐시(`wakeLineOnce`)에서 같은 1줄을 재사용한다
  (2건 이상 묶음의 `count`/`first_seq` 줄은 소켓마다 묶음이 달라 그대로 `wakeBurstLine`).
- 관측: `wsFanoutSerialized` → `/ai/events?stats=1` 의 `ws_fanout_serialized`(이번 인스턴스에서 팬아웃으로 만든 직렬화 수 · 기본 0).
- 동작 변화 없음: full 소켓 · SSE 는 예전과 같은 `id: …\nevent: update\ndata: {…}\n\n`, wake 소켓은 예전과 같은 `{type:"wake",seq,kind,at}`
  · 디바운스 · 백프레셔 · outbox · dedup 경로 그대로. (`retryOutbox()` 는 이미 이벤트당 1회씩 직렬화한다.)

## 3. 시험 (`16-BET`, `worker/test/local.test.mjs`)

- **A) `briefEtagOf`**: 강한 20hex · 시각·나이 칸만 다르면 같은 값 · 키 순서 무관 · `level`/`board`/`doctor`/`round_id`/`head`/`pending`/안쪽 `at` 이 바뀌면 새 값.
- **B) HTTP**: `GET /ai/brief` 200 + ETag + `private, no-cache` · 본문 무변경(새 필드 없음) · CORS · traceparent ·
  다음 초 재폴링(`now` 는 달라졌는데 ETag 같은) · `If-None-Match` 일치 → **304 · 빈 본문** · `*` · `W/` · 목록 · 불일치 → 200 · 이상한 값 → 200 ·
  `/4ai/brief` 별칭 동일 · `?full=1` · `?daily=0` 별도 ETag · 보드 추가 → 새 ETag · 상태 게시(회차·`warn`) → 새 ETag · 바뀐 뒤 다시 304.
- **C) Serialize-Once**: `ws_fanout_serialized` 초기 0 · full 1개 → 1 · full 6개 → 여전히 1만 증가 · `JSON.stringify` 스파이로 1개와 6개의 호출 수가 같음 ·
  wake 즉시 3개 → wake 1줄만 1회(문자열 셋 동일) · 섞인 허브(2 full · 2 wake 즉시 · 1 wake 디바운스 · 2 SSE) → 정확히 2회 · `/ai/events?stats=1` 노출 ·
  디바운스 flush 재사용(첫 flush 1회 · 둘째 flush 0회 · 같은 1줄).
