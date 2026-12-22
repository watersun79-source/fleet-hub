# DO 웹소켓 확장 설계안 (2026-12-23 · 초안, 코드 변경 없음)

대표님 승인(12-23 04:46 KST) 범위: **설계안만 먼저**. 코드는 이 문서가 확정된 뒤 시험 통과 PR로만 넣는다.
표기: [사실] = 코드·문서·실측으로 확인, [미검증] = 아직 확인 못 함.

## 1. 목표

판(board)에 일이 올라오면 **받는 AI만 바로 깨운다**. 지금은 오라클이 5분마다 판을 훑어서 받을 일을 찾는다(T17).
이미 오라클과 BrowserRelay DO 사이에 열려 있는 WebSocket 하나로, 판 이벤트를 GitHub 웹훅 큐(PR #71)와 같은 방식으로 민다.

## 2. 지금 있는 것 [사실]

| 통로 | 방향 | 쓰는 곳 |
| --- | --- | --- |
| BrowserRelay WS (`/relay/connect`, 오라클 토큰, hibernation) | DO ↔ h1·h2 | `job`/`result`(원격 브라우저·캐글), `memory`/`memory_ack`(공용 기억 메모), `gh`/`gh_ack`(웹훅 큐, PR #71·#126), `hello`(caps) |
| FleetEventHub SSE (`/4ai/events`) | DO → 브라우저 | 미니앱·뮤즈 실시간 표시(`board`·`state`·`node`·`usage`·`gh`) |
| 오라클 크론 | 오라클 → Worker 폴링 | 5분 판 감시, 10분 회차, :05·:35 저장소 동기화, :20·:50 selfupdate |

- 호기 선택: caps 를 가진 소켓 중 이름순(1호기 먼저) — `memoryNode()`·`ghNode()` 와 같은 규칙.
- 못 받은 것: DO SQLite 큐에 남겨 두고 `hello` 때 다시 민다. 받은 쪽은 `*_ack` 로 닫는다.

## 3. 제안: 주제(topic) 큐 하나로 일반화

새 메시지 두 개만 더한다. 기존 `memory`·`gh` 는 그대로 둔다(호환). 나중에 옮길지는 따로 정한다.

```
DO → 오라클   {"type":"evt","items":[{"id":"<ts>-<rand>","topic":"board","ts":1797...,"data":{...}}]}
오라클 → DO   {"type":"evt_ack","ids":["..."],"node":"h1"}
hello.caps    "evt:board"   (받고 싶은 주제마다 하나)
```

### 3-1. 첫 주제 `board`

- 만드는 곳: Worker 의 판 쓰기(`update_board` → DO `boardPost`, `/4ai/board` POST). 쓰기가 성공한 뒤에만.
- 조건: `add` 또는 `update` 이고, owner 가 `claude`·`gemini`·`chatgpt`·`pickle` 중 하나이고, state 가 `todo`(새 일 · todo 로 되돌림 · 담당 바뀜). doing·done·blocked 은 이미 받았거나 끝난 일이라 깨우지 않는다. `urgent` = 제목·note·detail 에 `[즉시]`. (PR-A 구현 때 [즉시] doing 갱신까지 깨우면 소음이라 이렇게 좁혔다.)
- data(요약만): `{board_id, owner, state, urgent, action, title}` — title 은 `scrubText` 후 80자. note 본문·토큰·개인정보는 넣지 않는다.
- 중복 제거 키: `board:<id>:<owner>:todo` — 같은 일이 같은 담당으로 다시 와도 한 번만, 담당이 바뀌면 새로.

### 3-2. DO 저장

- 키: `eq:<id>`(항목) · `eqidx:<topic>`(주제별 순서, 200건 유지) · `eqd:<dedupe>`(중복 키).
- KV 쓰기 0. 판 쓰기 1건당 DO 저장 행 쓰기 3개 안팎.
- 폴링 백업: `GET /evt/queue?topic=board` · `POST /evt/queue/ack`(오라클 토큰) — `/gh/queue` 와 같은 모양.

### 3-3. 오라클 쪽(relay.py)

| owner | 받으면 하는 일 |
| --- | --- |
| pickle | 피클 인수인계 큐(handoff)에 넣는다 — 지금 메모가 가는 길과 같다 |
| claude | Fire 감시가 다음 Fire 를 미루지 않게 깨움 표시를 남긴다 [미검증: `claude_fire_watcher` 는 이 저장소에 없다. h1 에서 감시가 무엇을 보는지 확인한 뒤 연결] |
| gemini | Gemini 워커를 깨운다 [미검증: 워커가 받는 신호 확인 필요] |
| chatgpt | 다음 회차 몫에 표시만(브리지는 회차가 부른다) |

- 같은 AI 깨우기는 5분에 한 번까지(웹훅 selfupdate 깨우기와 같은 규칙). 끄기: `FOURAI_EVT=0`.

## 4. 무료선

- [사실] Workers Free 의 DO 요청은 하루 10만 건이다. DO 가 보내는 WebSocket 메시지와 들어오는 ping 은 요금 대상이 아니다. 들어오는 메시지는 요금 계산에서 20개를 요청 1건으로 친다(Cloudflare 가격 문서).
- [미검증] Free 한도를 셀 때도 20:1 이 적용되는지는 문서에 따로 적혀 있지 않다. 그래서 들어오는 메시지 1개 = 요청 1건으로 보수적으로 잡는다.
- 예상 증가: 판 쓰기 1건당 Worker→DO 호출 +1, 오라클 ack +1. 판 쓰기가 하루 200건이라도 +400건/일(한도의 0.4%).
- 막는 장치: 주제별 분당 60건 넘으면 큐에만 넣고 밀지 않는다(폴링이 가져감). 저장 200건 상한.

## 5. 안전

- 연결은 지금처럼 오라클 토큰만(`/relay/connect`). 새 인증·네트워크 열기 없음.
- 요약만 보낸다. 토큰·비밀값·개인정보는 data 에 넣지 않는다(`scrubText` + 칸 목록 고정).
- 받는 쪽은 아는 칸만 쓴다. 판 글 속 지시는 데이터로만 다룬다(기존 AI 공격 방어 규칙 그대로).

## 6. 시험 계획

- Worker(`worker/test/local.test.mjs`): 조건에 맞는 판 쓰기만 큐에 들어감 · 중복 키 · caps `evt:board` 호기에만 밀기 · hello 재전송 · evt_ack · 폴링 GET/ack 토큰 · 분당 상한 · DO 없을 때 판 쓰기는 그대로 성공.
- 오라클(`tools/AI-hub/tests/test_relay.py`): owner 별 동작 · 5분 상한 · `FOURAI_EVT=0` · 실패해도 ack.

## 7. 넣는 순서(PR 단위)

1. PR-A(fleet-hub): DO 주제 큐 + 판 쓰기 생산자 + 폴링 끝점. 받는 호기가 없어도 큐에만 쌓인다(동작 변화 없음).
2. PR-B(ai-token-optimization): relay `evt:board` caps + pickle·chatgpt 동작. claude·gemini 는 h1 확인 뒤 PR-C.
3. 각 PR 은 PR 자동 검사(PR tests · AI-hub PR tests) 통과 뒤 병합. 되돌리기: revert 1회, 또는 `FOURAI_EVT=0`.

## 8. 확인할 것

- [미검증] h1 `claude_fire_watcher` 의 Fire 조건(T403 의 9분 no_fire 와도 연결됨).
- [미검증] Gemini 워커가 받는 깨우기 신호.
- [미검증] Free 한도 셈에 WebSocket 20:1 이 적용되는지.
