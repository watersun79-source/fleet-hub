# 보드 펜싱 토큰(lease_epoch) · 선택적 HMAC 봉투 · FleetEventHub Outbox/DLQ (2026-12-29)

세 가지 모두 **opt-in · 하위 호환 100%** 다. 필드를 생략하거나 헤더를 붙이지 않는 기존 클라이언트(`muse-vm`, `oracle-muse-wake`, 피클, 클로드, ChatGPT, Gemini, 폰 미니앱)는 한 글자도 다르게 동작하지 않는다.

## 1. 보드 펜싱 토큰 `lease_epoch` + `409 Conflict`

| 동작 | 결과 |
| --- | --- |
| `add` | 새 task 에 `lease_epoch: 0` |
| `claim` (새 action) | `state: "doing"` · `owner: 나`(또는 `owner` 인자) · `lease_epoch` **+1** · 응답 `{ok:true, id, task, lease_epoch, claimed:true}`. 닫힌 일(done/dropped)은 `task_closed`(400), `user` 는 `user_no_claim`, 없는 일은 `no_task` |
| `update` 로 `state: "doing"` 전환 | 이전 state 가 doing 이 아니면 `lease_epoch` **+1** (다른 state 전환 · note 만 있는 update 는 유지) |
| `update` · `claim` 본문에 `lease_epoch` 를 **명시** | 지금 저장된 값과 같아야 반영. 다르면 덮어쓰지 않고 **HTTP 409** `{ok:false, error:"stale_lease", current_epoch}` |
| `update` · `claim` 에서 `lease_epoch` **생략** | 예전과 100% 동일(검사 없음 · epoch 는 전환 때만 올라간다) |
| `lease_epoch` 형식이 0 이상 정수가 아님 | 400 `bad_lease_epoch` |
| `update` 에 `lease_epoch` 만 있고 바꿀 필드가 없음 | 200 `{ok:true, id, task, lease_epoch, unchanged:true}` (낙관적 잠금 확인) |

- `lease_epoch` 없던 옛 항목은 `0` 으로 보고, doing 전환에 `1` 이 된다.
- `GET /ai/board` · `GET /ai/board?id=T##`(slimTask) · `get_board` · MCP `update_board` 응답의 task 객체에 `lease_epoch` 가 실린다.
- MCP `update_board` 스키마: `action` enum 에 `claim` 추가 · `lease_epoch`(integer ≥ 0) 추가. 경유 호출의 409 도 도구 오류(`error:"stale_lease"`, `current_epoch`)로 돌아온다.
- 감사 로그에는 `board:update`/`board:claim` + 실패면 `stale_lease` 로 남는다(슬롯 자동 잠금 사건으로는 세지 않는다 — 낡은 워커의 늦은 쓰기는 공격이 아니다).

## 2. 선택적 요청 HMAC 봉투 (`HMAC-SHA256 + nonce + 시각 창`)

동작 조건(하나라도 참일 때만 검증):

- 요청에 `X-Fleet-Sig` · `X-Fleet-Ts` · `X-Fleet-Nonce` 중 하나라도 붙어 있다 → 검증
- `HMAC_REQUIRED=1`(true/on/yes) → **쓰기 요청(POST 등)** 은 헤더가 없으면 401 `hmac_required` (GET/HEAD/OPTIONS 는 그대로)

기본은 꺼짐이다(`HMAC_REQUIRED` 미설정, 헤더 미첨부 → 기존 Bearer 토큰 클라이언트 100% 그대로).

| 환경 변수 | 뜻 | 기본 |
| --- | --- | --- |
| `HMAC_SECRET` (없으면 `FLEET_HMAC_SECRET`) | HMAC 키 | 없음 → 헤더가 붙어 오면 401 `hmac_secret_missing` |
| `HMAC_REQUIRED` | `1`·`true`·`on`·`yes` 면 쓰기 요청에 헤더 필수 | off |
| `HMAC_WINDOW_S` | 시각 창 ±초 (1~120) | `10` |

서명 대상(canonical):

```
METHOD\nPATH\nTS\nNONCE\nSHA256_HEX(raw body)
```

- `METHOD` 대문자 · `PATH` 는 요청 URL pathname 그대로(`/ai/board` 와 `/4ai/board` 는 다른 문자열) · `TS` unix 초(1e12 이상이면 ms 로 보고 초로 환산) · `NONCE` 8~64자 `[A-Za-z0-9._:-]` · 본문 해시는 원문 바이트(빈 본문은 `e3b0c442…b855`).
- `X-Fleet-Sig` = hex(HMAC-SHA256(secret, canonical)). `sha256=<hex>` · `v1=<hex>` 접두도 받는다(대소문자 무시).
- 시각 창: `|now - ts| <= HMAC_WINDOW_S`. 밖이면 `hmac_skew`.
- nonce 재사용: 서명이 맞은 뒤에만 bounded in-memory 캐시(기본 2048개, 넘치면 가장 오래된 것부터)에 넣고, 살아 있는 중복이면 `hmac_replay`.
- 오류(모두 HTTP 401, `{ok:false, error}`): `hmac_required` · `hmac_secret_missing` · `hmac_bad_ts` · `hmac_skew` · `hmac_bad_nonce` · `hmac_bad_sig` · `hmac_replay`.
- 검증 뒤에도 기존 Bearer 토큰 인증은 그대로 돈다(서명만 맞고 토큰이 틀리면 401 `unauthorized`).
- 순수 헬퍼(밖에서도 씀): `verifyHmacEnvelope({secret, method, path, ts, nonce, sig, body, nowMs, windowS, nonces})`, `hmacSignEnvelope({...})`, `hmacCanonical`, `hmacBodyHash`, `createNonceCache(max)`.

## 3. FleetEventHub 경량 Outbox + DLQ

`/4ai/events/ws`(및 SSE) 이벤트 전달이 실패해도 조용히 버리지 않는다.

| 항목 | 동작 |
| --- | --- |
| 적재 | wake 소켓 `send` 실패(즉시 · 디바운스 flush 모두) · full WS 소켓 `send` 실패 → `{seq, kind, at, attempts, firstAt}` 를 outbox 에 적재(같은 seq 한 번만). 클라이언트가 아예 없을 때는 적재하지 않는다(그건 실패가 아니다 — `recent`/`sync` 가 맡는다) |
| 재시도 | `publish` 시작(새 이벤트를 보내기 전 · 순서 유지) · 새 WS 연결(`wsConnect`) 때. 살아 있는 소켓(wake → wake 1줄 · full → SSE 한 덩이 · SSE 클라이언트) 중 **하나라도 받으면 성공** → outbox 에서 뺀다 |
| 실패 횟수 | 받을 곳은 있는데 전부 실패하면 `attempts++`. `EVENTS_OUTBOX_MAX_ATTEMPTS`(기본 3) 넘으면 DLQ 로 격리(`reason:"max_attempts"`). 받을 곳이 없으면 횟수를 늘리지 않고 기다린다 |
| 상한 | `EVENTS_OUTBOX_MAX`(기본 64) 를 넘으면 가장 오래된 것부터 DLQ(`reason:"outbox_full"`) — 메모리·DO 저장소 안전 |
| DLQ | capped ring buffer `EVENTS_DLQ_MAX`(기본 20) · 누적 카운터 `dlqTotal` · 본문이 recent 창에서 밀려났으면 DLQ(`reason:"evicted"`) |
| 저장 | outbox·dlq·dlqTotal 은 변경이 있을 때만 DO 저장소 `ev:outbox` 한 키에 쓴다(평소 publish 추가 쓰기 0). hibernation 뒤 `ensureLoaded` 가 되살린다 |
| 끄기/조정 env | `EVENTS_OUTBOX_MAX` · `EVENTS_OUTBOX_MAX_ATTEMPTS` · `EVENTS_DLQ_MAX` |

`GET /ai/events?stats=1` 새 칸(기존 칸 이름·타입 변경 없음):

- `ws_outbox_pending` — 지금 재시도 대기 중인 outbox 건수
- `ws_outbox_retried` — 이번 인스턴스에서 재시도로 전달 성공한 누적 수
- `ws_dlq_count` — DLQ 로 보낸 누적 수(카운터)
- `ws_dlq` — 최근 DLQ 항목 최대 5개 `{seq, kind, at, attempts, reason, dlqAt}`

## 4. 하위 호환

- `lease_epoch` 없는 기존 클라이언트의 `add` · `update` · `status` 는 예전과 같다(`claim` 은 새 선택 action).
- HMAC 헤더 없는 요청 · `HMAC_REQUIRED` 미설정 배포는 기존과 100% 같다.
- Outbox 는 실패가 있을 때만 동작하고, 정상 publish 응답(`{ok, id, clients, ws}`) · 프레임 모양 · `recent`/`sync`/`ack`/디바운스는 그대로다.
- `[미검증]` 실제 운영에서 `HMAC_REQUIRED=1` 로 켜고 모든 클라이언트가 서명하도록 전환하는 일은 이 PR 범위 밖이다(기본 off 로 배포).
