# FleetEventHub — 선택적 publish 멱등성(`idempotency_key`) (2026-12-30)

Agent Event Protocol(AEP-0003) 의 버퍼 입장 중복 제거 규칙을 `FleetEventHub` 에 **100% 옵트인 · 하위 호환**으로 얹는다.
`idempotency_key` 가 **비어 있지 않은 문자열**일 때만 동작하고, 없거나 비문자열/빈 문자열이면 예전과 똑같다.

## 1. 계약

- 이벤트 본문 최상위에 `idempotency_key`(문자열)와 선택 `source`(문자열)를 실어 publish 한다.
- 정규화 키 `dedupKey` = `source` 가 있으면 `${source}:${idempotency_key}`, 없으면 `idempotency_key`.
  앞뒤 공백은 trim, `source` 는 32자 · 합친 키는 128자 상한으로 자른다.
- 같은 `dedupKey` 가 이미 고리에 있으면 **아무것도 하지 않고**(새 `n` 미할당 · `recent` 미추가 · wake 큐 없음 · WS/SSE fan-out 없음)
  `{ ok: true, duplicate: true, n: <처음 받은 seq> }` 를 돌려준다.
- 처음 보는 키면 정상 publish 후 `dedupKey -> n` 을 기록한다.
- 같은 키라도 `source` 가 다르면 다른 이벤트다.

## 2. 고리(ring)

- `Map` 삽입 순서 기반 FIFO, 상한 `EVENTS_DEDUP_MAX = 128` (`env.EVENTS_DEDUP_MAX` 로 1~1024 조정).
- 상한을 넘으면 가장 오래된 키부터 밀려난다. 밀려난 키는 다시 중복으로 접히지 않는다(새 이벤트로 받는다).
- 별도 DO 저장 키는 없다 — `idempotency_key`·`source` 가 실린 이벤트는 기존 `ev:state` 의 `recent` 에 그대로 저장되고,
  `ensureLoaded()` 가 `recent` 에서 고리를 다시 채운다(hibernation 뒤에도 최근 32건 범위에서 복원 · 저장 비용 0 · 스키마 변화 0).

## 3. `/stats` (`/ai/events?stats=1`) 새 칸

기존 칸은 그대로이고 두 칸을 더한다.

| 칸 | 타입 | 뜻 |
| --- | --- | --- |
| `ws_dedup_hits` | 정수 | 이번 DO 인스턴스에서 중복으로 접은 publish 수(기본 0) |
| `ws_dedup_size` | 정수 | 지금 dedup 고리 크기(≤ `EVENTS_DEDUP_MAX`) |

## 4. 예시

```json
POST /publish  {"type":"note","source":"hub","idempotency_key":"evt-42","text":"..."}
→ {"ok":true,"id":1767... ,"clients":0,"ws":3}

POST /publish  {"type":"note","source":"hub","idempotency_key":"evt-42","text":"..."}
→ {"ok":true,"duplicate":true,"n":1767...}
```

## 5. 하위 호환

- `idempotency_key` 를 모르는 클라이언트·기존 publish 호출자는 동작·응답·저장 모양이 이전과 같다.
- 중복 응답의 `duplicate:true` 는 새 필드다 — 기존 `ok`·`id`(첫 publish) 응답은 그대로다.
