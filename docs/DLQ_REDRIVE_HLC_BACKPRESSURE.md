# FleetEventHub — DLQ 안전 재전송(Redrive) · HLC · 백프레셔 (2026-12-30)

세 가지 모두 **옵트인 · 하위 호환 100%** 다. 기능을 안 쓰는 기존 이벤트·클라이언트·런타임은 PR #89 와 한 글자도 다르지 않다.

## 1. DLQ SHA-256 체크섬 · Poison-Pill · `POST /ai/events/dlq/replay`

### DLQ 항목에 붙는 새 칸
항목이 DLQ 로 들어갈 때(`dlqPush` → `outbox_full` · `evicted` · `max_attempts`) 본문(payload, `n` 제외)을 함께 보관하고 다음을 붙인다.

| 칸 | 타입 | 뜻 |
| --- | --- | --- |
| `payload` | 객체 | 이벤트 본문 원문(`n` 제외 · `idempotency_key` 포함 · 8 KiB 상한) |
| `payload_checksum` | 문자열/null | `SHA-256(canonicalJson(payload))` 64 hex — 키를 정렬한 결정적 JSON 기준 |
| `payload_bytes` | 정수/null | 정규 JSON 글자수 |
| `poison_pill` | 불리언 | `true` = 본문 없음/깨짐 · 재시도 소진(`max_attempts`) · 명시적 fatal |
| `id` | 문자열? | payload 에 `id` 가 있으면 그 값(단건 재전송 조회 키로 같이 받는다) |

- `outbox_full` 처럼 복구 가능한 격리는 `poison_pill: false`, 재시도 소진(`max_attempts`)·손상은 `true`.
- `GET /ai/events?stats=1` 의 `ws_dlq`(최근 5건)는 기존 칸 그대로 + `payload_checksum` · `poison_pill` · `payload_bytes` 만 싣는다(payload 원문은 응답에서 뺀다).
- 새 통계 칸: `ws_dlq_poison_count`(지금 DLQ 안의 poison 항목 수) · `ws_dlq_replayed`(누적 재전송 수 · `ev:outbox` 에 저장).

### `POST /ai/events/dlq/replay` (별칭 `/4ai/events/dlq/replay`)
인증은 다른 쓰기 끝점과 같은 `Authorization: Bearer <HUB_TOKEN 또는 슬롯 토큰>`. 없으면 401.

```json
{"id":"<seq 또는 이벤트 id>"}                    // 단건
{"all":true}                                      // 일괄(상한 EVENTS_DLQ_REPLAY_MAX · 기본 20, {"max":N} 로 조정)
{"id":"...","allow_poison":true}                  // poison-pill 명시 허용
```

| 상태 | `error` | 언제 |
| --- | --- | --- |
| 200 | — | 재전송 완료 (`replayed:{seq,new_seq,poison_pill,idempotency_key}` · 일괄이면 `replayed[]`·`skipped[]`) |
| 400 | `id_required` | `id` 도 `all:true` 도 없음 |
| 401 | `unauthorized` | 토큰 없음/틀림 |
| 404 | `dlq_entry_not_found` | 그 id 없음 |
| 409 | `poison_pill` | `poison_pill:true` 인데 `allow_poison:true` 가 없음 |
| 422 | `corrupt_dlq_entry` | **fail-closed** — 본문이 없거나 SHA-256 이 다름. 절대 재전송하지 않는다 |

일괄(`all:true`)은 손상 항목을 `skipped:[{seq, reason:"corrupt_dlq_entry"}]` 로 건너뛰고, 상한을 넘은 항목은 `cap_reached`,
poison 은 `allow_poison` 이 없으면 `poison_pill` 로 건너뛴다. 손상 항목은 DLQ 에 남고 어떤 경우에도 재전송되지 않는다.

### 재전송 동작
- 새 `seq` 로 `publish(ev, {replay:true})` — 원래 `idempotency_key` 를 그대로 실어 보낸다. 재전송 자체는 dedup 검사를 한 번 건너뛰고(이미 고리에 있는 키라서), 고리에는 새 `seq` 로 남는다. 이후 같은 키의 publish 는 계속 `duplicate:true` 로 접혀 이중 반영을 막는다(PR #88).
- 받는 곳이 없거나 전송이 실패하면 outbox 에 `alarmTries:0` · `attempts:0` 으로 다시 넣고 조건부 Outbox 알람을 무장한다(PR #89).

## 2. 선택적 HLC (Hybrid Logical Clock)

- 이벤트 최상위에 `hlc: { physical: 정수>=0(ms), logical: 정수>=0, node_id?: 문자열 }` 이 있으면 검증한다. **없으면 PR #89 와 100% 같다.**
- `physical > now + MAX_HLC_FUTURE_SKEW_MS`(기본 120000ms · `env.MAX_HLC_FUTURE_SKEW_MS`) → `POST /publish` **HTTP 400 `{error:"hlc_future_skew"}`**, 이벤트는 저장·방송되지 않는다.
- 모양이 틀리면 HTTP 400 `{error:"hlc_invalid"}`.
- 통과한 hlc 는 정규화(`physical`·`logical`·`node_id` 만, `node_id` 64자 상한)되어 저장 이벤트(`recent`·`ev:state`)와 broadcast payload(SSE `data:` · wake 줄)에 그대로 실린다. hlc 가 없으면 wake 줄 모양도 예전 그대로다.
- 내보내는 순수 함수: `validateHlc(hlc, nowMs?, maxSkewMs?)` · `hlcCompare(a,b)`(physical→logical→node_id · -1/0/1) · `hlcMerge(a,b)`(사전식 최대 · 교환·결합·멱등) · `canonicalJson(v)` · `sha256HexSync(s)` · `MAX_HLC_FUTURE_SKEW_MS`.

## 3. 선택적 `ws.bufferedAmount` 백프레셔 가드

- live fan-out(publish · wake 디바운스 flush · outbox 재시도)에서 `typeof ws.bufferedAmount === "number"` 이고
  `ws.bufferedAmount > WS_BACKPRESSURE_HIGH_WATER`(기본 `4 * 1024 * 1024` = 4 MiB · `env.WS_BACKPRESSURE_HIGH_WATER`) 이면
  그 피어에게 지금 보내지 않고 이벤트를 `outbox` 에 미룬다(`reason:"backpressure"`). 소켓은 닫지 않는다.
- 128MB isolate OOM 으로 `1006` 이 나기 전에 전송 대기열을 outbox 로 돌리는 것 — outbox 알람(PR #89)이 다시 시도한다.
- `ws.bufferedAmount` 가 `undefined` 인 런타임·목은 동작이 100% 같다. 경계값(== 상한)은 정상 전송.
- `GET /ai/events?stats=1` 새 칸: `ws_backpressure_deferred`(이번 인스턴스에서 미룬 전송 수 · 0 에서 시작).

## 4. 검증

```
node --check worker/src/index.js
node worker/test/local.test.mjs        # 1103 passed, 0 failed
python3 deploy/test_cf_deploy.py
```
