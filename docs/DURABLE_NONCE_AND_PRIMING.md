# 영속 HMAC nonce · 콜드 스타트 singleflight · SSE priming (PR #92, 2026-12-30)

이 문서는 PR #92 가 얹은 네 가지를 정리한다. 넷 다 **기본값이 기존 동작 100% 그대로**이고,
켜져 있을 때만(또는 새 필드만) 달라진다.

| 항목 | 무엇이 달라졌나 | 기존 클라이언트 영향 |
| --- | --- | --- |
| A. 영속 HMAC nonce | 서명 검증을 통과한 nonce 를 EVENTS DO 저장소(`ev:nonces`)에 기록 | 없음(응답·헤더 동일) |
| B. `ensureLoaded()` singleflight | 콜드 스타트 저장소 읽기가 한 번만, 동시 호출은 같은 Promise | 없음(내부) |
| C. SSE priming | 스트림 맨 앞에 `retry: 3000` + `: cursor=<n>` 주석 | 없음(SSE 주석은 표준상 무시) |
| D. 관측 필드 | `/ai/events?stats=1` 에 세 칸 추가 | 없음(칸만 늘어남) |

---

## A. 영속 HMAC nonce — replay 창을 hibernation 너머로

### 문제
`hmacNonceCache = createNonceCache(2048)` 는 **워커 isolate 메모리**에만 있다.
DO 와 무관하게 워커 isolate 가 재시작·축출되면 캐시가 비고, 그 순간 같은 봉투(같은 `ts`·`nonce`)를
다시 보내면 시각 창(기본 10초) 안에서는 replay 로 잡히지 않는다.

### 해결
- `createDurableNonceStore(storage, { max })` — `ev:nonces` 한 키에 `{v:1, items:[[nonce, expMs], …]}` 로 담는 bounded 저장소.
  - 상한 **256**(`EVENTS_DURABLE_NONCE_MAX` 로 1~4096 조정) · 넘으면 가장 오래 들어온 것부터 버린다.
  - TTL: `use()` 때마다 만료분 정리 + 기존 조건부 `alarm()` 에 만료 청소를 태운다 → **새 타이머 0개**(DO hibernation 보존).
  - `load()` 는 singleflight — 동시에 여러 요청이 깨워도 저장소 읽기는 한 번.
- `FleetEventHub` 에 내부 끝점 `POST /nonce` 를 두고, 워커의 `hmacGuard()` 가 서명이 **맞은 뒤에만** nonce 를 claim 한다.
  - 판정은 DO 단일 스레드 안에서 원자적 — 같은 nonce 두 요청이 동시에 와도 하나만 통과한다.
  - 처음 보는 nonce → `{ok:true, nonce_count, max}` · 이미 살아 있는 nonce → `409 hmac_replay`.
- `EVENTS` 바인딩이 없거나 DO 가 응답하지 않으면 **기존 메모리 캐시(`hmacNonceCache`)로 fallback** — 예전과 같은 판정.

### 바뀌지 않은 것
- `verifyHmacEnvelope({... nonces })` 인터페이스 그대로(순수 헬퍼 시험은 예전 그대로 돈다).
- 서명 형식·canonical 문자열·창(`HMAC_WINDOW_S`)·`kid` 회전·`HMAC_REQUIRED` 동작 그대로.
- HMAC 은 여전히 **opt-in**(헤더 없고 `HMAC_REQUIRED` 아니면 아무 일도 하지 않는다).

### 만료 청소
```
alarm() → ① pruneDurableNonces()   (만료 nonce 정리 · 지운 게 있을 때만 저장소 쓰기 1회)
         → ② outbox 재시도(기존 로직 그대로)
```
nonce 만료(≈12초)가 outbox 재시도 주기(15초~)보다 짧아, 알람이 도는 김에 같이 정리된다.
알람이 아예 없어도 `use()` 가 매번 만료분을 지우고 상한(256)으로 잘리므로 저장소는 무한히 자라지 않는다.

## B. `ensureLoaded()` singleflight

```js
async ensureLoaded() {
  if (this.loaded) return;
  if (this.loadPromise) { this.singleflightCoalesced++; return this.loadPromise; }
  this.loadPromise = this.loadFromStorage().then(() => { this.loaded = true; })
    .catch(() => {})                     // 일시 오류 — 이번 호출은 빈 상태로, 다음 호출이 재시도
    .finally(() => { this.loadPromise = null; });
  return this.loadPromise;
}
```
- DO 가 깨어난 직후 `HTTP /publish` · `GET /stats` · WS `webSocketMessage` · `alarm()` 이 동시에 들어와도
  저장소 읽기(`ev:state` · `ev:outbox`)는 **한 번**이다.
- 과거에는 첫 줄에서 `loaded = true` 를 먼저 세워, 저장소 읽기가 실패해도 다시 시도하지 않았다.
  지금은 실패하면 `loaded` 를 세우지 않으므로 다음 호출이 재시도한다(응답은 500 이 아니라 빈 상태로 진행 — 기존처럼 푸시를 막지 않는다).
- `kvCacheEnv()` 의 요청 단위 핫키 로더도 감사 결과 이미 같은 singleflight(`loading` 공유 + `finally` 해제)였다. 주석으로 못박아 둔다.

## C. SSE priming — 첫 바이트부터 유효 커서

레거시 SSE(`GET /ai/events`) 스트림은 이제 이 순서로 시작한다.

```
retry: 3000

: cursor=1798623342975

event: hello
data: {...}
```

- `retry: 3000` — 재연결 간격 표준 힌트(예전과 같은 값, 위치만 맨 앞 고정).
- `: cursor=<n>` — **SSE 주석 줄**. 표준 EventSource 파서는 `:` 로 시작하는 줄을 무시하므로 기존 클라이언트는 아무 영향이 없고,
  직접 파싱하는 클라이언트(뮤즈 VM·오라클 수신기)는 첫 바이트에서 "지금 최신 seq" 를 얻어 재연결 시 `Last-Event-ID` 로 그대로 쓸 수 있다.
- 값을 정확히 하려고 `stream()` 이 `ensureLoaded()` 를 먼저 기다린다(콜드 스타트에서도 0 이 아닌 실제 커서).
- `id:` 는 붙이지 않는다 — 커서를 거짓으로 전진시키지 않기 위해서다.

## D. `/ai/events?stats=1` 관측 필드

| 필드 | 뜻 |
| --- | --- |
| `ws_durable_nonces` | 영속 nonce 저장소에 **지금 살아 있는**(만료 전) 건수 |
| `ws_nonce_replays` | 이번 isolate 에서 영속 저장소가 replay 로 거절한 횟수 |
| `ws_singleflight_coalesced` | 이번 isolate 에서 `ensureLoaded()` 에 합쳐진(기다린) 동시 콜드 스타트 호출 수 |

기존 칸(`ws_clients` · `ws_unsynced` · `ws_dlq_count` · `ws_outbox_pending` …)은 한 글자도 바뀌지 않았다.

## 운영 메모
- `ws_durable_nonces` 는 HMAC 을 쓰는 만큼만 늘어난다(HMAC 미사용이면 0).
- `ws_nonce_replays` 가 갑자기 늘면: 같은 봉투를 재전송하는 클라이언트(재시도 로직)이거나 replay 시도다. 401 `hmac_replay` 로그와 같이 본다.
- `ws_singleflight_coalesced` 가 크면 콜드 스타트 순간에 요청이 몰린 것이다 — 정상 동작이며 저장소 읽기는 1회로 접혔다.

## 시험
`node worker/test/local.test.mjs` — PR #92 블록(23)에서 28건:
저장소 상한·TTL·복원·깨진 항목 무시·load singleflight(3회→get 1회), DO `/nonce`(200/409/400/405/413 · 인스턴스 교체 뒤 replay 유지),
`alarm()` 만료 청소(살아 있는 nonce 보존), `ensureLoaded` 동시 5호출 → `ev:state` 1회 · 합쳐짐 4 · 실패 뒤 재시도 복원,
SSE priming 순서(`retry` → `: cursor=` → `hello`), 워커 `hmacGuard` 영속 경로(200 → 401 hmac_replay · `ev:nonces` 기록 · 새 nonce 200 · DO 없을 때 메모리 fallback),
`/ai/events?stats=1` 새 칸 + 기존 칸 유지.
