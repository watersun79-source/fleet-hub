# In-isolate 마이크로 캐시 + 304 fast-path (PR #110, 2027-01-01 · PR #111 · PR #112 L2 확장 · PR #113 isolate_id 관측)

`/ai/brief` · `/ai/board`(+ 별칭 `/4ai/*`)의 ETag 재검증이 **매번** `buildBrief` / `buildBoard` 로
KV · DO 를 다시 읽고 JSON 을 다시 조립해 `dur=88~109ms` 가 걸렸다(Muse `T645` 실측).
같은 isolate 안에서 아주 짧은 TTL 동안 `{ etag, jsonText }` 사본을 들고 있다가,
재검증 · 반복 읽기를 조립 없이 즉답한다.

참고: `dmytri/cacheplank`(`aeba7a0`) — 사본 지문이 살아 있고 그대로면 다시 만들기 전에 `If-None-Match` → `304`.
`pi-base/web` PR #254(`7fb32e8`) — 엄격 TTL + 작은 항목 상한 + 쓰기 시 즉시 무효화하는 isolate `Map` 캐시.

## 붙는 헤더 (캐시 사본을 내줄 때만)

| 상황 | 상태 | `Server-Timing` | `X-Cache-Status` |
| --- | --- | --- | --- |
| 사본 있음 · `If-None-Match` 일치 | `304` (0B) | `hub-etag;desc="revalidated-fast";dur=<ms>` | `REVALIDATED` |
| 사본 있음 · 그 밖의 GET | `200` (사본 JSON 그대로) | `hub-etag;desc="hit";dur=<ms>` | `HIT` |
| 사본 있음 · HEAD | `200` 빈 본문 / `304` 빈 본문 | 위와 같음 (`hit` · `revalidated-fast`) | 위와 같음 |

- 사본이 없거나 TTL 이 지났으면 **예전 그대로** `build*` → `MISS` / `REVALIDATED` (PR #108 · #109 헤더·본문 불변).
- `vary: Accept-Encoding` · `cache-control: private, no-cache` · `etag` · `content-type` · CORS 노출 5종(`x-hub-isolate` 포함 · PR #113) · `traceparent` 는
  MISS 경로와 100% 같다.

## 안전 규칙

- **같은 isolate 쓰기 = 즉시 무효화.** `kvWrite`(KV `put`/`delete` · DO 고정 쓰기)와 `boardWrite`(판 글 성공)가
  `invalidateMicroCache()` 를 그 자리에서 부른다. 같은 isolate 안에서는 낡은 사본을 절대 내주지 않는다.
- **조립 중 쓰기 경합.** 빌드를 시작할 때의 세대(`microCacheGen`)와 저장 시점 세대가 다르면 그 결과는 버린다.
- **다른 isolate 쓰기.** TTL(기본 `3000ms`, `env.MICRO_CACHE_TTL_MS` 로 `0..10000ms`) 만큼 늦게 보일 수 있다 — 그래서 짧게 묶는다.
- **저장소 쓰기 0 · 타이머 0 · 배경 작업 0.** 항목 상한 `8` (FIFO 로 가장 오래된 것부터 버림).
- **canonical 읽기 키만 캐시.** `brief:<full|compact>:<daily|nodaily>` 네 가지 · `board:default` 하나 · `glance:default` 하나(PR #111).
  `?id=` · `?format=md` · `?` 쿼리 변형(`/ai/glance?…`) · GET/HEAD 밖의 메서드는 캐시를 타지 않는다.
- **끄는 길.** `env.DISABLE_MICRO_CACHE === "1"` · `env.MICRO_CACHE_TTL_MS = "0"` · `setMicroCacheEnabled(false)`(시험).

## 바뀐 점 (`worker/src/index.js`)

- 상수(export) — `MICRO_CACHE_TTL_MS = 3000`, `MICRO_CACHE_TTL_MAX_MS = 10000`, `MICRO_CACHE_MAX_ENTRIES = 8`.
- 함수(export) — `invalidateMicroCache()`, `setMicroCacheEnabled(on)`, `getMicroCacheStats()`, `resetMicroCacheStats()`.
- `etagJsonTextResponse(etag, jsonText, request, t0)` — `boardEtagResponse` · `briefEtagResponse` 와 캐시 MISS 경로가 같이 쓰는
  200/304 응답 도우미(헤더는 PR #108 · #109 그대로).
- `briefCachedResponse(...)` · `boardCachedResponse(...)` — 캐시 조회 → HIT/`revalidated-fast` 즉답, 없으면 빌드 후 저장.
- 무효화 지점 — `kvWrite` 세 갈래(DO 고정 · 정상 KV 쓰기 · 한도 초과 DO 대체) 와 `boardWrite` 성공.
- `briefEtagResponse` · `boardEtagResponse` 시그니처와 동작은 그대로 남아 있다(다른 호출자 호환).

## 시험 (`16-IMC`, `worker/test/local.test.mjs`)

기존 시험은 KV 를 직접 바꿔 즉시 반영을 기대하거나 연속 호출에서 매번 `MISS`/`REVALIDATED` 를 확인하므로
시험 파일 맨 위에서 `setMicroCacheEnabled(false)` 로 끄고, `16-IMC` 블록에서만 켠다.

- **2)** `/ai/brief` MISS → HIT(`hit` · 같은 ETag · 같은 본문 · KV 읽기 0 · DO 호출 0) → `If-None-Match` 304
  `revalidated-fast`(0B · 저장소 호출 0) → `/4ai/brief` 별칭 + `W/<etag>-gzip` 304 · CORS 노출 5종(`x-hub-isolate` 포함 · PR #113).
- **3)** HEAD 200(빈 본문 · HIT) / HEAD 304(`revalidated-fast`).
- **4)** `full=1` · `daily=0` 키 분리 · 항목 수 ≤ 8.
- **5)** `/ai/board` MISS → HIT → 304 `revalidated-fast` · `?id=` · `?format=md` 는 캐시 안 탐.
- **6)** `POST /4ai/board` 즉시 무효화(size 0) → 다음 GET `MISS` · 새 ETag · 새 일 포함 · 옛 ETag 는 304 대신 새 사본 HIT 200.
- **7)** `POST /4ai/state`(kvPut)도 brief 사본을 버린다 → `MISS` · 새 build.
- **8)** TTL 40ms — MISS → HIT → 70ms 뒤 MISS.
- **9)** `DISABLE_MICRO_CACHE=1` · `MICRO_CACHE_TTL_MS=0` · `setMicroCacheEnabled(false)` → 매번 MISS.
- **10)** 통계(hits · fast304 · misses) · `invalidateMicroCache()` → size 0 · 세대 증가.

## /ai/glance 확장 + /health 관측 (PR #111, 2027-01-01)

- **`/ai/glance` · `/4ai/glance` 도 같은 3s 사본**(`glanceCachedResponse`, canonical 키 `glance:default` 하나 — 별칭이 같은 사본을 공유한다).
  - `GET /ai/glance` → `200`, `x-cache-status: MISS`, `server-timing: hub-etag;desc="miss";dur=…` (첫 요청 · `buildGlance` 그대로)
  - 연달아 `GET /ai/glance` → `200`, `x-cache-status: HIT`, `server-timing: hub-etag;desc="hit";dur=0`, 같은 ETag `W/"<rev>"` · 같은 본문 · KV/DO 읽기 0
  - 받은 ETag 로 `If-None-Match` → `304`, `x-cache-status: REVALIDATED`, `server-timing: hub-etag;desc="revalidated-fast";dur=0`, 0B
  - `HEAD` 는 200(빈 본문 · HIT) / 304(`revalidated-fast`) · `W/<rev>-gzip` 접미사 재검증도 같은 사본에서 즉답.
  - **glance 응답 모양은 그대로** — ETag `W/"<rev>"` · `Cache-Control: no-store` · `Vary: Accept-Encoding` · CORS 노출 5종(`x-hub-isolate` 포함 · PR #113). 사본 응답도 같은 `no-store` 를 내준다.
  - `?` 쿼리 변형(`/ai/glance?x=1`)과 GET/HEAD 밖의 메서드는 예전 `jsonEtag` 경로 그대로(캐시 bypass · 통계 불변).
  - `kvWrite` · `boardWrite` 의 `invalidateMicroCache()` 가 brief · board 와 함께 이 사본까지 그 자리에서 버린다.
  - 끄는 길은 공용 — `DISABLE_MICRO_CACHE=1` · `MICRO_CACHE_TTL_MS=0` · `setMicroCacheEnabled(false)`.
- **`getMicroCacheStats()` 에 `hit_rate_pct` 추가** — `total = hits + fast304 + misses`, `total > 0 ? Math.round(((hits + fast304) / total) * 1000) / 10 : 0` (0~100, 소수 첫째 자리).
- **`GET /health` 응답에 `micro_cache: getMicroCacheStats()` 추가** — `enabled` · `size` · `gen` · `hits` · `fast304` · `misses` · `hit_rate_pct` · `ttl_ms` · `max_entries` 9필드.
  기존 `ok` · `ts` · `kv_last_error` 는 그대로고 저장소 쓰기 0 · 타이머 0 (isolate 마다 따로 세는 인메모리 값).
- 시험 **`16-MCG`** (`worker/test/local.test.mjs`) — MISS → HIT → `revalidated-fast` 304 · 별칭 공유 · `-gzip` 304 · HEAD 200/304 · `?` bypass ·
  판 쓰기 · 상태 쓰기 무효화 · `/health` 9필드 · 통제 3요청 `hit_rate_pct = 66.7` · 킬 스위치 · 비읽기 메서드 우회.

## 실배포 확인

`https://pickle-fleet-hub.watersun79.workers.dev` 에서
1. `GET /ai/brief` → `200`, `x-cache-status: MISS`, `server-timing: hub-etag;desc="miss";dur=…`
2. 연달아 `GET /ai/brief` → `200`, `x-cache-status: HIT`, `server-timing: hub-etag;desc="hit";dur=…`, 같은 ETag
3. 받은 `ETag` 로 `If-None-Match` → `304`, `x-cache-status: REVALIDATED`, `server-timing: hub-etag;desc="revalidated-fast";dur=…`, 0B
4. `/ai/board` 도 같은 순서로 확인한다.
5. `/ai/glance` 도 같은 순서(MISS → HIT `dur=0` → `revalidated-fast` `dur=0` 304)로 확인하고, `GET /health` 에서 `micro_cache` 9필드 · `hit_rate_pct` 를 확인한다.

## PoP 공유 L2 `caches.default` 계층 (PR #112, 2027-01-01)

뮤즈 `T647` 실측 — Cloudflare Workers 는 같은 PoP(데이터센터) 안에서도 여러 isolate 로 요청을 나눠 보내
L1 `Map` 이 비면 연속 6회 중 hit 이 1회뿐이고 나머지는 `103~131ms` 재계산이었다.
그래서 같은 PoP 의 isolate 들이 함께 쓰는 Cloudflare Cache API(`caches.default`)를 **짧은 TTL 의 L2 사본**으로 둔다.

- **합성 캐시 키 URL** — `https://micro-cache.internal/<canonicalKey>` (예: `brief:compact:daily`, `board:default`, `glance:default`).
  클라이언트의 `?` 쿼리 · 인증 헤더 · `If-None-Match` 가 키에 섞이지 않는다. canonical 키 6종:
  `brief:<full|compact>:<daily|nodaily>` 네 가지 · `board:default` · `glance:default`.
- **L2 엔트리 헤더**(내부에만 저장, 클라이언트에는 안 나간다) — `Cache-Control: public, max-age=<ttl 초>`(기본 3),
  `ETag`, `Content-Type: application/json; charset=utf-8`, `x-micro-stored-at`(ms · 조회 때 TTL 재확인용).
  **클라이언트 응답 헤더는 종전과 100% 같다** — `brief`/`board` 는 `private, no-cache`, `glance` 는 `no-store`,
  `vary: Accept-Encoding`, `etag`, CORS 노출 5종(`x-hub-isolate` 포함 · PR #113)은 L1 · MISS 경로가 만들던 그대로다.
- **조회 순서** — L1 `Map` HIT(`hit` / `revalidated-fast`) → L2 `caches.default.match` HIT
  (`x-cache-status: HIT` + `server-timing: hub-etag;desc="l2-hit";dur=…` 또는 304 `REVALIDATED` + `desc="l2-revalidated-fast"`,
  이 isolate L1 에 워밍업) → 기존 `build*` 조립(`MISS` / `REVALIDATED`) → L1 저장 + L2 `put`(비동기).
- **쓰기 무효화** — `invalidateMicroCache(ctx)` 가 L1 `clear()` + `microCacheGen += 1` 과 함께
  알려진 canonical 키 6종을 `caches.default.delete()` 로 지운다(다른 isolate 가 채운 사본까지 · fail-open).
  `ctx.waitUntil` 이 있으면 그 안에서, 없으면 best-effort. 조립 · `put` 중에 무효화가 끼면 세대(gen)가 달라 저장하지 않는다.
- **안전 · 롤백** — `DISABLE_MICRO_CACHE=1` 은 L1 · L2 모두 끄고, `DISABLE_MICRO_CACHE_L2=1` 은 L2 만 끈다(L1 은 그대로).
  `caches.default` 미정의(로컬 시험 · Node) 또는 `match` · `put` · `delete` 예외 시 **항상 fail-open**(기존 L1/MISS 경로 · `l2_errors` 만 증가).
  `MICRO_CACHE_TTL_MS < 1000` 이면 L2 를 쓰지 않는다(초 단위 max-age 와 어긋나지 않게).
  인증 · 라우팅 경계는 종전 그대로 — 캐시에 닿는 요청은 기존 핸들러에 도달한 canonical GET/HEAD 뿐이다.
- **관측성** — `getMicroCacheStats(env)` 에 `l2_enabled`, `l2_hits`, `l2_fast304`, `l2_misses`, `l2_errors` 추가.
  `hit_rate_pct = (hits + fast304 + l2_hits + l2_fast304) / (hits + fast304 + l2_hits + l2_fast304 + misses) * 100`(소수 첫째 자리).
  `GET /health` 의 `micro_cache` 가 이 값들을 그대로 노출한다. 추가 KV/DO 쓰기 0 · 타이머 0.
- **함수(export)** — `setMicroCacheL2(cache)`(시험 주입 · `null` 이면 전역 `caches.default`), `clearMicroCacheL1()`(시험 · 다른 isolate 시뮬레이션),
  `invalidateMicroCache(ctx)`(ctx 선택), `MICRO_CACHE_L2_ORIGIN`, `MICRO_CACHE_L2_KEYS`.
- **시험 `16-L2C`** (`worker/test/local.test.mjs`) — 인메모리 mock `Cache` 를 `setMicroCacheL2(mock)` 로 주입해
  ① MISS → `ctx.waitUntil` put(합성 키 · 헤더) ② L1 clear(다른 isolate) → `l2-hit` · 저장소 호출 0 · L1 워밍업 → 다음 요청 L1 `hit`
  ③ 304 `l2-revalidated-fast` · HEAD ④ `board` · `glance` 도 L2 공유(glance 는 `no-store`) ⑤ `POST /4ai/board` · `/4ai/state` → 6종 `delete`
  ⑥ `match` · `put` · `delete` 예외 → fail-open + `l2_errors` ⑦ `DISABLE_MICRO_CACHE_L2=1` · `DISABLE_MICRO_CACHE=1` 킬 스위치
  ⑧ `/health` 새 5필드 · 통제 4요청 `hit_rate_pct = 75.0` · L2 호출 0.
