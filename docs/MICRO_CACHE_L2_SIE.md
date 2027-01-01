# L2 Stale-If-Error (SIE) — 장애 시에만 15~60s 사본 폴백 (PR #116, 2027-01-01)

`caches.default`(PoP 공유 L2) 마이크로 캐시(PR #112 · #115)는 사본이 15s(신선 3s + SWR 12s)를 넘기면
무조건 다시 조립했다. 저장소(KV)가 그 순간 죽어 있으면 `/ai/brief` · `/ai/board` · `/ai/glance` 가
그대로 500 이 됐다. 이제 **데이터 나이 15s 초과 ~ 60s 이하 구간에서만** 값을 먼저 다시 만들어 보고,
**그 시도가 예외를 던지거나 `status >= 500` 일 때만** 보관된 L2 사본으로 폴백한다(RFC 5861 §4 `stale-if-error`).

## 시간 창 (평시 동작 불변)

| 구간 | 데이터 나이(`now - x-micro-stored-at`) | 평시(KV 정상) | 장애(예외 · 5xx) |
| --- | --- | --- | --- |
| 신선 | `<= 3s` | `l2-hit` / `l2-revalidated-fast` (PR #115 그대로) | — (캐시본을 그대로 서빙) |
| SWR | `3s ~ 15s` | 즉시 `STALE` + 배경 갱신 (PR #115 그대로) | — |
| **SIE 창** | `15s < 나이 <= 60s` | 먼저 동기 재조립 → 평시와 같은 `MISS`(desc `miss`, 새 ETag/본문) | **`STALE-ERROR`** · desc `l2-sie` · `l2_sie_hits++` |
| 만료 | `> 60s` | `MISS` 재조립 | 예외/5xx 그대로 전파(500 · 오류 숨김 없음) |

- 상수: `MICRO_CACHE_L2_SIE_MS = 45000` (3s + 12s + 45s = 60s 총 상한), `MICRO_CACHE_L2_MAX_AGE_S = 60`.
- L2 합성 키 내부 헤더: `Cache-Control: public, max-age=60` (킬 스위치 `DISABLE_MICRO_CACHE_SIE=1` 이면 `max-age=15`,
  `DISABLE_MICRO_CACHE_SWR=1` 이면 예전 `max-age=3`). 클라이언트 응답 헤더는 종전 그대로
  `private, no-cache`(glance `no-store`) · `x-hub-stale-at` · `x-micro-stored-at` 는 노출되지 않는다.

## 폴백 응답 표시 (장애 숨김 방지)

| 응답 | 헤더 |
| --- | --- |
| 200 | `x-cache-status: STALE-ERROR` · `server-timing: hub-etag;desc="l2-sie";dur=<ms>` · 보관 사본의 ETag/본문 |
| 304 (If-None-Match 일치) | `x-cache-status: REVALIDATED` · `server-timing: hub-etag;desc="l2-sie";dur=<ms>` · 0B |
| HEAD 200 | `STALE-ERROR` · 빈 본문 · 같은 헤더 |

두 경우 모두 `/health` → `micro_cache.l2_sie_hits` 가 올라간다. SIE 로 내준 응답은 `hits` · `l2_hits` ·
`l2_stale_hits` · `hit_rate_pct` 어느 쪽에도 섞지 않는다(별도 집계). SIE 창에서 재조립이 정상 성공하면
평시 MISS 와 똑같이 `misses++` 한다.

## 안전 규칙

- **평시 신선도·SWR 불변**: 0~3s fresh · 3~15s SWR · 15s+ 재조립. SIE 사본은 장애 때만 나간다.
- **동기 시도 우선**: SIE 창에서는 항상 `refresh()`(buildBrief/buildBoard/buildGlance)를 먼저 부른다.
  폴백은 그 호출이 예외를 던지거나 결과의 `status >= 500` 일 때만.
- **쓰기 강한 일관성**: `invalidateMicroCache`(L1 clear · `microCacheGen++` · L2 6키 delete) 뒤에는 SIE 사본이 없다.
  폴백은 조회 때의 세대(`gen === microCacheGen`)가 그대로일 때만 — 조회 뒤 무효화가 끼면 폴백하지 않고 MISS 경로로 간다.
  재조립 성공 결과도 세대가 같을 때만 L1·L2 에 쓴다.
- **실패는 다시 시도된다**: 폴백해도 사본의 `x-micro-stored-at` 은 그대로라 다음 요청도 재조립을 먼저 시도한다.
  L1 은 워밍업하지 않는다.
- **킬 스위치**: `env.DISABLE_MICRO_CACHE_SIE === "1"` → PR #115 그대로(`max-age=15` · 15s 초과 MISS/오류 전파).
  `DISABLE_MICRO_CACHE_SWR=1` 이면 SIE 도 꺼진다(3s 하드 만료). 기존 `DISABLE_MICRO_CACHE` · `DISABLE_MICRO_CACHE_L2` ·
  `MICRO_CACHE_TTL_MS` 도 그대로 동작한다.
- `BrowserRelay` · `muse_wake_relay.py` 미접촉.

## 관측 (`/health` → `micro_cache`, 기존 20키 무변경 + 1키 = 21키)

| 키 | 내용 |
| --- | --- |
| `l2_sie_hits` | SIE 폴백으로 내준 횟수(200 `STALE-ERROR` · 304 `REVALIDATED` 모두) |

`resetMicroCacheStats()` 가 새 카운터도 0 으로 되돌린다.

## 바뀐 점 (`worker/src/index.js`)

- 상수(export) — `MICRO_CACHE_L2_SIE_MS = 45000`, `MICRO_CACHE_L2_MAX_AGE_S = 60`, 카운터 `l2_sie_hits`.
- `microCacheSieAllowed(env)` · `microCacheL2MaxAge(env)` — SIE 켜지면 60초, SIE 킬은 15초, SWR 킬은 3초.
- `microCacheL2Lookup` — 15s 초과 ~ 60s 구간은 `{ state: "sie" }` 로 반환(평시 서빙 금지 · 호출자가 재조립 시도).
- `microCacheSieAttempt`(시험용 export) — 동기 `refresh()` → 예외·`status >= 500` 이면 `microCacheResponse(..., "l2-sie")` 폴백,
  정상이면 L1·L2 저장 + 평시 MISS 응답.
- `microCacheResponse(..., "l2-sie")` — 200 `STALE-ERROR` / 304 `REVALIDATED` · desc `l2-sie` · `l2_sie_hits++`.
- `microCacheL2HitOrNull` — `hit.state === "sie"` 이면 `microCacheSieAttempt` 로 보낸다.
- 통계 1키(`l2_sie_hits`) + `resetMicroCacheStats`.

## 시험

- `worker/test/local.test.mjs` **`16-SIE` 14건** — 상수/`max-age=60` · 15~60s 정상 재조립(MISS) · KV 예외 `STALE-ERROR` 폴백 ·
  폴백 + If-None-Match 304 · `status 503` / `Response 500` 폴백 · 61s 초과 500 전파 · 쓰기 무효화 뒤 미발동 ·
  킬 스위치(`max-age=15` · 오류 전파) · glance(`no-store`) · `/health` 21키 · reset.
- 기존 max-age 단언(L2C-1 · L2C-4 · SWR-1 · SWR-4 · SWR-5)은 60으로, ISO-2 키 수는 21로 갱신.
- `node worker/test/local.test.mjs` → **1588 passed, 0 failed** (기준 1574 + 14)
- `python3 deploy/test_cf_deploy.py` → 10 tests OK
