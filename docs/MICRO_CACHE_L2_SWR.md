# L2 Stale-While-Revalidate + Coalesce(ctx.waitUntil) (PR #115, 2027-01-01)

`caches.default`(PoP 공유 L2) 마이크로 캐시(PR #112)는 사본이 3초를 넘기면 무조건 MISS 로 돌아가
`buildBrief`/`buildBoard`/`buildGlance` 를 다시 조립했다(`dur≈100ms`). 이제 3초가 지난 사본은
**최대 12초(SWR 창) 동안 즉시 `STALE` 로 내주고**, 배경에서 `ctx.waitUntil` 로 갱신한다.
모델은 `max-sixty/tend` PR #449(`a75c518`).

## 시간 창

| 구간 | 조건 | 동작 |
| --- | --- | --- |
| 신선 | `now <= x-hub-stale-at` (= 저장 + 3000ms) | 기존 그대로 `l2-hit` / `l2-revalidated-fast` · L1 워밍업 |
| Stale | 신선 경과 ~ +12000ms (합계 15s) | 즉시 `STALE` / `REVALIDATED` · `server-timing: hub-etag;desc="l2-stale";dur=<ms>` · 배경 갱신 예약 |
| 만료 | 합계 15s 초과 또는 데이터 나이 15s 초과 | MISS 재계산(동기 빌드) |

- L2 합성 키 내부 헤더(워커 전용 · 클라이언트 응답 헤더는 종전 그대로 `private, no-cache`/glance `no-store`):
  - `x-hub-stale-at: <ms>` — 이 사본이 신선한 마지막 시각
  - `x-micro-stored-at: <ms>` — 데이터를 만든 시각
  - `cache-control: public, max-age=15` — Cloudflare Cache API 는 `private` 응답을 저장하지 않아(put 413)
    합성 origin 에는 `public` 을 쓴다. 킬 스위치(`DISABLE_MICRO_CACHE_SWR=1`)에서는 예전 `public, max-age=3` + `x-hub-stale-at` 없음.
- 절대 상한: `now - x-micro-stored-at > 3000 + 12000` 이면 bump 로 `x-hub-stale-at` 이 미래여도 받지 않는다(무한 stale 금지).

## Coalesce — 모듈 스코프 Promise 공유 금지

1. Stale hit 을 받은 요청은 **먼저 응답**하고 `ctx.waitUntil(run)` 으로 배경 갱신을 예약한다.
2. `run` ① **bump-put**: 같은 사본을 `x-hub-stale-at = now + 10000`(GRACE) 으로 다시 쓴다.
   그 사이 다른 isolate 의 요청은 `now <= stale-at` 이라 `l2-hit` 로 병합돼 갱신을 시작하지 않는다.
3. `run` ② 새 데이터(`refresh()`)를 만든 뒤 **`microCacheGen` 이 그대로일 때만** L2 → L1 순서로 덮어쓴다.
   - bump-put · fresh-put 도중 무효화(쓰기)가 끼면 방금 쓴 사본을 `delete` 로 되돌리고 `l2_swr_skipped_gen` 만 올린다.
   - 예외는 `l2_errors` 만 올리고 삼킨다(fail-open · 이미 보낸 stale 응답 · 기존 사본 유지, GRACE 뒤 재시도).

## 관측 (`/health` → `micro_cache`, 기존 17키 무변경 + 3키)

| 키 | 내용 |
| --- | --- |
| `l2_stale_hits` | stale 사본으로 즉답한 횟수(200 STALE · 304 REVALIDATED 모두) |
| `l2_swr_refreshes` | 배경 갱신을 예약한 횟수 |
| `l2_swr_skipped_gen` | 세대 불일치로 갱신 결과를 버린 횟수 |

`hit_rate_pct` 수식은 기존 4카운터(`hits+fast304+l2_hits+l2_fast304 / +misses`) 그대로 — stale 은 별도 집계다.
`resetMicroCacheStats()` 가 새 카운터도 0 으로 되돌린다.

## 안전 규칙

- **쓰기 강한 일관성**: `invalidateMicroCache`(L1 clear · `microCacheGen++` · L2 6키 delete) 뒤에는 stale 이 서빙되지 않는다.
  같은 isolate 세대 검증 + bump/fresh put 뒤 되돌림으로 무효화 이전 사본이 부활하지 않는다.
- **모듈 스코프 Promise 공유 없음** — 병합은 `x-hub-stale-at` 헤더 bump-put 으로만 한다.
- **오류/예외 미캐시** — 갱신 실패는 기존 사본 유지 또는 fail-open.
- **킬 스위치**: `env.DISABLE_MICRO_CACHE_SWR === "1"` → PR #112/#113 의 3s 하드 만료 그대로.
  기존 `DISABLE_MICRO_CACHE` · `DISABLE_MICRO_CACHE_L2` · `MICRO_CACHE_TTL_MS` 도 그대로 동작한다.
- `BrowserRelay` · `muse_wake_relay.py` 미접촉.

## 바뀐 점 (`worker/src/index.js`)

- 상수(export) — `MICRO_CACHE_L2_FRESH_MS = 3000`, `MICRO_CACHE_L2_SWR_MS = 12000`,
  `MICRO_CACHE_SWR_GRACE_MS = 10000`, `MICRO_CACHE_STALE_AT_HEADER = "x-hub-stale-at"`.
- `microCacheL2Lookup` — `{ state: "fresh" | "stale" }` 반환, 절대 상한 15s, 킬 스위치 시 예전 3s 하드 만료.
- `microCacheScheduleSwrRefresh` — bump-put → refresh → gen 검사 → L2 put → L1 저장.
- `microCacheResponse(..., "l2-stale")` — 200 `STALE` / 304 `REVALIDATED` · desc `l2-stale` · `l2_stale_hits`.
- `briefCachedResponse` · `boardCachedResponse` · `glanceCachedResponse` — 캐시 키별 `build`/`refresh` 클로저를 넘긴다.
- `getMicroCacheStats` · `resetMicroCacheStats` — `l2_stale_hits` · `l2_swr_refreshes` · `l2_swr_skipped_gen`.

## 시험 (`worker/test/local.test.mjs` · `16-SWR` 20건)

- 상수 · MISS put 내부 헤더(public max-age=15 · x-hub-stale-at ≈ now+3000 · 클라이언트 비노출)
- 신선 구간 l2-hit 무변경 · Stale 즉시 200 STALE(게이트로 무대기 확인) · bump-put(now+10000) · 동시 hit l2-hit 병합
- 갱신 완료 → 새 ETag/새 본문 · skip 0 · L1·L2 덮어씀 · Stale 304 REVALIDATED
- bump 중 무효화 → 세대 불일치 스킵 + 사본 되돌림 · 다음 GET MISS · put 예외 fail-open + 복구
- 킬 스위치 3s 하드 만료 복귀 · 쓰기(POST /4ai/board)·`invalidateMicroCache` 뒤 stale 미반환
- board · glance SWR · `/health` 20키/hit_rate_pct 수식 · reset · 절대 상한 15s
