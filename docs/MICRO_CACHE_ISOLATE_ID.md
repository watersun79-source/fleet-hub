# isolate_id 관측 — 휘발성 isolate_id(8자) · isolate_uptime_s · `x-hub-isolate` 헤더 (PR #113, 2027-01-01)

`/health` 의 `micro_cache` 카운터(`hits` · `fast304` · `misses` · `l2_*` · `hit_rate_pct`)는
**isolate 하나 안에서만** 쌓이는 인메모리 값이다. 같은 PoP(데이터센터)로 가도 요청이 다른 isolate 에
떨어지면 카운터가 0 에서 다시 시작하므로, 이 숫자만 보면 "캐시가 잘 안 맞는다"는 **착시**가 생긴다
(뮤즈 `T648`, 15:41 KST 지적). 이제 응답이 **어느 isolate 가 답했는지**를 함께 내보내 그 착시를 없앤다.

## 붙는 것

| 위치 | 값 |
| --- | --- |
| `/health` → `micro_cache.scope` | `"per-isolate"` — 이 카운터 묶음이 isolate 하나의 값임을 명시 |
| `/health` → `micro_cache.isolate_id` | 휘발성 8자(예: `f95f44e1`). isolate 가 새로 뜨면 바뀐다 |
| `/health` → `micro_cache.isolate_uptime_s` | 이 isolate 가 첫 요청을 받은 뒤 지난 초(정수 ≥ 0) |
| 응답 헤더 `x-hub-isolate` | 같은 8자 — `/ai/brief` · `/ai/board` · `/ai/glance` 와 별칭 `/4ai/*` · `/board` 의 **200 · 304 · HEAD** |
| `access-control-expose-headers` | `traceparent, etag, server-timing, x-cache-status, x-hub-isolate` (PUBLIC_READ 공통 · 브라우저도 읽는다) |

기존 `micro_cache` 필드 14개(`enabled` · `size` · `gen` · `hits` · `fast304` · `misses` · `hit_rate_pct` ·
`ttl_ms` · `max_entries` · `l2_enabled` · `l2_hits` · `l2_fast304` · `l2_misses` · `l2_errors`)는 한 글자도 바뀌지 않았고
새 필드 3개만 더해졌다. **ETag 값 · 본문 · `server-timing` · `x-cache-status` · L1/L2 캐시 로직도 그대로**다.

## 읽는 법 (착시 없애기)

- 연속 두 응답의 `x-hub-isolate` 가 **같으면** → 같은 isolate 가 답했다. `x-cache-status: HIT` · `REVALIDATED`
  (`server-timing` `hit` · `revalidated-fast`) 는 **L1(Map) 사본** 적중이다.
- `x-hub-isolate` 가 **앞 응답과 다르면** → 다른 isolate 가 답했다. 그 응답의 `l2-hit` · `l2-revalidated-fast` 는
  **PoP 공유 L2(`caches.default`)** 적중이고, `/health` 의 `hits` · `misses` 는 그 isolate 기준의 숫자다.
- `/health` 를 두 번 불러 `isolate_id` 가 다르면 카운터를 그대로 비교하지 말 것 — 각각 다른 isolate 의 값이다.
  `isolate_uptime_s` 가 작으면 새로 뜬 isolate 다.

## 안전 규칙

- **모듈 최상위(global scope)에서 `crypto` 를 만지지 않는다.** workerd 는 전역 스코프에서 `crypto.randomUUID()` 를
  부르면 CF 1101 예외를 던진다(`kentcdodds/kentcdodds.com` `0227bc3` 사례). `getIsolateInfo()` 가 **첫 요청 때 lazy 로**
  한 번만 만들고 그 뒤로는 그대로 쓴다(`crypto` 접근이 던지는 환경에서도 죽지 않고 대체 난수로 8자를 만든다).
- **휘발성 · 표시 전용.** 저장소 쓰기 0 · 타이머 0 · 영속 없음. isolate 가 재활용되면 값이 바뀐다.
- **범위 최소.** `x-hub-isolate` 헤더는 위 3개 끝점(+별칭)의 GET·HEAD 응답에만 붙는다. `/status` · `/4ai/glance/rev` ·
  `/4ai/events` 같은 다른 PUBLIC_READ 경로에는 붙지 않는다(노출 목록에 이름만 포함).
- **킬 스위치 없음(무해).** 8자 문자열 하나를 헤더에 더할 뿐이라 캐시 · ETag · 본문 어느 것도 바꾸지 않는다.

## 바뀐 점 (`worker/src/index.js`)

- 상수(export) — `HUB_ISOLATE_HEADER = "x-hub-isolate"`, `MICRO_CACHE_SCOPE = "per-isolate"`.
- 함수(export) — `getIsolateInfo()` → `{ isolate_id, isolate_uptime_s }` (lazy 1회 초기화).
- `getMicroCacheStats(env)` — `scope` · `isolate_id` · `isolate_uptime_s` 세 필드 추가.
- `fetch()` 래퍼 — PUBLIC_READ 노출 목록에 `x-hub-isolate` 추가, `ISOLATE_HEADER_PATHS`(`/4ai/brief` · `/4ai/board` · `/board` · `/4ai/glance`) 의 GET·HEAD 응답에 `x-hub-isolate: <isolate_id>`.

## 시험 (`worker/test/local.test.mjs` · `16-ISO` 20건)

- `isolate_id` 8자 비공백 · 두 번 불러도 불변 · `isolate_uptime_s` 정수 ≥ 0 · 1초 뒤 증가
- 모듈 최상위 `crypto` 미접촉(lazy) — `crypto` 접근이 던지는 하위 프로세스에서도 import 성공 · 대체 난수 8자
- `/health` `micro_cache` — `scope` · `isolate_id` · `isolate_uptime_s` + 기존 14필드 그대로
- `/ai/brief` · `/ai/board` · `/ai/glance` 와 별칭 `/4ai/*` · `/board` 의 200 · 304 · HEAD → `x-hub-isolate === isolate_id` · 노출 목록 5종
- 다른 PUBLIC_READ(`/status` · `/4ai/glance/rev`)에는 헤더 없음
- 캐시 경로(MISS · L1 HIT · fast 304 · L2 hit · L2 fast 304) 무변경 회귀 — ETag == 캐시 끈 기준 ETag · HIT 본문 == MISS 본문 · 304 0B
