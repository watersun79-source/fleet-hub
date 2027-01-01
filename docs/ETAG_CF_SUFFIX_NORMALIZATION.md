# If-None-Match Cloudflare 압축 접미사 정규화 (PR #107, 2027-01-01)

Cloudflare 가 압축(Accept-Encoding: gzip·br·deflate·zstd)한 응답에 대해 ETag 를 바꿔 내보내면
클라이언트가 그 값을 그대로 `If-None-Match` 에 되돌려 보낸다 — 예: `W/"<20hex>-gzip"`.
예전 `ifNoneMatchHit()` 은 `W/` 만 떼고 **문자열을 그대로 비교**했기 때문에 원본 `"<20hex>"` 와 맞지 않았고,
`/ai/board` · `/ai/brief` 의 `304 Not Modified` 가 **조용히 `200` + 전체 본문**으로 떨어졌다
(참고: `wkoverfield/nba2kapi@d033c16`, `kody-hq/kody#5905` — RFC 9110 약한 비교).

## 바뀐 점 (`worker/src/index.js`)

- **목록 파싱(RFC 9110 13.1.2)** — `If-None-Match` 는 `*` 또는 쉼표 목록이다. `splitEntityTags()` 가
  **따옴표 밖의 쉼표로만** 나눈다 — 따옴표 안의 쉼표(`"x,y"`)는 태그의 일부다. 예전 `inm.split(",")` 는
  그런 태그를 두 동강 내 잘못 맞출 수 있었다.
- **태그 정규화(후보 · 대상 양쪽)** — `normalizeEntityTag()`:
  1. 앞뒤 공백 제거, 앞의 약한 표시 `W/` 제거(RFC 는 대소문자를 구분하지만 관대하게 `W/` 만),
  2. 바깥 큰따옴표 `"…"` 벗김,
  3. 끝의 Cloudflare 압축 접미사 `-(gzip|br|deflate|zstd)$` 제거(대소문자 무시).
- **`*` 는 무엇과도 맞는다** — 빈 태그 · 빈 헤더 · 접미사만 남는 태그(`"-gzip"`)는 맞지 않는다.
  `-gz` · `-br2` 처럼 접미사가 아닌 꼬리는 떼지 않는다 → 낡은 태그 `W/"zzz-gzip"` 는 여전히 불일치(`200`).
- **적용 범위** — `ifNoneMatchHit()` 은 그대로 `/ai/board` · `/ai/brief`(별칭 `/4ai/*`)가 쓰고,
  `etagMatches()`(`/4ai/glance` · `/4ai/glance/rev`)도 같은 `ifNoneMatchMatches()` 를 쓰도록 통일했다.
- **304 응답 머리글** — `/ai/board` · `/ai/brief` 모두 `304` 에 `ETag` · `Cache-Control: private, no-cache` 를 싣고,
  바깥 `fetch` 래퍼가 CORS(`access-control-allow-origin: *`, `access-control-expose-headers: traceparent, etag`)와
  `traceparent` 를 그대로 붙인다(200 과 같다).
- **하위 호환 100%** — 헤더 없는 호출자는 예전처럼 `200` + 같은 본문, 맞는 태그는 예전처럼 `304 · 0B`.
  맞춤이 더 넓어진 것 말고 뜻이 바뀐 것은 없다. 본문에 새 필드 없음 · 저장소 쓰기 0 · 새 타이머 0.

## 시험 (`16-ETC`, `worker/test/local.test.mjs`)

- **A) 단위(`ifNoneMatchHit`)** — `W/"abc-gzip"` / `-br` / `-deflate` / `-zstd` → `"abc"` 와 일치 · 대소문자 무시(`-GZIP`) ·
  강한 태그 `"abc-gzip"` · `"x,y", W/"abc-br"` 목록 · `"abc-gzip,foo"` 오탐 금지 · 낡은 태그 `W/"zzz-gzip"` 불일치 ·
  `*` · 빈 값 · `-gz`/`-br2` 미제거.
- **B) HTTP 끝단** — `/ai/brief`·`/4ai/brief`, `/ai/board`·`/4ai/board` 에서 200 의 ETag 를 받아
  `W/"<etag>-gzip|-br|-deflate|-zstd"` 로 되돌려 보내면 `304 · 0B`, 같은 `ETag`, `Cache-Control: private, no-cache`,
  CORS(`access-control-allow-origin: *` · expose `etag`), `traceparent` 유지. 낡은 태그는 `200`.

## 실배포 확인

`https://pickle-fleet-hub.watersun79.workers.dev` 에서 `/ai/brief` · `/ai/board` 의 ETag 를 받아
`If-None-Match: W/"<raw>-gzip"`(brief) · `W/"<raw>-br"`(board) 로 다시 불러 **라이브 `304 · 0B`** 를 확인한다.
