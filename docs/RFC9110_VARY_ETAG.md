# RFC 9110 §13.1.2 ETag 재검증 · `Vary: Accept-Encoding` 위생 (PR #109, 2027-01-01)

ETag 로 304 를 주고받는 공개 읽기 끝점(`/ai/brief` · `/ai/board` · `/ai/glance` · 별칭 `/4ai/*` · `/4ai/glance/rev`)의
조건부 재검증을 RFC 9110 에 맞춘다. **본문 JSON · ETag 해시 · 기존 헤더 값은 한 글자도 바꾸지 않는다.**

참고: RFC 9110 §13.1.2(If-None-Match) · §12.5.5(Vary) · §9.3.2(HEAD),
`cloudflare/cloudflare-docs#35519` · `cloudflare/workerd#8758`(일치하는 `If-None-Match` 에 같은 `ETag` 로 `200` 을 주면
Tiered Cache · 브라우저가 옛 본문을 붙드는다 = RFC 위반).

## 붙는 헤더 (200 · 304 · GET · HEAD 모두)

| 끝점 | `Vary` | `Cache-Control` | `Server-Timing` · `X-Cache-Status` (PR #108 유지) |
| --- | --- | --- | --- |
| `/ai/brief` · `/4ai/brief` | `Accept-Encoding` | `private, no-cache` | 200 `miss`/`MISS` · 304 `revalidated`/`REVALIDATED` |
| `/ai/board` · `/4ai/board` | `Accept-Encoding` | `private, no-cache` | 같음 |
| `/ai/glance` · `/4ai/glance` · `/4ai/glance/rev` · `/4ai/rev` | `Accept-Encoding` | `no-store` (기존 그대로) | 같음 |

- **`s-maxage` 없음** — `private, no-cache` 와 `s-maxage` 를 함께 쓰면 공유 캐시 의미가 충돌한다(RFC 9111). 두 끝점의
  `Cache-Control` 에 `s-maxage` · `public` 이 들어가지 않는 것을 시험이 확인한다. `/glance` 계열은 예전처럼 `no-store`.
- **`access-control-expose-headers`** — 그대로 `traceparent, etag, server-timing, x-cache-status` (HEAD 도 받는다).
- **HEAD** — GET 과 같은 헤더(`ETag` · `Cache-Control` · `Vary` · `Content-Type` · `Server-Timing` · `X-Cache-Status` ·
  CORS 노출 · `traceparent`)로 `200`(빈 본문) 또는 `If-None-Match` 일치 시 `304`(빈 본문).

## 바뀐 점 (`worker/src/index.js`)

- **`mergeVary(existing, token = "Accept-Encoding")`** (export) — 쉼표 목록을 대소문자 무시로 견주어 없는 항목만 더한다
  (이미 `accept-encoding` · `ACCEPT-ENCODING` 이 있으면 다시 붙이지 않는다).
- **`withVaryAcceptEncoding(headers)`** (export) — 헤더 이름도 대소문자 무시로 `Vary` 를 찾아 합치고 `vary` 하나로 싣는다.
  기존 `Vary` 항목(`Origin` 등)은 순서째 보존한다.
- **적용** — `jsonEtag()`(`/4ai/glance` · `/4ai/glance/rev`), `boardEtagResponse()`, `briefEtagResponse()` 의 **200 과 304 모두**.
- **메서드 게이트** — `If-None-Match` 304 단락은 **`GET` · `HEAD` 에서만**. `ifNoneMatchHit()` · `etagMatches()` 가
  먼저 메서드를 보고, `POST` · `PUT` · `PATCH` · `DELETE` 는 일치하는 태그가 와도 `304` 로 줄이지 않고 `200 + 본문` 으로 답한다
  (412 Precondition Failed 는 도입하지 않았다 — 기존 호출자 동작 유지).
- **HEAD 200** — 각 ETag 응답 도우미가 `HEAD` 면 `new Response(null, { status: 200, headers })` 로 빈 본문 + GET 과 같은 헤더를 준다.
- **CORS 래퍼** — 바깥 `fetch` 래퍼가 `GET` 뿐 아니라 `HEAD` 에도 `PUBLIC_READ` CORS 노출 머리글을 붙인다.
- **불변** — 본문 JSON · `boardEtagOf` · `briefEtagOf` · `W/"<rev>"` 해시 · `Cache-Control` 값 · PR #108 `Server-Timing` /
  `X-Cache-Status` · `traceparent`. 저장소 쓰기 0 · 새 타이머 0.

## 시험 (`16-RVE`, `worker/test/local.test.mjs`)

- **A) 단위(`mergeVary` · `withVaryAcceptEncoding`)** — 빈 값 → `Accept-Encoding`, 기존 항목 보존, 대소문자 무시 중복 금지,
  헤더 이름 대소문자 무시(`Vary` → `vary` 하나).
- **B) 단위(`ifNoneMatchHit`)** — `GET`·`HEAD` 만 true, `POST`·`PUT`·`PATCH`·`DELETE` 는 일치해도 false.
- **C) HTTP 끝단** — `/ai/brief` · `/ai/board` · `/ai/glance` (+ `/4ai/*` 별칭 · `/4ai/glance/rev`):
  GET 200/304 와 HEAD 200/304 모두 `vary: Accept-Encoding` · `Cache-Control` · `Server-Timing` · `X-Cache-Status` ·
  CORS 노출 4종 · 같은 `ETag` · 빈 본문(304 · HEAD) · 본문 재해시 = 응답 ETag. `POST`/`PUT`/`PATCH`/`DELETE` 는 304 아님(200 + 본문).
  `s-maxage` · `public` 없음.

## 실배포 확인

`https://pickle-fleet-hub.watersun79.workers.dev` 에서 `/ai/brief` · `/ai/board` · `/ai/glance` 각각
1. `GET` → `200`, `vary: Accept-Encoding`, `server-timing: hub-etag;desc="miss";dur=…`, `x-cache-status: MISS`,
   `etag`, `cache-control` (`private, no-cache` — glance 는 `no-store`), `access-control-expose-headers` 4종.
2. 받은 `ETag` 로 `If-None-Match` → `304`, `vary: Accept-Encoding`, `server-timing: …revalidated`, `x-cache-status: REVALIDATED`, 0B.
3. `HEAD` + `If-None-Match` → `304`, 빈 본문, 같은 헤더.
