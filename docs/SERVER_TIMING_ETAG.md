# Server-Timing · X-Cache-Status 캐시 재검증 관측 (PR #108, 2027-01-01)

ETag 로 304 를 주고받는 공개 읽기 끝점(`/ai/brief` · `/ai/board` · 별칭 `/4ai/*` · `/4ai/glance` · `/4ai/glance/rev`)에
**본문을 한 글자도 바꾸지 않고** 캐시 재검증 결과를 응답 헤더로 드러낸다
(참고: `p-j/eapi` · `cloudflare/workers-sdk#8373` — `Server-Timing` 으로 엣지 캐시 히트/미스를 관측하는 패턴).

## 붙는 헤더

| 상황 | `Server-Timing` | `X-Cache-Status` |
| --- | --- | --- |
| `200` (본문 전송 · 캐시 미스) | `hub-etag;desc="miss";dur=<ms>` | `MISS` |
| `304` (If-None-Match 일치 · 재검증 성공) | `hub-etag;desc="revalidated";dur=<ms>` | `REVALIDATED` |

- `dur=<ms>` — 응답을 만들기 시작한 시점(`const t0 = Date.now()`)부터 헤더를 붙이는 순간까지의 정수 ms(0 이상).
- 이름을 `X-Cache-Status` 로 둔 이유 — Cloudflare 가 스스로 붙이는 캐시 머리글은 `CF-Cache-Status` 라서 겹치지 않는다.
- **CORS 노출** — `PUBLIC_READ` GET 응답의 `access-control-expose-headers` 를
  `traceparent, etag, server-timing, x-cache-status` 로 넓혀 브라우저 JS(미니앱 · 홈 화면 웹앱)도 두 헤더를 읽을 수 있다.

## 바뀐 점 (`worker/src/index.js`)

- **`etagStatusHeaders(status, startMs)`** (export) — 위 표의 두 헤더 객체를 만든다. `startMs` 가 유한수가 아니면 `;dur=` 는 생략.
- **`boardEtagResponse(board, request, t0)` · `briefEtagResponse(brief, request, t0)`** — 304/200 두 갈래 모두에
  `etagStatusHeaders()` 를 합쳐 싣는다. `t0` 는 라우터가 `buildBoard()`·`buildBrief()` 직전에 잡아 넘긴다.
- **`jsonEtag(obj, request, rev, t0)`** — `/4ai/glance` · `/4ai/glance/rev` 가 같이 쓰는 도우미라서 같은 헤더가 붙는다.
- **`/ai/*` → `/4ai/*` 별칭** — 라우터가 경로만 바꿔 넘기므로 두 주소의 헤더·본문이 같다.
- **불변** — 응답 JSON 본문 · ETag 해시(`boardEtagOf` · `briefEtagOf` · `W/"<rev>"`) · `Cache-Control` · `ETag` · `traceparent` 는
  예전과 100% 같다. 저장소 쓰기 0 · 새 타이머 0 · 헤더 없는 호출자는 예전처럼 `200`.

## 시험 (`16-STM`, `worker/test/local.test.mjs`)

- **A) 단위(`etagStatusHeaders`)** — 304 → `hub-etag;desc="revalidated"` · `REVALIDATED`, 200 → `hub-etag;desc="miss"` · `MISS`,
  `startMs` 를 넘기면 `;dur=<정수 ms>` 가 붙는다.
- **B) HTTP 끝단** — `/ai/brief`·`/4ai/brief`·`/ai/board`·`/4ai/board`·`/4ai/glance`·`/4ai/glance/rev`:
  200 은 `miss`/`MISS`, `If-None-Match` 일치(`W/"<etag>-gzip"` 포함) `304` 는 `revalidated`/`REVALIDATED` · 0B ·
  같은 `ETag` · `Cache-Control: private, no-cache` · CORS(allow-origin `*`, expose 네 가지) · `traceparent` 유지.
  본문을 다시 해시(`briefEtagOf`·`boardEtagOf`)하면 응답 `ETag` 와 같다 — 본문·해시 불변 확인.

## 실배포 확인

`https://pickle-fleet-hub.watersun79.workers.dev` 에서
1. `GET /ai/brief` → `200`, `server-timing: hub-etag;desc="miss";dur=…`, `x-cache-status: MISS`, `access-control-expose-headers` 에 `server-timing, x-cache-status`
2. 받은 `ETag` 로 즉시 `If-None-Match` → `304`, `server-timing: hub-etag;desc="revalidated";dur=…`, `x-cache-status: REVALIDATED`, 본문 0B
3. `/ai/board` 도 같은 순서로 확인한다.
