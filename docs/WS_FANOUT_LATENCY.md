# WS 팬아웃 지연 p50/p95/max (PR #103, 2027-01-01)

`FleetEventHub` 의 라이브 이벤트 팬아웃 루프(`publish()` 에서 연결된 WebSocket 소켓에 이벤트를 미는 부분)가
얼마나 걸리는지 고정 64칸 링 버퍼로 관측한다. 100% 추가형 · 하위 호환 — **저장소 쓰기 0 · 새 타이머 0 · 메모리 상한 고정(64 표본)**.

## 구성

- 상수 `WS_FANOUT_SAMPLE_CAP = 64` — 표본 링 버퍼 크기.
- 생성자 메모리(휘발성 · 인스턴스마다 0 에서 시작):
  - `wsFanoutSamples = []` — 최근 지연 표본(ms · 최대 64개, 넘치면 가장 오래된 칸부터 덮어쓴다)
  - `wsFanoutIdx = 0` — 다음에 덮어쓸 칸
  - `wsFanoutTotal = 0` — 받아들인 누적 표본 수(`ws_fanout_total`)
- `recordFanoutMs(ms)`:
  - 숫자가 아니거나 finite 가 아니거나 음수인 값은 조용히 버린다(표본 수 증가 없음 · `false` 반환).
  - 0 이상으로 클램프하고 소수 둘째 자리로 반올림해 링 버퍼에 넣고 `wsFanoutTotal += 1` (`true` 반환).
- `fanoutLatencyStats()`:
  - `{ ws_fanout_samples, ws_fanout_total, ws_fanout_ms_p50, ws_fanout_ms_p95, ws_fanout_ms_max }`.
  - 표본이 0개면 `p50/p95/max` 는 `null`.
  - 원본 버퍼는 그대로 두고 **정렬한 사본**에서 nearest-rank(`ceil(q * n) - 1`)로 뽑는다.
    - 예: 1..10 → p50 `5`, p95 `10`, max `10`; 최근 64개가 17..80 → p50 `48`, p95 `77`, max `80`.
- 계측 위치: `publish()` 의 팬아웃 루프. `const t0 = Date.now();` 로 루프를 감싸고,
  실제로 소켓(또는 SSE 클라이언트)에 넘긴 게 1개 이상일 때만 `recordFanoutMs(Date.now() - t0)` 를 부른다.
  받는 곳이 없으면 표본을 남기지 않는다. `retryOutbox()` 재시도 경로는 계측하지 않는다.

## `/ai/events?stats=1` 응답 (추가 필드)

| 필드 | 내용 |
| --- | --- |
| `ws_fanout_samples` | 지금 링 버퍼에 든 표본 수 (0..64) |
| `ws_fanout_total` | 이번 인스턴스에서 기록한 누적 팬아웃 표본 수 (기본 `0`) |
| `ws_fanout_ms_p50` | 최근 표본의 중앙값(ms, 소수 둘째 자리) — 표본 없으면 `null` |
| `ws_fanout_ms_p95` | 최근 표본의 95백분위(ms) — 표본 없으면 `null` |
| `ws_fanout_ms_max` | 최근 표본의 최댓값(ms) — 표본 없으면 `null` |

기존 필드(`ws_epoch`, `ws_epoch_mismatches`, `ws_backpressure_drops`, `ws_errors_total`, `ws_close_total`, `ws_unsynced` …)는 변하지 않는다.

## 시험 (`16-WSL`, `worker/test/local.test.mjs`)

1. `WS_FANOUT_SAMPLE_CAP === 64` · 기본 `/stats` — `ws_fanout_total 0 · samples 0 · p50/p95/max null` + 기존 필드 유지 · 저장소 쓰기 0.
2. 1..10 을 뒤섞어 기록 → `samples 10 · total 10 · p50 5 · p95 10 · max 10`.
3. 80개 기록 → `ws_fanout_samples 64 · ws_fanout_total 80` · 버퍼 길이 64(최근 64개 17..80) · `p50 48 · p95 77 · max 80`.
4. 음수 · `NaN` · `±Infinity` · 숫자 아닌 값은 무시(총 0 · null), `0` 은 0, `1.236` 은 `1.24` 로 반올림.
5. 연결된 WS 소켓이 있을 때 라이브 이벤트 publish → `ws_fanout_total 1 · samples 1` · 소켓은 이벤트를 그대로 받음 · 소켓 없으면 표본 0.
6. 워커 경유 `GET /ai/events?stats=1` → 새 5필드 + 기존 필드 유지.
