# WebSocket.bufferedAmount 하드 캡 · ws_epoch (PR #102, 2027-01-01)

`FleetEventHub` 에 두 가지를 더한다.

1. **`WebSocket.bufferedAmount` 하드 캡(256 KiB)** — `cloudflare/workerd#8479` (느린 소비자에게 `bufferedAmount` 가 무한히 쌓여 isolate 메모리를 갉아먹는 문제).
2. **`ws_epoch` 세대 토큰 + `epoch_mismatch` 감지** — `QwenLM/qwen-code#7458` (DO 재시작·eviction 뒤 옛 epoch 로 sync 하면 강제 재동기화).

100% 추가형 · 하위 호환 — **프레임당 저장소 쓰기 0 · 새 타이머 0**. `bufferedAmount` 가 없는 런타임·목과, `epoch` 를 보내지 않는 옛 클라이언트는 예전과 100% 같다.

## 1) bufferedAmount 256 KiB 하드 캡

상수 `WS_MAX_BUFFERED_BYTES = 262144` (256 KiB). `env.WS_MAX_BUFFERED_BYTES` 로 조정할 수 있다(1 KiB..64 MiB 클램프).

- 생성자 메모리 카운터: `wsBackpressureDrops = 0` (`ws_backpressure_drops`), `wsMaxBufferedBytes = 0` (`ws_max_buffered_bytes`).
- 이벤트/팬아웃 전송 헬퍼 `wsSend(ws, text, e)` 와 `retryOutbox()` 에서 `ws.bufferedAmount` 가 숫자이면
  매번 `wsMaxBufferedBytes` 를 최댓값으로 갱신한다.
- 실제로 프레임을 보내기 직전에 `ws.bufferedAmount > WS_MAX_BUFFERED_BYTES` 이면:
  1. `wsBackpressureDrops += 1`
  2. `this.clearWake(ws)` (보류 중인 wake 묶음 버림)
  3. `try { ws.close(4409, "slow_consumer_buffered"); } catch (_) {}`
  4. 그 프레임은 보내지 않는다(`wsSend` 는 `false` 반환).
- 기존 백프레셔 단계(PR #90/#95)는 그대로다: `> 8 MiB` 는 `4409 slow_consumer` 톰스톤 종료, `> 4 MiB` 는 outbox 보류(`ws_backpressure_deferred`).
  새 하드 캡은 "실제로 보내게 되는 구간(`≤ highWater`)에서 프레임을 보내기 전" 에 걸리므로, 두 옛 단계의 시험·동작과 충돌하지 않는다.
  - 기본값 기준 대역: `≤ 256 KiB` 정상 전송 · `(256 KiB, 4 MiB]` 4409 `slow_consumer_buffered` 종료 · `(4 MiB, 8 MiB]` outbox 보류 · `> 8 MiB` 4409 `slow_consumer` 종료.
- `hello` · `synced` · `pong` · `mode` · `acked` 같은 제어 응답은 이 헬퍼를 거치지 않아 그대로 나간다.

## 2) ws_epoch 토큰 · epoch_mismatch

- 생성자에서 인스턴스마다 새로 발급한다: `wsEpoch = crypto.randomUUID().slice(0, 12)` (없으면 `Date.now().toString(36)`).
  DO isolate 세대 표식이라 휘발성이며 저장소에 쓰지 않는다 — 재시작·eviction 을 0 저장소 쓰기로 감지한다.
- `wake` hello JSON 첫 마디와 모든 `synced` 프레임에 `epoch: wsEpoch` 를 싣는다(SSE `event: hello` 레거시 글은 그대로).
- `{"type":"sync", afterSeq, epoch}` 에서 클라이언트가 **비어 있지 않은 문자열 `epoch`** 를 보냈을 때:
  - `epoch === wsEpoch`: 예전과 같은 replay · `synced{epoch, epoch_mismatch:false}`.
  - `epoch !== wsEpoch`: `wsEpochMismatches += 1`, 결정적 재동기화 —
    부분 tail replay 없이 `{"type":"gap", oldest_seq, reason:"epoch_mismatch", requested_seq, epoch, latest}` 프레임을 먼저 보내고,
    이어서 `synced{..., gap:true, gap_first_skipped:true, replayed:0, epoch, epoch_mismatch:true}`.
    클라이언트는 HTTP pull 로 전체 상태를 다시 읽는다.
- `epoch` 를 생략한 옛 클라이언트는 예전과 100% 같다(`epoch_mismatch:false` 는 실리지만 판정·replay 는 그대로).

## `/ai/events?stats=1` 응답 (추가 필드)

| 필드 | 내용 |
| --- | --- |
| `ws_backpressure_drops` | 256 KiB 하드 캡 초과로 전송을 건너뛰고 `4409 slow_consumer_buffered` 로 닫은 수 (기본 `0`) |
| `ws_max_buffered_bytes` | 이번 인스턴스에서 관측한 최대 `ws.bufferedAmount` (기본 `0`) |
| `ws_epoch` | 이번 DO isolate 세대 토큰(비어 있지 않은 12자 이하 문자열) |
| `ws_epoch_mismatches` | 클라이언트 epoch 가 달라 강제 재동기화한 수 (기본 `0`) |

기존 필드(`ws_backpressure_deferred`, `ws_slow_consumer_closed`, `ws_unsynced`, `ws_errors_total`, `ws_close_total` …)는 변하지 않는다.

## 시험 (`16-WSB`, `worker/test/local.test.mjs`)

1. `WS_MAX_BUFFERED_BYTES === 262144` · 기본 `/stats` 4필드(0 · 0 · 비어 있지 않은 문자열 · 0) + 기존 필드 유지.
2. `wsEpoch` 는 인스턴스마다 새로 발급 · 12자 이하 · 저장소 쓰기 0.
3. `bufferedAmount 1024` → 정상 전송 · `ws_max_buffered_bytes 1024` · drops 0 · 소켓 생존.
4. `bufferedAmount 300000` → drops 1 · `close(4409, "slow_consumer_buffered")` · 전송 생략 · `clearWake` · `ws_max_buffered_bytes 300000`.
5. 일치하는 `epoch` 로 sync → 정상 replay · gap 없음 · `synced.epoch === ws_epoch` · `epoch_mismatch:false` · mismatches 0.
6. 틀린 `epoch` 로 sync → `ws_epoch_mismatches 1` · `gap{reason:"epoch_mismatch", epoch, latest}` 먼저 · `synced{epoch, epoch_mismatch:true, gap:true, replayed:0}`.
7. `epoch` 생략 → 옛 동작 그대로(replay 유지 · gap 마커 없음 · mismatches 증가 없음).
8. 워커 경유 `GET /ai/events?stats=1` → 새 4필드 + 기존 필드 유지.
