# FleetEventHub WS 확장 — wake-only · afterSeq sync (2026-12-28, opt-in)

`GET /4ai/events/ws` (WebSocket Hibernation) 에 **선택(opt-in) 두 가지**를 더한다.
파라미터 · 메시지를 안 보내는 기존 클라이언트는 지금과 **한 글자도 다르지 않다**.

| 목적 | 얻는 것 |
| --- | --- |
| wake-only (`?mode=wake`) | 이벤트 본문(title · note · detail · muse_changed …) 대신 `{"type":"wake",seq,kind,at}` 1줄(~70B)만 보낸다. 내용은 `GET /4ai/board` · `/4ai/brief` · `/4ai/glance` 같은 HTTP pull 로 읽는다 — 140자 잘림 · ack 덮어쓰기 원인 제거. |
| afterSeq sync (`?sync=1` + `{"type":"sync","afterSeq":N}`) | 연결 직후 끊긴 사이 이벤트(`seq > N`)만 **정확히 한 번, 순서대로** replay 한 뒤 `synced:true` 로 바뀌고 그때부터 live — 중복 에코 0 (Replay XOR Live). |

## 1. 연결 옵션

```
GET /4ai/events/ws?slot=<name>                # 기존 그대로 (SSE 글 hello → update …, live 즉시)
GET /4ai/events/ws?slot=<name>&mode=wake      # wake-only
GET /4ai/events/ws?slot=<name>&sync=1         # sync-first (sync 메시지 전에는 live 를 받지 않는다)
GET /4ai/events/ws?slot=<name>&mode=wake&sync=1
```

- `mode=wake` 만 주면 연결 직후부터 live wake 1줄이 온다(sync 없이도 동작).
- `sync=1` 은 **Replay XOR Live** 를 보장하는 스위치다. 연결 때는 `synced:false` 로 시작하고 `sync` 메시지가 올 때까지 publish 를 보내지 않는다. (`sync=1` 이면 `?last_id=` 연결 메꾸기는 하지 않는다 — `sync` 가 맡는다.)
- `?sync=1` 없이 보내는 `{"type":"sync","afterSeq":N}` 도 처리한다(그 시점부터 replay → synced → live). 다만 연결 ~ sync 사이에 publish 가 끼면 live 가 먼저 갈 수 있으므로, 끊김 없는 순서가 필요하면 `sync=1` 로 연결한다.
- `seq` 는 기존 SSE `id:` 값과 같은 이벤트 번호(`e.n`)다. `afterSeq` = 마지막으로 받은 `seq`.

## 2. 서버 → 클라이언트

| 상황 | 기본 모드 | `?mode=wake` |
| --- | --- | --- |
| 첫 마디 | `event: hello\ndata: {ok, rev, ts, level, why, alerts, hub}\n\n` (그대로) | `{"type":"hello","ok":true,"rev":…,"ts":…,"level":…,"why":…,"alerts":[…],"hub":…,"mode":"wake","latest":<마지막 seq>}` 1줄 |
| 이벤트 | `id: N\nevent: update\ndata: {…}\n\n` (그대로) | `{"type":"wake","seq":N,"kind":"board","at":"2026-12-28T00:00:04.000Z"}` 1줄 |
| sync replay | `seq > afterSeq` 인 recent 이벤트를 위와 같은 `update` 글로 순서대로 | 같은 이벤트를 `wake` 1줄로 순서대로 |
| sync 끝 | `{"type":"synced","synced":true,"afterSeq":N,"latest":N2,"oldest":N0,"replayed":K,"gap":false}` 1줄 | 같음 |
| `ping` | `pong` (DO 자동 응답, 그대로) | 같음 |

- `kind` = 이벤트 `type` (`board` · `note` · `state` · `node` · `usage` · `gh` …). `at` = 이벤트 시각(ISO, 없으면 `ts` 에서 환산).
- `gap:true` = `afterSeq` 가 recent 창보다 오래되어 일부를 못 메꿨을 수 있다 → 클라이언트는 HTTP pull(`/4ai/board` 등)로 전체 상태를 다시 읽는다.
  recent 창 = 최근 **32건** · 저장 32KB 상한(`ev:state`). DO 가 hibernation 에서 깨어나면 `ev:state` 에서 recent 를 되살려 replay 한다.

## 3. 클라이언트 → 서버

| 보내는 것 | 뜻 |
| --- | --- |
| 글자 `ping` | `pong` (그대로) |
| `{"type":"hello","slot":"…"}` | 슬롯 이름 갱신 (그대로) |
| `{"type":"resume","last_id":N}` | recent 에서 `seq > N` 메꾸기 (그대로 · wake 소켓이면 wake 1줄로) |
| `{"type":"mode","mode":"wake"}` | wake-only 로 전환 (연결 뒤 opt-in) → ack `{"type":"mode","ok":true,"mode":"wake"}` |
| `{"type":"mode","mode":"full"}` | 기본(SSE 글)로 되돌림 → ack `{"type":"mode","ok":true,"mode":"full"}` |
| `{"type":"wake"}` | 위 wake 전환의 단축형 |
| `{"type":"sync","afterSeq":N}` | `seq > N` replay 1회 → `synced` 1줄 → live. 다시 보내면 다시 replay(멱등) |

## 4. 권장 재접속 흐름 (sync-first)

```
1) ws = new WebSocket("/4ai/events/ws?slot=muse-vm&mode=wake&sync=1")
2) hello(JSON) 받고 → {type:"sync", afterSeq: <저장해 둔 마지막 seq>} 전송
3) wake × K (밀린 것) → {"type":"synced", ..., "gap":false} 도착
4) 이제부터 wake 1줄이 live 로 온다 → seq 를 저장하고 본문은 HTTP pull
   gap:true 이면 /4ai/board · /4ai/brief 를 한 번 새로 읽는다
```

- replay 루프와 `synced` 전환 사이에 `await` 가 없다 — DO 가 단일 스레드라 publish 가 끼어들지 못한다(Replay XOR Live).
- 전환 이후 publish 는 `synced` 를 본 소켓에만 live 로 간다.

## 5. 하위 호환 · 무료선

- **기존 클라이언트 무변경**: 옵션 없는 연결(`?slot=…`), SSE(`/4ai/events`), `resume`, `hello` 는 이전과 같은 프레임 · 같은 순서다. `oracle-muse-wake` · `muse-vm` · 감시 14슬롯(`sse_ws_wait.py`)은 그대로 돈다.
- WS 첨부(`serializeAttachment`)에 불리언 두 개(`wake`, `synced`)만 더한다(기존 slot · since 포함 200B 안쪽).
- 새 연결 · 새 DO · 새 타이머 · KV 쓰기 없음. wake 프레임은 본문을 안 실어 더 작다.
- 들어오는 `sync` · `mode` 메시지 1건은 기존 `hello` · `resume` 과 같은 DO 메시지 처리다(재접속당 1건).
- `/4ai/events?stats=1` 에 `ws_wake` · `ws_unsynced` 를 더한다(기존 칸 그대로).

## 6. 이 PR 밖에서 남은 일 (별도 단계)

- `sse_ws_wait.py`(감시 14슬롯) → `?mode=wake&sync=1` + 마지막 `seq` 저장(중복 에코 제거).
- 뮤즈 VM(`muse-vm`)·`oracle-muse-wake` → 같은 방식 전환.
- 실배포 후 `/ai/events?stats=1` 에서 `ws_wake` · `ws_unsynced` 로 확인.
