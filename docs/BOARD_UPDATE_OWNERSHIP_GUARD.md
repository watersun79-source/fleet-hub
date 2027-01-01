# Board update · done · renew 소유권 가드 (PR #117)

`POST /ai/board`(별칭 `/4ai/board`, MCP `update_board`)의 `update` · `done`(=`update` + `state:"done"`) ·
`claim`(같은 주인의 renew 포함) 경로에 **opt-in 소유권 가드**를 붙인다.
PR #104(`claim` 배타성 + `lease_until` 1800초)와 2026-12-29 펜싱 토큰(`lease_epoch`) 위에 얹으며,
가드 필드를 보내지 않는 기존 호출자는 **100% 예전과 같다**.

## 가드 필드 (요청, 선택)

| 필드 | 뜻 | 어긋나면 |
| --- | --- | --- |
| `lease_epoch` | 읽은 펜싱 토큰(0 이상 정수) | 409 `stale_lease` + 현재 스냅샷 |
| `expected_lease_epoch` | `lease_epoch` 의 별칭. 둘 다 보내면 같아야 한다 | 409 `stale_lease` / 둘이 다르거나 형식 나쁘면 400 `bad_lease_epoch` |
| `expected_owner` | 읽은 주인(`me` 는 부른 AI = `agent`). `BOARD_OWNERS` 밖이면 400 `bad_owner` | 409 `owner_mismatch` + 현재 스냅샷 |

- 검사는 **명시한 경우에만** 한다. 셋 다 생략하면 `lease_epoch` 검사도 · `expected_owner` 검사도 없다.
- `update` 에 가드 필드만 있고 바꿀 필드(`state` · `note` · `owner`)가 없으면 예전처럼 `200 {ok:true, unchanged:true}` (낙관적 잠금 확인).
- `claim` 의 `expected_owner` 는 저장된 `task.owner` 와 비교한다(부른 AI 와의 비교가 아니다 — `oracle` · 공유 토큰이 대신 쓰는 기존 경로를 막지 않는다).

## 409 거부 응답의 현재 스냅샷

`stale_lease` · `owner_mismatch` · `already_claimed` 모두 `ok:false` 와 함께 지금 판의 상태를 돌려준다(기존 필드는 그대로 두고 추가).

| 필드 | 뜻 |
| --- | --- |
| `error` | `stale_lease` · `owner_mismatch` · `already_claimed` (모두 HTTP 409) |
| `current_epoch` | `stale_lease` 의 기존 필드(= `lease_epoch`) |
| `lease_epoch` | 저장된 펜싱 토큰 |
| `owner` | 저장된 주인(없으면 `null`) |
| `lease_until` | 저장된 임차 만료 시각(유닉스 초, 없으면 `null`) |
| `lease_expired` | `doing` 인데 임차가 이미 끝났는지(`lease_until <= now`) |
| `expected_owner` | `owner_mismatch` 일 때 요청이 기대한 주인 |

## 경로별 규칙

- `update` (state=done 포함):
  - `lease_epoch` / `expected_lease_epoch` 불일치 → 409 `stale_lease`, `expected_owner` 불일치 → 409 `owner_mismatch`. 둘 다 저장소를 바꾸지 않는다(검사 순서: epoch → owner).
  - **주인 넘겨받기**: `doing` 인 일의 임차가 끝났거나 임차가 없을 때 `update` 로 `owner` 를 넘겨받으면 `lease_until = now + ttl` 을 새로 걸고 **`lease_epoch` 를 하나 올린다**(PR #117 보강). 이전에는 `claim` 만 epoch 를 올려서, `update` 로 주인이 바뀐 뒤 옛 주인이 같은 epoch 로 덮어쓸 수 있었다.
  - `doing` 을 벗어나면(`done` · `dropped` · `blocked` · `todo`) `lease_until = null`, epoch 는 그대로.
- `claim` (renew = 같은 주인이 다시 `claim`):
  - 위 `lease_epoch` · `expected_owner` 가드를 같은 순서로 검사한다.
  - 다른 주인의 살아 있는 임차는 예전처럼 409 `already_claimed`(+ `lease_epoch` 추가 동봉).
  - 성공하면 `lease_epoch += 1` · `lease_until = now + ttl`(기본 1800초).
- `done` · `renew` 는 별도 action 을 새로 만들지 않는다 — `done` 은 `update {state:"done"}`, `renew` 는 같은 주인의 `claim` 이다(둘 다 위 가드를 탄다).
- MCP `update_board` 스키마 · `boardWrite` 인자 화이트리스트에 `expected_lease_epoch` · `expected_owner` 를 추가했다.

## 하위 호환

- 새 필드를 보내지 않는 호출자(`muse_dispatch.py` · 오라클 · 피클 · 미니앱 등)는 한 글자도 다르게 동작하지 않는다.
- 기존 응답 필드 제거·이름 변경 없음(409 본문에 필드만 추가).
- `docs/BOARD_CLAIM_LEASE_TTL.md` 의 `already_claimed` · `stale_lease` · 임차 규칙은 그대로 유지된다.

## 시험

`worker/test/local.test.mjs` 의 `16-BOG` 블록 **27건**: 낡은 epoch update(done) 409 + 스냅샷 · `expected_lease_epoch` 별칭(맞음/틀림/둘 다 다름 400/형식 400) ·
`expected_owner`(불일치 409/`me` 해석/`bad_owner`/낙관적 잠금 unchanged) · `claim` renew 가드 · 임차 만료 뒤 `update` 주인 넘겨받기 epoch +1 ·
옛 주인 409 · 하위 호환(가드 생략 note·done) · MCP 스키마·경유 호출.
