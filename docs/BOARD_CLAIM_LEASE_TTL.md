# Board claim exclusivity + `doing` Lease TTL (PR #104)

`POST /ai/board` (also `/4ai/board`) 의 `claim` 이 다른 주인의 진행 중인 일을 덮어쓰던 문제를 막고,
`doing` 상태에 **임차(lease) 만료 시각 `lease_until`** 을 붙인다.

## 규칙

- 기본 임차 TTL: `BOARD_DOING_LEASE_TTL_S = 1800`초(30분).
  요청 본문의 `lease_ttl_s` 로 바꿀 수 있고 **60..86400초** 로 자른다(숫자가 아니면 기본값).
- `action: "claim"`:
  - 일이 `state === "doing"` 이고 `owner` 가 있으며, 요청 주인(`nextOwner`)과 다르고
    `lease_until > now` (임차 살아 있음) 이면 **409 `already_claimed`** 로 거부한다.
    응답: `{ ok:false, error:"already_claimed", id, owner, lease_until }`.
  - 같은 주인의 재요청(renew)이나 임차가 끝난 뒤(`lease_until <= now`)의 인수는 허용한다.
  - 성공하면 `state="doing"` · `owner=nextOwner` · `lease_epoch += 1` · `lease_until = now + ttl`.
  - `lease_epoch` 를 명시했고 현재 값과 다르면 예전처럼 409 `stale_lease` (이 검사가 배타성 검사보다 먼저다).
- `action: "update"`:
  - `doing` 인 일의 주인을 다른 주인으로 바꾸려 할 때 살아 있는 임차가 있으면 409 `already_claimed`.
  - `doing` 을 벗어나면(`done` · `todo` · `blocked` · `dropped`) `lease_until = null`.
  - `doing` 으로 새로 들어가면 `lease_until = now + ttl` (주인이 바뀌며 들어가는 경우도 포함).
- 읽기(GET `/ai/board`, `/ai/board?id=`, `POST /ai/board/sync`):
  - 저장소를 바꾸지 않는다. 각 일에 `lease_until` (없으면 `null`) · `lease_expired` 를 싣는다.
  - `lease_expired` 는 `state === "doing"` 이고 `lease_until != null` 이고 `lease_until <= now` 일 때만 `true`.
- 하위 호환: `lease_until` 이 없던 옛 항목은 `lease_until: null` · `lease_expired: false` 로 읽히고,
  임차가 없는 것으로 보아 claim 인수가 그대로 허용된다. `lease_ttl_s` 를 생략한 기존 호출은 기본 1800초를 쓴다.

## 필드

| 필드 | 위치 | 뜻 |
| --- | --- | --- |
| `lease_until` | task (저장 · 응답) | 임차 만료 시각(유닉스 초). `null` 이면 임차 없음 |
| `lease_expired` | GET 응답 task | `doing` 인데 임차가 이미 끝났는지 (읽기 시점 계산) |
| `lease_ttl_s` | 요청(선택) | claim · doing 전환 때 임차 길이(초) · 60..86400 클램프 · 기본 1800 |
| `already_claimed` | 오류(409) | 다른 주인의 살아 있는 임차를 빼앗으려 할 때 · `owner` · `lease_until` 동봉 |

## PR #117 소유권 가드

`update` · `done` · `renew`(=`claim`) 의 `lease_epoch` / `expected_lease_epoch` / `expected_owner` 가드와 409 스냅샷은
`docs/BOARD_UPDATE_OWNERSHIP_GUARD.md` 를 본다. 임차가 끝난 `doing` 의 주인을 `update` 로 넘겨받을 때도 `lease_epoch` 가 하나 올라간다.

## 시험

`worker/test/local.test.mjs` 의 `16-BCL` 블록: 신규 claim · 타 주인 409 · 같은 주인 갱신 · 만료 뒤 인수 ·
GET `lease_expired` · TTL 클램프 · `done`/`blocked` 시 임차 해제 · 옛 항목(임차 없음) 호환 · update 경로.
