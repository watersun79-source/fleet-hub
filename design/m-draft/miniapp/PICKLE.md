# 피클 미니앱 메인화면 — 넣는 법

2026-12-11 사용자 결정: 피클 미니앱 메인화면은 **1번(Claude 초안) 그대로**. 피클이 다시 그린 화면(`pickle-redrawn.png`)은 쓰지 않는다.
맞는 모습: `base/main.png`(밝음) · `base/main-dark.png`(어두움) — 아이폰 12 Pro 전체 화면, 위 피클 메뉴 포함.

## 넣는 법
1. 이 파일 내용을 미니앱 HTML로 **한 글자도 바꾸지 말고** 넣는다(26KB 한 파일, 바깥 요청 · 글꼴 · 그림 파일 없음):
   https://raw.githubusercontent.com/watersun79-source/fleet-hub/claude/m-two-lines/design/m-draft/miniapp/base/m-mini.html
2. 다시 그리지 않는다. 글꼴 · 굵기 · CSS 를 덧씌우지 않는다. 입력 칸을 피클 것으로 바꾸지 않는다.
3. 주소 뒤 값은 보통 필요 없다(아이폰 12 Pro 기본값으로 맞음 — 위 110px, 아래 홈 막대 34px). 피클 메뉴와 맨 위 칸이 겹치거나 많이 떨어지면 `?top=<상태 막대 + 메뉴 높이 px>`, 입력 칸이 홈 막대에 닿으면 `?bottom=34`.

## 넣은 뒤 확인 — 다시 그린 화면에서 달라졌던 것
| 항목 | 맞음(1번) | 다시 그린 화면 |
|---|---|---|
| 맨 위 칸 시작 | 117px | 117px(같음) |
| 입력 칸 | 한 덩어리 52px: ＋ · 안내 글 · 마이크(선 아이콘) · 파란 음성 단추 44px | 41px, ＋ 가 칸 밖, 마이크가 🎙️ 이모지 |
| 결론 카드 ↔ 입력 칸 | 13px | 32px |
| AI 요약 | 3줄 | 2줄 |
| 글씨 | 본문 보통 굵기 | 전체 굵게 |
| 결론 카드 | "결론" 글자 있음 | 없음 |
| CPU 막대 | 초록(우리 몫) + 빗금(클라우드 몫) | 빗금만 |
| 할 일 칸 | 세로 구분선 있음 | 없음 |
| 카드 ＞ 표시 | 없음(누를 기능 없는 화면) | 있음 |

## 그대로 넣을 수 없을 때
스스로 다시 그리지 말고, 무엇이 안 되는지(예: HTML 크기 제한, `<script>` 금지, CSS `zoom` 안 됨, 안전 영역 값 없음)만 #33 에 한 줄로 남긴다. Claude 가 그 조건에 맞춰 파일을 고친다.

## 참고
- AI 네 칸의 요약이 똑같은 것은 "가장 긴 경우" 시험용 예시 데이터라서다. 실제 연결 때는 AI마다 하는 일(`/4ai/glance` 의 `ais[].job`)이 따로 나온다.

## 작동판(실제 데이터) — 2026-12-11 07:4x 정적판 다음 단계
- 파일: https://raw.githubusercontent.com/watersun79-source/fleet-hub/claude/m-two-lines/design/m-draft/miniapp/live/m-live.html (약 100KB, 바깥 요청은 허브 `/4ai/glance` 하나)
- 정적판을 올린 **같은 미니앱에 바꿔 넣는다** — 한 글자도 바꾸지 않는다. 생김새는 정적판과 같고, 숫자 · 글이 허브 실제 값으로 바뀐다(1분마다 새로 읽음). 눌러도 아무 일 없는 것이 맞다(서브 화면은 다음 단계).
- 확인: 맨 위가 "정상 · 주의 · 위급" 중 하나이고 AI 네 칸 남은 %가 `/4ai/glance` 의 `100 − ais[].ring`(ring = 쓴 %)과 같으면 작동.
- 안 될 때: 맨 위 "끊김" + "허브에 닿지 못했다" = 미니앱이 바깥 주소를 막음. "확인 중"에서 멈춤 = 스크립트를 막음. 화면이 하얌 = 파일 크기 · 형식 제한. 스스로 고치지 말고 어느 것인지만 알린다.
- 2026-12-11 08:47 첫 시험: 카드가 아래로 밀리고 "끊김". 맞춤을 고치고 진단 칸을 넣은 새 파일로 같은 주소를 바꿨다 — 다시 같은 미니앱에 바꿔 넣는다. 또 "끊김"이면 가운데 진단 칸이 뜬다(사용자가 찍어 보낸다).

## 백엔드(app.py) — 2026-12-11 09:04 두 번째 시험 뒤
피클 미니앱은 바깥 주소가 모두 막혀 있다(`connect-src` · `script-src-elem`). 같은 폴더 Flask 백엔드만 부를 수 있으므로 허브 값을 백엔드가 대신 읽는다.
1. 같은 미니앱 폴더에 두 파일을 넣는다(둘 다 한 글자도 바꾸지 않는다):
   - 화면: https://raw.githubusercontent.com/watersun79-source/fleet-hub/claude/m-two-lines/design/m-draft/miniapp/live/m-live.html
   - 백엔드: https://raw.githubusercontent.com/watersun79-source/fleet-hub/claude/m-two-lines/design/m-draft/miniapp/live/app.py (`app.py` 라는 이름으로)
2. 화면은 `fetch("api/glance")` 를 부르고, `app.py` 의 `/api/glance` 가 허브 `/4ai/glance` 를 읽어 그대로 돌려준다.
3. SKILL.md 의 백엔드 규칙(라우트 접두 · 실행 방법 · 앱 이름)이 다르면 **`app.py` 의 Flask 틀만** 맞춘다. 허브 주소 · 읽는 주소 목록 · 읽기 전용은 그대로. 토큰 · 비밀 값은 넣지 않는다.
4. 확인: 화면 맨 위가 "정상 · 주의 · 위급" 중 하나. 또 "끊김"이면 가운데 진단 칸의 "fetch"와 "XHR" 줄에 까닭이 나온다(예: `HTTP 502 · {"ok": false, "error": ...}` = 백엔드가 허브에 못 닿음).
