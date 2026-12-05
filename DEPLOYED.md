# 배포 기록 — 2026-12-06 (KST)

모든 무료 티어. 카드 등록 0건, 유료 전환 0건, 광고/제3자 제공 동의 0건.

| 구성 | 주소 | 플랜 | 검증 |
|---|---|---|---|
| Cloudflare Worker `pickle-fleet-hub` | https://pickle-fleet-hub.watersun79.workers.dev | Workers Free (계정 `23ded43818894c2544f28cce5a0adbe3`) | `/health` 200 · `/push` 무토큰 401 · `/status` 두 노드 ok · cron `*/5` 실측 tick |
| Cloudflare KV `FLEET_KV` | (비공개) `ccd997cfa17f4d968aa247f3f3589023` | KV Free 1GB | `nodes` = `["h1","h2"]` 확인 |
| Oracle 1호기 `h1` | 132.145.127.123 | Always Free | 크론 `2-59/5` → push 200, 로그 확인 |
| Oracle 2호기 `h2` | 168.110.58.196 | Always Free | 크론 `4-59/5` → push 200, 로그 확인 |
| Render 웹서비스 `pickle-fleet-view` | https://pickle-fleet-view.onrender.com | Free (0.1 CPU/512MB, 카드 없음) | `/health` 200 · 대시보드에 h1/h2 실데이터 렌더 |
| 소스 | https://github.com/watersun79-source/fleet-hub (public) | — | 개인정보·토큰 0건 |

## 운영 파라미터

- 워커 크론: 5분마다. KV 쓰기 ≈ 576~864/일(한도 1,000/일 안).
- 호기 CPU: `cpu_pct` 는 `/proc/stat` 1초 델타(실측 h1 100%, h2 99.5%). 실제로 두 호기 모두 python 워커 3~4개가 34~52%씩 쓰고 있다(`ps` 확인).
- Render 깨우기: **25분에 1회**(무료 인스턴스 시간 750h/월 공유 — 상시 가동 720h 는 다른 서비스를 굶김). 그래서 콜드스타트는 최대 1분.
- 노드 침묵 판정: 20분(1200초).
- 토큰 인증: `Authorization: Bearer <HUB_TOKEN>`, 토큰은 워커 시크릿과 호기 `~/.fleet-hub-token`(600)에만 존재.

## 되돌리기

- 워커: 대시보드 Workers & Pages → pickle-fleet-hub 삭제, KV FLEET_KV 삭제.
- 호기: `crontab -e` 에서 `# pickle-fleet-hub` 블록 두 줄 삭제, `~/pickle-memory/tools/fleet_push.py`·`~/.fleet-hub-token` 삭제.
- Render: 서비스 Settings → Delete Service.
