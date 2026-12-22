# GitHub MCP 서버 — 읽기 전용 연결안 (2026-12-23 · 초안)

대표님 승인(12-23 04:46 KST): 붙일 수 있는지 확인하고, **읽기 전용부터**, 쓰기 도구는 끈다. 무료선 · 비밀값 평문 금지.
표기: [사실] = 문서·실측 확인, [미검증] = 아직 확인 못 함.

## 1. 붙일 수 있나 — 결론

- [사실] GitHub 공식 `github-mcp-server` 는 원격(호스팅)과 로컬 두 방식이 있다. 둘 다 **읽기 전용 모드**가 있어서 켜면 쓰기 도구가 목록에서 빠진다.
  - 원격: `https://api.githubcopilot.com/mcp/` + 헤더 `X-MCP-Readonly: true`, 또는 주소 끝을 `/readonly` 로(`…/mcp/readonly`, 묶음별 `…/mcp/x/repos/readonly` 등).
  - 로컬: `--read-only` 플래그 또는 `GITHUB_READ_ONLY=1`. 묶음은 `--toolsets` / `GITHUB_TOOLSETS`, 도구 하나씩은 `X-MCP-Tools`(원격).
  - 출처: github/github-mcp-server `docs/server-configuration.md`, GitHub 블로그 "A practical guide on how to use the GitHub MCP server".
- [사실] Claude 커넥터 목록 검색(12-23 04:47 KST)에서 GitHub 공식 커넥터는 나오지 않았다. 다만 검색이 목록 일부만 보므로 없다고 단정할 수는 없다. 이 계정에 설치된 GitHub 커넥터는 0개.
- [미검증] claude.ai '사용자 지정 커넥터'로 `…/mcp/readonly` 를 넣었을 때 GitHub 로그인(OAuth)이 되는지. 공개 자료 중에는 원격 서버 OAuth 를 온전히 지원하는 곳이 VS Code 뿐이라고 적힌 것도 있다(시점 불명).
- [사실] 주의: `github-mcp-server` v0.31.0 의 `http`(streamable-http) 모드에서 `--read-only` 가 안 먹는다는 버그 신고가 있다(이슈 #2156). 로컬로 띄울 때는 `stdio` 모드를 쓰거나, 쓰는 버전에서 도구 목록을 직접 확인한다.

## 2. 연결안 (안전한 순서)

### 안 A — Claude(claude.ai) 사용자 지정 커넥터 · 원격 읽기 전용 [추천 1순위, 시험 필요]

1. claude.ai 웹 → 설정 → 커넥터 → 사용자 지정 커넥터 추가.
2. 주소: `https://api.githubcopilot.com/mcp/x/repos/readonly` (저장소 읽기만). PR 까지 보려면 `…/mcp/readonly` 에 묶음 제한을 함께.
3. GitHub 로그인 화면에서 요청 권한을 읽고, 이 두 저장소(fleet-hub · ai-token-optimization)만 허용.
4. 연결 뒤 도구 목록에 `create_`·`update_`·`delete_`·`merge_`·`push_`·`fork_`·`add_` 로 시작하는 도구가 **하나도 없는지** 본다. 하나라도 있으면 바로 끊는다.
5. 커넥터 도구 권한에서 남은 도구도 '항상 묻기'로 둔다.
- 비용: GitHub 원격 MCP 자체 요금 [미검증 — 연결 전 GitHub 문서에서 확인]. Claude 쪽 추가 요금 없음.

### 안 B — 오라클 h1 로컬 서버 · stdio · 읽기 전용 + 세밀 권한 토큰 [허브·다른 AI 용, 다음 단계]

```
GITHUB_READ_ONLY=1 GITHUB_TOOLSETS=repos,pull_requests,actions \
  github-mcp-server stdio      # 토큰은 ~/.4ai-keys.env(chmod 600)의 GITHUB_PERSONAL_ACCESS_TOKEN 에서만 읽는다
```

- 이중 잠금: 서버 읽기 전용 모드 + **세밀 권한 PAT**(fine-grained, 두 저장소만, Contents·Metadata·Pull requests·Actions 모두 Read-only, 만료 30일). 서버에 버그가 있어도 토큰이 쓰기를 못 한다.
- 토큰 값은 파일로만 둔다. 판·채팅·예약 프롬프트·로그에 쓰지 않는다.
- Pickle Fleet Hub MCP 에 읽기 도구로 노출하는 건 별도 PR(시험 통과 뒤).

## 3. 확인 체크리스트 (연결 직후)

- [ ] 도구 목록에 쓰기 도구 0개 (위 접두어 기준)
- [ ] 쓰기 도구 이름으로 직접 호출하면 거절됨
- [ ] (안 B) GitHub 설정에서 PAT 권한이 전부 Read-only, 대상 저장소 2개
- [ ] 비밀값이 판·로그·공용 기억에 없음

## 4. 하지 않는 것

- 쓰기 도구 켜기 · 클래식 PAT(repo 전체 권한) 사용 · 토큰을 예약 프롬프트에 적기 · 유료 플랜 전환.
