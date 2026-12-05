#!/usr/bin/env bash
# Cloudflare Workers 배포 — (A) npx wrangler 경로. 토큰은 환경변수로만 받는다.
#   CF_API_TOKEN=... CF_ACCOUNT_ID=... ./deploy_cloudflare.sh
# 사전: npx wrangler login 대신 API 토큰을 쓴다(대시보드 > My Profile > API Tokens > Edit Cloudflare Workers).
set -euo pipefail
cd "$(dirname "$0")/../worker"

: "${CF_API_TOKEN:?CF_API_TOKEN 필요}"
: "${CF_ACCOUNT_ID:?CF_ACCOUNT_ID 필요}"
export CLOUDFLARE_API_TOKEN="$CF_API_TOKEN"
export CLOUDFLARE_ACCOUNT_ID="$CF_ACCOUNT_ID"
export PATH="/workspace/tmp/node/bin:$PATH"

echo "1) KV 네임스페이스 확인/생성"
KV_ID=$(npx --yes wrangler@4 kv namespace list | node -e '
let s="";process.stdin.on("data",d=>s+=d).on("end",()=>{
  try{const a=JSON.parse(s);const hit=a.find(x=>x.title&&x.title.includes("FLEET_KV"));console.log(hit?hit.id:"");}
  catch(e){console.log("");}
})')
if [ -z "$KV_ID" ]; then
  npx --yes wrangler@4 kv namespace create FLEET_KV
  echo "생성된 KV id 를 wrangler.toml 에 넣고 다시 실행하라"; exit 1
fi
echo "   KV: $KV_ID"

echo "2) HUB_TOKEN 시크릿 설정(없으면 생성)"
if [ ! -f ../.hub-token ]; then
  head -c 32 /dev/urandom | od -An -tx1 | tr -d ' \n' > ../.hub-token
  chmod 600 ../.hub-token
fi
npx --yes wrangler@4 secret put HUB_TOKEN < ../.hub-token

echo "3) 배포"
npx --yes wrangler@4 deploy

echo "4) cron 확인"
npx --yes wrangler@4 deployments status || true
