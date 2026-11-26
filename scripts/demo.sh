#!/usr/bin/env bash
# Submit sample posts to a running server and show the results.
set -euo pipefail
BASE=${BASE:-http://localhost:8080}

IDS=()
post() {
  local out
  out=$(curl -s -X POST "$BASE/v1/posts" -H 'Content-Type: application/json' -d "$1")
  echo "$out"
  IDS+=("$(echo "$out" | sed -n 's/.*"post_id":\([0-9]*\).*/\1/p')")
}

echo "== 1. normal multimodal post"
post '{"idempotency_key":"demo-1","author_id":1,"text":"周末去 hiking 顺便拍了很多 photography","images":["https://img.mock/hiking/1.jpg","https://img.mock/photography/2.jpg"]}'
echo "== 2. same idempotency key again (upstream retry) -> duplicate=true, same post_id"
post '{"idempotency_key":"demo-1","author_id":1,"text":"周末去 hiking 顺便拍了很多 photography","images":["https://img.mock/hiking/1.jpg"]}'
echo "== 3. cat post"
post '{"idempotency_key":"demo-2","author_id":2,"text":"我家 cat 今天超级可爱","images":["https://img.mock/cat/7.jpg"]}'
echo "== 4. spam post -> rejected by moderation"
post '{"idempotency_key":"demo-3","author_id":3,"text":"加我领取福利 scam 链接"}'

sleep 3
for id in $(printf "%s\n" "${IDS[@]}" | sort -un); do
  echo "== GET /v1/posts/$id"
  curl -s "$BASE/v1/posts/$id" | python3 -m json.tool --no-ensure-ascii 2>/dev/null || curl -s "$BASE/v1/posts/$id"
done
echo "== GET /v1/stats"
curl -s "$BASE/v1/stats" | python3 -m json.tool --no-ensure-ascii 2>/dev/null | head -80
