#!/usr/bin/env bash
# Checks a running stack (docker compose up) end to end: the API probes, API auth, a real crawl of one public page,
# its clean Markdown, idempotent replay, a small site crawl, the crawl list, the MCP endpoint and the dashboard.
#   SAMOBOT_API_KEY=... scripts/smoke-test.sh
# SMOKE_URL (default https://example.com/) is the page to crawl; SMOKE_QUERY a word it contains. Nothing here depends on
# what a third-party site serves beyond that: whether a sitemap exists is not asserted.
set -euo pipefail

API="${API:-http://127.0.0.1:5080}"
DASHBOARD="${DASHBOARD:-http://127.0.0.1:8081}"
URL="${SMOKE_URL:-https://example.com/}"
QUERY="${SMOKE_QUERY:-Example}"
KEY="${SAMOBOT_API_KEY:?Set SAMOBOT_API_KEY}"
CONVERSATION="smoke-$(date +%s)-$RANDOM"

pass() { printf '  PASS %s\n' "$1"; }
fail() { printf '  FAIL %s\n' "$1" >&2; exit 1; }
call() { curl -sS --fail-with-body -H "X-Api-Key: $KEY" "$@"; }
api() {
    local body
    body=$(call "$API$1") || { printf '  GET %s answered: %s\n' "$1" "$body" >&2; return 1; }
    printf '%s' "$body"
}
post() {
    local body
    body=$(call -H 'Content-Type: application/json' -d "$2" "$API$1") || fail "POST $1 $2 answered: $body"
    printf '%s' "$body"
}

wait_for() {
    local description="$1" seconds="$2"
    shift 2
    for _ in $(seq "$seconds"); do
        if "$@" > /dev/null 2>&1; then pass "$description"; return; fi
        sleep 1
    done
    "$@" || true
    fail "$description (gave up after ${seconds}s)"
}

crawl_status() { api "/v1/crawls/$1"; }
crawl_done() { crawl_status "$1" | tee /dev/stderr | jq -e '.done == true' > /dev/null; }
expect_status() {
    local expected="$1" description="$2" path="$3" body="${4:-}" out code
    out=$(curl -s -w '\n%{http_code}' -H "X-Api-Key: $KEY" -H 'Content-Type: application/json' ${body:+-d "$body"} "$API$path")
    code=${out##*$'\n'}
    [ "$code" = "$expected" ] && pass "$description ($expected)" || fail "$description answered $code, expected $expected: ${out%$'\n'*}"
}

echo "API"
wait_for "API is ready (/health/ready)" 180 curl -sS --fail-with-body "$API/health/ready"
curl -sS --fail-with-body "$API/health/live" > /dev/null && pass "API is live (/health/live)" || fail "API /health/live failed"
code=$(curl -s -o /dev/null -w '%{http_code}' "$API/v1/crawls/00000000-0000-0000-0000-000000000000")
[ "$code" = 401 ] && pass "API refuses a call without a key (401)" || fail "API without a key answered $code, expected 401"
expect_status 400 "a request without a conversation id is refused" /v1/crawls "{\"url\":\"$URL\"}"

echo "Page crawl of $URL"
request="{\"conversationId\":\"$CONVERSATION\",\"url\":\"$URL\"}"
id=$(post /v1/crawls "$request" | jq -r .id)
[ -n "$id" ] && [ "$id" != null ] && pass "page crawl $id started" || fail "page crawl not started"
[ "$(post /v1/crawls "$request" | jq -r .id)" = "$id" ] && pass "the same conversation and URL replay crawl $id" || fail "replay gave another crawl"
expect_status 422 "the same key with other options is refused" /v1/crawls "{\"conversationId\":\"$CONVERSATION\",\"url\":\"$URL\",\"scope\":\"site\"}"
wait_for "page crawl completes" 300 crawl_done "$id"
[ "$(crawl_status "$id" | jq -r .status)" = completed ] && pass "page crawl completed" || fail "page crawl did not complete: $(crawl_status "$id")"
content=$(api "/v1/crawls/$id/content")
[ "$(jq '.items | length' <<< "$content")" = 1 ] && pass "page crawl has one page of content" || fail "page crawl content: $content"
grep -qi "$QUERY" <<< "$(jq -r '.items[0].markdown' <<< "$content")" && pass "the Markdown contains \"$QUERY\"" || fail "the Markdown lacks \"$QUERY\""

echo "Site crawl of $URL"
id=$(post /v1/crawls "{\"conversationId\":\"$CONVERSATION-site\",\"url\":\"$URL\",\"scope\":\"site\",\"maxPages\":3,\"maxDepth\":1}" | jq -r .id)
[ -n "$id" ] && [ "$id" != null ] && pass "site crawl $id started" || fail "site crawl not started"
wait_for "site crawl completes" 300 crawl_done "$id"
crawl_status "$id" | jq -e '.progress.discovered <= 3 and .progress.pages >= 1' > /dev/null \
    && pass "site crawl stayed within 3 pages" || fail "site crawl passed its limit: $(crawl_status "$id")"

echo "List"
api "/v1/crawls?limit=50" | jq -e --arg id "$id" '[.items[].id] | index($id) != null' > /dev/null \
    && pass "the crawl list shows site crawl $id" || fail "the crawl list lacks $id"

echo "MCP"
tools=$(curl -sS --fail-with-body -H "Authorization: Bearer $KEY" -H 'Content-Type: application/json' -H 'Accept: application/json, text/event-stream' \
    -d '{"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}}' "$API/mcp" | sed -n 's/^data: //p')
[ "$(jq -r '[.result.tools[].name] | sort | join(",")' <<< "$tools")" = "get_crawl_content,get_crawl_status,start_crawl" ] \
    && pass "MCP lists start_crawl, get_crawl_status and get_crawl_content" || fail "MCP tools: $tools"

echo "Dashboard"
wait_for "dashboard serves the app" 120 curl -sS --fail-with-body -o /dev/null "$DASHBOARD/"
code=$(curl -s -o /dev/null -w '%{http_code}' "$DASHBOARD/api/v1/me")
[ "$code" = 401 ] && pass "dashboard API answers through nginx and needs a session (401)" || fail "dashboard /api/v1/me answered $code, expected 401"
code=$(curl -s -o /dev/null -w '%{http_code}' -H "X-Api-Key: $KEY" "$DASHBOARD/api/v1/crawls")
[ "$code" = 401 ] && pass "dashboard API ignores the core key (401)" || fail "dashboard with the core key answered $code, expected 401"

echo "All checks passed."
