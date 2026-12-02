#!/usr/bin/env bash
# Checks a running stack (docker compose up) end to end: the API probes, API auth, a real crawl of one public page,
# the stored page, its Markdown, search, and the dashboard with its /api proxy.
#   DASHBOARD_API_KEY=... scripts/smoke-test.sh
# SMOKE_URL (default https://example.com/) is the page to crawl; SMOKE_QUERY a word it contains. The crawl modes checks
# assume example.com has no sitemap. SMOKE_SPIDER_URL (default an IANA page) is a page that links to another host.
set -euo pipefail

API="${API:-http://127.0.0.1:5080}"
DASHBOARD="${DASHBOARD:-http://127.0.0.1:8081}"
URL="${SMOKE_URL:-https://example.com/}"
QUERY="${SMOKE_QUERY:-Example}"
SPIDER_URL="${SMOKE_SPIDER_URL:-https://www.iana.org/help/example-domains}"
KEY="${DASHBOARD_API_KEY:?Set DASHBOARD_API_KEY}"

pass() { printf '  PASS %s\n' "$1"; }
fail() { printf '  FAIL %s\n' "$1"; exit 1; }
api() { curl -fsS -H "X-Api-Key: $KEY" "$API$1"; }

wait_for() {
    local description="$1" seconds="$2"
    shift 2
    for _ in $(seq "$seconds"); do
        if "$@" > /dev/null 2>&1; then pass "$description"; return; fi
        sleep 1
    done
    fail "$description (gave up after ${seconds}s)"
}

start_crawl() {
    curl -fsS -H "X-Api-Key: $KEY" -H 'Content-Type: application/json' -d "$1" "$API/api/v1/crawls" | jq -r .token
}
crawl_status() { api "/api/v1/crawls/$1"; }
crawl_done() { [ "$(crawl_status "$1" | jq -r .done)" = true ]; }
crawl_hosts() { api "/api/v1/crawl-jobs/$1/links?filter=all&limit=200" | jq '[.items[].host] | unique | length'; }
job_status() { api "/api/v1/crawl-jobs/$1/progress" | jq -r .status; }
job_completed() { [ "$(job_status "$1")" = "Completed" ]; }
search_hit() { [ "$(api "/api/v1/search?q=$QUERY" | jq '.total')" -ge 1 ]; }

echo "API"
wait_for "API is ready (/health/ready)" 180 curl -fsS "$API/health/ready"
curl -fsS "$API/health/live" > /dev/null && pass "API is live (/health/live)" || fail "API /health/live failed"
wait_for "API answers with the API key" 60 api /api/v1/crawl-jobs
status=$(curl -s -o /dev/null -w '%{http_code}' "$API/api/v1/crawl-jobs")
[ "$status" = 401 ] && pass "API refuses a call without a key (401)" || fail "API without a key answered $status, expected 401"

echo "Crawl $URL"
job=$(curl -fsS -H "X-Api-Key: $KEY" -H 'Content-Type: application/json' \
    -d "{\"seedUrls\":[\"$URL\"],\"maxDepth\":0,\"maxUrls\":1,\"startImmediately\":true}" \
    "$API/api/v1/crawl-jobs" | jq -r .id)
[ -n "$job" ] && [ "$job" != null ] && pass "crawl job $job created and started" || fail "crawl job not created"
wait_for "job $job completes" 300 job_completed "$job"
crawled=$(api "/api/v1/crawl-jobs/$job/progress" | jq .crawled)
[ "$crawled" -ge 1 ] && pass "job $job crawled $crawled page(s)" || fail "job $job completed with 0 pages crawled"

echo "Search and stored page"
wait_for "search finds \"$QUERY\"" 120 search_hit
page=$(api "/api/v1/search?q=$QUERY" | jq -r '.items[0].pageId')
api "/api/v1/pages/$page" | jq -e '.parsed.title | length > 0' > /dev/null && pass "page $page has a parsed title" || fail "page $page has no parsed title"
api "/api/v1/pages/$page/markdown" | grep -qi "$QUERY" && pass "page $page converts to Markdown" || fail "page $page Markdown lacks \"$QUERY\""

echo "Crawl modes"
[ "$(api /api/v1/crawl-modes | jq -r '[.modes[].name] | join(",")')" = "page,site,spider" ] && pass "crawl modes lists page, site and spider" || fail "crawl modes list is wrong"
status=$(curl -s -o /dev/null -w '%{http_code}' -H "X-Api-Key: $KEY" -H 'Content-Type: application/json' \
    -d "{\"mode\":\"page\",\"url\":\"$URL\",\"linkLimit\":5}" "$API/api/v1/crawls")
[ "$status" = 400 ] && pass "a locked setting is refused (400)" || fail "a locked setting answered $status, expected 400"
token=$(start_crawl "{\"mode\":\"page\",\"url\":\"$URL\"}")
[ -n "$token" ] && [ "$token" != null ] && pass "single page crawl $token started" || fail "single page crawl not started"
wait_for "single page crawl completes" 300 crawl_done "$token"
[ "$(crawl_status "$token" | jq -r .status)" = completed ] && pass "single page crawl completed" || fail "single page crawl did not complete"
markdown=$(crawl_status "$token" | jq -r .result.markdownUrl)
api "$markdown" | grep -qi "$QUERY" && pass "single page result Markdown contains \"$QUERY\"" || fail "single page Markdown lacks \"$QUERY\""

token=$(start_crawl "{\"mode\":\"site\",\"url\":\"$URL\"}")
[ -n "$token" ] && [ "$token" != null ] && pass "whole site crawl $token started" || fail "whole site crawl not started"
wait_for "whole site crawl completes" 300 crawl_done "$token"
[ "$(crawl_status "$token" | jq -r .status)" = completed ] && pass "whole site crawl completed" || fail "whole site crawl did not complete"
[ "$(crawl_status "$token" | jq -r '.sitemap.urls')" = 0 ] && pass "whole site crawl found no sitemap" || fail "whole site crawl sitemap: $(crawl_status "$token" | jq -c .sitemap)"

spider_hosts() { [ "$(crawl_hosts "$1")" -ge 2 ]; }
token=$(start_crawl "{\"mode\":\"spider\",\"url\":\"$SPIDER_URL\",\"linkLimit\":50,\"maxDepth\":1}")
[ -n "$token" ] && [ "$token" != null ] && pass "spider crawl $token started" || fail "spider crawl not started"
spider_job=$(crawl_status "$token" | jq -r .jobId)
wait_for "spider crawl reaches a second host" 180 spider_hosts "$spider_job"
curl -fsS -H "X-Api-Key: $KEY" -H 'Content-Type: application/json' -d '{"action":"cancel"}' "$API/api/v1/crawl-jobs/$spider_job/actions" > /dev/null \
    && pass "spider crawl $spider_job cancelled" || fail "spider crawl $spider_job could not be cancelled"

echo "Dashboard"
curl -fsS "$DASHBOARD/" | grep -qi '<html' && pass "dashboard serves the app" || fail "dashboard did not serve HTML"
curl -fsS -H "X-Api-Key: $KEY" "$DASHBOARD/api/v1/crawl-jobs" > /dev/null && pass "dashboard proxies /api to the API" || fail "dashboard /api proxy failed"

echo "All checks passed."
