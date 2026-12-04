#!/usr/bin/env bash
# Checks a running stack (docker compose up) end to end: the API probes, API auth, a real crawl of one public page,
# the stored page, its Markdown, search, and the dashboard with its /api proxy.
#   DASHBOARD_API_KEY=... scripts/smoke-test.sh
# SMOKE_URL (default https://example.com/) is the page to crawl; SMOKE_QUERY a word it contains. SMOKE_SPIDER_URL (default
# an IANA page) is a page with several links for the spider limit check. Nothing here depends on what a third-party site
# serves beyond that: whether a sitemap exists is not asserted, and the cross-host behaviour is covered by the tests.
set -euo pipefail

API="${API:-http://127.0.0.1:5080}"
DASHBOARD="${DASHBOARD:-http://127.0.0.1:8081}"
URL="${SMOKE_URL:-https://example.com/}"
QUERY="${SMOKE_QUERY:-Example}"
SPIDER_URL="${SMOKE_SPIDER_URL:-https://www.iana.org/help/example-domains}"
KEY="${DASHBOARD_API_KEY:?Set DASHBOARD_API_KEY}"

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

start_crawl() { post /api/v1/crawls "$1" | jq -r .token; }
crawl_status() { api "/api/v1/crawls/$1"; }
crawl_done() { crawl_status "$1" | tee /dev/stderr | jq -e '.done == true' > /dev/null; }
job_status() { api "/api/v1/crawl-jobs/$1/progress" | jq -r .status; }
job_completed() {
    local current
    current=$(job_status "$1")
    echo "job $1 is $current" >&2
    [ "$current" = "Completed" ]
}
search_hit() { [ "$(api "/api/v1/search?q=$QUERY" | jq '.total')" -ge 1 ]; }
expect_status() {
    local expected="$1" description="$2" path="$3" body="${4:-}" out code
    out=$(curl -s -w '\n%{http_code}' -H "X-Api-Key: $KEY" -H 'Content-Type: application/json' ${body:+-d "$body"} "$API$path")
    code=${out##*$'\n'}
    [ "$code" = "$expected" ] && pass "$description ($expected)" || fail "$description answered $code, expected $expected: ${out%$'\n'*}"
}

echo "API"
wait_for "API is ready (/health/ready)" 180 curl -sS --fail-with-body "$API/health/ready"
curl -sS --fail-with-body "$API/health/live" > /dev/null && pass "API is live (/health/live)" || fail "API /health/live failed"
wait_for "API answers with the API key" 60 api /api/v1/crawl-jobs
code=$(curl -s -o /dev/null -w '%{http_code}' "$API/api/v1/crawl-jobs")
[ "$code" = 401 ] && pass "API refuses a call without a key (401)" || fail "API without a key answered $code, expected 401"

echo "Crawl $URL"
job=$(post /api/v1/crawl-jobs "{\"seedUrls\":[\"$URL\"],\"maxDepth\":0,\"maxUrls\":1,\"startImmediately\":true}" | jq -r .id)
[ -n "$job" ] && [ "$job" != null ] && pass "crawl job $job created and started" || fail "crawl job not created"
wait_for "job $job completes" 300 job_completed "$job"
crawled=$(api "/api/v1/crawl-jobs/$job/progress" | jq .crawled)
[ "$crawled" -ge 1 ] && pass "job $job crawled $crawled page(s)" || fail "job $job completed with 0 pages crawled"

echo "Search and stored page"
wait_for "search finds \"$QUERY\"" 120 search_hit
page=$(api "/api/v1/search?q=$QUERY" | jq -r '.items[0].pageId')
api "/api/v1/pages/$page" | jq -e '.parsed.title | length > 0' > /dev/null && pass "page $page has a parsed title" || fail "page $page has no parsed title"
grep -qi "$QUERY" <<< "$(api "/api/v1/pages/$page/markdown")" && pass "page $page converts to Markdown" || fail "page $page Markdown lacks \"$QUERY\""

echo "Crawl modes"
modes=$(api /api/v1/crawl-modes)
[ "$(jq -r '[.modes[].name] | sort | join(",")' <<< "$modes")" = "page,site,spider" ] && pass "crawl modes lists page, site and spider" || fail "crawl modes list is wrong: $modes"
expect_status 400 "a locked setting is refused" /api/v1/crawls "{\"mode\":\"page\",\"url\":\"$URL\",\"linkLimit\":5}"

token=$(start_crawl "{\"mode\":\"page\",\"url\":\"$URL\"}")
[ -n "$token" ] && [ "$token" != null ] && pass "single page crawl $token started" || fail "single page crawl not started"
wait_for "single page crawl completes" 300 crawl_done "$token"
[ "$(crawl_status "$token" | jq -r .status)" = completed ] && pass "single page crawl completed" || fail "single page crawl did not complete: $(crawl_status "$token")"
markdown=$(crawl_status "$token" | jq -r '.result.markdownUrl // empty')
[ -n "$markdown" ] || fail "single page crawl has no result.markdownUrl: $(crawl_status "$token")"
grep -qi "$QUERY" <<< "$(api "$markdown")" && pass "single page result Markdown contains \"$QUERY\"" || fail "single page Markdown lacks \"$QUERY\""

token=$(start_crawl "{\"mode\":\"site\",\"url\":\"$URL\"}")
[ -n "$token" ] && [ "$token" != null ] && pass "whole site crawl $token started" || fail "whole site crawl not started"
wait_for "whole site crawl completes" 300 crawl_done "$token"
[ "$(crawl_status "$token" | jq -r .status)" = completed ] && pass "whole site crawl completed" || fail "whole site crawl did not complete: $(crawl_status "$token")"
crawl_status "$token" | jq -e '.sitemap != null' > /dev/null && pass "whole site crawl was seeded from its sitemaps" || fail "whole site crawl has no sitemap state: $(crawl_status "$token")"

token=$(start_crawl "{\"mode\":\"spider\",\"url\":\"$SPIDER_URL\",\"linkLimit\":3,\"maxDepth\":1}")
[ -n "$token" ] && [ "$token" != null ] && pass "spider crawl $token started" || fail "spider crawl not started"
wait_for "spider crawl completes" 300 crawl_done "$token"
[ "$(crawl_status "$token" | jq -r .status)" = completed ] && pass "spider crawl completed" || fail "spider crawl did not complete: $(crawl_status "$token")"
crawl_status "$token" | jq -e '.counts.discovered <= 3' > /dev/null && pass "spider crawl stopped at its link limit" || fail "spider crawl passed its limit of 3: $(crawl_status "$token")"

echo "Dashboard"
call "$DASHBOARD/" | grep -qi '<html' && pass "dashboard serves the app" || fail "dashboard did not serve HTML"
call "$DASHBOARD/api/v1/crawl-jobs" > /dev/null && pass "dashboard proxies /api to the API" || fail "dashboard /api proxy failed"

echo "All checks passed."
