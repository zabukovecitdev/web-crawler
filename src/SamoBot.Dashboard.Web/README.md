# SamoBot.Dashboard.Web

The dashboard frontend: React, TypeScript and Vite. It talks only to SamoBot.Dashboard.Api under `/api`, which signs people in with Google and forwards crawl calls to the core API.

Pages:

- **Crawls**: every crawl of the core API key (including crawls started over the API or MCP), and a dialog to start a new one
- **Crawl**: progress, the reasons pages were left out, and the cleaned Markdown of every page

## Run it

```bash
cp .env.example .env
npm ci
npm run dev
```

Without a backend, set `VITE_USE_MOCKS=true` and every endpoint is served from MSW fixtures.

With the dashboard API running on http://localhost:5090, either keep `VITE_API_BASE=http://localhost:5090` (CORS allows the Vite origin in Development), or set it to an empty value and `DEV_API_TARGET=http://localhost:5090` so the dev server forwards `/api`.

## Checks

```bash
npm run lint
npm run typecheck
npm test
npm run build
```
