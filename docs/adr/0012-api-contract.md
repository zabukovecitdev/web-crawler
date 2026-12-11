# 0012. API contract

Status: Accepted

## Context

`docs/api-contract.md` describes the HTTP API. The records live in `SamoBot.Core.Contracts`; the dashboard (ADR 0020) uses them
through `CoreApiClient` and holds the same shapes in TypeScript in `SamoBot.Dashboard.Web/src/types/api.ts`.

## Decision

- The JSON shapes are `CrawlDto` and `ContentDto` (`SamoBot.Core.Api/Contracts`), described in `docs/api-contract.md`. The REST API and
  the MCP tools return the same records through `CrawlMapper`, so an agent reads one shape whichever way it calls.
- `CrawlsControllerTests` and `CrawlToolsTests` pin the fields that clients read: `id`, `status`, `done`, `progress`, `error`,
  `links`, `items[].markdown` and `nextCursor`. Renaming one is a breaking change.
- Status and scope values are lower-case words (`running`, `site`). The reasons in `progress.excludedBy` are the strings of the
  frontier (`robots`, `noindex`, ...); renaming one is a breaking change too.
- The cursor of the content is opaque (base64url of the last page id). A cursor the API did not make answers 400.
- A replay is `200` with `Idempotent-Replayed: true`, a new crawl `202`, both with `Location`, so a client that retries a
  `POST` after a lost answer sees the same crawl.
