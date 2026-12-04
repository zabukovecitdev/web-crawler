# 0017. Health probes and graceful shutdown

Status: Accepted (2026-12)

## Context

An orchestrator needs to know whether the API and the worker are still starting, stuck, or able to take traffic. Stopping the worker
cancelled its running batches, so their leased URLs waited 5 minutes before anyone claimed them again.

## Decision

**Probes (`SamoBot.Hosting`, `HealthExtensions`).** The API and the worker serve three anonymous routes that answer only
`Healthy` or `Unhealthy`:

| Route | Checks | Fails when |
|---|---|---|
| `/health/startup` | `started` (`HostStartedCheck`) | the host has not started every hosted service |
| `/health/live` | API: none. Worker: `loops` (`LoopHeartbeatCheck`) | API: the process cannot answer HTTP. Worker: a loop finished no batch in 10 minutes |
| `/health/ready` | `started`, `postgres` (`PostgresHealthCheck`, 3-second timeout) | still starting, or PostgreSQL does not answer |

- Liveness and startup check no other service: a restart does not repair PostgreSQL, and would restart every replica at once.
- Meilisearch and the storage are not checked: most of the API works without them.
- The routes call `DisableRateLimiting()`, because frequent probes from one address would use up the anonymous bucket (ADR 0009).
- The reason of a failed check is only logged, because the routes are anonymous.

**The worker serves HTTP only for the probes.** It runs on `WebApplication` (the `aspnet` image) and maps nothing else.
Without a loop check its liveness would only prove that Kestrel answers, while the real failure of a worker is a batch that
never ends. `PollingWorker` beats `LoopHeartbeats` after every batch (also after an empty or failed one, about once a second
when idle) and forgets its loop when it stops. A loop is stalled after `LoopHeartbeatCheck.StallAfter` (10 minutes), twice the
5-minute lease of a crawl or parse batch: a batch that runs longer has already lost its claims. The worker listens on port 8080
in the image (`ASPNETCORE_HTTP_PORTS`) and on `http://localhost:5000` with `dotnet run`. Compose binds it to `127.0.0.1`,
because Chrome, which renders untrusted pages, shares the `browser` network with the worker.

**Shutdown timeout.** The host reads `ShutdownTimeoutSeconds` and `ServicesStopConcurrently` from `appsettings.json`
(`HostOptions`). Both the API and the worker allow 20 seconds, which leaves 10 seconds of the Kubernetes default grace period
(30 s) for the runtime to exit before SIGKILL. Compose sets `stop_grace_period` to the same 30 s, because Docker's default of
10 s would kill them first. 20 seconds covers a plain HTTP crawl batch (20 fetches in parallel, each at most 20 s, ADR 0003);
a batch with a JavaScript render (up to 45 s) may be cancelled, and its URLs are claimed again after the lease. The worker
stops its loops concurrently, so that no loop claims new work while another one finishes.

**The worker finishes its batch (`PollingWorker.StopAsync`).** The stop token only ends the loop and its waits. The running
batch has its own token, which is cancelled only when the shutdown timeout runs out (`LogBatchAborted`). Then the leases
expire and the work is claimed again, as after a crash (ADR 0004).

**Kubernetes settings live in the deploy repository.** This repository publishes the images (`ghcr.io/zabukovecitdev/web-crawler/<image>:<commit sha>`)
and no manifests. The deploy repository must set the following, because the numbers depend on `appsettings.json` here.

- **Grace period and preStop.** Kubernetes runs the preStop hook inside the grace period and sends SIGTERM only after it.
  The API needs a `sleep` preStop of 5 seconds: the endpoint controller and kube-proxy (or an ingress) learn about a
  terminating pod a few seconds late, and without the sleep the API would refuse requests still routed to it. Its grace
  period is then 35 seconds: 5 for the sleep, 20 for `ShutdownTimeoutSeconds`, 10 for the runtime to exit. The worker has no
  preStop: no Service routes to it, and every second of a sleep would come out of the 20 seconds its running batch has to
  finish. It keeps the 30-second default.
- **`sleep`, not `exec`.** The native `sleep` action (Kubernetes 1.30 or later) needs no shell or `sleep` binary in the
  image, so the `aspnet` image can later move to a distroless or chiseled base.
- **Probes.** Timeouts are 5 seconds, above the 3-second PostgreSQL check. The startup probe allows 150 seconds (30 x 5 s)
  before liveness takes over. The worker's liveness probe runs every 30 seconds, because its own check already waits 10
  minutes for a stalled loop. The worker's readiness probe makes a rolling update wait until the new pod reaches PostgreSQL.
- **The worker listens on all interfaces in the pod** (port 8080 from the image). The kubelet probes the pod IP, so the Compose
  binding to `127.0.0.1` does not apply, and Chrome is not in the pod.
- **Migrations** (`samobot-migrations`) run to completion before a rollout of the worker or the API.

The container settings to copy (the rest of the pod spec is the deploy repository's):

```yaml
# API container; pod spec: terminationGracePeriodSeconds: 35
ports: [{ name: http, containerPort: 8080 }]
lifecycle:
  preStop:
    sleep: { seconds: 5 }
startupProbe:   { httpGet: { path: /health/startup, port: http }, periodSeconds: 5,  timeoutSeconds: 5, failureThreshold: 30 }
livenessProbe:  { httpGet: { path: /health/live,    port: http }, periodSeconds: 10, timeoutSeconds: 5, failureThreshold: 3 }
readinessProbe: { httpGet: { path: /health/ready,   port: http }, periodSeconds: 5,  timeoutSeconds: 5, failureThreshold: 2 }

# Worker container; pod spec: terminationGracePeriodSeconds: 30, no preStop
ports: [{ name: probes, containerPort: 8080 }]
startupProbe:   { httpGet: { path: /health/startup, port: probes }, periodSeconds: 5,  timeoutSeconds: 5, failureThreshold: 30 }
livenessProbe:  { httpGet: { path: /health/live,    port: probes }, periodSeconds: 30, timeoutSeconds: 5, failureThreshold: 3 }
readinessProbe: { httpGet: { path: /health/ready,   port: probes }, periodSeconds: 10, timeoutSeconds: 5, failureThreshold: 3 }
```

## Consequences

- `ShutdownTimeoutSeconds` must stay below the grace period minus any preStop sleep (30 s for the worker, 35 s minus 5 s
  for the API). A change here needs the same change in the deploy repository.
- Probe timeouts must be longer than 3 seconds.
- A Service in front of the worker (for metrics, say) needs a preStop sleep on it too, and a longer grace period.
- A new worker loop whose batch can take longer than 10 minutes needs a longer `StallAfter`.
