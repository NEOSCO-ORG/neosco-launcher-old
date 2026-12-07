# Launcher control API

Status: implemented. Admin API requests use the configured bearer admin token
or a password session cookie. Public status is the only unauthenticated status
surface.

Base path:

```text
/neosco-launcher/api/v1
```

All request and response bodies are JSON unless stated otherwise.

## Errors

```json
{
  "code": "bad_request",
  "message": "invalid environment document",
  "details": {}
}
```

| Status | Meaning |
|---|---|
| 400 | malformed request, schema validation, or bad configuration |
| 401 | no valid launcher session |
| 403 | operation not allowed |
| 404 | unknown environment, component, or operation |
| 409 | state conflict, `busy` (concurrent operation), `update_blocked`, or `rollback_blocked` |
| 500 | internal failure |

## Environments

| Method | Path | Purpose |
|---|---|---|
| `GET` | `/environments` | list environments |
| `POST` | `/environments` | create an environment from the environment schema; optional `portBase` selects a block |
| `GET` | `/environments/{slug}` | read one environment |
| `PUT` | `/environments/{slug}` | replace one environment |
| `DELETE` | `/environments/{slug}` | stop and delete environment, DB state, artifacts, and logs (retains backups unless `?purgeBackups=true`) |
| `POST` | `/environments/{slug}/start` | set desired state `RUNNING` |
| `POST` | `/environments/{slug}/stop` | set desired state `STOPPED` |
| `POST` | `/environments/{slug}/restart` | stop then start the environment |
| `GET` | `/environments/{slug}/status` | current component state |

`start`, `stop`, and `restart` are idempotent and return the current
environment view as JSON.

## Components

| Method | Path | Purpose |
|---|---|---|
| `POST` | `/environments/{slug}/update` | update one component or all components |
| `POST` | `/environments/{slug}/rollback` | roll back one component |
| `POST` | `/environments/{slug}/apps/{name}/start` | start a single component |
| `POST` | `/environments/{slug}/apps/{name}/stop` | stop a single component (persists per-component stopped state) |
| `POST` | `/environments/{slug}/apps/{name}/restart` | restart a single component |
| `GET` | `/environments/{slug}/components/{component}/logs?lines=200` | recent logs |
| `GET` | `/environments/{slug}/components/{component}/config` | effective configuration |
| `PUT` | `/environments/{slug}/components/{component}/config` | replace configuration values |

Update body:

```json
{
  "component": "app",
  "version": "3.4.0"
}
```

- `component` is any enabled component name, or `all`.
- `version` is optional; precedence is request `version`, then the app's pinned
  `version`, then the first matching artifact in the channel index (publication
  order, preferring exact OS/architecture matches).
- An update that fails forward schema compatibility or `requireTags` checks is
  rejected with `409 update_blocked` before anything is started or switched.

Rollback body:

```json
{
  "component": "app"
}
```

Rollback restores the previous artifact and returns a warning:

```json
{
  "environment": { "environment": "site-prod", "desiredState": "RUNNING", "components": [] },
  "warning": "Application rollback only. The database schema was not reverted; restoring a database backup is a separate destructive action."
}
```

The launcher never rolls back the database automatically. A process-component
rollback is rejected with `409 rollback_blocked` when the current schema is outside
the previous artifact's declared `minSchemaVersion..maxSchemaVersion`, when the
current artifact is not `rollbackSafe`, or when compatibility metadata is missing.

## Secrets

| Method | Path | Purpose |
|---|---|---|
| `GET` | `/environments/{slug}/secrets` | list secret names only |
| `PUT` | `/environments/{slug}/secrets/{name}` | create or replace a secret |
| `DELETE` | `/environments/{slug}/secrets/{name}` | remove a secret |

Secret values are write-only. No endpoint returns a secret value. They are
encrypted with AES-256-GCM before storage; the master key comes from
`NEOSCO_LAUNCHER_MASTER_KEY` or `<state-dir>/master.key`.

## Component configuration

| Method | Path | Purpose |
|---|---|---|
| `GET` | `/environments/{slug}/components/{component}/config` | read configured values |
| `PUT` | `/environments/{slug}/components/{component}/config` | replace configured values |

Only scalar values are accepted. Secrets belong in the secrets endpoints, not in
component configuration.

## Maintenance windows

| Method | Path | Purpose |
|---|---|---|
| `GET` | `/environments/{slug}/maintenance` | list windows |
| `PUT` | `/environments/{slug}/maintenance` | replace windows |

Body:

```json
{
  "windows": [
    {
      "id": "m1",
      "startsAt": "2026-12-01T00:00:00Z",
      "endsAt": "2026-12-01T02:00:00Z",
      "message": "Database upgrade",
      "allowedIps": ["203.0.113.0/24", "198.51.100.7"]
    }
  ]
}
```

During an active window, non-allowlisted clients receive `503` with
`X-Neosco-Maintenance: 1` and `Retry-After`. API requests return:

```json
{
  "code": "maintenance",
  "message": "Database upgrade",
  "startsAt": "2026-12-01T00:00:00Z",
  "endsAt": "2026-12-01T02:00:00Z",
  "statusUrl": "/neosco-launcher/status"
}
```

`NEOSCO_TRUSTED_PROXIES` enables `X-Forwarded-For` handling only from trusted peers.

## Public status

These endpoints require no authentication:

| Method | Path | Purpose |
|---|---|---|
| `GET` | `/neosco-launcher/status` | minimal HTML status page |
| `GET` | `/neosco-launcher/api/v1/public/status` | minimal JSON status |

```json
{
  "generatedAt": "2026-11-30T12:00:00Z",
  "clients": [
    {
      "client": "site",
      "environment": "site-prod",
      "displayName": "Site production",
      "status": "operational",
      "components": [
        { "component": "app", "version": "3.5.0", "health": "UP" }
      ],
      "maintenance": [
        {
          "startsAt": "2026-12-01T00:00:00Z",
          "endsAt": "2026-12-01T02:00:00Z",
          "message": "Database upgrade",
          "active": false
        }
      ]
    }
  ]
}
```

No database URLs, ports, PIDs, paths, or secrets are returned.

## Applications

| Method | Path | Purpose |
|---|---|---|
| `GET` | `/environments/{slug}/apps` | list apps with runtime status |
| `POST` | `/environments/{slug}/apps` | create a database, process, or static app |
| `GET` | `/environments/{slug}/apps/{name}` | one app |
| `PUT` | `/environments/{slug}/apps/{name}` | update kind, provider, or settings |
| `DELETE` | `/environments/{slug}/apps/{name}` | remove an app |

App body:

```json
{
  "name": "analytics",
  "kind": "database",
  "provider": "postgresql",
  "settings": {
    "url": "jdbc:postgresql://db:5432/analytics",
    "username": "analytics",
    "passwordRef": "analytics-db",
    "readOnly": true,
    "backup": {
      "enabled": true,
      "intervalHours": 24,
      "retention": 7,
      "encrypt": false
    }
  }
}
```

Process/static app settings include `releaseSource` (name or `default`),
`channel`, `version`, `contextPath`, `deployment`, `healthPath`, and `env`.

## App maintenance

| Method | Path | Purpose |
|---|---|---|
| `GET` | `/environments/{slug}/apps/{name}/maintenance` | read maintenance settings and active state |
| `PUT` | `/environments/{slug}/apps/{name}/maintenance` | replace maintenance settings |

```json
{
  "enabled": true,
  "message": "Release rollover in progress",
  "retryAfterSeconds": 300,
  "startsAt": "2026-12-05T13:00:00Z",
  "endsAt": "2026-12-05T13:30:00Z",
  "allowedIps": ["10.0.0.0/8", "192.0.2.10"]
}
```

`startsAt`, `endsAt`, and `allowedIps` are optional. Only process and static
apps accept maintenance mode. Public requests return `503` with
`Retry-After`. JSON, XML, or HTML is returned from `?format=`, a `.json`/`.xml`
path suffix, `Accept`, request `Content-Type`, or XHR conventions, in that
priority order. `HEAD` returns the same headers without a body.

## Release sources

| Method | Path | Purpose |
|---|---|---|
| `GET` | `/release/sources` | list default and named sources without tokens |
| `PUT` | `/release/sources/{name}` | create or update a named source |
| `DELETE` | `/release/sources/{name}` | remove an unused named source |

```json
{
  "url": "https://artifacts.example",
  "repo": "site-repo",
  "token": "read-only token; omit to keep the saved token"
}
```

Tokens are never returned. Deleting a source used by an application returns
`409`.

## Database backups

| Method | Path | Purpose |
|---|---|---|
| `GET` | `/environments/{slug}/backups` | list stored backups |
| `POST` | `/environments/{slug}/backup` | create a backup now |
| `POST` | `/environments/{slug}/backup/unlock` | unlock encrypted backups for this launcher session |
| `DELETE` | `/environments/{slug}/backup/unlock` | remove the in-memory backup key |
| `POST` | `/environments/{slug}/restore` | restore a backup explicitly |
| `GET` | `/environments/{slug}/backup-policy` | read the environment backup policy |
| `PUT` | `/environments/{slug}/backup-policy` | replace the environment backup policy |
| `GET` | `/environments/{slug}/apps/{name}/backups` | list database-app backups |
| `POST` | `/environments/{slug}/apps/{name}/backup` | create a database-app backup |
| `POST` | `/environments/{slug}/apps/{name}/restore` | restore a database-app backup |
| `POST` | `/environments/{slug}/apps/{name}/query` | run a database-app query |

Restore body:

```json
{
  "name": "20261130T120000Z-site-prod.mv.db.enc",
  "confirm": true,
  "password": "backup password"
}
```

`confirm` must be `true`; omitting it returns 400. PostgreSQL, MySQL, SQLite
(online snapshot), SQL Server, and Oracle backups run without stopping running
components; H2 embedded backups and database restores stop dependent process
components and restart them afterwards. The launcher never restores a database
automatically.

Backup policy:

```json
{
  "enabled": true,
  "intervalHours": 24,
  "retention": 7,
  "beforeDeploy": true,
  "encrypt": true
}
```

- `enabled`: periodic backups are on.
- `intervalHours`: minimum time between periodic backups.
- `retention`: keep the newest N backup files.
- `beforeDeploy`: take a backup before a process-component update.
- `encrypt`: encrypt new backups with a password-derived AES-256-GCM key. The
  password is never stored; the key is kept in memory only after an unlock call.

Unlock body:

```json
{ "password": "backup password" }
```

Backups stay on the launcher host (`.backups/<slug>/`) and are compressed as
`.mv.db.gz` for H2. There is no release source upload endpoint; off-host backup is not configured.

## Ports and doctor

| Method | Path | Purpose |
|---|---|---|
| `GET` | `/ports` | all environment blocks, active component ports, conflicts |
| `GET` | `/environments/{slug}/ports` | one environment's block and ports |
| `PUT` | `/environments/{slug}/ports` | set `{"base":41000}` or release with `{"base":null}` |
| `POST` | `/ports/check` | check `{"base":41000}` for overlap and bindability |
| `GET` | `/doctor` | listener, state, directories, ports, release settings |

Blocks default to `NEOSCO_PORT_RANGE=20000-20999` and
`NEOSCO_PORT_BLOCK_SIZE=8` (outside standard OS ephemeral port ranges). Existing
environments keep their persisted `portBase`. The block is launcher state, not
part of the environment document. Process components use a port inside the
block; static components do not. See [docs/operations/ports.md](../docs/operations/ports.md).

## Activity

`GET /neosco-launcher/api/v1/activity` requires authentication and returns the
append-only SQLite audit history. Query parameters: `limit`, `before`,
`category`, and `severity`.

## Status

```json
{
  "environment": "site-prod",
  "desiredState": "RUNNING",
  "components": [
    {
      "component": "app",
      "state": "RUNNING",
      "version": "3.4.0",
      "health": "UP",
      "port": 41001
    },
    {
      "component": "console",
      "state": "SERVING",
      "version": "3.4.0"
    },
    {
      "component": "site",
      "state": "STOPPED"
    }
  ]
}
```

Component state values:

```text
STOPPED
STARTING
RUNNING
DEGRADED
FAILED
SERVING
UPDATING
ROLLING_BACK
```

`SERVING` is used for static components.

## Events

```text
GET /events
```

Server-sent events for launcher-wide state changes: environment state, component
health, update progress, and rollback. Event payloads are small and reference the
environment and component; full status is read from the status endpoints.
