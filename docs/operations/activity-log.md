# Launcher activity log

The launcher keeps an append-only audit history in the same SQLite database as
its state (`launcher.db`). The table is `events`. There is no automatic pruning:
unless an operator intentionally deletes rows, history survives restarts,
reboots, upgrades, and environment deletion.

## What is recorded

- launcher start/stop and unclean-shutdown detection
- admin password setup, sign-in success/failure, and sign-out
- every mutating launcher API call (`POST`, `PUT`, `PATCH`, `DELETE`) with
  method, path, status, duration, actor, source IP, and user agent
- environment create/replace/delete, start/stop/restart, update, rollback
- port block allocation and changes
- registry URL/repository/token changes (the token value is never logged)
- backup policy, backup, restore, and maintenance changes
- secret add/delete (names only, never values)
- launcher update checks and completed updates

## Fields

`id`, `createdAt`, `actor`, `category`, `severity`, `kind`, `message`, `slug`,
`details`, `sourceIp`, `userAgent`, `method`, `path`, `status`,
`launcherVersion`.

`details` is JSON. Passwords, bearer tokens, registry tokens, and secret values
must never be written there.

## Reading it

- UI: **Activity** panel, newest first.
- API: `GET /api/v1/activity?limit=100&before=<id>&category=<name>&severity=<name>`.
- SQLite: `sqlite3 launcher.db 'select * from events order by id desc limit 100;'`.

The launcher does not currently implement a full launcher-state backup or
restore. Back up `launcher.db` separately. If the host is lost, the log is lost
with it unless the SQLite file is backed up.
