# Launcher port management

The launcher owns one public listener and a small, persisted port block per
environment. Process components use a port inside that block. Static components
do not consume ports; the launcher serves them on the public listener.

## Defaults

```text
NEOSCO_PORT_RANGE=20000-20999
NEOSCO_PORT_BLOCK_SIZE=8
```

The default range sits outside the default TCP ephemeral port ranges on Linux
(`32768-60999`), macOS, and Windows (`49152-65535`). `doctor` warns if a custom
`NEOSCO_PORT_RANGE` overlaps the host OS ephemeral range. Existing environments
keep their previously persisted `port_base` across upgrades.

```text
site-prod  41000-41007   app 41000
site-test  41008-41015   app 41008
site-b     41016-41023   app 41016
```

The public listener is independent:

```text
--listen 127.0.0.1:8080
```

Changing it requires a restart. If the address is already in use, the launcher
fails with the address and the process hint instead of starting on another port.

## State

The block base is stored on the environment record (`environments.port_base`),
not in the environment JSON document. `components.port` stores the active port.
Deleting an environment releases its block.

An existing environment without a block gets one on its next component start.

## Allocation rules

- Create: the first block whose ports are all bindable is reserved. A manual
  block is accepted if it is aligned, inside the range, does not overlap another
  environment, and every port in it is free. Otherwise the request returns a
  conflict with the exact block and a `port set` hint.
- Start: the component reuses its previous port when it is inside the block and
  free; otherwise the launcher takes another free port in the block.
- Blue/green update: the candidate starts on another free port in the same
  block; both processes coexist; the old port is released after the switch.
- A block is never silently replaced with a random port.
- The launcher checks bindability, but there is still a small check-to-spawn
  window; a lost race fails loudly with the port name.

## CLI

```bash
neosco-launcher port list
neosco-launcher port check --base 41000
neosco-launcher port set --slug site-prod --base 41000
neosco-launcher port free --slug site-prod
neosco-launcher doctor
```

`port list` prints blocks, active component ports, and external conflicts.
`port set` requires the environment to be stopped. `port free` releases the
block; it is allocated again on next start. `doctor` checks the listener, state
database, artifact/log directories, port conflicts, and release-source settings.

## API

| Method | Path | Purpose |
|---|---|---|
| `GET` | `/neosco-launcher/api/v1/ports` | all blocks, active ports, conflicts |
| `GET` | `/neosco-launcher/api/v1/environments/{slug}/ports` | one environment |
| `PUT` | `/neosco-launcher/api/v1/environments/{slug}/ports` | `{"base":41000}` or `{"base":null}` |
| `POST` | `/neosco-launcher/api/v1/ports/check` | `{"base":41000}` availability/overlap |
| `GET` | `/neosco-launcher/api/v1/doctor` | full doctor report |

## UI

The environment card shows `Ports 41000–41007` and the active process port. A
**Ports** panel lists every block, active ports, and conflicts, with a block
change form. The **System check** panel runs the doctor. The create form accepts
an optional `port block base`; leaving it empty auto-allocates.

## Tests

- `src/ports.rs` unit tests cover parsing, alignment, overlaps,
  block allocation, and in-block allocation.
- The API smoke test creates two environments (41000/41008), checks 41016,
  changes one block, rejects an overlap with 409, and verifies deletion frees the
  block.
