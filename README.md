# llm-tasks

Persistent task store for LLM agents: `lt`, a CLI over SQLite with dependencies,
atomic claims, comments and an audit trail. One `lt serve` instance lets agents on
different hosts share the same tasks.

## Local

```sh
export LT_DB=~/.local/share/llm-tasks/tasks.db   # without it: the shared server
export LT_PROJECT=sakuin        # every task needs a project (or pass --project)
lt create "Fix login" -p 2      # prints the new id, e.g. lt-a1b2
lt ready                        # unblocked, unassigned tasks
lt create "Recheck advisories" --due 2026-11-15T09:00:00-06:00   # a reminder
lt due                          # reminders past due, not yet delivered
lt attach lt-a1b2 build.log     # file stored with the task (max 10 MiB)
lt link task lt-a1b2            # Markdown link for Pi Desktop chat; also request, walkthrough
lt ask lt-a1b2 '[{"question":"Which DB?","options":[{"label":"SQLite"},{"label":"Postgres"}]}]'
lt answer 1 '{"Which DB?":"SQLite"}'   # the task is not ready until answered
lt claim lt-a1b2 --project sakuin   # atomic by ID: exactly one claimer wins
lt claim                        # claim the best ready task from required LT_PROJECT
lt claim --project sakuin       # ... or from an explicit project
lt close lt-a1b2
```

Local database: `--db`, else `LT_DB`. Without them, `lt` uses the shared server; only
`lt init` and `lt serve` default to `~/.local/share/llm-tasks/tasks.db`.
Actor: `--actor`, else `LT_ACTOR`.

## Shared server

```sh
lt serve --addr 127.0.0.1:8095 --token-file tokens   # one bearer token per line
lt ready                                             # the shared server is the default
```

`lt` reads the address and token of the shared server from the secrets-broker record `lt`:

```toml
url = "https://tasks.localdomain"
ca_file = "/etc/ssl/osso/nas-ca.pem"
token = "..."
```

Every claim needs a non-blank project (`--project` or `LT_PROJECT`); claiming a
task ID from another project is rejected without changing the task. Claims
compare the project exactly and do not validate its slug format. Without an ID,
`lt claim` selects one ready task by priority descending, then creation time and
ID ascending. The shared
server selects and claims it in one SQLite transaction; concurrent callers
cannot claim the same task. The CLI reports an error when no task is ready.

`lt serve` speaks plain HTTP; put a TLS-terminating proxy in front of it. The API
contract is [docs/specs/http-api.md](docs/specs/http-api.md). Production runs on
the NAS as `https://tasks.localdomain`, reachable at home only.

## Dashboard

`lt serve --ui-addr <ip:port>` adds a second listener with a web dashboard
(`ui/index.html`, compiled into the binary) and the same API without bearer auth.
Bind it only to an address the network already restricts. Production serves it as
`https://tasks-ui.localdomain`, for aso only; the firewall of aso blocks agents from it.
The dashboard sends actor `web`.

Select **Requests** (`/#requests`) to record the original words, link implementation tasks and review evidence. From a task description, select **New linked request** to include that task. Expand a linked result to inspect the evidence, open a related task or select **Correct result**. Corrections change the fulfillment, evidence or links, not the original words. Closing a task never fulfills a request. No review is required to claim or close work.

The dashboard displays HTTP(S) links and task IDs in descriptions. Attached images and videos can be viewed inline. Request records use the [HTTP API](docs/specs/http-api.md), not the CLI ready queue.

## Install

Run `../../system/secrets-broker/install-cli.sh .` to install `lt` into `/usr/local/bin`,
owned by root: the broker gives the record only to that program.

## Service releases

`./deploy.sh` is for Release Manager only. See the [release contract](docs/specs/service-releases.md)
and the [operator guide](docs/wiki/systems/service-releases.md).
