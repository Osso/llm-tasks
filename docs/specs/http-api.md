# HTTP API

`lt serve` exposes the `TaskStore` operations (`src/store.rs`) over HTTP so agents on
other hosts share one SQLite database. `lt` is a client of this API unless `--db` or
`LT_DB` selects a local database; every command behaves the same in both modes.

## What it must do

- [x] `lt serve --addr <ip:port> --token-file <path> [--db <path>]` binds the given address (default `127.0.0.1:8095`). TLS is out of scope; publish through a TLS-terminating proxy (Cloudflare tunnel).
- [x] Token file: one accepted bearer token per line; blank lines ignored. Startup fails when the file is missing or holds no token. The file is read at startup.
- [x] `--rules-file <path>` (optional): `GET /rules` returns that file as `text/markdown`, read on every request so edits apply without a restart. Without the flag it returns 404. Agents that cannot read host rule files (OpenAI dots) fetch their coordination rules here.
- [x] `GET /events?after=<id>` returns events on all tasks with `id > after` (default 0), oldest first, so a watcher can follow the tracker with one cursor. Adding a comment records a `commented` event whose `new_value` is the comment id.
- [x] `--ui-addr <ip:port>` (optional) binds a second listener on the same database. It serves the web dashboard at `GET /` (`ui/index.html`, compiled in), its icon at `GET /favicon.svg` and `GET /favicon.ico` (`ui/favicon.*`, compiled in), and every API route WITHOUT bearer auth, so it must only be bound to a network-restricted address (production: behind the NAS proxy, which admits only aso). The main listener does not serve `/`. The dashboard sends `X-LT-Actor: web`. It lists tasks grouped by status, plus a derived Scheduled group (open, not in progress or blocked, `due_at` in the future; it moves to Pending once due, re-evaluated every 30 s), with text, assignee and ready filters, and edits status, priority, assignee, due time, branch, title and description. It also creates and closes tasks, adds and removes blockers, comments, uploads and downloads attachments, and answers question sets. It refreshes when `/events` reports new events (polled every 3 s).
- [x] Every route on the main listener except `GET /healthz` requires `Authorization: Bearer <token>`; a missing or unknown token returns 401 before any database access. Token comparison is constant-time.
- [x] The actor for the audit trail comes from the `X-LT-Actor` header (default `unknown`). It is caller-asserted, not authenticated.
- [x] A new task gets an unused `lt-` ID with 4 hex digits. If a generated ID exists, creation tries up to 10 IDs in one transaction with the `created` event, then returns 500 and stores nothing.
- [x] Each 5xx response writes one stderr line: status, method, route pattern, actor and error text. It contains no token, task text or attachment data.
- [x] Concurrent claims by ID of one task over HTTP produce exactly one 204; every other claimer gets 409. A claim by ID requires a non-blank `{"project"}` and returns 400 without changing the task if it differs from the task's project; a claim by ID uses one conditional `UPDATE` in an immediate transaction, and events are recorded only for the winning claim.
- [x] `POST /tasks/claim` with a non-blank `{"project"}` selects and claims one ready task of that project in one immediate SQLite transaction, ordered by priority DESC, created_at ASC, id ASC. It returns 200 with the claimed `Task`, 204 when nothing is ready, and 400 when project is missing, null, empty or blank. Neither claim route validates the project slug; both compare the supplied value exactly, without trimming it. Concurrent callers never receive the same task. `lt claim` requires a non-blank `--project` or `LT_PROJECT` with or without an ID, and without an ID it needs no prior `lt ready`. The CLI reports an error when no task is ready.
- [x] Reminders are tasks with a due time. `due_at` and `delivered_at` are RFC 3339 UTC (`...Z`) or null. Input due times need an explicit offset and are normalized to UTC; any other value returns 400. Changing `due_at`, or setting status back to `pending`, clears `delivered_at`.
- [x] `POST /tasks/{id}/dependencies` refuses a blocker that would close a loop, because no task in a loop can become ready. A task that blocks itself gets 400. A blocker that is already blocked by the task, directly or through other tasks, gets 409; so does a pair that is already stored. A refusal changes nothing. `dep_type` makes no difference: each type blocks. Loops stored by earlier versions stay until one of their pairs is deleted.
- [x] `PATCH /requests/{id}` with `add_words` and `POST /tasks/{id}/comments` are not idempotent: each repeat adds the text again. After a timeout the server can still commit the first call, so a read that does not show the text does not prove that it was lost. Clients never repeat these calls automatically; they read again and let the user decide.
- [x] `GET /tasks/due` returns tasks whose status is not `completed`/`done`, whose `due_at` is at or before the server's current time, and whose `delivered_at` is null, ordered by `due_at`. `POST /tasks/{id}/delivered` with `{"due_at"}` sets `delivered_at` only when that due time is still current, undelivered and open (one conditional `UPDATE`); otherwise 409. It records a `delivered` event. The Pi Supervisor polls this route and delivers each due task into its conversation.
- [x] Every task belongs to a project: a lowercase slug matching `^[a-z0-9][a-z0-9-]{0,39}$` (e.g. `wow-ui-sim`), stored in `tasks.project TEXT NOT NULL`. Projects need no registration. `POST /tasks` without `project` or with an invalid one returns 400; `PATCH` may move a task to another valid project (recorded as an `updated` event on field `project`). `GET /tasks?project=` filters. CLI: `lt create --project <slug>` (default `LT_PROJECT`; required), `lt list --project`, `lt update --project`; list and show output include the project. The dashboard shows a project column, a project selector kept in `?project=`, and a required project in the create dialog.
- [x] Migration of a database from before projects: opening adds a nullable `project` column and fails, naming the number of tasks without a project, until the operator sets one on every task. The next open rebuilds `tasks` with `project NOT NULL` (SQLite's table-rebuild procedure: foreign keys off, `foreign_key_check` before commit), keeping every row, dependency and event.
- [x] CLI: `lt create --due <time>`, `lt update <id> --due <time>` (`""` clears it), `lt due`.
- [x] CLI: `lt update <id> --assignee <actor>` reassigns a task; `--assignee ""` clears it (combine with `--status pending` to make a stalled claim ready again). Recorded as an `updated` event on field `assignee`.
- [x] `GET /tasks/ready` (and `lt ready`) lists open, unassigned tasks with no open blocker, no unanswered question set, and no due time in the future.
- [x] Original requests are not tasks and never enter the ready queue. Preserve the project slug, nonblank title and original nonblank description verbatim. Review fields are `fulfillment` (`not_checked` by default, `partial`, `fulfilled`, `missing`, `dropped`), `evidence` (default `""`) and `task_ids` (default `[]`). A nonempty patch replaces only the supplied fields; `project` moves the request to another project, and `title` (nonblank) corrects a wrong title. Task IDs must exist and be distinct within each ordered list. Requests can share tasks and use their existing attachments as evidence. `walkthroughs` lists the linked tasks that have a walkthrough. `POST /requests/{id}/walkthrough/ask` sets `walkthrough_asked_at` (otherwise null) once; a repeat keeps the first time. `GET /requests?project=<slug>` lists only the requests of exactly that project; without `project` it lists all. Poll `/requests` separately from the task-only `/events` feed.
- [x] Walkthroughs: `PUT /tasks/{id}/walkthrough` replaces the ordered steps of a task's interactive description. A step has a distinct `id`, `title`, `kind`, `question`, optional `note`, `attachment_id` and `areas`. `picture` (taken from the running product) and `drawing` (planned) need `attachment_id`, an image (`image/*`) or a video (`video/mp4`, `video/webm`) on the same task; its MIME type tells the client which one it is; `not_shown` needs a `note` that says why, and has no picture or areas. An area is a part of the picture that opens another step: `label`, `to` (step id) and `x`, `y`, `width`, `height` as fractions of the picture. Invalid steps return 400 and change nothing. `POST /tasks/{id}/walkthrough/answers` stores the user's `verdict` (`right`, or `change` with a nonblank `note`) with a copy of the step he saw; later steps do not change it. An answer equal to the newest one for the same step (step content, verdict, note) is not added again, so a client can repeat it after a lost response. The tracker does not message sessions about asks; the client does that. Events: `walkthrough` for new steps, `step_answered` with `field` = step id and `new_value` = `right: <note>` or `change: <note>`, so `lt-watch` gives the answer to the project's session.
- [x] Attachments: `POST /tasks/{id}/attachments?name=<name>` stores the raw request body (Content-Type kept as the MIME type, default `application/octet-stream`) in tasks.db, so the database backup covers it. A file is at most 50 MiB (413 above that); the name must be non-empty and contain no `/` (400). It records an `attached` event (`new_value` = `<id> <name>`). `GET /attachments/{id}` returns the bytes with `Content-Type`, `Content-Disposition` (RFC 6266: ASCII `filename` with `_` for other characters, exact UTF-8 name in `filename*`) and the metadata as ASCII JSON in `X-LT-Attachment`. CLI: `lt attach <task> <file> [--name] [--mime]`, `lt attachments <task>`, `lt attachment <id> [-o file]`.
- [x] Questions: `POST /tasks/{id}/questions` with `{"questions": [...]}` in Pi's `ask_questions` shape (1-4 questions with distinct texts; each has `question`, optional `header`, `options` that are empty or 2-4 distinct non-empty `{label, description?}`, and `multiSelect`). Invalid sets return 400. It records an `asked` event, so `lt-watch` wakes the orchestrator, which answers or forwards the questions to the Supervisor. `POST /questions/{id}/answer` with `{"answers": {"<question text>": "<answer>"}}` must answer every question and nothing else (400); a second answer returns 409. It records an `answered` event. CLI: `lt ask <task> <json|->`, `lt questions <task>`, `lt answer <id> <json|->`; `lt show` lists attachments and question sets.
- [x] Client mode: `lt` reads the TOML record `lt` from secrets-broker: `url` (base URL, no trailing slash needed), `token` and optional `ca_file`. There is no file or environment fallback. `lt` ignores `LT_URL`, `LT_TOKEN` and the proxy variables, because a caller that chooses the address gets the token. A broker refusal or an invalid record fails without showing the record. Responses 400, 404 and 409 map to `db::Invalid`, `db::NotFound` and `db::Conflict` with the server's message. Other non-2xx statuses fail with the status and the server's error message or response body. With `ca_file`, only that CA is trusted and `SSL_CERT_FILE` is ignored; without it, the trust store of the host applies.
- [x] Exit codes of `lt`: 0 success, 2 wrong arguments, 3 `db::Conflict` (HTTP 409, for example a reminder that is already delivered: do not repeat), 1 every other failure. `lt api` uses 1 for every status other than 2xx, and 4 when the server gives no complete answer (connection, TLS, or the answer stops early): a read can be repeated, a write has an unknown result. A failure of the broker is 1.
- [x] `lt api <METHOD> <path> [--data <json>|-] [--status]` calls any route as the `--actor` and prints the response body unchanged, for programs that need routes without a command (Pi Desktop, `/requests`). A path that leaves the server is refused. `lt` sends each request once and follows no redirect; a 3xx status is an error. A status other than 2xx prints `Error: HTTP <code> <reason>: <message>` on stderr and exits with 1. When the response has a `Retry-After` header, its unchanged value (seconds or an HTTP date) comes before the message: `Error: HTTP 503 Service Unavailable (Retry-After: 5): <message>`. With `--status`, a 2xx response also prints `HTTP <code> <reason>` as the only stderr line, after the body; errors are the same with and without it.
- [x] `lt link task|request|walkthrough <id>` prints a Markdown link for Pi Desktop chat: `[lt-4612](pi://task/lt-4612)`, `[req-1234](pi://request/req-1234)` or `[Walk Through](pi://walkthrough/lt-4612)`. It works offline and does not check that the item exists. An ID is `lt-` (`request`: `req-`) and then ASCII letters, digits, `-` or `_`; another ID exits with 2. The ID is literal: no encoding, trailing slash, query or fragment. A walkthrough has the ID of its task.
- [x] `lt events --after <id>` prints `GET /events?after=`, and `lt delivered <id> <due_at>` calls `POST /tasks/{id}/delivered`; with `--json` a program such as Pi can watch the tracker and deliver reminders without the token.

## Routes

Request bodies are JSON except for attachment uploads. Store errors are `{"error": "<message>"}`; axum rejections may use plain text.

| Method | Path | Body | Success | `TaskStore` method |
|---|---|---|---|---|
| GET | `/healthz` | — | 200 `"ok"` (no auth) | — |
| GET | `/events?after=` | — | 200 `[Event]` | — (`Database::events_after`) |
| GET | `/rules` | — | 200 markdown text (404 when unconfigured) | — |
| GET | `/requests?project=` | — | 200 `[OriginalRequest]` | — |
| POST | `/requests` | `{"project", "title", "description", "fulfillment"?, "evidence"?, "task_ids"?}` | 201 `OriginalRequest` (all fields plus string `id`) | — |
| PATCH | `/requests/{id}` | `{"title"?, "project"?, "fulfillment"?, "evidence"?, "task_ids"?, "add_words"?}`; `add_words` goes below `description`, whose stored text never changes | 200 `OriginalRequest` | — |
| POST | `/requests/{id}/walkthrough/ask` | — | 200 `OriginalRequest` | — |
| POST | `/tasks` | `{"project", "title", "description"?, "priority"?}` | 201 `Task` | `create_task` |
| GET | `/tasks?status=&assignee=&project=` | — | 200 `[Task]` | `list_tasks` |
| GET | `/tasks/ready` | — | 200 `[Task]` | `ready_tasks` |
| GET | `/tasks/{id}` | — | 200 `Task` | `get_task` |
| PATCH | `/tasks/{id}` | `{"status"?, "priority"?, "title"?, "description"?, "assignee"?, "target_branch"?, "due_at"?, "project"?}` | 204 | `update_task` |
| GET | `/tasks/due` | — | 200 `[Task]` | `due_tasks` |
| POST | `/tasks/{id}/attachments?name=` | raw bytes | 201 `Attachment` | `add_attachment` |
| GET | `/tasks/{id}/attachments` | — | 200 `[Attachment]` | `list_attachments` |
| GET | `/attachments/{id}` | — | 200 bytes | `get_attachment` |
| POST | `/tasks/{id}/questions` | `{"questions"}` | 201 `QuestionSet` | `ask_questions` |
| GET | `/tasks/{id}/questions` | — | 200 `[QuestionSet]` | `list_questions` |
| POST | `/questions/{id}/answer` | `{"answers"}` | 204 | `answer_questions` |
| PUT | `/tasks/{id}/walkthrough` | `[Step]` | 200 `Walkthrough` | `set_walkthrough` |
| GET | `/tasks/{id}/walkthrough` | — | 200 `Walkthrough` (steps and all answers), 404 without one | `get_walkthrough` |
| POST | `/tasks/{id}/walkthrough/answers` | `{"step_id", "verdict", "note"?}` | 201 `Walkthrough` | — |
| POST | `/tasks/{id}/delivered` | `{"due_at"}` | 204 | `mark_delivered` |
| POST | `/tasks/claim` | `{"project"}` (required) | 200 `Task`, or 204 when nothing is ready | `claim_next` |
| POST | `/tasks/{id}/claim` | `{"project"}` (required) | 204, or 400 for a missing or foreign project | `claim_task` |
| POST | `/tasks/{id}/close` | — | 204 | `close_task` |
| GET | `/tasks/{id}/dependencies` | — | 200 `[Dependency]` | `get_dependencies` |
| POST | `/tasks/{id}/dependencies` | `{"depends_on", "dep_type"?}` (default `blocks`) | 204 | `add_dependency` |
| DELETE | `/tasks/{id}/dependencies/{depends_on}` | — | 204 | `remove_dependency` |
| GET | `/tasks/{id}/comments` | — | 200 `[Comment]` | `get_comments` |
| POST | `/tasks/{id}/comments` | `{"content"}` | 201 `Comment` | `add_comment` |
| GET | `/tasks/{id}/events` | — | 200 `[Event]` | `get_events` |

`Task`, `Dependency`, `Comment` and `Event` serialize exactly as the structs in `src/db.rs`; `Attachment` (metadata, no bytes) as in `src/attachments.rs`; `QuestionSet` as in `src/questions.rs`; `Step` and `Walkthrough` as in `src/walkthroughs.rs`.

## Error mapping

| Store error | HTTP |
|---|---|
| `db::NotFound` | 404 |
| `db::Conflict` | 409 |
| `db::Invalid` (missing or invalid project, bad due time, question set, answers, attachment name or size) | 400 |
| attachment body over 50 MiB | 413 |
| missing, null, empty or blank `project` in `/tasks/claim` or `/tasks/{id}/claim` | 400 |
| task does not belong to the claimed project | 400 |
| malformed JSON | 400 (axum default rejection) |
| invalid JSON data / missing required field | 422 (axum default rejection) |
| anything else | 500 |

## Interactive descriptions

The dashboard lists original requests at `/#requests`, with project and text filters. Each request shows its original words, fulfillment, evidence, linked tasks and their attachments. Task descriptions link to other tasks and URLs and show linked results inline. **Correct result** changes the review or task links without changing the original words or closing any task. A failed save keeps the form open. The dashboard checks `/requests` independently of task events.

## Tests asserting this spec

- `tests/request_ui.py`: create from a completed task, view the evidence and attachment, correct the result and reload. Run `cargo build --bin lt` then `uv run --with playwright python tests/request_ui.py` with system Chromium. Playwright drives an isolated local dashboard; it is not a runtime dependency.

- `tests/db_test.rs`: atomic claim (concurrent claimers, one winner, one event pair); cross-project claim rejection; one-command claim (priority, project filter, concurrent `claim_next` never double-claims); due listing, due-time validation, delivery reset on reschedule/reopen, stale or repeated delivery conflicts; future reminders not ready; question validation, ready blocking until answered, single answer; attachment round trip, size cap.
- `tests/db_test.rs` (projects): validation, `?project` filter, moving a task with its event; legacy database with tasks refuses to open until backfilled, then rebuilds NOT NULL keeping tasks, due times and dependencies.
- `tests/server_test.rs`: missing/invalid project on creation and missing project on claim return 400, `?project=` filter; the dashboard listener (page, tokenless writes visible through the token API with actor `web`, main listener 401 without token and 404 for `/`); auth, routes, error mapping, concurrent HTTP claims (by ID and `POST /tasks/claim`), `/rules` auth, live file edits and 404 when unconfigured, `/events` cursor feed, `/tasks/due` and delivery acknowledgement; `HttpStore` attachments (non-ASCII name, 413) and questions (400, 409, ready blocking) against the real router.
- `tests/server_test/requests.rs`: original words, review updates, persistence, ready queue isolation, shared task attachments, invalid input and atomic link replacement.
- `tests/server_test/walkthroughs.rs`: steps, areas, answers kept with the step the user saw, events, request flag, invalid steps and answers.
- `tests/remote_test.rs`: `HttpStore` request shapes, including the project claim body, and error mapping against a stub server.
- `tests/cli_remote_test.rs`: a real `lt serve` process and `lt` clients with a test broker: the caller cannot redirect the token by variable or proxy, missing and invalid record, `events` and `delivered`, `api` with a path to another server, round trip, single claim winner, one-command `lt claim`, required project for both claim forms, foreign-project rejection, empty claim exit status, 401, 404.

## Watcher

`lt-watch`, built into Pi (`docs/specs/lt-watch.md` in pi-rust), is an extension that polls `/events` and wakes a session only when another actor changes the tracker. It is enabled per Pi session in `~/.config/llm-tasks/watch.json`.

## Out of scope

- TLS, per-agent identities, token rotation without restart, MCP server.
