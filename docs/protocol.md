# Protocol

English reference for MCP Events, the wake body, dedup, and the security model. Operator commands are in [node-cli.md](node-cli.md). The browser path is the [60-second `/setup`](../README.md#setup-quick-start). 简体中文总览见 [README.zh-CN.md](../README.zh-CN.md).

Samples use `example.invalid` and the placeholder id `00000000-0000-4000-8000-000000000000`.

## MCP Events `2026-07-28`

The bridge reads MCP Events revision `2026-07-28` (`io.modelcontextprotocol/events`).

After connect, the client calls `events/list` and requires `thread.run_settled` and `thread.needs_input`. If initialize does not advertise `io.modelcontextprotocol/events`, the Node process stops. There is no fallback poll tool.

| Runtime | What it calls |
| --- | --- |
| Node, systemd, launchd, Docker | `events/poll` only |
| Cloudflare Workers | SEP-3415 `events/subscribe` when the server advertises webhook delivery, otherwise `events/poll` |

Neither runtime calls `events/stream`. A delivery list of only `stream` is refused for the required types on the Node poll path. A header helper recognizes the method name `events/stream` if a request body already uses it. Installed `@modelcontextprotocol/client` and `@modelcontextprotocol/core` do not define `events/subscribe` or `events/stream`. The Node client never sends either method. The Workers runtime sends `events/subscribe` as a JSON-RPC request on the same SDK transport.

Grok Bot MCP does not expose native MCP Events. A wake is a POST to the receiver you configured. This repo does not call a private Grok Bot API.

## SEP-3415 `events/subscribe`

On the Worker, `INGRESS_MODE=auto` subscribes when the server advertises webhook delivery and uses Standard Webhooks for the push. The handshake includes the Standard Webhooks challenge. When the server advertises poll only, the Worker uses `events/poll` plus a Durable Object alarm. `INGRESS_MODE=poll` does not subscribe.

The Worker renews that lease on the cron `*/25 * * * *`. The cron is a second timer beside the subscription itself, so a missed refresh still re-subscribes. `events/poll` remains the fallback.

The Node process never registers a T3 Events webhook pointed at the wake URL.

### Poll cursor

The Node client polls `thread.run_settled` and `thread.needs_input`. When `events/list` includes `pr.watch_wake` and its delivery is empty or includes `poll`, the client polls that name too. If `pr.watch_wake` is absent, startup still succeeds. An unknown name in `events/list` is logged once and is not polled.

On an empty cursor store the process loads the registry and reads each registered thread with the official `t3_thread_read` tool. A run that is already terminal, or a thread that is already waiting for input, becomes one catch-up wake with `source` set to `snapshot` and `eventId` set to null. A run that ended with an outcome other than `failed` while delegated or background work is still open gets no `thread.run_settled` yet. The Node process holds that settle in SQLite like a live one, so its age no longer matters once it is held. The Worker holds nothing. It reads the thread again on each webhook sync or poll tick until that work ends. A question or a `pr.watch_wake` in the meantime does not cancel the settle on either. The poll then starts with `cursor` null. Null means from now. It does not replay the server's in-memory history. If the server has no `t3_thread_read` tool, the snapshot is skipped and the poll still starts at null.

The cursor is saved after a page is applied. Restart continues from that cursor. `truncated: true`, or a rejected cursor, is a gap. The process delivers the live events on a truncated page first. It then re-reads registered threads and enqueues catch-up wakes for state that is not already in the outbox, and continues from the cursor the server returned. On Node, a gap stays pending until every one of those reads has succeeded, and it is retried on the next cycle. A run that ended more than `BRIDGE_SNAPSHOT_WAKE_MAX_AGE_MS` ago is recorded without a wake. The outbox sends live wakes before snapshot wakes. `hasMore: true` keeps polling until the client is caught up. An empty page does not POST.

## Notice taxonomy

`thread.run_settled` means the turn ended. It carries `runId` and a run `outcome` of `completed`, `failed`, `interrupted`, or `cancelled`. That outcome is not CI. The registry activity becomes `turn_ended`. The notice is `coding_round_finished` only when a pull request URL was parsed from the event or from the registration link. Otherwise the notice is `coding_round_incomplete`.

A `failed` settle can carry `error`, the reason T3 gave. It comes from the latest activity item of that run whose `type` is `error`, then from an error field on the run or the event. An error that names no run, such as the thread's own last error, is never used. Assistant and tool text is never used. The value is one line of at most 1000 characters and is untrusted. The field is absent when T3 gave no reason and for every other outcome.

### When a settled turn wakes

This section applies to the Node process. The Cloudflare Worker wakes on each settled turn it receives live, and withholds only a settle that it finds in a snapshot. For a live `failed` settle it reads the thread for the reason and the current title. If that read fails, or takes more than 5 seconds for a pushed event, the wake goes out with what the event had.

A run that ended in `failed` is never withheld, by either process. Open delegated work, a pull request watch, and a newer run do not delay it. Node reads the thread for the reason and the current title, and does not call `t3_thread_wait`. When the reason is not among the newest items, both processes read up to 8 older pages for it, if the tool's input schema has `beforePosition`. The search stops at the reason, or at items of an earlier run. A reason further back than that is left out of the wake. If that read fails for a transient reason, it is tried again on the next check, and the wake goes out without the reason after `WORKSTREAM_MAX_PROBE_FAILURES` failures. When a later run fails while an earlier turn is held, that failure is sent at once and answers for the held turn. A failed run always gets its own wake, also when a later turn replaced it in the hold or was held before its event came. With auto-unregister on, Node keeps the thread registered while the failed thread has a newer run or open delegated work. The rest of this section is about runs with another outcome.

A turn can end while tasks it delegated are still running. The Node process therefore holds a settled turn and asks T3 with `t3_thread_wait` and `untilDelegatedWorkSettled`. It sends one wake when T3 names a `resultRun` of that thread and a `t3_thread_read` made afterwards agrees that nothing newer is running. The wake's `runId`, `outcome`, and dedup key come from `resultRun`, which can be a later run than the one that settled first. Its `eventId` is null in that case. A read that has not caught up with the latest run the process knows about, or that disagrees with the wait about whether a run completed, proves nothing and the turn stays held.

`WHITELIST_RUN_IDS` applies to `resultRun` and to questions these checks find. A `resultRun` it does not name is closed without a wake, and the log says `filtered_by_whitelist`. When that list is empty, a registration for one run receives the run that answers its workstream.

Held turns are stored in SQLite. They are checked again on every poll cycle and at startup, and also when the server sends a settle for a child of the thread. T3 leaves those child events out of a poll that names its threads. A held registration is not auto-unregistered. When a newer turn settles during a hold it replaces the held one, and the single wake answers for both. A held row that cannot be read is moved to the `held_workstream_quarantine` table and logged as `workstream malformed`.

T3 also gives a thread the status `waiting` when it waits only on delegated work. That is not a question. The process reads pending input from `pendingRequestCount`, `pendingRequests`, `pendingQuestionRequestIds`, and `waitingForInput`, and falls back to the status of the thread or of its run only when the server sends none of these and no `pendingBackgroundTasks`. A negative count is zero. Open `pendingBackgroundTasks` keep the turn held, except a `command` or `monitor` without `awaited`.

`thread.needs_input` and `pr.watch_wake` are never held. While a thread is held, a question from its delegated work wakes the parent and the parent stays held. The process finds such a question in three ways:

- It polls `thread.needs_input` with `includeSubagentChildren` and without `threadIds`, and keeps only questions whose parent is registered and allowed.
- It reads the thread with `t3_thread_read` when the wait times out, and reports any pending request there.
- It reports `pendingQuestionRequestIds` from `t3_thread_wait` when the server provides them, and then reads the thread for a secret request that is open beside them.

When no thread is held, the poll names the registered threads and the server does not return child questions, unless `INCLUDE_SUBAGENT_CHILDREN` is true and the child is registered.

The latest held turn is sent without proof, and the log says `workstream fallback` with the reason, when the server has no `t3_thread_wait`, the call returns an error, the wait ends without a `resultRun`, or `WORKSTREAM_MAX_PROBE_FAILURES` checks in a row fail. An answer without a boolean `timedOut`, for another thread, or with a `resultRun` of another thread is a failed check.

Delegated work that `t3_thread_read` still shows comes before all of these. When `t3_thread_wait` gives no usable answer, the process reads the thread, and while that work is open the turn stays held and no failure is counted. A question that the read shows also keeps the turn held, unless the server has no `t3_thread_wait` or the call returned an error that a retry cannot fix. In those cases the question and the held turn are both sent, and the thread stays registered. If that read fails too, the check counts as failed.

`thread.needs_input` carries `requestId` and `kind` of `user_input`, `approval`, or `secret_request`. `user_input` becomes `user_question`. `approval` becomes `approval_reminder`. `secret_request` stays `secret_request`. The client does not approve anything or answer a secret request. Activity becomes `needs_input`.

### Secret requests

T3 shows a pending secret card only as an activity item in `t3_thread_read`. It sends no event for it and does not count it in `pendingRequestCount`. The bridge asks for the `activity` view with the 100 newest items when the tool's input schema has `view` and `limit`. While a run is active and its items start before that page, the bridge also reads up to 4 older pages when the schema has `beforePosition`. An item whose `type` is `secret_request` and whose `status` is `waiting` is pending input. Item text is never read. The wake has `source` `snapshot`, the item id as `requestId`, and the card's label as `requestTitle`. Each request wakes once.

The Node process reads each registered thread whose activity is `running` or `needs_input` at most every 15 seconds, and shortens its wait between polls to match. A held thread is read by its own recheck instead. These reads send `thread.run_settled` only for a `failed` run that no wake has reported, because T3 sends no event for a run that fails before it starts. That includes a failed run that a retry already followed, as long as no later run was recorded as settled. When the request closes and the run goes on, activity returns to `running`. The only questions they report are secret requests, because events and gap snapshots carry every other question.

Auto-enroll sets a thread in `turn_ended` back to `running` when `t3_thread_list` shows it running or on a newer run. Without enrollment rules, the process reads a thread in `turn_ended` at most every 30 seconds instead, unless it is registered for one run. That read sends any open secret request, and sets the thread back to `running` when a newer run started. It does not shorten the wait between polls.

The Worker has no such periodic read. It finds a secret request, or a run that failed before it started, only when it takes a snapshot, which is after registration, after a gap, or while it waits for delegated work to end.

`pr.watch_wake` carries `watchOutcome`, `summary`, and `watchEnded`. `outcome` on that body stays null. `watchOutcome` is the notification outcome. It is not a run outcome and it is not CI.

| Summary | `notice.class` | Activity |
| --- | --- | --- |
| `checks passed` | `ci_succeeded` | unchanged |
| `checks failed` or `checks finished` | `ci_failed` | unchanged |
| `checks passed` together with `checks failed` or `checks finished` | `watch_noted` | unchanged |
| `checks await approval` | `approval_reminder` | `needs_input` |
| anything else, including a merge whose `watchOutcome` is `completed`, and a read failure | `watch_noted` | unchanged |

A CI-fail phrase wins when the approval phrase is also present. CI and `watch_noted` do not change `lastKnownStatus` or `lastOutcome`. A registration that names one run still receives the watch. An unregistered thread is not posted. An event whose `data.type` is some other non-empty string is logged for a registered thread and is not posted. A missing `data.type` means the poll name.

`daemon.ping` is a test wake. Node sends it from `npm start -- doctor --ping`. The Cloudflare Worker sends it from `POST /admin/ping` and from a test wake on `/setup`, an extra channel, or a bot connect. Normal background polling and sync do not send it. `daemon.reauth_required` is the auth-failure wake. Neither is a thread notice.

## Webhook JSON

The POST body is JSON. `Authorization: Bearer` carries the resolved secret and is never logged. When the dedup key is non-empty, the request also sets `Idempotency-Key` to that key. ntfy, Discord, Slack, and Feishu/Lark do not send a bearer secret. Telegram uses the bot token and `WEBHOOK_CHAT_ID`. Fan-out posts that same wake to each selected channel.

```json
{
  "schemaVersion": 1,
  "source": "events",
  "eventType": "thread.run_settled",
  "eventId": "evt_example",
  "occurredAt": "2026-01-01T00:00:00.000Z",
  "environmentId": "00000000-0000-4000-8000-000000000000",
  "projectId": null,
  "threadId": "00000000-0000-4000-8000-000000000000",
  "runId": "00000000-0000-4000-8000-000000000020",
  "requestId": null,
  "outcome": "completed",
  "kind": null,
  "untrusted": true,
  "notice": { "class": "coding_round_incomplete" },
  "title": "[bot:alerts] example",
  "link": "https://example.invalid/threads/00000000-0000-4000-8000-000000000000"
}
```

`source` is `events` or `snapshot`. `eventId` is null for a snapshot. `environmentId` comes from the registration, because the event may omit it. The body has no secrets. `notice.class` is the classification. A `thread.run_settled` notice is only a coding-round class. A `pr.watch_wake` body adds `watchOutcome`, `summary`, and `watchEnded`, and its `outcome` is null.

`error` is present only on a `thread.run_settled` whose `outcome` is `failed` and for which T3 gave a reason.

`requestTitle` is present only on a `thread.needs_input` whose request has a title. It names the request. `title` names the thread.

`title` and `link` are copied from the registration when they are non-empty, as are `chatId`, `conversationId`, `sessionId`, and `replyTo`. Unset fields are omitted. The sample above includes `title` and `link` to show the shape. A registration without them leaves both fields out.

Any HTTP status from 200 through 299 marks the outbox row `accepted`. Acceptance means the receiver stored the wake. It does not mean the receiver finished later work.

`daemon.reauth_required` uses the default webhook only. It is not an outbox row. The body is `schemaVersion` 1, `source` `daemon`, `eventType` `daemon.reauth_required`, `occurredAt`, `environmentId`, `httpStatus` 401 or 403, `hint`, and `untrusted` true. Its `Idempotency-Key` is `reauth:<environmentId>`. The Node `run` command sets `hint` to `run npm start -- auth` and adds no link. The Workers runtime adds `reauthUrl` when `PUBLIC_BASE_URL` is HTTPS, and then `hint` is `Open reauthUrl in a browser to sign in again.` Without the link the Worker `hint` is `Sign in again from the setup page.` The alert goes to the default receiver in its configured kind.

`daemon.ping` is a test wake, not part of background polling or sync. Node sends it from `npm start -- doctor --ping`. The Cloudflare Worker sends it from `POST /admin/ping` and from `/setup`, channel, and bot test wakes. Its idempotency key is `ping:<epochMs>`.

The receiver contract for a Grok Bot routine is also in [recipes/generic-webhook.md](../recipes/generic-webhook.md).

### Named targets

Named targets are optional. `webhookTargets` in `config.json`, or `WEBHOOK_TARGETS` in the environment, maps a name to a URL and a secret. The URL comes from `urlEnv` when that variable is non-empty, otherwise from `url`. The secret comes from `secretEnv` or `secretFile`. An inline `secret` field on a named target is ignored. A target name matches `^[A-Za-z0-9_-]{1,64}$`. `WEBHOOK_TARGET_BY_PROJECT` and `WEBHOOK_TARGET_BY_ENVIRONMENT` map an id to a target name. A registration `--webhook-target` wins, then the project id, then the environment id, then the default URL and secret. The outbox stores the target name. It does not store the URL or the secret. Logs and `registry.json` do not store them either. Every resolved secret and URL is passed to the logger redaction list.

## Idempotency, dedup, cooldown, and rate limit

Official `eventId` values are unique. The inbox and the outbox each keep one row per dedup key, so a delivered key is not queued again.

| Key | When it is used |
| --- | --- |
| `settled:<threadId>:<runId>` | One `thread.run_settled` turn, even when a snapshot and a later event describe it. The raw and URL-encoded spellings of a run id give the same key. The prefix is an inbox key, not an activity. |
| `input:<threadId>:<requestId>` | A `thread.needs_input`. Keyed by request, not by thread id alone, so a new request is delivered. |
| `snapshot-input:<threadId>:<runId>` | Snapshot catch-up. Does not block a later official event for a new request or a new run. |
| `watch:<eventId>` | A `pr.watch_wake`. |
| `ping:<epochMs>` | `doctor --ping`. |
| `reauth:<environmentId>` | `daemon.reauth_required`. |

Each delivery calls the webhook up to twice. A network error, a timeout, HTTP 408, HTTP 429, or HTTP 5xx is retried once inside that delivery. `Retry-After` is read as delta-seconds and capped at 30 seconds. An HTTP-date value is ignored. The capped value is the pause before the second try. Without it, the pause is 200 milliseconds. Any other HTTP status fails the row immediately.

If the delivery is still retryable and the row has attempts left (`OUTBOX_MAX_ATTEMPTS`, default 5), the row returns to `pending` with `next_attempt_at`. The delay by the attempt count already stored is 5 seconds, 30 seconds, 2 minutes, then 10 minutes, or longer when the capped `Retry-After` exceeds that step. The 30 second cap means the header can only lengthen the first step. When attempts are exhausted, the row is `failed`. A row left in `sending` is claimed again after 300000 milliseconds.

The POST aborts after `WEBHOOK_TIMEOUT_MS` milliseconds. The default is 15000.

When a delivery is accepted, fails with a non-retryable status, or exhausts its attempts, that key is cooled down in memory for one hour. The cooldown keeps at most 4096 keys. A later claim of a cooled key is returned to `pending` and is not posted.

The default cap is 60 sends an hour (`MAX_SENDS_PER_HOUR`), which stays under the Grok Bot routine limits of about 200 an hour for one routine and 300 an hour for all routines. `replay` uses the same cap and does not use the outbox delay schedule. `/setup` can retry a failed delivery from the page. That retry is the same POST, not a new event id.

## Registration lifecycle

Auto-enroll is off when `autoEnrollProjectIds`, `autoEnrollTitlePrefixes`, and `autoEnrollEnvironmentIds` are all empty. An empty configuration does not list threads and does not register them. When any list is non-empty, a thread is enrolled only if every non-empty list matches. Project ids and environment ids are exact. Title prefixes use `startsWith`. A non-empty environment or thread whitelist still excludes threads outside that whitelist. Passes are at least `AUTO_ENROLL_INTERVAL_MS` apart (default 30000). `0` checks every cycle. The client calls `t3_thread_list` only in this opt-in case, and only when the server advertises that tool. If the tool is missing or the call fails for a reason other than HTTP 401 or 403, the process logs `auto-enroll skipped, t3_thread_list is unavailable` once and keeps polling. Enroll registers the thread with no run id and no webhook target name. It does not add a second row for a thread that is already registered.

On `/setup`, **Watch all threads** enrolls the connected environment. A brand-new thread is enrolled when its first webhook event arrives, without waiting for cron. **Sync now** on that page runs a sync immediately.

A title prefix such as `[bot:alerts]` selects threads. It does not select a URL. Point that daemon's default webhook at the bot, or map the project or environment onto a named target. Two bots that share an environment and the same project ids are two daemons.

Auto-unregister is off unless `autoUnregister` or `AUTO_UNREGISTER` is true. When it is on, a registration is removed only after the tracked run has reached terminal `thread.run_settled` (`lastOutcome` and `settledRunId` are both set), its activity is `turn_ended`, and one of these is true: the notice is `coding_round_incomplete`, `pr.watch_wake` is absent or not polled, or a `pr.watch_wake` with `watchEnded: true` has been stored for that registration. A finished coding round stays registered while `pr.watch_wake` is being polled and the watch has not ended. A new settled run clears the stored watch-ended flag. A watch that ends before the run settles does not drop the registration by itself. `needs_input` clears the settled run so a later round is not removed early. A snapshot that shows a newer or active run also makes the registration ineligible until that run settles. A settled run that a snapshot finds too late to wake for still counts as settled, so with auto-unregister on, a thread that finished during a long outage can be removed without a wake. Set `BRIDGE_SNAPSHOT_WAKE_MAX_AGE_MS` to `0` to be woken for it. The removal happens after the wake is queued, so the outbox row is still delivered.

Removal records a retired thread: environment id, thread id, the settled run id, and the time. Auto-enroll skips that thread while its latest run id is missing or still equals the retired run id. A newer latest run id clears the mark and enrolls the thread again. Manual `register` also clears the mark.

`lastKnownStatus` is `unknown`, `running`, `needs_input`, or `turn_ended`. A stored value of `settled` is read back as `turn_ended`. Nothing writes `settled`.

## Security model

The daemon is read-only toward T3. It does not merge, approve, deploy, or write to the environment it watches. Optional approval and pull-request merge exist only in the opt-in routine recipes under [`recipes/`](../recipes/). The autopilot recipe is off unless you paste it into a Grok Bot routine and grant that connector the write tools. The Companion template in that directory stays read-only until the operator changes its line `Write mode: off` to `on`. That opt-in allows `t3_thread_launch` and `t3_thread_send` only from a human message in the Bot's own conversation, after the Bot states the action and the person confirms it once. A wake-triggered run never writes. It does not authorize `pull_request_merge`, `pull_request_create`, or `t3_project_delete`, and it does not ask the operator to clear those proxy deny checkboxes.

Wake bodies set `untrusted` to true. They carry no OAuth token, no webhook secret, and no setup password. The receiver must verify ground truth with `t3_thread_read` before it acts. Routing fields (`chatId`, `conversationId`, `sessionId`, `replyTo`, `title`, `link`) are hints for the routine. A wake does not, by itself, inject text into the chat that launched the thread.

The Bearer secret is sent only as `Authorization: Bearer` and is never logged. Logger redaction covers resolved secrets and URLs. `status` does not print the raw cursor or any secret. Doctor output is redacted. `registry.json` stores a target name, never a URL or a secret.

OAuth tokens live at `OAUTH_TOKEN_PATH` with mode 0600. `.env`, `wrangler.local.toml`, `.env.cf-local`, webhook secrets, and SQLite files are gitignored. Report vulnerabilities in private. See [SECURITY.md](../SECURITY.md).

`/setup` hashes the password with Web Crypto PBKDF2-SHA256 (100,000 iterations) and locks that hash atomically in Durable Object SQLite. A repeat create returns `409`. The session cookie is `HttpOnly; Secure; SameSite=Strict` and lasts 12 hours. The page does not keep the plaintext password. Sign-in locks after repeated failed passwords. A successful `ADMIN_SECRET` sign-in bypasses that lock. The cookie is signed with a key derived from the stored setup session key (or from `ADMIN_SECRET` when there is no stored password) for the purpose `setup_session`, and it carries a session epoch. Logout and **Change password** bump the epoch, so older cookies stop working. **Change password** also revokes every MCP OAuth grant and rotates the static proxy bearer when one exists. Mute stops delivery without deleting the T3 connection. `ADMIN_SECRET` is an optional escape hatch for a forgotten password, `/admin/*`, or `cf-init`. It is not accepted as an `/mcp` proxy bearer. Normal onboarding does not set it. An optional `SETUP_CLAIM_CODE` must be typed with the first password, so a stranger who finds a fresh Worker URL cannot claim it.

MCP OAuth access tokens are bound to the resource they were issued for: a token issued for `/mcp` does not work on `/mcp/<name>`, and the reverse. Changing an extra channel's kind or URL without sending a new secret clears the old secret, so a stored Bearer is never replayed to a new host. Outbound webhooks do not follow redirects, and a 3xx response counts as a failed delivery.

The optional `/mcp` proxy returns `404` until it is enabled. A dedicated `MCP_PROXY_SECRET` and `MCP_PROXY_DENY_TOOLS` are how write and merge tools stay off that path. The proxy is not a second set of credentials for the wake receiver.

The Node single-instance lock is mode 0600. A second live `run` exits 1. Exit 2 (HTTP 401 or 403) is excluded from systemd restart so a dead token does not loop. Under launchd the generated and example plists set `T3_WAKE_SUPERVISED=launchd`, which makes that exit status 0 so `KeepAlive` does not loop. The `daemon.reauth_required` alert, when enabled, fires at most once per 24 hours per accepted POST.
