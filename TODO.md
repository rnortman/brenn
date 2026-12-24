# TODOs

## `mqtt-refused-status-alert-test-sees-two-alerts`

`a_refused_status_holds_nothing_back_and_is_alerted` in `brenn-bootstrap`
(`src/reload/mqtt_broker_tests/egress.rs`) failed once under the full
`make check`, a pre-commit run of a change that touches no egress or alert
code (the automation `mqtt_publish` action): two "status not published"
alerts had been raised where the test asserts exactly one, both send-rate
refusals of a delivery status. It passed three of three reruns. It failed
once more in one of five reruns of the broker suite during a later change
that also touches no egress or alert code (an MQTT publish taking a number
or boolean `body`), with the machine's load average around 16; what that
failure observed was not captured. It failed twice more in pre-commit
runs of one later change (the edit of a parked message), each time with
two alerts where one is asserted, and passed each time on the retried
hook; that change touches no egress or alert code, but it does restructure
the publish path every status publish passes through (`publish_core` in
`brenn-messaging/src/publish/mod.rs`): the gates that decide a publish
were split from the half that spends rate and budget, with the send-rate
check itself not changed. The cause is not established. The test
gives its status channel a send rate that admits one status and makes two
publishes that name it, so several statuses are refused by design — the
second publish's `handed`, and every later status of both — and what the
test pins is that they raise one alert: the one that opens the reader's
"status not published" episode (`brenn-server/src/mqtt_egress.rs`,
`open_or_withhold`), the rest being withheld. One reading from the
source, not run: the reader's `Drained` report closes that episode
(`close_episodes`), so if the reader runs dry between two refused
statuses, the next refusal opens a second episode with its own alert, and
the test, which polls until it sees any such alert and then asserts the
count, sees two when both land before its first look. On that reading the
second alert is the server doing what its episode rule says and the test
asserts something the rule does not promise. Not excluded: that the
server raises a duplicate or miscounted alert for one refused status.
This is the alerting of the MQTT outgoing path; an operator alert raised
twice for one failure, or a test that cannot tell, are both defects, and
`make check` is the pre-commit gate, where a test that fails at random
teaches retry-until-green. Done = the cause is established, and either
the test is made deterministic (if the second alert is legitimate
behaviour the test failed to pin down) or the duplicate alert is fixed in
the server, with the test passing reliably under the full `make check`;
a retry is not a fix. Code site
(`TODO(mqtt-refused-status-alert-test-sees-two-alerts)`): the alert-count
assertion in the test.

## `post-pull-hooks-per-repo`

An agent's `post_pull_hooks` run after a pull of any repo the agent mounts, and
the configuration cannot tie a hook to the repos it is about. A hook that
rebuilds data from one repo therefore also runs after a push to every other. The
only way around it is a shell test of `BRENN_REPO_SLUG` in the hook's command,
and Brenn starts a container for a container hook even if that test then does
nothing.

It can also lose a run. While an agent's post-pull hooks run, those for a further
pull are skipped and not made up for (the `try_lock` in `handle_advanced`,
`brenn-server/src/repo_sync/reactor.rs`). So hooks running for one repo can
swallow the run that another repo's pull needed. This is from reading the code
and was not observed.

The work: let the configuration name the repos a post-pull hook runs for, refuse
at boot a name that the agent does not mount, and start only the hooks that the
pulled repo calls for. Start and startup hooks are not about a pull and stay as
they are. Done = a hook tied to one repo runs after a pull of that repo and not
after a pull of another; a hook of one repo no longer keeps another repo's from
running; tests show both; and `docs/config-dsl.md` describes it. Code site
(`TODO(post-pull-hooks-per-repo)`): where `handle_advanced` starts the hooks.

## `python-bus-server-test-not-attached-after-reattach`

`OutsideGrantTest.test_a_subscribe_outside_the_grant_loses_the_connection_and_reattaches`
in `attach/python/brenn_bus_server_test.py` (target
`//attach/python:brenn_bus_server_test`) failed once under the full
`make check`, a pre-commit run of a change that touches nothing under
`attach/` (the edit of a parked message): the test had waited until the
client's status read `Attached`, and the publish on the next line raised
`brenn_bus.NotAttached: no live attachment`; the other 29 tests of the
target passed. It passed on an uncached rerun alone and in the retried
hook, with no change. The cause is not established; the test runs the
real server, so a server fault is not excluded. Done = the cause is
established, and either it is fixed or the test is shown to assert
something the code does not promise and is changed to assert what it
does; a retry is not a fix. Code site
(`TODO(python-bus-server-test-not-attached-after-reattach)`): the publish
after the reattach in that test.

## `quality-compact-end-detected-two-ways`

Brenn decides in two ways that the `/compact` it sent has ended. For an agent
with `context_handoff` it is the `/compact`'s own `result`
(`ends_compact_command` in `brenn-server/src/active_bridge/compaction/mod.rs`).
For any other agent it is a `compact_result` status, or a `result` after a
compact boundary (`handle_status_change` in
`brenn-server/src/active_bridge/cc_event_loop/status.rs`). Claude Code sends the
same frames in both cases, so each change of its behaviour has to be handled
twice.

The second way is also incomplete. A `/compact` that finds nothing to compact
sends neither a status nor a boundary, so the phase stays `Compacting` and the
bridge never goes idle; this shape was measured on an empty session only.
Claude Code 2.1.123 reports a failure twice, and the second report raises an
alert about protocol drift that is none.

Needs a decision, because it changes compaction for agents that do not use
handoffs. Their messages are written behind the `/compact` and not held. And on
2.1.123 a `result` does not name its command, so a `/context` typed just ahead
of the `/compact` would be taken for its end.

Done = the `/compact`'s `result` ends the phase for every agent, the status
handler changes no state and raises no alert for an expected report, and the
measured shapes (success, failure reported once and twice, nothing to compact, a
message ahead and one behind) are tested without `context_handoff` too. Code
site (`TODO(quality-compact-end-detected-two-ways)`): the first `Compacting` arm
of `decide_at_turn_end`.

## `quality-config-mounts-threaded-beside-root-list`

`validate_surface_assets` and `validate_surface_assets_in`
(`surface/server/src/lib.rs`) take the surface `RootList` and, beside it,
`config_mounts: &BTreeSet<String>`, the names of the config-carrying mounts
whose kinds' stylesheets are not linked. Every production caller builds both
from one `Roots` (`roots.surface_roots` and `roots.config_mount_names()`), but
nothing holds the two arguments to agree: an empty set type-checks, is what
the tests pass, and links a config-carrying mount's sheet on every page that
places its kind, which re-skins a page such a mount may not re-skin. The
per-mount fact belongs on the value that already names each root's mount:
`RootSource::Mounts` (`brenn-dsl/src/roots.rs`) carrying whether each mount is
config-carrying, or a surface-owned roots type that only `Roots` builds. Which
of the two is a layering decision, since `RootList` is shared by the module
and components lists. Done = the asset pass learns which mounts carry config
from the roots value itself, the flag form answers "none" by construction, and
the separate parameter is gone. Code site
(`TODO(quality-config-mounts-threaded-beside-root-list)`): the doc comment of
`validate_surface_assets_in`.

## `quality-misleading-panic-text-documented-instead-of-corrected`

`allocate_retained_seqs` (`brenn-messaging-store/src/db/bus.rs`) panics with
"messaging: allocate_retained_seqs: channel <uuid> has no row: " followed by
the error for every error its `UPDATE messaging_channels … RETURNING` returns
through `query_row`. Only `QueryReturnedNoRows` means a missing row; a busy or
locked error, an I/O error or a full disk is reported as one too. The
function's own doc comment says the row always exists, so the message sends
whoever reads the crash after a broken foreign-key invariant that did not
break. It is reached through `allocate_retained_seq` and
`assign_retained_seqs`, inside transactions and outside them. Done = the error arm
keeps "has no row" for `QueryReturnedNoRows` alone and panics with the channel
and SQLite's error, without that claim, for every other error, with a test
that the no-row case still reads as before. Code site
(`TODO(quality-misleading-panic-text-documented-instead-of-corrected)`): the
error arm of `allocate_retained_seqs`.

## `reuse-strict-date-check-copied-from-graf`

chrono's date parsing takes shorter numbers than `YYYY-MM-DD`, and reads `26-05-01` as the
year 26. `ContextFactsEdit` refuses such a date (`edit` in
`brenn-server/src/active_bridge/brenn_tools/context_facts_tool.rs`), by a check that the date
is written back as the same text. Six other places whose format is `YYYY-MM-DD` do not:

- `parse_ts_str` (`brenn-usage-db/src/lib.rs`), for the `ExportUsage` tool and
  `brenn-usage-obs`. With such a `from`, the export has all rows up to `to`, and no error.
- `parse_date` (`brenn-usage/src/cli.rs`), for `--from` and `--to` of `brenn-usage`.
- `parse_expires_at` (`brenn-server/src/active_bridge/brenn_tools/timezone.rs`), for the
  `SetUserTimezone` tool. The expiry is then long past.
- `expect_date` (`brenn-lib/src/config/dsl_lower.rs`), for dates in the configuration.
- `TodoDone.completion_date` and `TodoSchedule.date` (`brenn-ws-types/src/lib.rs`), in messages
  from the browser. serde reads them with chrono's parser, and Brenn hands graf the year 0026.
  Brenn's own frontend sends only full dates.

The work: one strict parser in brenn, used at all seven places, with a serde form for the two
messages. Each refuses unpadded dates such as `2026-5-1` too, which the six read correctly
today, because the format of all is `YYYY-MM-DD`. Each keeps its own error message, and the
message names that format; those of `brenn-usage`, `SetUserTimezone` and the two messages do
not yet. To be decided: the crate the parser belongs in, since `brenn-usage` and
`brenn-ws-types` depend on none of the others. Done = each of the seven refuses `26-05-01` and
`2026-5-1` with such a message, a test at each says so, and the check is written once. That
unpadded dates are refused too is an agent's decision, so that there is one rule for dates; the
maintainer can overrule it.

## `scheduling-component-managed`

The automation engine (`brenn-automation`) is a host cron timer loop
that does not use `deliver_after`, against the instructions file's
"There is no scheduler subsystem — do not add one, do not reach for
cron or sleep loops" and `docs/message-bus.md`'s "no separate scheduler
subsystem, no cron abstraction". The owner, 2026-10-29, as relayed by
the PA agent's MQTT wishlist: "we need a new scheduling system here,
and probably it should all be managed by wasm components. The scheduled
stuff anyway. No LLM in the loop." The MQTT project did not build that:
it gave the existing engine an MQTT action, with a payload fixed at
create or edit, so that lighting schedules could reach MQTT. Left
undone: recurring work scheduled by WASM components on `deliver_after`,
which is also where a computed or templated payload belongs (vacation
mode, agenda items). Done when either recurring schedules are owned by
components on `deliver_after`, the host cron loop is gone and existing
jobs — `brenn:` and MQTT actions alike — are migrated or recreated; or
the instructions file and `docs/message-bus.md` name the automation
engine as the sanctioned exception to the rule, and say why.

Since the unattended-fires change the engine also holds the bound on
what a job set written by an LLM with no human approval can publish:
fires draw no conversation's send budget
(`PublishOrigin::AutomationFire` in `brenn-messaging`), and an
operator-set cap on one app's fires in any 24 hours
(`max_fires_per_day_per_app`, the `automation_app_fires` table, the
`app_fire_cap` outcome) lives in the host engine
(`docs/security-posture.md` §7.7). Writing a job is the priced
reaction: `AutoCreate`, and an `AutoEdit` of a job's action or trigger
or one that enables it, draw one unit of the calling conversation's
send budget (`brenn-server/src/automation_intercept.rs`,
`brenn-server/src/active_bridge/impetus_pool.rs`). All of that goes with the engine,
the origin variant included. Whatever replaces it must carry an
equivalent bound that the operator sets, the app cannot raise and time
alone refills, and existing deployments' cap setting is migrated or
dropped by name in `CHANGELOG.md`; and whatever lets an LLM choose what
a schedule publishes must price that choice against the choosing
conversation's send budget.

## `search-along-route-missing-detours`

`SearchAlongRoute` gives a place `detour_minutes` only on a `drive`,
and only when the place projects inside the window whose search found
it (`brenn-wasm/components/google-maps-tools/src/logic.rs`,
`along_route_searched`). Two kinds of place go without one:

- Places found along a `walk` or `bicycle` route. Giving them a figure
  means sending `routingParameters.travelMode` with the search, so that
  Google's legs are walking or cycling legs, and finding out whether
  sending it changes which places Google returns: the one
  `routingParameters` field tried so far, `origin`, did.
- A drive's place that projects outside the window that found it.
  Google measures its two legs from that window's start and to its end,
  so for such a place they include a turn-around the trip does not
  make. Giving it a figure needs legs measured from ends that lie
  either side of the place.

## `agent-webhook-subscription-third-family`

An agent's static `subscribe` to a `webhook:` endpoint still lowers to its
own raw struct (`AppWebhookSubscriptionRaw`), resolves to its own struct
(`ResolvedWebhookSubscription`) and is copied into a `ResolvedSubscription`
by `build_apps_with_messaging`, which exists only for that copy. Fold it
into `messaging.subscribe` the way `mqtt:` was folded: the endpoint's
channel is in the directory by declaration, the both-depths rule already
keys on the ingress family, and the refusal of `noise` on a webhook
subscription needs a home in the shared resolver or a decision that it goes.
Done when `build_apps_with_messaging` and the two webhook subscription
structs are gone.

## `blob-append-finish-erases-write-error`

`brenn-provider-kit`'s `Append::finish` writes the buffered tail and turns
any `WriteError` into a `Failure` itself, while `Append::write` reports the
same refusal typed. A blob shorter than `max_write_bytes` is written by
`finish` alone, so for most blobs a guest cannot tell a full pool
(`BudgetExhausted`) or a blob past the host's largest (`BlobTooLarge`) from
any other failure without matching text, and cannot answer one in its own
words. Done when `finish` reports a refused write or seal as a typed error
and its callers convert.

## `blob-append-write-copies-whole-argument`

`brenn-provider-kit`'s `Append::write` extends its buffer with the whole
argument before writing full pieces, so a caller that hands it a large
in-memory value holds that value twice; a guest near its memory limit slices
to `max_write_bytes` itself to avoid it. Done when `write` writes full
pieces straight from the argument and buffers only the tail, and its doc
says a caller may pass any length.

## `blob-budget-rule-sized-by-window`

A durable channel's row is deleted by the bus GC pass, not when newer rows
push it out of the channel's window, so between two passes a channel holds
every row published since the last one, and each row holds its blobs in the
blob pool. The documents size the pool by the window all the same:
`docs/config-dsl.md` ("The OAuth tools") gives `blob_budget_bytes` as the sum,
over the inboxes that receive attachment answers, of depth × `max_blob_bytes`,
and `docs/security-posture.md` and `blob-budget-per-component` say a tool
call's blobs rest on its rows "for that channel's window". A caller that takes
more attachment answers between two passes than its result inbox is deep holds
more than the rule counts, and a pool sized by the rule can fill. Decide
whether a row that names blobs is evicted when it is displaced, or the pool is
reaped when a write is refused for budget, or the rule is restated with the GC
interval as a term. Done = the sizing rule in `docs/config-dsl.md` is a bound
the host keeps, with a test that publishes attachment answers past an inbox's
depth between two passes; or the documents state the interval term and no
passage says "for that channel's window" of a durable row's blobs.

## `blob-restart-test-flaky-under-load`

`a_request_on_the_providers_inbox_keeps_its_blob_across_a_restart` in
`brenn-bootstrap` (`src/reload/blob_tool_call_tests.rs`) failed twice under the
full parallel `make check`: after every durable channel was evicted and the
store reaped, the blob store's usage was not zero. It passed when run alone and
in three full runs of the crate's tests. The second sighting was a pre-commit
`make check` on the make-mqtt-great-again stack, on top of `94db21d5`, of a
change that touches no blob code (the MQTT `status_to` work): the usage
assertion saw `sealed: 1` against an expected `0`, and the rerun passed with
nothing changed. The cause is not established, and what
held a blob at the reap is not known. One reading is excluded by the source,
though it was not run: that the activation which took the redelivered request
still held the blob, because `read_past_newest` returns once the provider's
position has moved and before the guest has necessarily run. After that wait
the test makes two more calls the same provider answers, a consumer's drain
steps never overlap (`brenn-wasm-dispatch`, the serialized drain loop), and
both calls are answered by later steps, so that activation has ended before the
first of them returns. The same reading does not cover the last call: a
provider's completion reaches the waiter from inside the provider's activation,
so the final `read` call returns while that activation may still be running,
and nothing waits for it to end before `evict_everything_and_reap`. What may
still be held then is in the sighting of a 20-byte blob below; whether this is
the cause was not checked. Other holders at the reap were not examined. The
assertion is in `assert_nothing_outlives`, which four other tests call. `make
check` is the pre-commit gate, and a test that fails there at random teaches
retry-until-green; and usage not zero after a reap, in a test about a blob
surviving a restart, may be a blob that really outlives its holders. Done = the
cause is found, both of usage not zero and of a blob file left on disk at zero
usage (the sighting of a file on disk below), and for each either the tests wait
for what they depend on or, if a blob or its file can outlive the reap, that
defect is fixed, with the tests passing reliably under the full parallel `make
check`; a retry is not a fix. Code site
(`TODO(blob-restart-test-flaky-under-load)`): the two assertions in
`assert_nothing_outlives`.

A third sighting, in a `make check` on the same stack, on top of `13baad4c`,
of a change that touches no blob code (the one MQTT matcher type and match
function): the failure was reported at `blob_tool_call_tests.rs:328`, which
is the same usage assertion in `assert_nothing_outlives` as the first two,
and a rerun of the target passed. The panic text was not kept, so the usage
it saw is not known. The same report called the failure a provider
`not-pending` race; `not-pending` is what a different assertion of this test
expects of the provider's late completion, earlier in the test, and nothing
kept shows that assertion failing. On the location given this is the same
failure point as before, not a second one, and it adds nothing to what is
known of the cause.

The same assertion has also failed in another test,
`every_holder_lets_go_and_nothing_outlives_the_windows`, so the failure is not
confined to one test. This was a pre-commit `make check` on top of `97069e66`,
of a change that touches no blob code (reading a conversation's stored chat):
the usage read `BlobUsage { sealed: 1, unsealed: 0, charged_bytes: 2 }` where
zero is expected, and the retry passed with nothing changed. In 8 further runs
of the test target with that change, the test named first in this entry failed
once, at the same line. The target was not run without the change.
The 2 bytes fit the open reading above: this test's last call, `complete_late`,
has the provider make a 2-byte blob, which the guest still holds when its answer
reaches the waiter. That is from reading the code and was not reproduced. Blobs
of earlier calls in this test are 2 bytes too, and it does not explain the
failures of the test named first, whose last call makes no blob.

`every_holder_lets_go_and_nothing_outlives_the_windows` has also failed at the
other assertion of `assert_nothing_outlives`, the one about files on disk:
the usage read zero, and one blob file was still there. Every earlier sighting
is of the usage assertion. This was a `make check` on top of `5f062c6e`, of a
change that touches no blob code (the format of facts lists, and size limits
in characters), and the test passed in the next three runs. The panic text was
not recorded, so the file's name is not known, nor is whether the file went
away a moment later. One reading would make this harmless: when the last hold
on a blob that no durable row has named is dropped, `BlobHold::drop` takes the
blob out of the usage first and removes its file after releasing the index
lock, so a check in between sees zero usage and a file. The 2-byte blob of
`complete_late` is such a blob, and may be let go that late. This is from
reading the code and was not reproduced, and it does not rule out a file that
stays.

The test named first in this entry has failed once more, at the usage
assertion. This was a pre-commit `make check` on top of `4a794289`, of a change
that touches no blob code (which commits repo sync reports as pulled): the
usage read `BlobUsage { sealed: 1, unsealed: 0, charged_bytes: 20 }` where zero
is expected. The test alone then passed 20 of 20 runs with that change, and the
retried `make check` passed with nothing changed. This is the first size known
for this test. The document it stores, `b"survives the restart"`, is 20 bytes
long, and the only other blob it makes has 2, so the blob left over looks like
that document. One holder at the reap could be the pending record of the last
call, `read`, which is handed the document: `deliver`
(`brenn-tool-registry/src/provided.rs`) sends the answer to the waiter before
it drops the record and the record's holds, so the test can evict and reap in
between. The guest is not a holder then, because it closes its handle before it
answers. A reap passes over a held blob, and a durable blob whose last hold goes
after that stays until the next reap. If this is the cause, the blob is
reclaimed late and not lost track of. All of this is from reading the code and
was not reproduced, and other holders were not ruled out.

## `blob-unlink-already-gone-panic`

`every_holder_lets_go_and_nothing_outlives_the_windows` in `brenn-bootstrap`
(`src/reload/blob_tool_call_tests.rs`) failed once under the full parallel
`make check` with a panic from the blob store's `unlink` helper
(`brenn-messaging-store/src/blob/mod.rs`), which panics when removing a blob
file fails. The failure was reported as the file being already gone. It was a
pre-commit run on the substrate-and-mqtt-rework stack, of a change that
touches no blob code (a surface page coming to serve
`blobs.publish-parameterized` and `mqtt-port`), and the retried hook passed.
Whether the full panic text was kept is not known; what was recorded names
only the helper's line and a file already gone, so the file's path, the error
the OS gave and which of the helper's six callers ran are not known. Two
callers are in `blob/mod.rs` and four in `blob/durable.rs`, and not all of
them remove a held blob: the boot sweep removes files with no referenced row,
and the directory claim removes the owner record's temp file. Not known
either: whether the blob store removed the file twice or something else
removed it first, and whether this is related to
`blob-restart-test-flaky-under-load`. That entry is a different failure, an
assertion in the test (usage not zero, or a file left on disk) and not a panic
in production code; it has been seen in this test too. The reruns of the
crate's tests that were recorded failed
`a_request_on_the_providers_inbox_keeps_its_blob_across_a_restart`, one run in
four with the change and one in six without it; no second unlink panic was
recorded. The panic is not the defect.
What needs finding is why the file was gone: if it was a held blob, this may
be a blob reclaimed twice, which a deployed server could hit and not only a
test. Done = the cause is found, and either the removal of a file already
removed is fixed with a test, or it is shown to be an artifact of the test's
teardown and this entry says so. Code site
(`TODO(blob-unlink-already-gone-panic)`): the `unlink` helper.

## `calendar-write-blob-body-unconfirmed-against-live-google`

`CalendarCreate` and `CalendarUpdate` admit a description of up to 8,000
characters and no longer ask Google for the description back: their
`fields` mask leaves it out. The event's bytes and headers reach Google as
before, and the form is proven against a stub that records bytes; no run has
reached Google. Unconfirmed: that Google stores a description of that length
whole, and that it answers the masked write as the stub does. Done when one
event is created and one updated, each with a description near the bound,
through a deployed brenn against a real account and read back whole with
`CalendarEvent`, or the bound or the mask is corrected to what Google takes.
The comment sits at `event_write_query` in
`brenn-wasm/components/google-calendar-write/src/logic.rs`.

## `calendar-write-bounds-set-by-guest-fuel`

`CalendarCreate` and `CalendarUpdate` send the event as a blob body the
component builds, so the 64 KiB arguments cap no longer bounds an event's
fields. Its description is bounded at 8,000 characters, the component's own
cap and not Google's. What a longer one costs is fuel. The class declares no
`fuel`, so its instances run on the standard figures unless the operator
grants more, and the shares below are of the standard grant. Measured on the
real host under production limits, every other field at its widest, least
completing grant by bisection to 50,000 fuel, as shares of the production
grant at the bound for the window new (a create, an update and a delete in one
activation), the window settling, five late answers to ended updates, the
window new over five ended updates' rows, and the window new beside five
late answers: U+0001 0.172, 0.204, 0.137, 0.263, 0.196; `"` 0.174, 0.210,
0.120, 0.257, 0.186; `\` 0.175, 0.210, 0.120, 0.257, 0.186; line feeds
0.183, 0.211, 0.120, 0.266, 0.190; U+1D11E 0.165, 0.182, 0.102, 0.209,
0.165; ASCII 0.131, 0.185, 0.097, 0.175, 0.146. The activation that binds is
the window new over five ended rows, with line feeds: 19.5M of a 73.3M
grant, against the margin of 19/28. Five ended rows is the count measured
and nothing bounds the count: one such row adds 1.66M fuel (U+0001), 1.21M
(`"`, `\`), 1.22M (line feeds), 0.73M (U+1D11E) or 0.60M (ASCII) to every
activation until its answer comes or 420 s pass. The margin absorbs, in that
order of contents, 22, 25, 25, 24, 52 and 57 more over the window new; 49,
61, 61, 60, 112 and 130 beside the late answers; and 15, 22, 22, 22, 41 and
50 over one small create, the least room, because a small request's bytes
bring nothing above the standard 50M `minimum` (U+0001: 8.4M of a 50.1M
grant). `kit-sweep-decodes-expired-backlog-rows-unbudgeted` is what would
bound it. 8,000 is a cap chosen by the owner's proxy and not a measured
ceiling: nothing above it was measured. Raising it takes the same measurement
at the raised bound, and the unpaid pass over ended requests' rows bounded
first. If the raised bound does not fit the margin on the standard figures,
the class can declare a higher `per_body_byte` or `minimum`, which every
instance must then grant. Its attendees stay at 8,000 bytes together and its
recurrence at five lines of 500 characters, figures first derived from the
arguments cap and kept unmeasured: what they cost at higher caps was last
measured before a request's body bytes brought fuel and while a late answer
to an ended request was still decoded, when two settles at 50 addresses of
320 characters and 20 lines of 1,000 cost 62.2M fuel with no description,
and has not been measured since. Lifting any of the three waits on a
measurement of the widest event at the raised caps under the margin, or on
the kit's in-flight row storing only what a settle needs. Done = the description bounded by
Google's own limit or by the instance's blob limits, and the attendee and
recurrence caps measured and raised to what the margin holds, each with a
real-host test at the bound; or a recorded decision that they stay. The
comments sit at the description, attendee and recurrence constants in
`brenn-wasm/components/google-calendar-write/src/logic.rs`.

## `cc-profile-backfill-retire`

Remove the `brenn cc-profile-backfill` subcommand, its log parser
(`brenn-bootstrap/src/cc_profile_tool.rs`), `insert_from_log` in
`brenn-db/src/cc_profile_events.rs`, `open_connection_existing` in
`brenn-db/src/lib.rs` and its wrapper `open_existing` in
`brenn-bootstrap/src/store_open.rs` once the production store has been backfilled from
the `brenn.log` files written before the server recorded profiles. The
`origin` column of `cc_profile_events` and its `log` rows stay, and so does
`cc-profile-export`. Done when the owner confirms prod is backfilled and the
code is gone, with the backfill paragraphs of `docs/claude-accounts.md`
removed with it. Code sites (`TODO(cc-profile-backfill-retire)`): the
`CcProfileBackfill` variant in `brenn-bootstrap/src/cli.rs` and `open_existing`
in `brenn-bootstrap/src/store_open.rs`.

## `cc-tools-and-messages-unvetted`

Claude Code 2.1.357 has tools and system messages that Brenn does not know. In
every server process that starts a session on it, Brenn raises the Warning
alerts "Unknown CC tools detected" and "Unknown CC system message subtype".

- Tools not in `CC_KNOWN_TOOLS` (`brenn-lib/src/config/brenn.rs`): `ListAgents`,
  `McpTaskCheck`, `PublishPlugin`, `ReportFindings`, `SavePlugin`,
  `ShareOnboardingGuide`, `Workflow`. `McpTaskCheck` was reported by only some
  sessions.
- System messages that `SystemMessage` (`brenn-cc/src/protocol/incoming.rs`) has
  no variant for: `commands_changed`, which lists the slash commands, and
  `thinking_tokens`, a running estimate. Brenn drops both after the alert.

What it means today, in the alert's words: "These tools are not in the vetted
list and will be blocked if any app uses disabled_tools". The `--tools` list for
such an agent is `CC_KNOWN_TOOLS` without the disabled ones. An agent without
`disabled_tools` has all of these tools, unvetted.

Needs a decision on each tool: what it can do, and whether an agent should have
it by default. Listing a tool does more than end the alert: it also gives the
tool to every agent with `disabled_tools` that does not name it there. Leaving
it out keeps the alert, and agents without `disabled_tools` have the tool all
the same. So neither fits a tool that agents should not have by default, and the
decision has to say what happens to such a tool. A newer Claude Code may have
more, so start from the alerts of the version then in use.

Done = the decision on each tool is made and carried out, no tool is listed only
to end the alert, each message is handled or deliberately ignored, and a session
on that version raises neither alert.

## `chrome-ignores-phone-unsafe-areas`

Every surface page is served with `viewport-fit=cover`
(`brenn-server/src/routes/surface/page.rs`), which lays the page out under a
phone's status bar, sensor housing, rounded corners and home indicator and
leaves the page to inset itself by `env(safe-area-inset-*)`. The shell kit's
furniture sheet, which `Chrome` takes, clears them for the banner and the
toasts. `Chrome`'s own sheet (`surface/chrome/chrome.css`) reads none of them:
its grid fills the viewport edge to edge, and only the worn skin's padding
keeps content off the housing in landscape. Decide where `Chrome` clears the
unsafe areas at `#surface-root` without making a skin know the device, and
assert it by the sheet's text, since the browser suite's chromium reports zero
insets.

## `chrono-unmaintained`

RustSec lists `chrono` (RUSTSEC-2026-0543) and `chrono-tz` (RUSTSEC-2026-0555)
as unmaintained, with no fixed release; `deny.toml` ignores both advisories by
id so the gate stays green. `chrono` is a direct dependency of most first-party
crates: it is in the envelope's field types, the stored timestamp format and
the automation schedule's time zones. Choose a replacement (the advisory names
`jiff` and `time`), and move every crate and both lockfiles to it, keeping the
stored and wire timestamp formats. Done = neither crate is in `Cargo.lock` or
`brenn-wasm/components/Cargo.lock`, and both `ignore` entries are gone from
`deny.toml`.

## `commit-by-other-conversation-brings-no-handoff-request`

With `context_handoff`, a notice that commits were made in an agent's own
clone (`repo_sync:local`) does not count as something new, so it brings no
further request for a handoff (`bring_news` in
`brenn-messaging-store/src/ingress.rs`). The rule is meant for the agent's own
commits, but it also covers commits made in that clone by another of its
conversations, by another agent with the same clone, or by a person by hand.

To do: count such a commit as new where Brenn knows that another conversation
made it. That is the case for `GitRepoCommitAndPush`. After a successful push
it sends a sync trigger with its conversation
(`brenn-server/src/active_bridge/brenn_tools/git.rs`), and the cycle leaves
that conversation out, so every conversation that still gets the notice is
another one. The trigger alone is not enough:

- It names the remote, not the clone or the commit. The cycle covers all clones
  of the remote, and the movement it finds can also hold commits that the
  recipient made in a shell.
- `GitRepoPull` sends the same trigger, and local commits found in its cycle need
  not be the work of the conversation it names.
- If the push fails there is no trigger, and a poll can report the commit before
  the trigger is handled.

So the tool has to hand over which commit it made in which clone. The stored
notice has to carry the difference, because `bring_news` sees only the stored
row, and the agent's text must not show it.

One effect to expect: two conversations on one clone that are both over the
threshold, and both answer each request with such a commit, then keep each other
being asked, as two agents that push to one remote already can.

Not part of this: commits from a shell or by hand. Git does not say which
conversation made them, so they go on not counting. The same holds for a commit
through `GitRepoRun`, which passes on any git command and does not look at what
it did.

Done when a commit that one conversation makes with `GitRepoCommitAndPush`
brings the next request to another conversation on the same clone, and a test
shows it.

## `component-ingress-port-depths-inherited`

A component's `in` port bound to an ingress-family channel (`mqtt:`,
`webhook:`) takes an omitted `push_depth` or `retain_depth` from the
channel's rung (`resolve_wasm_consumers`), while an agent's subscription to
the same channel must state both: the shared resolver
(`resolve_app_messaging`) refuses to boot otherwise, because such a
channel's rung is an in-code family default unless a tuning block covers
it, and inheriting it is inheriting a number the operator did not state.
Bring the port under that same check, so one both-depths rule covers both
principals; a surface binding's port resolves an omitted `push_depth` from
the rung the same way (`resolve_page_queue_depth`) and comes under it too.
The design must handle the out-of-tree impact: a component binding that
omits a depth on such a channel boots today and stops booting, so every
out-of-tree config that has one needs the depths written before the deploy,
and the change is called out in the CHANGELOG. Done when a component or
surface binding on an ingress-family channel that omits either depth panics
at boot with the text an agent's subscription gets, the check is one piece
of code for all of them, and `docs/config-dsl.md` states the rule once for
every subscriber.

## `context-handoff-texts-maintainer-review`

The maintainer asked to see all the guidance that Brenn gives an agent about its context
facts and the handoff to a new session, because agents had worded most of it. He edited a
first file of these texts, and the code follows his edits. A second file has the texts that
were not in the first, exactly as an agent sees them, with made-up facts and chat. It is
`unseen-texts.txt` in his private design records, with an untouched copy beside it,
`unseen-texts-as-built.txt`.

The next step is his: he edits `unseen-texts.txt`. Until he has, there is nothing to build
here. Nobody else writes to the two files, makes another while they exist, or rewords these
texts to their own taste. A text that has become wrong is still corrected, except for the
contradictions below.

Then the code is made to match his edits, by the rules at the top of the file. The untouched
copy shows what he changed. Where he changed nothing, the text stays as the code has it by
then. One note in the file is out of date: section 5 says that a session without facts is not
given the sentence on the format of an item. It is now. If he deletes it there, it goes.

He has seen and edited the descriptions of `RequestCompaction` and of the one facts tool there
was then; the block at the start of a new session, for a list in a read-only repo, and the
introduction to the chat after it; the suggestion and the requests to hand off, for a list
with items; the facts tool's answers when it succeeds; the answer of `RequestCompaction` when
it accepts, and when it refuses because of background tasks or a missing facts file; and the
notice of a called-off handoff, except for its reasons. Agents then changed some of his words,
and the second file shows him where:

- The prompts and replies say that the new session knows "the end of this chat with chat and
  bus messages". He wrote that in the description of `RequestCompaction`. In the others he had
  left "with your bus messages", and an agent changed them to match. He has not said which he
  wants there.
- The description of `RequestCompaction` says "with one ContextFactsEdit call", where he wrote
  "with one ContextFacts edit".
- He asked for two tools in place of the one. An agent chose the names `ContextFactsQuery` and
  `ContextFactsEdit` and divided his description between them. He has not seen the two
  descriptions as they now read.

He has not seen the rest, which agents worded. Those that tell an agent what to do, or how
to read what it is given:

- The block at the start of a session in its other forms: for a session that already knows
  part of the conversation; for a list in a writable repo, in a markdown file, or kept by
  Brenn; for a list without items; and the cards that wait for an answer
  (`brenn-render/src/context_facts.rs`).
- What is said of a list that is malformed or cannot be read, and the remedy for each place
  a list can be in; and the suggestion and the requests to hand off when there are no facts
  yet (the same file, and `brenn-render/src/system_message.rs` for how each of them begins).
- All texts as they read when no chat is passed on, `chat_history_chars = 0`
  (`brenn-lib/src/config/context_handoff.rs`, `brenn-lib/src/integration.rs`, and the files
  of the next item).
- The other refusals of `RequestCompaction`, and the reasons in the notice of a called-off
  handoff (`compaction_tool.rs` in `brenn-server/src/active_bridge/brenn_tools/`,
  `brenn-server/src/active_bridge/handoff.rs`, and `render_handoff_refusal` in
  `brenn-render/src/context_facts.rs`).
- The answers of the two facts tools when there are no items or the call fails
  (`context_facts_tool.rs` in the same `brenn_tools/`, `brenn-server/src/context_facts.rs`).
- The marks and headings in the passed-on chat (`brenn-render/src/chat_history.rs`).
- In graf: the example of a batch of edits (`EDIT_EXAMPLE` in
  `crates/graf-facts/src/edit.rs`); graf's own sentences on facts lists in the tools
  `graf_facts_apply`, `graf_facts_check` and `graf_ref_attachments`, and the descriptions of
  the inputs of the first two (`src/cli/mcp.rs`); the help and output of `graf facts`
  (`src/cli/facts.rs`) and its one-line description (`src/main.rs`); and what graf's lint says
  of a temporary file that an edit left behind (`src/lint.rs`).

Those that only name a fault:

- Why Brenn did not read or could not write a facts file
  (`brenn-server/src/confined_open.rs`, `brenn-server/src/context_facts.rs`).
- graf's messages on faulty edits, malformed lists and files it cannot use (`edit.rs`,
  `file.rs`, `format.rs` and `markdown.rs` in graf's `crates/graf-facts/src/`). The few that
  also say what to do belong with the first group.

If the file is missing from his records, the last version in their version history is used.
Only if there is none, an agent makes the file again. It searches the source files named above,
and the code that calls them, for the texts he has not seen and those where agents changed his
words, and shows them exactly as an agent sees them, with made-up facts and chat, the first
group ahead of the second. The lists above can have missed a text; the search decides. The new
file gets an untouched copy too, and says at its top how his edits and notes will be read, and
that he can overrule that. An agent that cannot look in his records asks him for the file.

Some of these texts contradict themselves. That too waits for his wording:

- If a list is malformed or cannot be read, and the agent cannot repair it (it is in a
  read-only repo, or kept by Brenn), the suggestion and the requests to hand off tell the
  agent to update the facts, and then say "You cannot repair it." The refusal of
  `RequestCompaction` and the block at the start of a session say "Keep them current", and
  then "You cannot repair it." The file does not show the suggestion or the block for such a
  list. If he settles the contradiction in one of these texts, his change applies to the
  others too, but only for a list that the agent cannot repair. This rule is an agent's, and
  he can overrule it. Where his words do not fit another of these texts, he is asked.
- If a handoff is called off because the configuration has changed, the notice says that the
  session is restarted, and then that it goes on.

Done = he has edited the file, or said that he is content with it, and the code matches it as
he left it. A text he leaves as it is stays. If he says that he has not read some sections,
this entry stays and names only their texts. If he does not want the review, the entry and its
comment go. Code site (`TODO(context-handoff-texts-maintainer-review)`):
`brenn-render/src/context_facts.rs`, where most of the first group is defined.

## `correctness-await-guard-lint-misses-wrapped-guards`

The `await-holding-invalid-types` entries in `clippy.toml` reject a
`tracing::span::Entered` or `EnteredSpan` held across an `.await` only when
the held local's own type is the guard. Clippy's
`await_holding_invalid_type` compares the top-level type of each value saved
across the await and never looks inside generic arguments, tuple elements or
struct fields, so `cond.then(|| span.enter())`, `(span.entered(), x)` or a
struct holding a guard passes `make check` while leaving the same stale entry
on the worker's span stack. The candidate fix is a `disallowed-methods` ban on
`tracing::Span::enter` and `tracing::Span::entered` (the workspace has no
first-party call to either; `.instrument(span)` and `span.in_scope(...)`
cover the uses), which is a wider rule than rejecting a guard held across an
`.await`: it forbids sound synchronous uses too, and it must be checked
against the `span.enter()` that `tracing_test::traced_test` generates in
test code, where an `#[allow]` is not an acceptable answer. Done when the
gate rejects a wrapped guard held across an `.await`.

## `correctness-built-bodies-share-activation-write-cap-and-fail-instead-of-queue`

`BUILD_BUDGET` bounds how many bodies the provider kit builds in one
activation, not how many bytes they write. Every build and every other blob
write of an activation share the host's bound on bytes written
(`PROCESSOR_MAX_BLOB_BYTES_WRITTEN_PER_ACTIVATION`, 64 MiB), and a build that
bound refuses fails `Logic::body`, which answers the request `internal`
instead of queueing it. Two requests whose bodies are 40 MiB each, arriving
together, fail the second, which a later activation would have built; every
build after it in that activation fails too, and four such failures with
nothing outstanding answer the backlog unattempted. `GmailDraft` returns
`Body::Built` and bounds its files at 10,485,760 bytes together so that its
widest message is under a quarter of the bound and four builds stay inside
it; `google-calendar-write` also returns `Body::Built`, its widest event
under 76,000 bytes, far inside a quarter of the bound; a component whose
body can pass a quarter of the bound meets this. A
refusal cannot be told from
any other failed build today (`blob-append-finish-erases-write-error`).
Decide how the kit holds a build the activation's remaining write bound
cannot hold: a body size the component declares, against which the kit
queues as it queues past `BUILD_BUDGET`, or a typed refusal on which the
kit requeues a build that other writes preceded. Either way a body larger
than one activation's whole bound is answered, never requeued. Done = a kit
test against `MemoryHost::set_write_budget` in which bodies that together pass
the bound are each issued, and one that alone passes it is answered once. The comment
sits at `Run::build` in `brenn-provider-kit/src/activation.rs`.

## `correctness-due-stop-kills-unread-message`

When Brenn is due to stop or replace a Claude Code process (the last tab
closed, a reload, a superseded conversation, an account change), it does so at
the end of a turn. A message written while that turn ran may still wait unread
in Claude Code, which would run it as the next turn milliseconds later. It is
lost with the process. The chat shows it as sent, with no answer and no error,
and no later session is given it. An answer to a card and a bus message are lost
in the same way, because their rows are marked delivered when they are written.

The same happens to a message written at the end of a turn when Claude Code is
about to run another: about a background task that has finished, for a queued
command, or for a message that an interrupt left unread.

A message released after a hold (`brenn-server/src/active_bridge/hold.rs`) can
be lost in this way too. After a background subagent, Claude Code 2.1.346 ran
two such turns, the second an empty one that Brenn does not expect, so more
than one message can be lost. A released message can also be lost if a message
that is in no store, such as a typed one, is written while the released
messages are still being answered: Brenn then takes the end of one turn for the
answer to the next message. Bus messages, events and answers to cards do not
add to this: after a hold, Brenn writes one message of them per `result` until
none is left.

Waiting for one more turn is no fix: the message may have been read in the turn
that ended, and then no further turn comes and the process is never stopped.
Claude Code 2.1.356 does say which messages it has read, if each is sent with a
`uuid`: in `command_lifecycle` frames, and in `user_message_uuids` on the
`result`. Brenn sends no `uuid`. Version 2.1.123, the oldest that Brenn accepts,
has neither.

Direction: Brenn sends a `uuid` with every message, stops or replaces a process
only when none of its messages is unread, and raises `MIN_CC_VERSION`
(`brenn-server/src/active_bridge/cc_event_loop/initialized.rs`) to a version
that reports this. Older versions get no second code path and no warning in
place of the fix.

Needs a design, because it changes when the process of every agent stops: which
report counts as read (after an interrupt, `command_lifecycle` says `cancelled`
even for a message that had been read), and what happens if a report never
comes, since a stop must not wait for ever. To be found out: the oldest version
that reports it. 2.1.356 is known to work; the names also occur in the program
file of 2.1.345, which was not run. The same reports could replace the rule in
`brenn-server/src/active_bridge/facts_delivery.rs` that only the first message
of a process confirms the context facts.

Done = no due stop or replacement ends a process while a message Brenn wrote to
it is unread, whatever made the stop due; with tests for a message read in the
running turn, one waiting behind it, and one waiting behind another turn that
Claude Code was about to run. Code site
(`TODO(correctness-due-stop-kills-unread-message)`): `act_on_idle` in
`brenn-server/src/active_bridge/compaction/idle.rs`.

## `correctness-panic-hook-tests-count-foreign-thread-panics`

Three `panic_hook::tests` in `brenn-obs/src/panic_hook.rs` install a
mail-backend panic hook and then assert an exact value of the process-global
`SEND_PANIC_MAIL_SYNC_CALL_COUNT`: `pending_hook_attempts_send_for_mail_backend`
(1), `at_most_one_send_after_full_hook_supersedes_pending` (1) and
`double_install_pending_hook_sends_twice` (2). The hook is process-wide, and
`send_panic_mail_sync` increments the counter in test builds
(`brenn-obs/src/alerting.rs`), so it counts a panic on any thread. The test lock
orders these tests only against each other. A panic in any other test of
`brenn-obs_test` while one of them is between installing its hook and its
assertion makes the count wrong. The assertion then panics while that test
holds the lock, which poisons the lock, and every lock-taking test that runs
afterwards fails at `lock().unwrap()`. One real failure anywhere in the binary
can therefore show up as a run of `panic_hook` failures that look like a
separate defect. This bears on the `panic_hook` failures `obs-log-capture-test-flaky`
records. It does not establish that this is what happened in that run. The fix
counts only the installing thread's panics: a thread-local counter seam, or a
hook that compares `std::thread::current().id()` with the id recorded at
install. Done = a panic on another thread during any of the three tests' windows
does not change what they assert. The comment is at the test lock.

## `correctness-single-instance-not-checked-on-wake`

`single_instance = true` is meant to allow one live Claude Code process per
agent. Brenn checks it when a message is sent to a conversation without a
process (`check_single_instance_blocked`,
`brenn-server/src/routes/ws/connection.rs`), but not when it starts a process
by itself: after a switch to another conversation, on connecting to one, for a
new conversation of a `persistent` agent, or for a bus message. These all end
in `spawn_if_absent` (`brenn-server/src/state.rs`), which looks only for a
process of the same conversation. So a second process starts whenever the
first one is still there: Claude Code is busy or has background work, a tab is
still open on it, or the agent is `persistent`. Found by reading the code, not
reproduced.

Needs a design: what a tab shows when it switches to a conversation whose
process may not start, and what becomes of a bus message for one.

Done = no path starts a second process for such an agent, with a test for each
of the paths above.

## `dense-request-arguments-outgrow-guest`

A provider's guest parses every new request of an activation into an owned
`serde_json::Value` before it handles any, and arguments that are dense JSON
take many times their bytes as a tree. Measured on the
`processor-kit-file-test` fixture under production limits, with `[messaging]
max_body_bytes` at 393,216: two requests of that size whose arguments are an
array of `0`s trap in the guest's allocator, whatever the fuel; four trap where
the arguments are an array of empty arrays or an object of distinct
three-character keys. Parsing them costs about 212, 163 and 654 fuel a byte,
the last measured close to the memory limit and not separated from the
allocator's growth, against the 256 a byte a request's body brings at the
standard rate (`PROCESSOR_FUEL_PER_BODY_BYTE`), which was sized on string
arguments. At the default request size the shortfall is fuel and not memory:
two 65,536-byte requests whose arguments are an object of keys need about 73.6M
between them, so three or more new in one activation outrun the standard grant.
A class that declares a higher `per_body_byte` covers that shortfall; at larger
sizes it is memory, which no figure buys. A trapped activation fails every
request delivered new to it, so one caller's request fails its neighbours'. The
host checks a conversation's arguments against the tool's schema one level
deep, top-level keys and types, and a component caller's against nothing but a
64 KiB size cap, so dense JSON reaches a guest inside a property its tool
declares as an array or object or leaves untyped, up to the bus cap, and in any
shape from a component, up to 64 KiB. A schema's `maxItems` or `maxLength` is
enforced by the kit in `plan`, after the parse, and by the host not at all.
Decide where the bound belongs: the host refusing a request by its arguments'
element count or nesting before it is published; the host checking a declared
array's or object's contents and limits; the guest parsing a request when the
kit reaches it and not all at once, or without building a tree for arguments
its tool will refuse; or the weight of a parsed request counted into
`wasm-window-byte-cap`'s arithmetic and left to the operator. Done = a
real-host test in which a provider handed a full window of the densest
arguments the host delivers to it, at a bus cap of 393,216, answers or refuses
each without trapping, or a recorded decision beside `parse_request` that the
bound is the component's and the operator's, with the figures in
`docs/component-packages.md`. The comment is at `parse_request` in
`brenn-wasm/components/guest/src/lib.rs`.

## `efficiency-explicit-ack-queue-unbounded-and-scanned-under-shared-lock`

Under `AckMode::Explicit`, `brenn-attach-blocking` keeps one cursor for every
delivery of a tracked channel from the oldest unacknowledged one on
(`SharedState::outstanding`, `attach/blocking/src/supervisor.rs`). A delivery
the application never acknowledges — a worker that died, an exception path
that skipped `ack`, a re-sent copy whose cursor differs from the original's —
pins the queue's front, and from then on the queue grows by one cursor per
delivery until the channel is unsubscribed. Nothing reports it: the crate does
not log, no accessor shows a channel's outstanding depth, and `cursors()`
simply stops advancing, so the next run re-delivers everything since the
missed acknowledgement. Each `SharedState::acknowledge` also scans the whole
queue under the shared lock the supervisor takes to buffer deliveries, so a
pinned front makes acknowledgement O(n) per call.

The crate's documented contract is that every delivery is acknowledged; what
is missing is any signal, or bound, when an application breaks it. Deciding
needs a ruling on which: an outstanding-depth accessor in both languages, a
depth past which the client ends with a distinct `EndCause` (and a Python
`AttachmentEnded` subclass), or both — and what that depth is. A bound also
bounds the scan; with no bound, `acknowledge` needs an index by cursor that
supports marking every equal entry.

Done when an application that misses an acknowledgement under `Explicit` can
learn it from the client, by whichever means is ruled, and `acknowledge` no
longer costs a walk of an unbounded queue under the shared lock.

Code site (`TODO(efficiency-explicit-ack-queue-unbounded-and-scanned-under-shared-lock)`):
`SharedState::outstanding` in `attach/blocking/src/supervisor.rs`.

## `attach-void-cursor-still-reported`

After the server answers a channel's cursor with a gap of `EpochChanged` or
`CursorUnusable`, the client goes on using that cursor until a later delivery
of the channel replaces it. On a channel with nothing to replay none does, and
the dead cursor is held in two places:

- `BlockingClient::cursors()` reports it (`SharedState::snapshot`,
  `attach/blocking/src/supervisor.rs`). An application that saves the map and
  passes it to `attach_from`, as the documentation says to, presents it again
  at every start and is told of the same gap each time.
- `Subscriptions` presents it at every reconnect
  (`ChannelSubscription::token`, `attach/client/src/subs.rs`), and each is
  answered with the same gap.

`BeyondRetained` is not such a gap: that cursor is still good.

On either gap, clear the token as the result is taken in, before any row of
the new span. In the blocking client, set the channel's position to none and
drop its outstanding deliveries (`SharedState::positions` and `outstanding`),
so that acknowledging a delivery from before the gap does not bring its cursor
back. For a subscribe's answer, do it as the answer is routed, before any row
of the new span is buffered. For a `Resubscribed`, do it as `recv` returns the
event, since deliveries of the old span may still be buffered ahead of it.
Decide also what becomes of deliveries still buffered when a dropped channel
is subscribed again.

Also state on `SubscribeAnswer::Subscribed` whether the subscribe carried a
resume claim: an application cannot tell from outside, and has to compare
`cursors()` before the call.

The documentation says that only `unsubscribe` and a `Cursorless` subscribe
give up a position. Change it with the behaviour: `BlockingClient::cursors`
and `ack`, the crate documentation of `brenn-attach-blocking`, and
`docs/python-binding.md`.

Done when tests hold that, after each of the two gaps with no rows, in a
subscribe answer and in a `Resubscribed`, `cursors()` omits the channel and
the next reconnect presents no cursor; that acknowledging a delivery from
before the gap does not bring its cursor back; and that the channel returns
on the first acknowledged delivery of the new span.

Code site (`TODO(attach-void-cursor-still-reported)`): `SharedState::snapshot`
in `attach/blocking/src/supervisor.rs`.

## `efficiency-head-read-rereads-every-source-each-pass`

The MQTT egress reader's head read (`brenn-server/src/mqtt_egress.rs`,
`ClientEgress::unhanded`) reads up to `limit` unseen messages from every
source of the client — its egress channel and each bound port channel — one
after another, keeps the oldest `limit` across them, and drops the rest; the
next pass reads the dropped ones again. While a backlog is drained across N
sources a pass reads about N times the rows it hands, each with its body, and
every wake costs one store read per source. Decide whether to keep each
source's unserved read-ahead in the reader's view between passes (new state
that a source's close and rebind must invalidate, holding up to `limit` per
source), to read each source in smaller pages refilled as its head is taken,
or to accept the cost at the number of bound ports clients carry.

## `errhandling-panic-hook-tests-silence-other-tests-panic-messages`

The six `panic_hook::tests` that take the test lock
(`brenn-obs/src/panic_hook.rs`) each end with `restore_default_hook`, which installs
a panic hook that does nothing, process-wide. The hook in place before the test
is never put back. From the first time one of those tests finishes until the
`brenn-obs_test` binary exits, a panic in any other test of the binary prints
nothing: libtest reports the test `FAILED` with no `panicked at` line and no
assertion message, since that text comes from the hook. A test of these six
that fails its own assertion also leaves its own hook installed for the rest of
the run. The comment on `restore_default_hook` gives std's default hook as
"print to stderr + abort", but that hook prints and does not abort. The fix:
each test takes the prior hook with `std::panic::take_hook` and restores it
from a drop guard, so it is also put back when the test's assertion fails. The
comment is corrected to match. This bears on `obs-log-capture-test-flaky`,
whose record lacks exactly the messages this hook drops. Done = after any
`panic_hook` test, success or failure, a panic in another test of the binary
prints its message. The comment is at `restore_default_hook`.

## `errhandling-restart-collision-classifier-reads-the-previous-runs-log`

`BrokerHarness::await_ready` in `brenn-mqtt/src/test_support/broker.rs`
decides that a mosquitto which exited early lost a bind collision by reading
the last 4 KiB of the broker's log file. That file holds every start of the
broker: each attempt of `start_with` and each `restart` appends to it. The
readiness test reads only the log past `since`; the collision test reads the
whole tail, and `start_with` passes `since = 0` to every attempt. So while an
earlier attempt's "Address already in use" lines are still in the last 4 KiB,
an exit for any other reason is classified as a collision: `restart` panics
with "port N was taken while the broker was down", which names the race
tracked as `mqtt-broker-harness-restart-loses-port`, and `start_with` retries
and ends in "repeated ephemeral-port collisions", where the "not a bind
collision" panic with the real cause belonged. The work: classify an early
exit on the log written since that attempt's spawn, giving each `start_with`
attempt the log's length at its spawn as its `since`. Done = an early exit is
classified by the lines of the start it ended. Code site
(`TODO(errhandling-restart-collision-classifier-reads-the-previous-runs-log)`):
the collision test in `BrokerHarness::await_ready`.

## `fast-gmail-body-fill-to-main`

The make-mqtt-great-again stack carries a commit, "perf(gmail): find the body
fill by bracketing and bisection, not a unit walk", that takes about ten minutes
off every `make check` that re-runs `//brenn-server:brenn-server_test`. `main`
pays the same cost: the helper the commit replaces and the 1 MiB bound that made
it slow are both on `main`. The commit touches no MQTT file, but besides the test
file it edits `TODO.md`, `CHANGELOG.md` and comments in
`brenn-server/BUILD.bazel`, which earlier stack commits also edit, and its
tracker text refers to `make timing`, which exists only on the stack; whether it
applies to `main` by itself has not been tried. The owner either takes the
test-file change (`brenn-server/src/wasm_dispatch_tests/google_gmail_body_e2e.rs`)
to `main` ahead of the stack, or lets it land with the stack. Done = the fix is
on `main`, or the owner has said it waits for the stack.

## `file-link-backslash-refused`

`encode_url_path` (`brenn-render/src/artifact.rs`) does not
percent-encode `\`, and the URL parser reads `\` as `/` in an `https`
path. The file link minted for a file whose name holds `\` is therefore
refused by the path validator (`brenn-server/src/path_validate.rs`, which
refuses any path the parser rewrites), and a browser that follows it asks
for another path: the link does not name the file. Adding `\` to the
encode set is not the whole fix. An encoded `\` reaches the file routes
(`brenn-server/src/routes/file.rs`) as a decoded `\` in a file path, and
what those routes do with one has to be established first. Done = a file
whose name holds `\` has a link that passes the validator and serves that
file, and the minted-link test in `path_validate.rs` covers `\`.

## `gmail-body-forms-above-bound`

The Gmail body tool reads `messages.get`'s answer inside the guest and
refuses a message whose answer is over its bound (1048576 bytes). Guest
memory sets the bound under the host's fixed guest limits, and what holds it
there is a shape the tool's bound tests build by hand, not a message known to
arrive: an answer that is one multipart of tens of thousands of parts, each
only `{"mimeType":"x"}`. That shape peaks at 8.69 MiB of the 12 MiB memory
margin at the bound, the largest peak of the shapes the tests build, and
needs 15.88 MiB one 128 KiB step above it, at about 69,000 parts. The tests'
shapes are not a search of the inputs the reader accepts, so 15.88 MiB is
what that shape needs at that size and not a ceiling on what an input can
need. Four of the shapes, whose parts carry nothing but a `mimeType`, peak at
exactly 8.69 MiB at the bound with from about 33,000 to about 61,700 parts
each, and the step to 15.88 MiB comes as "bare parts" passes 65,536 parts;
the reader collects a multipart's parts into a list that doubles its room as
it grows, and at 1152 KiB the memory test traps while that list grows, asking
for 16,646,144 bytes; which allocation sets the 8.69 MiB peak at the bound is
not measured. Whether Gmail sends an answer of that shape is not established:
Gmail's part format also has `partId`, `filename`, `headers` and `body`, a
part carrying any of them is longer, so fewer fit under the bound, and no
answer from Gmail was examined for which of them it always carries.
Real messages are therefore not known to need that memory: one step above the
bound the same measurement found an answer of parts that each carry a
one-character body at 6.88 MiB, and one of mail's HTML at 4.31 MiB. At the
bound the costliest of the tests' shapes in fuel, an answer of many
one-character HTML parts, spends about 125 fuel per answer byte against the
216.9 that 1/1.4 of the activation's floor and attachment grant gives at that
size. A larger message is reachable only as `format=raw` through
`api-request` by a caller granted it. Lifting the bound while the reader
accepts that shape waits on a read that holds neither the answer nor a form
whole — a streaming reader of the part tree and an HTML-to-text conversion
that works by piece — or on `guest-memory-and-fuel-fixed-constants`. Done =
the tool answers the forms of any message whose answer fits `max_blob_bytes`,
with a real-host test, or a recorded decision that the bound stays. The
comment sits at `BODY_ANSWER_MAX` in
`brenn-wasm/components/google-gmail-read/src/logic.rs`.

## `gmail-body-part-by-reference-unread`

`GmailBody` makes its forms from the text parts `messages.get` carries
inline. A `text/plain` or `text/html` part Gmail answers by `attachmentId` is
left out of every form and reported in `decoding_notes`; it is fetched whole,
as sent, with `GmailAttachment` when `GmailRead` lists it with a `part_id`.
Folding it into the forms needs two nested answers in one result, and a step
can open only the answer delivered to it and carries no blob to a later
step. Whether Gmail serves a message's body text this way has not been
observed. Done = the forms include such a part, fetched through
`messages.attachments.get`, with a test; or a recorded observation that Gmail
does not answer body text by reference, and the note removed. The comment
sits in `GmailBody`'s body reader in
`brenn-wasm/components/google-gmail-read/src/logic.rs`.

## `gmail-compose-late-answers-test-flaky-under-load`

`five_late_answers_to_the_widest_draft_settle_inside_the_margin` in
`brenn-server` (`src/wasm_dispatch_tests/google_gmail_compose_e2e.rs`) failed
once under the full parallel `make check`: a pre-commit run on the
make-mqtt-great-again stack, on top of `13baad4c`, of the one MQTT matcher
type and match function (the ACL builders in `brenn-lib/src/access`, the MQTT
router and subscribe paths), at its commit that reworded one log line in the
MQTT router. The panic was the rig's
bounded wait giving up, `provider_rig.rs`, "… was never owed 1 rows", followed
by blob-file unlink panics during teardown. The full panic text was not kept:
which subscriber the wait was for, and the text of the teardown panics, are
not known. The rerun, with nothing changed, passed in full.

A second test failed the same way on 2026-12-21, in a pre-commit run on top of
`f0bfcea6` of a change to one doc comment and this file:
`a_draft_past_its_file_bounds_is_refused_before_any_call`, in the same file.
The wait was for the component: `provider_rig.rs:511`,
`ParticipantId("wasm:gmail-compose") was never owed 1 rows`. Then a
`tokio-rt-worker` thread panicked in `brenn-messaging-store`, at
`src/blob/durable.rs:358` ("syncing blob file …: No such file or directory")
and twice at `src/blob/mod.rs:433` ("unlinking blob file …: No such file or
directory"), and "panic in a destructor during cleanup" aborted the whole test
process. The rerun, with nothing changed, passed in full.

The cause is not established. What the source shows: the wait (`owed`) polls up to 1000 times
with a `tokio::task::yield_now` between polls, so it is bounded by scheduler
turns and not by time, on a multi-threaded runtime where the awaited row is
published by another task; the test reaches it with a count of one through
`requested_id`, `run_nested` and `start_nested`, five times each. Its sibling
`five_late_answers_to_the_widest_replys_read_settle_inside_the_margin` runs
the same staging helper (`late_answers`) and rests on the same wait, as does
every test in `wasm_dispatch_tests` that calls `owed` or `requested_id`.
Not checked: which of those waits gave up; whether the row would have arrived
had the wait gone on, or was never going to; whether the teardown panics are
only a consequence of the first panic; whether the fuel margin the test
measures played any part. `make check` is the pre-commit gate, and a test
that fails there at random teaches retry-until-green. Done = the cause is
found, and either the test waits for what it depends on or, if the failure
shows a real defect, that defect is fixed, with the test passing reliably
under the full parallel `make check`; a retry is not a fix. Code site
(`TODO(gmail-compose-late-answers-test-flaky-under-load)`): the panic that
ends `owed` in `brenn-server/src/wasm_dispatch_tests/provider_rig.rs`.

## `gmail-draft-upload-unconfirmed-against-live-google`

`GmailDraft` creates its draft by uploading the message it builds to Gmail's
draft upload path: a new draft as a media upload of `message/rfc822`, a reply
as a multipart upload whose metadata part names the thread. The wire form is
taken from Google's reference and proven against a stub that records bytes;
no run has reached Google. Unconfirmed: that Google accepts each upload as
built, files a reply in the thread named, and shows each attachment under its
name and type. Done when one new draft and one reply draft, each with a file,
are created through a deployed brenn against a real account and read back, or
the form is corrected to what Google takes. The comment sits at the upload
call in `brenn-wasm/components/google-gmail-compose/src/logic.rs`.

## `graf-pin-follow-main`

`graf` (`brenn-graf/Cargo.toml`) and `graf-facts` (`brenn-lib/Cargo.toml`,
`brenn-server/Cargo.toml`) name one commit of graf,
`75a99b138ea3dd5cd020a4aec7aeffe3aa1c7883`, instead of `branch = "main"`. That
commit has the fact lists that context handoffs are built on, and graf's `main`
on GitHub was not at it when the pin was set. An ordinary `cargo update`
therefore does not bring in newer versions of graf.

GitHub keeps the commit for certain only while a branch or tag of graf contains
it. It was pushed on the branch
`context-handoff-fixes/24-context-handoff-fixes--agent-texts-and-asking`.
If no branch or tag contains it any more, a fresh build of Brenn may fail. A
fast-forward or a merge commit brings the commit itself onto `main`. A squash
or a rebase does not: it gives the same work another hash. Moving the pin helps
later commits of Brenn only. Those that name this hash go on needing it, and
after a squash or a rebase a tag on it in graf would keep them buildable.

Done = graf's `main` on GitHub contains the fact lists; `graf` and `graf-facts`
have `branch = "main"` in all three files; `Cargo.lock` and
`cargo-bazel-lock.json` name a commit of `main`; `make check` passes; and this
entry and its comment in `brenn-graf/Cargo.toml` are gone.

## `guest-memory-and-fuel-fixed-constants`

Guest memory is 16 MiB (`PROCESSOR_MAX_MEMORY_BYTES`), a constant of the host.
A class can declare more fuel than the standard and an instance grant it, but
nothing buys a guest more memory.
`GmailBody`, which holds Gmail's answer whole and parses it in the guest, now
meets memory before fuel: the standard attachment rate is 256 fuel a byte
(`PROCESSOR_FUEL_PER_ATTACHMENT_BYTE`), raised from 128 once in-guest parses
were measured, its costliest test shape in fuel, an answer of many
one-character HTML parts, spends about 125 fuel per answer byte, and its
bound, 1048576 bytes, is set by memory: a peak of 8.69 MiB of the 12 MiB its
test allows, and 15.88 MiB one 128 KiB step higher. The shape that holds the
bound there is one its tests build by hand, an answer of tens of thousands of
parts each only `{"mimeType":"x"}`, not a message known to arrive; whether
Gmail sends such an answer is not established, so real messages are not
known to need more guest memory than they have
(`gmail-body-forms-above-bound` has the figures). The out-of-tree Fastmail
bundle's file listing parses at about 200 fuel a byte on average at 1 MiB,
which by that average the new rate covers under the margin that bundle's test
holds, and its costliest listing is unmeasured at the new rate; the same
bundle's body tool refuses an answer over 2 MiB on memory. What is undecided
is whether guest memory rises, with what rests on it redone: the body fuel
cap is the body rate times this figure, a store may hold 16 memories of it,
and the windows an operator may size against it are described in
`docs/config-dsl.md`. Done = guest memory raised with at least one in-tree
bound lifted by it under test, or a recorded decision beside the constant
that 16 MiB stays for good. The comment sits at `PROCESSOR_MAX_MEMORY_BYTES`
in `brenn-wasm/src/lib.rs`.

## `kit-sweep-decodes-expired-backlog-rows-unbudgeted`

The provider kit's sweep decodes every backlog entry that has waited past
`BACKLOG_MAX_WAIT_MS` to read when it was queued, then answers it. The decode
is of the whole row, the caller's arguments included, which are as large as
`[messaging] max_body_bytes` allows; no budget counts it. The entry of a
request the host still holds is paid for by that request's body, up to the
body term's cap, and the entry of a request that has ended is deleted on its
key without being decoded, so the activation that traps is one that meets
more expired entries of pending requests than the cap pays for. An activation
that meets enough such entries traps, its store writes
roll back, and every later activation meets the same entries: the instance
stops serving until its store is cleared. It needs a backlog left unserved for
a minute, which is an outage of the API behind it. The sweep also reads every
in-flight row's issue time by parsing over the whole row, and each scan hands
the guest every row of its namespace whole, the backlog's for as long as the
drain issues; both grow with the rows the store holds, not with the
activation's envelopes, and a component's measured bound counts neither
beyond its own steps' rows. Decide whether a row's times are readable without
reading the row (in the key, or a fixed-size prefix), whether the sweep
answers a bounded number per activation, and whether the drain reads the
backlog an entry at a time. Done = an activation that meets more expired
entries than the floor can decode completes, and one whose store holds more
in-flight and backlog rows than the floor and the guest's memory cover read
whole completes, each with a test. The comment sits at `sweep` in
`brenn-provider-kit/src/activation.rs`.

## `mqtt-added-client-clean-start-lost-to-restart`

A client a reload adds must make its first connection a clean start, so
that whatever the broker kept under the slug for an earlier declaration —
its filters, its queued messages — is discarded. The requirement is a flag
in memory on the client's handle (`clean_start_pending`,
`brenn-mqtt/src/state.rs`), set when the reload adds the client and cleared
at its first CONNACK. A server restart before that CONNACK loses it: boot
registers every declared client with no such requirement, and the client's
first connection resumes the kept session, as for a client that was always
declared. The window is short when the broker answers and unbounded when it
does not: a client added while its broker is unreachable, or refusing its
credentials, stays in it until it first connects. The resumed session then
holds what `mqtt-deferred-unsubscribe-not-withdrawn` describes — filters
this process never holds — and delivers what it queued for any filter the
new declaration holds too. The work: decide whether the requirement must
outlive the process, and if so where it is recorded; the per-client record
that entry proposes is one candidate, since a session met with no record is
the same case. Done = a client added by a reload and first connected by a
later process starts clean, with a test, or this is closed as not wanted.
Code site (`TODO(mqtt-added-client-clean-start-lost-to-restart)`):
`require_clean_start` in `brenn-mqtt/src/state.rs`.

## `mqtt-broker-harness-restart-loses-port`

`BrokerHarness::restart` in `brenn-mqtt/src/test_support/broker.rs` starts
mosquitto again on the port the stopped broker gave up, and panics with
"BrokerHarness::restart: port N was taken while the broker was down" when
another socket on the host was given that port in the meantime. Nothing holds
the port between `stop` (or `stop_keeping_sessions`) and `restart`, and
`restart` cannot pick another: its callers' clients are configured with the
number. The panic was seen in two tests of different targets
(`a_withdrawal_met_by_no_session_sends_nothing` and
`a_withdrawal_deferred_while_the_broker_is_down_is_sent_when_it_returns`),
both in one batch of 20 runs each of `//brenn-mqtt:session_resume` and
`//brenn-bootstrap:brenn-bootstrap_mqtt_broker_test` in one invocation on 32
cores at a 1-minute load of about 240, and in none of eleven other such
batches at loads from 2 to 263 (480 target-runs in all). The packet relay and the bootstrap suite's closed port were cured
of the same race by a second socket bound to the port with `SO_REUSEPORT` that
never listens. That does not carry over as it is: mosquitto binds without
`SO_REUSEPORT`, so such a socket would refuse the broker as well. The work:
find a way for the harness to keep the port while no broker runs — and so from
the first start, which takes in `ephemeral_port()` — that mosquitto can still
bind beside, and measure it against the kernel and a real mosquitto; or decide
that a restarted broker may come back on another port and change what the
callers and their clients are given. Done = no caller of `restart` can fail
because the port was taken, passing reliably under the full `make check`; a
retry onto the same port is not a fix. Code site
(`TODO(mqtt-broker-harness-restart-loses-port)`): the bind-collision panic in
`BrokerHarness::restart`.

## `mqtt-component-publish-behaviour-cut-unconfirmed`

`brenn:processor/mqtt@0.1.0`'s `mqtt-publish`/`mqtt-publish-expiring` now
commit the publish to the client's egress channel and return, with no new
contract version: a behaviour-only change to a published WIT contract, decided
by a planning agent and not confirmed by the owner. `docs/component-packages.md`
records the cut and the survey of component repositories it rests on. A
second behaviour-only change to the same interface waits on the same answer:
the three `mqtt` functions no longer spend a token of the client's bucket on a
publish the host refuses. The
owner has not said (a) whether the rule that a WIT contract changes only
additively or under a new version covers a change of behaviour with no change
of signature; (b) whether a component repository exists that the survey could
not reach — one that `docs/component-packages.md` does not name and that is
not on the maintainer's machine; (c) whether `brenn-component-demo` is the
repository the project's planning calls `brenn-demo-components`. Options: A keep the switch (old artifacts lose
the inline broker outcome; a hidden component relying on it breaks
silently); B restore the synchronous functions and offer async only in a
new contract version (keeps `PUBLISH_WAIT` and the wait budget until the
old contract retires). Free to reverse only until the stack is released;
the `CHANGELOG.md` **BREAKING for component authors** entry records the
limit. Done = the user has answered before release. The comment sits above
`mqtt-publish` in `brenn-wasm/wit/processor.wit`.

## `mqtt-connection-state-ops-config`

Each MQTT client has a host-written connection-state channel that says
whether the client's previous session ended uncleanly. It is the fallback
for a sender whose `status_to` could not be told of an unclean restart
because its message had left the egress window. Nothing may read the
channel until the operator grants it, and the production configuration
grants it to no one, so in production that fallback reaches no sender. The
production configuration is in the private ops annex, which the
make-mqtt-great-again workflow may not change. The work: for each
production app or component that publishes to MQTT with a `status_to`,
grant it read on the state channel of the client it publishes through and
give it a subscription, or decide it does not need one. Done = every
production sender that sets `status_to` reads its client's state channel
or is recorded as not needing to, or this is closed as not wanted. The
comment sits on `mqtt_connection_spec` in
`brenn-messaging/src/mqtt_connection.rs`.

## `mqtt-correlation-data-and-inbound-response-topic`

An MQTT publish with a `reply_to` is sent with the MQTT 5 Response
Topic and no Correlation Data, so a peer that answers on that topic
gives the sender nothing to match the response to its request by but
the response's payload. An inbound PUBLISH's Response Topic and
Correlation Data already reach the subscriber on the `mqtt` transport
metadata. Done when outbound publishes carry Correlation Data a sender
can match on (the bus message id is the candidate), with a test of a
round trip through a broker; or this is closed as not wanted, on the
ground that payload-level correlation is what the brokers' peers in use
do.

## `mqtt-egress-operator-text-unsent-of-possibly-sent`

The MQTT egress hub (`brenn-server/src/mqtt_egress.rs`) tells the
operator that a message's "lifetime passed before it could be handed to
the broker" (the expired log line and alert) and that messages were
"dropped unsent" (the dropped log line and alert). Both are also said of
a QoS 1 message the client library had accepted, whose connection ended
before the broker answered, and which was held to be sent again when its
lifetime ended or its session stopped: the broker may have received and
forwarded it. The reader's report says which (`Sent::Possibly` on
`Expired` and `DroppedMessage`), and the sender's `status_to` is told
`unknown` for it; the operator's text is not. The cycle that added
`status_to` changed what the sender is told and left operator output as
it was. The work: the expired log line and alert, and the dropped log
line and alert, say what is true of a message the library had accepted.
A `Dropped { count }` report cannot say how many of its messages may
have been sent, and that is part of the same work; whether it is split
by `Sent` or the text is reworded so it claims nothing about sending is
a choice for whoever does the work. The rejected log line and alert are
part of the same work: "the broker rejected it" is also said, under "was
not delivered", of a QoS 1 message refused when it was sent again after a
lost connection (`EgressReport::Rejected` with `earlier: Possibly`), whose
first copy the broker may have received and forwarded. Done = no operator
log line or alert says "unsent" or "before it could be handed to the
broker" of a message the library had accepted, and none says 'was not
delivered' of one without saying an earlier copy may have arrived.

## `mqtt-egress-removed-client-rows`

A removed MQTT client's egress channel row and retained messages stay in the
database with nothing to reap them, as for every durable channel that leaves
the directory (`tool-registry-unregistered-tool-sweep` is the general case). A
client added again under the same slug gets the same channel; its reader's new
position skips whatever the channel still retains and logs the count. Done =
removed channels are reaped under the general policy, or this channel family
is reaped at removal. A removed client's connection-state channel
(`brenn:mqtt-connection.<client>`) leaves its row and messages, the last of
them `stopped`, in the database the same way; a client added again under the
slug reads none of them as its record.

A client deleted from the configuration while the server is down is never
reported. Its channel is not in the directory at boot, no reader is started
for it (`start_mqtt_egress`, `brenn-bootstrap/src/mqtt.rs`), and the boot
cursor reconcile (`brenn-messaging/src/reconcile.rs`) deletes the position,
the only record of which retained messages were unread. Those messages are
never counted for the operator, and a sender that named a `status_to` is told
nothing: it sees no `handed` and its lifetime pass, and nothing at all under
`lifetime_s` `"forever"`. A report needs a way to read a channel the directory
does not hold before the reconcile deletes the position, which is
MQTT-specific code in the generic messaging boot; that is the cost to weigh
before building it. A client removed by a reload is reported by
`MqttEgressHub::close` (`brenn-server/src/mqtt_egress.rs`), which is where the
same report would be made. Done = such messages are reported `dropped`,
`removed` before the position goes, with a test, or this half is closed as not
worth that code. Reaping without that report or that decision does not close
this entry.

The same holds for a deferred publish parked on that channel: its row
has no retention position and the channel is not in the directory, so no
release pass visits it and it is never sent and never reported. If a
client is later added under the same slug, the fresh position deletes
whatever is still parked and logs the count beside the retained messages
it skips; those are not reported either. Done for this half includes the
parked rows.

A port channel (`brenn:egress/mqtt/<client>/port/<consumer>/<port>`, the
channel of a component `out` port bound to an MQTT topic) is left the same
way when its binding is removed, or moved to another client, while the server
is down: its row and its unread and parked messages stay, nothing reports or
reaps them, and a binding that later returns gets a fresh position that
discards what the channel held. Done for this entry covers port channels too.

## `mqtt-expired-replay-not-stopped`

A publish in flight when the connection is lost is replayed by the client
library (`rumqttc-v5-next` 0.33.2) when the session resumes, however late,
with the Message Expiry Interval it was first sent with; Brenn's lifetime
check runs only at hand-off. The library offers no public way to stop one
publish's replay: its pending queue is private and every public operation
fails all of it. The work: a selective removal in the library (fail chosen
pending publishes and drop their outgoing tracking) and a reader that uses
it for a message whose lifetime passed while disconnected, reporting it as
it reports an expired message that was possibly sent. A QoS 2 publish
stopped after its PUBREC leaves an unfinished exchange at the broker that
counts against its receive maximum; the work includes saying what becomes
of it. Done = an in-flight message whose lifetime passed during an outage
is not sent after the reconnect, with the session and the other in-flight
publishes kept; or this is closed as not wanted. Code site
(`TODO(mqtt-expired-replay-not-stopped)`): the egress reader's `InFlight`
in `brenn-mqtt/src/reader/mod.rs`.

## `mqtt-inbound-acked-before-routed`

An inbound QoS 1 message is acknowledged to the broker by the client library
(`rumqttc-v5-next` 0.33.2) when the library receives it, before Brenn has
committed it to its channel. If the client ends between the two — a stop or
reload, a client that fails for good, a crash — the broker believes the
message delivered and Brenn has dropped it, so receiving is not
at-least-once. A stop logs how many received messages went with the client;
nothing recovers them. The work: acknowledge an inbound QoS 1 message only
after it is committed to its channel — the library's manual acknowledgement
mode (`MqttOptions::set_manual_acks`, `AsyncClient::try_ack`), or whatever
that design finds right — so that a message the client drops is one the
broker still owes. The work includes saying what becomes of an
acknowledgement queued and not yet written when the connection is lost: the
supervisor's sweep at a loss discards queued acknowledgement requests. What
stays lost regardless: a QoS 0 message, and any message when the broker keeps
no session (a session expiry of 0, an expired session, a broker restarted
without persistence). Done = a stop or crash staged between receipt and
routing leaves the message sent again by the broker on a kept session, pinned
by a test against the real broker. With acknowledgement after routing, a
Receive Maximum on CONNECT becomes the bound on what the broker has
outstanding to Brenn's serial inbound path, and that work chooses it. Code
site (`TODO(mqtt-inbound-acked-before-routed)`): the drop-time log in
`drop_event_loop`, `brenn-mqtt/src/connection.rs`.

## `mqtt-legacy-publish-functions-retire`

`brenn:processor/mqtt@0.1.0` keeps `mqtt-publish`,
`mqtt-publish-expiring` and `mqtt-publish-tracked`, which name a client
and a topic themselves and go round the port binding. A port a class
declares `on mqtt`, published on through
`brenn:processor/mqtt-port@0.4.0`, states what they state: QoS, retain
and lifetime per publish, a topic computed per message through the port's
parameters, and the binding's `reply_topic` and `outcomes`; it can also
defer a message and send an attachment, which they cannot. It does not
express a topic whose number of levels varies per message. The three
functions are ready to remove once the components that call them have
moved to ports; the one known caller is `usage-proxy` in the owner's
private components repository. Removing them is a breaking change to a
published interface: `mqtt@0.1.0` stops being served after an announced
removal period, begun only after the owner has decided the out-of-tree
components have moved. Done when the interface is removed under such a
period, with the `mqtt` grant word and what only it uses, or this is
closed as not wanted. Code site
(`TODO(mqtt-legacy-publish-functions-retire)`): above `mqtt-publish` in
`brenn-wasm/wit/processor.wit`.

## `mqtt-lost-events-incoming-test-flaky`

`an_incoming_qos0_among_the_lost_events_arrives_once` and
`an_incoming_qos1_among_the_lost_events_arrives` in
`brenn-mqtt/tests/session_resume.rs` fail now and then (rates below) at the
assertion that the message
was delivered after the reconnect's CONNACK: the router received it from the
live connection, before the loss, so the row did not exercise the lost
connection's events at all. The row relies on the client library
(`rumqttc-v5-next` 0.33.2) reading the PUBLISH and the end of the connection
in one batch, and its `Network::readb` takes a packet after the first only if
it is already readable (`framed.rs`, `now_or_never`). The packet relay logs a
cut before it writes the packet and closes the sockets
(`tests/common/packet_relay.rs`, `forward`), so the test can release the
supervisor before the end of the connection has left the relay. Waiting for a
relay record logged after both sockets are closed was tried and still failed
5 of 40 runs, so that ordering is not the whole cause. Waiting for the
reconnect's CONNACK before the assertion is not a fix: the assertion exists to
tell a delivery from the lost events apart from one before the loss.
`a_stop_while_the_lost_events_are_passed_on_disconnects` stands on the same
mechanism.

Rates measured: an earlier measurement, at one commit and under conditions
not recorded, saw 8 of 40 runs of the binary fail. A later one ran the binary 20 times per batch, with the bootstrap broker
suite's 20 runs in the same `bazel test` invocation, on 32 cores, at 1-minute
load averages from 2 to 263; six batches on the tree before the packet relay
held its port across a refusal and six after it, alternating. Runs in which
one of the three lost-events tests failed, per batch: before, 0, 3, 1, 0, 3
and 0 of 20; after, 2, 2, 1, 0, 2 and 3 of 20. Every one of those failures was
`an_incoming_qos1_among_the_lost_events_arrives`. One earlier batch after the
change, in the same two-target invocation, failed 12 of 20; an immediate rerun
of the binary alone passed 20 of 20, and that batch's load was not recorded.
The rate moves between 0 and 3 of 20 from batch to batch at one tree, and
further in that 12 of 20, so no single batch measures it. Six batches against
six detected no increase with the relay holding its port; that is not a
finding that there is none.

`make check` is the pre-commit gate, and a test that fails there at
random teaches retry-until-green. Done = the cause is found and the rows hold
the message among the lost connection's events deterministically, passing
reliably under the full `make check`; a retry is not a fix. Code site
(`TODO(mqtt-lost-events-incoming-test-flaky)`): the reconnect assertion in
`incoming_among_the_lost_events_row`.

## `mqtt-outcome-lost-across-consumer-restart`

A configuration reload that restarts a component loses delivery statuses
about that component's MQTT messages. A status is published on its message's
sender's authority at report time; for a component that is its live
subscriber registration (`publish_core`'s delivery-status arm,
`brenn-messaging/src/publish/mod.rs`). The reload commit
(`brenn-bootstrap/src/reload/commit.rs`) retires the registration of every
changed and removed component in `retire_consumers`, among its first steps,
and registers a changed component's successor in `start_consumers`, among its
last. Between the two it waits for the other departing components to stop,
for surfaces to close and for changed and removed MQTT clients' sessions to
stop, and the MQTT readers run throughout. Every status reported in that
interval about one of the component's messages is refused `SenderGone` and
is not retried. What is lost:

- the `handed` and the outcome of a message the reader reaches in the
  interval, on the client's egress channel (a publish through the `mqtt`
  functions that names a status port) or on a port channel whose binding
  stays and names `outcomes`;
- the outcome of a message already handed whose broker answer, expiry or
  rejection is reported in the interval;
- what a session stopped by the same reload reports about the component's
  messages: `unknown`, `stopped` for those in flight on a changed or
  removed client, and `dropped`, `removed` for the rows a removed client's
  egress channel still held.

The publisher sees no status for that id, or a `handed` and never an
outcome, and nothing tells it so: the client's connection-state channel does
not change for a client the reload leaves alone, and `found_at_ms` is not
moved by a reload, so the rule that settles a `handed` with no outcome
(`docs/message-bus.md`, *What a sender may infer*) reads such a message as
still in flight for ever. The operator sees one "status not published" alert
per episode, the rest counted, and a failure whose status was refused is
alerted as though the message named no status channel. A component removed
outright is refused the same way from its retirement on, which is the
documented rule ("a retired component's statuses are refused"). An app's
statuses are not affected: the app table is swapped in one step.

The work: decide how a status is authorised while its sender is between two
registrations, and build it. The order inside `retire_consumers` (binding
and registration become tombstones together, after the stop) is load-bearing
for wakes in flight, and a status must not be published on an authority the
candidate document took away, so this needs a design. Done = a reload that
changes a component loses no delivery status about its messages, with a
test over a real reload for each of the three cases above, for a publish
through the `mqtt` functions and for a bound port; and the sentences in
`docs/message-bus.md`, `docs/config-dsl.md`, `docs/component-packages.md`,
`docs/security-posture.md`, the `publish-parameterized` comment in
`brenn-wasm/wit/processor-0.3.wit` and the `outcome-port` comment in
`brenn-wasm/wit/processor-0.4.wit` that name this entry are removed. For a
component the reload removes outright, Done = the statuses reported during
that reload's commit are published under the authority it held, or that
half is closed as not wanted and the documents keep saying so. Code site
(`TODO(mqtt-outcome-lost-across-consumer-restart)`): the `MissingSender`
return of the delivery-status arm in `publish_core`.

## `mqtt-port-declare-stable`

`brenn:processor/mqtt-port@0.4.0` is served but not declared stable: its
header in `brenn-wasm/wit/processor-0.4.wit` says its shapes may change,
with a change announced in `CHANGELOG.md`. An out-of-tree component
cannot build on an interface whose shapes may change indefinitely, so
the interface is to be declared stable. It was left undeclared because
no deployed component had published through it when it was added; it is
ready to declare once one does (the first expected is `usage-proxy` in
the owner's private components repository, moving off the `mqtt@0.1.0`
functions), with whatever that first use showed wrong in the shapes
changed first. Declaring it: the header's not-yet-stable statement is
replaced by the STABLE paragraph of `blobs@0.3.0`'s header in
`brenn-wasm/wit/processor-0.3.wit`, in those words with the interface's
name; the paragraph of `docs/component-packages.md` that says the
interface is not yet declared stable says it is; and `CHANGELOG.md`
announces it. Done when the header carries that promise, no document
says the interface is not stable, and the release notes say so. Code
site (`TODO(mqtt-port-declare-stable)`): the header of the `mqtt-port`
interface in `brenn-wasm/wit/processor-0.4.wit`.

## `mqtt-publish-acl-ops-config`

Per-topic MQTT publish ACLs exist (`acl publish [topic_filter …]`), but
the production deployment configuration in the private ops annex still
grants publish per client: the prod site configuration carries a comment
saying that publish ACLs are per client and not per topic, and the prod
switcher configuration uses the client-only form, which deployment text
now refuses. The wishlist in this project's brief asks for the owner's
personal-assistant app to be scoped to three topic filters: the
home-automation command topic and the Zigbee bridge's per-device set and
get topics. The ops annex is outside what the make-mqtt-great-again
workflow may change. The owner decides: bring the ops annex into the
workflow's scope, or make the config change by hand at the deploy that
carries the ACLs. Until one happens, every PA can publish
to every topic on its broker. Done = the production config grants each MQTT
publisher only the topic filters it needs.

A publisher that names a `reply_to` on an MQTT publish needs its
publish ACL to cover the reply topic as well; the personal-assistant
app's command-result topic is outside the three filters the wishlist
names, so the config change decides whether to grant it.

## `mqtt-qos2-completion-refusal-told-rejected`

`notice_outcome` (`brenn-mqtt/src/state.rs`) maps a QoS 2 publish whose
PUBCOMP carries a reason other than Success to `NoticeOutcome::Rejected`,
the same outcome as a PUBREC refusal. The two are different events. A
refused PUBREC means the broker did not take the message. A PUBCOMP is
sent only after the broker answered PUBREC with success, so the broker
had taken the message; its one failure code, Packet Identifier not found,
says the broker no longer knows the exchange, which MQTT 5 calls normal
during recovery after the message was released. The operator is told
"the broker rejected it" and alerted as for an ACL mismatch, and a sender
naming a `status_to` is told `rejected`, for a message that has probably
been delivered. The work: decide what a completion refusal is — which
reader report, which status kind and cause, and whether it alerts — and
build it; whether the client library ever surfaces this outside a session
mismatch is part of the finding out. Done = a QoS 2 message whose PUBREC
succeeded is never reported to the operator or to a `status_to` as
rejected.

## `mqtt-quota-exceeded-told-rejected`

A broker that answers a publish with reason 0x97 (Quota exceeded) has not
taken the message and is saying "not now"; `notice_outcome`
(`brenn-mqtt/src/state.rs`) maps it to `Rejected`, so the sender's
`status_to` reads `rejected` and the operator is alerted as for an ACL
mismatch. It is reachable after an unclean end: QoS 2 exchanges a dead
client left half-finished at the broker count against the broker's receive
maximum until their packet identifiers are reused, and a new client that
fills its own in-flight limit then overruns it (seen in the session spike:
one publish in 24). The work: treat a quota refusal as not sent — hold the
message and hand it again under its lifetime check — or say why not, and
give it its own operator text. Done = a publish refused with 0x97 is
delivered once the quota frees, pinned by a test, or this is closed as not
wanted. Code site (`TODO(mqtt-quota-exceeded-told-rejected)`): the PUBREC
refusal arm of `notice_outcome`.

## `mqtt-replay-over-smaller-receive-maximum-unverified`

On a resumed session the client library (`rumqttc-v5-next` 0.33.2) replays
in-flight publishes under their original packet ids. What it does when the
new CONNACK states a Receive Maximum smaller than the number or the ids of
those publishes has not been observed; mosquitto's value is constant. The
work: stage it (a relay rewriting the CONNACK property, or a broker whose
value changes) and fix or document what is seen. Done = the behaviour is
pinned by a test, or this is closed as not reachable. Code site
(`TODO(mqtt-replay-over-smaller-receive-maximum-unverified)`): the egress
reader's `limit` in `brenn-mqtt/src/reader/mod.rs`.

## `mqtt-replayed-subscribe-unverified`

On a resumed session the MQTT supervisor keeps its queue of filters
awaiting a SUBSCRIBE packet identifier (`pending_subscribes`), expecting the
client library (`rumqttc-v5-next` 0.33.2) to re-send each SUBSCRIBE it held
unsent at the connection loss, under a new packet identifier and ahead of
anything new, and to discard them when the CONNACK reports no session, at
which the supervisor clears the queue. This is known from reading the
library only. The session-resume broker suite could not leave a SUBSCRIBE
unsent at the loss: the library wrote every queued SUBSCRIBE to the dying
connection before it read the error. The unit test of the bookkeeping feeds
the supervisor events the test builds and does not run the library. If the
library behaves otherwise, grants and refusals are recorded against the
wrong filters for that connection, silently. The work: stage a SUBSCRIBE
left unsent in the library at a loss, through the real library — a
real-broker row if the staging can be made deterministic, otherwise the real
event loop against a scripted MQTT peer, which the test support does not
have — with and without a kept session, and fix or pin what is seen. Done =
both cases are pinned by a test that runs the library, or this is closed as
not reachable. The UNSUBSCRIBE FIFO (`pending_unsubscribes`) rests on the
same reading, and a misbound UNSUBACK would take the wrong filter out of the
asserted set, so a filter the broker still holds would not be withdrawn
again. Code site (`TODO(mqtt-replayed-subscribe-unverified)`):
`subscribe_bookkeeping_at_connack` in `brenn-mqtt/src/connection.rs`.

## `mqtt-retained-replay-shortfall-cause-unconfirmed`

A personal-assistant app reported that a new subscription to a wildcard filter
under a wider one it already held showed about 28 retained light states where
many more exist, while exact-topic subscriptions returned each value at once.
Brenn's inbound path was read end to end and has no queue, cap, rate limit or
dedupe that drops a message, and a test delivers a retained burst of 150
messages — larger than a channel window — whole, to a narrower subscription
added under a wider one, each exactly once, with none of the narrow
subscription's copies reaching the wider channel. Which of three things
produced the report is not confirmed, because the evidence is outside this
repository. (1) A read made while the replay was still arriving:
`MessageSubscribe` answers `"subscribed"` without waiting for SUBACK or for
any delivery, the replay then arrives one message at a time, and a read in
that time returns the part that has arrived; in the test against a local
broker, 0 of 150 rows were present when the subscribe returned and the last
arrived about 105–130 ms later. This fits the report, exact-topic values
arriving "at once" included, and needs no fault anywhere; until the routing
change that added the test, the tool's own description told an app to read
straight after subscribing, and it now says the replay arrives afterwards.
(2) The app's read being bounded by the channel's retain depth (100 by
default) and the `limit` it passed. (3) The production broker: mosquitto drops
outgoing messages for a client over `max_queued_messages` beyond
`max_inflight_messages`, logging "Outgoing messages are being dropped for
client" once and telling the client nothing. Done when the report has been
repeated with the time of the read and the depths recorded, reading again
after the replay has had time to arrive: if the later read is whole, the
report is closed as (1) or (2), and nothing on the broker host needs checking;
only if it is still short are the broker's log and configuration checked and
the cause fixed where it lives.

Code site (`TODO(mqtt-retained-replay-shortfall-cause-unconfirmed)`):
`brenn-bootstrap/src/reload/mqtt_broker_tests.rs`, at
`a_new_narrow_subscription_receives_every_retained_message_once`.

## `mqtt-session-expiry-ops-config`

Brenn keeps its MQTT client state across reconnects and meets a kept broker
session correctly, but both production clients are declared with no
`session_expiry_secs`, so every reconnect in production still starts a new
session: a QoS 1 publish in flight at a loss is sent again as a new publish,
a QoS 2 one is reported unknown, and messages published while Brenn restarts
are missed. The production configuration is in the private ops annex, which
the make-mqtt-great-again workflow may not change. The work: choose an
expiry per client for the outage it should survive (a deploy's restart at
the least), set it, and on the deploy that carries it check the broker's
persistence settings and its per-client queue limit, which bound what a kept
session can hold. Done = each production MQTT client states a session
expiry above 0, or this is closed as not wanted. Code site
(`TODO(mqtt-session-expiry-ops-config)`): `session_expiry_secs` in
`brenn-lib/src/mqtt/config.rs`.

## `mqtt-silent-broker-unsignalled`

A broker that stays connected and answers pings but never acknowledges a
publish holds every QoS 1 and QoS 2 message in flight for as long as the
connection lasts. Once the in-flight limit is reached the client's egress
reader hands nothing more, the egress channel fills, and its window drops the
oldest. Keep-alive does not end the connection, the client's connection state
reads connected, and the only signal is the window-overflow alert, which comes
after messages are lost and does not name the cause. Removing the per-message
timeout made this the accepted cost; whether the operator should be told
earlier is undecided. The work: decide what Brenn does about a client whose
oldest in-flight message has waited longer than some bound. The responses to
weigh: report it, in the client's connection state, by an alert, or both; end
the connection and re-establish it, so that a kept session replays what was in
flight; or nothing. Whatever is chosen, the bound has a stated reason and is
configurable, and it is not a wait after which Brenn hands the next message
having done nothing else. Done = a client in this condition is reported or
recovered before its window overflows, or this is closed as not wanted. Code
site (`TODO(mqtt-silent-broker-unsignalled)`): where the egress reader stops
handing at the in-flight limit, `brenn-mqtt/src/reader/mod.rs`.

## `mqtt-stack-history-rewrite-before-push`

Before any branch of the make-mqtt-great-again stack is pushed, the
owner rewrites the stack's history so that the earlier wording of the
`mqtt-publish-acl-ops-config` entry in this file is in none of its
commits. Commit `0f9cca14` introduced that wording, and the commits
above it carry it up to the one that reworded the entry. Either reword
the entry in `0f9cca14` to its present text and rebase everything above
it, every local branch of the stack included, or squash the whole stack
into one commit. This is done by hand, by the owner, at publication; no
cycle of the workflow does it. This entry and its code comment are
deleted in that same rewrite, so neither is ever published. Done = the
stack has been pushed with the earlier wording in none of its commits.
The comment sits beside `TODO(mqtt-publish-acl-ops-config)` in
`family_admits` in `brenn-dsl/src/derive.rs`.

## `mqtt-subscribe-qos2-not-offered`

A client's `qos` is refused above 1, so Brenn never receives at QoS 2. The
cause is the client library (`rumqttc-v5-next` 0.33.2): it clears its record
of received QoS 2 packet ids on every connection loss, so on a resumed
session a re-sent PUBREL is an `Unsolicited` error that ends the connection
on every reconnect, and a re-sent QoS 2 PUBLISH is yielded a second time.
The work: a library that keeps that record while the session may resume and
clears it when the CONNACK reports no session, does not yield a QoS 2
PUBLISH whose packet id it already holds, and answers an unknown PUBREL
with PUBCOMP (Packet Identifier not found) — upstream, or a newer version
that does it — then widen the `qos` range and run the incoming QoS 2 rows
(PUBREL lost, client's PUBREC lost) against the real broker. Done = a client
with `qos = 2` loads, and both rows yield the message once with the session
kept; or this is closed as not wanted because a channel's window does not
carry exactly-once to its readers. Code site
(`TODO(mqtt-subscribe-qos2-not-offered)`): the `qos` assertion in
`resolve_client_identities`, `brenn-lib/src/mqtt/config.rs`.

## `obs-log-capture-test-flaky`

The log-capture test `signal_sanitizes_address_in_log_and_alert_body`
(`brenn-obs/src/security.rs`, `#[traced_test]`) failed once under the full
parallel `make check`: it did not find the log line it captures. In the same
run of the same test binary, the six `panic_hook::tests` that serialise on
one test lock (`brenn-obs/src/panic_hook.rs`) also failed, and the lock was
reported poisoned. The log-capture test does not take that lock. Which
`panic_hook` test panicked while holding it, why, and whether that is
connected to the log-capture failure were not recorded. The target passed
when run alone and on the next full run. The cause is not established.
`boot-log-capture-tests-flaky` records the same symptom in
`brenn-messaging-boot`; the two may or may not share a cause. `make check` is
the pre-commit gate, and a test that fails there at random teaches
retry-until-green. Done = the cause is found, the `panic_hook` failures of
that run are accounted for, and the tests pass reliably under the full
parallel `make check`; or a failure is shown to have had a real reason and
that is fixed. A retry is not a fix. Code site
(`TODO(obs-log-capture-test-flaky)`): the log-capture test.

## `provider-result-activation-trap-strands-request`

A provider activation that traps while answering a nested call's result
fails no request: the dispatcher fails only the requests new in the trapped
activation, the provider kit's store writes are rolled back, and the result,
no longer new, is never read again. The request it belonged to is answered
only when the host's ceiling for it runs out. A provider that reads an answer
inside the guest (`GmailAttachment`, `GmailBody`) reaches this when the
answer and the activation's input windows together outgrow the guest's
memory. Decide whether the dispatcher fails the requests whose results were
new in a trapped activation, or the kit reads a result again on the next
one. Done = a real-host test in which an activation traps on a result and
its caller is answered an error without waiting for the ceiling. The comment
sits at `fail_delivered_requests` in `brenn-wasm-dispatch/src/lib.rs`.

## `reload-keeps-background-work`

A reload condemns every live session of an agent when any of the agent's
per-process fields moves (the class-B `spawn_changed` list in `compare_app`,
`brenn-bootstrap/src/reload/compare.rs`, which sets `AgentChange.respawn`),
and reload retirement does not wait for background work: the condemned
process dies, with any `run_in_background` task or background subagent it
holds, at the next moment no turn runs. Fourteen of those fields carry no
authority the process acts with: `singleton`, `persistent`,
`idle_timeout_secs`, `idle_hook_secs`, the nine compaction thresholds
(`compact_*_pct`, `compact_*_tokens`, `compact_idle_secs`) and
`frontmatter`. So an edit that changes only an agent's idle timeout or a
compaction threshold kills the background work of every session of that
agent that has some. The work: a reload that changes only fields carrying no
authority no longer kills a session's background work, while a reload that
moves an authority-bearing per-process field (`working_dir`, `model`,
`disabled_tools`, `mcp_servers`, `container_working_dir`, `cc_extra_args`,
`env`, `approval_rules`, `extra_mounts`), restages the agent's virtual
tools, or denies the session's owner still does, as now. Whether the
harmless fields are applied to a live session without condemning it, or
condemned sessions keep the hold when only harmless fields moved, is that
change's own design. A per-process field added later must not land on the
harmless side without someone deciding that it does: a wrong harmless
verdict ships a process acting on authority the operator removed. A
mechanical check has to enforce that, for example a test that fails on an
unclassified field; `compare_app` already destructures `AppConfigRaw` with
no `..`, so a new field fails compilation until it is placed in a class, and
the harmless/authority split needs the same hold. Done = a reload that moves
only harmless fields leaves a session's background work running, an
authority-bearing one still retires the session at its next moment no turn
runs, tests show both, and the mechanical check is in place. Code site
(`TODO(reload-keeps-background-work)`): the class-B `spawn_changed` list in
`compare_app`, `brenn-bootstrap/src/reload/compare.rs`.

## `shutdown-does-not-quiesce-reload`

Server shutdown does not stop the reload driver before it drains the MQTT
registries. A reload that is mid-write when shutdown finishes can be cut
off by process exit. For the MQTT connection-state channel the cost is
concrete: a client whose `stopped` message did not commit is read as
`unclean` at the next boot, which raises the "restarted uncleanly" alert
and publishes a `restarted` status to its senders after a stop that was
clean. The MQTT session registry covers its own side (a session a reload
registers during shutdown is born stopped); what is exposed is every bus
write a reload's commit makes for a client — a removed client's reports
among them — and any later per-client host writer (the filter record of
`mqtt-deferred-unsubscribe-not-withdrawn` would sit beside this one). The
work: make shutdown stop the reload driver, and wait for a reload in
progress to finish or be refused, before `join_mqtt` runs. Done = a reload
overlapping shutdown either completes before the registries are drained or
is refused, and a test shows a clean stop overlapping a reload is read as
`clean` at the next boot; or this is closed as not wanted. Code site
(`TODO(shutdown-does-not-quiesce-reload)`): the `join_mqtt` call in
`serve_until_shutdown`, `brenn-bootstrap/src/shutdown.rs`.

## `subagent-display`

Subagent output is hidden in the browser UI. `isSubagentOutput` (`frontend/src`) drops every
`AssistantMessage`, `ToolUseSummary` and history item that carries a `subagent` label — live,
in the batched replay and in `HistoryPage` — so nothing a subagent writes or runs appears in the
chat. Its approval dialogs and tool-card requests already render. Show the output instead,
attributed to its subagent through the `SubagentRef` label the backend already sends:
`parent_tool_use_id` joins it to the parent's Agent tool card, and `agent_id`, `subagent_type`
and `description` name the subagent. Where and how it is laid out is that change's own design.
Done when labelled output renders, attributed to its subagent, and `isSubagentOutput` no
longer hides it.

## `tool-provide-attachment-count`

A tool declaring `accepts_attachments` is sent up to
`MAX_ATTACHMENTS_PER_MESSAGE` (32) attachments on a request, whatever number
it takes, and the host publishes a provided tool's request into the provider's
durable request inbox before the provider can refuse a count it does not take.
The refused request's blobs stay charged to the blob pool until the bus GC
pass that follows its row leaving that inbox's window, so a provider cannot
state a blob-pool term tighter than 32 × `max_blob_bytes` for every request
its inbox holds between two passes (the interval term is
`blob-budget-rule-sized-by-window`'s). Build: a per-provide attachment count (for
example `max_attachments` beside `accepts_attachments`), enforced by the host
before the request is published. It is a new key of the `provide` vocabulary
and a new refusal, not a change to the 32. Done = a request carrying more than
a provide's count is refused with nothing published to the provider's request
inbox, with a test on each path that reaches a provided tool; or
`docs/component-packages.md` records 32 a request as what a provider's
blob-pool term is sized for, and why.

## `tool-request-body-not-held-to-max-body-bytes`

A component's asynchronous tool call is published to `brenn:tools/<tool>`
with no body-size check: the guest import bounds the arguments at 64 KiB and
`publish_from_wasm` checks nothing, its comment saying the size was enforced
at the import. So where a deployment sets `[messaging] max_body_bytes` below
64 KiB plus the request's envelope, a tool request on the bus exceeds the
limit the deployment set for every bus message; and at the default a
component's call to a component-provided tool with arguments near the cap
passes the import and is refused later, as an `invalid_args` result, when the
request to the provider is over the bus limit. Decide whether the import
sizes the request against `max_body_bytes` as well, so the refusal is
synchronous and the limit holds for every message, or the documents say tool
requests are bounded by the arguments cap alone. Done = the check with a
test, or the sentence in `docs/message-bus.md` and a corrected comment at
`publish_from_wasm`. The comment sits at `publish_from_wasm` in
`brenn-messaging/src/publish/mod.rs`.

## `vault-account-file-name-too-long`

The credential vault stores each connected account as one file,
`<vault_dir>/<provider>/<username>/<account>.json`, the account
percent-encoded, and writes it through a temporary beside it whose name is 21
bytes longer (`.tmp-` and 16 hex digits). On a file system that holds a file
name to 255 bytes, an account whose encoded form is over 229 bytes cannot be
stored: creating the temporary fails with "File name too long" and the vault
panics, as it does on any I/O failure. Over 250 bytes the file's own name
does not fit either, and reading it finds no credential. Every byte outside
ASCII letters, digits and `@ . - _` encodes to three, so an account can meet
this well short of 229 characters. The Google tools admit an `account`
argument of up to 320 characters, so they accept accounts the vault can never
hold. Met while measuring `GmailDraft`, whose widest-arguments measurement
therefore names a short account: about 300 bytes under widest arguments of
about 120 KB. Done when an account of any length a tool admits can be stored,
or connecting an account the vault cannot store is refused with a message
that names the bound. The comment sits at `credential_path` in
`brenn-oauth/src/vault.rs`.

## `attach-blocking-second-loop-and-dial`

`brenn-attach-blocking` holds two things every native embedder of
`brenn-attach-client` needs, where no other embedder can reach them. Its
supervisor is the loop over the client: start the driver, run its connects,
resubscribe on attach, fail publishes on detach, end on a run of unanswered
attachments; an embedder that does not want the blocking face writes that
loop again. Its `BlockingConnector` is a second dial beside the client
crate's `NativeConnector`: the stock dial takes TLS from a
`tokio-tungstenite` feature, which in this workspace would change every
member's build, and reports every failure as text, so a rejected credential
cannot be told from a network fault. A fix to one loop or one dial does not
reach the other. Done when one crate in this repository owns the supervised
attachment, the blocking crate is a face over it, and one dial path serves
every embedder, TLS and the typed dial failure included.

## `errhandling-blocked-write-stalls-supervisor-and-close`

The attach client's `NativeConnection` has no write deadline. Its `send`
feeds and flushes the websocket and waits until the kernel takes the bytes;
its `close` flushes a close frame over the same socket. When the peer stops
reading, or its host leaves the network without a reset, and the client has
enough unflushed bytes that a write blocks (one large publish, a run of
publishes, or an upload's chunks), both wait until TCP gives up, about
fifteen minutes with the kernel's default retries. An embedder's loop awaits
them inline, so for that whole time it runs no liveness check, reports no
detach and serves no command. In `brenn-attach-blocking` `publish`,
`subscribe` and every blob call but `close_blob` end in `Timeout` while
`status()` says `Attached`, `unsubscribe` and `close_blob` do not return,
and `BlockingClient::close`, which joins the supervisor thread, does not
return; in the Python binding `close()` and a
`with` block's exit hang and Ctrl-C cannot interrupt them. Any other embedder
that awaits `send` inline stalls the same way. The fix bounds every write and the close
flush by a deadline (the liveness window is the natural one), failing the
write as a transport failure so the driver detaches and the embedder's
close completes. It changes the client crate's behaviour, so it is
announced to binders in the changelog. Done when a scripted test of a
`NativeConnection` whose peer stops reading sees `send` and `close` return
within the deadline, and a blocking client in that state detaches and
closes within it.

## `python-binding-bazel-only-install`

The Python binding for the attach client is built by Bazel only: by this
repository's gate, and by another Bazel workspace that pins this repository
by commit. There is no wheel, no source distribution and no documented way
to install it into an ordinary Python environment, and Cargo builds are
unsupported here, so a Python author without a Bazel build cannot use it.
Done when the binding's documentation page gives a supported way to install
it into a plain Python environment on linux x86_64, and the gate installs it
that way and attaches with the result.

## `quality-cleartext-guard-ipv6-bug-documented-not-fixed`

The attach client's cleartext guard, `reject_cleartext_to_remote` in
`attach/client/src/transport/native.rs`, refuses IPv6 loopback. It parses
`uri.host()` as an `IpAddr`, and `http::Uri::host()` keeps an IPv6
literal's brackets, so `"[::1]"` parses as no address and `ws://[::1]` is
refused with "refusing to send the bearer token over cleartext ws:// to
non-loopback host". The guard fails closed, so nothing leaks; but every
embedder, the stock `NativeConnector`, `refuse_cleartext_bearer` and so
`brenn-attach-blocking` and the Python binding, refuses IPv6 loopback over
`ws://`. The fix strips the brackets before the parse, as
`brenn-attach-blocking`'s connector already does for the TCP connect, and
adds `ws://[::1]` to the loopback cases of the guard's test. It changes
what the client crate accepts, so it is announced to binders in the
changelog. Done when `ws://[::1]` passes the guard and the binding's
documentation no longer says IPv6 loopback is refused.

## `agent-status-self-wake`

A conversation that subscribes with a `push_depth` above zero to
`ephemeral:agent.sessions`, or to `brenn:agent.accounts` while it runs
under an API-key profile, is woken by its own turns. Each turn changes the
snapshot (the session's state and cost, the key's spend), the changed
snapshot is a new message, and the new message activates the subscriber,
whose turn changes the snapshot again. Nothing bounds the loop: each turn
the subscriber runs causes its next, as fast as turns complete, and under
a key every lap is billed. The channels' send rate is not a bound: it
limits what `system:agent-status` publishes across the whole host, and a
publish it refuses stops the server. The only defence
today is documentation: the `AgentStatus` assembly's comment and
`docs/message-bus.md` tell such a subscriber to bind with
`push_depth = 0` and read on its own schedule. An agent that watches the
other agents is the obvious consumer of these channels, so the hazard
should not rest on a reader having seen a warning. Needs a design, because
every candidate changes delivery for all consumers of the channels,
out-of-tree ones included, and the route is open: refuse such a
subscription when the config is lowered; publish these snapshots at an
urgency that does not wake a dormant conversation; keep a subscriber's own
session out of what activates it; or something else. Done = a conversation
subscribed with push to either channel is not activated by a snapshot
whose only change is its own activity, or cannot be configured that way,
with a test; and the warning in the assembly comment and in
`docs/message-bus.md` is replaced by a description of the guard. The
`TODO(agent-status-self-wake)` comment sits in
`config/specs/agent-status.brenn`, on the paragraph of the assembly's
comment that warns of the loop.

## `chat-cost-usage-field-misnamed`

`cost_usage`'s `since_last_compaction_usd` in the chat protocol carries the
conversation's total cost and never reset at compaction. Renaming it is a
breaking change to the record vocabulary, which `docs/chat-protocol.md` §11
allows only with a new `v`. Rename it to `conversation_total_usd` in
whichever change next bumps the chat protocol version, in
`brenn-envelope/src/chat.rs`, the `bus_chat.rs` mapping and
`docs/chat-protocol.md`.

## `claude-key-flag-operator-clear`

An operator cannot tell Brenn that a flagged API-key profile works again.
An account-wide `exhausted` flag on a key profile leaves the account
ledger only when a turn succeeds under that key or when the accounting
period rolls over (`AccountLedger::turn` and `AccountLedger::roll` in
`brenn-cc-profile`). After topping a key up, the operator's only move is
to publish the profile as an agent's goal by hand and have a turn run
under it. A profile switcher that reads `brenn:agent.accounts` may move
the agent off the flagged key again before that turn runs, so the
recovery is bounded by the switcher's patience and is not deterministic.
An operator's `cleared_at` published into the `claude-usage-mqtt` agent
tree through another tool does not reach Brenn's ledger either. Needs a
design: what carries the clear (a declared request channel with its own
ACL, read by `system:agent-status`, is the bus-shaped answer); whether
Brenn then also reports it outward as `cleared_at`; and whether a
`cleared_at` seen in the agent tree should lift Brenn's own flag. Done =
an operator action removes a named key profile's `exhausted` flag from
`brenn:agent.accounts` without a turn running under the key, with a test,
and `docs/claude-accounts.md` describes the action. The
`TODO(claude-key-flag-operator-clear)` comment sits in
`AccountLedger::turn`, where a successful turn removes the flag.

## `correctness-page-blob-table-last-origin-wins`

The surface page's blob table (`surface/kernel/src/page_blobs.rs`)
records a backend reference committed to a page-local message under the
backend blob id, and a later commit of the same id from another place of
delivery replaces the origin. That happens even when the route then
refuses the second message, because the commit precedes the route. When
one backend blob reaches the page on two wire channels and both are
republished page-locally, every page-local message naming that id
resolves to the newest origin. A `read` then answers `unavailable` while
the page still caches the bytes under the older origin, and a forward to
the wire is lost `NotRetained` when opening the older origin would have
worked. Needs a design, because the replacement is the stated rule today
and each fix changes what `open` on a page-local port looks up: keep every
origin per id and try them in turn in `read` and in the stage's open, or
key the table by the page-local message's own channel, message id and
name so each message keeps the origin it was committed with. Done = a
page-local attachment resolves through an origin that delivered it while
any such origin still holds the bytes, with a test of two origins with
different windows, and the `TODO(correctness-page-blob-table-last-origin-wins)`
comment in `PageBlobs::commit` is gone.
## `surface-small-row-delivery-latency`

In the Chromium timing run (`make e2e-measure`, `docs/page-rig-timings.md`,
"`0.2.0 binary row delivered`, Chromium"), a 49,149-byte binary row emitted by
a page-hosted kind and delivered back to it over the page's websocket took
about 45 ms from click to delivery report on every one of 100 samples, against
about 25 ms for a 1,048,576-byte row; the browser state chains on the same page
take 2-6 ms. The cause is not established. About 40 ms on small frames only has
the shape of Nagle's algorithm meeting a delayed acknowledgement, and the
server's listener (`axum::serve` in `brenn-bootstrap/src/shutdown.rs`) does not set
`TCP_NODELAY`. Done when the extra latency is located (which hop: the page's
send, the server's write of the `Deliver`, or a kernel flush timer) and either
removed or explained in the timings document. Changing the server's socket
options affects every HTTP and websocket route and wants a ruling. Code site
(`TODO(surface-small-row-delivery-latency)`): `axum::serve` in
`brenn-bootstrap/src/shutdown.rs`.

## `efficiency-covers-allocates-two-vecs-per-call-on-ingress-path`

`mqtt::topic_filter::covers` collects both filters' levels into a `Vec` on
every call, two heap allocations per call. It runs once per route for every
inbound broker PUBLISH (inside the router's routes read lock) and once per
subscribe matcher on each delivery-time ACL decision. The loop only walks both
level lists forward in step, so two `split('/')` iterators advanced together
would do. The cost is unmeasured. The function is the one MQTT ACL decision,
and a wrong `true` is a grant, so a rewrite wants a ruling on the evidence it
needs first: a test that enumerates every pair of valid filters up to three
levels over `a`, `$s`, empty, `+` and `#` and checks the rewritten body
against the current one (or against the subset definition with its documented
`+/#`-against-`#` exception). Done when `covers` allocates nothing and that
enumeration test is in the tree. Code site
(`TODO(efficiency-covers-allocates-two-vecs-per-call-on-ingress-path)`):
`brenn-lib/src/mqtt/topic_filter.rs`, `covers`.

## `efficiency-surface-type-check-recompiles-every-kind-every-scan`

Every surface asset scan — at boot and at every reload, inline in the
reload's prepare — runs `brenn_wasm::check_surface_component` on every
`brenn:processor@0.2.0` kind any declared mount offers, instantiated or
not: a full compile of the artifact under a freshly built wasmtime
`Engine`. A reload that changes nothing about a kind compiles it again, so
reload and boot latency grow by one compile per offered 0.2.0 kind. Every
in-tree kind is on 0.2.0, so every scan compiles all six served kinds
(chrome, echo-stub, meeting, mode-clock, processor-transplant, protobar;
2,346,992 B together). The build compiles wasmtime's compiler crates
optimized in every mode (`crate.annotation` list in `MODULE.bazel`), which
is what keeps a dev-build scan within seconds. Measured `elapsed_ms` per
kind, one scan, on "surface byte-contract artifact checked":

| kind | B | dev, compiler unoptimized | dev, compiler optimized | `-c opt` |
|---|---:|---:|---:|---:|
| chrome | 493,966 | 13,017 | 1,319–1,494 | 457 |
| echo-stub | 305,978 | 7,743 | 853–907 | 297 |
| meeting | 401,116 | 10,873 | 1,095–1,166 | 367 |
| mode-clock | 287,399 | 7,614 | 784–895 | 265 |
| processor-transplant | 248,399 | 6,398 | 673–718 | 229 |
| protobar | 610,134 | about 16,000, projected | 1,460–1,596 | 509 |
| six-kind scan | 2,346,992 | about 61,600 | 6,287–6,541 | 2,124 |

The unoptimized-compiler server did not finish booting within `make e2e`'s
60 s wait, so protobar's figure is projected at that run's 26–27 ms per KB.
The optimized dev column is four scans (boot and three reloads); the other
two are one boot each. Needed: a decision on the memo's key and its
soundness. The record's `source_sha256` is the cheap key, but at kind
grain it is the record's word, not a hash of the artifact (the artifact is
hashed only for instantiated kinds, in `verify_processor_artifacts_in`),
and this check is the only thing that keeps a page from silently
misreading an artifact that does not have the contract's shape; so either
an argument that a verdict reused on the record's word cannot reach a page
unverified, or a hash pass the memo pays for. Building the check's `Engine`
once per scan is a smaller step that does not touch the compile, where the
time goes.
Code site: `surface/server/src/processor_assets.rs`, at the
`check_surface_component` call in `read_processor_record_or_version_in`.
Done when an unchanged 0.2.0 artifact is not recompiled by a reload.

## `stale-contract-import-side-fixture`

The refusal of a `brenn:processor@0.2.0` artifact whose *imported*
`ports@0.2.0` or `calls@0.2.0` function differs from the host's is pinned
on the surface server's check (`brenn-wasm/tests/bytes_contract.rs`: a
wrong type under the served name, a wrong type under an aliased name, and
a function the host does not have) and by no test on the backend host.
That `ProcessorComponent::load` refuses such an artifact rests on a
reading of wasmtime's `instantiate_pre` against the typed definitions the
backend links. The export side is pinned on both hosts by
`brenn-wasm/components/processor-stale-contract-test`. Needed: a backend
test that loads an artifact whose only fault is the type of an imported
`ports@0.2.0` function, with `ports` granted, and shows the refusal is by
type — the load's panic words it as an import not linked, for a missing
grant and a wrong type alike, so the test needs the message to carry
wasmtime's whole account or some other way to tell the two apart. Done
when that test refuses it by type at load. Code site
(`TODO(stale-contract-import-side-fixture)`): `brenn-wasm/src/lib.rs`, the
`instantiate_pre` step of `ProcessorComponent::load`.

## `surface-blob-partial-read-over-bound`

A surface page fetches an attachment whole or not at all, within the page's
bound; a component on a surface cannot read a range of an attachment larger
than that bound, where a backend component can. The owner's requirement is
read by byte range "so you only access the parts you care about". Serving it
needs a way for a message a reader has already seen to wake it when bytes
arrive — a new activation cause — since an activation on a page cannot wait for
the network. Done = a surface component reads a stated range of an attachment
larger than the page's bound, with the answer for bytes not yet on the page
typed and documented, and a test in the page rig. Code site
(`TODO(surface-blob-partial-read-over-bound)`): `Fetch::on_rows` in
`surface/kernel/src/fetch.rs`, where an attachment over the channel's fetch
bound is left out of a row's eligible attachments.

## `surface-check-untyped-imports`

`brenn_wasm::check_surface_component` type-checks a 0.2.0 surface kind's
`ports@0.2.0`, `calls@0.2.0` and `blobs@0.3.0` imports (and through them
every `bus@0.2.0` type they use) and its `receive` export, under any import
name the check accepts. The functions of every other interface a surface host serves —
`log`, `alert`, `config`, `dom` and `page-dom`, all at `@0.1.0` — are
stubbed untyped by the check's stub pass, which accepts any type. The jco
glue on the page checks nothing against the host, so a kind bound by hand
with a wrong-typed function of one of these interfaces passes the check, is
served, and is misread on the page. The backend host links typed
definitions for every interface it serves and has no such gap. Closing it
means linking typed definitions on the surface check: the backend's own for
`log`, `alert` and `config`, and typed trap stubs generated from the WIT for
`dom` and `page-dom`, which have no backend definition. The stub pass
defines nothing under a name that is a semver-compatible alias of a typed
definition's name: wasmtime then resolves an aliased import to the typed
definition and refuses a function that definition does not have, where a
stub under the alias's own name would be found first and shadow it. So each
interface that gains a typed definition joins the names the stub pass
skips, in the same change, and that change adds a fixture importing that
interface under a semver-compatible alias with a wrong-typed function,
refused by type: nothing in the code ties a typed definition to its name in
the skip list, and that fixture is what fails when the name is forgotten.
When every interface has a typed definition the stub pass is deleted.
Tightening the check withholds an out-of-tree kind that is served today,
and it is done all the same: a kind that would be misread on the page is
refused before it is served. It is a correction to the host, not a change
to the contract, and it draws no dual period: `brenn:processor@0.2.0`'s
promise is to artifacts that have the shapes the WIT files state for every
interface they import, and says that a host which accepts one that does not
may come to refuse it (`brenn-wasm/wit/processor-0.2.wit`). A kind whose
wrong-typed import was never built against those files is misread today;
refusing it takes nothing from any artifact the promise is made to. The
release that tightens the check says so in a `CHANGELOG.md` entry headed
for component authors, and that entry is the whole announcement. Done when
`check_surface_component` refuses, by type, a 0.2.0 kind any of whose
imported functions does not have the type the WIT files state (an interface
that carries types only, `bus@0.2.0` or `types@0.1.0`, is held where a
function or `receive` uses its types; a type nothing uses crosses no
boundary and no host compares it); tests pin that refusal with two fixtures
whose only fault is the type of a function imported from an interface
outside `ports@0.2.0`, `calls@0.2.0` and `blobs@0.3.0`, one under the served name and one
under a semver-compatible alias of it; the `CHANGELOG.md` entry for
component authors in the release that carries the change says which
artifacts are now refused; and `docs/component-packages.md`, *Contract
evolution*, no longer says a surface host leaves any import untyped — the
paragraph "The shapes do not change." (its "on a surface those three alone"
and "a surface host today") and the **On a surface.** bullet state what the
check then type-checks. Code site (`TODO(surface-check-untyped-imports)`):
`brenn-wasm/src/lib.rs`, the stub pass of `check_surface_component`.

## `byte-body-ceiling-per-activation`

Owner ruling wanted: how large one message of binary state on a component's
`io` port may be. The binary-bus project's main use case, in the owner's words,
is 'a surface component can have an `io` port for storing large state in
binary without having to base64 it and stuff it in json', and that state is a
byte body, not a blob: 'Obviously the state cannot be zero-copy or a blob; WASM
is going to force a copy in and out there.' Two ceilings bound it. One
message's body is capped at `[messaging] max_body_bytes`, 65,536 bytes by
default: one operator setting for the whole bus, applied to every channel on
both hosts, a surface's page-local channels included, with no upper bound
checked, and the attach frame caps and every ring's worst-case weight follow
it. One activation's publishes are capped at 4 MiB in total by the constant
`MAX_PUBLISH_BYTES_PER_ACTIVATION` (`brenn-budget/src/lib.rs`). So at default
configuration binary state in one message tops out at 64 KiB, and under any
setting at 4 MiB. A surface component granted `blobs` can also publish and read
an attachment on a page-local channel, by range, held in page memory; that is a
second way to hold bytes above the body cap, not the route the owner described.
Nobody has ruled whether the ceilings stand. Options: (a) leave both — an
operator whose components hold larger state raises `max_body_bytes` for the
whole bus, and above 4 MiB it is an attachment; costs nothing, and widens every
wire frame and ring with the setting; (b) raise the default, the constant, or
both — a larger host-memory backstop for every component on both hosts; (c) a
body cap per channel, or one for non-transportable channels, so state that
never leaves a host grows without widening wire frames — new configuration
surface, and the constant's doc treats it as a fixed backstop. Done = the
ruling is recorded here or in `docs/message-bus.md` §2.1.4 with the size of
state it was made for, and under (b) or (c) a surface component publishes and
reads back one binary message of that size on an `io` port, in the page rig.
Code site (`TODO(byte-body-ceiling-per-activation)`): the constant.

## `attach-v4-beside-v5`

Owner ruling wanted: whether, and for how long, the remote route serves
attach protocol v4 beside v5 and v6. The route serves v4, v5 and v6, and the
server holds sessions of all three at once. The owner's spec for the binary bus asks for
a dual period for the WIT component contract only; the dual service of two
wire versions was chosen by the project's owner-proxy, against the
repository's no-backward-compat default, because the remote route has no
build-id gate and a daemon deploys on its own schedule
(`brenn-server/src/routes/remote.rs`), and out-of-tree daemons take
the attach client crates by pin. Questions: (1) Is v4 served at all
past that release? Options: (a) until the known out-of-tree daemons have
moved, then removed — needs someone to say what each pins; (b) to the same
end as the string component contract's period (`string-contract-removal`);
(c) a fixed number of releases or a date; (d) a hard cut — remove v4 at the
next release; a v4 daemon then fails negotiation until rebuilt at a new pin,
and the server's per-version reader and writer and the client crate's v4 codec
go. The browser page and the surface route speak v5 only, so v4 is served to
remote daemons only and everything removing it removes is the remote route's
dual service: the v4 codec, `attach/proto/src/wire/v4.rs` (920 lines, 712 of
them outside its test module) with its test files `v4/fixtures.rs` and
`v4/schema_tests.rs` (1,266 lines), about 2,190 lines in all, plus the
`Version::V4` dispatch arms in `attach/proto/src/wire/mod.rs` and the server's
v4-only branches (the `Unavailable` answer to a `non_text` subscribe, the v4
`Deliver` text assertion, the deferred view's cut of non-text entries), a few
dozen lines. The page is not part of the question. (2) Answered: blob
transfer for remote attachers arrived as v6, and three versions are served,
ruled by the project's owner-proxy. (3) Where is a version's removal announced
to daemon authors, now that three are served, and does v5 get a removal rule of
its own or only v4? Until ruled, v4 and v5 stay served, and no document or log
line names a removal release. Code site (`TODO(attach-v4-beside-v5)`):
`SUPPORTED_VERSIONS` in `attach/proto/src/lib.rs`, the range 4..=6 the remote
route serves.

## `remote-send-budget-knob`

Owner ruling wanted: a remote attacher's send budget is 256 tokens refilled
one per 15 seconds, fixed in code and shared by all its sessions, so a remote
sustains four messages a minute onto a durable channel and four `PublishBatch`
entries a minute onto any channel, and no operator setting raises it; the
connection bucket and the channel send rate beside it are operator settings.
Options: leave it (durable channels and batches are not a remote's streaming
carriers; ephemeral single publishes are); give the `remote` block a budget
setting bounded as `publish_burst` is; or exempt ephemeral-only batches from
the draw, as an ephemeral single publish is exempt. A publish carrying
attachments draws what the same publish without them draws. Code site
(`TODO(remote-send-budget-knob)`): `brenn-messaging-boot/src/plan.rs`, where a
remote's budget is assigned.

## `attach-replay-pass-frame-size`

A subscribe replay or a catch-up drain is written as one `Deliver` frame
holding up to `max(push_depth, retain_depth)` rows, and no bound on that
frame's size was found at either end short of the native client's library
default (64 MiB a message). A subscription whose window times the body cap
exceeds it would fail the transport on every reconnect. Needs a design:
splitting a pass changes how many delivery points it is. A delivered row's
header carries up to 32 attachment references (about 13 KiB) that no frame
bound counts, and a v6 reader fetches from them. Code site
(`TODO(attach-replay-pass-frame-size)`): `send_pass` in
`attach/server/src/subscription.rs`.

## `attach-ended-session-drain-unbounded`

An attach session that has ended gives up its place in its attacher's session
count before its writer task has finished writing the frames still queued
(`attach_session`'s teardown in `attach/server/src/session.rs`: the
unregister, then the context's drop, then the writer's await). From then on
nothing counts it: the session caps count registry entries, and there is no
cap on ended sessions still draining or on open sockets, per attacher, per
address or for the server; the global per-address request bucket limits how
fast attachments start, not how many exist. The drain has no overall
deadline, only the per-write watchdog of three heartbeats (60 s at the fixed
20 s heartbeat), so against a peer that completes each write just inside it
the writer lives for 256 queued frames times the watchdog — over four hours,
longer with the ticker's pings between them. What one such session pins is
its queue: up to `OUTBOUND_QUEUE_FRAMES` (256) frames, and a `Deliver` frame
has no byte bound (`attach-replay-pass-frame-size`). The exits that leave the
socket open are a protocol violation, a host close and a liveness reap; after
a peer Close the websocket stack refuses further writes and the writer exits.
So an authenticated attacher that ends sessions by such an exit, reads slowly
and attaches again accumulates ended sessions' queues in host memory with no
bound per attacher. This holds for every served attach version (v4, v5, v6)
and for the surface route, which share the teardown. The blob pool is not
part of it: the session's blob table is dropped before the slot is released,
so a draining session holds no blob.

The work is to bound it. Needs a design, because each way costs something:
(a) an overall deadline on an ended session's drain — frames a slow peer
would still have been sent are dropped at the deadline, so its length is the
decision; (b) count ended-but-draining sessions against the session caps, or
a cap of their own — a second count beside the registry's, and an attacher at
it waits on its own old socket; (c) release the slot only after the writer
has exited — no new count, but every session's slot, and the surface route's
last-detach decision, then wait on a peer that will not read for as long as
the drain runs, so it is tolerable only with (a). Done when the memory ended
sessions' queues can pin is bounded per attacher by a figure
`docs/security-posture.md` §9a states, and a test pins it: sessions ended by
a violation against a sink that has stopped accepting writes, repeated past
the bound, asserting on what the host still holds for them (writer tasks
alive, or the attach refused) and not on a log line. Code site
(`TODO(attach-ended-session-drain-unbounded)`): the unregister in
`attach_session`'s teardown, `attach/server/src/session.rs`.

## `attach-tagged-unit-variant-strictness`

v4's and v5's schemas are documented as strict, but serde's
`deny_unknown_fields` does not refuse an extra key beside the tag of an
internally tagged *unit* variant: their decoders accept a client's
`PublishBatch` op `{"kind":"cancel","x":0}` as a cancel rather than refusing it
as a violation, and read the same looseness in `Heartbeat`, the publish and
subscribe outcomes and the gap reason. Both versions are to refuse it: no
conforming peer writes the key, so the bytes a conforming peer writes, and the
pinned fixtures, do not change, and no wire version is needed. v6 writes each
such variant as a field-less struct variant, which writes the same bytes and
refuses the key. Done = every internally tagged unit variant in v4's and v5's
schemas refuses an unknown key — at the server as a violation — with a test per
enum. The variants are in three files: `OpKind`, `Heartbeat`, `Outcome` and
`BatchOutcome` in each of `attach/proto/src/wire/v4.rs` and
`attach/proto/src/wire/v5.rs`, and `SubscribeOutcome` and `GapReason` in
`attach/proto/src/lib.rs`. Those last two are public in-memory types that v4
and v5 serialize directly, so rewriting their variants in place changes the API
every binder of the crate sees. Code site
(`TODO(attach-tagged-unit-variant-strictness)`): `OpKind` in
`attach/proto/src/wire/v5.rs`, one of the sites above.

## `attach-client-blob-conveniences`

`brenn-attach-client`'s blob plane hands a daemon chunk ranges to read and
chunks to write; the daemon owns the file I/O and the loop. No one-call form
moves a whole blob to or from a file. The plane and the driver are complete
without one. Done = a Rust daemon downloads an attachment to a file and uploads
a file as a blob in one call each, on the native transport, with a test of each
against the real server. Code site (`TODO(attach-client-blob-conveniences)`):
the module docs of `attach/client/src/blobs.rs`.

## `remote-blob-open-without-delivery`

On attach v6 a remote's `BlobOpen` is admitted when the remote's profile
grants subscribe authority over the channel, the message is inside the
channel's retained window and the channel is outside the tool-substrate family
(`Messenger::admit_retained_part` in `brenn-messaging/src/retained_part.rs`,
called from `attach/server/src/blobs.rs`). The handle rule this project was
given asks two things of a handle — it is in the retained buffer of a channel
the holder has access to, and the holder has read a message containing it
since its start or last compaction — and only the first is applied to a
remote: the attach server keeps no record of delivered messages, so a remote,
or a stolen remote token, reaches the bytes of every attachment in the window
of every channel it may subscribe to, including messages it was never
delivered and messages deeper than its own subscribe depth ceiling
(`docs/security-posture.md` §9a, "What a stolen token now reaches";
`CHANGELOG.md`, BREAKING for operators). The same door admits a surface
session, read-only, bounded to the wire channels its surface's bindings name
(`SurfaceProfile::subscribable`, `docs/security-posture.md` §6.6), and the same
reach applies: a hostile page reaches every attachment in the window of those
channels. Both doors share the code site below. The second half was read as written
for an LLM conversation's context and not built for remotes. Build, if a
remote's reach should be what it was handed: admit a `BlobOpen` only for a
message the session was delivered, or only within the depth the remote's
subscribe matcher allows, as a new refusal reason of the existing open answer
— server-side, no wire version, the client plane already reports a refused
open. Done = a remote's open of an attachment on a message beyond what it was
delivered (or beyond its depth ceiling) is refused, with a test, and §9a
states the narrower reach; or `docs/security-posture.md` §9a records that a
remote's reach is the channel's window by decision and why. Code site
(`TODO(remote-blob-open-without-delivery)`): the `BlobOpen` handler in
`attach/server/src/blobs.rs`, where subscribe authority is re-derived.

## `attach-blob-write-io-failure-test`

The attach server's `BlobWrite` handler has an arm for a filesystem error from
the blob store: the range stays unwritten, the error is logged on the
session's first and counted after, and the seal then answers `Incomplete`. No
test reaches it, because nothing in the tree can make a `BlobWriter`'s write
fail: the store has no fault seam, and an open file stays writable whatever is
done to its path. The answers a client gets behind an `Incomplete` seal are
tested from a gap left by the client instead. Reaching the arm needs a way to
fail a write, which is a choice about the blob store's test surface (a seam in
`brenn-messaging-store` behind its `testutils` feature, or a filesystem that
refuses). Done = a test fails a write mid-upload through the attach server and
sees the range unwritten, the error counted once in the session's counters,
the seal answered `Incomplete` naming that range, and the session still up.
Code site (`TODO(attach-blob-write-io-failure-test)`): the incomplete-seal test
in `attach/server/src/blobs/tests.rs`.

## `string-contract-removal`

Remove the string component contract `brenn:processor@0.1.0` when both
conditions hold: the release that declared `brenn:processor@0.2.0` stable and
the three brenn releases after it have been tagged (the declaring release is
the one whose `CHANGELOG.md` heading holds the entry "`brenn:processor@0.2.0`
is stable"; a release is a `v*` tag with its own `CHANGELOG.md` heading), and
the owner's three known out-of-tree component repositories have moved to
0.2.0: `brenn-fastmail`, `brenn-component-demo`, and a third, the owner's
private components repository, whose name this tree's scrub gate does not
admit. The count of three was ruled by the binary-bus project's owner-proxy
on the owner's instruction that the proxy decides, not by the owner in
person. The owner may lengthen it at any time by editing the texts that state
it — both WIT headers, `docs/component-packages.md`, and the period's one Rust
spelling, `string_contract_period!` in `brenn-bootstrap/src/consumers.rs`,
from which both notices are built; the agreement test there fails until all
of them match — and may shorten it only before the declaring release is
tagged; after that it is a published promise to component authors. What
removal takes: on the backend, the 0.1.0 `ProcessorPre` arm, the string
activation lowering and the 0.1.0 names in the grant-to-import mapping and
the parity gate; on the page and the surface server, the 0.1.0 `ports` import
shape and the JSON activation lift; in `processor.wit`, the 0.1.0 activation
records, `ports`, `calls` and world, the file remaining as the home of the
interfaces 0.2.0 imports unchanged; the raw 0.1.0 fixtures and
`brenn-wasm/tests/string_contract.rs`; the two notices, with the period
agreement test beside them, its three `data` entries in
`brenn-bootstrap/BUILD.bazel` and the `component-packages.md` line in
`docs/BUILD.bazel`. After removal a 0.1.0 artifact is a boot refusal naming
the contract and the release that dropped it. Done = no host serves 0.1.0 and
the texts say which release dropped it. Code sites
(`TODO(string-contract-removal)`): the two notices in
`brenn-bootstrap/src/consumers.rs`.

## `blob-handle-integrity`

A conversation names a blob as (message id, attachment name), and the host admits
the name only for a message it has handed the conversation since the conversation's
context was last reset. The host clears that record at a compaction boundary, at a
spawn with no session to resume, and at every user turn whose text as Claude Code
receives it begins with `/`, since Claude Code may act on such a turn as a command
that resets its context. Two resets are not covered, and after either the host admits
a name from a context that no longer holds the message. First, a `--resume` that
Claude Code answers with a fresh session. Second, a slash command sent while a turn
is running: the record is cleared at the send, the running turn can still be handed
messages, and Claude Code resets its context when it reaches the command, so those
messages stay in the record. Both need a signal from Claude Code that the context
was reset. The candidate is the session id in the init frame, which the host stores
at every init frame and compares with nothing; it is not established whether an
ordinary resume always reports the id it was given, nor what Claude Code emits when
it acts on a queued slash command. What the gap admits is bounded: the message is
one the host did hand this conversation, and it must still be retained on a channel
the app may read. Done = the record is cleared at both resets, with a test of each,
by a signal whose behaviour was observed against the supported Claude Code version;
or the documents record that the gap is accepted and why.

## `conversation-blob-name-per-message`

A conversation names an attachment as (message id, attachment name), and the host
admits the name only while that same message is retained on a channel the
conversation's app may read and has been put into the conversation's context since
its start or last compaction. A blob the conversation was shown under one message,
since evicted, that another retained message on a readable channel still names is
refused until the conversation reads that other message, which it has no way to find
from the refusal. The rule as first stated asked both conditions of the blob, not of
one message, and admits that case. Admitting by blob needs the read record to keep the
blob each read name resolved to, and a lookup from a blob to the retained messages
naming it — `messaging_blob_refs` for durable channels; ring channels have no such
index — with the read policy applied to each. Done = a conversation forwards and saves
an attachment of an evicted message it read while another readable retained message
names the same blob, and is refused when none does, each with a test; or the
documents record that the per-message rule is final and why. A remote
attacher's `BlobOpen` (attach v6) goes through the same admission and has the
same per-message property.

## `tool-channel-attachment-watch-authority`

On the four tool-substrate namespaces (`brenn:tools/`, `brenn:tool-requests/`,
`brenn:tool-results/`, `brenn:app-tool-results/`) a conversation names an attachment
only on its own app's result inbox. An app whose policy covers the other three reads
the calls and is shown each attachment's name, size and content type; `BrennSend`,
`brenn-tool save` and a tool call naming one are refused `tool_channel_attachment`. The
handle rule this project was given asks two things of a handle — it is in the retained
buffer of a channel the conversation has access to, and the conversation has read a
message containing it — and such a watcher meets both, so the refusal is a restriction
the rule does not state, made so that an upgrade does not widen a grant written when
tool-call traffic held no files into a read of every file any user hands a tool. Build,
if a watcher that reaches the files is wanted: an opt-in authority in configuration,
stated separately from the channel matcher, that lets an app's conversations name
attachments on the tool-substrate channels it reads, with `docs/security-posture.md`
§7.6 stating the cross-user reach it grants. Done = an app holding the authority saves
an attachment of a tool request it read and an app with the matcher alone is still
refused, each with a test; or `docs/security-posture.md` §7.6 records that no policy
ever reaches a tool call's attachments and why. A remote attacher's `BlobOpen` on the
same channels is refused `ToolChannel` by the same check, and an authority that opens
them to an app would have to say whether it reaches a remote. Code site
(`TODO(tool-channel-attachment-watch-authority)`): the Tool-family check in
`Messenger::admit_retained_part` (`brenn-messaging/src/retained_part.rs`), the
admission every door that names a message's attachment calls.

## `conversation-blob-files-without-shell`

Saving an attachment or a non-text body to a file, and attaching a file to a send, exist
only as `brenn-tool` commands, which a conversation runs through its shell tool. An app
that lists `Bash` in `disabled_tools` gets forwarding by reference and neither of the two:
its conversations see attachment metadata they cannot turn into bytes. A tool call now
carries a blob by reference (an accepting registry tool's `attachments` argument, and a
result's attachments named by its `message_id`), so a tool could be the route. What
stands in the way is unchanged: a host tool that writes a file opens a path the
conversation names under a tree the agent can rewrite, which is
`security-host-paths-follow-agent-symlinks`; this entry waits on a
safe-path answer there, or on another route that moves no bytes through the model's
context. Done = a conversation without the shell tool saves an attachment to a file and
attaches a file to a send, each with a test; or the documents record that it never will
and why. Code site (`TODO(conversation-blob-files-without-shell)`): the sentence of the
`BrennSend` tool description in `brenn-lib/src/integration.rs` that sends a conversation
to `brenn-tool` for files.

## `blob-mutability`

Mutable blobs are not built by the binary-bus project's blob slices, which
make a blob immutable once sealed; the owner asked that the design not
entrench against them. The owner's case: "A pipeline that contributes some new
data or mutates some of the data at each step. If you want that to be
zero-copy, you have to mutate the blob in place", with the condition that
applications "should be allowed to gain a contract guarantee that their blob
is in fact immutable or does not mutate underneath them", ranked "low
priority; something we ideally do not entrench against right now", and "if
entrenching against it buys us substantial benefits (simplicity for example)
then I can be talked into it." Two things to do: the blob store and `blobs`
interface designs say what they would cost to extend to in-place mutation, and
name any choice that forecloses it with what it buys; and decide whether
in-place mutable blobs are built at all. Done = the owner rules build or
never, after the immutable design exists. (The owner's notes after cycle 1.)
The store's half of the first is written: the rustdoc of the `blob` module in
`brenn-messaging-store/src/blob/mod.rs` and the blob section of
`docs/message-bus.md` (§2.1.2a) state the cost of extending the store, and no
store choice forecloses mutation. Three lean on immutability and are named
there: `size` and `content_type` copied into every reference, bytes synced
once when a durable row first names them, and reads that take no lock. The
`blobs` interface's half is written too: the header of
`brenn-wasm/wit/processor-0.3.wit` and the "Blobs and mutability" paragraph of
`docs/component-packages.md` state what mutation would add to the interface,
and no choice of the interface forecloses it. Three lean on immutability and
are named there: `blob` has `read` and no `write`, `size` and `content-type`
are fixed on a handle, and forwarding shares the blob rather than copying it.
The build-or-never ruling remains.

## `blobs-on-sync-calls`

`tools.call-fast` and `calls.call` carry no attachments. Both return to the
caller inside its activation: a fast call's result is a return value and a
sync call's request and answer cross a host-side channel, none of them a bus
message, so the route the asynchronous tool call takes — attachments on the
request and result messages — does not reach them. A component that wants to
hand a blob to a fast tool or to a sync callee, or get one back, must use the
asynchronous call or a published message. Build it if a caller needs it: a
form of each call taking and returning `blob` handles, the holds passed across
the call by the host, under the rule that a component names a blob only by a
handle. Done = a fixture hands a blob over `calls.call` and over
`tools.call-fast` and reads one from each answer, by reference; or the
documents record that these forms never carry blobs and why. Code site
(`TODO(blobs-on-sync-calls)`): the sentence of
`brenn-wasm/wit/processor-0.3.wit` that says these two forms carry no
attachments.

## `blobs-parked-message-attachments`

A component cannot see or change the attachments of its own parked messages.
The deferred window carries a parked message's body, index and release time
and no header, `blobs.open` reaches port windows only, and `ports.defer-edit`
replaces body and time. So a component that cancels a parked message to send
it again cannot re-attach what it carried. Decide how a parked message's
attachments are shown (the deferred entry's shape is frozen in `bus@0.2.0`, so
it is a function of `blobs`) and whether an edit may replace them, which also
replaces the trigger that refuses an update of `messaging_messages.attachments`.
Done = a component opens an attachment of one of its parked messages by
reference and, if edits are admitted, replaces a parked message's attachments,
with tests on a durable and a ring channel. Code site
(`TODO(blobs-parked-message-attachments)`): the deferred-window sentence of
`brenn-wasm/wit/processor-0.3.wit`.

## `blob-budget-per-component`

The blob store's budget (`blob_budget_bytes`) is one pool. A component granted
`blobs` may write 64 MiB per activation, and what it publishes lives as long as
its channels' windows hold it, so over many activations one component can
exhaust the pool and every other producer is then refused `budget-exhausted`.
A conversation is a producer against the same pool too, through a file it
attaches with `brenn-tool send`: bounded per send (its files together at most
`max_blob_bytes`) and in flight (eight open socket connections), and not over
time, so over many sends one conversation can exhaust the pool as a component
can. A tool call's blobs rest on the rows of the call — the request on
`brenn:tools/<tool>` and on a provider's `brenn:tool-requests/<slug>`, and the
result on the caller's inbox, a component's `brenn:tool-results/<slug>` or an
app's `brenn:app-tool-results/<app-slug>` — each for that channel's window, so
a caller fills the pool through the channels of the tools it calls and a
provider through its callers' inboxes, as well as through their own
publishes; and after a restart an app's inbox holds blobs no conversation can
name until its window turns over. A remote attacher on attach v6 is a
producer against the same pool — bounded per session at 64 handles and
4 × `max_blob_bytes` held, uploads and opened attachments together, across its
sessions by `max_sessions`, and not over time. A browser session on a surface
with an upload door — an authenticated but untrusted page — is a producer
against the same pool too: it can make blobs up to the per-session cap (64
handles, 4 × `max_blob_bytes` held), a surface takes 64 sessions and 16 for one
user, so one user's sessions together can exhaust the pool and every other
producer is then refused `budget-exhausted`; a share per publisher is the bound
that closes it. `api-request` is a producer
against the same pool — an answer it writes into a blob on a caller's behalf
(`response_attachment`), bounded per call by `max_blob_bytes` and in flight by
the tool's concurrency (8), and not over time. At rest it is the largest
contributor named here: an answer stays on the caller's inbox for that inbox's
window, so a provider instance whose tools ask for attachment answers holds up
to its result inbox's depth × `max_blob_bytes` — 2 GiB at depth 32, against the
1 GiB default pool — of blobs it has already read. Decide whether a component, a
conversation or an attached session's publisher gets a share of the budget, who is charged for a blob that is
forwarded and so held by messages of several producers — a blob handed to a
tool or returned by one included — and whether the share is operator
configuration. Done = one
producer, component or conversation, at its share cannot cause another
producer's write to be refused, with a test, and `docs/security-posture.md`
§7.6, §6.6 and §9a no longer state the exposure for either. Code site
(`TODO(blob-budget-per-component)`):
`PROCESSOR_MAX_BLOB_BYTES_WRITTEN_PER_ACTIVATION` in `brenn-wasm/src/lib.rs`.

## `tool-result-attachments-to-caller-without-blobs`

The tool executor publishes a result's attachments to the caller's inbox
whatever the caller is granted (`Reply::send` in
`brenn-tool-registry/src/executor.rs`). A component that is not granted `blobs`
can open none of them, so a provided tool that answers such a caller with
attachments leaves blobs on `brenn:tool-results/<slug>` that nobody can read,
charged to the shared pool for that inbox's window. `api-request` refuses to
write an answer into a blob for such a caller; a provider's completion has no
such check. `GmailAttachment` (`GoogleGmailRead`) is the first tool in this
repository that reaches it: every success is an attachment, and nothing refuses
its grant to a component without `blobs`, because a tool does not declare that
it answers attachments (`ToolDescriptor` has `accepts_attachments` only) and
grant validation checks names and ACL keys. Decide what a result with
attachments does for a component caller without `blobs`: it is delivered
without them, it is replaced by an error, or the grant of a tool that answers
attachments is refused to such a caller at validation — each is a contract
components outside this repository build on. Done = a result's attachments
never rest on the inbox of a component that cannot open them, with a test; or
`docs/security-posture.md` §7.6 records that they may and why.

## `blob-durable-sync-on-async-task`

`HeldAttachments::make_durable` fsyncs each blob file and the blob directory on
the async task that publishes: inside `DbStore::append` and `park`, and in the
pre-lock passes of `publish_from_wasm` and `publish_batch_from_attacher`. An
attach session's task is one such caller: its whole select loop — pushes,
drains, liveness — stops for the sync. Done = no blob fsync runs on an async
worker thread on any door, with the sync still complete before the row that
names the blob commits. Code site (`TODO(blob-durable-sync-on-async-task)`):
`HeldAttachments::make_durable` in `brenn-messaging-store/src/blob/durable.rs`.

## `correctness-brenn-scheme-send-text-shown-to-ephemeral-only-app`

An app is offered `BrennSend` when it holds `MessagingPublish` or
`EphemeralPublish`, but a `brenn:` publish needs `MessagingPublish`: the
publish gate picks the grant from the target's scheme
(`brenn-messaging/src/publish/mod.rs`), and an app without it gets
`MissingSender`, which `BrennSend` raises as a `BrennPublishDenied` security
event. An agent whose `publish` entries name only `ephemeral:` addresses
lowers to exactly that app. It is still told to send to `brenn:`:
`MessageChannelList` says "Use BrennSend to send to `brenn:` addresses",
`MessageChannelGet` says "Use BrennSend to publish to `brenn:`", and
`BrennSend`'s own description presents `brenn:` first among its two schemes,
all in `messaging_virtual_tools` (`brenn-lib/src/integration.rs`), which is
told only whether `BrennSend` is offered. The test
`with_brennsend_the_messaging_texts_name_it` pins the first two sentences
verbatim for an `EphemeralPublish` app and changes with the fix.

Code site (`TODO(correctness-brenn-scheme-send-text-shown-to-ephemeral-only-app)`):
the head of `messaging_virtual_tools` in `brenn-lib/src/integration.rs`.

Done = no messaging tool text directs an app without `MessagingPublish` to
send to `brenn:`, with a test for an `EphemeralPublish`-only app over every
messaging tool's description and schema.

## `correctness-no-single-instance-guard-before-startup-side-effects`

Nothing stops a second `brenn serve` from starting beside a running one on the
same host and database: `run_server` (`brenn-bootstrap/src/lib.rs`) never checks
for another instance. Before anything refuses it, the second process does the
following, in this order. It overwrites the running instance's PID file when
`server.pid_file` is set (`write_pid_file` writes and renames without reading).
It pulls each hooked app's `auto_pull` mounts and runs its startup hooks
(`apps::run_startup_hooks`). When any app uses `container_spawn` it
force-removes every `brenn-managed` container of the Unix user, running ones
included (`cleanup::cleanup_stale_containers`), which are the running
instance's conversation containers; that function's comment states one
instance per Unix user as a standing constraint, and no code enforces it. It
opens the database and runs migrations (`init_db`). It closes every open usage
session, those the running instance is still writing included
(`close_open_sessions_on_startup`). The PID file, the hooks and the container
sweep precede the database open. That list is not the whole of startup. More
runs after the session close and before the refusal, among it a spawned prune
of usage data older than 90 days (`prune_usage_before`), the start of the
repo-sync manager when sync-enabled clones are configured, which queues a
cold-start poll for every remote (`repo_sync::start_repo_sync`), and a
rewrite of every app's `virtual-tools.json` (`apps::write_virtual_tools`);
trace `run_server` afresh when designing the guard. Two later steps can refuse
the second process, and neither is guaranteed to: the blob directory's lock in
`BlobStore::open`, only when messaging is configured and both processes resolve
the same `blob_dir`; and the panic on `TcpListener::bind`, the last step of
startup, only when both bind the same `server.bind_address`. A second process
that passes both may run as a full server beside the first, on the same
database. The blob directory's lock is not this guard: it covers the blob store only, is
taken after every step named above, and is not taken at all without a
messaging configuration. `brenn invite` and `brenn-cli device` open and write
the same database while the server runs, by design, so the guard is `serve`'s
alone; whether those writes are safe beside a running server is not settled,
see `correctness-out-of-process-commit-fails-server-read-first-transactions`.
Decide what the guard is keyed on — the database, the Unix user the
container sweep already assumes, or both — and what holds it. Done = a second
`brenn serve` against a database a running `brenn serve` holds refuses to start
before it overwrites the PID file, runs a startup hook, removes a container or
closes a usage session, with a test. The
`TODO(correctness-no-single-instance-guard-before-startup-side-effects)`
comment sits in `run_server`, above the PID file write.

## `correctness-out-of-process-commit-fails-server-read-first-transactions`

A commit to the store from another process may panic a running server, and
two shipped commands commit to it by design. Some server transactions open
DEFERRED (`unchecked_transaction()`), read, then write, and panic when the
write fails. `release_due_for_channel`
(`brenn-messaging-store/src/db/deferral.rs`) is one: it selects the due
messages, then for each allocates a retention sequence and updates the
message row, and it runs whenever a `deliver_after` message comes due. Its
first write is the allocation: `allocate_retained_seq`, whose `UPDATE
messaging_channels … RETURNING` is in `allocate_retained_seqs`
(`brenn-messaging-store/src/db/bus.rs`). Under WAL, a transaction that has read
does not get the busy handler when it upgrades to a write: it fails at once
with `SQLITE_BUSY` if another connection holds the write lock, and with
`SQLITE_BUSY_SNAPSHOT` if another connection committed after its snapshot,
whatever `busy_timeout` says. The server opens the store once (`run_server`,
`brenn-bootstrap/src/lib.rs`) and makes its writes through that one
connection behind a mutex, so it does not do this to itself. A second
process is another connection.

Established: the SQLite behaviour, observed with two WAL connections on a
5 s timeout (a read-then-write transaction failed with no wait in both
cases; a write-first one waited). `brenn cc-profile-backfill` was made to
refuse a store any other connection has open for this reason
(`open_connection_existing`, `brenn-db/src/lib.rs`), and a test pins that
refusal. Read from the source and not run: that in
`release_due_for_channel` the statement that fails is the allocation's
`UPDATE messaging_channels`, and that the server then dies in
`allocate_retained_seqs`, which panics on any error with "messaging:
allocate_retained_seqs: channel <uuid> has no row: " followed by SQLite's
error text. If that reading is right, a server killed by this hazard reports
a missing channel row, which is not what happened: a crash with that message
and a busy or locked error after it is this entry, not a lost row. The
`.expect("messaging: release message row")` on the message update comes
after the allocation and is not where the failure would surface. No test
drives a server transaction against a commit from a second process.

Not established: that `brenn invite` and `brenn-cli device` do this to a
live server. Both open the store with `open_connection` (no exclusive lock)
while the server runs. `brenn invite` (`run_invite`,
`brenn-bootstrap/src/lib.rs`) opens through `brenn_server::db::init_db`,
which runs the server's full migration set against the live store on every
run, before the invite's own autocommit insert. That set commits on every
open, whether or not the store is already migrated: `ensure_text_body_fts`
drops and recreates the FTS triggers in one transaction, and
`ensure_blob_tables` recreates the blob tables' triggers in another
(`brenn-messaging-store/src/db/schema.rs`). `normalize_released_messages`
then always runs an `UPDATE messaging_messages`, which takes the write lock
whether or not a row matches. So every `brenn invite` commits schema DDL to
the live store at least twice, not just one insert. `brenn-cli device
unenroll` commits one IMMEDIATE transaction (`unenroll_device`,
`brenn-db/src/auth/device.rs`), which orders its own read and write and does
nothing for a server transaction whose snapshot predates its commit. Whether
either command ever hits a server transaction between its read and its
write is the open question. `brenn-cli device` opens through
`brenn_lib::db::init_db`, which runs only `brenn_db::run_migrations` and
`run_usage_migrations`, for `device list` too; whether those write anything
to a store already migrated is not known, and if they do, `device list` is
a writer as well.

A second effect of the same open, apart from the panic: when a durable
channel's message is due and the server's release sweep has not yet reached
it, `normalize_released_messages` in the `brenn invite` process releases
that message and assigns its retention sequence (`assign_retained_seqs`).
The server's next `Messenger::release_due_messages`
(`brenn-messaging/src/lib.rs`) then finds nothing due on that channel, so it
never fans the message out to attached sessions or pushes the surface view
for it. The message is in retention, but no live subscriber gets it, and
nothing logs this. A fix that keeps `brenn invite` running beside the server
but makes server transactions take the write lock at `BEGIN` does not
address this effect; one that stops `brenn invite` from running beside the
server, or from running the server's migrations, does.

Other server transactions open DEFERRED in the same way and have not been
classified as read-first or write-first: `delete_deferred`, `edit_deferred`
and `take_deferred_for_channel` beside `release_due_for_channel`,
`bus_gc_evict_channel` and `update_parked_message` in
`brenn-messaging-store/src/db/bus.rs`, and the transaction sites in
`brenn-messaging`, `brenn-usage-db`, `brenn-db` and `brenn-server`. Find
every one afresh when doing this work.

Done = a test settles whether a commit from a second process can panic a
running server: a server read-first transaction that has read, a commit on a
second connection to the same file, then the transaction's first write (in
`release_due_for_channel`, the allocation, so the test needs a message due).
If it can, one of two things holds afterwards, each with its test: every
server transaction that reads before it writes is safe against such a commit
(taking the write lock at `BEGIN`, as `unenroll_device` does, makes it wait
on the busy handler), or `brenn invite` and `brenn-cli device` refuse to run
while the server holds the store. If it cannot, this entry and its comment
are removed and the test stays. Either way the sentence about those two
commands in `correctness-no-single-instance-guard-before-startup-side-effects`
is brought into line with the result. Whichever branch holds, this entry is
not removed while `brenn invite`'s open can still release a due message
behind the server (the paragraph on the second effect above): either the
chosen fix stops that, with its test, or that effect first moves to an entry
of its own. The
`TODO(correctness-out-of-process-commit-fails-server-read-first-transactions)`
comment sits in `release_due_for_channel`, on the transaction's `BEGIN`.

## `kit-payload-reader-cannot-read-304`

The provider kit's `read_api_payload` and `read_api_result` fail every 3xx
answer as an internal error, `304 Not Modified` included. A component
therefore cannot send a conditional `GET` or `HEAD` (`If-None-Match`,
`If-Modified-Since`) and read the answer, so it cannot revalidate a resource
it holds by its `ETag`. No component sends a conditional read today. Reading a
304 needs a new case on `PayloadAnswer` or another shape. `PayloadAnswer` is a
public enum that a component may match exhaustively, so a case added after
components are built on it is a contract change that components outside this
repository pay for at their next pin move; the cost of adding one grows with
every component built on the reader. Decide between: (a) the kit reads a 304
with its response headers; (b) the limit stays as the documented contract.
Done = for (a), a component reads a 304 and its headers through the kit, with
a test; for (b), this entry and its comment removed, the limit staying in the
reader's documentation. The `TODO(kit-payload-reader-cannot-read-304)` comment
sits at `read_api_payload` in `brenn-provider-kit/src/answer.rs`.

## `agent-file-delivery-beyond-markdown`

Brenn hands a user an agent's file only as markdown: `DisplayFile` takes a
`.md` path and renders it in the artifact viewer, and refuses any other
type. A JSON export, a CSV or an iCalendar file an agent or a tool produces
has no delivery path; the file route under `/app/{slug}/file/` will serve
one of up to 1 MB with a download link, but only when the user navigates to
it, and nothing in an agent's output links there. On the bus chat record
even the markdown artifact is absent. Inbound attachments exist in the
legacy TypeScript UI (the upload route) and not on the bus
(`chat-bus-attachments`); this entry is the outbound half. The gap surfaced
in the Fastmail tooling, whose mail-filter export and import route and mail
attachments would be its first callers. The bus has a carrier for such a file
now: an attachment on a message, which a conversation can make from a file
with `brenn-tool send` and a component through `blobs`, and a component on a
surface page granted `blobs` reads it. What is missing is a component that
renders or saves such a file on the user's surface.
The delivery path is a message attachment read on the user's surface; its
shape is not decided. Done is a delivery path for a
non-markdown file from a tool result or a component to the user's surface.
The `TODO(agent-file-delivery-beyond-markdown)` comment sits at the
`DisplayFile` handler's read in
`brenn-server/src/active_bridge/brenn_tools/display_file.rs`.

## `consumer-own-credentials`

A wasm consumer activated by its own timer or by a channel message has no
acting user, and `api-request` refuses such a caller every method but `GET`
and `HEAD` ("a caller with no acting user may only read"), whatever the
credential: a deployment-key provider's one key, which a clause reaches with
no user, and a user's credential, which a clause's `user` lends, both read
only. `PROPFIND` and `REPORT`, which `api-request` also sends, are safe
methods by their RFCs (RFC 4918 section 9.1, RFC 3253 section 3.6) and are
refused to such a caller all the same, because the read-only list is `GET`
and `HEAD`; whatever resolves this entry decides them too. So an automation that runs without a model — a component on a timer
that files mail in its user's account, spending no model tokens — cannot be
written, though deterministic automations holding a credential from the
credential store are a use that store is wanted for. The Fastmail tooling
recorded the gap rather than fix it. Done, as proposed here: a configured way
for a consumer with no acting user to write with a credential, a user's
among them, with the replay rationale behind the read-only
rule (`docs/security-posture.md` section 9f, "Unstamped component calls are
read-only") answered there. The `TODO(consumer-own-credentials)` comment
sits at the read-only check for userless callers in
`brenn-oauth/src/tools/api_request.rs`.

## `config-check-agent-tool-grant-unchecked`

`brenn config-check` accepts an agent's `tool <name> {}` grant that names a
tool nothing in the document provides. `run_config_check`
(`brenn-bootstrap/src/config_check.rs`) compiles, lowers and runs the
offline messaging planner, but builds no tool registry, and the registry is
where a grant is held to the tools that exist: at boot `build_tool_registry`
then `ToolRegistry::validate_config` (`brenn-bootstrap/src/lib.rs`) panic
with `tool_grant names unknown tool`. So a misspelt grant passes the check
an installer runs before stopping the service and fails the restart — the
outcome `config-check` exists to catch — while a misspelt component class
name is refused by the check. Observed from `brenn-fastmail`'s example
document, where `tool fastmail-draftz {}` passed `config-check` beside a
component providing `fastmail-draft`; not reproduced in brenn's own tests,
and the boot's refusal of that document was read from the code, not run.
Done is `config-check` refusing an agent grant naming no tool the document
would register — the native tools, every `[[wasm_consumer]]` `provides`
declaration, the integrations' virtual tools — with the boot's wording, and
a test holding it. The open design point is how the check gets the
descriptors of the tools whose registration reads the environment (OAuth,
`api-request`) without their services; the same gap covers a WASM
consumer's tool grants, validated at the component-load site.

## `xtask-deny-warnings`

`make check`'s `xtask-deny` step prints two kinds of warning that are not failures.
The `unmatched-source` warning, on
the `graf.git` line of `deny.toml`'s `allow-git`: one `deny.toml` is applied to
all three workspace units, `brenn-graf` in the root unit uses that source, and
the `brenn-wasm/components` and `tools/scrub` units do not, so cargo-deny warns
in those two. Deleting the line breaks the root unit (`unknown-git = "deny"`).
The `advisory-not-detected` warning, on the two `ignore` entries of `deny.toml`, for
the same reason: `chrono-tz` is absent from the `brenn-wasm/components` unit
and both crates from `tools/scrub`; these go when `chrono-unmaintained` is
done.
Decide between a per-unit config passed by `xtask deny` and keeping one shared
file with the warning documented beside the line. Done is `xtask-deny`
printing none of these warnings, or the `unmatched-source` warning resolved as
"documented, kept" with the comment at the line saying so and the
`advisory-not-detected` warning gone with its `ignore` entries.

## `brenn-tool-requires-approval-dead-gate`

`brenn-tool` refuses `GitRepoCommitAndPush`, `GitRepoRun`, `ExportUsage` and
any registry tool not marked auto-approve with `requires_approval`
(`docs/agent-tool-cli.md`, `CliAccess::RequiresApproval` in
`brenn-lib/src/integration.rs`) on the premise that a tool call would go
through an approval card and a command has no approval leg. Brenn spawns
Claude Code with `--permission-mode auto` (`build_cc_args` in
`brenn-cc/src/session/mod.rs`); the comment there says risky calls still fall
back to the stdio permission prompt, and the bridge's `approval_dispatch.rs`
routes such requests to the browser, but in operation no approval card is
shown. Establish which is true under auto mode. If no card is ever shown, the
refusal protects nothing and only blocks scripts from those tools: decide
what, if anything, gates them for a script, and drop the `requires_approval`
reason. Deferred until it blocks someone.

## `gmail-attachment-real-bridge-run`

`GmailAttachment`'s answer to a conversation is tested at the bridge level: the hook path answers `{"result","message_id","attachments"}` with no blob id. No test runs it through a real bridge, in the manner of `blob_conversation_e2e.rs`, to the bytes on disk. Done = a real-bridge run in which a conversation calls `GmailAttachment` and `brenn-tool save` of the attachment it was handed writes the stub's decoded bytes.

## `gmail-filters-tier-3`

Gmail filter tools (`GmailFilters`, `GmailFilterCreate`, `GmailFilterDelete`,
on the `gmail.settings.basic` scope) were planned as the last tier of the
Google Workspace tools and never built. Build them only if a Google-mail
user still needs them: the household has largely moved to Fastmail, and a
Fastmail filter tool, if any, is built out of tree. Done is the three tools
and their scope set as a sixth component beside
`brenn-wasm/components/google-gmail-*`, on `brenn-google-workspace`, or this
entry removed because nobody needs them.

## `security-made-private-conversation-still-open-to-attached-user`

When the owner of a shared conversation of a `multiuser` agent makes it private,
only the browser removes the other users: `frontend/src/components/app.ts`
answers `PrivacyChanged` with a new conversation. The backend leaves their
connections attached. A client that ignores the message goes on receiving the
conversation, and can send messages, stop turns and answer approval requests,
because `resolve_bridge` (`brenn-server/src/routes/ws/messaging.rs`) checks access
only when no process runs, and the other handlers look the process up by the
connection's current conversation. If the process ends and is started again, the
connection is attached again without a check
(`brenn-server/src/routes/ws/event_loop.rs`, `BridgeSpawned`). Found by reading
the code, not reproduced.

Reacting to the broadcast is not enough: a connection drops broadcasts while a
history reload is pending or after it has lagged, and a message can arrive before
the broadcast is read. Needs a design: where access is asked again, and what the
removed user is left with. With `single_instance`, a user may watch another
user's private conversation, so there he could become a viewer instead.

Done = from the moment a conversation is private, a connection of another user
gets nothing more of it and cannot act on it, except as the design allows for
`single_instance`, with tests for a client that ignores `PrivacyChanged`, for one
whose broadcast was dropped, and for a process that is started again. The comment
is in `handle_set_conversation_privacy`.

## `security-posture-approval-gate-vs-auto-mode`

`docs/security-posture.md` §7.3 ("The approval gate — the central invariant")
says every privileged action is authorised by an operator auto-approve rule
or explicit human approval, and its threat list rates a bypass of that gate
critical. Brenn spawns Claude Code with `--permission-mode auto`
(`build_cc_args` in `brenn-cc/src/session/mod.rs`), whose classifier approves
calls no operator rule named, and in operation no approval card is shown. The
posture text, the comment at the spawn site (which says risky calls still
reach Brenn's approval UI) and the running system do not agree. Decide which
§7.3 invariants hold under auto mode and rewrite the section and the threat
entry to match; correct the spawn-site comment in the same change.

## `api-request-read-limit-vs-bus-cap`

`api-request`'s default read limit (`DEFAULT_MAX_RESPONSE_BYTES`, 256 KiB) and
the bus default (`[messaging] max_body_bytes`, 64 KiB) contradict each other:
an answer between them is carried to the caller only as the executor's
`internal` substitution. Decide whether config check refuses a
`max_response_bytes` that cannot fit the bus cap after escaping and the
envelope (which refuses every config at today's defaults), or the provider
default drops to fit the bus default, or the limits are documented as
independent; then make `MAX_RESPONSE_BYTES_CEILING`'s compile-time tie to
`MAX_ASYNC_RESULT_BYTES` (`brenn-tool-registry/src/descriptor.rs`) say which
cap it means. Escaping is not a fixed half-again: a JSON answer whose text is
dense in `"` or `\` (sender-written mail headers, for one) serializes to about
twice its length, so at a `max_body_bytes` of half again the read limit such a
read is refused on the bus cap at about three quarters of the read limit.
The tools treat that refusal as they treat a cut (the Google Workspace
components' `Unreadable`): a per-message search read is named unreadable, a message or
thread is read again narrower, and any other read fails naming why. What
stays open here is the configuration question above; a sender who fills
`From` or `Subject` is unreadable through the tools under any pair, which the
operator guide states.

## `api-request-transfer-time-bound`

`api-request` bounds a whole request, bodies included, at `API_TIMEOUT` (60 s), whatever the size of an attachment it sends or receives: a 64 MiB blob needs about 9 Mbit/s. `PROVIDED_TOOL_CEILING` (240 s) and the provider kit's `NESTED_WORST_CASE_MS` are sized on that timeout, inside the 300 s hook and CLI windows. Decide whether a transfer by attachment gets a bound that grows with its size, and what then happens to the ceiling and the kit's constants. Done = a transfer of `max_blob_bytes` at a stated minimum rate completes, with the ceilings re-derived and a test; or `docs/config-dsl.md` records the 60 s bound as the contract.

## `errhandling-gmail-403-always-denied-with-scope-hint`

The Google Workspace components answer every Google HTTP 403 `denied` with
a sentence pointing at `oauth-connect` (`google_error` in
`brenn-google-workspace`). Gmail also answers 403
for usage limits (`userRateLimitExceeded`, `rateLimitExceeded`,
`dailyLimitExceeded` — transient, like 429, which is answered `internal`) and
for an API not enabled in the operator's Cloud project (`SERVICE_DISABLED` /
`accessNotConfigured` — an operator setup fault). Google names the case in
`error.errors[].reason` and in an `ErrorInfo` entry of `error.details[]`. Once
live 403 bodies have been captured (the guide's acceptance walk-through),
decide whether `google_error` reads that reason — scope reasons `denied` with
the hint, quota and service reasons `internal`, and which branch wins when the
field is absent — or the mapping stays unconditional and the guide's "when a
step fails" paragraph names the quota and "has not been used in project"
messages as not scope problems. Calendar answers 403 the same way for the
Calendar API not enabled; the hint names the Calendar read scope.

## `errhandling-gmail-4xx-on-fixed-request-blamed-on-caller`

The Google Workspace components answer every Google 400 and 404
`invalid_args` (`google_error` in `brenn-google-workspace`), including on requests whose path and `fields` mask are
constants and carry nothing from the caller: `GmailLabels` without `id`, and
the mask on `labels.get`. A refused mask or a moved path there is the
wrapper's or Google's fault, but reaches the model and the invocation log as
caller error. Decide the rule across the Gmail tools — a per-step declaration
of which statuses the caller's input can cause, or a coarser rule such as 404
the caller's and 400 the wrapper's unless the step carries `q` or `page` — and
apply it to every step. Calendar's steps carry caller input in `from`, `to`,
`q`, `page`, `calendar`, `id` and `calendars`; `CalendarList` carries only
`page`.

## `reuse-host-args-cap-copied-per-component-test`

The provider components' tests each copy the host's nested-args cap
(`brenn_wasm::PROCESSOR_MAX_TOOL_ARGS_BYTES`, 64 KiB) to prove their widest
call fits: the Google Workspace tools share one copy, `HOST_ARGS_CAP_BYTES`
in `brenn-google-workspace`'s `args` module, and `google-maps-tools` writes a
literal `< 64 * 1024` in its `logic.rs` tests (strict, where the host refuses
only `>`). Nothing ties
either copy to the host's constant, so a changed cap leaves every widest-call
test passing against the old number. Decide where the one copy lives (the
kit's `testutil` is the natural home, serializing the `ApiCall` as
`call_async_for` does and asserting `<=`) and what pins it to the host's
constant, as `brenn-tool-registry/src/descriptor.rs` const-asserts its own
copy; no host crate depends on `brenn-provider-kit` today, so the pin needs a
new dependency edge or another tie. Then replace both copies.

## `provider-split-granularity`

Decision 13 (`02-core--provider-and-location-rework/decisions.md`, the owner's transcribed ruling) says "separate tools are separate providers". Cycle 4 of `oauth-and-google-followup` read it as one provider per Google scope set — five components for the thirteen Workspace tools, Gmail compose and organize each a one-tool component — rather than one per tool (thirteen crates, specs, tests, instances and store files; `GmailSearch`/`GmailRead`/`GmailThread` share most of their code). The same cycle left `google-maps-tools` whole: six read tools on one API key, four of which chain two hosts in one request (`Weather` geocodes then calls weather; `PlacesSearch` and `SearchAlongRoute` likewise), Σ 18, so a per-host cut would put one tool's steps in two components. Owner to rule: (a) leave both as cycle 4 shipped; (b) split Workspace further, per tool; (c) split Maps by host or by tool. (b) and (c) are each a mechanical repeat of cycle 4's registration checklist; (a) costs nothing.

## `security-host-paths-follow-agent-symlinks`

Brenn's host process creates, writes and deletes under trees the agent's
container can rewrite, and follows any symlink the agent plants there. The
container home is a read-write bind mount, so the agent can replace
`~/.config/brenn/<slug>` (or the `secrets` directory under it, or
`attachments/` in a repo working tree) with a symlink to any host path. The
next secret upload then creates `secrets/`, chmods it 0700 and writes the
upload under that host path; an ordinary upload does the same through
`attachments/`, `write_virtual_tools_file` writes through a planted
`virtual-tools.json` symlink at startup, and a config reload that changes an
agent's tool list stages `virtual-tools.json.next` through a planted symlink
there and then renames that symlink onto `virtual-tools.json`. The orphan sweep lists `secrets/` and
`attachments/` through the same symlinks and deletes the unreferenced
`<uuid>_<name>` files older than 24 h that it finds at the target. Config
resolution's `create_dir_all` on the state directory follows a symlinked
ancestor and creates directories at the target; the canonical check after it
panics on a redirect into the working directory or a repo mount, but not on
one to any other host path. This is a finding under
`docs/security-posture.md` §7.4, not a tidy-up. The worst case is the two
virtual-tools writes: through a planted `virtual-tools.json` symlink at
startup, or a planted `virtual-tools.json.next` symlink on a reload while the
agent runs, Brenn overwrites any host file its own uid can write; the two
upload sinks create a new file with an
unguessable name in a directory the agent chose. The final-component part of
that worst case does not depend on the mechanism below and is tracked
separately as
`quality-virtual-tools-final-symlink-left-open-though-local-fix-exists`.
`ensure_secrets_dir` refuses a symlink at the last component only.
`docs/security-posture.md` §7.4 asks for these sinks to be confined to their
sanctioned root. Closing this means choosing a mechanism for every host-side
filesystem operation under an agent-writable tree — `openat2` with
`RESOLVE_BENEATH | RESOLVE_NO_SYMLINKS` from an fd on the operator-configured
root, or an `O_NOFOLLOW | O_DIRECTORY` walk with
`fchmod`/`openat`/`unlinkat`/`renameat` relative to the directory fd — and the
crate that provides it, then applying it to every such operation.

Known code sites (`TODO(security-host-paths-follow-agent-symlinks)`), not an
exhaustive list — any other host-side path operation under the container home
or a repo mount is in scope: `brenn-server/src/routes/upload.rs`, at
`ensure_secrets_dir`, at the `attachments/` branch of the upload directory
selection in the upload handler, and at `sweep_orphans` (delete);
`brenn-server/src/active_bridge/cc_spawn_config.rs`, at
`write_virtual_tools_file`; `brenn-bootstrap/src/reload/driver.rs`, at
`stage_virtual_tools`; `brenn-lib/src/config/resolve.rs`, at the
`create_dir_all` of the per-app state directory.

Done = no host-side write, delete or directory creation under the container
home or a repo mount follows a symlink out of its sanctioned root, with a test
that plants one in an ancestor.

## `security-key-file-not-checked-disjoint-from-agent-visible-paths`

Operator-placed secret files are checked for mode only, never for placement.
An `api_key_provider`'s `key_file` (`brenn-lib/src/config/api_key_provider.rs`,
`resolve_provider`) is a complete bearer credential billed to the operator, yet
nothing refuses one that sits inside an app's `working_dir`, `state_dir`, repo
mount, container home, an `extra_mounts` host side or `repo_sync.repo_dir`,
where the agent can read it and use it outside `api-request`'s ACL and rate
limit. Only `server.vault_dir` is checked against those roots, at boot
(`assert_vault_disjoint_from_apps`) and on reload (`reload/driver.rs`). The
same gap holds for `oauth_provider`'s `client_secret_file`, the webhook
`secret_file`s and the Claude profile token files.

Deciding it is a posture question: which operator-placed file kinds are held
outside every agent-visible root, whether the check runs on reload as the
vault's does, and what `docs/security-posture.md` promises about it. The
existing `vault_roots` and the canonicalised file-inside-root relation of
`assert_vault_disjoint` are the machinery a check would reuse, with the label
and message generalised beyond `server.vault_dir`.

Done = every file kind the posture covers is refused at boot and on reload when
it lies inside an agent-visible root, with a test per kind.

## `quality-e2e-fixture-roots-hand-synced-in-five-places`

Every e2e fixture's spec directory is listed by hand in five places: the
`Makefile`'s `E2E_TARGETS` and `e2e-mounts` recipe, `shipped_module_roots` in
`brenn-lib/src/config/test_fixtures.rs` (the roots `make check` compiles
`brenn.e2e.brenn` against), and the test `data` of `brenn-lib/BUILD.bazel` and
`brenn-bootstrap/BUILD.bazel`. Nothing checks that they agree. A mismatch
shows only under `make e2e`, as a server that does not boot, or under
`make check`, as a module that does not resolve. Choose one source: a
checked-in mount-spec file that the `Makefile` reads and `shipped_module_roots`
parses, or a `brenn-lib` test that compares the `Makefile`'s `modules:` paths
with `shipped_module_roots("brenn.e2e.brenn")`. The second means maintaining a
`Makefile` parser in a Rust test. Then delete the "move them together" comments.

## `quality-virtual-tools-final-symlink-left-open-though-local-fix-exists`

`write_virtual_tools_file` writes `<state_dir>/virtual-tools.json` with
`std::fs::write`, which follows a symlink the agent plants at the file itself
and truncates whatever host file it points to. That final-component case needs
no confinement mechanism: write the JSON to a temp name in the state directory
opened with `create_new` (the pattern `write_new_file` in
`brenn-server/src/routes/upload.rs` already uses), then `rename` it onto
`virtual-tools.json`, which replaces a planted symlink instead of following
it. A config reload's prepare step has the same bug at its staging file:
`stage_virtual_tools` writes `<state_dir>/virtual-tools.json.next` with
`std::fs::write`, so a symlink the agent plants there has its target
truncated and overwritten; commit then renames the symlink itself onto
`virtual-tools.json`, and a refused reload only unlinks it. The same fix
applies: remove any leftover `.next` with `remove_file` (which unlinks a
symlink rather than following it) and open the staged file with `create_new`.
A redirected ancestor still places the file in a directory the agent chose
and replaces any `virtual-tools.json` there; that part stays with
`security-host-paths-follow-agent-symlinks`.

Code sites (`TODO(quality-virtual-tools-final-symlink-left-open-though-local-fix-exists)`):
`brenn-server/src/active_bridge/cc_spawn_config.rs`, at
`write_virtual_tools_file`; `brenn-bootstrap/src/reload/driver.rs`, at
`stage_virtual_tools`.

Done = neither the startup write of `virtual-tools.json` nor the reload's
staging of `virtual-tools.json.next` follows a symlink planted at its own
path, with a test for each that plants one and asserts its target is
untouched.

## `brenn-tool-version`

`brenn-tool --version` reports `0.0.0`: clap's `version` reads
`CARGO_PKG_VERSION`, and `brenn-tool/BUILD.bazel` sets no `version`, so
rules_rust leaves it at the default. `brennfmt --version` reports the crate
version (`0.1.0`, the `version` attribute in `brenn-dsl/BUILD.bazel`), which
does not move between releases. The server carries a stamped `build_id` and
releases carry a `VERSION` file; whether the Brenn CLIs should report the
release's build id or drop the flag is a user-visible change to both and needs
deciding once for both.

Code sites (`TODO(brenn-tool-version)`): `brenn-tool/src/main.rs`, at the
`#[command(...)]` attribute; `brenn-dsl/BUILD.bazel`, at the `brennfmt`
target's `version`.

Done = `brenn-tool --version` and `brennfmt --version` report the release's
build id, or the flag is gone from both.

## `test-blobs-unavailable-never-raised-from-binding`

No test makes a `brenn_bus` call raise `BlobsUnavailable`, the exception a
caller catches to tell a host with no blob store. The blocking crate's tests
hold that a doorless attachment answers `CallError::NoBlobDoor` with nothing
sent; the binding's one-line mapping of it to the exception is checked by no
test. Neither route in the tree reaches it: the real `brenn serve` the
binding's server test starts always opens a blob store, so its `Welcome`
always carries a door, and the python crate's Rust test runs with no
interpreter, so it cannot build a Python exception. Covering it needs one of
a scripted attach server the binding's tests can dial, a host configuration
with no blob store, or an interpreter in the Rust test's build; which one is
a choice about the binding's test fixtures.

Code site (`TODO(test-blobs-unavailable-never-raised-from-binding)`):
`attach/python/src/errors.rs`, at the `NoBlobDoor` arm of `call`.

Done = a test makes an upload, an open and a publish naming attachments
against a doorless attachment raise `BlobsUnavailable`.

## `test-downstream-llvm-pins-unguarded`

`//bazel/toolchain/tests:host_libs_check_test` checks that the hermetic LLVM
distribution brenn pins loads nothing from the host beyond libz, libstdc++,
libgcc_s and glibc. Every module that registers its own copy of the
`llvm_toolchain` block runs no such check: the in-tree
`examples/component/MODULE.bazel`, the dependent component repositories, and
any out-of-tree component repository built from the example. Their
`llvm_version` comment asks for a manual `readelf -d` when they bump ahead of
brenn. A divergent bump that brings back a host library (as LLVM 22's `lld`
did with `libxml2.so.2`) shows up only as a loader error in that repository's
CI.

The shape needs deciding: brenn exports the check (a loadable macro plus the
script, parameterised on the caller's toolchain repository) so that dependents
instantiate it, or each dependent carries its own copy. Exporting it makes the
check part of the authoring kit that out-of-tree components consume, and the
dependents can only load it after their brenn `git_override` pin moves to a
commit that has it.

Code site (`TODO(test-downstream-llvm-pins-unguarded)`):
`bazel/toolchain/tests/BUILD.bazel`, above the test.

Done = every module that registers this toolchain block runs the host-library
check against its own pinned distribution, and the manual-`readelf` sentence
is gone from their `llvm_version` comments.

## `test-missing-codec-encode-failure-loss-path`

A `StateCodec::encode` that refuses a value is answered by the component's
`StateLoss` in `RetainedState::store_or_report`: under `FailActivation` the
activation fails with "retained state on port … failed to encode", under
`Recover` the error is logged and the activation succeeds with nothing
stored. That is the intended behaviour, and the rustdoc of
`StateCodec::encode` and of `StateLoss` states it: an encode refusal depends
on the value, as an over-size state does, so a later activation with a
different value can succeed, and the `Json` codec's serialize error took the
same path before `StateCodec` existed. Only a store the host refuses for a
reason no value can repair (`TextOnlyChannel`, `InvalidBody`) fails the
activation under either answer.

No test makes a codec refuse to encode: `processor-sdk-bytes-test`'s codec
refuses only on decode, and no fixture's JSON state can fail to serialize.
The test needs a refusing codec in a real component, and
`processor-sdk-bytes-test` is the documented worked example of a byte
codec: a value its codec refuses only to be tested would make it a worse
one to copy, so where the refusing codec lives is to be settled with the
test.

Code site (`TODO(test-missing-codec-encode-failure-loss-path)`):
`brenn-wasm/components/guest/src/lib.rs`, `RetainedState::store_or_report`.

Done = a test drives a real component's codec refusal to encode under both
`StateLoss` answers.

## `test-selinux-positive-paths-silently-skip`

The SELinux labelling tests that need a kernel accepting a context
(`brenn-lib/src/selinux.rs`, the labelled `ToolSocket` test, the boot probe's
usable-context test) return early, with one stderr line, wherever
`/sys/fs/selinux/enforce` is unreadable, and are then reported as passed. They
run only where `make check` runs on an SELinux host; public CI is
`ubuntu-latest` and has none. A labelling, clear-on-panic or probe-cleanup
regression merged through public CI alone goes untested. Closing this needs a
CI lane with SELinux enforcing, which is a project infrastructure decision, and
in that lane a switch that turns the skip into a failure.

Code sites (`TODO(test-selinux-positive-paths-silently-skip)`):
`brenn-lib/src/selinux.rs`, at `test_context`.

Done = an SELinux-enforcing lane runs these tests, and a skip there fails.

## `test-spawn-new-unreachable-in-test-build`

`ActiveBridge::spawn_new` is the function every ordinary wake of a conversation
goes through, and nothing it does is tested. It is compiled out of reach of
the test build: it is marked dead code there, its one caller
(`spawn_and_register_bridge` in `brenn-server/src/state.rs`) and the export of
`SpawnContext` are `#[cfg(not(test))]`, and tests build a bridge with
`inject_for_test` instead. The program it starts is fixed in `brenn-cc` —
`claude`, or `podman` for a containerised app — and the one override, the
`program_override` of `CcSession::spawn_inner`, is private to that crate.

A test of it needs `spawn_new` and `SpawnContext` compiled and reachable in
`brenn-server`'s test build; a way for `brenn-server` to replace the spawned
program, which is a test seam on the process spawn across the two crates and
whose shape is to be settled with the test; a stub program that answers the
init handshake; and a fixture that fills every field of `SpawnContext`.

One thing is known to rest on it today. A conversation that starts with an
empty context has its read record cleared — the record of the messages whose
attachments it may name — by `SessionStart::begin`. The compiler holds that
`spawn_new` makes that call and unit tests hold what the call does; nothing
holds what `spawn_new` passes it. `begin` takes an optional `Messenger`,
because a server with no messaging configured has none, so a call given no
`Messenger`, or another conversation's id, compiles, leaves this
conversation's record as it was and fails no test. The conversation then
keeps the record of its previous context and the host admits a name from it;
the message is one the host did hand this conversation, and it must still be
retained on a channel its app may read. The clear therefore holds only while
`spawn_new` hands `begin` the bridge's `Messenger` and its own conversation
id. The profile swap makes the same call, and its tests run it.

The same holds for the context facts of an agent with `context_handoff`.
Unit tests hold what `due_at_start` answers, and the profile swap's use of it is
tested. If `spawn_new` gave it another session id than the one it resumes, or
dropped the answer, every wake would send the facts again, or a new session
would start without them, and no test would fail. `spawn_new` also has to take
the block from `AppConfig::context_handoff_for` with its own conversation id. If
it took the agent's block as configured, all conversations would share one file
with `{conversation}` in its name, and every handoff would be refused.

Code site (`TODO(test-spawn-new-unreachable-in-test-build)`):
`brenn-server/src/active_bridge/bridge.rs`, at the `SessionStart::begin` call
in `spawn_new`.

Done = a test runs `spawn_new` against a stub program, and fails when the
`SessionStart::begin` call there is given no `Messenger` or another
conversation's id, and when the first message to a session that lacks the
context facts goes without them, or one to a session that has them carries them,
and when the facts file is not the one of the conversation.

## `harness-flush-on-err`

The page kernel buffers an activation's port calls and discards the whole
buffer when the activation returns `Err` (`surface/kernel/src/publish_buffer.rs`,
`flush.rs`); the backend host buffers and drains on `Ok` the same way.
`surface/page-harness` records every `publish`, `publish_with_urgency` and
`publish_deferred` into `published`/`parked` at call time and never discards
them. It already applies the discard rule to the one channel it simulates — the
retained `io state` port (`RetainedState`) — so the rule is wanted; it is just
not applied to anything else.

What it costs an out-of-tree author: a test of "this kind parked, then refused,
and the park was dropped" cannot be written against the harness, because the
harness reports the park as kept. A test that drives a refusal through
`Harness::call` is safe — `call` panics on `Err` before any park assertion — so
the gap is the negative case only.

The fix is not "empty the vectors on `Err`". `brenn-host-conformance`'s
surface adapter (`src/tests/surface.rs`, `replay`) deliberately replays the
harness's recorded calls into a real `PublishBuffer` whatever the outcome, so
the real kernel does the discard and charges the budget; discarding in the
harness first would weaken that proof. The harness needs to distinguish
*attempted* effects (what the conformance replay wants) from *committed* ones
(what an author asserts on), and expose both.

`brenn-wasm/components/processor-transplant` already parks and then fails, so
it is the fixture for the harness test.

Done = an author can assert on the effects a failed activation's buffer would
commit (none) and still see what it attempted, and the conformance replay keeps
replaying attempted effects.

Code sites (`TODO(harness-flush-on-err)`):
`surface/page-harness/src/lib.rs`, at `impl ports::Host for Page`.

## `ceiling-tool-resources`

A ceiling's `tools` word is all-or-nothing. A `principal` holding it caps *that
the stamp beneath may reach the tool registry* and nothing about which tools or
which resources, so a consumer stamped under it may write
`tool git-repo-commit-and-push { allow { repo = "life"; } }` and the ceiling has
no word to say otherwise (`check_fit`, `brenn-dsl/src/derive.rs`). That was
tolerable while every stamp's author was the operator. It is not once a
config-carrying mount's author is an agent: the ceiling is the whole boundary
there, and this is the one hole in it the slice knowingly left.

Give a ceiling `tool <name> { allow … }` lines of its own, bounding what a stamp
beneath it may write, on the same subsumption terms the reach entries use.

Done when `check_fit` refuses a `tool` grant — name or `allow` resource — that
the ceiling's own `tool` lines do not subsume, and prod's
`assistant-automations` principal can be given `tools` without widening it past
the tools the operator names.

## `stale-package-record-withheld`

A `brenn:processor` package whose `package.json` `v` this host does not read is
a boot panic (`brenn-lib/src/wasm_package.rs`, the `record.v == RECORD_VERSION`
assert). For a package under **brenn's own mount** that is right: the binary and
its packages travel in one tarball and are installed as a sync, so a mismatch is
a broken install. For a package under a **bundle mount** it is the wrong loud
failure — the bundle was correct when it was built and will be correct when it
is rebuilt, and a host that cannot start until every third party has shipped is
not deployable.

The surface record already does the right thing: a stale kind under a bundle
mount is withheld, alerted, and picked up at the reload after the bundle's
re-release. Give the backend record the same policy: the package's consumers are
not started, the alert names it, and the reload after the re-release starts
them.

Done when a boot over a bundle mount holding a stale record starts every other
consumer, alerts once per withheld package, and a reload after the bundle is
replaced starts its consumers without a restart.

## `library-module-body-gate`

`library_module_test` (`bazel/wasm/defs.bzl`) compiles a one-line root document
`use @<name>::*;` against the module's own directory. That proves the module
parses and that its **top-level** statements satisfy the packaged subset — a
top-level channel, an instance, a principal. It proves nothing about an
assembly's body: a body is resolved only when something stamps it
(`expand_assemblies`), and a root that stamps nothing never expands one.

So the class of error the depth-name work introduced is invisible to the gate —
`retain_depth` naming a `String` parameter, an undeclared constant, or a
`Channel` parameter inside an assembly the module declares. The first reader of
it is a deployment's `config-check`, or its boot.

Closing it is a choice between two shapes, which is why it is an entry and not
a patch: the macro grows a required `stamps` argument of one-line `new`
statements (a build-API change every out-of-tree `component_bundle` sees), or
`dsl_cli check` grows a mode that expands every declared assembly once with
defaults and refuses a required parameter that has none (a CLI vocabulary
addition, and a rule about which library modules are gateable at all). Either
way `docs/component-packages.md`'s *Library modules* and the macro's docstring
stop having to state the limit — for this class. `config-fit-test-lowers` is the
sibling gap and the larger one: none of the three fit gates lowers, so no
lowering-only refusal reaches any of them, whether or not a body was expanded.
Closing this entry alone does not make the gates complete.

## `dsl-diagnostic-untrusted-text`

Author-controlled text from a document — a packaged `.brenn` is adversarial
input (`docs/security-posture.md`) — reaches rendered DSL diagnostics and boot
panics unescaped wherever a refusal interpolates it with `Display`: names,
addresses, `mcp_name`s, schema text. Examples are the address refusal in
`brenn-dsl/src/resolve.rs` (``address `{text}` names no scheme``) and echo sites
in `brenn-dsl/src/derive.rs`. A newline or terminal escape in that text can
forge a `file:line:col:` line, the `config-check` `ok document_sha256=` line, or
a journal panic line. Some sites already quote with `Debug` (`input_schema`
property keys, `mcp_name` shape refusals); the rest do not.

The work is to choose one sanitising boundary for DSL diagnostics — at
`Diagnostic` construction, in `Diagnostic::render` / `render_all`, or per site
by convention with a check — decide how it treats the multi-line `related`
notes `render` itself emits, decide whether the boot-panic paths that format
diagnostics share it, and then apply it to every echo site.

Code site (`TODO(dsl-diagnostic-untrusted-text)`): brenn-dsl/src/diag.rs,
`Diagnostic::render`.

## `dsl-fmt-orphan-terminator`

A document whose first item is a section (`tool alice;` at byte 0, no header
comment) formats with a leading space on line 1. The cause is `rule section`'s
rule-wide `ws_allowed: nbsp` in `brenn.fltkfmt`, which also fills the gap before
the kindword when nothing precedes it. Layout only; the output is its own fixed
point.

The same rule-wide `nbsp` is the only separator in the trailing gap of a section
with neither body nor `;`, so the fix cannot just remove it: spacing the name
alone (`before name { nbsp; }`) leaves every existing golden byte-identical yet
renders `tool alice tool bob;` as `tool alicetool bob;` and
`tool x abi = processor;` as `tool xabi = processor;` — a different document,
or an unparseable one. The existing goldens are therefore not an adequate oracle
for a spec change on this rule; the `leading-section` pair now pins the trailing
gap, and a candidate is measured against that pair plus a headerless
first-section document.

Done = a headerless document's first section renders at column 0, the
`leading-section` pair's trailing-gap shapes stay two sections each, and
`leading-section.brenn` opens with a section instead of its header comment.

Code site (`TODO(dsl-fmt-orphan-terminator)`): brenn-dsl/grammar/brenn.fltkfmt,
`rule section`.


## `config-syntax-in-operator-messages`

Boot panics, tool errors and config doc comments still spell config concepts in
TOML table notation — `[[remote]]`, `[[app]]`, `[[surface]]`,
`[[app.acl.mqtt_subscribe]]`, `[[wasm_consumer.output]]` — a syntax that no
longer has a spelling now that documents are the only front end. An operator who
trips `config: duplicate [[remote]] slug ...` is sent looking for a table that
cannot exist, and `grep '\[\[app\]\]'` over their config finds nothing. The
doc comments have the same effect on the next maintainer, and because they are
the only description of these fields' authoring shape, they keep minting new
`[[...]]`-worded prose by imitation.

The `[[wasm_consumer.tool_grant]]` and `[[wasm_consumer.mqtt_output]]` mentions
are in scope like the rest, and now name concepts that do have a spelling — a
`tool` statement and a `client` matcher tail. The `[[connection]]` mentions are
not: that arm is gone, and the sites that named it were rewritten to speak of
links when it was replaced.

Roughly 750 sites across `brenn-lib`, `brenn-messaging-boot`, `brenn-server`,
`brenn-bootstrap` and `brenn-wasm` — about 330 in string literals (the
operator-visible half) and 420 in comments. It is not a sed: each site needs the
DSL spelling of the concept it names, several panic strings are asserted on by
substring in `surface_tests.rs` / `auto_tests.rs` / the boot suites, and
half-migrating is worse than either end state because a reader cannot then tell
which mentions are stale and which are load-bearing. A grep gate — `[[` inside a
string literal or doc line under the config, messaging, webhook, mqtt and access
modules — is what keeps it from regrowing. A gate rather than shared code,
because a string literal shares nothing with the DSL grammar; where the gate
lives is still to decide.

Done = no config concept is named in table notation in a string an operator or an
agent can see, the raw-struct field docs name the DSL spelling, and a check fails
when a new one appears.

Code sites (`TODO(config-syntax-in-operator-messages)`):
`brenn-lib/src/access/raw.rs` at the matcher field docs;
`brenn-lib/src/messaging/remote.rs` at the remote validation panics;
`brenn-messaging-boot/src/surfaces.rs` at the surface binding validators.


## `test-server-teardown-wait`

The `TestServer` drop check (`brenn-server/src/test_support/http.rs`) fails a
test only for a panic that has already run on the test thread. On the surface
route the terminal `disconnected` stamp
(`brenn-server/src/routes/surface.rs`) is written after the client has seen
the socket close, and its boot-invariant panics run with it. The surface WS
suites (`brenn-server/src/routes/surface/conformance_tests.rs`,
`brenn-bootstrap/src/surface_ws_tests.rs`) end on that close, so a stamp
panic is red or green depending on whether tokio polled it before the rig
dropped.

Each test in those suites that attaches a surface session must wait, before
its rig drops, on `AttachRegistry::is_quiet(slug)` — the drain ticket the
route takes around the session, released after the stamp. No timer or settle
loop in test support. (The remote route has no post-close panic: it writes no
stamp, and the writer's own panics run before the socket closes, so the drop
check already counts them. Nothing to wait on there.)

Done when: reintroduce the fixture bug `43d8f722` fixed (drop the status
channel declaration or the substrate grant injection from
`surface_harness_with_siblings` in
`brenn-server/src/routes/surface/test_fixtures.rs`) and every test in the two
suites above that attaches a surface session through that rig goes red on
every run, not some.

Code site (`TODO(test-server-teardown-wait)`):
`brenn-server/src/routes/surface/test_fixtures.rs` (`surface_harness_with_siblings`
doc comment).

---

## `plane-version-check`

Every control-plane body carries a `v` version field stamped with
`CONTROL_PLANE_VERSION`, but the consumers deserialize it and never read it, so
any `v` (0, 7, 255) is folded as current. When a v2 body arrives it is silently
misinterpreted under v1 semantics instead of dropped-and-reported. This spans
all planes (theme, takeover, link-state, surface-state, toast); the versioning
rule is a cross-plane contract decision, not a per-consumer patch.

Done when the planes uniformly either check `v == CONTROL_PLANE_VERSION`
(drop-and-warn on mismatch) or drop the field until versioning is enforced.

Code site (`TODO(plane-version-check)`):
`surface/wire/src/lib.rs`, the `CONTROL_PLANE_VERSION` const.

---

## `kernel-registration-gate-lifecycle`

The kernel's activation-registration gate (`KernelCore.registered`) only ever
grows: nothing clears it on unmount, error-card teardown, or binding removal,
and the kernel never calls `SurfaceHandle::deregister_activation`. Correct today
because an instance id is page-unique-forever — a layout change reloads the
page, and a failed instance is terminal. If an instance's element is ever torn
down and a fresh element for the same id remounts within one page life, the gate
rejects the remount as a duplicate while the core still holds the old detached
host's entry (whose `Publisher` dispatches can no longer bubble to
`#surface-root`).

Done when instance-death teardown clears the gate, clears the dying instance's
`KernelCore.activation_error_memo` entry, and calls `deregister_activation`,
distinguishing death (deregister + clear) from Phase-3 chrome reparent (preserve
delivery, never deregister). Wire it with the kernel-driven death path, which is
a later increment / Phase-3 concern.

Two further consumers of that death path. The sync seam is a second consumer of
the gate: a sync request is refused until the requesting instance's entry is
registered, so a remount the gate wrongly rejects loses its gestures as well as
its deliveries. The activation-failure memo is keyed by instance id the same
way: a remount inheriting its predecessor's entry has its first failure demoted
to `Debug` whenever the text matches, so it reaches neither the error channel
nor `counters.errors`.

Code site (`TODO(kernel-registration-gate-lifecycle)`):
`surface/kernel/src/logic.rs`, the `KernelCore.registered` field.

---

## `surface-single-publish-tightening`

A surface attachment still sends single `ClientFrame::Publish` frames under a
**component-instance attribution**: the kernel's error-report path attributes a
report to the component it is about (`SurfaceOutbound::report`,
`surface/kernel/src/outbound.rs`), so the sender sub-identity on the frame is a
component id even though the sender is the kernel. That is legitimate and
deliberate — the report draws down that component's budget, not its neighbours'
— so the server cannot simply reject a surface session's single `Publish` that
claims a component attribution, which is the tightening the gesture-activation
work went looking for once component-origin publishes all became batches.

What is true after that work: every *component-origin* publish leaves a surface
as a `PublishBatch`. Nothing on the server asserts it, so a future
component-origin single `Publish` would be admitted silently.

Done when the server can tell the kernel's own attributed traffic from a
component's — a distinguishing mark on the frame, or a per-attribution posture
in the attach profile — and rejects (+ logs, fail2ban posture) a surface
session's single `Publish` that is neither.

Code site (`TODO(surface-single-publish-tightening)`):
`attach/server/src/publish.rs`, `handle_publish`.

---

## `surface-kernel-tracing-has-no-sink`

The browser kernel installs no `tracing` subscriber, so every `tracing` event
in `surface/kernel` and `attach/client` is discarded on a page. Several are the
only record of a loss: a refused flush that outlived its outbox, a queued flush
that died with an outbox a document closed, the flushes discarded from a
terminal instance, the peer's failure to replay to the resume point. Decide
which of them a page should surface and where — a console sink with a level
floor, or kernel events for the ones an operator acts on — and build it. Done =
each `tracing` event at `warn` or above in the kernel either reaches the
console or the error channel on a page or is removed, with a test of one. Code
site (`TODO(surface-kernel-tracing-has-no-sink)`): `start` in
`surface/kernel/src/entry.rs`.

## `surface-upload-pacing`

A surface page hands a whole blob's upload to the browser's socket in one
stretch: the attach transport exposes no send-side flow information, so
everything the page sends after an upload starts waits behind it, up to the
page's largest blob, and a create the server refuses does not stop the bytes
already queued. Pace the upload against the socket's buffered amount so the
page's other traffic interleaves and a refused upload stops. Done = with an
upload of the largest blob in progress, a plain publish from another instance
reaches the peer before the upload's last chunk, in the page rig;
`docs/message-bus.md` §2.1.4 states the new cost.

## `surface-wasm-test-in-ci`

The browser-side wasm test suites — wasm-bindgen-test, real browser — now have
**no runner at all**. `make surface-wasm-test` drove them out of band until the
cargo teardown removed it, and no Bazel rule runs a wasm-bindgen-test binary.
Nor are they compiled by any gate: each crate's `_test` target is host-only and
cfgs the browser half out, and the wasm32 clippy lane over `//surface/...`
builds the `_module` shared library, which carries no `cfg(test)`. So a suite
can go red — or stop compiling — on an ordinary edit to the code it covers, and
nothing says so; that has already happened once, to the kernel's publish-route
test, when a per-instance grant gate landed against a fixture that granted
nothing. And a suite that never runs answers no behavioral question — these are
the XSS-adjacent text-not-markup pins, the DOM seam, mount/unmount, port
dispatch, and the sync-call seam's remaining arms — the `brenn-activation-sync`
listener, a `dom` peer, the door's refusal answers — which no gate runs.

A node rig (`//frontend:vitest_page_rig`) now runs the production kernel
bundle with the production page glue and a transpiled kind against a
scripted attach peer under `make check`, and through it pins the publish
route, a refused publish, the deferred view, the activation crossing and
one sync call, for headless kinds, and the page's binary socket: every frame
is binary at attach v5 over a `WebSocket` stand-in, and non-text bodies are
delivered, published, parked and edited on a transportable channel declared
`non_text`. It runs node's WebAssembly engine with
stand-in browser globals: it does not compile or run the
`wasm-bindgen-test` suites, and it covers nothing that needs a real DOM —
the text-not-markup pins, the DOM capability host, mount and unmount stay
uncovered and are what this entry is still for.

Done when a gate runs them. Two things have to land, in order. First a Bazel
rule that drives `wasm-bindgen-test-runner` against a WebDriver browser — no
off-the-shelf rules_rust support exists, so this is real rule work, and it is
what makes a local run possible again too. Then the CI step, which is
**blocked on host provisioning and the ordering is load-bearing:** CI is a
persistent `runs-on: shell` host runner, not an image, and chromedriver has to
be installed on the runner box *first* (Fedora: `dnf install chromedriver`).
Landing the CI step before that turns main red on every push, which is also
the auto-deploy-to-staging path. The local gate must stay opt-in regardless:
contributors are not asked to install a browser driver.

Code site (`TODO(surface-wasm-test-in-ci)`): `surface/kernel/src/dom_host.rs`,
the browser suite over the live DOM capability host, which is the whole of what
the five migrated kinds render through and is compiled by nothing in CI. The
`calls` seam is the other one: `surface/kernel/src/entry.rs`'s
`brenn_processor_call` and `surface/kernel/src/sync_door.rs`'s `SyncDoor::call`
are wasm32-only compositions — each decision they make is pinned natively, and
the node rig runs their order for one admitted call between headless kinds; the
refusal arms and a `dom` peer are run by nothing. `brenn_blobs_publish` is a
third: the order of its checks is pinned natively in the buffer, and that it
hands the buffer the grant verdict the core gave, answers no grant refusal ahead
of the buffer's charge, and reports only a `not-permitted` answer is run by
nothing. `brenn_blobs_publish_parameterized` and `brenn_mqtt_port_publish` are
a fourth and a fifth: the buffer's checks of the parameters and the stated
options, the id's derivation from the principal, the instance and the seed,
the nesting of each refusal and the reading of a lifetime are pinned natively,
and that each export mints a fresh seed per call, pairs the two parameter
lists, hands the buffer the grant verdicts the core gave, answers the id of an
accepted publish and throws a refusal in the envelope the glue lifts is run by
nothing. `brenn_mqtt_port_outcome_port` is a sixth: the answer for a port
declared `on mqtt`, the contradiction for any other port and the grant gate
are pinned natively in the core, and the export's trap and report for an
instance without the `mqtt-port` grant are run by nothing. Their glue in
`frontend/src/surface.ts` — `publishParameterized` in the `blobs` imports,
`publish` and `outcomePort` in the `brenn:processor/mqtt-port` table — runs
under vitest against a stand-in kernel and against the real exports nowhere:
no kind the node rig runs imports either function.

---

## `surface-counters-host-testable`

The kernel's lifetime counters — the `DELIVERIES`/`PUBLISHES`/`ERRORS` scalars,
the `INSTANCE_COUNTERS` map, and `bump`/`bump_instance`/`read_counters` — live
in `surface/kernel/src/dom.rs`, which is `#[cfg(target_arch = "wasm32")]`. None
of them touches web-sys, but that placement puts every "this trigger moves that
column" assertion behind the browser runner `surface-wasm-test-in-ci` says does
not exist. It is not only unrun but uncompiled, so a rewritten counter test can
fail to build and nothing says so.

The consequence is sharpest for `counters.activation_failures`, whose *entire*
write path — the `CountActivationFailure` executor arm — is wasm-only: naming
the wrong column there, or dropping the arm from the match, ships green while
the status column reads zero forever.

Two ways out, and the choice is a layering decision rather than an edit: land
the wasm runner (`surface-wasm-test-in-ci`, blocked on runner provisioning), or
move the counters into a host-compilable module so the column-selection tests
run in the host sweep and only the DOM-touching cases stay behind the browser
gate. The second moves counter ownership out of the executor layer the kernel
currently pins it to.

Done = every "this trigger moves that column" assertion runs under `make check`.

Code sites (`TODO(surface-counters-host-testable)`):
`surface/kernel/src/dom.rs`, at the counter thread-locals.

---

## `config-check-offline-residue`

`brenn config-check` runs the whole messaging planner
(`brenn_messaging_boot::resolve_messaging_offline` calls `plan_messaging`), so
the directory it validates against holds every entry boot's holds and consumer
resolution decides its verdict. What is left is what the planner is not handed:

- **The host reads.** The document half of webhook resolution runs offline
  now; what does not is `resolve_webhook_endpoints`, which reads this host's
  key and token files and stats the directory each replay `store_path` lives
  in. The same holds for `[[mqtt_client]]`'s `password_file`
  and `ca_file`. A workstation holds none of them, so an unreadable or
  wrongly-permissioned secret, or a data directory only the deployment host
  has, is still boot's verdict alone.
- **Per-app mqtt subscription stamping.** The webhook stamps are resolved
  offline with the document half; the mqtt ones ride on `resolve_clients`,
  which is a secret read.
- **The tool substrate.** With no `ToolRegistry`, no request channels or result
  inboxes are minted, the `brenn:tools/` and `brenn:tool-results/` arms of the
  exact-tuning cross-check have no population to check against, and per-consumer
  `validate_grants` does not run. A config check would need the registry, which
  is built over live repo-sync state.
- **The per-instance import⊆grants assert** (`validate_surface_assets`) reads
  the built `.wasm` component trees. A config checker does not have them and
  should not grow a build. It is boot-and-CI-with-artifacts territory, listed
  here only so it is not re-litigated into this slug.

Every one is a *missed* refusal with boot authoritative, never a false one.

Done = on a machine holding no secrets, `brenn config-check` reaches every
verdict boot reaches that does not require reading a secret file or building a
component.

Code site (`TODO(config-check-offline-residue)`):
`brenn-messaging-boot/src/offline.rs`, on `resolve_messaging_offline`.

---

## `e2e-in-ci`

`make e2e` — the Playwright browser suite in `e2e/tests/` — is run by no gate:
not by `make check`, and not by `.github/workflows/ci.yml`. Only an operator running it
by hand answers anything, and four of its six specs sat red — a stale
component-element selector — for an unbounded span before anyone noticed. The
suite covers layout switching, malformed-layout last-good retention,
per-instance content isolation, reload/durable-snapshot restore, and the
surface byte path (a 0.2.0 kind's non-text bodies at rest on the page and over
the page's binary websocket); acceptance
decisions have already leaned on one of those specs while it was dead, which is
the specific harm an ungated suite does.

Done when a CI job runs `make e2e`. Blocked on two provisioning facts, and
the ordering is load-bearing the same way `surface-wasm-test-in-ci`'s is: CI is
a persistent `runs-on: shell` host whose extra tools are installed by workflow
steps, and Playwright's chromium is not one of them (`npx playwright install
chromium` plus its system libraries); and the target boots the built binary as
a real server on port 3100, so the runner needs that port free and must
tolerate a backgrounded server on a capacity-1 runner shared with every
project's deploys. Landing the CI step before both hold turns main red on
every push, which is also the auto-deploy-to-staging path.

Until then the operator-side trigger stands in for the gate: run `make e2e`
before tagging a release, and after any change under `surface/`. Also run it
before deploying a commit at or above the one that moved the page's wire to
attach v5: `e2e/tests/bar.spec.ts`, `e2e/tests/bytes.spec.ts` and
`e2e/tests/surface-reload.spec.ts` load surface pages and are the only tests
that run the page's binary websocket in a browser.

One of the two blockers is answered elsewhere, which narrows this one.
`brenn-component-demo` runs the same recipe — build the artifacts, mint an
invite, background a server, `npx playwright install --with-deps chromium`,
run the specs — as a gate on `.github/workflows/ci.yml`'s `ubuntu-latest`,
where the provisioning step is one line and the runner is a fresh VM per job.
So the provisioning half is a solved problem; what remains for brenn's own,
larger suite is the port and the capacity-1 shared runner, and whether this
repository's public CI is where it should run at all.

Part of this suite's charter: the browser-executed proof that a component whose
grants do not admit an import is actually refused in a live page. The refusal
itself is a boot-time host panic with per-instance host tests
(`surface/server/src/lib.rs`, `validate_surface_assets`); what only a browser can
show is that the refused instance never renders.

Code site (`TODO(e2e-in-ci)`): `Makefile`, the `e2e` target.

---

## `e2e-tag-scheme-tie`

`e2e/tests/echo-stub.ts` (`echoStubHost`, shared by every spec that drives an
echo-stub) locates a mounted component by the attributes the kernel stamps on its host element, `data-kind` and
`data-instance`, re-encoding in TypeScript a naming whose only home is
`mount_host` (`surface/kernel/src/dom.rs`). Nothing mechanical ties the two — a
comment is the whole link, and a comment does not break a build. That drift already
happened once and cost four specs a 20-second `toBeAttached` timeout each, with
no diagnosis beyond "it times out".

Selecting on something else does not fix it. Two elements carry
`data-instance="<instance>"` for a placed instance — chrome's layout `section`
and the kernel's wrapper `div` — and every selector that picks the right one
re-encodes some Rust-side literal (the attribute pair, or `wrapper_id`'s
`brenn-surface-wrapper-` prefix): one unlinked literal traded for another.

Done when a Rust-side change to the attribute scheme fails the TypeScript build
rather than a Playwright wait — the scheme emitted into a generated constant the
spec imports. Needs a design call first: the e2e/TS side deliberately has no
bundler and no `ts-rs` bridge, so who emits the constant, when it runs, and
which gate proves it current is a new seam rather than a local edit.

Code site (`TODO(e2e-tag-scheme-tie)`): `e2e/tests/echo-stub.ts`, `echoStubHost`.

---

## `chrome-no-layout-placeholder`

`StandardChrome(slug, layout)` takes its layout channel as an entity parameter,
and entity parameters carry no defaults (`brenn-dsl/src/resolve.rs`, "a `{}`
parameter names an entity, and a default is a literal"). So a page with no
layout publisher — the common shape for a simple page — declares a channel
nothing ever publishes to purely to fill the slot: three such declarations
across `brenn.dev.brenn` and `brenn.e2e.brenn`, and
`docs/component-packages.md` documents it as the expected practice, so every
downstream root inherits the ceremony.

Two ways out, and which one is a design call. The chrome module can own the
shape — a second small assembly that declares the placeholder itself and
delegates the rest — which costs either a duplicated chrome body or a
delegation form the DSL may not express; or the DSL admits an optional entity
parameter, which is a resolve-side change with reach well past this module. The
first adds packaged vocabulary out-of-tree authors then depend on, which is why
it is not a local edit.

Code site (`TODO(chrome-no-layout-placeholder)`): `config/specs/chrome.brenn`,
at `StandardChrome`'s `layout` parameter.

Done = a page with no layout publisher stamps one thing and declares no
placeholder channel.

## `surface-local-binding-joins-two-realms`

A `local:` address means two different things depending on who binds it. On a
surface binding the kernel mints a *page* ring from the binding itself; a
`channel` declaration at top level names a *server* ring only backend bindings
join. The two share a spelling and exchange no message, which is deliberate and
documented (`brenn-lib/src/messaging/config.rs`, `SurfaceComponentRaw`'s port
docs; `docs/message-bus.md` §2.1.1).

What is not deliberate is that a document may join them by handle. Handing a
declared server-realm `local:` channel to a surface binding — directly, or as
an entity argument the way `StandardChrome(slug, layout)` takes one — compiles,
plans, boots and reloads clean. Realm is consulted only for doctype keying, and
ACL derivation skips confined families outright, so nothing refuses it and
nothing warns. The page behaves as though the port were unbound; the operator
who later publishes onto the declared channel spends a session on a config that
is green everywhere and never moves the display. The in-tree placeholders were
written that way once and are now `ephemeral:`, so nothing in this repository
exhibits it — the hole is what an out-of-tree author walks into.

The joined document is wrong in a second way: a server-realm `local:`
declaration stating `non_text`, handed to a surface binding by handle, does
not make the page ring carry non-text bodies. The page ring's declaration is
the surface binding tail's alone, so the page refuses a non-text publish there
as `text-only-channel` while the declaration the operator wrote says
otherwise.

The DSL already refuses the mirror case: a literal address spelling a channel
the same authority root declares is refused as "one-spelling", because two
names for one thing is an error. Two names that are *not* one thing, joinable
by handle, is the same error inverted.

Refusal versus advisory is the design call, and it is not obvious: a refusal is
right on the merits but retires any out-of-tree document that already writes the
shape, and a surface binding to a *literal* `local:` address must stay legal —
it is the only way to reach the reserved planes — so the rule has to be about
the handle, not the scheme.

Code site (`TODO(surface-local-binding-joins-two-realms)`):
`brenn-dsl/src/derive.rs`, at the doctype key's realm switch, which is the one
place that already knows a surface `local:` address is realm-scoped.

Done = a surface binding whose channel is a handle naming a declared
server-realm `local:` channel is refused or advised at compile, naming both
sites, and the reserved-plane literals are unaffected.

## `chrome-stale-sections-on-shrink`

Chrome's `apply_layout` (wasm half) iterates only the *current* `instances`, and
`ChromeLayout.base_layout` is never re-validated when the roster changes. A
layout section (its `data-panel` slot + label header) created for an instance
that later leaves the roster keeps its stamps forever, and a `base_layout`
naming a departed instance stays the base with that panel silently unfilled.
The shell kit's `Sections` never drops a section either, so a shell built on
the kit inherits the same gap.

Latent today: within a page lifetime the instance *set* is fixed (only mount
states change), and any config change that adds/removes an instance forces a full
reload. Becomes a live layout-corruption bug the day dynamic instance add/remove
lands. Fix then: clear `data-panel`/label on sections whose `data-instance` is no
longer in `instances`, and drop `base_layout` when it fails re-validation against
the changed set.

Code site (`TODO(chrome-stale-sections-on-shrink)`):
`surface/chrome/src/component.rs` (chrome's `Shell::arrange`, which handles the
kit's `Step::Arrange`).

## `ingress-retirement`

**Urgency: near-term — user wants this tackled tomorrow afternoon.**

The `ingress` row-kind is the last non-scheme value in the
`messaging_messages.envelope_type` column. It survives only as a storage-only
codec variant (`EnvelopeTypeColumn::Ingress`) plus the channel-less ingress
message/render machinery. Its one live writer is repo_sync, which enqueues pull
results as channel-less `ingress` rows instead of publishing onto a real bus
channel. Retire it in three steps ("done" is when the `Ingress` variant and the
ingress-only code paths are gone):

1. **Modernize repo_sync**: publish pull results onto a real bus channel
   (`brenn:` scheme) via the normal publish path, instead of writing channel-less
   ingress rows through `insert_ingress_message_raw`.
2. **One-time migration** of the existing prod ingress rows (~76, all
   `ingress_source = 'repo_sync:pulled'`) onto that channel — or delete them if
   the history is worthless; decide at migration time.
3. **Delete the remnants**: `EnvelopeTypeColumn` collapses to a bare
   `ChannelScheme`; remove `IngressEvent` and the ingress decode/render
   (`[Event]` card) paths, `insert_ingress_message*`, the `ingress_*`
   columns/queries in `brenn-messaging-store/src/db/ingress.rs`, and with them the
   `messaging_pending_pushes` table itself — these rows are all it still carries,
   and `dispatch_row` plus the dispatcher's ingress scan die with them.

Code sites (`TODO(ingress-retirement)`):
`brenn-messaging-store/src/db/envelope_column.rs` (`EnvelopeTypeColumn::Ingress`),
`brenn-messaging/src/repo_sync_cursor.rs` (the two `insert_ingress_message_raw`
writers), `brenn-messaging/src/publish/mod.rs` (`insert_ingress_message`
writer), `brenn-messaging-store/src/ingress.rs` (`Event`).

---

## `tool-registry-migrate-git-family`

Only `git-repo-pull` has migrated to the first-class tool registry
(`brenn-server/src/tool_registry/`). The remaining git tools — ListRepos,
Status, GitRepoCommitAndPush, GitRepoRun — still ride the legacy PreToolUse /
PostToolUse intercept in `brenn-server/src/active_bridge/brenn_tools/git.rs`.
Migrating them is mechanical follow-up (one tool already proves the pattern):
give each a `ToolDescriptor` + `FastTool`/`AsyncTool` impl and delete its
intercept arm.

Code site: `brenn-server/src/active_bridge/brenn_tools/git.rs`,
`TODO(tool-registry-migrate-git-family)`.

---

## `tool-registry-absorb-apptool`

The legacy `AppTool` display registry (`build_tool_registry` in
`brenn-render/src/tools/mod.rs`) coexists with the first-class
`tool_registry::ToolRegistry`. `ActiveBridge` carries both `tool_registry` and
`tools`, a naming trap. The `AppTool` per-tool metadata (summary formatting,
auto-approve) should eventually fold into `ToolDescriptor` so there is a single
tool table.

Code site: `brenn-render/src/tools/mod.rs` (`build_tool_registry`),
`TODO(tool-registry-absorb-apptool)`.

---

## `tool-registry-unregistered-tool-sweep`

When an async tool leaves the registry across a restart — today, a provided
tool whose providing class left the document — its `brenn:tools/<tool>`
channel row and up to one window of request rows stay on disk, unreaped: the
bus GC (`brenn-bootstrap/src/shutdown.rs`, `bus_gc_loop`) walks only the
directory, and the planner mints no directory entry for a tool the registry
does not hold. Nothing executes those rows — the executor has no subscription
to the channel and its cursor rows are deleted at boot — and a later tool
registered under the same name re-runs at most one window, which
`Idempotency::Natural` already covers. What is missing is a reaping policy for
channels that left the directory. The question is general, not a tool one:
declared channels removed from config are kept the same way
(`brenn-messaging-store/src/db/bootstrap.rs`, `upsert_channels`).

Code site: `brenn-messaging-boot/src/plan.rs` (the async-tool request channel
wiring in `plan_messaging`), `TODO(tool-registry-unregistered-tool-sweep)`.

---

## `tool-registry-idempotency-dedupe`

`ToolDescriptor.idempotency` supports `RequiresKey`, but the executor-side
dedupe table (`tool_call_dedupe`, keyed `(tool, caller, idempotency_key)`, 24h
TTL) is not built this cycle. The convention (field name, key shape, TTL) is
fixed so cycle-2+ tools and guests are written against it; only the table is
deferred. Registering a `RequiresKey` tool panics until it exists.

The table must also cover **cursor-incarnation replay**, not just a caller
retrying: a request is retained for its channel's window, and an executor
position that is created fresh — first boot, or a config remove-then-re-add
cycle that deletes and re-mints the row — re-executes whatever the window still
holds. Every async tool registrable today declares `Idempotency::Natural`, so
the replay is harmless now; a `RequiresKey` tool is only safe once dedupe keys
survive across executor incarnations. `call_id` already rides every request and
is the correlation a duplicate result carries.

Code site: `brenn-tool-registry/src/registry.rs` (`ToolRegistry::new`
registration panic), `TODO(tool-registry-idempotency-dedupe)`.

---

## `meeting-tick-visibility`

A headless (no-layout-slot) meeting component wakes every second while its
countdown shows seconds, even though nothing is drawn: the threshold window
either side of a meeting's start, 1 200 wakeups and full recomputes per meeting
at the default 10 minutes, a battery/CPU cost on a kiosk with no user-visible
benefit. Design §4.2 scopes the 1 s countdown rate to "while a panel is visible."

The wake is already the exact next instant the view changes, so phase
boundaries fire on their second whatever the countdown shows. What remains is
using the per-second rate only when a panel is actually shown. The naive gate
(on the host carrying `data-panel`) is wrong as a whole-schedule switch: a
hidden meeting must still fire its `takeover-request` on the boundary, and that
request is precisely what makes the shell overlay it visible. A hidden panel
would have to drop the countdown and subline from its change test and keep the
phase, the active pick and the takeover intent, which needs a visibility signal
the component does not have today.

Code site: `surface/components/meeting/src/logic.rs` (`recompute`,
`next_wake`), `TODO(meeting-tick-visibility)`.

---

## `wasm-dead-subscribe-acl-check`

A `[[wasm_consumer]]` with a non-empty `subscribe_acl` / `mqtt_subscribe_acl` /
`webhook_acl` whose matchers cover none of the consumer's static subscriptions boots
silently. For a WASM consumer those matchers are provably dead — no `ComponentGrant` maps to
`DynamicSubscribe`, so nothing can ever exercise them (unlike the LLM side, where an ACL
without a static sub legitimately pre-authorizes future dynamic subs). Consider a boot
check (2g) rejecting ACL-without-covering-sub for WASM consumers. This diverges WASM from
the shared subscribe_acl convention (the same gap exists pre-existing for `subscribe_acl`
on `brenn:`), so it needs a design decision before landing.

Code site: `brenn-messaging-boot/src/wasm.rs` in `resolve_wasm_consumers`, alongside
checks 2c–2f. `TODO(wasm-dead-subscribe-acl-check)`.

---

## `drop-counters-export`

`Messenger::metered_drops` (the drops the noise ladder counted at metered/alarm
levels) is an in-memory map with no production reader — only tests query it.
The surface's loudness ladder does not discharge this: the kernel keeps its own
per-binding metered drop counters, and those are kernel-internal too (test- and
accessor-visible, exported nowhere). Both maps are unread; this entry covers
both.
An unread counter implies observability that doesn't exist. Blocked on
deciding what telemetry looks like for Brenn (small-deployment scale — the existing
surfaces are the db, brenn.log, and AlertDispatcher; there is no metrics
endpoint). Once counters are actually readable somewhere, also reconsider the
global `Silent` default for subscription `noise` — silent-by-default loss and
unread counters are a coupled pair; changing one without the other is
pointless.

UPDATE: Not blocked on telemtry: the best telemetry option is Brenn's bus itself,
with retained channels.

Code site: `brenn-messaging/src/lib.rs`
(`enact_overflow_noise`), `TODO(drop-counters-export)`.

---

## `wasm-provenance-chain`

**⛔ DECIDED — WON'T DO. DO NOT DELETE THIS REMINDER. DO NOT RESURFACE THIS. ⛔**

This has a resurrection history (triaged 2026-06-10, re-surfaced 2026-07-10) and now
exists specifically to stop the cycle. The decision is final: **the sender of a
republished message IS the component that published it, full stop.** A message's
trustworthiness derives from what the operator knows about that component and the wiring
the operator explicitly authored under the ACLs they granted — the same edge-based model
every existing enforcement gate already uses. There is no per-message origin marker and
there will not be one.

Per-message origin chains fail on their own terms: (a) provenance is **ill-defined** for
anything but a pure forwarder — a component reading N inputs (plus retained context, store
state, config) has no framework-answerable "origin" for its output, and pub/sub graphs are
cyclic, so chains would need loop-suppression/truncation (BGP-AS-path pathologies, per
message); (b) the chain is **unverifiable** — a component would self-annotate its own
provenance, which a buggy component omits and a hostile out-of-tree component falsifies, so
it can never be a security boundary; (c) it would **tax every component forever** via a
`MessageEnvelope`/WIT contract change to carry, at best, honest-component documentation.
The residual real risk (operator memory of transitive wiring decaying as configs grow) is
an inspection/tooling problem over static config the host fully knows, not per-message
envelope machinery; the `ports.publish` WIT doc-comment warning to operators already covers
the acute case and stays.

Do not add an origin-chain field. Do not add WIT/host plumbing for it. Do not delete this
entry — it exists to stop reviewers/burndowns from resurrecting the work.

(Original intent, for context only — NOT a call to action: messages emitted via the
`ports.publish` WIT import appear on the bus with `sender = "wasm:<slug>"` and
`envelope_type = brenn`; a webhook body forwarded through a component is indistinguishable
from a host-internal message by downstream subscribers. The rejected proposal was to add an
origin-chain field to `MessageEnvelope` plus host/WIT plumbing so forwarding components
annotate their origin chain. Code site: `brenn-wasm/wit/processor.wit`, `ports.publish` doc
comment — the operator warning there is kept.)

---

## `summary-real-decision` [blocked-on: wasm-frontend-port]

**NB: leave this as blocked / wont-do.** The "wasm-frontend-port" blocker is not a TODO but it is a real thing we may very well do in the near future. This TODO is probably not worth doing if we are going to do that, and instead because part of the requirements for that port. Consider doing this only if we definitively decide not to do the wasm frontend.

`emit_tool_summary` in `active_bridge.rs` always passes `Allow { updated_input: None }` to `format_summary`, so interactive tools (ProposeReconciliation, BatchReconcile) can't show accurate detail in their summary lines — they fall back to generic "approved" text. The real user decision needs to be threaded through so summaries can show e.g. "10 accepted, 2 rejected" or the selected proposal label.


## `todo-ui-refresh-on-state-change`

**⛔ NOT NOW — TOMBSTONE. DO NOT RESURFACE. DO NOT DELETE THIS REMINDER. ⛔**

Triaged and deferred. This is **a new feature, not a bug to fix**, and it is
likely to be obsoleted by the dynamic-UI / WASM frontend work that is (probably)
coming soon. Building the live-connection registry / `invalidate_todo_state`
plumbing now would be throwaway. Reviewers/burndowns keep rediscovering the
staleness and proposing to fix it — don't. Leave this entry as the marker that
the decision was "not now," and do not delete it.

(Original description, for context only — NOT a call to action: the todo UI is
refreshed via `send_todo_state` only after Brenn-originated mutations. LLM
graf-MCP mutations, git pulls, and `graf_reindex` all leave the UI stale until
reconnect. The clean shape would be a single `invalidate_todo_state(trigger)`
entry point fired from each source, but no live-connection registry exists to
reach the affected WS connections.)

## `task-death-supervision`

**⛔ DECIDED — WON'T DO. DO NOT DELETE THIS REMINDER. DO NOT RESURFACE THIS. ⛔**

Covers ALL process-lifetime background tasks with intentionally-dropped
`JoinHandle`s: `bus_gc_loop`, `session_cleanup_loop`, `ingress_cleanup_loop` (all
in `brenn-bootstrap/src/shutdown.rs`), and `dispatcher_loop`
(`brenn-messaging/src/dispatcher.rs`).

Reviewers and burndowns keep rediscovering that these tasks "die silently" on panic
and proposing a supervisory wrapper. They are wrong about "silently," and the
decision is final: **every panic is logged (structured `tracing::error!`,
`panic=true`, with location) AND fires a Critical phone alert via the global panic
hook (`brenn-obs/src/panic_hook.rs`).** The residual gap — the process keeps
running with that one task dead until someone restarts it — is ACCEPTED. Alert +
manual restart is the intended and sufficient mitigation. We are NOT adding per-task
supervision, nor process-crash-on-task-death.

Do not add a supervisor. Do not file per-task variants of this. Do not delete this
entry — it exists to stop the cycle.

---

## `unenroll-live-session-teardown`

**⛔ DECIDED — WON'T DO. DO NOT DELETE THIS REMINDER. DO NOT RESURFACE THIS. ⛔**

This keeps getting re-discovered and re-proposed. The decision is made and final:
**unenroll is rare, and the CLI already prints a NOTE telling the admin to
restart the server if they want to cut off existing sessions. That is good
enough.** We are not building a live-session registry or session revocation for
this. Do not propose one. The `brenn-cli device unenroll` output at
`brenn-cli/src/main.rs:211-215` is the intended and sufficient mitigation.

This entry is kept ONLY to stop reviewers/burndowns from resurrecting the work.
If you are reading this thinking "but there's a teardown gap" — yes, we know,
it's documented and accepted. Leave it alone. Do not delete this entry.

(Original gap description, for context only — NOT a call to action: (1) already-open
WS sessions keep dispatching until server restart; (2) `resolve_or_create_device`
mints a new device row for the same authenticated user post-unenroll while the
login session is still valid. Code sites: `brenn-server/src/routes/ws/dispatch.rs`,
`brenn-db/src/auth/device.rs::unenroll_device` and `resolve_or_create_device`.)




---

## `processor-typed-gaps`

The surface's resume layer classifies why replay could not cover a requested
resume point — epoch change, hole past the retained ring, resume beyond the
retained window — and hands the reason to the page
(`SubscribeResult.gap`, consumed in
`surface/kernel/src/inbound.rs::on_subscribe_result`). The backend's
`processor.wit` world has no equivalent: a wasmtime-hosted component cannot
tell "I resumed cleanly" from "the bus lost my place", so it cannot decide
whether its own derived state is trustworthy after a restart.

Backend adoption is an **external ABI change** and therefore rides the next
`processor.wit` world bump rather than being bolted on: the sync follow-on
already bumps the world additively (new world carrying the sync `call`
export), and typed resume-layer gap signalling joins that same bump. Doing it
sooner means either breaking the frozen external ABI or minting a second
world for one field.

Done when the bumped `processor.wit` world carries the resume-layer gap
reason, the guest SDK surfaces it, and the wasmtime host populates it from the
resume path.

---

## `processor-transplant-browser-engine`

The surface-half transplant parity test
(`frontend/src/processor-transplant.test.ts`) exercises the real
jco-transpiled artifact, but under node's WebAssembly engine rather than a
real browser engine. The harness
(`frontend/src/test-helpers/transpiled-processor.ts`) resolves artifacts by
filesystem path: it dynamic-imports a `file://` URL and reads the core wasm
bytes with `readFileSync`. The wasm-bindgen headless-browser runner has no filesystem, so
the test cannot move there as written.

The residual uncovered case is narrow and specific: **the transpiled guest
running under a browser engine specifically.** The guest-on-transpiled-hosting
behavior itself is already covered by this test, and the kernel's side of the
activation contract is covered by `surface/kernel/src/logic.rs` core tests and
the loader cases in `frontend/src/surface.test.ts`. Nothing here is unverified;
what is missing is only the browser-engine execution environment.

Done when `surface/dist` is served in the browser test fixture and those two
filesystem calls (the `file://` dynamic import and the `readFileSync` of core
wasm) are swapped for `fetch`.

`e2e/tests/bytes.spec.ts` runs a jco-transpiled `brenn:processor@0.2.0`
guest in Chromium, loaded by the page's own `fetch`; no e2e surface
instantiates the transplant guest, so this entry's case is still open.

Code site (`TODO(processor-transplant-browser-engine)`):
`frontend/src/test-helpers/transpiled-processor.ts`, the header note on how
artifacts are resolved.

---

## `automation-croner-dst-verify`

The DST-spike behavior of the croner schedule evaluation is asserted by reasoning,
not by verification against croner's actual handling of the spring-forward gap and
the fall-back repeat. Done when the DST spike tests run against a pinned croner
version and the observed behavior is recorded.

Code site (`TODO(automation-croner-dst-verify)`): `brenn-automation/src/job.rs`.

---

## `automation-fires-cleanup`

Automation fire rows are pruned by a simple age sweep. If fire volume ever makes
the sweep expensive, a more sophisticated prune (retention by job, per-N batching)
is the follow-up. Not urgent: current volume is trivial.

Code sites (`TODO(automation-fires-cleanup)`):
`brenn-automation/src/db.rs` (the prune statement),
`brenn-automation/src/fire.rs` (the sweep loop).

---

## `automation-fire-semantics-tests`

Some fire-semantics cases (overlap suppression, catch-up-after-downtime edges)
are covered by reasoning in comments rather than tests. Done when those cases have
direct tests.

Code site (`TODO(automation-fire-semantics-tests)`): `brenn-automation/src/fire.rs`.

---

## `event-cleanup-undelivered`

Events enqueued to a conversation that is later abandoned are never delivered and
never cleaned up; the rows accumulate. Done when abandoned-conversation cleanup
also retires their undelivered events.

Code site (`TODO(event-cleanup-undelivered)`): `brenn-db/src/conversation/mod.rs`.

---

## `export-usage-broken-mount-test`

The export-usage tool's broken-mount failure path has no test — exercising it needs
a mount that fails on write, which the current fixtures cannot produce. Done when
the harness can inject a failing mount.

Code site (`TODO(export-usage-broken-mount-test)`):
`brenn-server/src/active_bridge/brenn_tools/export_usage.rs`.

---

## `mqtt-shared-subscription-filters-unrouted`

A subscription whose filter is an MQTT shared subscription
(`$share/<group>/<filter>`) passes filter validation, which checks only
wildcard placement, and is covered by an ACL entry that spells
`$share/<group>/…`. Nothing else knows about the form: the filter is
handed to the broker as written, and inbound routing compares the route's
filter with the delivered topic level by level, so the literal first level
`$share` never equals the first level of a delivered topic and every
message on such a subscription is logged and dropped. Done when either a
`$share/…` filter is refused where filters are validated, with a reason that says shared subscriptions are unsupported,
or shared subscriptions are supported end to end: the ACL decided on the
inner filter, the route matched on the inner filter, and a test delivers a
message through one.

Code site (`TODO(mqtt-shared-subscription-filters-unrouted)`):
`brenn-server/src/mqtt_router.rs`.

---

## `quota-statement-vs-commit`

The WASM store's quota gate meters at statement time, not commit time, so a
transaction can exceed the cap between the two. The empirical gate test measures
the real divergence. Done when the measurement settles whether commit-time metering
is required or the statement-time gate is provably sufficient.

Code site (`TODO(quota-statement-vs-commit)`): `brenn-wasm/src/store.rs`.

---

## `replay-generic-bounded-scan`

`replay-generic` scans unbounded where the design calls for a bounded range scan.
Correct but not bounded; done when the scan takes the designed bound.

Code site (`TODO(replay-generic-bounded-scan)`):
`brenn-wasm/components/replay-generic/src/lib.rs`.

---

## `unify-gc`

The bus GC loop is spawned separately from the other cleanup loops; unifying them
under one sweep scheduler was deferred. Cosmetic/structural, not a defect.

Code site (`TODO(unify-gc)`): `brenn-bootstrap/src/lib.rs`.

---

## `wasm-messenger-test-helper`

`mk_entry` is inline-constructed in four test sites; it wants one shared helper.
Test hygiene only.

Code site (`TODO(wasm-messenger-test-helper)`):
`brenn-server/src/active_bridge/bridge_io.rs`.

---

## `scrub-tree-auto-gate`

Wire the `scrub-tree` release-gate sweep into an automated check so the
green-tree invariant (and the stale-exclude panic that is meant to force
cleanup after the GitHub migration) fires on its own instead of only when
someone remembers to run `make scrub-tree`. The target is already
`bazel run //tools/scrub:brenn-scrub -- tree`, hermetic and the same bytes CI
would run; what remains is adding that line to `check` and to CI's Bazel job
in place of the hand-rolled gitleaks scan (`.github/workflows/ci.yml`, job
`scrub`). That waits on a release whose `tree` honours the `diff-only` tag
(see `scrub-diff-only-tag-upstream`): 0.2.0's `tree` drops
`ephemeral-reference` unconditionally, and CI enforces it.

Code site (`TODO(scrub-tree-auto-gate)`): `Makefile` (`scrub-tree` target).

---

## `scrub-diff-only-tag-upstream`

Port the in-tree `diff-only` tag semantics into the `brenn-scrub`
repository: `scrub/src/gitleaks.rs` `DIFF_ONLY_TAG`, `Finding.tags`,
`apply_tree_filter`, the `modes` tests covering tagged and untagged configs,
and the `scrub/repo-template/gitleaks.toml` note (all from commit
`c3567ab2`). Release it, bump the `brenn-scrub` pin in
`tools/scrub/Cargo.toml` to that release and repin
(`CARGO_BAZEL_REPIN=1 bazel mod deps`). Until
then the published 0.2.0 drops `ephemeral-reference` findings from `tree` and
`range`'s tip-tree scan unconditionally, so `make scrub-tree` and the
pre-push tip-tree scan do not report the rule that CI's gitleaks job
enforces.

Code site (`TODO(scrub-diff-only-tag-upstream)`): `tools/scrub/Cargo.toml`
(the `brenn-scrub` pin line).

---

## `scrub-binary-version-flag`

Add a `--version` flag to the published `brenn-scrub` crate, release it, bump
the pin in `tools/scrub/Cargo.toml`, and have `dev/scrub-hook-floor.sh`
compare `brenn-scrub --version` against the floor instead of parsing
`cargo install --list`. The script is the one site: `make scrub-selfcheck`
and the `make setup-hooks` install guard both call it. What the flag buys:
the floor is then checked on the binary `PATH` resolves — the one the hooks
run — so a `brenn-scrub` shadowing `~/.cargo/bin` is caught, and a
`brenn-scrub` installed by anything but cargo passes on its version instead
of failing as `none`. Done when the script no longer runs `cargo`.

Code site (`TODO(scrub-binary-version-flag)`): `dev/scrub-hook-floor.sh`.

---

## `fleet-sha-pin-actions`

The public CI workflow pins marketplace actions by mutable tag
(`actions/checkout@v7`, `Swatinem/rust-cache@v2`, `actions/setup-node@v4`,
`actions/cache@v4`). Tags can move, so this is looser than the sha256-pinned
gitleaks download in the scrub job. Converge to commit-SHA pins as a fleet-wide
change (pfin/graf carry the same slug); brenn's action set is wider than the
sibling check jobs, so this is not byte-identical with them.

Code site (`TODO(fleet-sha-pin-actions)`): `.github/workflows/ci.yml`
(marketplace-action `uses:` lines in the `check` and `scrub` jobs).

---

## `dispatcher-completion-kick`

When a dispatcher scan skips a subscriber whose key is already `in_flight`, the
rows it skipped are not re-scanned when that in-flight pass completes: the
supervisor's normal-completion arm removes the key from `in_flight` but never
calls `dispatch_kick()`. Skipped rows therefore wait up to `POLL_INTERVAL`
(60 s) for the next periodic scan. Done when completion re-scans — one
`dispatch_kick()` in the completion arm, or a "another scan wanted" flag the
supervisor honors.

Code site (`TODO(dispatcher-completion-kick)`):
`brenn-messaging/src/dispatcher.rs` (the supervisor task's normal-completion
arm).

---

## `substrate-deferred-view-count-shortcut`

The WASM drain builds a deferred-window view per bound output port every
activation. For a durable (`brenn:`) port that is a `DbStore::deferred_for_sender`
SQL read under the global db mutex, paid even by the common case of a component
that never parks a message. Short-circuit the empty case cheaply. The naive fix
(a per-`DbStore` count) does not fit — `DbStore` is a throwaway handle minted per
call in `Messenger::store_for` — so the count must live on the `Messenger`/registry,
be seeded at boot, and be kept accurate across every park/cancel/release/quota
site, including the durable park via `insert_pushes` that does not route through
`DbStore::park`. A stale count is a correctness bug (a missed deferred view means a
component cannot see or cancel its own parked message), so this needs a design
decision about cache ownership and mutation routing. Done when the drain loop skips
the query for a port with zero deferred messages.

A per-`DbStore` count is now structurally possible — `Messenger::store_for` caches
one `DbStore` per channel rather than minting a throwaway handle per call — but the
routing problem above is unchanged: the count must still be seeded at boot and kept
accurate across every park/cancel/release/quota site, including the durable park via
`insert_pushes` that does not route through `DbStore::park`.

Code site (`TODO(substrate-deferred-view-count-shortcut)`):
`brenn-wasm-dispatch/src/lib.rs` (the `for out in &cfg.outputs`
deferred-view loop in `drain_step`).

---

## `deferred-flush-drop-signal`

A `publish-deferred` refused at the channel's deferred cap (the channel's
`retain_depth`) during a WASM activation flush is dropped with a host `warn!` and
a counter increment, and nothing tells the component. A dropped schedule is a
timer that never fires — the component believes it parked a wake and simply never
runs again. That is a silent wrong outcome in the exact idiom the io_port block
exists to make safe, and the guest's only recourse today is to poll its own
per-output `deferred-window` and infer the absence.

The flush has no error channel back to the guest, so fixing it is a WIT/substrate
change (a per-port error report, or making the deferred publish a call whose
refusal the guest can observe), not a patch at the drop site. Done when an
over-cap deferred publish reaches the component that issued it.

Both park arms of the flush refuse this way — the durable one against the row
count, the non-durable one at the ring's cap — so the fix is one report path, not
two.

The host now has a mechanism for reporting an outcome to a channel the publisher
named (`status_to` on an MQTT publish), a candidate for that report path on a
contract version that lets a component name one.

Code site (`TODO(deferred-flush-drop-signal)`):
`brenn-messaging/src/publish/mod.rs` (the refusal-reporting loop at the end of
`publish_from_wasm`, which both park arms feed).

---

## `ring-deferred-recall`

The LLM recall tools — `BrennMessageCancel`, `BrennMessageEdit`,
`BrennPendingList` — reach durable parked messages only. They name a message by
bare uuid, and `Messenger::cancel` / `edit` / `list_pending` look that uuid up in
`messaging_messages`, so a deferred publish to a non-durable channel (accepted on
every scheme, and it returns a message id to its publisher) answers
`UnknownMessage` and is absent from the pending list. That is a
publisher-visible difference by channel class, not a consequence of where the
bytes live: the class-uniform substrate already exists —
`RetentionStore::cancel_deferred` / `edit_deferred` / `deferred_for_sender` serve
the WASM ports' `defer-cancel` / `defer-edit` on *both* stores, and the ring's
parked set is uuid-addressable with sender-scoped cancel and replace.

It needs its own small API design, which is why it is not just a patch: the tools
carry no channel argument, and the only global uuid index is the durable table, so
unification means either a channel parameter on the tools or messenger-side
resolution across every ring's deferred set, plus outcome mapping (`NotDeferred`
vs `UnknownMessage` vs `AlreadyDelivered`) and ring-side coverage of the full
`EditFields` (urgency, `delivery_deadline`, `reply_to` — the last crossing the
uuid-vs-address representation split the two stores keep). The scope is disclosed
in the three tool descriptions meanwhile.

Done when the LLM recall tools reach ring-parked messages, or the durable-only
scope is ratified in `docs/message-bus.md`.

Code site (`TODO(ring-deferred-recall)`): `brenn-messaging/src/edit.rs`
(`Messenger::cancel`).

---

## `surface-op-send-budget`

A surface `PublishBatch` draws its send-budget tokens per *publish*; the control
ops it carries are free. So an ops-only flush draws one token however many ops it
carries, up to `MAX_PUBLISHES_PER_ACTIVATION`, while a publish-only flush of the
same width draws the full 256. Each applied durable op is its own DB write and
each touched channel costs a view recompute plus a slug-wide fan-out, so a
conforming-shaped client can buy roughly two orders of magnitude more backend
write work per token through ops than through publishes. Bounded (op cap,
frame-size cap, authenticated principal, session count), so this is a calibration
gap rather than a hole.

Not a local patch, which is why it is ledgered: `SURFACE_SEND_BURST` is
deliberately equal to `brenn_budget::MAX_PUBLISHES_PER_ACTIVATION` so that a full
bucket admits exactly one maximal conforming flush, and boot asserts it. Pricing
ops at one token each makes the maximal conforming flush 512 units — 256
publishes plus 256 ops, two separate kernel-side ceilings — so the bucket would
refuse truthful traffic and the kernel would re-park and retry it to the outbox
cap. Fixing it therefore means deciding what the budget meters (publishes, or
units of flush work), re-sizing the burst against that answer, and restating the
operator-facing `burst` config whose documented unit is publishes.

What the amplification also buys, beyond the write work: every view restatement
runs under the process-wide `deferred_view_gate`
(`brenn-messaging/src/lib.rs`), held across the deferred-set read, and the
release sweep takes that same gate while running on the single dispatcher loop
that also wakes ordinary subscribers (`push_released_surface_views`;
`brenn-messaging/src/dispatcher.rs`). Op-driven recomputes therefore queue
ahead of sweeps and subscriber wakes — bus-wide dispatch delay, on the order of
fractions of a second to seconds of aggregate delay under a deliberate burst, not
merely delay for the surface that caused it. A raced (`NotDeferred`) op restates
the view by design — the restatement heals a mirror whose earlier emission was
dropped on a full push queue — so the composition needs nothing actually parked.
Removing that restatement is not the fix.

Done when ops are priced and the burst is sized so one maximal conforming flush
still fits, **and** it has been re-assessed whether pricing alone re-bounds the
gate/dispatcher composition or whether the sweep's gated emission must
additionally move off the dispatcher loop.

Code sites (`TODO(surface-op-send-budget)`):
`attach/server/src/publish.rs` (both draws, in `handle_publish_batch`);
`brenn-messaging/src/lib.rs` (`push_released_surface_views`, the sweep-side gate
take on the dispatcher loop).

---

## `chat-bus-attachments`

A `send` command arriving on a conversation's chat command channel may name
attachments in its schema, but the server rejects any such command whole. Upload
ids resolve through a per-user pending-upload registry, and a bus command's
sender is a `ParticipantId` with no user mapping — there is no correct user to
resolve against, and a partial send (text without the files) would silently
misrepresent what the peer asked for. Lifting the restriction needs a decision
about how a bus peer acquires and proves ownership of an upload; the schema
field is already in place so the change is purely additive when that decision
lands. A candidate answer exists now and is not decided: the command message's
own bus attachments, which the peer can only name if it made or was handed the
blobs. The command's attachments come from a page, and a surface page can now
make a blob and publish a message naming it, so that answer is buildable. Done when a bus `send` with attachments resolves
them and reaches the harness with the files attached.

Code sites (`TODO(chat-bus-attachments)`): `brenn-envelope/src/chat.rs`, the
`attachments` field on `ChatCommand::Send`; the rejection itself in
`brenn-server/src/active_bridge/bus_chat.rs`.


## `chat-surface-mints-impetus`

A message may carry *impetus* — publish-time-checked evidence that live user
interaction produced it — and a conversation redeems it by resetting its impetus
pool, the stock every unattended turn-provoking bus injection draws from. Setting
the field requires the `mint_impetus` capability, and **nothing in production
holds or sets it**: the capability is not authorable in a config, no surface or
WASM publish path carries the field, and every internal wrapper passes `None`.
Only the legacy websocket door refills a pool today.

Consequence: a conversation driven purely over the bus — or an observer
conversation fed by ambience — has a bounded runway (the pool ceiling's worth of
unattended turns) per attended legacy-door touch, then stalls: sends are refused
with a correlated `error`, ambience is held unadvanced. Someone whose only door
to Brenn is a bus surface has no way to restart it. That is transitional, not the
intended end state.

The chat-surface project (voice gateway behind it) is the first minter: author
the `AttachGrant` → `MintImpetus` mapping, carry the field on the surface
publish frames, and derive `Impetus::Replenish` from a genuine user gesture —
never from component say-so alone. Done when an attended bus send refills the
pool it draws from.

Code site (`TODO(chat-surface-mints-impetus)`): `brenn-lib/src/access/mod.rs`,
the `AppCapability::MintImpetus` variant.


## `chat-history-on-demand`

A conversation's record channel retains `[llm_chat].retained_window` messages,
and that window is the whole history story for a bus peer today: a subscriber
reads back as far as its own retain depth and no further. There is no way to ask
for older messages, so a peer that wants the start of a long conversation cannot
get it. Wants a request/response on the chat tree (or the surface websocket's
existing paging shape) that serves a deeper slice on demand rather than forcing
the retained window to be sized for the worst case. Done when a peer can read
past its retain depth without the channel retaining more.

Code site (`TODO(chat-history-on-demand)`):
`brenn-messaging/src/chat_provision.rs`, where the record channel's retained
window is fixed.


## `chat-deletion-teardown`

`Messenger::deprovision_conversation_chat_channels` removes a conversation's chat
channels, their retained record, and every cursor on them — and nothing calls it,
because no conversation-deletion path exists in the tree yet. Whoever builds
conversation deletion has to call it in the deletion's own transaction; a delete
that does not will leak a directory entry, two channel rows, the whole retained
record, and a cursor row per deleted conversation, with nothing failing to say
so. The deletion path follows its commit with `Messenger::reap_blobs`, outside the
database lock, so the torn-down channels' blobs are deleted then and not at the
next hourly pass. Done when conversation deletion tears the chat family down with
the conversation.

Code site (`TODO(chat-deletion-teardown)`):
`brenn-messaging/src/chat_provision.rs`, on
`deprovision_conversation_chat_channels`.


## `dormant-missing-app-cursor`

A durable dynamic subscription goes dormant — kept in its table, kept out of the
directory — whenever config stops standing behind it: a revoked ACL, a standing
depth tightened below the granted one, an undeclared channel. The boot cursor
reconcile counts those registrations so the position survives to the boot that
restores the config. One class cannot: when the missing config is the app's own
`[[app]]` block, the merge classifies its rows dormant (a missing policy fails
closed) but the reconcile resolves each dormant row's conversation through the
same apps map, so it resolves nothing, the position is unjustified, and the
cursor row is deleted as an orphan — under a warn that calls a revertible
operator edit a host wiring bug. Restoring the block then re-primes at the
retained tail: duplicate delivery of what the app already saw, and silent
uncounted loss of whatever the channel evicted meanwhile.

Needs a decision before code. Either the dormant row's conversation resolves
without the apps map — the conversations table keys `(user_id, app_slug)` and the
singleton invariant makes a slug-only lookup unique, but "which user owns this
conversation when the app config is gone" is a new answer, not a refactor — or
the loss is ratified for this class, in which case the reconcile says so and the
`app_owner` warn stops misdiagnosing it. Done when a dormant row for an app
absent from the apps map either keeps its position or documentedly loses it, with
a test either way.

Code site (`TODO(dormant-missing-app-cursor)`):
`brenn-messaging/src/reconcile.rs`, the dormant justification loop in
`Messenger::reconcile_subscriber_cursors`.


## `runner-drain-host-departure`

`SurfaceRunner::run_terminal_drain` (`surface/kernel/src/runner.rs`) awaits the
front door's four channels and nothing else. Going terminal disarms every
deadline and drops the transport, so after it those channels are the drain's only
wake sources — and `host_gone()` (the event sink's `is_closed`, which the run's
documented lifeline is) is re-read only when a command arrives or a channel
closes. A platform half that drops its event receiver while holding idle senders
parks the drain forever, leaking the task and the whole page with it. Everywhere
before terminal the loop re-reads `host_gone` on a bounded cadence, because the
driver always has an armed deadline or a socket to wake on.

Blocked on the seam the cutover round defines: the fix is either a liveness
signal the platform half holds (a new parameter on `SurfaceRunner::new`, which
constrains a platform half that is not written yet) or a stated ordering contract
on it (drop the control senders before the event receiver). `futures` mpsc offers
no closed-notification a select arm could take, so there is no third option that
is purely local to the runner.

Done when the drain's wait resolves on the platform half's departure however it
happens, and a test pins it: drop the event receiver mid-drain with a control
sender still alive, and the run terminates.

Code site (`TODO(runner-drain-host-departure)`): `surface/kernel/src/runner.rs`,
at `run_terminal_drain`.


## `terminal-drain-release-deadline`

A terminal attachment freezes every confined deferred schedule on the page.
Reaching terminal disarms all three of the driver's deadlines
(`attach/client/src/driver.rs`, the terminal arm) and
`SurfaceRunner::run_terminal_drain` (`surface/kernel/src/runner.rs`) selects no io
arm at all, so `Input::ReleaseDue` never fires again. A tick parked before or
during the terminal transition never releases: mode-clock's theme stops tracking
the schedule and protobar's expired slots linger, on a page chrome is drawing a
death banner over.

Detached is not affected and is what the cycle's design names — the main loop
keeps serving `ReleaseDue` for the whole reconnect, so the offline ticker keeps
ticking. Terminal is the state nobody ruled on. It is a behavioural change from
the `PersistentTimer` shape these components migrated off, where a raw
`setTimeout` kept firing regardless of the attachment.

The decision comes first: a terminal page is dead and says so, and whether its
components should keep re-rendering behind that banner is a product call, not a
patch. Implementing "keep ticking" then means keeping the release deadline armed
through terminal, which contradicts the driver's stated shape (`AttachDriver::wait`
documents pending-forever as terminal's shape by construction, so an embedder
winding down is never handed timer events) and adds an io arm to a drain that
currently touches no driver — the same wait `runner-drain-host-departure` is
already blocked on redesigning.

Done when either the drain releases parked confined messages and a test pins a
tick firing after terminal, or the contract states that a terminal page's
schedules freeze and the components' docs say so.

Code site (`TODO(terminal-drain-release-deadline)`): `surface/kernel/src/runner.rs`,
at `run_terminal_drain`.


## `batch-frame-cap`

The websocket read cap and the per-activation publish caps contradict each other
for batches. `max_client_frame_bytes` (`attach/proto/src/lib.rs`, and the same
derivation in `brenn-server/src/routes/surface.rs`) sizes the cap at
`6 × max_body_bytes + 8 KiB` — one worst-case-escaped body plus slack — while an
activation may buffer `MAX_PUBLISHES_PER_ACTIVATION` = 256 publishes totalling
`MAX_PUBLISH_BYTES_PER_ACTIVATION` = 4 MiB (`brenn-budget`), and a flush travels
as one `PublishBatch` frame with no size-based split. At the default 64 KiB body
cap the frame cap is ~392 KiB, so a component that legally buffers roughly seven
near-max publishes in one activation composes a frame the server's read cap
refuses — and an oversized read is a protocol violation with a fail2ban signal,
against the operator's own browser.

Pre-existing: the live surface route already derives the cap this way. The
decision is a real one, which is why it is not a patch: sizing the cap for the
worst config-legal batch raises the bytes the server will read off an
unauthenticated-until-`Welcome` socket, while splitting or capping flush
composition breaks the property that one activation's flush is one atomic batch
judged against a single server clock read.

Done when the two contracts agree — the cap covers every config-legal frame, or
composition cannot produce one over it — and the comments at both code sites
state the contract that was chosen rather than the mismatch.

Code sites (`TODO(batch-frame-cap)`): `attach/proto/src/lib.rs`
(`max_client_frame_bytes`) and `attach/server/src/socket.rs`
(`InboundError::Oversized`, which is where the violation is raised).

## `chat-conversation-provision-chokepoint`

A conversation row and its chat channel family have to appear together, and the
bus has to be told: every creation site owes `provision_conversation_chat_channels`
under the database lock and `republish_chat_roster` outside it. Nothing enforces
that — it is a two-call convention spelled out in a doc comment on
`create_conversation` — and the tree has already missed it twice (the send-message
create path and the singleton first-attach path, both fixed by hand). The lazy
mint inside delivery was the third: `MessageTargets::ensure_app_conversation`
(`brenn-messaging-store/src/store/targets.rs`) is a synchronous method holding the
caller's `&Connection` and can discharge neither obligation itself, so its one
caller, `Messenger::attach_conversation`, now provisions in the mint's lock
scope and republishes the roster after the guard drops. Every known creation
site therefore discharges the convention today; what is missing is the structure
that makes a future one unable to skip it.

Needs a design call before code: the choke point is a `Messenger` method that
creates-or-adopts, provisions and announces, which means reshaping the creation
APIs the send path and the automation creators call, and deciding what a
synchronous creator like the delivery-path one does instead — take the messenger
and a deferred announce queue, stop creating and answer `None`, or move the mint
out of the delivery path. Deferred because it is a feature cycle's worth of
reshaping that fixes no known-live failure: with the attach site closed, the
remaining exposure is a creation site nobody has written yet. Done when a
conversation cannot be created without its channels and the roster snapshot that
names it, with the creation sites routed through one call.

Code sites (`TODO(chat-conversation-provision-chokepoint)`):
`brenn-db/src/conversation/mod.rs`, on `create_conversation` (where the
convention is documented), and `brenn-messaging-store/src/store/targets.rs`, on
`MessageTargets::ensure_app_conversation` (the site whose caller discharges it).


## `bridge-upgrade-rejection-terminal`

`NativeConnector::connect` (`attach/client/src/transport/native.rs`) collapses a
rejected websocket upgrade into a stringly `TransportError`, and
`AttachDriver::connect` reduces that to a unit `ConnInput::ConnectFailed` — the
same answer a refused TCP connect, a bad hostname, or a restarting server
produces. An embedder of the stock dial therefore cannot distinguish a hopeless
credential from a transient outage, and guessing from a run of
indistinguishable failures would kill a daemon for an ordinary server restart.

Stakes: a failed dial is retried on the backoff schedule with no limit, so a
persistent `401` — a token typo, a revoked remote — re-dials unbounded:
backoff caps at 30 s, roughly 160 dials an hour, each minting one server-side
`AuthFailure`. That is the fail2ban signal, so an attacher with a bad token
gets its own address banned until the credential is fixed. Nothing loses data
or crashes. `brenn-attach-blocking` is not exposed: its own dial reports the
status and it ends on `401` and `403`.

Done = the handshake's HTTP status (a status, never the response body) reaches
the embedder as structured data on a failed connect, so an embedder can go
terminal on `401`/`403` instead of re-dialling into a ban.

Code site (`TODO(bridge-upgrade-rejection-terminal)`):
`attach/client/src/transport/native.rs`, the `connect_async` error mapping in
`NativeConnector::connect`.


## `tool-schema-derive`

`ToolDescriptor.input_schema` is a hand-written JSON-schema projection of each
tool's args struct, with nothing tying the two together: a field renamed, added,
or made optional in the args struct leaves the schema stating the old shape, and
the only symptom is an LLM composing calls that fail to deserialize. Same drift
shape the surface help sidecars had before they were generated from code, but
this one travels over MCP stdio rather than a bus channel, so the sidecar
mechanism does not reach it.

Needs a dependency decision before it can be built: deriving the schema means
adopting a JSON-schema derive crate (`schemars` is the obvious candidate) across
every tool's args struct, which is a new public-ish dependency on the MCP
projection path and worth a deliberate call rather than a drive-by add.

Done = every descriptor's `input_schema` is derived from its args struct and no
hand-written schema literal remains in the registry.

Code site (`TODO(tool-schema-derive)`):
`brenn-tool-registry/src/descriptor.rs`, the `input_schema` field.


## `bazel-teardown`

The cargo build and check lanes are gone: `make check` is the verb layer over
`bazel test`, the xtask machinery that reimplemented Bazel is deleted, the
`cargo-parity` CI job is deleted, and cargo buildability is formally
unsupported. `Cargo.toml`/`Cargo.lock` stay as `crate.from_cargo` inputs.

What is left is the last item on the original list: the committed generated
files and the gates pinning them — the 37 ts-rs `.ts` files under
`frontend/src/generated/`, `frontmatter.generated.ts`, and the surface
`help.md` sidecars. Every one of them is a build
artifact now, so with no committed copy there is nothing to drift and the
`generated_parity_test` / `generated_tree_parity_test` gates, the per-crate
`help_sidecar_matches_generator` tests, and the frontend's committed-copy
exclusions all have nothing left to compare.

Done = those files and their gates are deleted, and every consumer reads the
generated tree.

Exempt, and not residue: the two cargo-bazel lockfiles, `cargo-bazel-lock.json`
and `brenn-wasm/components/cargo-bazel-lock.json`, named by the `lockfile`
attribute of each `crate.from_cargo` hub in `MODULE.bazel`. They are committed
generated files, but they are the one kind this entry does not retire.
rules_rust refuses to load a crate hub from a non-root Bazel module unless the
hub ships a lockfile — repinning is not supported across module boundaries —
and offers no alternative short of vendoring every crate. An out-of-tree
component repository that does `bazel_dep(name = "brenn")` therefore needs both
files committed, and they stay after everything else here is gone. They are
regenerated, never edited, with `CARGO_BAZEL_REPIN=1 bazel mod deps` whenever a
`Cargo.lock` changes; a stale one fails the build with rules_rust's own
digest-mismatch error.

Code site (`TODO(bazel-teardown)`): `frontend/BUILD.bazel`, at
`generated_types_parity_test`.


## `bazel-ci-cache-pressure`

The required GitHub check builds two configurations into one Bazel disk cache —
the dev graph for `make bazel-check`, the release package for the packaging step
— and `build:ci` caps that cache's GC at 8G inside GitHub's ~10G per-repo cache
budget. Nobody has measured what it actually reaches. If it saturates, Bazel's
GC and GitHub's eviction trade warm hits away between runs and the symptom is
green runs drifting back toward twenty cold minutes, with nothing reporting it.

The repository cache shares that one `actions/cache` entry with it, so the
budget question is over the pair.

The observability half is done: the `check` job prints both cache sizes every
run and annotates a warning past 90% of the cap, which it reads out of
`.bazelrc` so that lowering the cap moves the watermark with it. (No watermark
on the repository cache — it has no size cap to place one against; the GC flags
bazel offers for fetched repos are age-based and belong to the repo contents
cache, which `build:ci` disables so the entry carries downloads only. Its number
is reported and read by a human.) This entry is the decision that needs the
data. Read the reported sizes after a few weeks of warm main-branch runs.

Done = one of: the sizes sit comfortably under the cap and this entry closes; or
the pressure is real and one remediation lands — lower
`--experimental_disk_cache_gc_max_size` for `build:ci` (stated once, as
`<digits>G`, which is the shape the step's reader and xtask's sync guard both
hold it to) so one entry cannot crowd
the whole GitHub budget, move the release-package step off the required check
onto the weekly `cache-canary` job (accepting that release-lane breakage is then
caught weekly rather than per-merge), or split the dev and release caches into
separately keyed `actions/cache` entries.

Code site (`TODO(bazel-ci-cache-pressure)`): `.github/workflows/ci.yml`, the
`Report bazel cache sizes` step.


## `bazel-ci-timings`

The bazel-optimization program's whole payoff claim rests on incremental runs
being cheap, and nothing has measured that. Record per-step CI durations for
~2 weeks of post-landing runs across the three commit shapes the program's test
plan named — docs-only, component-only, source — plus the per-target test times
the run summary already prints.

Done = the numbers are read and one of three outcomes is chosen: close (the
incremental floor is fine and the work paid off), reopen `crate-split` for a
tranche 3 per the reopen condition recorded there, or target the specific slow
suites the data names (cheapening the wasm engine tests with a shared engine or
precompiled guests is the obvious candidate).

What that candidate is worth for `//brenn-server:brenn-server_test`, on a
developer machine, 2026-11-23: the three Gmail body bound tests
(`brenn-server/src/wasm_dispatch_tests/google_gmail_body_e2e.rs`) each build a
rig for every one of 33 message shapes, and every rig compiles the guest
component afresh. Everything a shape does outside building its message — the
rig, the call and the assertions — took 0.9 s a shape, about 30 s over one
test; the three tests run side by side, so that is about half of the target's
58 s test run. The 30 s is the most a shared engine or a component cache could
save there: the guest compile's own share of it was not isolated. It was
measured under a debugger on one of the three tests, before the tests' fill
search was fixed, and not re-measured after; the fix did not touch it.

Separate from `bazel-ci-cache-pressure` on purpose: the two read-outs share a
cadence but answer different questions — durations here, cache saturation there
— and they prescribe different remedies.

Code site (`TODO(bazel-ci-timings)`): `.github/workflows/ci.yml`, beside the
`Report bazel cache sizes` step.


## `crate-split`

`brenn-lib` and `brenn-server` are each one `rust_test(crate = ...)` target over
a whole crate, so any source edit re-runs every test in it. On the CD runner the
brenn-server target took 472s at ~2,500 tests; it is at 1,996 and brenn-lib at
967 as the tranches land. Only
finer crates reduce that work — within-target partitions (wrapper targets,
libtest filters, sharding) all keep the whole crate in the input closure, so
they re-run exactly as much.

The program is four tranches. Tranche 0 (the cargo/xtask teardown) and tranche
1 have landed: `brenn-approval-rules`, `brenn-obs`, `brenn-ws-types` out of
brenn-lib, then `brenn-render` (319 tests) and `brenn-git` (now 77) out of
brenn-server. Tranche 2 is under way: `brenn-automation` (78), `brenn-db`
(129 — the connection handle, the base schema, and the `auth`, `conversation`
and `cost_samples` DAOs over it), `brenn-webhook` (57), `brenn-pwa-push`
(145) and `brenn-mqtt` (69, plus the 16-test mosquitto integration suite) have
left brenn-lib. Remaining:

- Tranche 1 residue: four leaf sinks stayed in brenn-server — `path_validate`
  (19 tests), `client_ip` (20), `cc_schema_drift` (5), `pid_file` (3). They
  share no through-line with each other or with the render cluster, and 47
  tests does not repay four crates' ceremony; each belongs with whichever
  tranche-2/3 crate its consumer lands in.
- Tranche 2, brenn-lib: `automation`, the data layer, `webhook`, `pwa_push` and
  the `mqtt` runtime have left. The seam that works on the `config` hub — sink
  the interface, raise the runtime — is now applied three times and is the
  prescription: what production code below the subsystem reads (its config
  blocks, the resolved types `ResolvedConfig` holds, and the data those carry —
  the webhook `SignatureScheme`, the push `EndpointPolicy` and VAPID keypair,
  MQTT addressing) stays in brenn-lib; the wire path rises into its own crate. Moving the aggregate
  above the subsystems instead does not work: `messaging` reads
  `config::{AppConfig, AppConfigRaw, LlmChatConfig, ServerConfig}` in
  production (brenn-lib's `messaging/{gates,config,remote}.rs`,
  `brenn-messaging-store`'s `store/targets.rs`, and `brenn-messaging`'s
  `lib.rs`, `chat_roster.rs` and `chat_provision.rs`),
  and the subsystems depend on `messaging`, so an aggregate above them is above
  `messaging` too and closes the cycle from the other side.
- The subsystems on that seam are done. `mqtt` cut where its extra edge said it
  had to: `messaging` and `access` production code parse MQTT addresses and
  validate topic filters, so `mqtt::{address, config, error}` stayed in
  brenn-lib and only the wire half — `service`, `connection`, `state`,
  `payload`, `egress` — rose. What is left in brenn-lib below `messaging` is
  the `config` aggregate itself and the leaf sinks
  (`token_bucket`, `mcp_tool_names`, `model_window_cache`, `runtime_dir`,
  `subprocess`), none of which repays a crate on its own. The usage cluster
  did repay one and has left: `brenn-usage-db` (32 tests) sits directly above
  `brenn-db`, owns `usage_sessions`/`usage_events`, and carries the CSV/JSON
  export writers with the row types they serialize.
- Tranche 2, brenn-server: `brenn-bootstrap` (401 tests) has left — the
  composition root with `cli` and `pid_file`, and the two boot-dependent test
  trees that had to move up with it (the tree then at
  `routes/surface/ws_tests.rs`, the surface
  boot harness, `wasm_dispatch/tests/e2e.rs`). The route it took is the
  prescription for the rest: the modules the root wires are `pub`, the fixture
  layers those tests are built on (`test_support`, `routes/surface/
  test_fixtures`, `wasm_dispatch/tests`) are `pub` behind brenn-server's new
  `testutils` feature, and the migration composition stayed below in
  `brenn-server/src/db.rs` so production and test open through one function.
  The root then shed its own biggest half: `brenn-messaging-boot` (339 tests)
  is the boot-time lowering of the messaging configuration — channel
  derivation, auto wiring, surface and consumer resolution, `build_messaging`
  itself — which referenced nothing else in the root, so it extracts *below*
  it. What stayed in `brenn-bootstrap` is the 62 tests that stand a whole wired
  server up (the surface WS round trip and the dispatch end-to-end family);
  they reach the lowering through its `testutils`-gated `test_fixtures`.
  `brenn-wasm-dispatch` (40 tests) followed it out, in the other direction:
  the dispatch task reads no server type, so it sits *below* brenn-server with
  its four guest fixtures, and only the three suites that also drive the tool
  executor and the repo-sync fixtures stayed (`brenn-server/src/
  wasm_dispatch_tests/`, built on the harness the lower crate exposes behind
  `testutils`). Still in brenn-server: the four `*_intercept` modules
  (`active_bridge/brenn_tools` dispatches into all four in production, which is
  why they belong to `active_bridge`'s tranche-3 treatment).
- Tranche 3: brenn-lib `messaging`, brenn-server `routes` and `active_bridge`.
  A first coupling pass over all three says none of them leaves whole:
  - `active_bridge` (482 tests) reads `tool_registry`, `repo_sync`,
    `idle_hooks`, `cc_schema_drift`, `mqtt_router`, `messaging_router`,
    `hooks`, `routes::upload::ResolvedAttachment` and all four `*_intercept`
    modules in production, and `state` and `routes` read it back. Taking it out
    means taking most of brenn-server with it; the cut has to be inside it.
  - `routes` holds the reverse shape: `state` holds
    `routes::{surface::SurfaceRuntime, remote::RemoteRuntime}` as production
    fields while `routes` reads `state` 47 times. Either those runtime types
    come down or `state` goes up; that decision is the first step of any
    routes tranche. Two of the three came down already. The attachment layer
    (`routes::attach`, 143 tests) was a pure sink — its whole production
    surface is `brenn-attach-proto`, `brenn-messaging`, `brenn-lib`,
    `brenn-obs` and `brenn-envelope`, with no reference to `state`,
    `active_bridge` or any sibling route — so it left as `brenn-attach-server`
    at `attach/server`, beside the proto and client crates it already shares a
    protocol with. `state.attach_registry`, `messaging_router`'s fan-out, the
    surface and remote routes and `brenn-bootstrap`'s `AppState` literal name
    it from above.

    `SurfaceRuntime` came down next, as `brenn-surface-server` at
    `surface/server` (123 tests): the whole boot half of `routes::surface` —
    the config lowering into runtimes, the attachment profile, the bindings and
    self-description documents, asset validation, the single-writer sweeps and
    the disconnected stamp — reads no `state` and no sibling route, so the cut
    ran *inside* what was then `routes/surface/mod.rs` rather than around it.
    What stayed in
    brenn-server is the part that needs `AppState`: `authorize_surface`,
    `surface_ws_handler`, `page.rs`, the conformance suite, and the rigs that
    stand a whole state up. The seam is the general one for this tranche —
    a `state` field's *type* can come down even when the route that reads
    `state` cannot.

    `RemoteRuntime` came down the same way, as `brenn-remote-server` (14
    tests): the `[[remote]]` lowering, the attachment profile, and the
    bearer-credential comparison read no `state` and no sibling route, so the
    cut ran inside `routes/remote/mod.rs`. `authenticate_remote` came down with
    them, taking the runtime map and the alert dispatcher as arguments instead
    of reading them off `AppState`, which keeps the whole uniform-401 posture
    (dummy token, one security event, one refusal) in one place. What stayed in
    brenn-server is `remote_ws_handler` and the three suites that stand a whole
    `AppState` up.

    Left of `routes`: `ws` (248 tests, which reads `state` 24 times and
    `active_bridge` 18), `webhooks` (43),
    `upload`/`file`/`redirector`/`target_handler` (86), `page` and the
    `AppState` halves of `surface` and `remote` — all of them
    `State<AppState>` handlers, and `ws`'s sub-modules are `impl WsConnection`
    blocks over a struct that holds `AppState`, so they cannot be split apart
    from each other either (the same inherent-impl constraint the messaging
    runtime hit). Nothing further comes out of `routes` without deciding who
    owns the state fields.
  - **What blocks the rest, stated once.** Every remaining brenn-server module
    is inside one production cycle through `AppState`. `state` holds
    `active_bridges`, `mqtt_event_router` and the route runtimes;
    `active_bridge` holds `mqtt_router::MqttEventRouterImpl` as a production
    field (`bridge.rs`), names `messaging_router::DeliveryBinding`
    (`bridge_io.rs`) and `routes::upload::ResolvedAttachment` (`user_send.rs`),
    and dispatches into the four `*_intercept` modules, `idle_hooks`,
    `cc_schema_drift` and `mqtt_subscribe`; and `mqtt_router` holds an
    `AppState` in its `OnceCell` router state, so active_bridge reaches
    `AppState` through it. The intercepts and every `active_bridge`
    sub-module (`brenn_tools` 126 tests, `compaction` 75, `cc_event_loop` 70,
    `bus_chat` 50, `permission_sync` 29, `tool_card` 10) take `&ActiveBridge`,
    so none of them is separable from the struct. Breaking any of it needs a
    decision that is design work, not extraction: either the late-binding
    routers stop holding `AppState` (a registry or a narrower context type), or
    the state fields' ownership is inverted. Both are out of bounds under the
    program's no-invented-abstraction rule.
  - The service layer below the bridge has left. `repo_sync` split at the
    reactor seam: its git plumbing (26 tests) and its clone/trigger vocabulary
    (4) went down into `brenn-git`, which now also carries the `pull` path the
    reactor, the hooks and the `git-repo-pull` tool all call; the reactor and
    the manager stayed in brenn-server, holding `ActiveBridges` as they always
    did. `brenn-hooks` (36) and `brenn-tool-registry` (62) followed the
    plumbing down, and `git-fixture` gained the scratch remote-and-clone
    helpers all three suites build on. Still in brenn-server from that layer:
    `repo_sync`'s reactor/manager half (45 tests), which is `active_bridge`'s
    tranche-3 problem.
  - `messaging` (1,032) has the same seam the three subsystems took: every
    back-edge into it from `access`, `config`, `mqtt`, `webhook`,
    `repo_sync_cursor` and `tools` lands in `messaging::config` or in the value
    types in `messaging.rs` (`ChannelScheme`, `Urgency`, `WakeMin`,
    `ParticipantId`, `ChannelEntry`, `MessagingDirectory`, `gates`), so the
    addressing/config half stays and the runtime (`publish`, `store`, `db`,
    `dispatcher`, `subscribe`, `query`, `ingress`, `edit`, `remote`, `system`,
    `live`, `conversations`, `chat_*`, `reconcile`) rises with the messaging
    DDL set. All three layers have landed: the below-facing vocabulary is
    `brenn-lib/src/messaging/` (`addressing`, `config`, `directory`, `gates`,
    `identity`, `remote`, `test_support`, 967 tests with the rest of brenn-lib),
    the persistence layer is `brenn-messaging-store` (277), and the engine is
    `brenn-messaging` (470), which glob-re-exports the vocabulary so the moved
    code's own paths resolve — callers name the vocabulary through
    `brenn_lib::messaging`. The engine had to rise as one crate: every runtime
    module is an `impl Messenger` block, and Rust forbids an inherent impl on a
    foreign type, so there is no smaller compiling slice. `repo_sync_cursor`
    rose with it, since it reads `messaging::db` in production.

    The store split is the one cut that constraint leaves: `db`, `store` and
    `ingress` name `Messenger` nowhere, so they sit below the engine and stay
    cached on an engine edit. `brenn-messaging` binds the three modules at its
    crate root privately, so the engine's own `crate::db`/`crate::store`/
    `crate::ingress` paths resolve; every crate above names
    `brenn_messaging_store` directly, which is what keeps the store edge visible
    in the BUILD files and cacheable per crate. The two crates whose *whole* use
    of messaging was the tables — `brenn-mqtt` and `brenn-pwa-push` — repoint at
    `brenn_messaging_store::` and drop the engine dependency outright. What is
    left in the engine is the `impl Messenger` blocks plus `format`,
    `dispatcher`, `testutils` and `repo_sync_cursor`; splitting any of it needs
    the inherent-impl problem solved, not a coupling map.
  - `brenn-bootstrap` was the fourth target over the ~300-test criterion and is
    the one that opened. Its `messaging/` subtree had **zero** `crate::`
    references — the lowering reads `brenn-lib`, `brenn-messaging`,
    `brenn-server` and the surface crates and nothing of the root — so it left
    as `brenn-messaging-boot` with no cycle to break and nothing to invert. The
    only edges the other way were the root's two production calls
    (`messaging_configured`, `build_messaging`) and three of its test modules
    reaching the boot fixtures, which is what the new crate's `testutils`
    feature is for.
- **Where a subsystem's DDL lives is settled.** A crate's migration set covers
  exactly the tables its own production code touches; the DDL lives in the
  lowest crate whose production code writes the table; every composition point
  that opens a database runs the sets for everything it wires and nothing else.
  A set a crate owns is `run_*_migrations`; a composition of several crates'
  sets is `run_*slice_migrations`, so the two never share a name. So
  `brenn_db::run_migrations` is base + `pwa_push_subscriptions` (that one
  because `unenroll_device` deletes its rows inside the unenroll transaction),
  `brenn_usage_db::run_usage_migrations` is the two usage tables,
  `brenn_lib::db::run_slice_migrations` composes both of those,
  `brenn_messaging_store::db::run_slice_migrations` adds the messaging tables on
  top, `brenn_messaging::slice::run_slice_migrations` adds
  `brenn_messaging::repo_sync_cursor::run_repo_sync_cursor_migrations` (the
  advance cursor, whose only production writer is the engine's
  `upsert_and_enqueue`), and `brenn-server/src/db.rs`'s
  `run_server_slice_migrations` composes that with automation. A crate that
  extracts takes its DDL and
  its registration obligation with it — the usage set moved with
  `brenn-usage-db` and the messaging set with `brenn-messaging`, then down again
  with `brenn-messaging-store`.

**The residue against the ~300-test criterion**, for the gate that accepts or
rejects it: `brenn-server` (1,996) and `brenn-lib` (967) are blocked by the two
cycles written down above, `brenn-messaging` (470) by the inherent-impl
constraint, and `brenn-messaging-boot` (339) is over the count but not over what
the count was a proxy for — it runs in 0.39s locally, ~8s at the repo's measured
CD factor, against `brenn-server`'s 472s that started this program. Test count
was the criterion because no timing data existed; the timings now in each
target's `size` comment are the better unit, and every target except the three
blocked ones is inside a `small` budget.

**Accepted at the 2026-08-13 follow-up gate**, on the first real CI
measurements: `brenn-server_test` runs ~100s there against the 472s that opened
this program, `brenn-bootstrap_test` ~94s, and the whole `make bazel-check`
9m33s. Both residue targets sit at the top of the tree, so nearly any source
edit re-runs both — that pair, running in parallel, is the incremental floor,
and only the deferred state-ownership inversion lowers it. Reopen condition: if
the `bazel-ci-timings` read-out shows typical incremental runs dominated by the
residue targets, commission the state-ownership/registry design cycle as a
tranche 3; otherwise this entry closes with the residue standing.

Every extraction is monotonic: a module whose dependency cycle will not break
cleanly stays put and is recorded rather than forced apart with an invented
abstraction layer. Per tranche, the sum of executed tests across new and
remaining targets must equal the pre-tranche count.

Two rules the bootstrap extraction paid for, to apply from tranche 3 on:
publish the items the crate above actually reaches, not whole modules — the
map-first step already enumerates that closure, and promoting a module
wholesale hands clippy lints (`len_without_is_empty`, missing `Default`) the
job of deciding what the public API is. And a first-party dependency that only
the `testutils` half of a crate names goes in `deps` through
`testutils_deps()` (`bazel/features/defs.bzl`), so the build edge tracks the
same condition the Cargo manifest's `optional = true` states.

Done = tranche 3 landed, or the residue recorded and accepted at a review gate.

Code sites (`TODO(crate-split)`): `brenn-lib/BUILD.bazel` and
`brenn-server/BUILD.bazel`, above their `rust_test` targets.

## `small-edit-recompile-fan-out`

A one-line source edit in a low crate recompiles most of the graph. Measured
on a developer machine with the `make check` timing recorder
(`docs/build-timing.md`), 2026-11-23: an edit in `brenn-lib` executed 244–245
spawns (Rustc 207–209 s and Clippy 139 s summed over parallel actions), in
`brenn-messaging` 116 (127.6 s, 95.5 s), in `brenn-wasm` 113 (125.6 s,
83.5 s). Each ends in `Rustc` (33–39 s) and `Clippy` (28–30 s) of
`//brenn-server:brenn-server_test`: a crate's compile takes every crate below
it, direct or transitive, as an input, and all three sit below `brenn-server`.
Which other edits cost the same is not measured. In those checks the test
run was served from cache, and that chain was 40–51 s of a 46–58 s check.
With the Gmail body fill search fixed, a check after an edit to `brenn-server`
itself, which re-ran `brenn-server_test`, took 99 s: 34 s compiling
`brenn-server` and its test crate (the chain's last links only, no low crate
recompiled) and 58 s running the test. When a small edit re-runs the test, the
run is the larger part; when the test is served from cache, the chain is most
of the check. About half of that 58 s run is not this entry's to cut: it is
what the Gmail body bound tests do for each of 33 shapes outside their fill
search, about 30 s; `bazel-ci-timings` says what that is made of, names the
remedy and gives the figure's limits.

Nobody has analysed whether it can be cut or by how much. Candidates:
`crate-split`'s tranche 3 (the state-ownership/registry inversion that would
let `brenn-server` shed modules); a narrower cut that takes the tests needing
few dependencies out of the `brenn-server` test crate; splitting very large
source files, if file size and not crate size turns out to be the cost — not
established either way. This is distinct from `crate-split`'s reopen
condition, which is about the residue targets' test *run* time on CI and
cannot fire from local records.

Done = the timing store is read for which edits recompile what and for how
long, and either a design names a cut with an expected saving in seconds per
small-edit check and it is built, or the entry closes with the numbers that
show no cut pays.

Code site (`TODO(small-edit-recompile-fan-out)`): `brenn-server/BUILD.bazel`,
above the `brenn-server` library's `deps`.


## `attach-upgrade-preamble`

`surface_ws_handler` (`brenn-server/src/routes/surface.rs`) and
`remote_ws_handler` (`brenn-server/src/routes/remote.rs`) each carry ~60
near-identical lines between authorization and upgrade: mint the session id,
open the push channel at `PUSH_QUEUE_FRAMES`, build `active_channels` /
`drain_notify`, build the `AttachSessionHandle`, read `session_caps()`,
`try_register`, turn both `RegisterRejection` arms into a `warn!` + 503, compute
`max_client_frame_bytes`, and fill the 17-field `AttachSessionParams`. They
differ in the account source (session cookie vs `remote:<slug>`), the registry
key, the surface-only build-id handshake and `last_detach` stamp, and the
`warn!` field names.

The cost is that `AttachSessionParams` gaining a field is two edits, and the
register-before-upgrade ordering — load-bearing against a check-then-register
race — is stated twice and can drift once. A third attacher copies one of the
two blocks.

What blocks a straight hoist is that the two handlers hold different runtime
types (`SurfaceRuntime` reaches its messenger through a method, the remote's
through a field), and the surface's handshake sits *between* register and
upgrade, so a shared `register_and_run` needs either a hook parameter or a
trait over the runtimes — an abstraction whose shape is a design question, not
a refactor. It is also the wrong moment: `routes` is a tranche-3 extraction
under `crate-split`, whose coupling map does not exist yet and which decides
which crate this seam belongs to.

Done = the tranche-3 routes work either lands the shared preamble in
`brenn-attach-server` or records why the two copies stay.

Code sites (`TODO(attach-upgrade-preamble)`): `brenn-server/src/routes/surface.rs`
and `brenn-server/src/routes/remote.rs`, above each handler.


## `bazel-fixture-list-guard`

Test targets declare, by hand, which WASM component fixtures they stage, each in
its own `data` list in its `BUILD.bazel`: the `WASM_TEST_SUITES` entries and
`brenn-wasm_test` in `brenn-wasm/BUILD.bazel`, `brenn-server_test`,
`brenn-wasm-dispatch_test`, `brenn-bootstrap_test` and
`//surface/server:server_test`. Each list was derived by reading that target's
sources for artifact stems, and nothing mechanizes the derivation.

Under-declaration is loud: a test that opens a component its target does not
stage panics on a missing runfile the first time it runs. Over-declaration is
silent forever. A suite that stops loading a component keeps the stale edge, the
all-to-all invalidation this narrowing removed grows back one commit at a time,
and the CI timings that `crate-split` is supposed to read get polluted by an
over-declaration nobody can see.

The durable answer is a guard reading `COMPONENT_NAMES`, `WASM_TEST_SUITES` and
`brenn-server_test`'s `data` out of the BUILD files and the `brenn_*` artifact
stems out of each target's sources, reporting both directions. What it needs
before it can be written is a derivation rule that is sound in both: stems reach
a suite through helpers it calls (`replay_artifact()` in
`brenn-wasm/tests/common/mod.rs` hardcodes `brenn_replay`), and not every
`brenn_*.wasm` literal is a fixture read — `brenn-server/src/router.rs` and
`surface/server/src/lib.rs` fabricate a `brenn_surface_kernel_bg.wasm` in a temp
dir, which no fixture target builds. A guard that demanded that one, or that
missed the helper-reached ones, would be worse than none: this gate's red has to
keep meaning the change is wrong.

Done = the rule is settled and the guard reports both directions with tests, or
this entry is closed with the argument for leaving the lists hand-held.

Code sites (`TODO(bazel-fixture-list-guard)`): `brenn-wasm/BUILD.bazel`, above
`WASM_TEST_SUITES`; `brenn-server/BUILD.bazel`, above the `brenn-server_test`
target; `brenn-wasm-dispatch/BUILD.bazel`, above its test target;
`surface/server/BUILD.bazel`, inside its test target's `data`.


## `wasm-guest-tests-unrun`

Twenty-six `#[test]` functions inside deployed WASM guest components have no
runner: 21 in `brenn-wasm/components/replay/src/lib.rs` and 5 in
`brenn-wasm/components/replay-generic/src/lib.rs`. Both packages declare only
`wasm_guest_cdylib` + `wasm_component`, so the wasm-platform clippy build
type-checks the test module and nothing executes it. The deleted `xtask test`
lane ran the root workspace only, so this predates the Bazel cycle rather than
being caused by it.

What is dark is not incidental: the replay component is the anti-replay gate in
front of the ingress, and its tests pin `parse_sent_at_ms` (Hinnant
days-from-epoch including pre-epoch and century-leap cases), `validate_client_id`
path-traversal rejection, nonce and timestamp shape validation, the
`parse_envelope` malformed-input arms, and the prune-gate predicate;
replay-generic's pin the big-endian `entry_key` layout, its chronological
ordering property, and `CAP < 4096` so the store returns 429 before the host's
scan trap returns 500. Every one of those is a silent-wrong-answer failure mode
in a component that ships.

`xtask/src/test_target_guard.rs` structurally cannot notice this: its rule keys
on a package declaring a `rust_library` or `rust_binary`, and these declare
neither. Stretching the guard to cover guest packages is the wrong fix — it
would demand a target that no rule can produce today.

Done = the tests run under a gate, or they are deleted with the argument for
losing the coverage. The tests are annotated "native, no WASM roundtrip" and
touch no host imports, so the cheap route is a host-target `rust_test` over the
logic module; the obstacle is that `src/lib.rs` also carries
`bindings::export!(Component with_types_in bindings)` and the generated
`bindings.rs`, which do not compile off wasm32 — so it needs either a split of
the pure-logic code into a host-buildable module the guest crate includes, or a
wasm32 test rule (which is the same missing rule work `surface-wasm-test-in-ci`
describes, without the browser half).

The guest SDK has no test target either: `brenn-guest` is a wasm32-only
`wasm_guest_library` whose bindings do not compile off wasm32, so its helpers
are tested only through real components under the `brenn-wasm` suites.
`brenn-wasm/tests/sdk_bytes.rs` runs, through the
`processor-sdk-bytes-test` fixture: `text_body` on text and non-text bodies;
`Message` and `Body` accessors (`as_text` on both arms, `json`,
`content_type`, `as_bytes`); the byte publish; `RetainedState` with a byte
codec; a stored body it cannot read, under both `StateLoss` answers by its
content-type check and under `FailActivation` by the codec's own decode error,
which reaches the same arm of `around_on`; and its `TextOnlyChannel` refusal
under both answers. A codec that refuses to encode is not run
(`test-missing-codec-encode-failure-loss-path`). The existing suites
run `json_body`, `publish_json`, the deferred ops, calls and
JSON `RetainedState` through real components. Still with no test of its own:
`calls::CallPort::call_json`'s refusal of a non-text reply — `Body::as_text`'s
non-text arm, which is run, behind a `?` on `try_call`'s reply, which the call
suites run; reaching the composition needs a fixture holding `calls` and a
wired non-text callee on every host's bindings.

Code sites (`TODO(wasm-guest-tests-unrun)`):
`brenn-wasm/components/replay/BUILD.bazel` and
`brenn-wasm/components/replay-generic/BUILD.bazel`, above the guest cdylib;
`brenn-wasm/components/guest/src/lib.rs`, above `CallPort::call_json`.


## `sw-registration-csp-blocked`

Both pages register the service worker from an inline `<script>`
(brenn-server/src/routes/app.rs, the landing page and the app shell), and the
CSP is `script-src 'self'` on every page (the surface relaxation only adds
`'wasm-unsafe-eval'`). Neither variant permits inline script, so both
registrations are dead lines and every app page load logs a CSP console error —
permanent noise that trains people to ignore the console.

The consequence is worse than noise. The served manifest hardcodes a
`POST /share-target` action (brenn-server/src/routes/statics.rs) and the worker's
fetch handler (frontend/src/sw.ts) is the only thing that answers it; nothing
server-side serves that URL. The only registration that actually runs is
`enablePush()` (frontend/src/push.ts), reached solely from the user-gesture menu
item — so on a device where push was never enabled there is no worker at all,
and an OS share into the installed PWA lands in the global 404 fallback, which
logs an `UnrecognizedUrl` security event against the user's own IP. That chain
is code-verified only: nobody has exercised a share from an installed PWA, so
the fixing cycle's first job is confirming the live behavior.

Needs a design call before it can be built: where registration should live
(module entry versus a shared external snippet — the landing page loads only
`nav-on-message.js`, the app page `main.js`), whether the `{ scope: "/" }`
option must match `push.ts`, and the open question of whether the landing page
needs a worker at all.

Done = the worker is registered on page load by CSP-legal means (an external
script, no inline) on whichever pages the fixing design decides need one, at
minimum the app shell; both inline `<script>` registration lines are gone; the
app page's console is clean; and a share into an installed PWA has been verified
live to reach the worker.

Code site (`TODO(sw-registration-csp-blocked)`): brenn-server/src/routes/app.rs,
both inline registration sites — `landing_page` and `render_app_shell`.



## `build-test-count-guard`

Every `rust_test` size rationale in the tree states a test count ("745 tests",
"967 tests", "77 tests") and nothing holds those numbers to the sources. They
are also the ledger the review chain does its conservation arithmetic against
when tests move between crates, so a count that is approximately right stops
being useful as a check. Two of them drifted by two — in opposite directions —
inside a single round, when a helper and its tests moved from brenn-messaging
to brenn-lib and neither comment followed.

The obvious guard — parse the `N tests` figure out of the comment above each
`rust_test` and compare it against the test attributes under that crate's `src/`
— needs a derivation rule the tree does not have. Attribute counting is not the
executed count: ts-rs's derive emits one `export_bindings_*` test per exported
type (brenn-ws-types runs 105 with 71 hand-written), and any future derive that
generates tests widens the gap. The guard has to either model the generators or
read counts from a run, and which of those the repo wants is the open question.

Done = a gate fails when a stated count does not match what the target runs, or
the counts are removed from the comments in favour of something checkable.

Code site (`TODO(build-test-count-guard)`): `brenn-lib/BUILD.bazel`, above the
`brenn-lib_test` target.


## `unused-crate-deps-gate`

Nothing in the tree flags a declared dependency that no source names: there is no
`unused_crate_dependencies` lint configured anywhere, in `.bazelrc`, in any
`rustc_flags`, or as a crate-root attribute, and no udeps-style manifest sweep.
A spurious dep is therefore invisible to `make check` forever.

The driver is that every crate extraction hand-copies a dep list from the crate
it was cut out of, and the copies are not re-derived from the sources that
survived the cut. One already shipped: `surface/server` was declared with
`//brenn-obs` in `FIRST_PARTY_DEPS` and two `brenn-obs` lines in its
`Cargo.toml` while no file under `surface/server/src/` ever named `brenn_obs` —
the `AlertDispatcher` uses that justified it stayed behind in `brenn-server`.
That was caught by a human reading the diff, not by a gate, and the remaining
`crate-split` tranches cut more crates the same way. The cost of a miss is a
permanent invalidation edge: every edit to the phantom dependency recompiles the
crate, re-runs its tests, and cascades into everything above it.

Two open questions decide the shape. Which mechanism: `unused_crate_dependencies`
as a rustc lint, which would have to reach every `rust_library` in the build
(a repo-wide `rustc_flags` in `.bazelrc` or an aspect, since there is no single
crate root to annotate), versus a manifest-level sweep over the `Cargo.toml`
files, which are advisory here — Bazel is the build of record — and so would
check a second copy of the truth rather than the one that matters. And how to
absorb the existing violations across ~30 crates, whose count nobody has
measured; the lint's known false-positive shapes (deps used only by macro
expansion, by `cfg`-gated code, or re-exported without being named) may need
per-crate allowances, and a gate that has to be suppressed in a dozen places is
noise rather than a check.

No code site: this is a repo-wide build concern with no single place the comment
would belong, so the entry lives here only.

Done = a gate fails when a crate declares a dependency its sources do not use,
with the existing violations either cleared or explicitly allowed; or this entry
closes with the measurement that says the false-positive rate on this tree makes
the gate worse than the hand audit.

## `register-page-invite-oracle`

`GET /auth/register` returns a bare 404 whenever the `invite_codes` table holds
no unused row (`brenn-server/src/routes/register.rs`, the `has_unused_invite_codes`
early return). That is the steady state — prod has two codes, both consumed — so
the `Register` link that `brenn-server/src/routes/login.rs` renders
unconditionally on the login page leads to a dead end for every visitor.

The same branch leaks a bit of live server state to anyone on the internet:
200 vs 404 answers "is an onboarding window open right now?" without a session.
It is not an access path — the code is 16 bytes from a CSPRNG, and a wrong code
on `POST` raises `AuthFailure` for fail2ban — but the response varies with
internal state, and the leak is *silent*: this branch deliberately does not log
("this is NOT a security event"), while the global `not_found` fallback logs
`UnrecognizedUrl` for every other unrouted path. Probing this one endpoint is
the only free probe on the pre-auth surface, which cuts against the
§5 policy in `docs/security-posture.md` that unrecognized requests are a
defensive signal.

The fix is to make the response invariant to invite state: always render the
form (or a neutral invite-only page that does not reveal whether a code is
outstanding) and let `POST` remain the only path that distinguishes valid from
invalid. `POST /auth/register` is already reachable regardless of what `GET`
returns — the route registers `.post(register_submit)` unconditionally and the
handler never consults `has_unused_invite_codes` — so this adds no new
attacker-reachable surface. A submission with no invite outstanding redirects to
`?error=invite` like any bad code and logs the `AuthFailure` that today's 404
suppresses.

Two things this entry does not cover. The unconditional
`alert(AlertSeverity::Info, "Registration attempt: ...")` at the top of
`register_submit` fires before any validation, and the alert limiter is a single
severity-blind global window (10/60s in prod), so cheap garbage `POST`s can
starve `Critical` alerts; that is a separate concern about the alerting contract,
not about this page. And whether the neutral page should exist at all, versus
always showing the real form, is a UX call for the operator — showing the form
means a stranger can submit codes at a server with no open invites, which is
arguably the fail2ban signal we want rather than a cost.

Code sites (`TODO(register-page-invite-oracle)`):
brenn-server/src/routes/register.rs, at the `has_unused_invite_codes` early
return in `register_page`; brenn-server/src/routes/login.rs, at the
unconditional `Register` link in `login_page`.

Done = `GET /auth/register` returns the same status regardless of whether an
unused invite code exists, and the login page's `Register` link leads somewhere
that explains itself.

## `dsl-doc-examples-ungated`

`docs/config-dsl.md` carries ~26 fenced DSL blocks. Exactly two are held
against anything, both in `brenn-lib/src/config/tests/config_files.rs`: the
`Chrome` spec (`the_dsl_doc_transcribes_the_chrome_spec_verbatim`, which
compares the block to `config/specs/chrome.brenn` byte for byte) and the
`GmailTools` providing class (`the_dsl_doc_providing_class_compiles`, which
compiles the block as a packaged module beside one instance of it). Every other
snippet is prose: the
`channel` declaration, the tuning form, the consumer and surface instances, the
`agent` block with its `mount`/`mcp_server`/`subscribe` tails, the `assembly`
block, and the `acl` matcher-tail example. Nothing parses them.

So a key-set or grammar change — renaming a body key, dropping a `CONSUMER_KEYS`
entry, retiring the free-`io` form, changing a binding arrow — leaves the one
reference an operator copies from full of examples that no longer compile, and
no gate notices.

`docs/claude-accounts.md` is in the same position and is the worse case: its
three snippets are the copy-paste path for standing up an account under
pressure, and a second spelling of the same declaration — `agent
PersonalAssistant()`, an empty parameter list the grammar accepts and nothing in
the tree writes — survived in `config-dsl.md` until a human reviewer read it.
Whatever shape this takes covers both documents.

What makes this more than mechanical: most snippets are fragments, not
documents. A `channel` block alone is not a loadable root (a durable channel
needs a uuid pin; a root needs server keys), so gating them means deciding what
a wrapping root looks like, whether the fixture or the doc is the source of
truth, and which snippets are normative versus deliberately illustrative. That
is an authoring decision about the document, not just a test to write.

Two shapes to weigh. (a) Self-contained snippets move to fixture files (e.g.
`docs/examples/*.brenn`), join the format and compile gates by glob, and the doc
transcribes them under a table-driven version of the existing
transcription test. (b) The doc stays the source and a harness extracts each
block, wraps it in a minimal root, and compiles it — no duplication, but the
wrapping is machinery the doc's author cannot see.

Code site (`TODO(dsl-doc-examples-ungated)`):
brenn-lib/src/config/tests/config_files.rs, on the transcription test that
gates the `Chrome` block.

Done = every block in `docs/config-dsl.md` and `docs/claude-accounts.md` that is
presented as compilable is compiled by `make check`, and the blocks that are not
are marked as fragments in the prose.

## `surface-fault-report`

Every surface component state machine takes the same two steps on a port
delivery it does not like: it reports a malformed body as one operator log line
naming channel, sender and message id, and it reports a latest-wins window
carrying more than one new message as a `push_depth` misconfiguration. Both
lines are deliberately identical across components so a buggy publisher is
grep-able the same way whichever component caught it.

They used to live in one place, `surface/component-support`, which is gone with
the dom carrier. Each migrated kind spells both itself, because a page-hosted
component compiles for wasm32 against the guest crate universe and the shared
home was a root-workspace crate with host-only dependencies. Five copies of a
line whose whole point is being one line is the failure mode this exists to
prevent.

The shape is a guest-side home — the guest SDK, or a small crate in the guest
workspace beside it — holding the report struct, its `log_message`, and the
latest-wins window report, taking the raw envelope JSON the SDK's window hands
over.

Code sites (`TODO(surface-fault-report)`):
`surface/components/mode-clock/src/logic.rs`, above the two local copies;
`surface/components/protobar/src/logic.rs` and
`surface/components/meeting/src/logic.rs`, above each one's own copy of the
report; and `surface/shell-kit/src/lib.rs`, above the shell kit's
`latest_wins`, which links in both crate graphs and which chrome's layout fold
reaches through the kit's `latest_text`.

Done = one spelling of each line, reachable from a page-hosted component, and
every migrated kind's copies deleted.

## `surface-guest-mount-idiom`

Every page-hosted UI kind hand-copies the same ~25 lines of mount bookkeeping:
an `Option<View>` field, a `view()` accessor whose `expect` string is
byte-identical in four crates, and a mount arm in the activation handler that
builds the view. The design's promise is that a UI kind is a `Processor` impl;
what a kind actually reproduces from an example is a `Processor` impl plus that
idiom, and an out-of-tree author gets no help with it from the SDK.

Two shapes, and choosing between them is the work: a `dom::Mounted<V>` cell in
the guest SDK (a data type; every kind keeps its own mount arm), or a
`Processor::mount()` trait method that `export_processor!` dispatches to when
the activation names `brenn_guest::MOUNT`, leaving `receive` to see only deliveries and
gestures. The second is the better shape and is a change to the guest SDK's
`Processor` trait — the first-class out-of-tree extension surface — so it wants
a design cycle rather than a drive-by: it moves what a component author must
implement, and neither the SDK nor the kernel can name the instance or the kind
in the panic message today, which is the other half of what makes the copied
`expect` unhelpful.

The idiom is now hand-copied outside this repository as well: the DOM component
in `brenn-component-demo` reproduces it from an in-tree example, which is what
an out-of-tree author has to do. So the SDK-owned lifecycle has a customer whose
copy no change here can update.

Code sites (`TODO(surface-guest-mount-idiom)`):
`brenn-wasm/components/guest/src/lib.rs`, at `brenn_guest::MOUNT`.

Done = one home for the mount lifecycle in the SDK, and the five kinds' copies
of the `Option<View>`/`expect`/mount-arm idiom deleted.

---

## `surface-envelope-json-memo`

A served window is retained context followed by what is new, so encoding
envelopes where an activation is lowered for its guest — the whole envelope for
a 0.1.0 instance, its header for a 0.2.0 one — re-encodes the retained prefix
on every activation,
and re-encodes the same envelope once per subscribing instance. On the page's
wire (attach v5) a delivered row is its header as JSON inside the frame's
header and its body as raw bytes after it (`attach/proto/src/wire/v5.rs`), so
the header is decoded from JSON at frame parse and that text discarded, and no
whole-envelope JSON is on the wire at all. The
steady-state cost per envelope is one decode plus (retain_depth × activations ×
subscribers) encodes, on the browser's delivery hot path — work that grows with
the product of retain depth and message rate rather than with new messages. It
is invisible at today's depths and shows up as main-thread jank exactly when
someone widens a retain window to survive a longer outage, which is the sizing
knob the message-bus doc tells them to reach for.

The fix is memoisation: keep the JSON beside the envelope in the channel store
entry, and clone it at window assembly. The wire carries only the header's
text, in the shape a 0.2.0 instance is handed (`HeaderShape`, which
`MessageEnvelope::to_header_json` writes), so keeping wire text can serve the
0.2.0 lowering only; the whole envelope a 0.1.0 instance is handed can only be
computed at insert. That changes `attach/client`'s store
entry and `ServedWindow`, which is vocabulary shared with the non-surface attach
client and which the envelope-lowering design deliberately left holding decoded
envelopes — so it wants a design cycle, not a drive-by.

Code sites (`TODO(surface-envelope-json-memo)`):
`brenn-activation/src/lib.rs`, at `Activation::lower_v0_1`'s
`to_envelope_json`, and `surface/kernel/src/dom.rs`, at `activation_to_js`'s
`to_header_json`.

Done = an envelope is encoded once per page lifetime, and a wider retain depth
costs no extra encoding.

---

## `surface-instance-counter-column-action`

`InstanceCounters` has three columns and is documented as a struct that admits
new ones on a stated rule, but the kernel action that reaches the counters names
its column in the variant: `KernelAction::CountActivationFailure { instance }`,
executed as `bump_instance(instance, |c| &mut c.activation_failures, 1)`. The
executor re-supplies a field selector the action could have carried. Every
further column decided host-side therefore costs a new variant, a new executor
arm, and an appended action in every pinned effect vector in the kernel's logic
and session tests — while the generic form,
`CountInstance { instance, column: InstanceColumn }` with one enum-to-selector
match in the executor, costs that match once and nothing per column after.

Deferred rather than done in place because the action's name and its executor
line are what the counter's design specifies, and there is no second host-side
column pending: the generic shape is worth deciding with the column that needs
it, not speculatively ahead of it.

Code sites (`TODO(surface-instance-counter-column-action)`):
`surface/kernel/src/logic.rs`, at `KernelAction::CountActivationFailure`.

Done = one counting action carrying its column, one executor arm, and a new
per-instance column reachable from the kernel core without a new variant.

## `model-picker-lock-heuristic`

The input bar locks the model picker whenever the server offers exactly one
model (`renderModelPicker` in `frontend/src/components/input-bar.ts`), reading
"one offered" as "one allowed". Those are the same thing only when the offered
list was narrowed by the app's allow-list.

They come apart when the model cache is stale: with two models allowed and only
one of them in the cache, the client is offered one entry, locks the picker, and
labels it with the model actually in effect — which may be the other one, absent
from the list, so the label shows a raw alias with no description. The user
cannot then select the allowed model the server did offer.

Reachable only until the app's next spawn refreshes the cache, and the server
already warns per spawn about allow-list entries CC did not report. What to do
instead is a UX question rather than a bug fix: whether a one-entry list should
stay lockable, become selectable (today `cycleModel` refuses lists shorter than
two), or hide the picker when the effective model is not among the offered ones.

Code site (`TODO(model-picker-lock-heuristic)`):
`frontend/src/components/input-bar.ts`, in `renderModelPicker()`.

Done = the picker is inert only when the model it shows is genuinely the only
one the user may select, and the mixed case has a stated behavior.

## `per-app-model-preference`

The browser's model preference is a single origin-wide key —
`preferredModel` in `LocalSettings` (`frontend/src/settings.ts`), persisted
under `brenn-settings`. Apps are all served from `/app/<slug>` on that one
origin, so the key is shared across every app the user opens.

That was harmless while every app offered the same CC-reported model list. A
per-app allow-list breaks the assumption: opening an app whose `models` list
excludes the stored preference clears the preference — correctly, for that app
— and thereby un-prefers the model in every other app too. The more apps adopt
`models`, the more routine the collision.

The shape of the fix is a per-app map, `preferredModels: Record<string, string
| null>`, indexed by the app slug the component already holds. What needs
deciding first is what happens to the single stored key on the first load
after the change (drop it, or seed every app from it) and whether a preference
is really per-app rather than per-app-per-user, which is a product question
about how the picker is meant to feel.

Code site (`TODO(per-app-model-preference)`):
`frontend/src/components/app.ts`, in `resolveCurrentModel()`.

Done = the preference is stored and cleared per app, and a clear in one app
provably leaves another app's preference intact.

## `example-check-precommit`

`make example-check` (the out-of-tree authoring example under
`examples/component`) is a CI step but not a step of `make check`. The example
runs in its own Bazel output base, where brenn's closure is built under the
canonical repository name `brenn+` — a different action key from brenn's own
targets, so the disk cache never bridges the two and every commit touching
`brenn-dsl`, `brenn-guest`, `brenn-envelope` or their closure would compile
those crates a second time at the pre-commit hook. No number for that cost
exists yet.

Code site (`TODO(example-check-precommit)`): `Makefile`, on `check:`.

Done = after ~2 weeks of CI runs, the step's warm-cache wall-clock is read from
the run summaries and the decision is in the Makefile with the number that made
it: under one minute it joins `check`; over, the number is recorded in the
comment and it stays out.

## `npm-audit-precommit`

`npm-audit` is out of `make check`. It is the only advisory gate over the
`frontend`, `surface` and `e2e` npm trees and it has no CI job, so while it is
out nothing audits them — `make npm-audit` still works and has to be run by
hand.

It came out because npm's `/-/npm/v1/security/audits/quick` endpoint spent a
full day timing out and returning 503, which failed the pre-commit hook on every
commit in the repo regardless of what the commit touched. Removing it was the
operator's call, taken to unblock work, and is meant to be temporary.

Code site (`TODO(npm-audit-precommit)`): `Makefile`, on `check:`.

Nothing forces this closed: no CI job runs `make npm-audit`, no date expires the
removal, and the only thing standing between the trees and an indefinite gap is
someone reading this entry. Whether the forcing function is a scheduled CI job
(a new cron, which `.github/workflows/ci.yml` couples to xtask's cron-sync
guard, plus a call on whether an npm advisory reddens the repo's CI) or a dated
re-check is an operator call, not one to take while closing a review.

Done = `npm-audit` is back in the `check:` prerequisite list and in its echo
line, a run of `make check` passes with it, the `make check` sentence under
"Code Standards" in `CLAUDE.md` lists npm audit again with the temporary-gap
clause removed, and the operator has said whether a scheduled CI run of
`make npm-audit` is wanted alongside it.

## `ceiling-principal-ids`

`config.principals` is a `Vec`, and the ceiling check addresses a principal by
its dotted handle across three structures that have to be kept in step by hand:
the authorities map, the `unstated` set, and the cached parent chains the two
suggestion builders read — plus the name→index map `principal_order` builds and
throws away. One `Vec` indexed by an id would carry all four, and every lookup
allocates a dotted string on a boot path to reach it.

A `PrincipalId(usize)` beside `StampId`, resolved at resolution where the
name→index map already exists, would make the authorities a `Vec` indexed by
id, the chains a parent walk on demand, and every lookup an index. What has to
be decided first is whether `RPrincipal.parent` and `RStamp.under` carry an id
or a `HandlePath`: they are the record a refusal reads a name out of, and the id
form means the record no longer carries the spelling the document wrote.

Code site (`TODO(ceiling-principal-ids)`): `brenn-dsl/src/derive.rs`, at
`check_ceilings`.

Done = a principal is reached by id and no structure keyed by a principal's
dotted name survives in `derive.rs`.

## `config-fit-test-lowers`

`config_fit_test`, `config_fit_refusal_test` and `library_module_test` all run
`dsl_cli check` (`bazel/wasm/defs.bzl`), which is `brenn_dsl::compile` — parse,
resolve, derive. Lowering lives in `brenn-lib` (`config/dsl_lower.rs`), which
`brenn-dsl` cannot depend on, so every lowering-only refusal is invisible to
these gates: for brenn's own fixtures and for every out-of-tree bundle's CI.

What that class holds: a string where a value position wants an integer, an
integer out of range for its key, a negative depth, an unparseable
`bind_address` or log level, a stray `send_rate` key, the union-vocabulary
maskings (`noise` on a webhook subscription, `amplification` on a surface
binding), a webhook with no `signature` block or an unknown scheme, and an
unknown attachment handler type. The path that lowers is `brenn config-check`,
which the installers run before the stop and which `make check` runs over the
shipped roots; an out-of-tree author's first reader for this class is their own
boot or their installer.

A different gap from `library-module-body-gate`, which is about an assembly body
no root stamps, and the two cross-refer.

Why it is written down rather than done: closing it is a choice with costs on
both sides. Running `brenn config-check` from the gate means an out-of-tree
bundle builds the whole brenn binary to check a config, and every fixture root
has to be a lowerable document — server keys and all, where today's refusal
fixtures are minimal roots that only compile. Moving lowering down into
`brenn-dsl` is not possible; it reads the domain crates' types. A third shape, a
`dsl_cli lower` linking `brenn-lib`, puts the domain crates behind the DSL
binary every out-of-tree build already compiles. Which is right depends on what
the fit gate is for.

Code site (`TODO(config-fit-test-lowers)`): `bazel/wasm/defs.bzl`, at
`_check_args`.

Done = a lowering-only refusal in a fixture root fails the fit gate in CI, or
the entry records the argument for leaving lowering to `config-check` and the
gate's docstring says so.

## `replay-epoch-host-io`

The replay world's wall budget (`REPLAY_EPOCH_DEADLINE_TICKS`, ≈ 30 s) has to be
sized for honest host I/O, not just guest misbehavior. A wasmtime epoch deadline
is wall clock across the whole guest call, including the time the guest is parked
in a host import doing SQLite work, so the budget's floor is set by
`store::KV_BUSY_TIMEOUT_MS` (5 s) plus a starved guest thread — which is why it is
30 s and not the ~1 s the guest's own measured worst case (69 ms for the most
expensive single check locally, ~1.5 s extrapolated to the CD runner) would
want. The
cost is paid in production: `ReplayComponent::check` runs under the per-endpoint
mutex, so the budget is also the head-of-line blocking window for every inbound
webhook on that endpoint, and a wedged guest holds it for the full 30 s.

The two constants are also in latent conflict for whoever tunes them next: raise
`KV_BUSY_TIMEOUT_MS`, or lower this deadline back toward the guest's own worst
case, and honest traffic starts trapping — which `check` turns into a panic and
the webhook route into a 500. The floor itself is now held by a const assert
(`replay_wall_budget_clears_the_store_lock_wait`), so that edit fails to compile
rather than shipping; what is still open is the reason the floor exists at all.

Closing it means separating the two budgets: stop the clock the guest is charged
for while it is inside a host store import (pause or re-arm the epoch deadline
around the import boundary), so the wall budget can go back to bounding guest
stalls at something near the guest's own worst case, and store contention is
bounded by `busy_timeout` alone. Whether wasmtime's epoch API supports that
cleanly for a synchronous host call, and whether the processor world wants the
same treatment, is the design question.

Code site (`TODO(replay-epoch-host-io)`): `brenn-wasm/src/lib.rs`, at
`REPLAY_EPOCH_DEADLINE_TICKS`.

Done = the replay epoch deadline is justified by guest behavior alone and no
longer has to clear `busy_timeout`, or the entry records why charging host time
to the guest budget is the right trade and the constant's doc comment says so.

## `wasm-test-wall-time-baselines`

Every `//brenn-wasm` test target is `size = "large"`, so all 20 share one 900s
ceiling and no suite has a wall-time regression signal any more. The measured
baselines live in a comment in `brenn-wasm/BUILD.bazel` (median suite ~16s
locally, heaviest 27.8s), which nothing reads: a suite that gets 10x slower —
a replay fuel/epoch regression, a fixture rebuilt per test instead of once —
passes silently until it crosses 900s, which is also the hang-detection latency
for a 3s suite.

The family sizing itself is not the thing to undo. At the ~21x local-to-runner
factor this repo has measured, ten of the suites do not fit `medium`/`moderate`,
so a per-suite `timeout` split buys the signal back by putting the median suite
one fixture away from a CI timeout.

What is wanted is the baselines as data rather than prose, plus a check that
reads a suite's reported wall time and fails when it exceeds its baseline by a
chosen factor. The design questions are where the data lives (a dict in the
BUILD file consumed by the test rule, or a file a `make check` step reads
alongside `bazel-testlogs`), what factor is tolerable given that the CD runner's
own factor varies (~7x observed for `replay_engine`, ~21x assumed), and whether
it gates or only reports — a gate that flakes on runner load is worse than the
prose.

Code site (`TODO(wasm-test-wall-time-baselines)`): `brenn-wasm/BUILD.bazel`, at
the family sizing comment.

Done = a suite that regresses its recorded baseline by the chosen factor fails or
reports in CI, or the entry records why per-suite wall time is not worth tracking
and the BUILD comment stops claiming a regression would be noticed.

## `reload-refusal-kinds`

A refused reload reports its reasons as `refusals: Vec<String>` in the
`brenn:config.status` body, and two grammars share that list with opposite
remedies. A line ending in "this change needs a restart" means the document is
good and the running process cannot walk to it, so bouncing the service applies
it. A compile diagnostic, or one of boot's environment asserts ("Refusing to
start (fail-fast on invalid config)"), means the document or the host is wrong
and a restart makes it worse. The stated audience for these bodies is an LLM,
which today can only tell them apart by substring-matching prose that is free to
be reworded.

What is wanted is the remedy carried as data — a kind beside each line
(`needs-restart` / `invalid-document` / `environment`) — so a reader branches on
a field. That is an incompatible reshape of a body whose schema is declared an
additive contract with a version of its own, so it wants the `v` bump and the
reader vocabulary decided together rather than in a patch.

Code site (`TODO(reload-refusal-kinds)`): `brenn-messaging/src/config_reload.rs`,
at `ReloadStatus::refusals`.

Done = a refused outcome states its remedy in a field, `v` reflects the reshape,
and the two producers in `brenn-bootstrap/src/reload/driver.rs` classify rather
than concatenate.

## `system-participant-noise-inert`

A `[[channel]]` tuning block may carry `noise`, and on a
`brenn:tools/<tool>` request channel nothing reads it: the only substrate
subscriber there is the tool executor, folded in as a system participant, and
`fold_spec_subscriptions` writes the rung the participant's spec states, not
the block's — `Silent` for every participant but the MQTT egress one
(`system:mqtt-outbound`, `Alarm`), so the block's `noise` is inert on every
system family, `brenn:egress/mqtt/<client>` included. So an operator who sizes a request channel and asks
for `noise = alarm` on its overflow gets silence, and `noise = fatal` there is
accepted and ignored — while the same rung on a `brenn:tool-results/<slug>`
block is now inherited by the consumer's folded-in subscription and `fatal` is
refused. The two reserved namespaces disagree about what a block's `noise`
means.

The fix is a choice, and it is not the tool substrate's alone: every system
participant on every family folds through the same site. Either the folded
subscription inherits `ch.noise` the way `inbox_subscription` does — which means
deciding what an alarm on a system participant's cursor should do and extending
the backend-`fatal` refusal to those families — or `noise` is refused on the
blocks whose subscribers cannot enact it, and `docs/message-bus.md` §2.7 says
which families those are.

A `Silent` system participant's drain also logs and counts what it steps
over (`Messenger::count_stepped_over`, into the same tally `drop_counter`
reads), because the `Silent` rung counts nothing. Enacting a system participant's rung
must replace that count, or one loss would be counted twice.

Code sites (`TODO(system-participant-noise-inert)`):
`brenn-messaging/src/system.rs`, at the `SubscriberEntry` built by
`fold_spec_subscriptions`; `brenn-messaging/src/lib.rs`, at
`Messenger::count_stepped_over`.

Done = a tuning block's `noise` is either enacted by the system participant
subscribed to that channel or refused at load, with no family in between.

## `tool-request-window-overflow-silent`

A tool call pushed past its request channel's window is lost with no answer. The tool
executor drains `brenn:tools/<tool>` as a system participant whose window
is the channel's `retain_depth` and whose overflow rung is `Silent`: each drain serves
the window's newest unseen requests and steps over the older ones. A stepped-over call
gets no result, so the component that made it is never answered; the drain logs and
counts how many it stepped over, and the blobs they carried go when GC evicts their
rows. The defaults guarantee
the case: one activation may queue 64 asynchronous calls
(`PROCESSOR_MAX_FAST_TOOL_CALLS_PER_ACTIVATION`, `brenn-wasm/src/lib.rs`) and a request
channel's default window is 16 (`TOOL_CHANNEL_DEFAULT_RETAIN_DEPTH`,
`brenn-lib/src/messaging/config.rs`), so a burst of more than 16 calls to one tool that
lands before the executor's next drain loses all but the newest 16. The host admits a
burst that its own default sizing then drops. `docs/message-bus.md`, the tool-channel
section, states the behaviour and tells the operator to size the window; that is not
enough for a default.

Make the default sizing and the per-activation call cap cohere, so that a burst the
host admits in one activation is not lost under defaults.
The window's default also sets how long a handed blob rests on a request row and how
many requests a fresh executor position re-runs, and the cap is shared with fast calls
and with `MAX_FAST_CALLS_PER_ACTIVATION` in `brenn-tool-registry/src/descriptor.rs`;
the change weighs those.

The bus has no backpressure and gets none: no blocking publish, no flow control, no
redelivery. Loss by overflow stays the bus's rule, and a window an operator sized too
small for the traffic still drops oldest. What is to be fixed is defaults that guarantee
the loss.

Code site (`TODO(tool-request-window-overflow-silent)`):
`brenn-lib/src/messaging/config.rs`, at `TOOL_CHANNEL_DEFAULT_RETAIN_DEPTH`.

Done = under default sizing, the largest burst one activation may queue to one tool is
served whole when the executor was caught up (a test), and a stepped-over request is
logged; or the documents record, beside the two constants, the decision that the
mismatch stands and why.

## `agent-tool-namespace-subscribe-boot`

The config language lets an agent, and only an agent, `subscribe` to a literal address
in `brenn:tools/`, `brenn:tool-requests/` or `brenn:tool-results/` — the carve-out in
`brenn-dsl/src/derive.rs` for an operator watching the tool substrate — and derives an
exact `acl` entry from it (`brenn-dsl/tests/authority.rs`,
`a_tool_namespace_address_stays_a_literal_and_derives_an_entry`). Nothing lowers and
boots such a document. Read statically, `resolve_app_messaging`
(`brenn-lib/src/messaging/config.rs`) resolves every static subscription through the
config-time directory, which holds declared channels only, and panics on an address it
does not find; the tool channels are minted into the runtime directory later, by boot
planning. If that reading holds, the language accepts a document that cannot start.

First establish which it is, with a test that lowers and boots an agent holding
`subscribe "brenn:tool-requests/<slug>"`. If it does not boot, the fix is a choice:
either a static subscription resolves against the channels boot will mint, or the
carve-out goes and the language refuses the line, leaving an authored `acl` matcher with
`MessageChannelGet` or `MessageSubscribe` as the way to watch the substrate.

Code site (`TODO(agent-tool-namespace-subscribe-boot)`): `brenn-dsl/src/derive.rs`, at
the comment "An agent watches the substrate through the other three namespaces".

Done = a test boots such a document, or the language refuses it; no document the
language accepts fails at start for this reason.

## `wasm-window-byte-cap`

A WASM input window is capped by count (`WINDOW_DEPTH_CEILING` = 1000) and not by bytes. A providing instance's request inbox is Σ `max_concurrency` deep (up to `PROVIDER_CONCURRENCY_CEILING` = 1000) with each request up to `[messaging] max_body_bytes`, the bound on the whole request body, and its `tool-results` inbox is `retain_depth` deep with each result up to `[messaging] max_body_bytes`; either window, full of maximal messages, can exceed the guest's `PROCESSOR_MAX_MEMORY_BYTES` (16 MiB) and trap the activation every time the window fills. The host alerts the trap and fails that activation's new requests, but no check at config resolution or boot refuses such a window. Decide whether boot or the config language should refuse a window whose worst-case bytes exceed guest memory, and if so against what arithmetic: Σ × `max_body_bytes` for a request inbox, depth × `max_body_bytes` for every other input window, both before parsing, against `PROCESSOR_MAX_MEMORY_BYTES` or some fraction of it that leaves the guest room to parse. Raising `PROVIDER_CONCURRENCY_CEILING` from 32 to 1000 widened the request-window side of this; the result-window side predates it. A provider built on `brenn-provider-kit` also reads its live requests' store rows into guest memory beside that window — each live request is one in-flight or one backlog row carrying its args, so up to Σ rows, scanned one namespace at a time — so a request-side arithmetic for such a provider is up to twice Σ × `max_body_bytes`. Done is a refusal with a stated arithmetic at the place depths resolve, or a documented decision beside `WINDOW_DEPTH_CEILING` that the window's weight stays the operator's.

## `webhook-crate-wasm-dep`

`brenn-webhook` is the request-path crate: address parsing, signature and
bearer verification, the endpoint service. It now depends on `brenn-wasm`, and
therefore links wasmtime and the whole component runtime, for exactly one
reason: `ReplayGuard.slot` is typed `Option<Arc<ReplayComponent>>`. Nothing
gains reach from the edge — both in-tree consumers already depend on
`brenn-wasm` — so what it buys is that the endpoint runtime type sits beside the
service that holds it, and what it costs is that every edit to the signature
suite pays a wasmtime link, and that a consumer wanting webhook verification
without a WASM host no longer has one.

Two ways out, both design questions rather than edits. Move `EndpointRuntime`,
`ReplayGuard` and the table to `brenn-server`, which already has both
dependencies and is where boot and commit both reach — that decides where the
serving table lives, which the endpoint-reload design placed here deliberately.
Or type the slot behind a trait declared in `brenn-webhook` — which needs
`CheckInput`/`ReplayError` to be nameable without `brenn-wasm`, and they are
WIT-bindgen output in that crate, so it needs a home for the replay check's
vocabulary first.

Code site (`TODO(webhook-crate-wasm-dep)`): `brenn-webhook/src/service.rs`, on
`ReplayGuard`.

Done = `brenn-webhook` builds and tests without wasmtime in its dependency
graph, or the edge is recorded as deliberate with the link cost accepted.

## `reload-agent-lifecycle`

A reload converges an agent's authority, its per-call settings and — at the
session's next idle moment — what its Claude Code process was spawned with.
What it still refuses is the agent *set*: adding, removing, renaming or
reordering an `agent` block.

An agent's existence is wired into more than its own map entry: a
`ConversationBridge` delivery binding, a per-app state directory, per-app HTTP
routes, integration `prepare`/`validate`, startup hooks, repo sync's clone
index, and the chat roster. Standing one up at reload means minting all of
those in commit order and tearing them down in the inverse; a rename is both at
once, over a slug that participant ids are built from.

Code sites (`TODO(reload-agent-lifecycle)`): `brenn-bootstrap/src/reload/compare.rs`,
at `keyed_apps`.

Done = an `agent` block added to or removed from a document is applied rather
than refused, with the same post-commit state a fresh boot of that document
would have produced.

## `reload-repo-mounts`

An agent's `mounts` block, and the top-level `[[repo]]` it references, are the
last boot-shaped fields with a subsystem behind them. Boot flattens every
agent's mounts into repo sync's tables: the clone index with its
consumer/primary/sync-enabled sets, the per-remote lock table, the
`RepoSyncManager` whose existence at all depends on some mount asking for
auto-pull, the pull tool's clone table, the clone-container choice, and the
cross-agent primary-ownership validation. Graf's integration `prepare` rescans
every mount and writes a manifest.

Converging `mounts` is therefore converging repo sync, the way the MQTT slice
converged broker sessions: the tables become swappable or rebuildable, and the
manager has to be able to come into existence at a reload rather than only at
boot.

Code sites (`TODO(reload-repo-mounts)`): `brenn-bootstrap/src/reload/compare.rs`,
at the `mounts` arm of `compare_app`.

Done = a mount added to or removed from an agent is applied rather than
refused, and `[[repo]]` leaves the level-1 frozen set.

## `reload-integrations`

An agent's `integrations`, `integration_config` and `container` are refused at
reload for one shared reason: the `Integration` trait has two boot-only
environment steps, `prepare` and `validate`, which scan the filesystem, write
manifests and shell out — `podman` for a containerized agent, the integration's
own CLI otherwise — under a panic-on-failure contract. Running them inside a
reload commit turns what is today an operator-facing refusal into a process
death.

`container` is inseparable from them: changing which container an agent runs in,
or flipping it between bare and containerized, relocates the agent's state
directory and with it the virtual-tools file and every integration manifest,
and a container→bare flip on an all-container host has no runtime directory
resolved to relocate into.

The slice is an `Integration` lifecycle whose environment steps can run for one
agent under a refusal contract rather than a panic, plus state-directory
relocation for `container`.

Code sites (`TODO(reload-integrations)`): `brenn-bootstrap/src/reload/compare.rs`,
at the `container`, `integrations` and `integration_config` arms of
`compare_app`.

Done = an integration enabled, disabled or reconfigured on an agent, and an
agent moved between containers, are applied rather than refused, with a failed
`prepare` refusing the reload instead of killing the process.

## `reload-claude-profiles`

An agent's `claude_profiles` block is refused at reload. Boot builds the
profile-goal state from every agent's block — the per-agent allowed list, the
goal-channel → agents index, and the current profile seeded from the retained
goal channel — and plans a `cc-profile` system participant whose subscriptions
are exactly those goal addresses. It also decides, per bridge, whether a
profile-swap host exists at all.

Converging it is converging a system participant's subscription set (the shape
a consumer's convergence already has) plus re-deriving and re-seeding the goal
index, on a participant the planner treats as boot-only.

Code sites (`TODO(reload-claude-profiles)`): `brenn-bootstrap/src/reload/compare.rs`,
at the `claude_profiles` arm of `compare_app`.

Done = a profile added to or removed from an agent's allowed list, or a goal
channel moved, is applied rather than refused, with the `cc-profile`
participant's subscriptions converged to match.

## `reload-revive-on-redeclared-channel`

A reload that re-declares a `[[channel]]` block under an agent's dormant
durable dynamic subscription leaves the row dormant, where a fresh boot of the
same document folds it. (The other verdict a fresh boot can reach on such a row
— deleting it because the same document declares a static subscription for the
pair — the re-merge does answer: the prune arm needs no directory entry.) Two
things in the way of the fold, both in the code as it stands: a
channel *addition* alone does not promote the agent into the reload's changed
set, because the promotion closure runs over an agent's *static* subscriptions
on moved channels; and when the agent is changed for another reason, the
re-merge skips any pair whose channel the *live* directory does not hold, and a
channel this reload adds is not live until the commit's channel walk. Nothing
re-classifies after that walk.

The state is fail-closed — the agent receives nothing it is not folded into —
and it predates the reload facility for agents: a restart between a channel's
removal and its re-declaration reached the same place. What is new is that the
removal half no longer needs a restart, so the pair "remove the block, redeclare
it" is now reachable entirely by reload.

Doing it needs the agent promoted by a closure over its *dynamic* rows on added
channels, a `revive` arm that resolves the entry from the candidate plan rather
than from the live directory, and the fold deferred to after the entry is added.

Code sites (`TODO(reload-revive-on-redeclared-channel)`):
`brenn-bootstrap/src/reload/dynamic.rs`, at `remerge_of`'s `live.by_uuid` skip.

Done = the oracle transition "remove the block (reload), redeclare it (reload)"
matches a fresh boot with the row folded.

## `mqtt-deferred-unsubscribe-not-withdrawn`

A process that resumes a broker session the broker kept does not know which
filters an earlier process asserted in it. The handle's asserted set
(`IngressSubscriptionSet`) is seeded with the filters the new process holds
and gains only the filters it comes to hold, so a filter that this process
never holds — a removed static subscription, a stored dynamic subscription
the boot fold holds dormant because the ACL no longer covers it, a
withdrawal still pending when the earlier process ended — is never
withdrawn. It stays in the session for as long as the session lives,
through every reconnect and every reload successor, which inherits the same
set. While the client is connected each copy for it is received,
acknowledged and dropped with a `warn` (its Subscription Identifier names no
held filter, except where it shares one with a held filter covering the
topic: `docs/message-bus.md`, "Two filters with one identifier"); while the
client is away its QoS 1 copies are queued at the broker against the
client's queue limit, where they can crowd out messages for filters the
client does hold. MQTT offers no way to list a session's filters.

What must outlive the process is the set of filters a SUBSCRIBE has been
submitted for. It changes at three points, all on the supervisor: a filter
joins it before its SUBSCRIBE is submitted, leaves it at the UNSUBACK that
takes it out of the asserted set, and the set is replaced at a CONNACK that
reports no session. A new handle's asserted set would be seeded with the
record as well as with what it holds. The record would live on a host-minted
per-client channel written only by the host, read back at boot with
`retained_tail` and no subscription, as the connection-state record on
`brenn:mqtt-connection.<client>` is read; not on that channel itself, whose
newest message is the client's state, but on a second per-client channel
under its own prefix, a further system-minted family or the connection-state
family widened to a second prefix. The work includes what a set too large for
one message and a rate-refused write do, what a session met with no record
does (a clean start is the candidate), and removing the record with a removed
client.

Code site (`TODO(mqtt-deferred-unsubscribe-not-withdrawn)`): the
session-present settle in `subscribe_bookkeeping_at_connack`,
`brenn-mqtt/src/connection.rs`.

Done = a second process that no longer holds a filter the first asserted
withdraws it, seen as the broker's `Received UNSUBSCRIBE`, or this is closed
as not wanted.

## `mqtt-disconnect-lost-to-reset`

A stop that lands while broker-to-client bytes are unread — SUBACKs for
SUBSCRIBEs just sent, a retained delivery, ordinary inbound traffic — can
lose its DISCONNECT at the broker. The supervisor's stop path requests the
DISCONNECT on rumqttc's immediate channel, rumqttc writes it at the next poll and
returns `RequestsDone`, and the `EventLoop` is dropped, which closes the
socket with data still in its receive buffer; the kernel then sends RST
instead of FIN, and the broker discards what it had not yet read, the
DISCONNECT among it, and records the session as ended abnormally (mosquitto
2.1.2 logs "disconnected due to out of memory"). Consequences: a configured
Last Will is published on a graceful stop or reload; the reload handover is
ordered by the reset rather than by the orderly DISCONNECT
`register_and_spawn`'s doc describes; for a client a reload removes, the
lost packet is the one that ends the session, which then stays at the broker
until it expires. The stop services the connection only
while an egress reader is settling its in-flight messages, so a session with
nothing in flight goes straight to the DISCONNECT with whatever the broker
has just sent — SUBACKs among it — unread; and nothing after `RequestsDone`
lets the client read the socket to EOF before closing. Candidate fixes, each
a design decision: read to EOF after DISCONNECT (a rumqttc change or fork —
third-party); tracked subscribes so a barrier waits for SUBACKs (closes the
SUBACK window only, moves pkid attribution onto the notices, and needs
rumqttc's barrier call `try_disconnect` back on the stop path, which waits
without a deadline for every unacknowledged publish); a pre-DISCONNECT poll
until `pending_subscribes` and `inflight_subscribes` are empty (same partial
coverage, and spends the client's `stop_wait_secs` on a broker that stops
answering). Done when `stop_right_after_a_large_connect_ends_the_session`
asserts `log_records_disconnect` again with no SUBACK barrier before the
stop, 10/10 under the gate.

Code sites (`TODO(mqtt-disconnect-lost-to-reset)`): `brenn-mqtt/src/connection.rs`
(the stop arm, at the event loop's drop after the DISCONNECT),
`brenn-mqtt/tests/mqtt_integration.rs` (the case).

## `retained-state-port-attribute`

`RetainedState` (`brenn-wasm/components/guest/src/lib.rs`) works only against a
port bound `push_depth = 0; retain_depth = 1`, and nothing checks that it is.
`retain_depth > 1` keeps dead state bodies alive on the ring behind the one the
helper's `.last()` reads; `push_depth > 0` turns every state write into a
self-wake. Neither is an operator tuning decision — both are dictated by the
helper — and yet the pair is transcribed per instance per document
(`brenn.dev.brenn`, `brenn.e2e.brenn`, every prod document, and every
out-of-tree surface document that hosts a stateful kind), which is one more
place to get it wrong with every new stateful kind and every new deployment.

The shape is a port attribute in the *specification* — `io state retained;`, or
a `retained` marker on the port declaration — that the DSL resolves to the pair
and refuses to let a binding override, the way the free-`io` form already
claims a port without an arrow. One declaration in `config/specs/<kind>.brenn`,
zero per instance. A state port whose `StateCodec` publishes a non-text body
also needs `non_text = true` on its binding on a surface (or on the channel on
the backend), a third value transcribed per instance that the same attribute
could carry.

Not a patch: it adds vocabulary to the config DSL, which is a grammar every
out-of-tree bundle author and every operator reads, and it has to settle what a
binding that names a depth on such a port does (refuse at compile, refuse at
boot, or silently lose) and whether the attribute is the only way a state port
may be declared. That is a design decision about an external interface, not an
implementation choice. Code sites: `brenn-dsl/src/resolved.rs` (`PortDir::Io`)
and the helper's own doc comment.

Done when a kind declares its state port once and no document binds depths on
it.


## `surface-incremental-rewire`

A reload that converges one surface closes its pages with `3002
SURFACE_RECONFIGURED` and the kernel answers `Reconfigured` with a wholesale
`location.reload()`; a bindings-document difference on a live link does the
same. Any resolved difference in a surface marks it changed, so adding one
component to a display bounces the whole page — every other instance on it
unmounts and remounts, and the display flickers.

Now that a mount's config fragment can add a component to a surface, that bounce
is the routine path rather than an operator's occasional edit: the agent's loop
is edit the fragment, reload, publish. Nothing about the added instance requires
the running ones to be torn down.

Fix = classify the delta. A bindings document differing from the running one
only by added or removed component entries whose kinds the page has already
fetched is an incremental apply: mount and unmount those instances in place and
leave the rest running. The server's reload path then publishes the successor
document without closing the surface's sessions for that class of delta.

Done = a fragment adding or removing a panel on a live surface mounts or
unmounts exactly that instance, with the other components' state and their
subscriptions untouched and no page reload.

Code sites (`TODO(surface-incremental-rewire)`): surface/kernel/src/logic.rs, at
the `Event::WiringChanged` arm.


## `component-descriptions-both-placements`

A surface-placed kind carries two description channels,
`brenn:<prefix>.kind.<kind>.help` and `.schema`, published at boot from the
kind's sidecars in the surface asset tree and listed in the `.index` an LLM
conversation reads. A backend-placed component carries neither: an agent that
wants to drive a consumer has to read its spec out of the module tree, and
`MessageChannelList` is the whole of its discovery.

The two placements also name the artifact by different keys. On a surface a
component's kind is the kebab fold of its class name, which is the directory the
page fetches; in the backend a top-level consumer is resolved by `package`, the
packaged module its class was declared in. One class, one `Abi::Processor`, two
names — which is why a description family keyed by "kind" does not cover both
without a decision about the key.

Fix = publish a backend package's help and schema on the same description family
a surface kind's are, from sidecars shipped in the package directory, list them
in the `.index`, and key the family by the one name both placements resolve the
artifact from. The key is the hard half: the rename touches the description
address family prod pins by address and the page's `processor/<kind>/` URL.

Done = an agent discovers a backend consumer's ports and document types the same
way it discovers a panel's, by reading two channels the `.index` names.

Code sites (`TODO(component-descriptions-both-placements)`):
brenn-lib/src/wasm_package.rs, at `PackageRecord`.

## `tool-text-names-unoffered-tools`

A tool's description, a field description in its schema, and a refusal it
answers can each direct a conversation to another tool by name. The three send
tools are offered by grant: `BrennSend` with `MessagingPublish` or
`EphemeralPublish`, `PwaPushSend` with `PwaPush`, `MqttSend` with
`MqttPublish`. A text that names one of them unconditionally tells a
conversation without the grant to use a tool it is not offered.

The messaging tools name `BrennSend` only to a conversation that is offered
it. What is left, in `brenn-lib/src/integration.rs`: `MessageChannelList` and
`PwaPushChannelGet`, both always offered, name `PwaPushSend`; `BrennSend`
names `PwaPushSend`; `PwaPushSend` names `BrennSend`, once as the tool its
send budget is shared with; `MqttSend` names both. Each function that builds
these descriptions is given its own tool's grant and no other;
`core_virtual_tools` reads all three.

The answers a send tool gives a wrong address do the same. Every refusal of
an address of another send tool's scheme names that tool, in
`brenn-server/src/send/args.rs` and
`brenn-server/src/pwa_push_intercept.rs`. The `WrongProtocol` error texts in
`brenn-lib/src/mqtt/error.rs` and `brenn-webhook/src/error.rs` name the other
send tools too; `MqttSend` answers with the first, and the second has no
caller that reaches a conversation.

Code site (`TODO(tool-text-names-unoffered-tools)`):
`brenn-lib/src/integration.rs`, in `core_virtual_tools`, where the three
grants are read and each is handed to one function.

Done = no description shown to a conversation names a tool that conversation
is not offered, with a test over the combinations of the three grants; and
every refusal or error text a tool answers with follows the same rule, or the
documents record why such a text may name a tool the conversation lacks.


## `guest-envelope-accessors`

`brenn-guest` exposes a port window only as its two halves, and an
out-of-tree consumer restates the join privately against brenn's own
contract.

- **Whole window.** A stateless consumer rebuilds its picture from the whole
  window on every activation, context then new, oldest to newest — the WIT
  ordering guarantee. `PortWindow` holds that ordered vector but exposes only
  the two halves, and states the join in a private field comment, so every
  consumer chains `context_messages()` with `new_messages()` (or
  `context_envelopes()` with `new_envelopes()`) by hand. Add
  `PortWindow::messages()` over the vector directly, and an `envelopes()`
  beside it (not by chaining the two opaque iterators), preferably
  `impl DoubleEndedIterator` so a newest-first walk is `.rev()`. Their
  rustdoc, and the public rustdoc on the existing halves, state the ordering
  and the channel-wide-context caveat (`processor.wit`, context is
  most-recent on the channel, not a delivery log).

The guest crate has no test lane of its own; the window ordering wants an
assertion wherever the guest's window construction can be exercised.

Done = a consumer reads its whole window in order through `brenn-guest`
alone, with no private restatement of the contract.

Code sites (`TODO(guest-envelope-accessors)`):
brenn-wasm/components/guest/src/lib.rs, at `PortWindow`.


## `guest-alert-damping`

A guest's `alert` reaches the mail sink through `DispatcherAlerter`, which calls
plain `AlertDispatcher::alert` on every call. Nothing between the guest and the
sink damps a repeat except the process-wide rate limiter, which drops rather
than defers and is shared with the host and every other component. A component
that wakes on every message and tick and wants to report a persistent fault —
its own capability failing, a misconfiguration it can only see at runtime — has
two bad options: alert every activation, which floods mail for as long as the
fault lasts and starves everyone else's share of the limiter, or build its own
"said that already" memory, which is alert policy re-implemented per guest.

The host already holds every ingredient: `alert_once_per_process` in
`brenn-obs` dedupes by `(title, key)`, and `DispatcherAlerter` knows the slug,
the clock and the prefixed title. What is missing is a guest-reachable form.
Two shapes to choose between:

- a transparent per-(slug, title) cooldown inside `DispatcherAlerter`, no WIT
  change; or
- an explicit WIT form the guest opts into — alert-once, or an alert with a
  reminder interval.

Whichever is chosen should re-raise while the condition persists (every N
hours, say) rather than fire once per process: a once-only scheme loses the
signal if the first mail is dropped by the limiter, and a fault that outlives
one restart should not go quiet.

Done = a guest can report a persistent fault on every activation and the
operator receives one alert per cooldown window per (component, title), with
the suppressed occurrences still in the log.

Code sites (`TODO(guest-alert-damping)`):
brenn-wasm-dispatch/src/lib.rs, at `DispatcherAlerter`.


## `variadic-ports`

A port binds exactly one channel. A component whose job is per-subject — one
decision per agent, per account, per device — and whose subject count is a
deployment fact rather than a spec fact has two shapes today, both bad: one
instance per subject, each waking on the same shared input, deciding in
isolation and unable to see what its siblings decided in the same pass; or one
instance with positional ports (`peer_1` … `peer_N`), which writes a
deployment's size into a published spec and into every stamp of it.

Fix = a variadic port: one `in`, `out` or `io` port bound to a set of channels,
so one instance manages all its subjects together and the set is grown in the
stamp, not the spec. What to decide:

- **Member identity.** The guest must know which member a message came from
  and name the member it publishes to, without seeing raw channel addresses
  (`processor.wit` promises a port name, never an address). A binding-time key
  per member is the obvious shape; the key is what a stamp writes.
- **Windows.** One `port-window` per member, or one window with a member key
  per envelope. Depths, context and `dropped` are per channel today and stay
  per channel underneath either way.
- **Retained self-reads.** An `io` port per member must keep each member's
  retained tail separate, so per-subject state survives the activation wipe
  the same way a single `io` port's does.
- **Deferred publishes.** `publish-deferred`, `defer-cancel` and `defer-edit`
  address a port's channel; a variadic port needs the member too.
- **DSL and lowering.** How a stamp writes the member set, how links and
  matchers interact with it, and what the page harness and the parity checks
  must learn so they refuse the same things the hosts do.

Done = a stamp binds N channels to one port by key, the guest reads and
publishes per member by key, and no spec names a member count.

Code sites (`TODO(variadic-ports)`):
brenn-lib/src/config/dsl_lower.rs, at `wasm_bindings`;
brenn-wasm/wit/processor.wit, at `port-window`.


## `apple-touch-icon`

iOS Safari probes for a home-screen icon when a page is bookmarked or added to
the home screen: `/apple-touch-icon.png`, `/apple-touch-icon-precomposed.png`,
and size variants such as `/apple-touch-icon-180x180.png`, several in a burst.
Brenn serves none of them, so each lands in the global `not_found` fallback and
logs an `unrecognized_url` security event. The fail2ban jail allows 5 of those
in 10 minutes; one "Add to Home Screen" produced 6 in about 30 seconds and
banned the owner's own IP from port 443. The service itself stayed healthy —
the ban was the whole outage.

The fix belongs in brenn, not in loosening the jail: a legitimate first-party
client doing what every iPhone does must not look like a scanner. Serve the
icon — a compiled-in PNG beside `ICON_192`/`ICON_512`, routed in
`utility_routes` outside `require_auth` like `/favicon.ico` — and declare it
with `<link rel="apple-touch-icon">` in the page heads so Safari fetches the
declared URL instead of probing. Decide whether the size and `-precomposed`
variants get routes too (they are still probed by some iOS versions and by
other crawlers) or stay as 404s once the declared link is in place; whatever
remains a 404 must not be reachable by one ordinary bookmark action.

Code sites (`TODO(apple-touch-icon)`):
`brenn-server/src/router.rs`, at the `/favicon.ico` route in `utility_routes`.

Done = adding a Brenn page to the iOS home screen fetches only URLs Brenn
serves, logs no `unrecognized_url` events, and shows the Brenn icon.

## `guest-binary-body`

The guest SDK's port carries bytes (`brenn:processor@0.2.0`) and
`RetainedState` takes a `StateCodec`, so a binary state needs no base64 and no
JSON: an author implements `StateCodec` for the state type and binds the state
port's channel `non_text` (worked example:
`brenn-wasm/components/processor-sdk-bytes-test`). What remains is the derive.
`brenn-wasm/components/guest/BUILD.bazel` exports `serde` and `serde_json` from
the guest hub so an out-of-tree crate can derive against the instance
brenn-guest's bounds demand, and nothing else; a serde format crate from the
author's own hub implements against another serde instance. Needed: a
fixed-width serde format a guest can link against the hub's serde instance —
either a crate exported from the guest hub or a serializer the SDK owns.
`bincode` with fixed int encoding is the known candidate and is flagged
unmaintained (RUSTSEC-2025-0141), so exporting it needs the owner's `ignore`
in `deny.toml` or another choice; `postcard`'s varints make a body's length
depend on handle values, which an exact size projection cannot have.

Code sites (`TODO(guest-binary-body)`):
`brenn-wasm/components/guest/BUILD.bazel`, at the `serde` alias.

Done = an out-of-tree guest can store a binary retained body without
writing its own codec: its state type is a derive.

## `release-overflow-checks`

Release builds carry no integer overflow checks. Dev and test builds already
panic on overflow: nothing in `.bazelrc` or the Makefile sets a compilation mode
outside `build:release`, so `make check` runs the test graph at Bazel's default
`fastbuild`, which rules_rust maps to `opt-level=0`
(`rust/private/toolchain.bzl:802`), where rustc's default `-C overflow-checks`
(which follows `-C debug-assertions`) is on. Only `--compilation_mode=opt`
turns the checks off: release builds are `--compilation_mode=opt`, under which
rules_rust passes rustc `opt-level=3` and nothing else (`rustc.bzl:1236-1238`),
so integer overflow wraps silently in the release binaries and nowhere else.

The project's posture — panic rather than tolerate a bug — wants it on, and it
is one flag in the Release stanza:
`build:release --@rules_rust//:extra_rustc_flag=-Coverflow-checks=on` (the
alias exists in rules_rust 0.73, `BUILD.bazel:54`). The cost to decide is
release-path throughput in the hot paths, plus any overflow that only an
optimised build's code paths reach; there is no dev-build discovery cost, since
the test graph already runs with the checks on.

The DSL integer sums bounded site by site today are where the per-site bound
could be re-examined once the global check holds: `rate_count`
(`brenn-dsl/src/resolve.rs`, `u32::try_from` on a token-bucket count), the depth
rule (`resolve_depth`, with lowering's non-negative check), and a `provide`
statement's `max_concurrency` (`concurrency_count`, a `u32` lowering summed as a
`u64`).

Code site (`TODO(release-overflow-checks)`): `.bazelrc`, in the Release stanza
above `build:release --compilation_mode=opt`.

Done = the flag on in `build:release`, and the test graph green optimised with
the checks on — `bazel test -c opt
--@rules_rust//:extra_rustc_flag=-Coverflow-checks=on //...`. That command is
the one lane that exercises the proposed configuration: tests do not build under
`--config=release` because that config clears `testutils`, but `-c opt` alone
does not clear it, so the test targets configure under it.

## `history-sender-tz-ignores-tz-override`

`messages.sender_tz` is stored from the raw connection zone
(`brenn-server/src/routes/ws/messaging.rs`, `sender_tz: Some(self.timezone_str())`
in `persist_and_send`), while the `UserMessageEcho` timestamp and the CC message
prefix on the same send use the override-aware zone from `effective_timezone`.
History rendering later reads `sender_tz` (`brenn-render/src/history.rs`).
Establish whether a live `tz_override` is meant to affect the stored zone, and
align the two paths or document why they differ.

## `efficiency-full-window-scan-per-fix-under-global-lock`

Every admission decision and every `DeviceLocation` call asks only for the
newest message per device on a user's `brenn:device-location.<username>`
channel, but `read_window` (`brenn-device-location/src/channel.rs`) loads the
whole retained tail up to `standing_retain_depth` (2000 by default) through
`MessageStore::retained_tail`, under the shared database lock, and parses every
body; `record` does so inside the user's consent section. The cost
grows with the operator's window rather than with the number of devices. Design
a read that stops at the newest message per device — a newest-first paged
`MessageStore` read, or a per-channel newest-per-key query — and decide whether
it is a store-trait method every family may use. Done = the admission read and
the tool's read cost O(devices) regardless of window size.

## `quality-blobstoreslot-copies-the-late-attach-newtype`

Three slots attach a messaging handle after the registry is built, each its
own type: `BlobStoreSlot` (`brenn-oauth/src/tools/mod.rs`),
`DeviceLocationBus` (`brenn-device-location/src/lib.rs`) and
`ProviderRuntime.messenger` with its `attach`
(`brenn-tool-registry/src/provided.rs`). Each is threaded as its own
constructor parameter and attached by its own line in `run_server` and in the
reload rig (`brenn-bootstrap/src/reload/driver.rs`), and a tool that next needs
the bus or the store late adds a fourth. One generic late-attach type (an
`Arc<OnceLock<Arc<T>>>` that panics on a second attach) in `brenn-lib` would
serve all three, but they disagree on a missed attach — device-location
panics, `api-request` answers `Internal` "no blob store is attached" — so the
generic type needs a decision on that policy, and on whether a consumer is
handed the whole messenger or only the piece it uses. Done = one late-attach
type used by every such slot, with one missed-attach policy.

## `quality-system-family-classification-triplicated`

"Which system-minted family does this address or tuning prefix name?" is
answered twice: `SystemChannelFamily::of` / `of_prefix` in
`brenn-lib/src/messaging/config.rs` and `is_system_minted` /
`is_system_minted_prefix` in `brenn-dsl/src/derive.rs`, each carrying the
`brenn:device-location.` prefix special case. The two parse schemes
differently (`ChannelScheme::split` with a bare name read as `brenn:`, versus
the DSL's `split_spellable`), so one classifier in `brenn-envelope` needs a
decision on which reading is canonical for the ingress, tool and
device-location families before both crates call it. Done = one classifier
(address and prefix) in `brenn-envelope`, `brenn-lib` attaching its depth
defaults, and `derive.rs` calling it.

## `shared-mail-html-to-text`

Export the mail HTML-to-text reader (`html_to_text` / `decode_entities` in
`brenn-google-workspace/src/gmail/decode.rs`) from a neutral, dependency-free
crate with a guest target that out-of-tree components can depend on.
`brenn-fastmail` carries its own copy today (its tracker entry
`reuse-html-to-text-reimplements-gmail-decoder-and-drops-text`) and the two
will drift. Done is brenn-fastmail depending on the shared reader and deleting
its copy.

## `config-check-empty-segment-path`

`brenn config-check` accepts an `api-request` `allow` clause whose path
template has an empty segment (e.g. `/jmap//api`), which
brenn then refuses at boot. A deployer gets a green check and a server that
does not start. `config-check` should refuse the template the same way boot
does.

## `per-agent-account-bound`

An agent's grant of a provided tool cannot restrict which of the acting
user's `api_key_provider` accounts the nested `api-request` call may use:
every agent serving a user reaches all of that user's accounts, narrowed
only by the call's `account` argument and the user's default. The
mechanism: `provide` declares `account` as an ACL key (today a provided
tool registers `acl_keys: &[]` in `brenn-tool-registry/src/provided.rs`),
the admitting clause's `account` set rides the pending record onto the
nested call's `ToolCtx`, and `execute_key_accounts` in
`brenn-oauth/src/tools/api_request.rs` intersects it — an `account`
outside the set is denied, an omitted `account` with a one-name set
resolves to that name before the user's default. Deferred because the
evidence was a multi-user install, not several agents of one person on
different mailboxes. Done is an agent's `allow { account = "…"; }` on a
provided tool bounding the nested call.

## `reload-provided-tools`

A reload applies a `wasm_consumer` that newly provides tools — a new instance
of a providing class, or an existing instance that provided nothing — and a
deployment's first `api_key_provider`. Three changes are still refused, each
naming a restart: an instance's `provide` set changing (a tool added, dropped
or re-declared, which is what upgrading a component to a version with a
different tool set does), a providing instance leaving the document, and the
removal of the last provider of either kind, which would unregister
`api-request`. What converging them needs. First, retiring a tool:
`ProvidedTool::execute` (`brenn-tool-registry/src/provided.rs`) panics when
publishing a request finds no inbox and when a pending record is dropped
unanswered, and the pending-call table can fail listed calls only, not every
call of one instance; a reload that retires a provider has to stop new calls
being admitted, then answer its pending and queued calls, before the inbox
goes. A changed `provide` set meets the same hazard without retiring
anything, because the instance's request inbox is sized from its tools and is
re-created. Second, the executor's unsubscription: the tool executor gains
subscriptions at reload and never loses one; taking one away means removing
its subscriber entry and its position in an order its running drain loop
cannot observe half-done, and a rule for the request rows left on the removed
`brenn:tools/<name>` channel (see `tool-registry-unregistered-tool-sweep`).
Third, a tool whose shape changed: the registry is extended at reload, never
rebuilt, so unchanged tools keep their semaphore and callers their rate
buckets by being the same entries; a tool whose `max_concurrency` moved needs
a rule for calls holding permits on the old semaphore, and every agent
granted it needs its tool list rendered against the new schema. Fourth,
unregistering a native tool, for the last provider. Whether this work is
wanted is a decision for the project's owner: adding a provider now reloads;
should changing a component's provided tools and removing a component reload
too, or is a restart acceptable for those? (a) Both converge, the work above.
(b) Changing converges and removal stays a restart. (c) Neither, and a
restart is the accepted answer. Done = that decision made and, under (a) or
(b), the chosen changes applied at reload with the post-commit state a fresh
boot would produce and a call in flight on a retiring or changing tool
answered rather than panicking; under (c), this entry and its comments
removed, the refusals and the configuration reference already saying
restart. The `TODO(reload-provided-tools)` comments sit at the `provides`
refusal (`provided_tools`) and the last-provider refusal in
`brenn-bootstrap/src/reload/compare.rs`.

## `reload-oauth-providers`

An `oauth_provider` block added, changed or removed is refused at reload
because `OAuthService` is built once at boot from the providers and their
client files and never rebuilt. Converging it means re-reading the client
files on every reload as key files now are, comparing resolved values, and
swapping the service's provider table in commit without disturbing tokens
already held for unchanged providers. Done = an `oauth_provider` added to or
removed from a document is applied at reload rather than refused, matching a
fresh boot. The `TODO(reload-oauth-providers)` comment sits at the
`oauth_providers` refusal in `brenn-bootstrap/src/reload/compare.rs`.

## `reload-grant-reaches-queued-calls`

A tool call carries the grant it was issued under through admission: the
registry's `invoke_for_llm` and the async executor both fix the grant before
the call waits on its rate limit and the tool's concurrency semaphore, and the
tool's `execute` re-admits against that grant. A reload that narrows a grant
therefore does not reach a call already waiting, which can wait up to the 300 s
PostToolUse ceiling. With `api_key_provider` changes converging on reload, a
call queued under a clause that did not constrain `account` can be sent with
an account the same reload adds and the new clause excludes (always a key of
the user it acts as). Converging it means judging a call, after admission, by
the grant the caller holds at that moment, for every tool and both callers.
Done = a reload that narrows a grant refuses a call issued before it and
executed after it, with a test that queues a call behind a held semaphore
across such a reload. The `TODO(reload-grant-reaches-queued-calls)` comment
sits where `invoke_for_llm` builds the call's context in
`brenn-tool-registry/src/registry.rs`.


## `mqtt-publish-client-only-packaged-form`

Retire the client-only MQTT publish entry (`acl publish [client
"mqtt:<client>"]`) from packaged-module DSL text. Deployment-authored text
refuses it; a bundle's `assembly` body may still write it, read as a request
bounded by the stamp's ceiling filters, because bundles cannot be re-released
in lockstep with the host. Done when the packaged path refuses the form with
the replacement spelled out and the legacy reading is deleted; a deliberate
break of the packaged-DSL contract (`docs/component-packages.md`, *Contract
evolution*), to be made once out-of-tree bundles have moved to the
topic-filter form.

## `quality-resolved-channel-literal-fallout-recurs-per-field`

Tests build `ChannelEntry` and `ResolvedChannel` by full struct literal at about a hundred sites
across the tree (`brenn-messaging/src/query.rs`, `brenn-server/src/active_bridge/test_fixtures.rs`,
`brenn-server/src/webhook_router.rs`, `brenn-server/src/mqtt_router.rs`,
`brenn-server/src/routes/webhooks/inbound.rs`, `surface/`, the `brenn-lib` messaging config
tests, …), most restating the same unbounded, silent, drop, text-only channel that
`brenn_lib::messaging::test_support::test_channel_entry` already builds. Every field added to
`ResolvedChannel` costs one mechanical line per site (`untyped_content_type` cost about 125),
and the blob work's next field will cost the same. Decide which test literals must keep forcing
a decision on each new field, as production constructors do, and move the rest onto
`test_channel_entry` or a `ResolvedChannel` test constructor in the same module, spread with
`..`. Done = a new `ResolvedChannel` field needs no edit outside production constructors, the
shared test constructors and the tests that state it on purpose. Code site:
`test_channel_entry` in `brenn-lib/src/messaging/test_support.rs`.

## `quality-row-owner-fault-split-by-pendingness`

`brenn-provider-kit`'s `Run::answer` faults a result whose call id is another request's in two
ways with two messages. For a request the host no longer holds, `owned_call_id` reads the call
id's text: "result {call_id} serves {id}, but its call id is not that request's". For a request
it still holds, `claim` decodes the row and compares its `id`: "… but its in-flight row is
{other}'s", and a mis-addressed result with no row under its call id is skipped as a duplicate.
Which message an operator sees, and whether the fault fires at all, depends on whether the
request ended before the answer came. Running `owned_call_id` for every result before the
`pending` branch gives one message and makes the no-row case a fault on the live path too;
`claim`'s check then covers only a row whose `id` disagrees with its own key, a corrupt store,
and its message should say so. Done = one check and one message for a mis-addressed call id
on both paths, with the kit's tests asserting it, or a recorded decision that the pending path
keeps skipping. Code site: `Run::answer` in `brenn-provider-kit/src/activation.rs`.

## `webhook-replay-recorded-before-publish`

A replay-protected webhook endpoint records a delivery in its replay store before the router
publishes it: the inbound handler (`brenn-server/src/routes/webhooks/inbound.rs`) calls the
replay component's `check` and, on an accepted verdict, only then `deliver_inbound`. Every 500
answered after that point — an endpoint retired mid-request, a WASM owner missing from the
channel's subscribers, an endpoint and channel of different plans during a reload's commit
(shape, size or type mismatch on a raw channel), any other `deliver_inbound` error — leaves
the delivery recorded and nothing published. Where the mount still answers, the sender's retry
is refused 409 as a duplicate and raises a replay security event, which feeds fail2ban and the
phone alert, against a sender that behaved correctly; the message is lost. The `brenn:replay`
world exports `check` alone (`brenn-wasm/wit/replay.wit`), an external contract out-of-tree
replay components implement, so no call releases a record today. Make a delivery count as
seen only once it is published: release the record when the publish fails, record it after
the publish succeeds, or hold the store's write open until the publish returns — whichever
the replay contract allows without opening a real replay window for two concurrent copies of
one delivery. Done = a correctly signed retry after a post-replay-check 500 is never refused
as a replay duplicate and raises no replay security event: it meets the answer a first
attempt would meet at that moment, and is published exactly once when that answer is
success. Tests: one for the reload-mismatch path, where the retry after the reload is
accepted and published once; one for an error that persists, a WASM owner missing from the
channel's subscribers, where the retry is answered 500 again and not 409.
`docs/message-bus.md` §2.7.1 then drops the sentence describing the loss. Code sites: the
replay check and the `deliver_inbound` call in the inbound handler.

## `boot-log-capture-tests-flaky`

Two log-capture tests in `brenn-messaging-boot` failed once under the full parallel
`make check` with no log lines captured — `every_injected_grant_is_boot_logged`
(`src/auto_tests.rs`) and `boot_logs_every_injected_auto_grant` (`src/build_tests.rs`),
both `#[tracing_test::traced_test]` — and passed when run alone and on the next full
run. The cause is not established. `make check` is the pre-commit gate, and a test that
fails there at random teaches retry-until-green. Done = the cause is found and both
tests pass reliably under the full parallel `make check`, or they are shown to have
failed for a real reason and that is fixed; a retry is not a fix. Code sites
(`TODO(boot-log-capture-tests-flaky)`): the two tests.

## `tests-leave-temp-dirs-behind`

Three test helpers create a directory with `tempfile::tempdir()` and then give up the
`TempDir` that would have deleted it. A directory made that way in `/tmp` stays there
until something clears it.

- `fixture_tool_socket` (`brenn-server/src/active_bridge/test_fixtures.rs`) calls `.keep()`
  on one root directory per test process and makes a numbered directory in it for each
  fixture bridge. Dropping a fixture's `ToolSocket` removes only the socket's own directory
  inside the numbered one, so the root and every numbered directory stay. The root is a
  `static` path shared by all the process's fixtures; the numbered directories keep fixtures
  with the same app slug and conversation id from clearing each other's socket.
- `test_runtime_dir_once` (`brenn-lib/src/runtime_dir.rs`) calls `std::mem::forget` on the
  `TempDir`, which leaves one directory per test process that calls it. The path is handed out
  as `&'static` and has to exist for the life of the process. The comment there says the OS
  cleans the directory up when the process exits; it does not.
- `test_state_with_alerter` (the tests in `brenn-server/src/routes/redirector.rs`) calls
  `std::mem::forget` on the `TempDir`, which leaves one directory per call, with the SQLite
  database `brenn.sqlite` in it. The directory is kept because the returned state holds an
  open connection to that database.

Done = no test run leaves a directory behind. Code sites
(`TODO(tests-leave-temp-dirs-behind)`): the `.keep()` call and the two `std::mem::forget`
calls.
