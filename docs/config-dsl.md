# The Brenn config DSL

Brenn's deployment is described in `.brenn` documents: a root file plus the
modules it imports. This page is the prose reference for the language. The
annotated grammar (`brenn-dsl/grammar/brenn.fltkg`) remains the syntax
reference; this page is about how to use the language well.

## A tour of the language

### The shape of a document

A document is one **root file** and the **modules** it imports. The root file's
directory anchors the tree, and a module key is a path under it: `use
config::bar::*;` reads `config/bar.brenn`, relative to wherever the root file
lives. Nothing in the language can escape that directory — the grammar admits
neither `..` nor an absolute path segment — so a whole tree can be moved or
copied and still means the same thing. The one import that reaches outside the
tree says so in its syntax (*Packaged-module imports*, below).

```
use config::bar::*;
use @surface-description::*;
use @chrome::*;
```

- One file is one module. Reaching the same file under two keys is refused, and
  so is an import cycle, which is reported with every member of the cycle named.
- A module cannot name the root. Anything a module-hosted class or assembly
  reaches *by handle* must therefore live in a module too. String-addressed
  references — ACL `prefix`/`exact` strings, `endpoint`, `topic_filter` — resolve
  no names and force nothing.
- `use a::b::*;` imports everything module `a::b` declares; `use a::b::Thing;`
  imports one name. Names are file-scoped: two modules may each declare a
  `Panel`, and an instance gets the one its own file's imports reach.

`//` is a comment and reaches nothing. `///` is a **doc comment**, attaches to
the declaration that follows it, and is carried into the resolved config, so it
is where the reasoning behind a declaration belongs.

### Packaged-module imports

A second import form reaches *outside* the tree, to a module a component's
author shipped with the component:

```
use @processor-demo::*;
use @chrome::Chrome;
```

The `@` sigil says the name is not a path under the root's directory. It names
one file, `<module root>/<name>.brenn`, in a directory the invocation supplies.
A server takes its module roots from the mounts document — the `modules/` tree
of every declared mount (*The mounts document*, below):

```
brenn --config brenn.dev.brenn --mounts dev-mounts.brenn serve
```

The compiler tools take them from `--modules DIR`, repeatable, which is the
workstation form and reads no host:

```
brenn --modules config/specs config-check brenn.dev.brenn
```

The module root is deliberately not in the document. Where the authored modules
live is an environment fact: on a workstation it is a source checkout, on a
deployment host it is the tree a release installed under a mount. The same
document must mean the same thing in both places, so the document names the
module and the invocation names the root. A document with a `@` import and no
root at all is refused naming the flag, and a root that is not a readable
directory is refused whether or not anything imports.

There may be more than one root — one per installed release, brenn's own beside
each component bundle's (`component-packages.md`, *Mounts*). The roots are
searched as one namespace: `@<name>` resolves
to `<root>/<name>.brenn` in exactly one of them. A name in none is refused
naming every root searched. A basename present under two roots is refused
naming the module and both roots, and it is refused whether or not the document
imports it: the root list is a declared input of the compilation, the way the
root file is, so listing every root is not learning an environment fact, and a
module installed twice is a broken install however the document happens to use
it. The same directory named twice, under any spelling, is the same refusal.

A packaged module is one level deep — `use @a::b::C;` is refused — and the
first segment is the whole module name. Everything else about a module holds:
a glob binds what the module declares, a named import checks the name exists,
one file is one module across both roots, and cycles are refused.

**A packaged module declares vocabulary and instantiates nothing.** It may hold
component classes (any number, including none), assemblies, constants, and
further `@` imports — and nothing else. No `new`, no `channel`, no `surface`, no
agent, no attacher, no `acl`, no `uuid_pins`, and no import of a deployment's
own tree, which it can know nothing about. Loading a module runs its top-level
statements, so this is what keeps an author-owned file from adding instances or
channels to a deployment that consented to neither.

Assemblies are welcome there precisely because declaring one effects nothing:

```
// Shipped by the author, in @processor-demo:
assembly DemoLoop(slug: String, source: Channel) {
  channel out at f"ephemeral:{slug}.out" { push_depth = 8; retain_depth = 8; }
  new consume: ProcessorDemo {
    grants = [ports];
    in in <- source;
    out out -> out;
  }
}

// Written by the deployment:
new demo: DemoLoop(slug = "demo", source = feed) { grants = [ports]; }
```

The author ships the arrangement; the deployment chooses to stamp it. The `new`
is where consent lives, and it is always the deployment's line.

**A stamp of a packaged assembly states what it accepts.** An assembly body
admits `grant` and `surface` alongside its channels, links and instances, and
the declarations-only discipline does not look inside one — it refuses those
forms at a packaged module's top level, where they would take effect on import,
and admits them inside an assembly, where nothing happens until someone writes
`new`. So a one-line `new` can confer capability words, open a surface, and
widen the deployment's own agent, all of it written in a file the deployment
does not own.

That is why the body on the stamp above is not decoration. It is the stamp's
**ceiling**: the authority the deployment consents to the arrangement holding.
The compiler works out what the arrangement actually confers — every capability
word, every attach word, every `acl` entry and every `grant` it emits — and
refuses the difference in both directions. Nothing beyond the ceiling, and
nothing in the ceiling that caps nothing.

Two things need no ceiling text, which is why most stamps have none. An
arrangement that holds no capability writes no `grants` line — the shape every
surface-description stamp has. And the channels an arrangement declares, plus
the channels the deployment handed it as `Channel` arguments, are reach it
already consented to by stamping and by passing, so they need no `acl` line
either. `DemoLoop` above declares its own `out` and was handed `source`; one
word is all it takes.

Where the ceiling comes from is *Authority*, below: a stamp writes one, or names
a `principal` with `under`, or both. Reading the author's file is still how you
decide whether you want the arrangement; it is no longer how you find out what
it takes. The refusal writes the line for you:

```
stamping `DemoLoop` from `@processor-demo` confers `ports` on `demo.consume`,
which this stamp's ceiling does not cover: a packaged arrangement holds what the
deployment stamps it with, so write it — `grants = [ports];`
```

The same refusal is what a pin bump surfaces. A new bundle revision whose
arrangement grew a grant word or an `acl` line turns the next `config-check`
into a refusal naming the word and the stamp — authority a bundle grows is
authority the deployment re-consents to, before any host is touched.

**A packaged MQTT publish entry that names only a client takes its topics from
the ceiling.** Deployment text writes a publish entry as `topic_filter
"mqtt:<client>:<filter>"` and refuses `client "mqtt:<client>"`. Packaged text
may still write the client-only form, because a bundle is not re-released in
lockstep with the host. There it stands for every publish entry for that client
the authority it sits under holds: for an entity's `acl publish` statement or a
`grant … publish client …` inside the arrangement, the ceiling of the stamp it
was expanded inside; for an `acl publish` line in the body of a stamp the author
wrote, what that stamp inherits. The instance holds exactly those filters, and a
budget tail on the author's entry stays with the client's sink. A ceiling with
no topics for the client refuses the entry with the line to write:

```
`acl publish [client "mqtt:bob_hub"]` on `demo.consume` asks to publish through
client `bob_hub`, and the stamp `demo` states no topics for that client: a
packaged arrangement publishes to the topics the deployment stamps it with, so
write them — `acl publish [topic_filter "mqtt:bob_hub:<filter>"];`
```

A `topic_filter` publish entry in packaged text is ordinary conferred reach,
compared with the ceiling's publish lines by equality of client and filter, as
the subscribe side is.

### The mounts document

A server reads a second document, named by `--mounts FILE`, that says which
installed trees it may read at all:

```
mount brenn { path = "/home/brenn/brenn/release"; }
mount caser { path = "/home/brenn/brenn/bundles/caser"; }
mount automations under assistant-automations {
  path = "/home/brenn/.brenn-prod/repos/automations";
}
```

Each `path` is an absolute directory holding a `VERSION` file and at least one
of `components/`, `surface/`, `modules/` and `config/`; those are the components
roots, the surface roots, the module roots and the mounted documents, derived
rather than named one flag at a time (`component-packages.md`, *Mounts*). Paths
are absolute, distinct, and non-nesting, and they are canonicalized once per
read, so a mount path may be the symlink an installer swaps.

The optional `under` clause names a `principal` the deployment document
declares, and it is what makes a mount **config-carrying**: the `config/` tree
of such a mount is compiled as part of the deployment under that principal's
ceiling (*Mounted documents*). The clause and the tree are required of each
other in both directions. A mount offering `config/` and `under` no one is
refused — the root document is the only text that runs under no ceiling — and a
mount `under` a principal that offers no `config/` is refused too, because a
ceiling caps what a mount's config declares and that mount declares nothing.
The ceiling and the `mount` line live and die together: a `principal` no stamp
and no mount is under delegates nothing and is refused as dead config, so the
two arrive in one reload and leave in one.

The document admits `mount` and `const` and nothing else, and it imports
nothing. Symmetrically, a `mount` in the deployment document is refused: mount
paths are environment facts, and the deployment document is host-independent by
contract — which is exactly what lets `config-check` certify it on a
workstation.

`brenn mounts --mounts FILE` lists what is declared and what is installed, one
tab-separated line of four fields per mount — name, declared path, status, and
the ceiling as `under:<principal>` or empty:

```
brenn        /home/brenn/brenn/release                  ok:0.20.0:components,surface,modules
caser        /home/brenn/brenn/bundles/caser            missing
automations  /home/brenn/.brenn-prod/repos/automations  ok:1:config  under:assistant-automations
```

The fourth field is written on every line, empty tail included, so a reader
splitting on tabs sees the same field count throughout. It exits on the
document's validity, not the filesystem's, so an installer can
read the declaration of a mount it is about to create. Boot and reload apply the
strict form: every declared mount must be installed.

### Settings sections

The root carries the deployment's own knobs as sections — an identifier, an
optional name, and a body of `key = value;` entries:

```
server {
  bind_address = "127.0.0.1:3000";
  static_dir = ".bazel-bin/frontend/dist";
  secure_cookies = false;
  public_url = "http://127.0.0.1:3000";
}

integration graf {
  command = "graf";
}
```

The kindword (`server`, `integration`, …) is data, not a keyword: what a section
means is decided after the parse. Both the kindword set and each section's key
set are closed, and both refusals are positioned and name the legal set, so
there is no list to memorize — write what you meant and read the error. A few
sections nest (`alerting { mail { … } }`); most nest nothing, and a block under
one that does not is refused as a kindword typo rather than parsed and dropped.

A second section under one kindword-and-name is two answers to one question and
is refused with both sites shown.

A section whose keys are all optional may drop its body and end in `;`:

```
claude_profile main;
```

The two spellings mean the same thing — `claude_profile main {}` states exactly
as much — so a section with required keys is refused either way.

#### Messaging defaults

The `messaging` section sets the bus's global defaults; every key is optional:

```
messaging { max_body_bytes = 393216; }
```

- `default_send_budget` — a conversation's send budget when its app states
  none. Default 100.
- `max_body_bytes` — the largest body any publish carries, in bytes. Default
  65 536 (64 KiB). It bounds every message on the bus, a tool result
  included: a result over it is answered to its caller as an `internal` error
  naming the cap, with a Warning alert once per process. Several caps are
  derived from it — the attach client frame cap, the MQTT publish payload
  cap, and a guest's publish and sync-reply caps — so raising it raises them.
  The attach frame cap is per protocol version (`Codec::max_client_frame_bytes`):
  v4, which writes bodies as JSON strings, allows six times the body cap for
  escaping plus batch overhead (532 480 bytes at the default); v5, which
  writes bodies raw, allows the body cap plus the same overhead (204 800
  bytes). A route sets its websocket read cap to the largest among the
  versions it serves and checks each frame against its session's own.
- `default_noise` — a subscription's noise level when it states none. Default
  `silent`.
- `default_sink` — a channel's sink when it states none. Default `drop`.
- `archive_path` — where `sink = archive` channels write. No default; required
  when any channel archives.
- `default_wake_min` — the urgency that wakes a conversation subscriber when
  it states none. Default `normal`.
- `default_send_rate` — the per-sender, per-channel send rate when a channel
  states none, a `{ burst, refill_interval_secs, refill }` table. Default
  `{ burst = 240, refill_interval_secs = 1, refill = 30 }`.
- `max_blob_bytes` — the largest blob the blob store holds, in bytes: a cap
  on one blob's extent. Default 67 108 864 (64 MiB). The key bounds what the
  store holds, not what a component can make: a component's blob is also
  bounded by the host's per-activation write ceiling, a constant no key
  moves, so raising this key does not let a component make a larger blob
  (`docs/security-posture.md` §7.6).
- `blob_budget_bytes` — the most the blob store holds in total, in bytes.
  Default 1 073 741 824 (1 GiB). A write that would pass either bound is
  refused to its producer; nothing is evicted to make room. A budget lowered
  below what the store already holds is accepted, and new blobs are refused
  until deletions bring the total under it.
- `blob_dir` — the directory the blob files live in. Default the database
  path with `.blobs` appended. The database and this directory are one unit
  to back up, restore and roll back (`docs/message-bus.md` §2.1.2a). Never
  give two hosts the same `blob_dir`: each deletes at boot every blob file its
  own database does not name.

`0` for either blob bound, or a `max_blob_bytes` over `blob_budget_bytes`
(stated or default), is refused at load.

`messaging` is a restart section (see [What reload converges](#what-reload-converges)).

#### Committing context facts

The `context_facts` section says when Brenn commits the lists of context facts
that no agent can commit ([Context handoff](#context-handoff)): those that Brenn
keeps, and those in a read-only mount. It also says where the history of the
lists that Brenn keeps is pushed; a list in a mount goes to the remote of its
repo. Every key is optional, and the lists are committed without the section too:

```
context_facts {
  remote = "ssh://git@git.example.com/alice/brenn-facts.git";
  commit_idle_secs = 600;
  commit_max_secs = 3600;
}
```

- `remote` — the git remote that the history of the kept lists is pushed to, on its
  branch `main`, with the credentials of the user Brenn runs as. No default:
  without it, the history is only in the same directory as the lists, and losing
  the disk loses both. The remote gets the kept lists of every user of the server,
  so make it private. Never give two Brenn instances the same one.
- `commit_idle_secs` — commit once no list in the same repo has been edited for
  this long. Default 600.
- `commit_max_secs` — commit at the latest this long after an edit, however many
  follow. Default 3600. Below `commit_idle_secs`, it alone decides.

`0` for either time is refused at load. What is uncommitted when Brenn stops is
committed some time after the next start, except in a read-only mount if the
configuration no longer names the file there.

A commit or push that fails is tried again after `commit_idle_secs`, and the
fourth failure in a row raises one Warning alert with git's message. The lists
themselves are not affected. Brenn never forces a push and never merges: if the
remote has commits that the directory or clone lacks, for example because the
directory was restored from an older copy, merge them there by hand, with
`git merge` and not `git rebase`, which can discard an edit made meanwhile.

Brenn deletes no list. If it finds that a committed one is gone, it commits that
and raises a Warning alert with the last commit that has it. Do not rely on this
alert: Brenn looks only when it commits in that directory or clone, some time
after an edit of a list there or after a start. If the list has been created again
by then, nothing is reported.

The history has every version that was committed. To get one back, run this in
`<database path>.context` or in the clone, as the user Brenn runs as:

```
git log --oneline --diff-filter=d -- <file>
git restore --source=<commit> -- <file>
```

The first command lists the commits to choose from. The second replaces the list
that is there now, if there is one. Edits that Brenn has not committed yet are then
lost, so copy the file somewhere else first if you may need them. A session that
already has the list is not told of this; the next one is given the restored list.
Brenn commits it after the next edit there or the next start.

`context_facts` is a restart section (see [What reload converges](#what-reload-converges)).

#### Automation limits

The `automation` section bounds the recurring jobs apps create with the
automation tools (`AutoCreate` and its siblings); every key is optional, and
each is one figure for every app:

```
automation { max_fires_per_day_per_app = 1500; }
```

- `max_fires_per_hour_per_job` — the most fires one job makes in any sliding
  hour. A fire over it is dropped, recorded as `rate_limit`, reported, and
  counts toward the job's consecutive failures. Default 60.
- `max_error_reports_per_hour_per_job` — the most error reports one job sends
  its owner's conversation in any sliding hour; the first report over it
  raises one operator alert, and later ones are dropped. Default 3.
- `consecutive_failures_to_disable` — how many failed fires in a row disable
  a job; it stays disabled until re-enabled. Default 5.
- `max_jobs_per_app` — the most jobs one app owns, disabled ones included;
  deleting a job frees its slot. Default 50.
- `max_fires_per_day_per_app` — the most fires of all one app's jobs together
  in any sliding 24 hours; "per day" means that window. A fire over it is
  skipped, not queued, and recorded as `app_fire_cap`; it does not count
  toward the job's consecutive failures, and the job fires again by itself at
  its next slot at which the window has room. The first such skip of an app in
  any 24 hours is reported to the owner's conversation and later ones are not.
  Deleting or re-creating jobs, and restarting the server, refill nothing.
  `0` admits no fire. Default 500.

An automation fire draws no conversation's send budget, so these caps, with
the app's grants and ACLs, are what bound fires
(`docs/security-posture.md` §7.7). Writing a job does draw: `AutoCreate`, and
an `AutoEdit` that sets a job's action or trigger or enables it, take one unit
each of the writing conversation's send budget, so a `send_budget` smaller
than the number of jobs an owner sets up in one request needs more than one
message from them. The engine that reads them is a host cron
loop that the rule against a scheduler subsystem excludes, kept for now and
not a sanctioned exception; its replacement is `TODO.md`'s
`scheduling-component-managed`.

`automation` is a restart section (see [What reload converges](#what-reload-converges)).

### Claude accounts

A `claude_profile` block binds a name to one Claude account. The account is a
credential file of one of two kinds. A **token profile** reads a token file:
`claude setup-token` mints a long-lived OAuth token on any machine with a
browser, and Claude Code reads it from `CLAUDE_CODE_OAUTH_TOKEN`. A **key
profile** reads an Anthropic API key, which Claude Code reads from
`ANTHROPIC_API_KEY`. Either variable outranks whatever `/login` left in the
shared `~/.claude`. So switching accounts — between token profiles, key
profiles, or one of each — is spawning a process with a different credential in
its environment, and nothing in the config root is swapped, symlinked, or moved.

```
claude_defaults {
  profile_token_dir = "/home/brenn/.brenn-secrets";
}

claude_profile main;
claude_profile spare { expires = "2027-09-01"; }
claude_profile legacy { token_file = "/srv/old-secrets/claude-legacy.token"; }

claude_profile work-key {
  api_key_file = "/home/brenn/.brenn-secrets/claude-profile-work-key.key";
  budget_usd = 50.0;
  reset_tz = "America/Chicago";
  exhausted_markers = ["credit balance is too low"];
}
```

- `token_file` — the host path to the token, 0600, one line. Omitted, the path
  is `<claude_defaults.profile_token_dir>/claude-profile-<name>.token`; a
  profile with neither is refused naming both ways out, and two profiles
  resolving to one path are refused because two names for one account is a
  mistake.
- `api_key_file` — the host path to an API key, with the token file's rules:
  0600, one line. Stating it makes the profile a key profile. It and
  `token_file` are mutually exclusive, and the `profile_token_dir` convention
  never applies to a key profile. Two profiles reading one file are refused
  whatever their kinds.
- `expires` — an ISO date the operator records as the credential's last good
  day, on either kind. The credential is opaque and Brenn cannot read its
  lifetime; the date buys one warning at boot when it is near or past, naming
  the remedy for the profile's kind, and nothing else reads it.

Three more keys apply to a key profile only, and are refused on a token
profile:

- `budget_usd` — the month's spend the operator budgets for the key, a number
  above zero. Brenn reports it beside the key's spend and never enforces it;
  the hard stop on a key is the spend limit set on the Anthropic Platform.
- `reset_tz` — the IANA zone whose calendar month is the key's accounting
  period. Default `"UTC"`.
- `exhausted_markers` — substrings, matched case-insensitively, of the text of
  a failed turn that mean the key is out of credit. Non-empty, no marker empty.
  Default `["credit balance is too low"]`.

Every declared profile's credential is read at startup. Missing, empty, unreadable,
or group/world-readable stops the process naming the profile — the same posture
remote bearer tokens take.

An agent says which of those accounts it may run under, and where the choice
among them comes from:

```
/// Which account the PA runs under. Latest wins.
channel cc_profile_pa at "brenn:cc-profile.alice-pa" {
  push_depth = 1;
  retain_depth = 1;
  standing_retain_depth = 8;
  doctype = "brenn.cc-profile.goal@1";
}

const std_profiles = ["main", "spare"];

agent PersonalAssistant {
  claude_profiles = std_profiles;
  claude_profile_goal = exact cc_profile_pa;
}
```

- `claude_profiles` — the accounts this agent may use, in preference order. The
  first is what it runs under until a goal names another. Every entry must name
  a declared `claude_profile`, no entry may repeat, and the list may not be
  empty. The list is literals, so a `const` states it once for however many
  agents share the same accounts. An agent that states none gets no token at
  spawn and authenticates with whatever `/login` left in its home.
- `claude_profile_goal` — the channel whose latest message names the account
  this agent should run under. Written as an `exact` matcher, because that is
  the only attr-value position in which a handle resolves to a channel. The
  channel must be declared, `brenn:` (durable, so the goal survives a restart)
  and `retain_depth = 1` (the goal is one message, and the latest wins). Its
  `push_depth` is for its other subscribers. Requires `claude_profiles`.
  Several agents may name one channel to move together.

The message body is the profile name, trimmed, and nothing else. A body naming
an account an agent may not use is rejected for that agent, with a warning
alert; its previous goal stands. The `doctype` binds nothing in-tree — no port
declares it — but it is the tag a goal-publishing component's port will carry,
so goal channels state `brenn.cc-profile.goal@1`.

`cc_extra_args = ["--bare"]` together with `claude_profiles` is refused,
whatever the kinds of the profiles: under `--bare` Claude Code does not use
`CLAUDE_CODE_OAUTH_TOKEN`, and Brenn has not established what it bills when
handed an API key, so the account the agent claims to run under could be a lie.
An agent `env` naming any of the six credential variables together with
`claude_profiles` is refused for the same reason, for either kind: a profiled
agent's environment holds exactly one credential, the one its profile put
there.

Brenn sets `CLAUDE_CODE_ENTRYPOINT=brenn` for a profiled agent running under a
token profile and removes the variable under a key profile, so an agent `env`
naming it together with `claude_profiles` is refused; the reasons are in
[the Claude accounts guide](claude-accounts.md#the-entrypoint-variable).

Minting a token, creating a key file, rotating either, publishing a goal by
hand, and the two ways an outranking credential can make the account a lie
without Brenn noticing are in
[the Claude accounts guide](claude-accounts.md).

### OAuth providers and the credential vault

An `oauth_provider` block names an authorization server through which users
connect their own third-party accounts (a Google account, say). Brenn keeps the
resulting tokens in a vault on the host. No agent can read the vault: requests
go out with a credential attached by Brenn, outside the container.

```
server {
  public_url = "https://brenn.example.com";
  vault_dir = "/var/lib/brenn/vault";
}

oauth_provider google {
  app_name = "Brenn";
  client_secret_file = "/etc/brenn/google/client_secret.json";
  authorize_url = "https://accounts.google.com/o/oauth2/v2/auth";
  token_url = "https://oauth2.googleapis.com/token";
  revoke_url = "https://oauth2.googleapis.com/revoke";
  userinfo_url = "https://openidconnect.googleapis.com/v1/userinfo";
  account_field = "email";
  base_scopes = ["openid", "https://www.googleapis.com/auth/userinfo.email"];
  scope_sets = {
    gmail_readonly = ["https://www.googleapis.com/auth/gmail.readonly"],
    calendar_readonly = ["https://www.googleapis.com/auth/calendar.readonly"],
  };
  extra_authorize_params = { access_type = "offline", prompt = "consent" };
  api_hosts = ["https://gmail.googleapis.com", "https://www.googleapis.com"];
}
```

The block's name is the provider's slug: lowercase letters, digits and `-`. It
appears in the callback URL and in the vault's directory names.

- `app_name` — the name the provider's consent screen shows. Brenn repeats it
  on its own pages so the user recognises it.
- `client_secret_file` — the host path to the provider's client file, 0600.
  Two shapes are accepted: Google's Web-client download
  (`{"web": {"client_id", "client_secret", "redirect_uris", …}}`) or a bare
  object with `client_id` and `client_secret`. Anything else is refused,
  naming the keys found. When the file lists `redirect_uris`, the callback
  `<server.public_url>/oauth/<name>/callback` must be one of them.
- `authorize_url`, `token_url`, `userinfo_url` — required. `revoke_url` is
  optional; without it, disconnecting deletes the credential without revoking
  it.
- `account_field` — the field of the userinfo JSON whose string value names the
  account (`email` for Google).
- `base_scopes` — scopes requested on every connect. Defaults to none.
- `scope_sets` — named groups of scopes that a connect request chooses among.
  There must be at least one set, and no set may be empty.
- `extra_authorize_params` — query parameters added to every authorize URL.
- `api_hosts` — the origins a credentialed request may go to, each written
  canonically as `scheme://host[:port]`, with no path and no trailing `/`.
  There must be at least one.
- `max_response_bytes` — the most response-body bytes a credentialed request
  reads. Defaults to 256 KiB; above 512 KiB (the tool result cap) is refused.
  An answer must also fit `[messaging] max_body_bytes` after JSON escaping and
  the tool-result envelope, or the answer is an `internal` error naming the
  cap (see [Messaging defaults](#messaging-defaults)).

Every URL a credential is sent to (`token_url`, `userinfo_url`, `revoke_url`
and each `api_hosts` origin) must be `https`. Plain `http` is accepted only
for `127.0.0.1`, `[::1]` or `localhost`.

`server.vault_dir` is required when any provider is declared, and refused when
none is. At boot it must be an absolute path to an existing directory owned by
the server's user, mode exactly `0700`. The operator creates it; Brenn creates
only `<provider>/<username>/` beneath it. The vault must neither lie inside nor
contain any of the agent-reachable paths the configuration declares: an
agent's working directory, repo mounts, state directory, container home or
`extra_mounts` host paths, `repo_sync.repo_dir`, or any declared container's
home. This is checked at boot and again on every reload, which can move those
paths. A container's `extra_args` reach podman unread, so a mount written there
is not checked: mount host paths through `extra_mounts`. Brenn uses the vault
at the path its symlinks resolve to at boot. Each provider's client
file is read once at startup. Changing a provider takes a restart; a reload
that changes one is refused, naming it.

#### The OAuth tools

Declaring an `oauth_provider` registers four tools. Each is granted like any
other tool (see *Tool grants*), and each takes `provider` as an ACL key.
`api-request` is also registered when only an `api_key_provider` is declared
(see *API-key providers*); the other three are not.

- `oauth-connect` — starts a connect for the conversation's owner and returns
  the link and the steps to relay.
- `oauth-accounts` — lists the owner's connected accounts and their granted
  scopes. It never returns a token.
- `oauth-disconnect` — revokes one of the owner's credentials at the provider
  and deletes it.
- `api-request` — sends one HTTP request to a provider's `api_hosts` with the
  credential attached: a user's OAuth credential, or the deployment's key for
  an `api_key_provider`. Its ACL keys are `provider`, `user`, `account`,
  `method`, `host` and `path`. `method` is one of `GET`, `HEAD`, `POST`,
  `PUT`, `PATCH`, `DELETE`, `PROPFIND`, `REPORT`, `MKCOL`, `COPY` and `MOVE`,
  upper-case; any other is refused. A clause naming no `method`, or `method = "*"`, admits all of them.

These tools act as a Brenn user, so some grants are refused at boot and on
reload:

- Any of the four on a `multiuser` app, because the person typing in a shared
  conversation need not be its owner.
- Any of the four on an app with no `container`, because a bare agent runs as
  Brenn's user and could read the vault.
- `oauth-connect`, `oauth-accounts` or `oauth-disconnect` on a WASM component.
  A component has no user to act for.

A conversation's calls always use its owner's credentials. A component's
`api-request` call has no owner, so it uses a *lent* credential. Every one of
its clauses for the provider must name the same `user` (not `"*"`), and that
user's credential is used. A lent credential is read-only: only `GET` and
`HEAD` are admitted. `PROPFIND` and `REPORT`, though they read, are refused
to a caller with no acting user. `account` picks one of the user's accounts. When it is
omitted and the user has more than one, the call is refused and lists them.

The exception is a component serving a provided-tool call (*The request inbox
port*) whose caller had a user: an agent, `brenn-tool`, or a component itself
serving such a call. A nested call it makes for that request carries the
calling user. It uses that user's credential and may use any method its clause
admits; no user is lent. `allow { provider = "google"; user = "*"; method =
"POST"; … }` on a provider's grant admits it for whichever user is calling. A
request from a component calling on its own account carries no user. A nested
call made for it is a lent call like the component's own calls: read-only, and
under the lent-user rule above.

A `user = "*"` clause leaves no single user to lend, so on an instance holding
one, every call to that provider that carries no user is refused, reads
included: the instance's own calls and nested calls for userless requests. An
instance that serves any calling user through such a clause cannot also read
on its own account from that provider. Split the roles: put the own-account
reads in an instance of a class that provides nothing (two instances of one
providing class are refused), or name the one user in every clause for the
provider, which admits stamped calls for that user only.

```
agent PersonalAssistant {
  container = "sandbox";
  tool api-request {
    allow { provider = "google"; method = "GET"; }
    allow { provider = "google"; method = "POST"; host = "gmail.googleapis.com"; path = "/gmail/v1/users/me/drafts"; }
  }
  tool oauth-connect { allow { provider = "google"; } }
}

new agenda_sync: AgendaSync {
  grants = [ports, tools];
  tool api-request {
    allow { provider = "google"; user = "alice"; account = "alice@example.com"; method = "GET"; host = "www.googleapis.com"; path = "/calendar/v3/calendars/*/events"; }
  }
}
```

**`api-request` reads its `path` key as a segment template.** This is that
tool's own rule. The exact-or-`"*"` matching of *Tool grants* still holds for
every other key and every other tool. A `path` value is either `"*"`, or a
template beginning with `/`. Both the template and the request path are split
on `/`. They must have the same number of segments, and each template segment
either equals the request's segment or is `*`, which matches exactly one
segment. A template without a `**` segment matches a fixed number of
segments: `"/gmail/v1/users/me/drafts"` admits `drafts` but not
`drafts/send`, and `"/calendar/v3/calendars/*/events"` does not admit
`calendars/x/clear`.

A template may end in `/`, and `/` alone is the root. A template ending in `/`
admits only a request path ending in `/` with matching segments, and a
template that does not end in `/` admits only a path that does not. `"*"`
admits any path that does not end in `/`, and so does a clause naming no
`path`. A request path ending in `/` (a WebDAV or CalDAV collection) therefore
needs a clause whose template ends in `/`: `"/dav/calendars/user/*/"` admits a
user's calendar home, and neither `/dav/calendars/user/alice@example.com` nor
a calendar beneath it. A `*` segment never matches an empty one, so `"/a/*"`
does not admit `/a/`. A template with an empty segment other than the one a
trailing `/` leaves, or a `.`, `..` or `%` segment, is refused at boot.

A template's last segment may be `**`, which matches one or more segments, at
any depth. The trailing-`/` rule still holds: `"/files/**"` admits every path
beneath `/files/` that does not end in `/` (`/files/a`, `/files/a/b/c`), and
`"/files/**/"` every path beneath it that does (`/files/a/`, `/files/a/b/c/`).
Neither admits `/files/` or `/files` itself: a clause that reaches the prefix
names it, as `path = "/files/";` does. `"/**"` admits what `"*"` admits, and
`"/**/"` every path ending in `/` but the root. `**` anywhere but the last
segment, before the one trailing `/`, is refused at boot and at reload; a
segment that only contains asterisks, such as `**x`, is a literal.

`COPY` and `MOVE` name a second resource, the destination, in a `Destination`
header (RFC 4918 section 10.3). The caller writes it as an absolute path on
the request's host, percent-encoded within each segment exactly like `path`.
It is read and checked as `path` is, and matched against the caller's clauses
under the request's own provider, user, account, method and host: the call is
admitted only when some clause admits the request path and some clause, the
same or another, admits the destination. Brenn sends the header as the
absolute URI of the destination on the request's host. A `COPY` or `MOVE`
without a `Destination`, a `Destination` on any other method, two of them, or
one that is not an absolute path (a URI, a host-relative `//` form, a
traversal) is refused, and nothing is sent. A grant for a files folder and
everything beneath it lists the folder for `PROPFIND`, and gives each method
a `**/` clause for folders and a `**` clause for files:

```
tool api-request {
  allow { provider = "dav"; method = "PROPFIND"; path = "/files/alice/"; }
  allow { provider = "dav"; method = "PROPFIND"; path = "/files/alice/**/"; }
  allow { provider = "dav"; method = "GET"; path = "/files/alice/**"; }
  allow { provider = "dav"; method = "PUT"; path = "/files/alice/**"; }
  allow { provider = "dav"; method = "MKCOL"; path = "/files/alice/**/"; }
  allow { provider = "dav"; method = "MOVE"; path = "/files/alice/**"; }
  allow { provider = "dav"; method = "MOVE"; path = "/files/alice/**/"; }
}
```

**Bodies, and answers as attachments.** A request body comes from one of
three arguments, and at most one may be given: `body`, text sent as written;
`body_base64`, bytes in standard base64; or `body_attachment`, the name of an
attachment the call carries, whose bytes are sent as they are. Text and base64
ride in the call's arguments. A component's arguments are capped at 64 KiB
(about 48 KiB of bytes in base64), a fixed limit and not a setting: a larger
cap would still carry the body as text inside JSON, and a component cannot
learn a deployment's limit at run time. A conversation's arguments are not
held to that cap; `[messaging] max_body_bytes` bounds a request to a tool a
component provides, not a call to `api-request`. A body too large to carry
in the caller's arguments goes as `body_attachment`. An
attachment is bounded only by the deployment's largest
blob (`max_blob_bytes`) and is streamed, never held whole. A component hands
the attachment through `blobs.call-async`; a conversation through the
reserved `attachments` argument (`{"<name>": {"message_id", "name"}}`). A
call whose attachment `body_attachment` does not name, or that carries more
than one, is refused `invalid_args` naming the unused one: nothing handed to
the tool is ignored. Without a caller `Content-Type`, the blob's content type
is sent as `Content-Type`; `Content-Length` is the blob's size and is Brenn's
to set.

`response_attachment` names an attachment of the result: a 2xx answer's body
comes back as that attachment instead of inside the value, and the value is
`{"status", "headers", "bytes", "attachment"}`. An empty 2xx, a `HEAD`
included, is an empty attachment. A non-2xx answer is answered inline exactly
as without the argument, so an API's error is read the same way either way.
`max_response_bytes` bounds an inline answer, and cuts it with `truncated`;
it does not bound an attachment answer, which `max_blob_bytes` bounds and
which is never cut. Two refusals are answers, not errors, and leave no blob:
`{"error": "response_too_large", "status", "headers", "bytes", "limit"}` when
the body passes `max_blob_bytes` (`bytes` is the declared length, or `null`),
and `{"error": "blob_store_full", "status", "headers"}` when the blob pool
(`blob_budget_bytes`) cannot hold it. A component whose instance is not
granted `blobs` cannot open an attachment, so its `response_attachment` is
refused `denied` naming the grant, before anything is sent; a conversation
is always admitted. The whole transfer, bodies included, must finish inside
`api-request`'s 60 s timeout.

An attachment answer rests on the result's row in the caller's inbox — a
component's `brenn:tool-results/<slug>`, an app's
`brenn:app-tool-results/<app-slug>` — until that inbox's window turns over,
and holds its bytes in the blob pool for that long, after the caller has
read it. Size `blob_budget_bytes` at or above the sum, over the inboxes that
receive attachment answers, of the inbox's depth × `max_blob_bytes`, or lower
`max_blob_bytes`. An `api-request` attachment answer and a provided tool's
attachment (`GmailAttachment`'s file, for one) both count. A
`body_attachment`'s blob rests the same way, on the request's row on
`brenn:tools/api-request`; the rule counts each row for its window, and a
row is deleted at the bus GC pass after it leaves the window, a term the rule
does not yet carry (`blob-budget-rule-sized-by-window` in `TODO.md`). When
the pool is full every producer in the deployment is refused until a window
turns over.

#### The one-click-unsubscribe tool

`one-click-unsubscribe` (MCP `mcp__brenn__OneClickUnsubscribe`) is always
registered; it needs no provider. Called with `{ "url": "<https URL>" }`, it
sends the RFC 8058 one-click unsubscribe request — a `POST` with the body
`List-Unsubscribe=One-Click` and no credential or cookie — and answers
`{ "status": <HTTP status>, "host": "<host>" }`, or `{ "error":
"unreachable", "host": "<host>" }` when no response came within 30 seconds;
`host` is the URL's host as Brenn parsed it, the one the request went to.
The log line for `unreachable` carries its cause. No redirect is followed and the response
body is not read. The URL must be `https`, at most 2,048 bytes, with no user
info and no port other than 443 (`invalid_args` otherwise). A host that is
not a public address — a special-purpose IP literal, a single label, a name
equal to or under `localhost`, `local`, `home.arpa`, `internal`, `lan`,
`corp`, `intranet`, `private` or `localdomain`, or a name that resolves only
to special-purpose addresses — is refused `denied`, nothing is sent, and a
`Warning` phone alert names the caller and the host. A call with no acting
user is refused. A call from a caller that is not a WASM component is
refused `denied`.

It takes no ACL keys, so the grant has no `allow` clause. It acts as no
user, so a WASM component may hold it:

```
component fastmail_mail_write {
  tool one-click-unsubscribe {
    rate_limit { burst = 5; sustained_per_minute = 10; }
  }
}
```

**An instance holding the grant can make Brenn send a fixed-body `POST` to
any public `https` URL.** Brenn guarantees the request's shape; it cannot
check where the URL came from. A component that unsubscribes from a message
is trusted to pass that message's own header, and the URL itself can carry
whatever the grantee puts in it. Grant it only to a component trusted with
outbound data, and never without a `rate_limit`: the rate limit bounds both
the requests and the refused-destination alerts.

The tool is for components. A call from any other caller is refused
`denied` before anything else in the tool, whatever the permission mode, so
do not grant it to an agent: every call the agent made would be refused. A
component's call has no approval step, so the grant is the authorization,
and it goes only to a component trusted with outbound data.

#### The device-location tool

`device-location` (MCP `mcp__brenn__DeviceLocation`) is always registered;
it needs no provider. It answers where the acting user is, from the devices
on which that user shares location: for each device its name, latitude,
longitude, accuracy, when Brenn received the fix, the fix's age, whether it
is stale (older than 15 minutes), the device's time zone and the local time
there. Its optional `device` argument narrows the answer to one device by
the name `DeviceList` shows.

It takes no ACL keys, so the grant has no `allow` clause:

```
agent PersonalAssistant {
  container = "sandbox";
  tool device-location {}
}
```

It acts as a Brenn user, so it is refused at boot and on reload, as the
OAuth tools are, on a `multiuser` app, on an app with no `container`, and on
a WASM component.

Granting it to an app also shows that app's users the "Share location from
this device" item in the PWA's user menu; without the grant the item does
not appear and the PWA reports nothing. Sharing is per device and per user,
not per app: a user who shares from a device while connected to one app is
answered by the tool in any other app that holds the grant, and the menu
item shows the same state in both. Removing the grant from an app stops that
app's reporting; it does not end the pair's sharing. The user ends it with
"Stop sharing location from this device" in any app that holds the grant, and
an app whose grant is restored resumes reporting on its next connect.

The positions live on the bus, not in a table: every report goes to the
user's durable channel `brenn:device-location.<username>`, which Brenn mints
for every registered user and writes as `system:device-location`. The tool
reads the newest fix per device from that channel's window. The message
shape, the sharing rule and the default window (2000 messages, about a week
of one device reporting every five minutes) are in `docs/message-bus.md`
§2.7. The operator sizes the window for every user with a tuning block, or
for one user with an exact one:

```
channel at prefix "brenn:device-location." {
  push_depth = 1;
  retain_depth = 4000;
  standing_retain_depth = 4000;
}
channel at "brenn:device-location.alice" {
  push_depth = 1;
  retain_depth = 500;
  standing_retain_depth = 500;
}
```

Every tool call, every reported fix, every share or stop and every connect
of an app holding the location grant reads the user's window up to
`standing_retain_depth`, holding the database lock while it does. A larger
window therefore costs more on each of them, not only in storage, and an
`unbounded` window scans the user's whole history every time. Retuning the family is restart-only: a reload whose
document changes one of these blocks is refused with `NEEDS_RESTART`.

The window also holds each device's sharing state, shared by all of the
user's devices: a device whose last fix is pushed out by the user's other
devices' reports stops sharing at its next report, with no error shown. Size
it to hold every other device's reports between two of one device's; a
window of 1 keeps only the most recent reporter sharing. A block may not set
`send_rate` on the family: the rate is the host's, because a device's stop
shares the bucket with the user's fixes (`docs/message-bus.md` §2.7).

A location automation is a component created for one user and granted that
user's channel exactly. A top-level consumer binds the channel as an `in`
port:

```
new alice_fixes: AliceLocationAutomation {
  grants = [ports];
  in fixes <- "brenn:device-location.alice" { push_depth = 1; retain_depth = 16; }
}
```

The binding must state its own `retain_depth`: without one it inherits the
channel's 2000, above the consumer window ceiling of 1000, and is refused at
boot. Only a top-level component binds a family address, and only as an `in`
port; an `out` or `io` binding, and a binding on an agent, a surface, a
remote or an instance a surface places, are refused at compile time. The
channel exists for every registered user, so a port naming a username that
is not registered refuses to boot; the offline config check cannot know the
users and notes each name it assumed. An agent reaches the channel with
`MessageSubscribe` under `acl subscribe [exact "brenn:device-location.alice"]`,
not with a static `subscribe`, which resolves against declared channels only.
A `prefix "brenn:device-location."` matcher reaches every user's positions;
grant one user's address exactly instead.

The request path is checked after each segment is percent-decoded once. A
decoded segment that is empty, other than the one trailing `/` a path may end
in, that is `.` or `..`, or that contains `/`, `\` or `%` is refused before
matching. A trailing `/` is part of the path: it is matched, and sent as
written. `/` is the root. So `%2F`
can never act as a separator, and double encoding is refused. A decoded `?` or
`#` is ordinary segment content (calendar IDs contain `#`). Brenn builds the
outgoing URL from the matched segments, re-encoding each one, so what is sent
is exactly what was matched. `host` is `host[:port]`, matched exactly against
the provider's `api_hosts`.

### API-key providers

An `api_key_provider` block names a service that authenticates with a key
rather than OAuth. It holds keys in one of two forms: one deployment-wide key,
sent for every caller, such as Google's Maps Platform key; or named accounts,
each one user's key, such as a mail service where every user has a token of
their own. The operator places each key in a file on the host; Brenn reads it
at boot and at every reload and attaches it to requests itself. Brenn never passes a key into an
agent's container. `docs/google-maps-platform.md` walks through a Google Maps
Platform setup.

```
api_key_provider google-maps {
  key_file = "/etc/brenn/google/maps-api-key";
  header = "X-Goog-Api-Key";
  api_hosts = [
    "https://weather.googleapis.com",
    "https://places.googleapis.com",
    "https://routes.googleapis.com"
  ];
}
```

The block's name follows the `oauth_provider` rule: lowercase letters, digits
and `-`. Both kinds of provider share one namespace, so a name declared as both
is refused at the second block.

- `key_file` — the deployment form's key. The host path to a file holding
  the key: mode `0600` or tighter, not empty. Surrounding whitespace is
  trimmed. The file is read at boot and at every reload and its content is
  never written to the diagnostic or security log.
- `account <name> { … }` — the per-user form; see *Per-user accounts* below.
  A block holds `key_file` or one or more `account` blocks: both are refused
  ("one deployment key or per-user accounts, not both"), and so is neither
  ("names no key").
- `header` — required. The header the key is sent in on each request:
  `header = "X-Goog-Api-Key"` sends the file's content as that header's value.
  The content is sent verbatim, so a provider that wants
  `Authorization: Bearer <key>` takes `header = "Authorization"` and a file
  holding `Bearer <key>`. Boot refuses a `header` that is not a valid header
  name, or that names `host`, `content-length`, `transfer-encoding`,
  `connection`, `cookie` or `destination` (Brenn writes `Destination` on
  `COPY` and `MOVE`). It also refuses a key holding anything but visible
  ASCII and spaces, such as a control character, a byte-order mark or a
  non-ASCII character pasted in with it.
- `api_hosts` — required. As for `oauth_provider`: the origins requests
  carrying the key may go to, each written canonically. Each origin must be
  `https`; plain `http` is accepted only for `127.0.0.1`, `[::1]` or
  `localhost`.
- `max_response_bytes` — as for `oauth_provider`: defaults to 256 KiB,
  values above 512 KiB are refused, and an answer must also fit
  `[messaging] max_body_bytes` after JSON escaping and the tool-result
  envelope, or the answer is an `internal` error naming the cap.

A key provider needs no `server.vault_dir`. That key stays required exactly
when an `oauth_provider` is declared. Changing a key provider converges on
reload — adding, removing, rebinding or re-pathing an account, and a key file
replaced in place, are all picked up by the next reload (see
[What reload converges](#what-reload-converges)). So does the deployment's
first key provider: the reload that adds it registers `api-request`. The one
exception is the last provider of either kind, whose removal needs a restart,
because `api-request` cannot be unregistered while the process runs.

#### Per-user accounts

```
api_key_provider fastmail {
  header = "Authorization";
  api_hosts = ["https://api.fastmail.com"];
  account alice {
    user = "alice";
    key_file = "/etc/brenn/fastmail/alice";
    default = true;
  }
  account alice-work {
    user = "alice";
    key_file = "/etc/brenn/fastmail/alice-work";
  }
  account bob {
    user = "bob";
    key_file = "/etc/brenn/fastmail/bob";
  }
}
```

An `account` block's name is what a call passes as `account` and a clause
names under `account`. It follows the provider rule: lowercase letters, digits
and `-`, starting with a letter and not ending in `-`. Names are unique within
the provider, not per user, so two users' second accounts are `alice-work` and
`bob-work`, never two `work`s; a name therefore picks one account whoever is
calling.

- `user` — required. The Brenn username whose key this is, as a string. Boot
  refuses an account whose user is not registered, naming the provider, the
  account and the user; `brenn config-check` cannot see the users table and
  prints a note per user instead. Register the user first (no restart), then
  place the key, add the block and reload.
- `key_file` — required. As the deployment form's `key_file`, one file per
  account. Two accounts may name the same file; a shared mailbox is the
  operator's choice.
- `default` — optional, `false` by default. The account an omitted `account`
  argument resolves to for this user. At most one per user; a second is
  refused. A user with one account needs none: the only account is the
  default. A user with several and no default must name one on every call.

No other attribute or block is accepted inside an `account`.

#### `api-request` on a key provider

A key provider is called through `api-request`, named by its block's name as
`provider`. The `method`, `host` and `path` keys, the path template, the
request rules, and the body and attachment forms (`body_attachment`,
`response_attachment`) are those of *The OAuth tools*. What differs:

- **Whose key.** On the deployment form every caller sends the same key: it
  is the deployment's, not a user's, there is no account to connect and no
  consent, and its spend is the operator's. On the per-user form the key is
  the acting user's, picked as an OAuth credential is: the caller never names
  the user, and `account` picks among that user's accounts by name. An
  omitted `account` is the user's default, or their only account; a user with
  several and no default is refused with their account names, a name that is
  not one of theirs is refused with theirs, and a user with no account on the
  provider is refused naming the operator's fix. Nothing is sent on any of
  these refusals.
- **The key's header is Brenn's.** A caller header with the configured
  `header` name (in any case) is refused before anything is sent. Only that
  name is reserved: a caller may still send a `key` query parameter.
  `Authorization`, `Host`, `Cookie` and the transport headers are refused to
  callers on both kinds.
- **`account` on the deployment form is refused.** An `account` argument on
  a call to a deployment-key provider is an invalid argument; it is never
  silently ignored.
- **`user` and `account` clauses.** On the per-user form they bound calls as
  on OAuth: `user` against the acting (or lent) user, `account` against the
  account the call resolved to. They never admit a deployment-key call: a
  clause constraining either, even to `"*"`, admits none. A clause whose
  `provider` names a deployment-key provider exactly and also names `user` or
  `account` admits nothing, so it is refused at boot and on reload. So is a
  clause whose `provider` names a per-user provider exactly and whose `user`
  or `account` (other than `"*"`) no account of it matches: a user no account
  binds, an account name not configured, or a `user` and `account` pair where
  the account belongs to someone else. A clause with `provider = "*"` and a `user` admits OAuth and per-user key calls; on a
  deployment with neither an `oauth_provider` nor a key provider with accounts
  it admits nothing and is refused too.
- **The answer is returned as it is.** The request is sent once. A 401 or 403
  is the provider's answer, returned like any other status: there is no
  refresh and no `credential_invalid`. Brenn does not read provider bodies, so
  it cannot tell a dead key from a refused request; the operator finds a dead
  key by testing the deployment. Brenn does not inspect the answer: a provider
  that quotes request headers in its own error bodies would return the key to
  the caller.
- **A WASM component only reads, on its own account.** A caller with no acting
  user is admitted with `GET` and `HEAD` only, as with a lent OAuth credential;
  `PROPFIND` and `REPORT`, though they read, are refused to it.
  A component's call can be replayed from its channel window, and a replayed
  write is the wrong thing whatever the credential. On the deployment form no
  `user` is named or lent; on the per-user form the component borrows the one
  user its clauses name, as on OAuth, and is refused when they name none.
  A nested call a provider makes for a request whose caller had a user
  carries that user and may use any method its clause admits, as on OAuth;
  one made for a userless request only reads (see *The OAuth tools*).
- **Grants are admitted as for OAuth.** An `api-request` grant is still
  refused on a `multiuser` app and on an app with no `container`, even when it
  names only key providers. A bare agent that can read the host could read the
  key file.

The final log line of a key call names the provider, the acting user (`-` for
a component), the account (`-` on the deployment form), the method, host and
path, the status and the sizes. It never carries the query or the key.

```
agent PersonalAssistant {
  container = "sandbox";
  tool api-request {
    allow { provider = "google"; method = "GET"; }
    allow { provider = "google-maps"; host = "weather.googleapis.com"; method = "GET"; }
    allow { provider = "google-maps"; host = "places.googleapis.com"; method = "POST"; path = "/v1/places:searchText"; }
  }
}
```

### Spawn artifacts and the runtime directory

Every Claude Code process is handed two host files, both named in
`claude_defaults`:

```
claude_defaults {
  mcp_script_path = "/opt/brenn/noop_mcp.py";
  tool_cli_path = "/opt/brenn/brenn-tool";
}
```

- `mcp_script_path` — the noop MCP server every agent's Brenn tools ride on.
  Default `/opt/brenn/noop_mcp.py`. Always checked at boot. It needs only the
  Python standard library, and it runs on an interpreter directly, never
  under `uv run`. A bare agent's Claude Code runs it as `python3` from
  Brenn's own `PATH`. A containerized agent's runs it, bind-mounted
  read-only at `/opt/brenn/noop_mcp.py`, as `/usr/bin/python3`: a fixed
  path, so a `python3` in the agent's home cannot stand in for it. Every
  container image must therefore provide an executable `/usr/bin/python3`.
  Brenn does not check the image for it: in an image without it, Claude Code
  starts but the `brenn` MCP server does not, and the agent has none of
  Brenn's MCP tools.
- `tool_cli_path` — the `brenn-tool` binary, bind-mounted read-only into every
  containerized agent's container at `/usr/local/bin/brenn-tool`. Default
  `/opt/brenn/brenn-tool`. Read only for containerized agents, and checked at
  boot only when some agent is containerized: it must be an executable regular
  file. A bare agent's Claude Code inherits Brenn's own environment, so it
  finds `brenn-tool` on Brenn's `PATH`; the launcher puts it there, and boot
  stops naming `PATH` when some agent is bare and no executable `brenn-tool`
  is on it. `make launchdev` and `make e2e` prepend `.dev-bin/`, which holds
  one symlink to the built binary.

A relative path resolves against the server's working directory, not an
agent's `working_dir`. Boot canonicalizes both, so a missing file stops the
process naming the key, and what reaches a spawn is always absolute.

The launcher must provide `XDG_RUNTIME_DIR`: an absolute directory owned by
the server's uid with mode exactly 0700. Every configuration needs it, bare or
containerized; boot stops naming the variable when it is unset or wrong. A
systemd user service has it already. A session-less launcher has to create the
directory itself. Two trees live under it: `brenn/<slug>/`, a bare agent's
state directory, and `brenn-tool-sockets/<slug>-conv<id>/`, one per live
conversation, holding the socket `brenn-tool` connects to. A conversation's
directory is replaced when the conversation spawns and removed when its
session ends; nothing sweeps the tree at boot. Two servers under one uid —
`make launchdev` and `make e2e` — therefore coexist provided no agent slug is
shared, the rule the `brenn/<slug>` tree already imposes. What a crashed
server leaves behind is replaced at the conversation's next spawn or pruned
with the runtime dir at logout. An agent slug long enough that
`<XDG_RUNTIME_DIR>/brenn-tool-sockets/<slug>-conv<19 digits>/tool.sock` would
exceed the 107-byte unix socket path limit is refused at load, naming the
limit. An agent `env` naming `BRENN_TOOL_SOCKET` is refused: Brenn sets it for
every conversation.

On a host whose SELinux policy confines containers (enforcing targeted policy,
`container_t` agents), the agent cannot connect to a listener carrying the
server's own domain: the socket file's `:z` relabel admits the write, but the
`connectto` check is against the listening socket's label. A `container`
definition's `tool_socket_selinux_context` names the SELinux context every
conversation's tool socket of that definition is created under:

```
container cc {
  image = "brenn-cc:latest";
  home_dir = "/home/alice/container-home";
  tool_socket_selinux_context = "system_u:system_r:container_t:s0";
}
```

That value is the one for the Fedora/RHEL container policy. Unset (the
default), the listener keeps the server's domain and nothing is written. When
set, boot binds a throwaway listener under the context for every definition
some agent references, and stops naming the key if the kernel refuses the
context or the server's domain may not create, bind and listen on a socket of
that label. A refusal after boot (the policy changed under a running server)
fails that conversation's spawn. Changing the key is refused by reload, like
any container-definition change; restart to apply it. Choosing the value is in
[the tool CLI guide](agent-tool-cli.md#verifying-a-deployment).

### Values and constants

Values are strings, f-strings, raw strings (`"""…"""`), integers, floats,
booleans, lists, inline tables, matchers, and references to names. The
continuation lines of a raw string are literal, leading columns included, and
the formatter does not move them. An f-string interpolates a dotted path in
braces:

```
const secrets_dir = "/var/lib/brenn/secrets";
const alice_env = { DATA_DIR = "/srv/alice/data",
  ENV_FILE = "/etc/pfin.env"
};

pwa_push {
  keypair_file = f"{secrets_dir}/vapid.json";
}
```

A `const` is **front-end only**: it cannot move the lowered config, so binding
one never changes what a document means. It holds literals only — a reference or
an f-string inside a constant is refused, recursively through lists and tables —
which is why a value that must be built from another constant is built at the
use site, not in the constant. Constants are file-scoped wherever in the file
they are written; the convention is to keep them together at the foot of the
module.

A constant stands in every position a literal of its type does, depths included.
One name is reserved: `unbounded` is the word a depth spells an unbounded window
with, so a constant or a parameter of that spelling is refused at its
declaration — otherwise a reader would have to know the resolution order to tell
which of the two a depth meant.

A dotted reference reads into a table (`alice_env.DATA_DIR`) or into an
instantiated assembly (`alice-desk.layout`).

### Channels

A channel is a rolling window over the last N messages; `docs/message-bus.md` is
the semantics, and this section is only how to write one. Two forms:

```
/// Bar layout documents. Latest-wins on push; the window is 16 docs of undo.
channel bar_layout at "brenn:bar-layout" {
  description = "Bar layout documents (latest-wins)";
  push_depth = 1;
  retain_depth = 16;
  standing_retain_depth = 16;
}

channel at prefix "mqtt:broker:alice/" { push_depth = 4; retain_depth = 16; }
channel at prefix "mqtt:broker:cam/" {
  push_depth = 1;
  retain_depth = 16;
  standing_retain_depth = 16;
  untyped_content_type = "application/octet-stream";
}
```

The first **declares** a channel and binds a handle to it: `bar_layout` is now a
name other statements can reach. The second is a **tuning** — no handle, a
matcher over a system-minted family, possibly a prefix — which says something
about channels the system creates rather than creating one. The tunable
families are `webhook:`, `mqtt:`, `brenn:tools/`, `brenn:tool-results/`,
`brenn:app-tool-results/`, `brenn:device-location.` and
`brenn:egress/mqtt/` (`docs/message-bus.md` §2.7). The last holds one channel
per `mqtt_client`, `brenn:egress/mqtt/<client>`, carrying that client's
`MqttSend` publishes and its automations' `mqtt_publish` fires
(`docs/message-bus.md` §2.7.3): `channel at prefix
"brenn:egress/mqtt/" { … }` tunes every client's, and `channel at
"brenn:egress/mqtt/<client>" { … }` tunes one and is refused unless the
document declares an `mqtt_client` of that slug. Its window is the outage to
survive in that client's publishes; a retune needs a restart. One
system-minted family takes no tuning at all: `brenn:mqtt-connection.`, one
connection-state channel per `mqtt_client` (`docs/message-bus.md` §2.7). Its
depths and its send rate are the host's, and a `channel at` block naming it —
an exact address, the prefix `brenn:mqtt-connection.`, or any longer prefix —
is refused: "the connection-state channel's depth and send rate are the
host's". The four tool namespaces — `tools`, `tool-requests`, `tool-results`
and `app-tool-results` — are reserved channel segments: no channel may be
declared named `<segment>`, `<segment>.…` or `<segment>/…`. A handle and a
literal address are disjoint spellings: a channel that is declared is referred
to by its handle, never by re-spelling its address.

A depth — `push_depth`, `retain_depth`, `standing_retain_depth`, and a surface
instance's `parked_batch_depth` — takes a count, the word `unbounded`, or a name
that resolves to a count: a constant, a table field of one, or an `Int` parameter
of the enclosing assembly. The last is why one would: a packaged assembly can
declare a channel whose retention is the stamping deployment's judgment rather
than the author's, as `SurfaceCommons` does —

```
assembly SurfaceCommons(errors_retain: Int = 100, errors_standing: Int = 100) {
  channel surface_errors at "brenn:surface-errors" {
    retain_depth = errors_retain;
    standing_retain_depth = errors_standing;
  }
}
```

— and a deployment that wants a longer window writes it at the stamp instead of
copying the module.

`standing_retain_depth` is not an optional tuning: it is the disk reaper's
frontier, so every durable (`brenn:`) channel must state it and every other
scheme is refused for stating it. On a non-durable channel `retain_depth` is the
whole retention story.

`non_text = true` declares that the channel may carry non-text bodies
(`docs/message-bus.md` §2.1, §2.1.2); absent or `false`, it is text-only:

```
channel frames at "ephemeral:cam.frames" { non_text = true; retain_depth = 4; }
```

A tuning block never states it. An `mqtt:` or `webhook:` channel always
carries its transport's payload as the body, text or not, with its metadata in
the envelope's `transport` key (`docs/message-bus.md` §2.7.1), so it is
`non_text` without the word; every other system-minted family is text-only.
A tuning block stating `non_text` is refused in every family, at
config-check, boot and reload, and the word is to be removed.

`untyped_content_type = "<media type>"` types an MQTT payload the broker
delivers with no Content-Type: legal only on an `mqtt:` tuning block, refused
on a declaration and on any other family, its value a media type the bus
accepts (at most 255 bytes). The publisher's own Content-Type wins when there
is one; the word never looks at the payload's bytes. Without it, an untyped
payload is untyped text when it is UTF-8 and `application/octet-stream` when
it is not. The `mqtt:broker:cam/` block above types every untyped payload on
its channels as bytes.

A `non_text` channel may not be
bound by a component built against the string contract
`brenn:processor@0.1.0` — the component's load is refused at boot and at
reload, naming the port and the channel; a surface instance's kind is judged
the same way once its artifact is scanned, whether the channel is page-local
or declared. A surface port may be bound to it: the page's wire is attach v7,
which carries every body. It is served to a remote whose attach session
negotiated protocol v5; one on v4 asking for it is answered `Unavailable`. A durable
channel holding a non-text message cannot later be declared text-only; give it
a new address instead. A reload does not redeclare a durable channel
text-only while a `remote`'s publish ACL covers its old or its new address,
or while a surface of the running configuration may publish to it (an output
bound to it, or its own config, geometry, status or error channel); that
change needs a restart.

The address prefix is the contract: it says the blast radius without consulting
any subscriber table. Which prefixes exist, and what each one promises about
durability and reach, is `ChannelScheme` in `brenn-envelope` — the enum the
compiler holds every branch against — described for a reader in
`docs/message-bus.md` §2.1. This page does not restate the set.

Every durable (`brenn:`) channel's uuid is carried, not derived, because a
durable channel whose uuid changes orphans its whole retained history:

```
uuid_pins {
  "brenn:bar-layout" = "81c6ecc1-9694-4f99-8a71-86a38151e9b8";
}
```

Pins are collected document-wide over every loaded module, including the ones an
assembly stamps, and an **unused pin is a compile error** — which is what keeps
the block honest against the declarations rather than becoming a graveyard.

### Links

A **link** wires ports to each other with no channel in between:

```
/// Frames the collector hands the indexer.
link telemetry;

new collector: Sensors { out readings -> telemetry; }
new indexer: Indexing { in feed <- telemetry { push_depth = 8; retain_depth = 8; } }
```

A link is declared wherever a `channel` is — at the top level or inside an
assembly, where it stamps per instantiation — and bindings target it exactly as
they target a channel handle. It has no address, no body, no ACL matchers and no
doctype of its own. The channel is minted at boot: its name is a uuid over the
endpoint set, and its scheme comes from where the endpoints live — all-backend
or all-on-one-surface gives a `local:` ring, anything spanning the wire gives an
`ephemeral:` one. Its depths fold from the endpoints' own windows; everything
else comes from the `messaging` defaults. A channel that needs `sink`,
`send_rate`, `wake_min` or its own `noise` has outgrown a link — declare the
channel.

Binding a port to a link *is* the authorization for it: the transport capability
and the channel matcher each endpoint needs are injected at boot, so neither the
holder nor its surface writes an `acl` entry or a grant word for the link.

Four rules follow from a link being nothing but its endpoint set, and all four
are refused at compile time:

- a link no port binds is nothing;
- a link one port binds connects nothing — a lone `io` wants the free `io` form
  instead, and a lone `in` or `out` wants a channel;
- the endpoints must include at least one publisher (`out` or `io`) and at least
  one subscriber (`in` or `io`);
- an `in` or `io` bound to a link must state `push_depth` and `retain_depth` in
  its tail. There is no `channel` block to carry them, and no default to fall
  back on.

Doctypes agree across a link the way they agree across a channel: every doctyped
port bound to one link must name the same document.

### Component classes: the specification

A `component` class is a component's specification. It states the artifact ABI,
the ports, the document type on each port where there is one, which ports an
instance may leave unwired, and the capabilities the component needs. A module
may ship arrangements of its classes beside them: the `chrome` module below
also carries `StandardChrome`, the assembly a page stamps instead of writing
the chrome's reserved-plane wiring out by hand.

```
/// The page chrome: layout, theme, takeover stack, banner, toasts, and
/// overlay-holdership reporting. A surface with no layout channel renders the
/// default layout, and one with no takeover plane has no overlay to hold, so
/// those three ports are optional.
/// Draws the connection banner and the toast container, so it holds `dom`; it
/// also arranges every other instance's wrapper and stamps the page's theme and
/// takeover state, which is what `page-dom` is for.
///
/// Its decision core and every element handle it holds — the page furniture,
/// the live toasts, the per-instance layout sections — ride the retained
/// `state` port between activations, because linear memory does not.
component Chrome {
  abi = processor;
  requires = [ports, log, dom, page-dom];
  optional = [takeover];
  optional in layout;
  in theme: "brenn.surface.theme@1";
  optional in takeover: "brenn.surface.takeover@1";
  in link-state: "brenn.surface.link-state@1";
  in surface-state: "brenn.surface.surface-state@1";
  in toast: "brenn.surface.toast@1";
  optional out overlay-state: "brenn.surface.overlay-state@1";
  sync toast-dismiss;
  io toast-tick;
  io state;
}

/// Every reserved `local:brenn/*` control plane `Chrome` reads, bound at the
/// depth its shape takes, the takeover pair among them, and the page's layout
/// channel handed in by the caller. The viewport plane is not among them:
/// `Chrome`'s arrangement is chosen by its layout document.
///
/// The reserved names are the kernel's, not the author's. A shell that omits
/// link-state, surface-state or toast is refused at plan; one that omits the
/// theme plane or the takeover pair boots and goes quiet. The layout channel
/// is a parameter because one channel may drive several pages and belongs
/// where its publishers are.
///
/// The takeover pair is unconditional: every page that stamps this holds
/// `takeover` and binds both of its planes. A page that must not reach the
/// takeover plane has no opt-out here and writes its own chrome block instead.
///
/// The bindings and depths below are one-place; a stamp's ceiling body is not.
/// Each stamp spells the five grant words this body reaches and the slug it
/// places on, because the words and the placement a packaged arrangement holds
/// are the stamping document's consent — so a grant word added here is still an
/// edit to every stamp in every repository.
///
/// TODO(chrome-no-layout-placeholder): `layout` is a required entity parameter
/// and entity parameters carry no defaults, so a page with no layout publisher
/// declares a channel nothing publishes to purely to fill this slot.
assembly StandardChrome(slug: String, layout: Channel) {
  extend surface f"{slug}" {
    new chrome: Chrome {
      grants = [ports, log, takeover, dom, page-dom];
      chrome = true;
      in layout <- layout { push_depth = 1; }
      in theme <- "local:brenn/theme" { push_depth = 1; }
      in takeover <- "local:brenn/takeover" { push_depth = 8; }
      in link-state <- "local:brenn/link-state" { push_depth = 1; }
      in surface-state <- "local:brenn/surface-state" { push_depth = 1; }
      in toast <- "local:brenn/toast" { push_depth = 8; }
      out overlay-state -> "local:brenn/overlay-state";
      io toast-tick { push_depth = 1; retain_depth = 2; }
      io state { push_depth = 0; retain_depth = 1; }
    }
  }
}
```

- `abi` is `processor`, the one artifact shape both hosts load. Where an
  instance runs is decided by where it is placed and what it is granted, not by
  the word.
- A port is `in` (the component receives on it), `out` (it publishes on it),
  `io` (both), `sync` (it answers a call on it), or `call` (it asks a peer on
  it and reads the reply inline).
- A `sync` port is the odd one: it is bound to no channel. It names a port a
  caller — a browser gesture the component asked for with `dom.listen`, host
  code, or a peer component — raises a **sync-call activation** on: one request
  in, one reply out, inside one otherwise ordinary activation. So it carries no
  channel, no `push_depth`, no `retain_depth`, no `noise` rung, no doctype and
  no `optional`; each of those is a compile error on it, and an instance never
  binds it. A `sync` port with no caller is legal and ordinary — a gesture port
  has no caller anywhere in the document. A gesture's request body names the
  event, the listening node, the target and the listener's `child` the hit came
  through, and carries `pointer`, `key` and `modifiers` detail for the event
  classes that have them (the `listen` doc in `processor.wit` lists the
  fields). A `dom.listen` on a name the class
  does not declare `sync` ends the activation, on the same terms a publish to
  an undeclared port does. The scaffold generates a `SyncPort` enum whose
  variants are exactly the class's `sync` ports, and `dom.listen` takes nothing
  else, so a name the class does not declare does not compile.
- A `call` port is the other end of that, and bound to no channel for the same
  reason: it names one peer, not an address. It carries no tuning and no
  doctype, and `optional` on it is a compile error — a `call` port an instance
  leaves unbound is already legal, and the import answers `unwired`. Which peer
  it reaches is the deployer's, written as a `call` binding on the instance. The
  scaffold generates one `CallPort` handle per `call` port, which is how a guest
  reaches the import; there is no spelling of the port name in guest code.
- An `out` or `io` port may name **parameters** in parentheses after its name,
  before its doctype: `out reading(site, sensor): "acme.reading@1";`. They are
  the values every publish on the port supplies, through
  `publish-parameterized` (`docs/component-packages.md`), and the message
  carries them in its envelope's `parameters`. Names follow the port-name
  grammar, are unique within the port, and number at most eight; parameters
  on an `in`, `sync` or `call` port are a compile error. A publish naming any
  other set of names, or a parameterless publish on such a port, ends the
  activation, on the same terms a publish to an undeclared port does. A
  surface places such a class as the top level does.
- An `out` port may be **typed** to MQTT by a transport clause after its
  parameters and before its doctype: `out state(device) on mqtt;`, or
  `out state(device) on mqtt: "acme.state@1";`. The clause is the class saying
  its code states MQTT options on the port itself; a port without it is
  generic, and every existing class keeps that meaning. `mqtt` is the one
  word: `brenn`, `ephemeral` and `local` carry no transport options. The
  clause on an `in`, `io`, `sync` or `call` port is a compile error — an `io`
  port cannot be bound to a topic. A typed port is bound to an `mqtt:` address
  or, if `optional`, left unwired; a binding to anything else is refused at
  the binding, citing the clause ("An `out` port bound to MQTT", below), at
  either placement.
- `optional` before the direction is the author saying an instance may
  legitimately leave this port unwired. Every port without it must be bound by
  every instance, at every placement; the resolver refuses the instance
  otherwise, pointing at the `new` statement and at the port's declaration.

  An unwired optional `out`/`io` port is a live port at run time, not a missing
  one: the component publishes on it and is told ok, and the message is dropped.
  That is the bus model applied to ports — an unwired port is a sink with no
  channel, and publishing to nowhere is as legal as publishing to a channel with
  no subscribers. Wiring is the deployer's business and the component is not
  shown it. A publish to a name the class does **not** declare at all is the
  opposite case: the artifact is hash-bound to the specification, so the host
  ends the activation.
- `: "<tag>"` on a port is its **doctype** — the document contract a binding
  must agree with. See below.
- `requires` and `optional` are the capability lists. A class states every
  capability it reaches through a WIT import in `requires`; only a word with no
  interface behind it may be optional. See *Authority* below.
- `fuel` (optional) is the fuel an activation needs where the standard is not
  enough. See *Fuel*, next.

#### Fuel

Fuel is the instruction budget of one activation of a backend component. It is
set before the guest runs:

```
max(minimum, per_envelope × the envelopes of the activation's windows)
  + per_body_byte       × bytes of body          (up to 16 MiB)
  + per_attachment_byte × bytes of attachment    (up to 64 MiB; `blobs` only)
```

The bytes are those of the activation's new messages and, for a provider, of
the requests the host holds pending for it. The four figures belong to the
instance:

| Key | Standard | What it pays for |
|---|---:|---|
| `minimum` | 50000000 | any activation, before bytes are added |
| `per_envelope` | 10000000 | each envelope in the activation's windows |
| `per_body_byte` | 256 | each byte of body |
| `per_attachment_byte` | 256 | each byte of attachment |

A class whose work costs more **declares** what it needs, and the instance
**grants** it, in the same table:

```
component RouteTools {
  abi = processor;
  requires = [log];
  fuel = { per_body_byte = 640 };
}

new routes: RouteTools {
  grants = [log];
  fuel = { per_body_byte = 640 };
}
```

- A table holds any of the four keys, each an integer of at least 1. An
  unknown key, a repeated one and an empty table are refused. Digits take no
  separators.
- **A written figure means "at least this".** What counts is the larger of the
  figure and the host's standard, and a figure not written is the standard. So
  a later release that raises a standard refuses no document that compiled, and
  `fuel` cannot give a component less than the standard: a lower figure is
  accepted and grants the standard.
- **An instance that grants less than its class declares is refused** when the
  document compiles, with the line to write. It may grant more, or grant fuel
  to a class that declares none: more fuel gives a component no new capability.
- `per_attachment_byte` is refused on a class that does not list `blobs` in
  `requires`, and on an instance not granted `blobs`.
- `fuel` is not a key of a component placed on a surface: a browser meters no
  fuel. A class that declares fuel may still be placed on one, and nothing is
  asked of the instance there.
- Text that is not the operator's cannot grant itself fuel: an instance in a
  packaged assembly or a mounted document is held to its ceiling's `fuel` line
  (*Principals*).
- More fuel is not more memory, and not more time. A guest has 16 MiB and an
  activation 30 seconds whatever its figures.

#### Provided tools: the `provide` statement

A class may make its component a source of registry tools. Each `provide`
statement declares one tool the component answers; an agent or another
component then calls it like any registry tool, through a `tool` statement
naming it.

```
/// Search the user's mailbox.
component GmailTools {
  abi = processor;
  requires = [log, tools, provides];
  in tool-results;
  in tool-requests;
  provide gmail-search {
    mcp_name = "GmailSearch";
    description = "Search the connected Gmail account.";
    input_schema = """{ "type": "object", "properties": { "q": { "type": "string" } }, "required": ["q"] }""";
    max_concurrency = 4;
  }
}
```

- The statement's name is the tool's canonical registry name: kebab case,
  lowercase letters and digits in hyphen-separated runs, leading with a letter.
  It is the name a `tool` statement grants and the last segment of the tool's
  request channel.
- `mcp_name` (required) is the bare name an MCP client sees after the server's
  prefix, `[A-Z][A-Za-z0-9]*`: write `GmailSearch`, and the registry forms
  `mcp__brenn__GmailSearch` from it. It may not be the name of a core or repo
  virtual tool (`DisplayFile`, `BrennSend`, `GitRepoStatus`, …): every agent's
  tool list is one namespace, and those names are already taken in it.
- `description` (required) is the text an agent is shown for the tool.
- `input_schema` (required) is a JSON schema object of the shape a tool's
  arguments are checked against — root `"type": "object"`; `properties`, if
  present, an object of objects; `required`, if present, an array of strings
  each naming a property. Nothing else is constrained: `$schema`,
  `additionalProperties`, descriptions and nested keywords are free. It is
  written as a raw string (`"""…"""`, no escapes, may span lines), because JSON
  keys like `$schema` cannot be written as DSL identifiers; this is the one place
  JSON text lives in a `.brenn` file.
- `max_concurrency` (default `1`) is the most calls of this tool outstanding at
  once. It is a count of at least one that fits a `u32`, and **the class's sum
  Σ over its `provide` statements is at most 1000**
  (`PROVIDER_CONCURRENCY_CEILING`). The instance's request inbox is a window Σ
  deep, and a WASM input window holds at most 1000 messages
  (`WINDOW_DEPTH_CEILING`), so the ceiling is that number. A provider built on
  `brenn-provider-kit` serves a window of any depth across activations,
  issuing at most 32 nested calls in one and queueing the rest. Above the
  ceiling the class is refused: "`{Class}` declares Σ max_concurrency = {sum}
  across its provide statements; a provider may hold at most 1000 requests in
  flight (`PROVIDER_CONCURRENCY_CEILING`): …".

  A kit-built provider's `tool-results` inbox is sized `retain_depth ≥ 2 × Σ`
  (each live request has at most one nested call outstanding, and an answer
  may arrive twice). That inbox is a WASM input window too, so it is at most
  1000 deep: the rule holds for Σ up to 500. For Σ from 501 to 1000, a
  1000-deep inbox still holds one answer for every outstanding call, but not
  the second copy, and a burst can push an answer out unseen; its request is
  then answered `internal` at the host's 240-second deadline, and an inbox
  set `noise = alarm`, as the guides set theirs, reports the drop.

  The ceiling is a count; what a full window weighs is the operator's to
  size, as for every input window. A request on a provider's inbox is bounded
  by `[messaging] max_body_bytes` on the whole request body, so the request
  window holds up to Σ × `max_body_bytes` — 64 MiB at Σ = 1000 and the default
  cap of 64 KiB — and a component caller's arguments are capped at 64 KiB
  besides. The `tool-results` inbox holds up to `retain_depth` ×
  `[messaging] max_body_bytes`, both before the guest parses them, against a
  guest memory of 16 MiB (`PROCESSOR_MAX_MEMORY_BYTES`). An activation handed
  more than the guest can hold traps; the host fails that activation's new
  requests and alerts, every time the window fills. Nothing at load refuses
  such a window.

  A provider's fuel follows the bytes of the requests it is handed and of those
  the host holds pending for it, at the instance's `per_body_byte` (*Fuel*,
  above). The figures are per instance; guest memory and the byte caps are
  constants of the host. A guest cannot learn a limit at run time, so a
  component's bounds are compiled in against the figures its class declares and
  the standard ones for the rest, and no instance runs on less. Raising
  `max_body_bytes` raises what a guest must parse and, with it, the fuel it is
  granted — for its new messages and, for a provider, for the requests it holds
  pending — up to the body cap. A request weighs more in the guest than on the
  bus, since its arguments are parsed into a tree, several times their bytes
  where they are dense JSON, so a raised `max_body_bytes` lowers the number of
  such requests one activation can hold.
- `auto_approve` (default `true`) is whether a call skips the approval prompt.
- `accepts_attachments` (default `false`) is whether a call may hand the tool
  attachments — blobs named by reference (`docs/component-packages.md`, "Blobs
  and tool calls"). A boolean; anything else is refused in `auto_approve`'s
  words. With it, a component calls the tool through `blobs.call-async`, and a
  conversation is offered a reserved argument, **`attachments`**, naming each
  attachment as `BrennSend` does (`{"<name the tool sees>": {"message_id",
  "name"}}`); the host resolves the names and removes the argument before the
  tool sees its arguments. So `accepts_attachments = true` is refused, at the
  value, on a tool whose `input_schema` has a top-level property named
  `attachments`. A call carrying attachments to a tool without the flag is
  refused before the tool runs. A tool that *returns* attachments needs no
  flag. Changing the flag on a running deployment needs a restart, like every
  `provide` key.
- A `provide` statement takes no sub-blocks. Two statements in one class may not
  name the same tool, nor the same `mcp_name`.

The class also owes the `provides` word and the `tool-requests` port; both are
described under *Tool grants* below, with the rest of what the document checks
about a provider.

The class carries the contract; **instances never restate it**. Neither does the
deployment restate where the artifact lives: a top-level instance is resolved
from the package its class's module names, and a surface-placed instance from
its kind, which names the transpiled tree the page instantiates.

**A top-level instance's class comes from a packaged module.** A consumer is
loaded from an installed component package, and the package is the module the
class was declared in — so a class declared anywhere in the deployment's own
tree cannot be instantiated at the top level, and the refusal says to declare it
in a module imported as `use @<name>::*;`. The declaring module is the one that
counts: an assembly in one package over a class another package declares yields
the declaring package, which is the one that ships the artifact. Surface
placements are untouched — a surface-placed component is served by kind and
resolves against no package.

### Doctypes

A doctype is a nominal tag, `<dotted name>@<version>`, compared whole: `@2` is a
different tag, and no version arithmetic happens anywhere. Compile-time only —
nothing lowers, and no runtime consumer reads it yet.

The rules are small:

- Every doctyped port bound to one channel must declare the same tag.
  Disagreement is one diagnostic naming the channel and citing each distinct
  tag's port declaration.
- A channel may state its own expectation, and the tags that reach it are
  checked against it:

  ```
  /// Utterances from the pod host.
  channel utterance at "brenn:alice-pod.out.utterance" {
    description = "What the pod host heard.";
    push_depth = 8;
    retain_depth = 128;
    standing_retain_depth = 128;
    doctype = "brenn.pod.utterance@1";
  }
  ```

  A channel doctype with no doctyped port bound to it is legal and inert — the
  point of the attr is to catch a *future* binding. It is refused on a channel
  *tuning*, which names a family rather than an identity and so names no single
  document contract.
- An untagged port binds to anything, tagged or not, and is never even a
  warning. No port and no channel is ever forced to declare.
- `local:` names are private per ring, so two surfaces (or a page and the
  backend) using the same bare `local:` name are two different channels and are
  not checked against each other. A declared channel's own `doctype` still
  arbitrates every realm that binds its address.
- Agent `subscribe` statements, remotes, and webhook wiring carry no doctypes.
  Tags constrain component ports only.

Adopt a tag only where the payload contract is verifiable at both ends against
the schema the two ends compile against. A guessed tag is worse than an
untagged port. The control-plane bodies take `brenn.surface.<plane>@<version>`,
whose `<version>` is `CONTROL_PLANE_VERSION`; a test over the shipped configs
holds the two equal, since nothing else would notice the day that constant
moves.

### Instances and bindings

One statement instantiates everything — components, agents, assemblies:

```
new p1: Protobar {
  grants = [ports, log];
  in messages <- bar_a;
  io tick { push_depth = 1; retain_depth = 2; }
}
```

A binding names a port, an arrow, and a channel: `in port <- chan`,
`out port -> chan`, `io port <-> chan`. The channel is a handle where a
declaration exists and a literal address where none does (`local:` planes,
system-minted `webhook:`/`mqtt:` channels, a user's
`brenn:device-location.<username>` channel, a declared client's
`brenn:egress/mqtt/<client>` channel, which only an `in` port may name, and a
declared client's `brenn:mqtt-connection.<client>` channel, which likewise only
an `in` port may name; one naming no declared client is refused; and an `out`
port's `mqtt:<client>:<topic template>`, below). The
trailing block tunes *this subscription* — `push_depth` is what wakes this
instance, `retain_depth` what it can see — and both are held at or under the channel's ceiling: its
`standing_retain_depth` on a durable channel, its `retain_depth` on every other
scheme.
A deeper binding is not clamped, it is refused at boot, naming the channel
(`docs/message-bus.md` §2.1, §2.2).

Both depths are additionally held at or under an absolute ceiling of **1000**,
at both placements. One activation carries its whole window in memory and hands
it to the guest in one call, so that is the deepest window either host will
build — and the same number on both, because a component is owed the same
window wherever it runs. A depth above it is refused at boot, naming the port,
the value and the ceiling; it is never silently capped. On a backend consumer's
binding `unbounded` is still accepted and means exactly that ceiling; a page
binding must give a number.

A fifth binding form wires no channel at all:

```
surface kiosk {
  new geo: Geocoder { io cache { push_depth = 0; retain_depth = 1; } }
  new menu: Menu {
    call lookup -> geo.resolve;
    out out -> "ephemeral:kiosk.out";
  }
}
```

`call <port> -> <instance>.<port>` wires this instance's `call` port to the
`sync` port of one peer. The target is an instance and a port of it; no address
names an instance, and the form takes no tail. Five rules, all compile errors:

- The peer is **placed beside the caller** — in the same `surface` block, or
  both at the top level. A surface instance and a backend consumer are never
  peers: a call across them would be an RPC over the wire, which the bus
  already does with a reply channel and which this is deliberately not.
- At the top level the peer is named the way a channel is: what the body the
  caller was written in stamped, and failing that what the document's top level
  holds. So a consumer an assembly stamped calls one written beside the
  assembly by its bare name, and a consumer at the top level calls one an
  assembly stamped by the handle it stamped it under —
  `call lookup -> desk.geo.resolve`. A mounted document's names lead with its
  own mount either way, so a fragment's call never leaves its namespace. Inside
  a surface the components are one flat list and the peer is one name.
- The port the peer answers on is declared `sync` on the peer's class.
- A `call` port is bound at most once — it reaches one peer. A `sync` port may
  be called by any number of peers.
- The graph of `call` bindings across the whole document is **acyclic**. A
  caller waits for its callee, so a cycle is a deadlock; the refusal spells the
  cycle out. A diamond is not a cycle and is admitted.
- Leaving a `call` port unbound is legal. The import answers `unwired`.

On a surface component's `in` binding, `fetch_bytes = <bytes>` is the largest
attachment the page fetches on that channel, so a component granted `blobs`
can `read` it in the activation its message wakes:

```
surface kiosk {
  new viewer: FrameViewer {
    grants = [ports, log, blobs];
    in frames <- cam_frames { push_depth = 1; retain_depth = 1; fetch_bytes = 4194304; }
  }
}
```

Unstated, it is 1 MiB (1,048,576) on an instance granted `blobs` and 0 on any
other; `0` fetches nothing for that binding. It is refused at boot over 64 MiB,
on a page-local channel, and on an instance without the `blobs` grant, naming
the instance and port; it is refused on a backend consumer's binding. An `io`
port takes the default and has no key. A channel's bound on a surface is the
largest among its bindings there. An attachment over the bound is never
fetched, and `read` answers `unavailable` for it.

**What it does to every other reader of the channel on that surface.** Any
value above zero **gates** the channel: each delivered row waits on the page
until the attachments it names that the page fetches have arrived, or its
deadline passes, before any binding of the channel on that page sees it — a
binding of an instance without the grant and a row with no attachment
included. The worst case is set by the channel's depth, not by the value:
`⌈(depth + 4) / 4⌉ · 30 s` while attached, 60 s at depth 1, and longer across
reconnects (`docs/message-bus.md` §2.1.2a, "A surface page is a reader by
place", for the bound and its table). A reader that must not wait on another
instance's attachments is bound to a channel no binding on that surface gates.

**A component's MQTT status port.** A component that names one of its ports as
the status port of `mqtt-publish-tracked` is told what became of the publish on
the channel that port is bound to. To let it both name the channel and read
what arrives there, bind the port `io` to a declared durable channel, and list
the channel in the instance's `acl publish` beside its MQTT topic filters — an
explicit `acl publish` holds the whole publish plane, so a bound output it does
not cover is refused:

```
channel light_status at "brenn:light-status" {
  push_depth = 8;
  retain_depth = 64;
  standing_retain_depth = 64;
}

component LightSwitch {
  abi = processor;
  requires = [ports, mqtt];
  in commands;
  io delivery;
  optional in broker;
}

new lights: LightSwitch {
  grants = [ports, mqtt];
  acl publish [topic_filter "mqtt:ha:lights/+/set", topic_filter "mqtt:ha:lights/replies", exact light_status];
  in commands <- light_cmds { push_depth = 8; }
  io delivery <-> light_status { push_depth = 8; retain_depth = 64; }
  in broker <- "brenn:mqtt-connection.ha" { push_depth = 0; retain_depth = 1; }
}
```

The channel must be a plain `brenn:` channel; one the admission cannot take is
answered `status-port-unusable` at the call and logged at `warn`. A publish
draws two statuses, so size the channel's window and `send_rate` for two per
publish, and the binding's `push_depth` for how many the component should see
as new in one activation; `amplification` on the binding is what a status
funds in further publishes (`docs/security-posture.md` §8.2). The `broker`
binding is how the component settles a `handed` with no outcome. A status port
bound `out` to a channel another participant reads is equally legal.

**An `out` port bound to MQTT.** A component's `out` port may name an MQTT
topic on a declared client instead of a channel, whether the instance is a
top-level consumer or placed on a surface (Surfaces, below). The component publishes on the
port as on any port — with its urgency, `deliver_after`, attachments, deferred
window, cancel and edit — and its code does not know where the port goes:

```
component Lamp {
  abi = processor;
  requires = [ports, blobs];
  in commands;
  out state(device);
}

new lamp: Lamp {
  grants = [ports, blobs];
  in commands <- lamp_cmds { push_depth = 4; }
  out state -> "mqtt:ha:devices/{device}/state" {
    qos = 1;
    retain = true;
    lifetime_secs = 3600;        // or: lifetime_secs = forever
    outcomes = lamp_outcomes;    // optional: a declared brenn: channel
    reply_topic = "devices/{device}/reply";  // optional
  }
}
```

- The target is `mqtt:<client>:<topic template>`, a literal address; the
  client must be a declared `mqtt_client`. The **topic template** is a topic
  name in which a whole level may be a placeholder `{name}`; each placeholder
  is a parameter the port's declaration names (Component classes, above), and
  each publish fills it from the message's parameters. A declared parameter
  the template does not use is allowed; a template with no placeholder is one
  topic. `+` and `#` are refused, and so is a `{` or `}` anywhere but as a
  whole `{name}` level. In an f-string a placeholder is written `{{name}}`.
- Five tail keys belong to this target alone and are refused on any other:
  `qos` (0, 1 or 2; required), `lifetime_secs` (a positive number of seconds,
  or the word `forever`; required — there is no default lifetime), `retain`
  (`false` when absent), `outcomes`, a channel written as a binding target
  is, a handle or a literal address, which must be a declared `brenn:`
  channel, and `reply_topic`. `urgency`, `publish_per_activation`, `publish_capacity` and
  `non_text` keep their meaning; `non_text` is the binding's own statement,
  `false` when absent, so a text-only port bound to MQTT refuses a byte body
  with `text-only-channel` as any text-only port does.
- **`reply_topic`** is a topic template on the binding's own client, written
  as a bare topic and never as an address, in the grammar of the target's
  template, its placeholders drawn from the port's declared parameters. Every
  message of the port is sent with it, rendered from the message's
  parameters, as the MQTT 5 Response Topic; absent sends none. It needs no
  ACL entry and no grant: the binding is its authorization, as it is the
  target's. A component states no reply topic of its own; one that wants a
  Response Topic on some messages and not others binds two ports.
- **A typed port** (`out state(device) on mqtt;`, Component classes, above)
  is bound with exactly these keys, required and defaulted as on a generic
  port, and must be bound here: a typed port bound to a channel, a link or any
  address that is not `mqtt:` is refused. Its component may publish on it
  through `brenn:processor/mqtt-port@0.4.0` (grant word `mqtt-port`),
  stating `qos`, `retain` and a lifetime for that one message; each it
  states replaces the binding's, and each it leaves out is the binding's,
  read at hand-off as below. The client, the topic template, `reply_topic`
  and `outcomes` stay the binding's. The component can ask which of its input
  ports receives the reports `outcomes` sends, and learns nothing else about
  the binding. Every other publish on a typed port sends with the binding's
  options, as on a generic port.
- Refused: an `io` port naming `mqtt:` (one channel in both directions, and a
  topic published to is not the filter subscribed from); a
  template or `reply_topic` whose longest rendering (its literal bytes plus
  128 per placeholder) is over the MQTT topic limit; and, with `outcomes`, a status
  about such a topic that would not fit `[messaging] max_body_bytes`.
- **Authority.** In the deployer's own text the binding is its own
  authorization, as a link is: it derives no `mqtt_publish` entry, an
  explicit `acl publish` neither covers it nor has to, and it needs no `mqtt`
  grant. It needs `ports`, as every `out` does. `outcomes` derives one
  `brenn_publish` entry for its channel, since a status is published on the
  component's authority — on a placed instance, the surface's; under an
  explicit `acl publish` that channel must be covered, as any binding's must
  (Authority, below). In a stamped packaged assembly the binding is reach the
  stamp's ceiling must name (Authority, below).
- **The port channel.** The binding creates a durable channel, which the
  port publishes into and the client's reader reads (`docs/message-bus.md`
  §2.7.3): `brenn:egress/mqtt/<client>/port/<consumer>/<port>` for a top-level
  consumer, `brenn:egress/mqtt/<client>/surface/<surface>/<instance>/<port>`
  for an instance placed on a surface. No document can declare it, bind to it
  or name it in an ACL. Its window is 256 by default; an exact block
  `channel at "<its address>" { … }` or the prefix block on
  `brenn:egress/mqtt/` tunes it, as a client's egress channel
  is tuned, and a retune needs a restart. A binding moved to another client is
  another channel.
- **Options are read at hand-off.** The reader takes QoS, retain, lifetime,
  template, `reply_topic` and `outcomes` from the binding when it sends a
  message, not when the message was published: a message queued or parked
  across a reload that changes them goes out under the new ones, and one
  whose parameters lack a placeholder the new template or `reply_topic` uses
  is reported `rejected` and not sent. The
  lifetime counts from when the message became sendable: its release time
  when it was parked, its commit otherwise. A reload that removes the binding,
  or moves it to another client, reports what its channel still held
  `dropped`, `removed`.
- **Outcomes.** With `outcomes`, the host publishes there what became of each
  message, in the delivery-status body, whose `message_id` is the id
  `publish-parameterized` returned; a component reads them on an `in` port
  bound to that channel. A message one MQTT payload cannot carry — a body
  beside an attachment, several attachments, or over the client's payload cap
  — is accepted at the call and reported `rejected`. A report can be lost: a
  reload that restarts the publishing component can lose the outcomes of its
  messages in flight (`TODO(mqtt-outcome-lost-across-consumer-restart)`;
  `docs/message-bus.md`, *Delivery status*). Without `outcomes`, every
  failure is alerted to the operator.

`io port { … }` with no arrow is a **free io** form: it claims the port and tunes
it without connecting it, which is how a timer port gets an anonymous
page-local ring. A claimed port counts as bound for the optionality check.

A consumer's binding tail may also say `non_text = true`: *this port needs a
channel that may carry non-text bodies*. On a channel the binding synthesizes —
a link, a free `io`, an `io` on a literal `local:` address — it is the
declaration, folded like the depths: the channel is `non_text` when any of its
endpoints says so. This is how a component keeps binary state with no channel
block:

```
new motion: Motion { grants = [ports]; io state { push_depth = 0; retain_depth = 1; non_text = true; } }
```

On a declared channel it is a check: a port saying `non_text = true` bound to
a channel that does not is refused when the plan is built, naming the port and
the channel, so `config-check` reports it. A packaged assembly may write it,
so a kind that keeps binary state can ship the declaration with itself.

On a surface binding whose channel stays on the page the key declares a
**page-local** channel: a `local:` address outside the reserved `local:brenn/`
planes, a free `io` port, or a
link whose endpoints are all on that surface. The page ring is `non_text` when
any surface binding on its address says so; a server-realm `channel`
declaration at the same `local:` spelling is not read for it. A surface
component built against `brenn:processor@0.2.0` then keeps binary state in the
page, with no base64 — shown on the node rig; `e2e/tests/bytes.spec.ts` runs
the publish and the read-back in Chromium:

```
surface kiosk {
  new viewer: Viewer { io state { push_depth = 0; retain_depth = 1; non_text = true; } }
}
```

On a surface binding whose channel leaves the page — a declared `ephemeral:`
or `brenn:` channel — the key is a check, as on a consumer: stated on a port
whose channel is declared text-only, it is refused, naming the port and the
channel; a port that does not state it may be bound to a channel declared
`non_text`, and a 0.2.0 kind there publishes and is delivered non-text bodies
over the page's wire — shown on the node rig; `e2e/tests/bytes.spec.ts` runs
the publish and the delivery in Chromium. On a
link with an endpoint off the surface the statement is the declaration, by the
fold. Stated on a reserved plane it is refused. A surface's config channel
declared `non_text` is refused: a page reads its bindings document as text.
Those refusals are reported by `config-check`, boot and reload. A surface
instance whose kind is built against `brenn:processor@0.1.0`, bound by input
or output to any `non_text` channel, page-local or declared, is refused at
boot and at reload, naming the port and the channel; `config-check` cannot see
a kind's contract.

A component placed inside a `surface` runs in the page. The same class placed at
the top level runs in the backend, and is called a **consumer**:

```
new consume-demo: ProcessorDemo {
  grants = [ports];
  activation_burst = 60;
  activation_min_period_ms = 1000;
  in in <- f"{push_endpoint}" { push_depth = 50; retain_depth = 10; noise = alarm; }
  out out -> demo_out;
}
```

Each placement admits its own body keys — a consumer states its store and
activation budget; a surface-placed instance states its send budget
and whether it is the page's chrome — and an unknown key is refused naming the
set that placement admits.

### Tool grants

A participant that invokes registry tools names each one in a `tool` statement.
Both participant kinds write it the same way — inside an agent body, or inside a
top-level instance body:

```
new puller: Syncer {
  grants = [ports, tools];

  tool git-repo-pull {
    allow { repo = "ws"; }
    allow { repo = "notes"; }
    rate_limit { burst = 2; sustained_per_minute = 10; }
  }
}
```

Each `allow` block is one clause: the requirements inside it are ANDed, the
blocks are ORed, and `"*"` is the sole wildcard. **A `tool` statement with no
`allow` block admits every invocation of that tool** — which is what a tool
taking no ACL wants, and is why an empty `allow {}` is refused as the other
spelling of the same thing. The clause keys are the tool's own resource
attributes, a registration fact no document can see: the language carries them
unexamined and the registry refuses a key the tool does not declare at boot.

`rate_limit` is optional, and states both of its counts or neither. Each is at
least one; a bucket that holds nothing or refills by nothing throttles the grant
to nothing.

On a component instance the word and the statements are one configuration:
`tools` in `grants` iff at least one `tool` statement, refused in both
directions. A word with no statement reaches nothing, and a statement with no
word is authority nobody granted. `tools` is backend-only — the surface host
links no tools interface — so a surface-placed instance is refused at the word
and at the statement alike. An agent needs no word: its tool authority is the
statements themselves.

#### The result inbox port

A component's tool results do not come back from the call. They arrive later as
ordinary activations, on a reserved input port named `tool-results`, and that
port is neither the class's option nor the instance's to wire:

- A class that requires `tools` **must** declare `in tool-results;`, and a class
  that does not require `tools` may not use the name for anything. Both
  directions are refused, because the substrate folds the port in from the tool
  grant and a component handed an activation on a port its spec never declared
  fails the delivery.
- The port is never `optional`, and no `in`/`out`/`io` statement in any instance
  body binds it. A binding that names it is refused. The instance's `tool`
  statements are what wire it.
- The channel behind it is `brenn:tool-results/<slug>`, minted by the substrate.
  Size and tune it with a block beside the instance —
  `channel at "brenn:tool-results/<slug>" { ... }` — the same way any
  system-minted channel is tuned (`docs/message-bus.md` §2.7). The block's
  `retain_depth` sizes both rungs of the substrate's own subscription on the
  inbox, and its `noise` is that subscription's overflow noise (`fatal` is
  refused when the document is planned, as on any backend subscription — the
  config gate runs the planner, so `check.sh` catches it without a tool
  registry). Its `push_depth` tunes the channel
  rung only, which that subscription does not read, so `1` is the honest value
  to write. Its send rate is the host's, not `default_send_rate` and not the
  block's — `send_rate` in a tool-results block is refused — because the tool
  executor is the inbox's only publisher and publishes at most one result per
  request it dequeues, refused or run; the rate that bounds an instance's own
  calls is the one on its `brenn:tools/<tool>` channels. A component port may
  not name that address, or any `brenn:tools/<tool>` address, directly.

So a tool-using instance's body holds its `tool` statements and the bindings for
its own ports, and says nothing at all about `tool-results`.

An agent granted at least one asynchronous registry tool gets a result inbox of
its own, `brenn:app-tool-results/<app-slug>`, minted by the substrate. It holds
the attachments of a tool result handed to one of the agent's conversations,
and only those; a result without attachments is never published there. Nothing
subscribes to it, and **no policy can reach it**: an `acl` matcher, exact or
prefix, reaching into `app-tool-results/` is refused when the document is
resolved, in any list and for any owner, and so is any position an agent
states on an address in it. A conversation names an attachment there only
when the host handed it that result (`docs/message-bus.md` §2.7). Size it like
the component inboxes: `channel at "brenn:app-tool-results/<app-slug>" { ... }`
for one agent, which must name an agent holding an asynchronous tool grant, or
`channel at prefix "brenn:app-tool-results/" { ... }` for all of them; a block
over `brenn:tool-results/` does not reach it. `send_rate` is the host's and is
refused in either block.

#### The request inbox port

The provider side mirrors it. A class with `provide` statements (see *Provided
tools* above) answers through the `provides` word and is handed its requests on
a reserved input port named `tool-requests`:

- `provides` in `requires` iff the class declares at least one `provide`
  statement, refused in both directions: a word with nothing to answer for
  reaches nothing, and a statement is what the word consents to. On the
  instance, `provides` is granted iff its class requires it, as for any word.
  `provides` is backend-only, like `tools`: a surface-placed instance granted it
  is refused.
- A class requiring `provides` **must** declare `in tool-requests;`, and a class
  that does not may not use the name. The port is never `optional`, and no
  instance binding names it.
- The channel behind it is `brenn:tool-requests/<slug>`, minted by the
  substrate and sized to the class's summed `max_concurrency`: at most that many
  requests are live at once, each holding a permit, and the window holds that
  many rows. A request is pushed out before the component sees it only when a
  permit is freed without the component running in between — a later request
  expiring at the provided-tool deadline (240 s), or a caller abandoning its
  call; a request already answered can always be pushed out, and that loses
  nothing. A live request pushed out is answered `internal` at its deadline, as
  a request the component did not answer would be; nothing runs for it. A drop
  here raises no alert of its own: the per-tool ceiling alert is the signal
  that a provider is not keeping up. Unlike the result inbox it is not the
  operator's to tune: a `channel at "brenn:tool-requests/…"` tuning block, exact
  or prefix, is refused, and so is a channel declaration at such an address. No
  component port may name the address. Its send rate is the same host-owned
  one as the result inbox's, for the same reason; a call the bus nonetheless
  refuses is answered `rate_limited`.
- Two instances in one document whose classes provide the same tool name or the
  same `mcp_name` are refused, both sites cited — including two instances of one
  providing class. An instance may not hold a `tool` statement naming a tool its
  own class provides.

A provider answers each request through the `provides` interface and may act
for the calling user only on a request it is serving; its instance names no
inbox and no user. A nested `api-request` made for a request it serves is the
calling user's call when that request's caller had a user (see *The OAuth
tools*, which gives the rule and its limits). What the host guarantees about a
provider, and the limits beside it, are in `docs/security-posture.md` §8.4.

A `tool` statement naming a provided tool is admitted as an `api-request`
grant is. It is refused at boot and on reload on a `multiuser` agent and on an
agent with no `container`, and admitted on a component. The host cannot tell
whether a provider acts for its caller's user, so every provided tool is taken
to, including one that touches no credential.

### Surfaces

A surface is a page: transport grants for the wire, a skin, and the component
instances that make up the page.

```
surface bar {
  grants = [subscribe, publish];
  skin = "bench";
  acl subscribe [prefix "brenn:alice-desk."];
  acl publish [prefix "brenn:alice-desk.out."];
  new p1: Protobar {
    grants = [ports, log, dom];
    in messages <- bar_a;
    io tick { push_depth = 1; retain_depth = 2; }
    io state { push_depth = 0; retain_depth = 1; }
  }
  new chrome: Chrome {
    grants = [ports, log, dom, page-dom];
    chrome = true;
    in theme <- "local:brenn/theme" { push_depth = 1; }
    in link-state <- "local:brenn/link-state" { push_depth = 1; }
    in surface-state <- "local:brenn/surface-state" { push_depth = 1; }
    in toast <- "local:brenn/toast" { push_depth = 8; }
    io toast-tick { push_depth = 1; retain_depth = 2; }
    io state { push_depth = 0; retain_depth = 1; }
  }
}
```

Any instance on a surface may subscribe to `local:brenn/viewport`, the tab's
viewport as `{"v":1,"width":…,"height":…}` in CSS pixels, so a kind or a shell
can choose its structure in code; no instance may publish on it, and an `out`
bound to it is refused. The kernel writes it at the page's first connection and
on the trailing edge of each resize that changes the size. The binding states
its `push_depth` and no `retain_depth`:

```
in viewport <- "local:brenn/viewport" { push_depth = 1; }
```

At `push_depth = 1` the instance's mount activation carries the current reading
as new, when the browser gave one, and each change wakes it once;
`push_depth = 0` shows the latest reading as context without waking.
`component-packages.md`, *The viewport plane*, has what a guest is shown.

`skin` names the skin the page wears, and defaults to `bench`. It may name any
skin an installed mount's `surface/` tree offers — brenn's own `bench` and
`foundry`, or one a bundle ships (`component-packages.md`, *Skin packages*).
The name is held to the kind grammar when the document compiles; whether an
installed tree offers it is checked at boot and at every reload, against the
trees the mounts declare, so `config-check`, which reads no mounts, does not
catch a misspelt skin. A surface wearing a skin no tree offers refuses the boot
or the reload, naming the skins that are offered. A skin whose record this host
does not read is withheld: the surface is served without a skin sheet and an
alert says why.

#### A surface bound to MQTT

An instance placed on a surface binds `mqtt:` as a top-level one does, by the
same text and options, and its component's code does not change. The page
reaches no broker: it reaches the server, which holds the binding, the client
and the broker session.

```
surface desk {
  grants = [subscribe, publish];
  new lamp: LampPanel {
    grants = [ports, log];
    in  state   <- "mqtt:broker:home/lamp/state" { push_depth = 1; retain_depth = 1; }
    in  reports <- lamp_outcomes;
    out command -> "mqtt:broker:home/lamp/set" {
      qos = 1;
      lifetime_secs = 60;
      outcomes = lamp_outcomes;
    }
  }
}
```

- An `in` port bound to `mqtt:<client>:<filter>` takes the tail keys any
  surface input takes (`wake_min` stays refused). It derives a
  `topic_filter "mqtt:<client>:<filter>"` entry on the surface's subscribe
  list, which `subscribe` covers; under an explicit `acl subscribe` the entry
  must be written there. The channel is `non_text`, so only an instance whose
  kind is built against `brenn:processor@0.2.0` or later may read it. Its
  window is by count over the channel, not per topic: with
  `retain_depth = 1` on a filter matching many topics, the page keeps the
  newest message of any of them; bind one filter per state to keep, or size
  the window.
- An `out` port bound to `mqtt:<client>:<topic>` takes the five keys of
  *An `out` port bound to MQTT* (Instances and bindings, above), required and
  defaulted the same way, beside the keys any surface output takes. A
  placeholder in the topic or in `reply_topic` must be a parameter the port
  declares, as at the top level.
- `outcomes` derives one `brenn_publish` entry on the surface for its channel,
  so the surface states `publish`; a surface whose only output is an MQTT
  binding without `outcomes` derives no publish entry and writes no `publish`.
- A placed instance may be granted `mqtt-port`, and its page serves
  `blobs.publish-parameterized` and `mqtt-port`: the page computes each
  message's topic levels from the port's parameters and, on a typed port of
  an instance holding `mqtt-port`, states QoS, retain and lifetime, as a
  backend component does.
- Still refused on a surface, each with its own diagnostic: an `io` port
  naming `mqtt:`; `webhook:` in either direction; the grant `mqtt`.
- A reload that retunes only the output's QoS, retain flag, lifetime, topic
  or `reply_topic` reloads no page; one that changes its `outcomes` or its
  `non_text` reloads the surface's pages once.

#### Extending a surface

A second statement places components on a surface **declared somewhere else**:

```
extend surface "alice-desk" {
  new weather: Weather {
    grants = [ports, log, dom];
    in city <- city { push_depth = 1; retain_depth = 1; }
    io state { push_depth = 0; retain_depth = 1; }
  }
}
```

The head names the surface **by slug**, never by handle: the slug is the
surface's address — its URL, its participant identity and its runtime-table key
— and it is the one spelling that works from every authority root. Any
string-typed value does, so `extend surface f"{slug}" { … }` inside a
parameterised assembly is the ordinary form. The body admits `new` statements
and nothing else; attach rights, skin and audience stay with the surface, and
channels and links are ordinary statements beside the block.

A surface is **one thing however many blocks wrote it**. The merged component
set is what every later rule reads: instance names are unique across the whole
surface, an explicit `acl` on the surface must cover every contributed binding
as it covers a body one, a derived ACL widens to hold them, and the lowered
document and the bindings the page mounts are indistinguishable from a surface
written in one block. Only authority follows the block: each component is
checked against the ceiling of the stamp that placed it.

Four refusals follow from that:

- **No surface has that slug.** A contribution lands on a surface the
  deployment declares; there is no forward reference and no implicit creation.
- **A block that places nothing.** A contribution is a placement: an empty body
  would still name a slug and so still hold a `surfaces` ceiling entry alive
  while capping nothing, which is what an empty `grants` line is refused for.
- **Two blocks place one instance name.** An instance name is the runtime
  identity `surface:<slug>#<name>`, and the layout document names it, so a
  collision is an address collision and is refused with both sites named.
- **Zero or two chromes on the merged surface.** Every surface holds exactly
  one component with `chrome = true`, counted after every contribution has
  landed.

A packaged module places nothing, so `extend surface` is refused there at item
level, exactly as `new` is; a packaged *assembly* may carry one, because the
stamp is the consent.

**A kind is described by the document that ships it.** A surface kind's two
description channels, `brenn:<prefix>.kind.<kind>.help` and `.schema`, must be
declared for every kind any surface places, or the plan is refused naming both
addresses. Which document declares them is not fixed: brenn's own kinds are the
deployment's line, and a kind shipped by a bundle that carries a `config/` tree
is declared in that fragment — `use @surface-description::*;` and
`new <k>_desc: KindDescription(kind = "<k>");`. Both describing one kind is an
address collision; neither is the plan refusal. So a bundle that ships a new
kind and places it needs no edit to the deployment's own text.

### Agents

An agent class is an application: an LLM conversation with a sandbox, mounted
repos, MCP servers, and bus subscriptions.

```
const local_llm = {
  ANTHROPIC_BASE_URL = "http://llm.example.com:8080",
  ANTHROPIC_AUTH_TOKEN = "local",
  ANTHROPIC_MODEL = "local-model",
};

agent PersonalAssistant {
  name = "Personal Assistant";
  description = "Alice's personal assistant";
  icon = "🤖";
  grants = [publish, subscribe, pwa_push, dynamic_subscribe];
  singleton = true;
  compact_soft_pct = 75;
  integrations = ["graf", "pfin"];
  container = "sandbox";
  env = local_llm;
  allowed_users = ["alice"];
  mount ws-alice { working_dir = true; }
  mount src-brenn { access = read-only; }
  start_hooks {
    container = [f"PFIN_DATA={alice_env.DATA_DIR} pf rebuild"];
  }
  mcp_server graf;
  mcp_server pfin { command = "pf"; args = ["mcp"]; env = alice_env; }
  subscribe pa_alice { push_depth = 1000; }
  acl subscribe [exact pa_alice, prefix "brenn:surface."];
  acl publish [exact pa_alice];
}

new alice-pa: PersonalAssistant;
```

Five statement forms live in an agent body beside its attrs: `mount` (a
reference to a `repo` declaration, tail per use), `mcp_server` (bare reference,
or the language's one inline-definition form, which exists because a server body
may name class parameters), `subscribe`, `acl`, and named sub-blocks like
`start_hooks`. Agents have no port bindings, so **every plane an agent reaches is
authored** — nothing is derived from wiring.

A `subscribe` names its channel by declaration or by address, whatever the
scheme. A subscription to an ingress channel — `mqtt:<client>:<filter>`, or a
`webhook:` endpoint — states both `push_depth` and `retain_depth`, and boot
refuses one that omits either: such a channel's own depths are a system family
default unless a tuning block covers it, not a number stated for this
subscriber. An `mqtt:` subscription's channel needs no declaration; the
subscription brings it into being.

`env` is a table of strings applied to the agent's Claude Code process. Bare, it
goes over the inherited server environment: an `env` key overrides an inherited
one and cannot unset one. Containerized, each entry is a `-e KEY=VAL` on the
podman command line, where the values are world-readable on the host exactly as
`mcp_server` `env` and integration variables are. Plaintext only; there is no
secret form. Values reach `claude` verbatim. A variable that relocates Claude
Code's own state — `CLAUDE_CONFIG_DIR` — moves its login and the transcripts a
resumed conversation needs with it: in container mode point it inside the
mounted home or an `extra_mounts` entry, or every exit discards them; in bare
mode keep it the same across spawns. Brenn does not read that directory and
does not check the path. Refused: `CLAUDE_CODE_OAUTH_TOKEN` (an account is a
`claude_profile`, never a token in the document); `HOME` (Brenn sets the
container's); any of the six outranking credential variables together with
`claude_profiles` (see [Claude accounts](#claude-accounts));
`CLAUDE_CODE_ENTRYPOINT` together with `claude_profiles`, which Brenn sets from
the profile's kind; and any key an
integration on the agent can emit (each integration declares its set, so the
refusal does not wait on a repo being cloned), or `GRAF_USER_TZ`, refused at
boot naming the source. An `env` edit is per-process: live sessions retire at their next idle
moment.

A lockdown is spelled in `cc_extra_args`, which Brenn passes to `claude`
verbatim and does not interpret. A built-in tool allow-list is
`cc_extra_args = ["--tools", "Read,Glob,Grep"]` — exact, because Brenn emits no
`--tools` of its own unless `disabled_tools` is set. Do not combine
`disabled_tools` with an operator `--tools`: that puts two `--tools` on one
command line, and which wins is Claude Code's parser's business. Include
`ToolSearch` in an operator `--tools` unless the backend is known not to defer
MCP schemas behind it. `--restricted` is the file fence: without it, a `Read` of
any file the server user can open is auto-approved. A `--system-prompt` or
`--system-prompt-file` edit reaches a *resumed* conversation only with
`--system-prompt-snapshot off`; editing only the prompt file's contents changes
no document byte and bounces nothing. `--permission-mode` through
`cc_extra_args` is unsupported.

`send_budget` is the send budget of each of the agent's conversations: a whole
number of at least 1, falling back to `messaging { default_send_budget }`.
Every publish, push, bus-provoked turn and priced automation job write
(`AutoCreate`, or an `AutoEdit` that sets a job's action or trigger or enables
it) a conversation causes draws one unit. Time never refills it; only a person's interaction reaching the
conversation does — their chat message in it, or a delivered bus message
carrying impetus, which only a sender holding the `mint_impetus` grant can
mint. Automation fires of the agent's jobs do not draw it; they are bounded by
the `automation` section ([Automation limits](#automation-limits)). A
`send_message` fire delivered into a conversation still provokes a turn there,
which draws that conversation's budget like any bus-provoked turn.

#### Conversation epoch

A singleton agent can be moved to a fresh conversation from the bus: it names a
state channel whose latest message is its conversation *epoch*, and a new epoch
means a new conversation.

```
/// The PA's conversation epoch. A new value starts a fresh conversation.
channel pa_epoch at "brenn:alice-pa.epoch" {
  push_depth = 1;
  retain_depth = 1;
  standing_retain_depth = 1;
  doctype = "brenn.conversation.epoch@1";
}

agent PersonalAssistant {
  singleton = true;
  compact_soft_pct = 75;
  allowed_users = ["alice"];
  conversation_epoch = exact pa_epoch;
}
```

`conversation_epoch` is an `exact` matcher naming a declared `brenn:` channel
with `retain_depth = 1`, and it requires `singleton = true` and exactly one
`allowed_users` entry: the epoch decides that user's current conversation. The
latest message is an opaque epoch string: the body is trimmed, and must be non-empty and at
most 64 bytes. Anything else is refused for the agent with a warning alert, and
the previous epoch stands.

When the app's newest conversation does not carry the channel's latest epoch,
Brenn creates a new conversation, which becomes the current one. The successor
inherits the old conversation's bus positions: nothing the old one already saw
is redelivered, and whatever landed after its position is owed to the new one.
The old conversation's rows, chat channels and roster entry remain. Its session
is retired at its next idle moment; a turn in progress finishes first. Open
browser tabs switch to the new conversation when the old session ends or the
new one spawns.

The check runs at boot, on every publish to the channel, and at every idle
moment of the agent's sessions. A conversation that existed before the agent
named a channel carries no epoch, so the first epoch ever published resets it.
Adding, removing or changing the attr needs a restart.

Anything that can publish on the channel can reset the conversation. The in-tree
`conversation-recycler` component (`use @conversation-recycler::*;`) is one such
publisher: it counts messages on one channel and publishes a fresh epoch once
the conversation has gone idle.

#### Context handoff

By default, Claude Code's compaction keeps a long conversation going: a summary,
later a summary of the summary. With a `context_handoff` block the agent keeps a
short list of context facts instead. Each conversation has its own list, except
that all conversations of a singleton share a `file` without `{conversation}`
(below). The block is above all for a singleton, whose conversation never ends,
but any agent can have it.
When the context gets long, Brenn asks the agent to update the list and to call
`RequestCompaction`. Brenn then replaces the Claude Code process with a new
session that starts from the list and the end of the chat. In the browser it
stays one conversation.

```
agent PersonalAssistant {
  singleton = true;
  compact_soft_pct = 75;
  mount ws-alice { working_dir = true; }
  context_handoff {
    file = "context.facts";
    mount = "ws-alice";
    target_chars = 25000;
    chat_history_chars = 25000;
    bus_message_chars = 2000;
  }
}

agent HouseHelper {
  multiuser = true;
  allowed_users = ["alice", "bob"];
  compact_soft_pct = 75;
  mount ws-house { working_dir = true; }
  context_handoff {
    file = "context/{conversation}.facts";
  }
}
```

| Attribute | Meaning |
|---|---|
| `file` | The file with the agent's facts, relative to its working directory or to `mount`. `{conversation}` in it stands for the conversation's id (below). Without `file`, Brenn keeps the list. |
| `mount` | The repo name of the mount that `file` is in. Only together with `file`. |
| `target_chars` | The size, in characters, the agent is asked to keep the list under; 25000 if left out. It is reported to the agent and never enforced. The list is sent at the start of each session. A request to hand off names only its size. |
| `chat_history_chars` | How much of the end of the chat a new session is given, in characters, at most; 25000 if left out. `0` switches it off. |
| `bus_message_chars` | How much of one bus message in that chat a new session is given, in characters, at most; 2000 if left out. |

Wherever the list is, the agent reads it with the `ContextFactsQuery` tool and
edits it with `ContextFactsEdit`. It can read the whole list, or only the facts
that match a filter, such as this one for facts with an ID above 4 that mention
the garage or the front door:

```
ID>4
text~garage OR text~"front door"
```

`brenn-facts-filter/grammar/facts_filter.fltkg` has the filter's grammar.

There are three places for the list:

| Place | Configuration | Who commits it |
|---|---|---|
| A read-only mount (recommended) | `file`, in a mount with `access = read-only` | Brenn |
| The working directory, or a mount the agent can write | `file` | the agent |
| Brenn's own directory | an empty block, `context_handoff {}` | Brenn |

In a read-only mount the agent can read the list with its other tools, search it,
and look at its history and diffs, but it cannot damage it, because
`ContextFactsEdit` is its only way to change it:

```
agent PersonalAssistant {
  singleton = true;
  compact_soft_pct = 75;
  mount ws-alice { working_dir = true; }
  mount alice-facts { access = read-only; }
  context_handoff {
    file = "context.facts";
    mount = "alice-facts";
  }
}
```

Refused: the block without any `compact_*` setting; `mount` without `file`, or
naming a mount the agent does not have; a `file` that is not a plain relative
path (absolute, or with `.` or `..`); a `file` without `{conversation}` unless
the agent has `singleton = true`; any other `{` or `}` in `file`; and
`target_chars = 0` or `bus_message_chars = 0`.

**`{conversation}`** can stand anywhere in `file`, also as part of a name, and
more than once. In an f-string it is written `{{conversation}}`. An agent without
`singleton = true` has many conversations, and each needs a list of its own, so
there it is required. A singleton that has several users, or that moves to a new
conversation through a [conversation epoch](#conversation-epoch), can use it for
the same purpose.

**The end of the chat** goes to every session that starts with nothing, word for
word, with the time and speaker of each turn. If the agent has `prefix_username`, which
is on by default for a `multiuser` agent, each typed message is given with the
name of the user who typed it, and otherwise as the user's. A chat message that
came over the bus is always given with its sender's name. An attached file is
given as its path, a secret one as its name with the instruction not to read it. The messages that the agent
was given on its subscribed channels are in the chat with their channel and
sender, an MQTT message also with the topic it was published on if the channel is
a filter with a wildcard (at most 500 characters of it), and those it sent with their address. Of a bus message
longer than `bus_message_chars` only the start is given, with a note of its full length; of
an attachment, or a body that is not text, only the type and size. Messages that
the agent looked up itself with `MessageChannelGet`, other tool calls and their
results, thinking, the text of subagents, and notices from Brenn and Claude
Code are left out. Messages sent before Brenn kept a record of them are missing.
When the agent edits or cancels a message it scheduled, the change is given as a
turn of its own, with the whole message, and the original is marked as edited or
cancelled later. A change made in another conversation of the agent, or before
Brenn kept a record of changes, is not shown.
If all this is longer than `chat_history_chars`, the oldest turns are dropped, and the oldest one that
still fits in part keeps its end. The chat does not reach back past a `/clear`
that Claude Code acted on, which it does only if messages reach it without a
prefix (`prefix_device`, on by default, adds one). A session that is resumed or
was compacted is not given the chat.

A new session starts with the list and the chat already in its context, so set
the `compact_*` thresholds well above `target_chars` and `chat_history_chars`
together, or it will soon be asked to hand off again. Text of this kind runs to
roughly 3 characters a token, so the two defaults together take about 16,000
tokens.

**When it happens.** The agent's `compact_*` settings decide when Brenn asks for
a handoff, or compacts a conversation of an agent without the block. Any agent
can set them; a singleton, and any agent with the block, must set at least one.
Percentages that are
left out then default to 60 (`compact_reminder_pct`), 75 (`compact_soft_pct`),
80 (`compact_red_pct`) and 95 (`compact_hard_pct`), and `compact_idle_secs` to
270; the token limits (`compact_*_tokens`) stay off unless set.

Over the soft threshold, Brenn asks once nothing has happened in the conversation
for `compact_idle_secs`, whether or not a browser tab still has it open. When the
last tab leaves in that time, the Claude Code process stays for the rest of it,
and stops after the handoff or compaction. A chat message cancels the request.

With `context_handoff`, Brenn asks again as long as the context is over the soft
threshold, but only once something new has reached the agent since the last
request: a message from the user or the bus, an event, an answer to a card, or a
turn that Claude Code starts by itself, such as one about a finished background
task. A notice that commits were made in the agent's own clone of a repo does not
count, because they are usually its own. Commits that Brenn pulled from the
remote do count. So does the notice that a clone can no longer be pulled, which
comes again once a day while that lasts. Then the next request comes after
`compact_idle_secs`, as the first did.
While nothing happens, Brenn is silent, because asking again could not change the
answer. That holds also for a request whose turn failed or was interrupted. After
the last tab has closed, the process stays for one request, and stops if its turn
brings no handoff.

Some processes do not stay for a request at all. Once no tab is left, the time
that `persistent` adds is over, and the window after chat over the bus has ended as
well, these stop without being asked, at the end of a running turn or of
background work:

- one of an agent with `single_instance = true`;
- with `context_handoff`, one that runs on another Claude account than the agent's
  current goal, because it can no longer change accounts.

A process that a reload or a [conversation epoch](#conversation-epoch) replaces
stops too. The next message starts the conversation again, and Brenn asks again if
it is still over the threshold, except where a newer conversation has replaced it.
A process that only a message on a subscribed channel woke, and that no tab or
chat over the bus has reached since, is not due to stop, so Brenn asks its agent
like any other, whichever account it is on and also with `single_instance`.

Set `compact_hard_pct` below its default of 95, with or without this block.
Claude Code can compact on its own, or refuse a message, before the context is
95 % full: in our measurements, somewhere between 76 and 94 %.

**Nothing is forced.** The new session knows only the list and the end of the
chat, so it starts only when the agent calls `RequestCompaction`. Brenn refuses the call while the list
is empty or cannot be used, or while the agent has background tasks running.
After three requests in a row that led to no new session, Brenn raises one Warning
alert. It still asks again each time something new has happened. If the context fills up before a handoff, Claude Code compacts, on its own or because
Brenn sends it `/compact`, and the agent is given its list again with the next
message. After each compaction the chat shows a card "Context facts sent again"
with the size of the list and its target. A "Context full" alert comes as well
only when Claude Code's automatic compaction (`autoCompactEnabled`, on by
default) is off.

**A list that Brenn keeps** is `<database path>.context/<conversation id>.facts`,
one for each conversation. The directory has mode 0700 and the file 0600; both
are created when the agent first edits the list. Brenn does not use a file there
that is a symlink, has more than one hard link, or is larger than 256 KiB.

The directory is a git repository, in which Brenn commits the lists some time
after an edit. With a `remote` in the
[`context_facts` section](#committing-context-facts) it also pushes them, which
is their backup. Without one, the lists and their history are in this one
directory, and losing the disk loses both, so back it up together with the
database. That section also says what happens if a list is deleted, and how to get
an old version back.

To restore all lists from the remote, stop Brenn, move away what is left of the
directory, and clone the remote, all as the user Brenn runs as. Name the branch, or
the clone can turn out empty:

```
install -d -m 0700 <database path>.context
git clone --branch main <remote> <database path>.context
```

The lists belong to the database that was in use with them, because the files are
named by its conversation ids.

To write or repair a list by hand, find the conversation's id. It is
the number at the end of the conversation's address, `/app/<agent>/c/<id>`. For a
singleton it is the newest one of the user and the agent:

```
sqlite3 <database path> "SELECT c.id FROM conversations c JOIN users u ON u.id = c.user_id
  WHERE u.username = 'alice' AND c.app_slug = 'alice-pa'
  ORDER BY c.created_at DESC, c.id DESC LIMIT 1"
```

It prints nothing if that user has no conversation with the agent yet. Then edit
the file as the user Brenn runs as, with a graf release newer than 0.5.0 on the
host. `graf facts apply` never creates a file, so the lines before it do; they
keep the contents of a list that already exists:

```
install -d -m 0700 <database path>.context
touch <database path>.context/<conversation id>.facts
chmod 0600 <database path>.context/<conversation id>.facts
graf facts apply <database path>.context/<conversation id>.facts <<'EOF'
+ The garage door was fixed on Dec 20
EOF
```

A session that already has the list is not told of a change made by hand. The
next session is given the list as it is then.

**A list in a repo** is an ordinary file in the agent's working directory or in
one of its mounts. If the agent can write it, the agent is told to commit it with
its other work, and Brenn does not commit it.

- A file ending in `.md` or `.markdown` must hold exactly one fenced `facts`
  block, and Brenn uses only that block. Any other file is one bare list.
- The list starts with `// facts v1.`, and Brenn refuses a list without a version
  or with one it does not know.
- An agent that has graf, in a release newer than 0.5.0, can also use
  `graf facts apply` on a file that it can write. The two wait for each other.
- The first edit creates the file, and its directories if they are missing. Until
  then the agent and the card in the chat say that the file does not exist. If you
  expected a list there, check `file`; Brenn's log names the path that was created.
- Brenn does not read or edit it through a symlink, if it has more than one hard
  link, or if it is larger than 256 KiB. It does not edit a write-protected file.
- An edit replaces the file by a new one with the same permission bits. An access
  control list and a group of its own are lost.
- With `{conversation}` in `file`, each conversation has a file of its own and
  starts without facts. Without it, which only a singleton may do, all of the
  agent's conversations share one file.
- Files of conversations that are no longer used stay in the repo; Brenn deletes
  none. Conversation ids start again with a new database, so two Brenn instances
  that share a repo need different directories.

**A list in a read-only mount** is committed by Brenn some time after an edit, at
the times that the [`context_facts` section](#committing-context-facts) sets, and
pushed to `main` of the repo's remote. Brenn commits only the lists, whatever
else is changed or staged in the clone, and the agent is not told of these
commits.

To set one up, configure it as in the example above, and follow these steps. If
the agent has a list already, also see **If you move the list** below.

1. Use a repo whose remote has `main` as its default branch, and give it a first
   commit. Brenn clones it at the next start and works only on `main`. While the
   repo is empty, Brenn's pulls fail and raise an alert.
2. Give the user Brenn runs as write access to the repo. Brenn pushes with that
   user's credentials, and access that is enough to clone and pull is not enough.
3. After the first edit, check that the commit has reached the remote; with the
   default times it is made after ten minutes. Nothing tests the push earlier. Each
   failure is in Brenn's log, but the alert comes only after the fourth in a row,
   about 40 minutes after a single edit.

Also:

- Only a container enforces `access = read-only`. An agent without one can write
  the file all the same.
- Every agent that mounts the repo can read all of it, with its history. Agents
  that serve different users need different repos.
- The repo works best with Brenn as its only writer. Before a commit Brenn pulls
  what others have pushed, unless `auto_pull` is off for every mount of the repo.
  If they push at the same moment, or change the list while Brenn has an
  uncommitted edit, Brenn still commits, but its push is refused until somebody
  merges in the clone, `<repo_dir>/<repo>`, with `git merge` and not `git rebase`
  ([why](#committing-context-facts)). If nobody does, the alert of step 3 comes.
- Leave `main` checked out in the clone. Brenn commits no list while another
  branch, or none, is checked out, as during a rebase, while a merge, cherry-pick
  or revert is unfinished, or while `main` has no commit although the clone has
  `origin/main`; that counts as a failed commit. Brenn pushes the clone's `main`.
  If another agent mounts the repo read-write, the push takes along what that agent
  has committed there.
- The list must not be ignored by a `.gitignore`; Brenn cannot commit it then.

**If you move the list,** by changing `file` or `mount`, or by adding or removing
`file`, each conversation is given the new list with its next message. Brenn does
not copy the old one, and without a copy the new list starts empty. So:

1. Stop Brenn. Do the next two steps as the user it runs as.
2. If the new place is in a repo that Brenn has not cloned yet, clone it:
   `git clone <remote> <repo_dir>/<repo>`. Otherwise the copy in the next step keeps
   Brenn from starting, because the directory then has files but is no clone.
3. Copy the file to its new place. Do not move it: if the file of a list that Brenn
   keeps is gone, Brenn reports the list as deleted. It does the same for a list in
   a read-only mount if you move it while Brenn runs. If only one of the two files
   ends in `.md` or `.markdown`, copy just the list, with its `//` line: such a file
   holds it in a fenced `facts` block, and any other file holds nothing else.

   If Brenn is to keep the list, the new place is
   `<database path>.context/<conversation id>.facts`. Find the id as described under
   **A list that Brenn keeps**, create the directory with `install -d -m 0700`, and
   give the file mode 0600.
4. Change the configuration and start Brenn.

Brenn then no longer commits or pushes the old file in a read-only mount. Look at
`git status` in that clone, and commit and push yourself what is left there: an
uncommitted edit, commits that are not pushed, or the deletion if you delete the
file.

### Assemblies

An assembly is a parameterized group of entities, stamped once per deployment of
the pattern. It may stamp channels, a surface, instances, and grants about
another entity — not definitions, and not an `acl` (which would have no
enclosing entity to be about).

```
assembly Deskbar(slug: String, driver: Agent) {
  channel layout at f"brenn:{slug}.in.chrome.layout" {
    push_depth = 1;
    retain_depth = 16;
    standing_retain_depth = 16;
  }
  surface bar {
    slug = f"{slug}";
    grants = [subscribe, publish];
    new chrome: Chrome {
      grants = [ports, log, dom, page-dom];
      chrome = true;
      in layout <- layout;
      in theme <- "local:brenn/theme" { push_depth = 1; }
      in link-state <- "local:brenn/link-state" { push_depth = 1; }
      in surface-state <- "local:brenn/surface-state" { push_depth = 1; }
      in toast <- "local:brenn/toast" { push_depth = 8; }
      io toast-tick { push_depth = 1; retain_depth = 2; }
      io state { push_depth = 0; retain_depth = 1; }
    }
  }
  grant driver subscribe prefix f"brenn:{slug}.";
  grant driver publish prefix f"brenn:{slug}.in.";
}

new alice-desk: Deskbar(slug = "alice-desk", driver = alice-pa);
```

Parameters are typed — `String`, `Int`, `Bool`, `Table`, `Channel`, `Agent`,
`Principal`, `Repo` — and may carry defaults. An entity parameter is what lets a
stamping carry its whole footprint, authority included, instead of leaving half
of it in the agent class. An assembly earns its place at the **second** stamping
within one document; a single stamping stays longhand.

A stamp takes a **ceiling** as well as arguments — what the arrangement it
stamps may hold (*Authority*, *Principals*). Three forms, in the order a
document usually reaches for them:

```
new demo: DemoLoop(slug = "demo", source = feed);                       // nothing written
new demo: DemoLoop(slug = "demo", source = feed) { grants = [ports]; }  // a ceiling
new page: Page(slug = "demo") under ui;                                 // exactly `ui`
new page: Page(slug = "demo") under ui { grants = [dom]; }              // less than `ui`
```

`under <name>` names the principal the stamp is under; a body narrows what it
hands down. A body with `under` and nothing to narrow is refused — `under ui;`
is how a stamp says "exactly `ui`" — and so is a `grants`, `surfaces` or `acl`
line that narrows nothing. A `fuel` line may equal the inherited one. Anything
in a stamp's body other than `grants`, `surfaces`, `fuel` and `acl` is refused
too: per-instance values are assembly parameters, and a stamp's body is its
ceiling.

A `Principal` parameter is the only way an assembly body can name a principal,
the way an `Agent` parameter is the only way it can name an agent, and it is
legal only as the target of `under`. Which is the shape a deployment tree has:
the principal is declared once at the root, handed to the assembly, and the
stamps inside it are `under` the parameter.

```
// the root document
principal demo_ui { grants = [dom, log, page-dom, ports, publish, subscribe]; }
new deployment: DemoDeployment(ui = demo_ui);

// the assembly
assembly DemoDeployment(ui: Principal) {
  new demo: DemoPage(slug = "demo") under ui { grants = [dom, log, page-dom, ports]; }
  new split: DemoSplitPage(slug = "demo-split") under ui;
}
```

`under` and a ceiling apply to an assembly stamp only. A component instance
holds what its own `grants` and bindings say, so `under` on one is refused, as
it is on an agent.

### Attachers and ingress

Five more declarations, each a body of attrs:

- `remote <name> { … }` — a native daemon that attaches to the bus over the
  wire, with a token file, transport grants, and ACLs. Four optional keys
  bound what it may do:
  - `publish_burst`, `publish_per_sec` — the per-connection bucket in front of
    every single `Publish`: burst tokens and sustained refill per second.
    Default 60 and 1, as a surface's. Zero is refused, and so is a value
    above the bus's per-sender send rate (`messaging { default_send_rate }`),
    so the bucket trips no later than the bus does.
  - `max_sessions` — concurrent sessions admitted for the remote. Default 2,
    so a reconnect after a netsplit lands while the half-dead session drains;
    the sessions share one parked set and one send budget.
  - `max_subscriptions` — concurrent subscriptions per session. Default 256.

  A remote's attach send budget — 256 tokens, refilled one per 15 seconds,
  drawn by every durable `Publish` and every `PublishBatch` entry — is fixed
  and has no key (`docs/message-bus.md` §2.1.3).
- `webhook <name> { … }` — an HTTP ingress endpoint: mount path, content type,
  and named sub-blocks for `signature`, `key`, and `replay_protection`. The
  replay block names its guard by installed package —
  `component = "replay-generic";` — and, unlike a consumer's, that name is
  anchored by no import: a replay component ships no module, so a typo surfaces
  at boot rather than at compile.

  An endpoint delivers the request body itself onto its `webhook:<slug>`
  channel, typed with the endpoint's content type (normalized, without
  parameters), with the request's metadata in the envelope's `transport` key
  (`docs/message-bus.md` §2.7.1). Every endpoint states a
  `transport_ceiling_bytes` within `messaging { max_blob_bytes }` and a
  content type the bus accepts; config-check, boot and reload refuse it
  otherwise. A body over `messaging { max_body_bytes }` (64 KiB by default)
  and within the ceiling (1 MiB by default) is carried as the message's
  `payload` attachment. A text content type (`application/json`, the
  default, or `text/*`) requires a UTF-8 body; a non-text one such as
  `application/octet-stream` takes any bytes and delivers a non-text body. A declared parameter is dropped, not applied, so one that
  would make the type non-text (`text/csv; charset=windows-1252`) is refused.
- `mqtt_client <name> { … }` — a broker connection; `mqtt:<client>:<topic>`
  addresses name channels through it. `outbound_payload_cap_bytes` bounds
  the bytes one `MqttSend` call, or one fire of an automation's
  `mqtt_publish` action, publishes through the client (default 4194304,
  4 MiB); a call over it is refused `payload_too_large`, and a job's fire
  over it is recorded as a failure. A
  component's `mqtt-publish` is held to it as well, and a payload over it
  answers `invalid-payload`. `0`, or a value over
  4294967295, refuses the document at load. `docs/message-bus.md` §2.7.2 has
  `MqttSend`'s contract.
  Every client also has a host-written connection-state channel,
  `brenn:mqtt-connection.<client>`, whose newest message says whether the
  client is connected and whether its previous session ended uncleanly
  (`docs/message-bus.md` §2.7.3, *Connection state*). Nothing may read it
  until granted: an agent by `acl subscribe [exact
  "brenn:mqtt-connection.<client>"];` and a runtime `MessageSubscribe`, a
  component by `in state <- "brenn:mqtt-connection.<client>" { … }`. Grant
  the exact address; a prefix reaches every client whose slug continues it.
  Nothing may write it: an `acl publish` entry reaching into
  `brenn:mqtt-connection.`, and an `out` or `io` port on it, are refused.

  `qos` — 0 or 1, default 1 — is the QoS of the broker SUBSCRIBE for every
  filter of the client, and nothing else: a publish carries its own QoS, 0 to
  2. `2` refuses the document at load: the client's MQTT library forgets, on
  every lost connection, which QoS 2 messages it has received, so on a kept
  session a message could arrive twice or the connection fail on every
  reconnect (`docs/message-bus.md`, "An `mqtt:` filter is subscribed at its
  client's QoS").

  `session_expiry_secs` — default 0 — is how long the broker keeps the
  client's session after the connection ends. At 0 every reconnect starts a
  new session. Above 0, a reconnect within that time resumes the session: the
  broker delivers what it queued for the client's filters at QoS 1 while Brenn
  was away, and publishes that were in flight are completed rather than sent
  again (`docs/message-bus.md` §2.7.3, "QoS across a reconnect"). It is a
  maximum the broker may shorten; an outage longer than it ends as a new
  session. A kept session queues only what the broker delivers at QoS 1; the
  retained replay at each connection brings the rest of the client's retained
  topics up to date. A new process resumes the session with whatever filters
  an earlier process left in it, and cannot withdraw one it never holds
  itself; a reload that removes the client ends the session when the client
  is connected, and one that declares it again starts a clean one on its
  first connection (`docs/message-bus.md` §2.7.3, "Sessions that end and
  start on purpose", has the limits of both). An expiry above 0 adds a second
  way for a retained topic published at more than one QoS to leave its channel
  on an older value than the broker's — a value queued during the outage
  arriving after the replay of a newer one — beside the way that needs no kept
  session; the rule that avoids both, one QoS per retained topic, is in
  `docs/message-bus.md`'s *Retained replay*.

  `stop_wait_secs` (default 60) is the longest a stop of the client's session
  — a server shutdown, a reload that changes the client, or one that removes
  it — waits for the broker: first for the answers to messages already in
  flight, then for the connection to take the DISCONNECT. One deadline, set
  when the stop is requested. It is a maximum, not a wait: a session with
  nothing in flight stops at once, and on a broker that answers the wait ends
  with the last acknowledgement. Nothing is handed or resent during it, and
  nothing reads it while the session runs; a message still unanswered when it
  ends is reported `unknown`, `stopped`. `0` means do not wait: answers that
  have already arrived are still reported as what they are, everything else
  in flight is `unknown` at once, and the DISCONNECT goes out only if the
  connection takes it without waiting. A negative value, a non-integer or one
  over 4294967295 refuses the document at load. Changing it restarts the
  session, whose stop runs under the old value.

  Why 60. The wait costs nothing unless the broker is not answering, so the
  number is chosen for that case, where a longer wait only ever turns an
  `unknown` into an outcome. Its ceiling is the service manager's stop
  timeout: the value must be shorter than it (systemd: `TimeoutStopSec`, 90 s
  unless set), or the process is killed in the middle of the wait and every
  session's stop becomes a crash — each in-flight message a `handed` with no
  outcome. So the default is set from that ceiling down, not from a measured
  latency up; no figure for how long a broker on a bad link takes to answer
  is known. Ten seconds without an answer is ordinary, so the default is well
  clear of that, and the margin under 90 is wide because the two errors are
  unlike: overrunning the ceiling by a second crashes every session, while
  stopping thirty seconds short loses only the answers that would have come
  in those thirty seconds. That it is 60 and not 45 or 75 is a judgement about
  that margin, not a derivation. A server shutdown stops every session at
  once, so it waits for brokers no longer than the largest `stop_wait_secs`
  among them; what follows the wait does not wait on a broker.
- `repo <name> { remote = …; }` — a git remote plus a slug, mounted by whichever
  agents want it.
- `mcp_server <name> { … }` — an MCP server every app that wants it references
  by name.

### Authority

Authority is written in two layers, and both are deny-by-default.

**Layer 1, `grants`** — what a running entity holds, in the vocabulary its own
entity type states.

A component instance's grants name capabilities: `ports`, `store`, `log`,
`alert`, `config`, `mqtt`, `takeover`. Most of them select whether a WIT
interface is linked into the artifact at all; `takeover` names no interface and
is gated at the binding instead. Which of them a host can implement is fixed — a
page has no `store` and no `mqtt`, a top-level consumer has no page to take
over — and the illegal word is refused by name at the instance rather than left
out of the vocabulary.

`mqtt-port` grants the `brenn:processor/mqtt-port@0.4.0` interface:
publishing on a port the class declares `on mqtt` with QoS, retain and a
lifetime stated per message, and asking which input port receives that port's
reports ("An `out` port bound to MQTT", above). The interface is not yet
declared stable. It is backend-only, like `mqtt`, and pairs with no ACL entry:
the publish is made under `ports`, and the port's binding is the authority to
reach its topic. An artifact that calls its `publish` imports `blobs@0.3.0`
and `ports@0.2.0` for their types, so its class requires `ports`, `blobs` and
`mqtt-port`.

`blobs` grants the `brenn:processor/blobs@0.3.0` interface: reading the
attachments of the messages an activation is handed, creating blobs, and
publishing messages that name them. On a top-level instance the whole
interface is served. On a placed instance everything but the tool-call forms
and `open-request` is — reading, creating and publishing, on the page's wire
and page-local channels alike — and a kind that imports `open-request`,
`call-async`, `call-async-for` or `complete` is refused when its artifact is
checked at boot. It pairs with no
wiring, like `log`: a component that only reads blobs binds no output. A
component that publishes with attachments also needs `ports`.

A surface's blob door follows from these grants and needs no configuration of
its own. The surface has a door when some placed instance is granted `blobs`;
the door uploads when some instance granted `blobs` has a declared output on a
wire channel (not `local:`). Such an instance may attach blobs only on its own
declared wire outputs; the surface error channel, which every instance may
report on, takes no attachment unless an instance's output is bound to it. A
surface whose `blobs` instances only read, or publish only on page-local
channels, keeps a door that does not upload.

A `surface` or a `remote` — the two attach-route entities, a browser page and
a native daemon — writes **plane** words instead: `subscribe`, `publish`, and
`alert`. A plane is one word here and one right per address scheme in the config
it lowers to, so `subscribe` covers the durable and the ephemeral scheme at
once, and on a surface whose instances bind an `in` port to MQTT, the MQTT
scheme too (*A surface bound to MQTT*, above); a remote reaches no MQTT
scheme. The scheme-compound spellings that lowered config uses
(`ephemeral_publish`, `mqtt_subscribe`, …) are refused by name, pointing at the
plane word to write instead. An agent states the two planes plus
`dynamic_subscribe` and `pwa_push`. What a page's components may do *within* the
page is a component grant, never a wire right.

**Layer 2, `acl`** — what that capability reaches, as matchers over addresses:

```
acl subscribe [
  exact pa_alice,
  prefix "brenn:surface.",
  endpoint f"{push_endpoint}",
  topic_filter f"{mqtt_cal_delta}"];
```

`exact` and `prefix` take a channel handle or an address string. Write a
`prefix` that ends at a segment boundary (`.` or `/`) so it cannot reach past
the family it names — a channel *tuning* prefix is required to, and an ACL
prefix that does not is a wider grant than it looks. A matcher may carry an
inline-table tail (`prefix "…" { push_depth = 4, retain_depth = 64 }`) where the
subscription's depths belong with the scope. `grant <entity> <plane> <matcher>;`
is the cross-entity form — authority written *about* another running entity,
which is what an assembly needs to wire its driver. It names a running entity,
never a `principal` (*Principals*, below): a principal's authority is its own
body, and a grant widens something that runs.

An MQTT publish entry is written the way a subscribe entry is: a `topic_filter`
naming the client and the topics it admits, one entry per filter.

```
acl publish [
  topic_filter "mqtt:broker:alice/+/set",
  topic_filter "mqtt:broker:alice/cmd" { publish_per_activation = 2.0, publish_capacity = 4.0 }];
```

A subscribe entry covers a subscription when, level by level, each of the
subscription's levels is matched by the entry's; a `#` in the subscription is
matched only by a `#` in the entry at the same level or earlier. So `topic_filter
"mqtt:broker:+/#"` does not cover a subscription to `#`, although the two
filters match the same topics: write `#`. A publish is
admitted when some entry names its client and its filter matches the concrete
topic. On both planes the MQTT matching rules apply: `#` and a leading `+`
reach nothing whose first level starts with `$`, so `topic_filter
"mqtt:broker:#"` covers every subscription and admits every topic on `broker`
except those, and a `$SYS/…` subscription or topic needs an entry that spells
the first level (`topic_filter "mqtt:broker:$SYS/#"`). The filter's syntax is
checked when the document is loaded. A `client "mqtt:<c>"` entry, which names a client and no
topics, is refused in deployment text with the `topic_filter` line to write;
packaged text is read differently (*Stamps*, above).

The tail on a top-level component's publish entry tunes the MQTT egress sink
for that entry's **client**, not for the filter it sits on: one client is one
sink with one budget, however many filters name it. Both keys are optional and
both are token counts, spelled as the `out` binding spells the same two knobs;
a client none of whose entries carries a tail stays on the runtime's default
budget. Two budgeted entries naming one client are refused, and only a
top-level component holds a sink of its own — the tail on any other entity's
publish entry is refused too, and so is a tail on a ceiling's publish line: a
ceiling caps reach, and a budget is the arrangement's own.

An `out` port bound to an MQTT topic (*Instances and bindings*, above) needs no
publish entry in the deployer's own text: there the binding is its own
authorization, as a link's is, because the deployer wrote its client and topic.
In a stamped packaged assembly, top-level or placed on a surface with
`extend surface`, it is reach the stamp's ceiling must name: the binding
confers publish reach on its client for the topic its template spells, each
`{name}` level written `+`, and the stamp is refused unless its ceiling, or
the principal it is under, holds `acl publish [topic_filter
"mqtt:<client>:<filter>"]` for it, compared literally as ceilings compare
topic filters; such a ceiling line is not dead. `reply_topic` confers
nothing. An `in` port bound to a filter confers its derived subscribe entry
the same way. In either text, the binding derives no `mqtt_publish` entry, an explicit `acl publish` neither covers it
nor has to, and it does not pair with the `mqtt` grant, which reaches only the
`mqtt` functions' publisher-stated topics. Its `outcomes` channel is the
exception: a delivery status is published on the component's authority, so
`outcomes` derives an `exact` `brenn_publish` entry for that channel, and under
an explicit `acl publish` the channel must be covered. A bound port's bucket is
the port's own, from its binding's tail; a tail on a `topic_filter` entry
stays the budget of the `mqtt` functions' client.

A component states no plane at all: its transport rights are read off its
bindings and ACL entries. Two of its capability words therefore pair with
wiring, and the pair is checked both ways — a component that sends and grants no
`ports` is refused, and so is one granting `ports` that neither binds an output
nor states a publish entry, because the interface then reaches nothing. `mqtt`
pairs with an `mqtt_publish` entry the same way at the top level. Those two are
the pairs the DSL itself refuses; most of the remaining words pair as well,
checked when the document is loaded rather than when it compiles: `config` with a
`config` map, `store` with a `store_path` (top level, where the store exists),
`alert` with the enclosing surface's own `alert` grant, and `takeover` with a
binding to a takeover-plane channel. Each is checked in whichever directions
carry a meaning — a map no component may read and a grant that reads an empty map
are both refused, and so are a takeover binding without the grant and a
`takeover` grant that binds no takeover plane. `log` is the one word that pairs
with nothing.

**The spec fit check** joins the two ends of the component story. A class states
what it needs; an instance states what it is given; both directions are checked:

- every word in the class's `requires` must appear in the instance's `grants`;
- every granted word must appear in `requires ∪ optional` — a grant the class
  never asked for is refused, because the spec is the vocabulary.

A class's `fuel` is held to the first direction only: an instance must grant at
least what is declared, and may grant more (*Fuel*, above).

`requires` is written by every class: a component that needs nothing writes
`requires = [];`. **Only a word with no interface behind it may be optional.** A
component reaches a capability through a WIT import, and the host links that
interface only where the instance was granted the word; an artifact cannot
import conditionally. So an optional *interface* grant is unexercisable in both
directions — an artifact that imports the interface panics at load under an
instance that omits the word, and an artifact that does not import it is
unchanged by holding it. The word is refused where it is written, and the fix is
to move it into `requires` or drop it from the spec. `takeover` is the exception
that shows the rule: it names no interface, being consent to a binding the page
gates, so nothing links conditionally and a surface where no component requests
the overlay hands its chrome no takeover plane to bind.

A class requiring `store` placed on a surface refuses twice, once for host
legality and once for the missing grant. Both diagnostics are true and point at
the same contradiction.

### Principals

Everything above is authority a running entity holds. A **principal** is
authority and nothing else — a declared bundle of grant words and reach, with no
runtime body, that exists to be delegated from. Nothing lowers one; it is a
compile-time statement about what the deployment is willing to hand out.

```
/// Every UI arrangement this deployment hosts holds at most this: the page
/// words, and the household families on both planes.
principal ui {
  grants = [dom, log, page-dom, ports, publish, subscribe];
  acl subscribe [prefix "brenn:house."];
  acl publish [prefix "brenn:house."];
}

/// Fewer words, the same reach.
principal ui_readonly under ui { grants = [dom, log, page-dom, ports]; }

/// The same words, publish narrowed to the command family.
principal household under ui { acl publish [prefix "brenn:house.cmd."]; }
```

The body is `grants`, `surfaces`, `fuel` and `acl` lines and nothing else, and
the words come from every grant vocabulary at once: `page-dom` beside
`ephemeral_subscribe`, and the one spelling the two vocabularies share,
`alert`, covering both a component's alert capability and a surface's alert
attach right. Both words consent to the same consequence — this arrangement may
page the operator — so a deployment spells that consent once.

**`surfaces` is the third axis: where an arrangement may place components.**

```
principal assistant_automations {
  grants = [ports, log, dom];
  acl subscribe [prefix "brenn:automations.", prefix "brenn:r-deskbar.in."];
  acl publish [prefix "brenn:automations."];
  surfaces = ["r-deskbar"];
}
```

A list of slugs, each of which must be a surface the merged document carries —
a slug no surface holds caps no placement and is refused at the entry. It is
attenuated exactly as `grants` is: a written line replaces the inherited one, a
slug the parent does not hold is excess, and a list identical to the inherited
one narrows nothing. What it caps is `extend surface`: every contribution block
confers its slug on the stamp it was expanded inside and on every stamp above
it, and a block whose slug the effective ceiling does not hold is refused at the
block head. A stamp with no `surfaces` — the default — places on no page. The
deployment's own top-level text has no ceiling and is not checked; an assembly
stamped `under p` is, as its channels and consumers already are.

**`fuel` is the fourth axis: how much fuel an instance may be granted.**

```
new demo: DemoLoop(source = feed) { grants = [ports]; fuel = { minimum = 200000000 }; }
principal assistant_automations { grants = [ports, log]; fuel = { per_body_byte = 640 }; }
```

It caps, figure by figure, what any one instance under it is granted, in the
table and with the "at least this" reading of *Fuel* above. It is a cap on each
instance, not a pool they share, and a figure not written is capped at the
standard. An instance over it is refused with the line to write. A written line
replaces the inherited axis whole and may not exceed it on any figure. It
differs from the other axes in three ways:

- `fuel = {};` is legal in a ceiling, and caps every figure at the standard. It
  is how a child takes away fuel its parent holds.
- A line equal to the inherited one is accepted. The line the refusal asks for
  is often the one already on a nested stamp inside the author's bundle, which
  the deployer cannot edit.
- A figure is dead when no instance under the ceiling writes its key, and an
  empty table when none writes `fuel` at all. The value plays no part, so a
  figure the standard has overtaken stays legal.

**`under` delegates, and delegation only narrows.** One relation, *attenuation*,
holds the whole chain together: a principal declared under another holds no more
than its parent, a stamp's ceiling holds no more than the principal it is under,
a nested stamp's ceiling holds no more than the enclosing one, and what a stamp
confers holds no more than its ceiling. The operator is the unnamed root of
every chain, and the operator's authority **cannot be inherited**: a principal
or a ceiling written directly under the operator holds exactly what it writes,
and an axis it does not write is empty.

Each axis is written or inherited, independently. A `grants` line replaces the
inherited words; an `acl` line replaces the inherited entries of the family it
resolves to. Replacement, not intersection — what the reader sees is what the
principal holds, and the compiler proves it fits rather than computing something
the text does not show. Two consequences worth stating plainly, because the
refusals lean on them: **everything a chain will ever delegate is written at the
chain's root**, and a word or a family of reach cannot first appear below it.
`household` above narrows a family `ui` wrote; had `ui` written no `acl` lines,
`household`'s line would be excess over an empty axis and refused.

Subsumption on the reach axis is deliberately literal: exact under exact by
equality, exact under prefix by string prefix, prefix under prefix the same way,
and prefix under exact never. Endpoints and MQTT topic filters compare as
strings — a wildcard ceiling is written as the same wildcard, with no
topic-filter arithmetic. A `local:` family is held by nothing, so it is refused
in a ceiling: a confined channel reaches the one component that binds it and is
authorized by the host that serves it.

**Consent text that consents to nothing is refused**, so what a reader sees is
true. A written `grants`, `surfaces` or `acl` axis identical to the one it
replaces narrows nothing; an identical `fuel` line is accepted, as above. A
ceiling word no instance in the stamp's subtree holds caps nothing, and so does
`grants = [];` over an arrangement that holds no capability. A `surfaces` entry
no contribution under the holder lands on is dead on the same terms. An `acl`
line in a family the arrangement reaches nowhere beyond its own and its handed
channels caps nothing either, nor does a `fuel` figure no instance writes. Each
is dead config and each is refused where it is written.

A `principal` is held to the same two tests, but over the **union** of every
stamp under it — its own, and those under the principals declared under it.
That union is what makes a principal worth declaring once instead of writing a
ceiling per stamp: a word one arrangement narrows away is live text as long as
another arrangement under the same principal holds it, and it is dead only when
none of them does. A principal nothing is under at all — no stamp names it in
`under`, no principal is declared under it — delegates nothing, so every word
and line it writes is text about nothing; that is refused where it is declared.
A chain that reaches no arrangement is one message at its leaf rather than one
per link, since a principal with a child delegates through the child.

A `principal` is a top-level declaration of the deployment's own text. A
packaged module declares none — the consent would then be the author's words,
and a pin bump could widen it without a character changing in the deployment's
file — and an assembly declares none either, since a definition inside an
assembly body would open a second definition-scoping regime. An assembly reaches
a principal the way it reaches an agent: as a parameter (*Assemblies*).

### Mounted documents

A config-carrying mount's `config/` tree is a **fragment**: deployment text
somebody other than the operator wrote, compiled as part of the deployment
under the ceiling the mounts document's `under` clause names. The author's
authority over the tree is whatever gets them write access to it — a push to
the repository a sync clones, an editor on the host — and the `under` line is
how much of the deployment that authority reaches.

**Layout.** `<mount>/config/main.brenn` is the entry. Tree `use` statements
resolve relative to `<mount>/config/`, exactly as the root's resolve relative to
the root's directory, and the grammar's no-`..`, no-absolute-head rule keeps
them inside it. `use @<name>::…` resolves against the same module roots the
root's imports do, so a fragment reaches every mount's vocabulary, brenn's
included.

**One document, one compile.** A fragment is not a second document. There is one
compile, one document identity, one set of refusals and one reload: a fragment
that does not compile, or that exceeds its ceiling, refuses the whole reload
with the old document still running, exactly as a broken module of the
operator's own tree does. Compiling fragments separately and skipping a bad one
would be a fallback, and there are none.

**What a fragment may write.** The vocabulary is narrowed to what a ceiling can
bound:

| item | admitted? |
|---|---|
| `use`, `const`, `channel` declarations, `link`, `assembly`, `new`, `uuid_pins` | yes |
| `principal` | yes, rooted at the ceiling (below) |
| `extend surface "<slug>"` | yes, for a slug the ceiling's `surfaces` holds — and never carrying `chrome = true` |
| `channel at [prefix] "<addr>"` (tuning) | refused — a tuning names a system-minted family by raw address, carries no stamp, and would reach where the ceiling never granted |
| `component` class declarations | refused — a class is declared by its package; a fragment reaches classes through `use @…` |
| top-level `grant` and `acl` | refused — either aims authority at an entity outside the mount's namespace |
| `agent`, `surface`, `remote`, `webhook`, `repo`, `mqtt_client`, `mcp_server`, settings sections | refused — each is a host fact or an entity whose authority is not spelled in ceiling words |
| `chrome = true` on a contributed component | refused — the chrome is the surface's shell: it holds `page-dom`, the whole document rather than a contained subtree, and owns the layout channel and the reserved `local:brenn/*` planes |
| `mount` | refused, as in any deployment document |

The discipline pass stops at the item level, so a fragment stamping a packaged
assembly whose *body* places a surface or an agent passes it and is refused at
the `new` instead — the `new` is the consent to the whole arrangement, and the
assembly stays perfectly good for the deployment to stamp. What a fragment can
end up running is top-level consumers, channels and links, and components placed
on surfaces the deployment declared.

**A fragment curates a display; it does not create one.** The deployment writes
the surface — its slug, its `allowed_users`, its attach `grants` and `acl`, and
its chrome — and a fragment writes `extend surface "<slug>"` for a slug its
ceiling's `surfaces` holds (*Surfaces*, *Principals*). So a mount decides what
is on a page it can neither mint, nor open to a different audience, nor re-skin,
and every contributed binding is capped twice over: by the ceiling's reach, and
by the surface's own explicit `acl` where it has one. On a surface whose `acl`
is explicit, a contribution's channels live under that ACL's prefixes or the
operator widens it.

The kind a contribution places must be described (*Extending a surface*), and a
bundle carrying a `config/` tree describes its own kinds from inside it. What
the operator writes is one standing `prefix "brenn:<prefix>.kind."` entry in the
ceiling's reach — once per mount, never per kind.

**The mount is a stamp, and its ceiling is exactly `p`.** Each config-carrying
mount enters the document as one synthetic stamp, `under` the principal the
mounts document named and writing no ceiling body of its own — which is the
whole mechanism by which its authority is precisely that principal's, with no
narrowing and no amendment. Every handle the fragment declares, at any depth,
is `<mount>.<name>`, so two authors cannot collide on a handle; they can only
collide on an address, which is refused as it always was.

**No default reach.** Stamping an arrangement is consent to a body the deployer
read, so the deployer's stamp reaches the channels that body declares.
Declaring a mount is consent to whatever its author writes next, which is
consent to no address at all. A channel a fragment declares is therefore
authorized like one it binds: its address must be subsumed by reach the ceiling
holds, and a declared address the ceiling reaches on neither plane is refused at
the declaration. The practical shape is an operator who writes
`acl publish [prefix "brenn:automations."];` and its `subscribe` twin, and an
author who builds inside that namespace.

**Default knobs under a ceiling.** A fragment channel runs on the host's
defaults. This rule compares no depth values, so any finite count passes it,
but the channel may not write `unbounded`, `send_rate` or `sink`: those opt the
channel out of the reaper, raise the host's publish budget or write the
operator's archive, and a ceiling delegates addresses, not the host's resources
— fuel excepted, which it delegates only by a `fuel` line. The rule reads only
what a mount's config declares; the operator's root document is untouched by
it. `noise` and `wake_min` describe the channel's own shape, so they remain the
author's.

**Principals inside a fragment.** A fragment slices its own authority for what
it stamps: `principal q { … }` is under the mount's ceiling, `principal r under
q { … }` is under that, and every chain bottoms out at the ceiling rather than
at the operator, whose authority is unreachable from a fragment by
construction. The ceiling itself has no name inside the fragment — `under` in a
fragment names fragment principals only — and a fragment principal's handle is
`<mount>.<q>`, so two fragments each declaring `q` are two principals. Every
rule of *Principals* above then applies unchanged: `q` must narrow the ceiling,
consent text that consents to nothing is refused, and a principal nothing is
under is dead.

The ceiling is the one exemption. Its words cap text the author has not written
yet, so a principal with a mount under it keeps its `grants`, `fuel` and `acl`
lines even when the fragment is empty. Liveness is not exempted: a ceiling
`principal` with no mount and no stamp under it delegates nothing and is
refused as dead config. So a ceiling and the `mount … under` line that claims
it arrive in one reload and leave in one, and a document read without its
mounts refuses every ceiling the root declares — correctly, for what was read.

**Across authority roots, the address is the contract.** An **authority root**
is one text tree under one authority: the deployment tree, or one mount's
`config/` tree. Handles never cross one. A fragment cannot see the deployment's
names and the deployment cannot see a fragment's, so the only spelling either
side has for the other's channel is its address — which is what the operator's
`acl` lines already write. A literal address naming a channel another authority
root declares therefore resolves to that declaration instead of being refused,
for a binding, for an agent's subscription and for an `exact` ACL matcher; every
later pass sees one channel with the two spellings collapsed to one identity.
Within a single authority root the one-spelling rule stands: where a channel
exists, it is named. Two consequences to hold onto — a fragment naming a root
channel still has to fit the ceiling's reach on the plane it binds, and an
operator who binds a root port to a fragment's address owns the refusal when
that fragment goes away.

A `uuid_pins` section may pin only an address a channel in its own authority
root declares. Re-identifying a channel one did not declare is the migration
hazard pins exist to guard, done from the wrong side.

**A fragment never needs a restart.** Everything the discipline admits lowers
into the blocks a reload converges — channels, links, consumers and surfaces —
so a fragment edit is by construction a converging change, whatever else is in
the same reload. A contribution added, removed or moved converges its surface,
which closes that page's sessions and installs the successor; nothing else in
the process is touched.

**Diagnostics name the host's path.** A refusal in a fragment renders with the
filename the host read, `<mount path>/config/main.brenn`, with line and column.
An author working inside a container sees a path that is not the one their
tools use; mapping it is theirs to do from their own mount list.

**A fragment's files never leave its own tree.** The grammar bounds a tree
*key* — no `..`, no absolute head — which is a statement about names and none
about what inode a name resolves to, and every byte under `config/` is the
author's, symbolic links included. So the loader bounds the inodes as well: a
mount's `config/` must be a directory of its own rather than a link to one, and
every file read under it must resolve back inside it. A link out of the tree is
not a module, and the refusal names the path as written rather than what it
pointed at. Without the rule, an author could aim the compiler at the
operator's own document or at a secret file and read the answer off the reload
status.

## Ownership

**The component specification is owned by the component's author, in full.** The
abi, the ports, their doctypes, which ports are optional, and the capabilities
the component needs are statements about the artifact, and only the person who
builds the artifact is in a position to make them. A deployment does four things
and no more: it **instantiates**, **wires**, **grants**, and **consents**. The
first of those carries the other three whenever it stamps a packaged assembly:
the wiring and the grants may be written in the author's file, and the
deployment's `new` — with the ceiling on it — is the consent to all of it
(*Packaged-module imports*, *Principals*).

That division is why a deployment does not hold the specification at all. It
**imports the author's module** — `use @<kind>::*;` — from the module root its
invocation names, which on a deployment host is the tree the release installed
beside the components themselves. There is nothing to restate and nothing to
keep in step: the file the configuration compiles against is the file the author
wrote.

What binds that file to the artifact is content hash. A shipped component
travels with the author's specification and a record binding the two
(`component-packages.md`). At boot the host compares the hash of the
specification the running configuration compiled against with the hash that
record carries, and refuses to start on any difference. So a module root holding
another release's modules is caught at boot, including the case no earlier check
can see, where the module is a faithful copy of *some* release and the installed
artifact is from another one.

This holds at **both placements**. A backend component's carrier is the package
beside its `.wasm`; a surface-placed component's is the record its build emits
into the surface asset tree, per kind. One practical consequence,
also at both placements: a class declared inline in a deployment's own
configuration cannot drive a component instance, because its file is not the
author's file byte for byte.

The same division draws the line for how this language itself may change.
**Root-document vocabulary is hard-cut**: settings sections, their keys, and the
statements a deployment writes for itself change with the release, and updating
the configuration is part of deploying — this is the standing rule for internal
contracts, and `server.surface_dist_dir` becoming a boot flag is an instance of
it. **Packaged-module vocabulary is not** — the `component` class, `assembly`,
`const` and `use @` subset, because its author is not the deployer and its file
is installed by a different release than the binary that reads it. A host
compiles a bundle's `modules/<name>.brenn` at boot against whatever compiler it
happens to be running, so that subset only gains: a new class attribute arrives
with a default, and no existing vocabulary in it changes meaning
(`component-packages.md`, *Contract evolution*).

One piece of that vocabulary has changed meaning, deliberately, and only
narrower: `acl publish [client "mqtt:<c>"]` in packaged text used to reach every
topic on `<c>` and now reaches the topics the stamp's ceiling states for `<c>`
(*Stamps*, above). It still compiles and no bundle must be re-released for a
host to boot; the one new refusal — a ceiling with no topics for that client —
is answered in the deployer's own file. The ceiling line `client "mqtt:<c>"`
is root-document vocabulary and is hard-cut: a stamp ceiling writes its publish
reach as `topic_filter "mqtt:<c>:<filter>"`.

## Authoring conventions

These rules apply to every `.brenn` tree, in this repo and in a deployment's
own config directory. They are canonical here: a deployment document keeps at
most a pointer to this page plus whatever delta is local to it.

- A root document is the deployment manifest: settings sections, `uuid_pins`,
  deployment-specific channels, and the `new` statements that say what runs.
  Definitions live in modules beside it.
- One module per subsystem, not per syntax kind. Component specifications are
  the exception and get one class per file — a spec is owned by the component's
  author and travels as a unit, imported with `@` rather than kept in the tree
  (see below).
- An assembly earns its place at the second stamping within one document; a
  single stamping stays longhand.
- A shape lives in a shared module only if it is identical for every root that
  imports it. Depths and grants that differ between documents stay in the
  documents.
- The rationale for a shape is written once, on the declaration that defines
  it, and never repeated at a stamping.
- A class name folds to its wire kind: `EchoStub` is `echo-stub`, `ModeClock`
  is `mode-clock`.

### Component specifications

What a specification *says* is *Component classes* and *Doctypes* above; who
owns it is *Ownership*. What is left is where the file goes:

- One class per file, `<kind>.brenn` under the authoring repo's `config/specs/`,
  named for the wire kind the class folds to — a spec travels as a unit, so it
  is never grouped with others, and the filename is the name importers spell
  after the `@`.
- A deployment imports exactly the modules whose components it instantiates. An
  installed module nobody imports is never loaded; it is inert declaration text,
  not an orphan to prune.
- The rationale for a port, an `optional` mark, or a required capability is a
  `///` comment on the class, written by its author and read by everyone who
  imports it.

## Superseded conventions

Reading a document from before these changed, or a commit message that
describes the old shape, the three rules below were true and are not any more.

- **"A component class unifies as the superset: an unbound port is legal."** It
  was, and instances were free to bind whichever ports they used. Ports are now
  required unless the class marks them `optional`, so the class states which
  ports an instance may skip rather than leaving it to each instance.
- **`component_path`, on the class and then on the instance.** The artifact path
  used to be a class attr, which made a specification deployment-specific — the
  one fact in it that cannot be an author's statement. It moved to the consumer
  instance, and then off the vocabulary entirely: the package name is the whole
  reference and the host resolves it against the `components/` tree of every
  declared mount. A document that still states it is refused as an unknown key.
- **Component grants were a backend-only notion.** A surface-placed component
  held no capability list of its own; its page's transport grants were the whole
  authority statement, and the grant vocabulary differed between the two ABIs.
  Every component instance now carries a required `grants` list in one
  vocabulary at both placements, which is what makes a class-level `requires`
  checkable everywhere a class can be placed.

## Checking a document

```
brenn config-check <root.brenn>     # compile the tree; refusals are positioned
brennfmt --check <file>             # canonical formatting
```

Two flag families name what a check compiles against, and exactly one applies to
an invocation. `--mounts <FILE>` is the host's own declaration: the module roots
and the config-carrying mounts both come off it, and nothing else is admitted
beside it. `--modules <DIR>` is the workstation form, and its companion
`--mounted NAME=PRINCIPAL=DIR` names one config-carrying mount the deployment's
mounts document declares, repeatable, in declaration order. `DIR` is the config
root itself — the directory holding `main.brenn` — as `--modules DIR` names a
module root directly.

`--mounted` is not optional bookkeeping: a ceiling `principal` is live only
while a mount is under it, so a `--modules` check of a root that declares one is
refused for the dead principal until the flag says which mount claims it. Point
it at a scratch directory holding an empty `main.brenn` to certify the root
against its ceilings and nothing about any fragment's contents — which is what
an off-host gate can honestly say — or at the real tree, which is what a check
running on the host does. A refusal drawn by the flag is positioned on the
flag's own text, which stands in for the mounts-document line it has none of.

`make check` in this repo runs both over every shipped document. The formatting
gate globs every `.brenn` file in the tree and the compile gate globs the roots,
so a new root joins both by existing; a module joins the compile gate by being
imported, and a module no root imports is formatted and never compiled. A deployment runs the same two commands over its
own tree, in its own CI, against the `brenn` binary it intends to run.

Compilation is fail-closed and reports the whole document: a refusal is a
positioned diagnostic, often with related sites in other files, and a document
that does not compile is a boot panic rather than a degraded start.

For provided tools, `config-check` sees every rule of the `provide` statement
and the request inbox port, including the schema's shape, the summed
concurrency ceiling, and a provided `mcp_name` equal to a core or repo virtual
tool's name. It cannot see a collision with a native registry tool's name or
with an integration's virtual tool name, an agent's `tool` statement naming a
tool no class provides, nor a provided tool granted to a `multiuser` or
container-less agent: those are registry and agent-list facts, refused when the
server boots.

A document that passes comes back with its identity:
`<root>: ok document_sha256=<hash>`. The hash is over every file the compile
read — the root, its tree modules, and the packaged modules it imported — each
named by its place inside the document, so it moves with the text and not with
where the module roots happened to be or the order they were named in. A server
logs the same hash for the document it booted (`config loaded`), which is how
what an operator certified is held against what a process is running.

## What reload converges

A running server can be told to re-read the document it booted from and converge
to it without restarting. Two doors, both off unless the document declares the
reload pair (`docs/message-bus.md` §2.8): `systemctl --user reload brenn`, which
is `SIGUSR1`, and a message published to `brenn:config.reload`. `SIGHUP` is not
one of them — it reopens log files and nothing else — so nothing applies a
document between the moment it lands on disk and the moment someone asks.

The rule the facility is built to: **after a successful reload the process is in
the state a fresh boot of the new document would have produced.** A change that
cannot be brought to that state without restarting is refused, and refusing
leaves the running system untouched.

What converges is components, surfaces and their wiring:

- `channel` declarations — added, removed, retuned, redescribed.
- `link` statements and the auto channels of `io` ports, which are ordinary
  channels by the time reload sees them.
- `wasm_consumer` instances — added, removed, and changed, where changed
  includes a package whose artifact moved under an unmoved document, since the
  process must not keep executing bytes the module roots no longer hold.
- `webhook` endpoints — added, removed, and changed, where changed includes a
  rotated signing secret or bearer token under an unmoved document and a replay
  component whose package now holds different bytes. The whole prefix is one
  route, so a mount arrives and leaves without touching the HTTP router: from
  the instant a reload retires an endpoint, its mount is an unrecognized URL.
  Which agent or consumer *owns* an endpoint — the `subscribe "webhook:…"` line
  or the `in` port bound to it — converges with it. The status body's
  `webhook_endpoints_added`, `webhook_endpoints_removed` and
  `webhook_endpoints_changed` say what moved.
- `mqtt_client` declarations — added, removed, and changed, where changed
  includes a rotated broker password or CA bundle under an unmoved document. An
  added client's supervisor is registered and dialing before any authority that
  names it goes live; a changed one's successor is swapped into the registry
  before its predecessor is stopped, carries the predecessor's filters, and
  resumes the same persistent session at the broker; a removed one is stopped,
  with an orderly DISCONNECT, only after the last authority that could name it
  is gone. The status body's `mqtt_clients_added`, `mqtt_clients_removed` and
  `mqtt_clients_changed` say what moved. A reload waits for brokers in two
  steps, one after the other: the removed clients' readers are retired
  together, up to the largest `stop_wait_secs` among them, and later the
  changed clients' sessions are stopped together, up to the largest among
  those. A reload that only removes or only changes clients waits at most one
  bound; one that does both, against brokers that are not answering on both
  sides, waits up to two — 120 s at the default. On brokers that answer each
  wait is milliseconds. Anything that waits for a reload's outcome, such as a
  deploy script polling its status, must allow for that, or it gives up
  before the reload has applied. An agent's `mqtt_publish` or
  `mqtt_subscribe` call that was already in flight when the reload removed the
  client it names is answered as a tool error naming that client — the agent
  asked for something the document said was there when it asked — and, for a
  subscribe, the durable row it had already written is left dormant.
- `api_key_provider` declarations — added, removed, and changed, where changed
  includes an `account` added, removed, rebound or re-pathed, a `header`,
  `api_hosts` or `max_response_bytes` edit, a switch between `key_file` and
  `account` blocks, and a key file replaced in place under an unmoved
  document. The table `api-request` reads is swapped whole before the agents'
  new authority goes live; a call already in flight finishes with the key it
  started with. A call keeps the grant it was issued under while it waits for
  admission, so one issued before the reload and still waiting on its rate
  limit or a concurrency slot runs under its old clause against the new table:
  it is sent only with a key of the user it acts as, but it can reach an
  account the same reload adds. To add an account that a clause must not
  reach, narrow the clause in one reload and add the account in a later one.
  An `account` naming a user who is not registered, and a clause no account
  matches, refuse the reload in boot's words. The status body's
  `api_key_providers_added`, `api_key_providers_removed` and
  `api_key_providers_changed` say what moved.
- `surface` instances — added, removed, and changed. A surface is *changed* when
  its own block moved, when a channel it binds moved, or when the installed
  bytes of a kind it instantiates or of the skin it wears moved, which is what
  a bundle upgrade under a declared mount looks like. Its live pages are closed with a reason they
  understand: a replaced surface's pages reload themselves once onto the new
  runtime, a retired surface's pages say so and stop, and the slug `404`s
  afterwards. A page that arrives during the swap is answered `503` with a
  `Retry-After`, not `404`, so a legitimate reload is never a security event; a
  browser following the URL gets that `503` as a document that comes back on its
  own, since `Retry-After` is advisory and a reloading page would otherwise sit
  on an error page for the width of the swap.
  The rebuilt self-description and bindings documents are republished as part of
  the same walk, and the status body's `surfaces_added`, `surfaces_removed`,
  `surfaces_changed`, `kinds_changed` and `skins_changed` say what moved. A
  bundle whose upgrade moved only kinds no surface mounts yet, or skins no
  surface wears, is `unchanged` — the projection really did not move — and the
  body still carries `kinds_changed` and `skins_changed`, so the install that
  swapped the tree in has the retained evidence that the new bytes are the ones
  being served.
  An instance's `out` port bound to MQTT changes its surface when the binding
  is added, removed or moved to another client, or when its `outcomes` or
  `non_text` changes; a retune of its QoS, retain flag, lifetime, topic or
  `reply_topic` alone leaves the surface unchanged and reloads no page, and
  the next message goes out under the new options.
- `agent` blocks — compared **field by field**, not whole. An agent's grants,
  ACLs, tool grants, `subscribe` lines (`mqtt:` and `webhook:` among them),
  `send_budget`, and
  its display and door settings (`name`, `icon`, `models`, `multiuser`,
  `allowed_users`, the `prefix_*` flags, `attachment_targets`,
  `history_replay_limit`, `start_hooks`, `post_pull_hooks`, …) converge at once:
  every gate and every route reads them off the agent map per call, and the
  reload swaps that map whole. A user dropped from `allowed_users` has their
  open connections closed and their sessions retired, because a connection is
  authorized once, at connect. The same happens to every user an agent that was
  open to all — an empty `allowed_users` — no longer names once the list is
  written; going the other way, a list that becomes empty opens the agent and
  severs nobody. Changing the *first* entry moves the agent's owner, and with it
  the conversation the bus delivers to: the new owner gets a conversation and a
  position on every channel the agent reads, and the old owner keeps its
  conversation and its chat history but loses its delivery positions and is no
  longer woken — the same as after a restart.
  What a Claude Code process was *spawned* with — `model`, `mcp_servers`,
  `disabled_tools`, `cc_extra_args`, `env`, `working_dir`, `approval_rules`, the
  compaction thresholds, `context_handoff`,
  the idle timeouts, `singleton`, and the virtual tools list its MCP shim read
  at its start — cannot be changed under a running process. Those converge at
  each live session's next idle moment: the reload retires the session and the
  wake path resumes the conversation from the new document, which the browser
  sees as `Connecting → Idle`, as on a Claude profile switch. **A reload can
  therefore bounce Claude Code sessions**, one turn boundary at a time, where it
  used to leave every session alone. The status body's `agents_changed`,
  `subscriptions_added`, `subscriptions_removed`, `sessions_retired` and
  `sessions_retire_pending` say what moved and which conversations were
  affected.
  Refused, each naming the field (`apps[assistant].mounts`): `mounts`,
  `container`, `integrations`, `integration_config`, `startup_hooks`,
  `claude_profiles`, `conversation_epoch` — boot folds each of those into
  another subsystem's tables or runs an operator script for it — and adding,
  removing, renaming or reordering an agent, which is its existence rather than
  its configuration ([Removing an agent](#removing-an-agent) says what a restart
  does with a removed agent's rows).
  A *dynamic* subscription — one a running session created with
  `MessageSubscribe`, which no document declares — is re-authorized against the
  new document exactly as a restart would re-authorize it: one the new ACLs no
  longer cover is folded out and left dormant, with its durable row and its
  cursor intact, so it resumes if the ACL comes back; a dormant one the new
  document authorizes again is folded back in at the depths it was granted; and
  one the document now declares as a `subscribe` line is replaced by the static
  entry and its row deleted. The status body reports the three as
  `dynamic_revoked`, `dynamic_revived` and `dynamic_pruned`. A reload is refused
  when the agent subscribes or unsubscribes dynamically while it is being
  prepared — reload again. It is also refused, naming the channel, when it would
  **retune** a channel a dynamic subscription sits on, folded or dormant, and
  when it would **remove** one the subscription is still folded into, or one
  carrying a *dormant* subscription on a **system-minted** address — `mqtt:`,
  `webhook:`, `brenn:tools/…`, `brenn:tool-results/…`,
  `brenn:device-location.…` or `brenn:mqtt-connection.…`, the addresses a fresh
  boot rebuilds from their stored rows without any `[[channel]]` block: the
  subscription is in no document, so nothing can re-derive it against the entry
  the reload would put there instead. Those pairings need a restart. Removing an
  **operator-declared** channel — one a fresh boot cannot rebuild from its
  stored row alone — that carries only a *dormant* subscription is applied, and
  leaves the subscription exactly as a restart would — dormant, with its durable
  row and its cursor kept — which is what makes the two-step retirement of such
  a channel restart-free: narrow the ACL and reload, then remove the block and
  reload. Re-declaring the block later does **not** revive the subscription at
  that reload; it revives at the next restart — unless the same document also
  declares a `subscribe` line for the pair, which deletes the row and folds the
  static entry in, as a restart would. Re-declare with the channel's original
  identity: a declaration derives its uuid from its address, so simply writing
  the block back is enough, and a `uuid_pins` entry that moves it is refused —
  the address still belongs to the stored row the dormant subscription names.
  A subscription on an
  `ephemeral:` or `local:` channel is never dormant — a non-durable channel
  keeps its dynamic subscription in memory, so it is always folded, and removing
  such a channel under one is the folded refusal above.

**What a fresh boot reads off the host, a reload reads off the host.** Every
declared endpoint's `secret_file`s, every declared `mqtt_client`'s
`password_file` and `ca_file`, and every declared `api_key_provider`'s
`key_file`s are read at every reload, whether or not the block that names them
moved, and the *bytes* are what the comparison is over — so rotating a signing
secret, a broker password or an API key in place and reloading is enough to
serve the new one, with the entity named in `webhook_endpoints_changed`,
`mqtt_clients_changed` or `api_key_providers_changed`. The other side of that: a secret file that is missing,
unreadable or readable by another local account refuses the whole reload, even
when the edit that triggered it was somewhere else, because a fresh boot could
not have produced that state either. The same holds for a replay component's
package and for the directory its `store_path` lives in.

A credential the *broker* rejects is not a refusal: prepare never dials, because
that would make every reload wait on a network round trip and turn a slow broker
into a refused deploy. The reload applies, the restarted supervisor is told
`NotAuthorized` on its first connect, and the session's health is `Failed` —
which a fresh boot of the same document reaches the same way.

The **mounts document is re-read first**, before the deployment document is
compiled, so the roots every step below reads are the ones declared right now: a
bundle installed and declared since boot is in reach without a restart, and a
mount whose line went away takes its trees with it. A mounts document that does
not compile, or that declares a path which is not an installed mount, is a
refusal on its own — nothing about the deployment document is read. The outcome
body's `mounts` array names what the process is reading: the candidate's on
`applied` and `unchanged`, the running one's on `refused`.

**Provided tools can be added, not changed or removed.** A reload that adds an
instance whose class provides tools, or that gives an instance providing
nothing a class that provides, registers its tools: they are callable by
agents granted them in the same document and by components, and each added
tool's request channel, `brenn:tools/<name>`, is listed in the outcome body's
`channels_added`. The deployment's first `api_key_provider` registers
`api-request` the same way. Tools already registered are carried across
unchanged — a call in flight finishes, and every tool keeps its concurrency
bound and its callers' rate buckets. What still needs a restart: a providing
instance's `provide` set changing (a tool added, dropped or re-declared, as a
component upgrade with a different tool set does), refused as
`wasm_consumers[search].provides differs`; a providing instance removed
(`wasm_consumers[search].provides removed`); the last `api_key_provider` or
`oauth_provider` removed; and the first asynchronous tool of a process that
started with none, which runs no tool executor. Any other change to a
providing instance — its bindings, its own `tool` statements — converges as
for any instance.

Everything else needs a restart, and says so. Remotes,
PWA push, Claude profiles, and the
`server` / `database` / `context_facts` / `logging` / `messaging` / `observability` /
`surface_description` sections are all compared whole: any difference is a
refusal naming the section, and for a block array the key that differs
(`remotes[laptop]`). So is any `oauth_provider` added, removed or changed.
The surface *kernel* is in that group
too: every page loads it, and a reload reloads only the pages of surfaces that
moved, so a mount offering a different kernel than the one being served is a
refusal.

Three further refusals come from the wiring rather than from a section:

- A channel that is added, removed or retuned may carry no subscriber other than
  the consumers and surfaces the same reload is moving, and the tool executor on
  the request channel of a tool the same reload adds. An agent, a remote or a
  live attached session on such a channel is a refusal naming it — those belong
  to entities that do not converge, and re-wiring them to a re-created channel
  would need their own convergence. An agent on a channel
  that is *not* moving is untouched and unconstrained, which is the common case:
  a new consumer joins a channel an agent already reads and neither the channel
  nor the agent's subscription is disturbed.
- A channel the *live* directory holds a subscriber on that the document cannot
  see — a dynamic subscription, an attach-minted surface or remote — refuses the
  same way. That one is asked again at the last moment before anything is
  touched, because such a subscriber can arrive while the reload is still
  deciding, so it is the one refusal that may appear seconds after the request.
  The mirror of it refuses too: a channel the document *starts* declaring at an
  address a dynamic subscription already minted.
- `brenn:`, `ephemeral:`, `local:`, `mqtt:` and `webhook:` channels all
  converge. A `webhook:` channel is minted from its endpoint rather than
  declared, so it moves when the endpoint does — including a retune, which used
  to be a refusal naming the address.
- An `mqtt:` channel converges its broker subscription and its ingress route
  with it: the filter is subscribed or unsubscribed on the live session and the
  route is added or removed, and the status body's `mqtt_subscribed`,
  `mqtt_unsubscribed`, `mqtt_deferred`, `mqtt_unsubscribe_deferred` and
  `mqtt_failed` say which. A subscribed filter the broker could not be told
  about now — the client is disconnected, or its event loop is dying — is in
  `mqtt_deferred`: it is held and the supervisor subscribes it on the next
  connect, so the reload still applied. An unsubscribed filter whose
  UNSUBSCRIBE could not go out because the client is disconnected is in
  `mqtt_unsubscribe_deferred`: the filter stays asserted, and the next
  connection this process makes for the client withdraws it if the broker kept
  the session; a restart before then leaves it in that session.
  Editing a client's `qos` restarts the client, whose first connect subscribes
  every filter it holds again at the new QoS, with no UNSUBSCRIBE: each of
  those filters is in `mqtt_subscribed` and not in `mqtt_unsubscribed`,
  whether a `subscribe` line, a component binding or only dynamic
  subscriptions hold it.
  One whose client's supervisor has *stopped* retrying — an authoritative
  failure such as bad credentials or a rejected TLS chain — is in `mqtt_failed`
  instead: the reload applied and the filter is registered, but no reconnect is
  coming, so nothing arrives on that channel until the `mqtt_client`
  declaration is fixed and reloaded — editing the block restarts the supervisor,
  so no restart of the process is needed. Waiting is the right response to
  `mqtt_deferred` and the wrong response to `mqtt_failed`.
  A filter bound through a client this reload *added or restarted* is normally
  in `mqtt_deferred`: its supervisor was spawned a few commit steps earlier and
  is usually still connecting, so the filter is registered on the handle and
  asserted on the first connect rather than sent live. A fast broker can beat
  those steps, in which case the same filter is in `mqtt_subscribed` alone —
  both reports are true, and neither is an anomaly. Filters a
  restarted client *carried* — everything bound through it that the document did
  not move — are in neither list unless the client's `qos` moved; the client
  itself is named in `mqtt_clients_changed`. A removed client's filters are in neither list either:
  they left with the session, and a session about to be stopped can make no
  UNSUBSCRIBE good.
  Every declared `mqtt_client` has a broker session from boot, and one a reload
  declares has one from the instant it applied, so a `wasm_consumer`'s `mqtt:`
  binding on any declared client converges — including the first binding a
  document ever puts on a broker, on a broker the same reload declared, and the
  removal of the last. An agent's `subscribe` to an `mqtt:` address converges
  too, with the rest of the agent's fields.

The outcome vocabulary, on `brenn:config.status` and in the journal:

- `applied` — the delta went in; `generation` incremented.
- `unchanged` — the file bytes differ but the projection does not (a comment, a
  reordered ACL list, a convergible block edited back to the same value). The
  process now reports the new document's hash as the one it projects.
- `refused` — nothing changed. The body's `refusals` say why; a refusal ending
  in "this change needs a restart" is the signal to restart instead of reload. A
  refusal also fires a `Warning` alert, so an automation that failed to install
  is not something an operator has to go looking for.
- `booted` — published once at startup, `generation: 0`.

The operator's sequence is unchanged from what it was before there was a reload,
with one step added: sync the config tree, run `brenn config-check` on it, then
reload, then read the outcome.

## Removing an agent

Removing an agent is a document edit applied by a restart. A reload refuses it
(`apps[<slug>] removed: this change needs a restart`), as it refuses adding,
renaming or reordering one.

Deleting the agent's instantiation (`new <slug>: <Class>;`) is the whole
required edit when nothing else in the document names the instance. The
declarations only that agent used — its class, a `container`, the `repo`s it
mounts, top-level channels — may stay or go. When one goes, everything that
names it goes with it: a `uuid_pins` entry for a removed disk-backed channel (an
unused pin is a compile error), another block's reference, a grant or ACL clause
naming it. `brenn config-check` is the arbiter of whether the edit compiles.

The database is not touched by the edit. What a boot without the agent does
with the rows it left:

- **Conversations** — kept. Their chat channels are not provisioned, so they are
  not in the directory and nothing can publish to or read them; their
  `messaging_channels` rows and history are kept. A request to wake one of the
  agent's conversations is answered `unknown app`.
- **Channels the agent's declarations brought** — rows kept, not in the
  directory while no document declares them.
- **Dynamic subscriptions** — kept and dormant, with a warning at boot; they are
  folded back in if a later document authorizes them again.
- **Cursors** on its channels — deleted at the first boot without it, with a
  warning. A restored agent re-primes at each channel's retained tail rather
  than resuming where it left off.
- **Automation jobs** — the enabled ones are disabled at boot, with a warning,
  and a restore does not enable them again.
- **Model choices, approval rules and usage records** — kept; boot does not read
  them against the document.
- **Pending ingress deliveries** to its conversations — kept and undelivered.
  The dispatcher holds them back with one warning per conversation per process
  and offers them to nothing. Repo-sync deliveries are retired by the hourly
  janitor once the conversation has been idle past the repo-sync staleness
  window; any other kind (an automation error report, say) stays until the
  agent is restored or an operator deletes the row.

Restoring the agent is the inverse edit plus a restart. Its conversations and
their history are intact because nothing deleted them; their chat channels are
provisioned again at boot, and the held ingress deliveries are delivered when
the conversation next has a live session, as any ingress delivery to a
sleeping conversation is.
