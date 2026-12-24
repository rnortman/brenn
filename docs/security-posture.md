# Brenn Security Posture & Threat Model

**Status:** Standing policy. Stable unless the nature, users, or use cases of the
application change, or a major new surface is added.
**Primary audience:** the security-focused code reviewer.
**Scope:** Application-level security — the assets worth protecting, who is and is
not trusted and why, the trust boundaries that follow from the architecture, the
threats faced at each boundary, and the invariants the system must uphold there.
**Out of scope:** Deployment, infrastructure, and operations (CI/CD, secret
management, fail2ban infrastructure, hosting). Where an operational concern
manifests as a security policy the code must enforce (e.g. cookies must be
`Secure` when served over a public bind), the *policy* belongs here; the
operational mechanism does not.

> This document is a policy and a review bar. It states what *must* be true, not
> what the code *currently* does. It deliberately contains no file/line citations,
> no accounting of present implementation, and no per-finding audit results — all
> of those drift with every refactor and belong in exploration or review
> artifacts, not here. The reviewer's job is to hold the code against the policy
> below, not to confirm a line number.

---

## 1. Security Philosophy (the bar)

Two project principles override everything else in this document and set the
overall review bar.

**Backend robustness.** The backend must *never do the wrong thing*. It fails
fast: it shuts itself down rather than tolerate a bug or proceed past an
unexpected condition. No fallbacks, no swallowed errors, no "keep calm and carry
on" on a security-relevant path. (Transient external failures — an API briefly
unavailable — are normal and are handled normally; they are not "unexpected.")

**Backend is the brain; the browser is a rendering layer.** All application and
security logic lives in the backend. The browser receives rendered output and
displays it; it holds no authority.

These yield three standing rules a reviewer applies everywhere:

1. **The backend is the only security authority.** Any security decision that can
   be observed or influenced by the browser, by the Claude Code subprocess, or by
   a WASM guest, but is *enforced* by that party rather than by the backend, is a
   finding.
2. **Unexpected input from a trust boundary fails loud, not quiet.** A silent
   fallback on a security-relevant path — defaulting to "allow", swallowing a
   parse error on a control message, accepting an unrecognized decision — is a
   finding. Unexpected or malformed input from an untrusted boundary must also be
   *surfaced* as a security/observability signal, not merely dropped.
3. **Rendered output is a sink.** Any externally-influenced value that becomes
   markup the browser renders must be escaped or passed through the sanctioned
   rendering boundary. A raw, unescaped, externally-influenced value reaching the
   browser as markup is a finding.

---

## 2. Actors and Trust Model

Trust here is a deliberate decision, not an observation about who happens to be
well-behaved. Each actor's trust level states *what we rely on them not to do*,
and the reason.

| Actor | Trust decision | Why |
|---|---|---|
| **Operator** | Fully trusted. The trust anchor. | The operator configures the system (apps, mounts, MCP servers, extra subprocess args, WASM grants, auto-approve rules). Operator config defines the security policy; it is *not* an attack surface in this model. Anyone who can write operator config already owns the host. |
| **Backend** | The trusted computing base (TCB). | It is the only component that makes security decisions. Everything else is downstream of it and is constrained by it. |
| **Human user (authenticated)** | Authenticated, bounded. | A user who holds a valid session is trusted to act *within their own authority*. They are **not** trusted to stay within it voluntarily: they may act maliciously, and must be structurally prevented from exceeding their authority (reading another user's data, reaching another app, escaping their sanctioned filesystem scope). |
| **Claude Code subprocess** | **Semi-trusted.** Launched by us, but its output is attacker-influenceable. | We spawn and parameterize CC, so we trust *how it is configured*. We do **not** trust *what it emits*: its output is shaped by the conversation, by any tool/MCP servers it talks to, and by any file or web content it ingests, all of which can carry adversarial content. CC output must therefore be treated as attacker-influenceable even though the process is "ours." |
| **WASM guest — in-tree** | Sandboxed-trusted. | First-party code, but deliberately sandboxed to contain its *own* bugs. The sandbox is a blast-radius limiter, not a statement that the code is hostile. |
| **WASM guest — out-of-tree** | **Untrusted. Adversarial.** | Third-party extension code is a first-class extension surface and must be assumed hostile. The sandbox is the security boundary. A guarantee that holds only for a well-behaved guest is **not** a security guarantee. |
| **Component author (packaged module text)** | In-tree: sandboxed-trusted, as the in-tree guest. Out-of-tree: **untrusted, adversarial**, as the out-of-tree guest. | A component package ships `.brenn` text — a specification, and possibly assemblies the deployment stamps. That text is configuration the compiler reads at boot, and it is **not operator config** even though the operator imports it: the operator writes the `use @<name>::*;` and the stamp, not the arrangement behind them. What we rely on the author not to do: nothing. The stamp ceiling bounds the authority their text can confer, the sandbox bounds what their code can do with it, and the bundle pin bounds who gets to be an author at all. |
| **Unauthenticated network client** | Untrusted. | Anyone who can reach the listener before authenticating: login/registration traffic, URL probing, inbound webhooks. Adversarial by default. |
| **Authenticated remote attacher (native daemon)** | Authenticated, bounded — mechanically the browser's posture. | A daemon holding a `[[remote]]` bearer token, acting as the single principal `remote:<slug>`. Operator-owned hardware makes it in practice *more* trustworthy than a browser, which is a reason to expect fewer violations, not to skip the checks: it is held to deny-by-default grants, per-scheme ACLs, budgets, and violation-as-signal exactly as a browser is. An eventual peer server will be too. |

**The key trust asymmetry to internalize:** "we launched it" (CC) and "it's our
code" (in-tree WASM) do **not** confer trust in the *content* that crosses the
boundary. The reviewer must apply the untrusted bar to CC *output* and to
*any* WASM guest's host-facing behavior regardless of provenance.

---

## 3. Assets to Protect

In rough order of severity if compromised:

- **The host machine.** Filesystem, subprocess execution, and network egress.
  No actor below the backend — not CC, not any WASM guest, not any browser user —
  may read, write, or execute outside the scope the operator sanctioned for it.
- **User credentials and sessions.** Password material, session and CSRF tokens,
  device identifiers. Compromise means account takeover.
- **Users' third-party credentials (the vault).** The OAuth refresh and access
  tokens a user granted Brenn at a provider (their mailbox, their calendar).
  Compromise means acting as that user at the provider, outside Brenn, for as
  long as the token lives.
- **Users' device positions.** Every location fix a user's devices report,
  in one durable channel per user, `brenn:device-location.<username>`: device
  id and display name, latitude, longitude, accuracy, the browser's time zone,
  and the server's receipt time as the envelope's `publish_ts` (no client
  timestamp is taken). Brenn writes it as `system:device-location`, from the
  user's own authenticated connection only. The PWA reports a fix only after
  the user turns on sharing for that device from the user menu and the
  browser grants its own location permission. The retained window is the
  retention story: the operator sizes it (default 2000 messages, about a week
  of one device reporting around the clock), and older fixes roll out.
  Stopping sharing publishes a `stopped` fact for the device; nothing is
  deleted when the user stops sharing or when a device is unenrolled. The
  `device-location` tool reads only the acting user's channel, as host code
  without a subscription; it is refused at boot to `multiuser` apps, to apps
  with no `container`, and to WASM consumers, and it ignores messages from any
  sender but `system:device-location`. Any other publisher on the channel
  exists only through an operator's `acl publish` matcher. Beyond the tool,
  a principal reads positions only through an operator grant: an `exact
  "brenn:device-location.alice"` subscribe ACL, or an `in` port on that
  address on a top-level component, reaches one user; a `prefix
  "brenn:device-location."` grant reaches every user's positions and should
  not be written — a location automation is a component for one user, granted
  that user's channel exactly. Coordinates are never logged; log lines carry
  user and device ids and counts only. A position appears in a conversation's
  transcript only where the assistant called the tool, as any tool result
  does.
- **MQTT connection state.** One durable channel per declared MQTT client,
  `brenn:mqtt-connection.<client>`, written as `system:mqtt-connection`: whether
  the client is connected, retrying or failed, since when, and whether the
  previous process's session ended uncleanly. Its body carries the broker's or
  the transport's error text, sanitized and capped at 256 bytes. No
  configuration can grant a write: an `acl publish` matcher reaching into the
  family is refused at resolution and at DSL compile time, and so is an `out`
  or `io` port on it. That is stricter than device-location, and is so because
  the host acts on the channel's newest message at boot — a forged `stopped`
  would suppress the `restarted` marker senders are owed — and the boot read
  panics on a newest message from any other sender. A principal reads it only
  through an operator grant, an `exact "brenn:mqtt-connection.<client>"`
  subscribe ACL or an `in` port on that address; nothing is granted by default,
  and no read right follows from the right to publish to the client. A `prefix
  "brenn:mqtt-connection."` grant reaches every client's state, and a prefix
  ending in a client's slug and `.` reaches every client whose slug continues
  it, so the grant is written exact.
- **Delivery statuses.** An app that names a `status_to` on an MQTT publish
  has Brenn publish what became of the message to that `brenn:` channel as
  `system:delivery-status`. That sender is not a registered participant and
  holds no policy of its own: each status is published on the authority of
  the app that made the publish, as that app's policy stands when the status
  is published — the app must still hold `publish` and its `brenn_publish`
  ACL must still admit the channel — so a status lands only where the app
  could itself write, and its body can only be a status. A reader believes a
  status only from `system:delivery-status`; anything else on the channel may
  be the app's own traffic. That sender says the host wrote a status, not
  whose message it concerns: any app that may write the channel may name it,
  and conversations of one app publish as that app, so a reader matches a
  message status's `message_id` against the ids its own publishes returned.
  The `restarted` kind carries no `message_id` and concerns a client, not a
  message: after an unclean end it is published once per `status_to` named on
  a message behind the egress reader's position, on the authority of the first
  sender among those that named that channel whose policy admits it now —
  which need not be the reader's own app. It still lands only where some such
  sender could itself write, and its body can only be a status.
  `system:mqtt-outbound` still publishes nothing. A broker's rejection
  always alerts the operator, whether or not the message's `status_to` told
  its sender: it usually means Brenn's per-topic ACL admits a topic the
  broker's configuration forbids, which only the operator can fix, so naming
  a `status_to` cannot silence it. Every refusal by the broker is alerted
  this way, whatever its reason: also a quota refusal
  (`TODO(mqtt-quota-exceeded-told-rejected)`) and a refused QoS 2 completion
  (`TODO(mqtt-qos2-completion-refusal-told-rejected)`). Failures told on a
  `status_to` that are not a broker's refusal do not alert; each is still a
  `warn` line and a per-client count, as every egress failure is. A broker
  refusal can only concern a topic the app's own `acl publish` entries admit,
  and is not a security event, told or not. A component names a status port on
  `mqtt-publish-tracked`, never an address: the port is one it declares `out`
  or `io`, and the channel is the one the operator wired to it, so the
  component cannot probe the channel namespace. The channel is held to the
  same admission as an app's `status_to`; a wired channel it refuses is
  answered `status-port-unusable` and logged at `warn`, with no security
  signal, because the address is the operator's wiring and not something the
  component chose. Its statuses are published on the authority of the live
  consumer whose identity is the message's stored sender, as its registered
  policy stands then; a retired consumer's statuses are refused and the
  operator is told.
- **MQTT reply topics.** A `reply_to` on an MQTT publish is sent as the MQTT
  5 Response Topic, which asks whoever answers to publish there. It is
  admitted only as a concrete topic on the client the message goes through
  that the sender's own `acl publish` entries cover, so a sender cannot get
  a responder to publish where the sender itself may not; a sender therefore
  needs publish rights on its own reply topic. A reply topic the ACL does
  not cover is refused as an MQTT publish denial, the same security event as
  a denied target; an automation's stored reply topic is judged again at
  every fire. A component's reply topic on `mqtt-publish-tracked` is a bare
  topic on the publish's own client, held to the same rule and raising the
  same signal, attributed to the component.
- **Scheduled MQTT publishes.** An `MqttSend` with a future `deliver_after`
  is admitted once, at the call — target, ACL, reply topic, `status_to` —
  and parked on the client's egress channel until its release time. An app
  whose `acl publish` entries are narrowed, or that is removed from the
  configuration, after it parked a publish still has that publish released
  and sent: nothing re-admits it at release. The operator's recall is
  removing the client (which reports the parked messages `dropped`,
  `removed`) or deleting the message's row. Only the sender's own app can
  list, cancel, edit or see the parked message through the tools. An edit is
  admitted again, as a new publish of the edited message would be now: the
  `mqtt_publish` grant, the topic ACL, the client, a stated reply topic and
  the client's payload cap, so a narrowed app cannot put new content or a new
  release time under a right it has lost. A stored reply topic or
  `status_to` the edit does not restate is not judged again; it was admitted
  at the call and the message releases with it either way. The same rule
  holds for every parked message: an edit of a scheduled `brenn:` message
  re-asks the `messaging_publish` grant and the channel's publish ACL, so an
  app that kept only its subscribe grant, or whose ACL was narrowed, can
  cancel what it parked but not rewrite it. The client's
  deferred cap is shared by every sender to it, so one sender can fill it
  and refuse others' scheduled publishes until some release; immediate
  publishes are unaffected.
- **The egress namespace and a port bound to MQTT.** A channel under
  `brenn:egress/mqtt/` holds messages bound off the bus, and whoever writes it
  reaches a broker. A client channel, `brenn:egress/mqtt/<client>`, is written
  only by the host's admission, after the sender's `acl publish` entries
  admitted the topic. A port channel exists only as the product of an `out`
  binding to an MQTT topic, and has one owner:
  `brenn:egress/mqtt/<client>/port/<consumer>/<port>` is a top-level
  consumer's, written only by that consumer;
  `brenn:egress/mqtt/<client>/surface/<surface>/<instance>/<port>` is an
  instance's placed on a surface, written only by that surface's sessions
  under that instance's attribution. Boot writes the one `exact` entry for it
  into the owner's policy — the consumer's, or the surface's — and
  `AppPolicy::allows_brenn_publish` admits a name in the namespace only for a
  port channel and only by an `exact` entry equal to it, never by a `prefix`
  entry. No document can declare a channel there, bind to one or write a
  matcher reaching into it. The general publish entry refuses any name
  containing `/`, which is every path a conversation and a remote publishes
  by; the attach publish entries admit one exception, a port channel whose
  owner is an instance on the surface whose session is publishing, so no
  operator configuration attaches a channel a *remote* can write onto a
  broker, and a page writes a port channel only where the operator bound an
  `out` port of an instance placed on that page's surface to an MQTT topic.
  The binding is the
  operator's authorization of its client, topic template and `reply_topic`,
  as a link's is: it derives no `mqtt_publish` entry and needs no `mqtt`
  grant, the topics the consumer reaches are the ones its template renders,
  and the Response Topic its messages carry is the one its `reply_topic`
  renders, which the component cannot state or change. A parameter value
  fills one level and can never be empty, hold `/`, `+`, `#` or a control
  character, or begin with `$`, so a component cannot render a wildcard, a
  deeper topic or a `$` topic the template did not spell. Its output is
  bounded by its port's bucket and the per-activation ceilings, as any port's;
  a message one MQTT payload cannot carry is reported `rejected` and never
  sent in part. Its delivery statuses go to the binding's `outcomes`, on the
  consumer's authority (above); a reload that restarts the consumer refuses
  those reported until its successor starts, and the operator is told
  (`TODO(mqtt-outcome-lost-across-consumer-restart)`). On a port its class
  declares `on mqtt` the component also states QoS, retain and lifetime per
  message, through the `mqtt-port` grant, with no operator ceiling on what it
  states; the client, the topic template, the reply topic and the outcome
  destination remain the operator's, and the port's binding must be `mqtt:`,
  so a component cannot state options for a message bound anywhere else. The
  stated options ride the port channel's row, which only that consumer, or
  the sessions of that instance's surface under its attribution, write.
- **A page bound to MQTT.** An instance placed on a surface may bind an `in`
  port to an MQTT filter and an `out` port to an MQTT topic template. The page
  reaches no broker: it reaches the server, which holds the binding, the
  client and the broker session. The page supplies the payload, its content
  type, urgency and a release time; one value for each parameter the port
  declares, each filling one level of the operator's template and of its
  `reply_topic`; and, on a port its class declares `on mqtt` and an instance
  granted `mqtt-port`, QoS, the retain flag and the lifetime. It supplies no
  client, no template, no reply-topic template and no outcome destination.
  The topics a page can send to are every topic the template renders: with
  `home/{room}/{lamp}/set`, every room and every lamp, whichever the
  component was written to address. A value can never be empty, hold `/`,
  `+`, `#` or a control character, or begin with `$` (above), and the server
  enforces that on what a page sends, so a page cannot render a wildcard, a
  deeper topic or a `$` topic. On a typed port a page can set and clear
  retained messages on every topic of the template and choose how long an
  unsent message is kept. There is no operator ceiling on stated options, on
  a page as on the backend; an operator who does not accept that places no
  class with a typed port on a page, or does not grant the instance
  `mqtt-port`. The authority is the session, and a session may publish under
  any instance its surface declares, so what one page can send to a broker is
  the union of its surface's MQTT bindings, now including their parameters
  and, for typed ports, their options, whatever component is supposed to send
  it — the existing rule for every surface output, now reaching a broker. The
  server holds every entry a page sends to the declaration of a port of that
  instance bound to that channel, and each failure is a logged violation that
  closes the connection: parameter names other than the port's, a value
  outside the grammar, stated options on a port that is not typed or on an
  instance without `mqtt-port`, a QoS other than 0, 1 or 2, a lifetime of
  zero, and a seed reused. A page chooses a seed and never an id: the id a
  page's message is committed under is derived by the server from the
  identity it authenticated, the attribution it admitted and the seed, so it
  cannot equal another sender's. A page's publishes to a port
  channel are metered as its publishes to any durable channel are (the
  per-connection bucket, the instance's attach send budget, the body cap;
  §6.3); the port channel is a window, so a flood displaces the oldest unsent
  messages of that one binding and reaches no other binding's channel, while
  the client's in-flight limit is shared by its sources. A page bound to a
  filter receives every message the broker delivers on it, payload and
  properties, and may open an over-cap payload through its blob door (§6.6);
  the operator authorizes it by the binding and the `mqtt_subscribe` entry it
  derives on the surface, and delivery is gated on that entry at every send,
  as for any wire channel. A remote holds no MQTT right in either direction:
  `mqtt_subscribe` in a remote's grants is a boot panic, no egress name is
  publishable on a remote's session, and a remote may state no parameter, no
  option and no seed — each is a violation on its session, on every protocol
  version.
- **Cross-user and cross-app isolation.** Conversation history, per-app data,
  per-app filesystem scope, per-component WASM storage. One user or one app must
  not reach another's data.
- **Integrity of the security signal stream.** The system's defensive monitoring
  depends on trustworthy, structured security-event records. Forging, suppressing,
  or splitting those records (e.g. via injection into a log field) is an attack on
  the system's ability to defend itself.

---

## 4. Trust Boundaries

A trust boundary is where data or control crosses from a less-trusted party to a
more-trusted one (or vice versa). These follow from the architecture and are
stable as long as the architecture is.

```
                       [ Operator config ]  (trust anchor)
                                |
   Unauth network --(B0)--> [   Backend (TCB)   ] <--(B1)-- Authenticated browser
                                                   <--(B7)-- Remote attacher (daemon)
                            /   |     ^   \
                      (B2) /(B6)|     |(B3) \(B4)
                          v     v     |      v
        hosted-app <-- (spawned)  [ CC subprocess ]   [ WASM host / guests ] <--(B5)-- inbound
        subprocess                                                                     webhooks
                                                                                      (external)
```

(The backend spawns and drives every party below it: CC, the hosted-app
subprocesses, and the WASM guests. B6 is the backend → hosted-app subprocess
boundary; the inputs that flow across it may be CC- or browser-influenced, but the
backend is the invoker.)

(B8 is inside the box marked "operator config", which is why it needs naming
separately: a packaged component's `.brenn` text is compiled together with the
operator's document, so it enters the trust anchor as configuration. The
operator's stamp of it is a delegation, not an endorsement. B10 is inside that
box for the same reason and goes one step further: a config-carrying mount's
`config/` tree is deployment text somebody else wrote, and the operator's
`under` line is the delegation.)

(B11 runs alongside B3: the same CC-influenced actor, reaching the backend not
through CC's output stream but through a unix socket mounted into its own
container, from any process it starts there.)

(B12 points outward: the backend calling a third-party API with a user's
credential or the deployment's API key, on behalf of an agent or a component.
Its inbound half is the provider's redirect back to Brenn, which a B1 browser
carries.)

| ID | Boundary | Direction of distrust |
|----|----------|----------------------|
| **B0** | Unauthenticated network → backend | client untrusted |
| **B1** | Authenticated browser → backend | browser-supplied data untrusted; identity is bounded to the session |
| **B2** | Backend → CC (spawn parameters) | backend controls; risk is untrusted values leaking into spawn parameters |
| **B3** | CC → backend (its output stream) | CC output attacker-influenceable |
| **B4** | Backend ↔ WASM guest | guest untrusted (especially out-of-tree) |
| **B5** | Inbound webhook → backend → WASM | external party untrusted |
| **B6** | Backend → hosted-app subprocess | risk is injection through the argument/input vector |
| **B7** | Authenticated remote attacher (native daemon) → backend | daemon-supplied data untrusted; identity is bounded to the `[[remote]]` principal and its ACLs |
| **B8** | Packaged module text → compiler | author-supplied configuration text untrusted; what an arrangement may confer is bounded by the ceiling the deployer stamped it under |
| **B9** | Reload requester → running configuration | the requester chooses the *moment*, never the content; what a reload can do is bounded by what the document on disk says |
| **B10** | Mount author → running configuration | the author chooses a config-carrying mount's content; the ceiling chooses what that content may reach; the mounts document and the root document stay outside every mount |
| **B11** | Agent container → backend (tool socket) | process in the agent's container untrusted (CC-influenced content, the B3 actor); identity is the mount, never a credential |
| **B12** | Backend → third-party API as the user or the deployment | the request's content is caller-chosen (CC-influenced, or a guest's); the credential and its owner are the backend's alone; the provider's redirect back is provider-authored data a B1 browser carries |

---

## 5. Boundary B0 — Unauthenticated Network → Backend

**Who:** anyone who can reach the listener without a session.

**Threats:** credential guessing and brute force; user enumeration; account
creation abuse; resource exhaustion; reconnaissance via URL probing; forged or
unauthenticated requests to endpoints that must be reachable pre-auth.

**Policies the backend must uphold:**

- **Credentials are never stored reversibly.** Passwords are stored only as
  salted hashes using a memory-hard algorithm with current best-practice
  parameters. A regression to a weaker scheme, weaker parameters, or any
  reversible storage is a finding.
- **No authentication oracle.** Wrong-password and unknown-user must be
  indistinguishable to the client, in both response and timing. Any path that
  lets an attacker distinguish "user exists" from "user does not" is a finding.
- **Account creation is gated.** Self-service registration must require a
  credential the operator controls, and that credential must be single-use and
  unguessable. The gating check must be robust against races (re-validated around
  the commit).
- **All secrets and tokens are cryptographically random.** Session tokens, CSRF
  tokens, and any registration/invite credentials must come from a CSPRNG with
  enough entropy to make guessing infeasible. Predictable or low-entropy security
  tokens are a finding.
- **Everything that is not explicitly pre-auth requires authentication.** The set
  of endpoints reachable without a session is a deliberate, minimal allowlist
  (only what is genuinely required before login, e.g. the login/registration
  surface and assets a PWA must fetch pre-auth). Adding a route that exposes data
  or state-change capability without an auth check is a finding.
- **Unrecognized requests are a defensive signal.** Probing for nonexistent
  endpoints must be recorded as a security signal (without alert spam), so that
  external defenses can act on it.
- **Rate limiting is enforced on attacker-reachable surfaces**, keyed on a
  trustworthy client identity. The client identity used for rate limiting and for
  attribution must only trust a forwarded-address header when the deployment sits
  behind a trusted proxy; trusting it otherwise lets an attacker spoof identity
  and defeat both rate limiting and attribution.

**What the reviewer verifies:** credentials are hashed, not reversible, with
sound parameters; the auth path has no enumeration/timing oracle; registration is
gated and race-safe; tokens are CSPRNG; the pre-auth route set is minimal and
deliberate; unknown URLs and abuse are recorded as security signals; rate
limiting cannot be trivially bypassed via a spoofed client identity.

---

## 6. Boundary B1 — Authenticated Browser → Backend

**Who:** a user holding a valid session. Trusted to act within their authority,
not trusted to stay within it.

**Threats:** privilege escalation across users or apps; acting on data the user
does not own; replaying or forging identity fields; cross-site request forgery;
injecting content that the backend later renders or logs; resource exhaustion via
oversized or high-rate messages; smuggling state into server-side policy (e.g.
auto-approval rules).

**Policies the backend must uphold:**

- **Authority is always re-derived from the authenticated session, never from
  browser-supplied identity.** Every state-changing or data-reading operation
  must determine *who* is acting and *what they may touch* from the session, not
  from any user-id / owner / app field in the message. Trusting a
  browser-supplied identity over the session is a critical finding.
- **Cross-user and cross-app access is denied by default.** Access to an app, a
  conversation, a file, or any per-user resource must be checked against the
  session's authority on every access. The default is denial; access is granted
  only by an explicit operator-configured or ownership-based rule.
- **The message protocol is closed and fail-closed.** Inbound messages are
  validated against a closed schema; unknown message types are rejected, not
  silently tolerated. Malformed or unexpected input is rejected *and* surfaced as
  a security signal. A schema that silently accepts unknown variants on this
  boundary is a finding.
- **Every field that drives a sensitive action is validated against an allowlist
  or bound**, not merely deserialized. Identifiers, model selectors, sizes,
  counts, and paths that flow onward to a sink (filesystem, subprocess, another
  user's view, a log) must be constrained at intake. Absence of validation on
  such a field is a finding; presence of validation that is only cosmetic (does
  not actually constrain the dangerous downstream use) is also a finding.
- **State-changing requests are protected against cross-site forgery.** The
  protection may be structural (the established session-bound channel) or
  token-based, but any new state-changing entry point added outside the existing
  protected pattern must carry equivalent protection. An unprotected
  state-changing entry point is a finding.
- **Untrusted boundaries are bounded.** Inbound data must have a size/rate bound
  appropriate to the boundary so that a single client cannot exhaust memory, CPU,
  or a shared resource. A new ingest path with no bound where one is structurally
  expected is a finding.
- **The browser may answer interactive prompts, but may not silently rewrite an
  already-approved action.** Where the protocol lets the browser supply data that
  feeds back into a privileged operation (e.g. answering a tool's question, or
  contributing to an auto-approval policy), that contribution must be bounded and
  validated, and it must not let the browser change a security-relevant parameter
  of an action *after* the user approved a different version of it. See §7 for
  the approval-gate interaction.

**Rendered output back to the browser.** The browser renders backend-produced
markup directly. Therefore every value the backend sends as markup must already
be escaped or rendered through the sanctioned rendering boundary (§10). The
security of the browser depends entirely on the backend's escaping; the browser
performs no sanitization of its own and must not be relied on to.

**Secret attachments.** A chat upload flagged secret is a credential the user
hands to the agent. Brenn writes its bytes to one path — a file, mode 0600, in
the app's secrets directory (`<state_dir>/secrets/`, mode 0700, derived from
the state directory and checked at resolve time to lie outside the working
directory and every repo mount) — and formats them into nothing else: the
attachment route refuses a secret upload before touching the filesystem; the
database, the bus record, Brenn's transcript and every log hold its name and
size only; and so do the echo and conversation history Brenn sends back to the
browser, which supplied the bytes and never receives them. The text sent to CC carries its agent-visible
path and size and an instruction not to read it. A serve request or a target
run naming a secret upload, a `secret` value other than `"1"`, or `secret`
combined with a target is rejected and logged as a security event — the
frontend builds none of them. The directory is an inbox Brenn prunes (files
Brenn wrote that no message references, after 24 h), not a store; the agent is
told to move each file where it is needed. The directory is per app, not per
user, as `attachments/` is. Two limits. First, the agent's container can read
any file it can move, so the guarantee is the transport, not confidentiality
from the model, which holds the credential under the same terms as CC's own
account credential (§7.1a). Second, where the write lands is the agent's
filesystem to redirect. For a containerized app the secrets directory sits in
the container home, a tree the agent can rewrite: an agent that replaces
`~/.config/brenn/<slug>` or an ancestor with a symlink sends the host-side
write to the symlink's target — the working directory or a repo mount, where
Brenn's file routes serve it to every user of the app and, in a repo mount,
`GitRepoCommitAndPush` stages it with `git add -A` on the next approved push,
or a host path outside the container's mounts altogether. That is the pre-existing unconfined-sink
finding under §7.4 — the path is Brenn's, the filesystem it resolves through is
the agent's — shared with `attachments/` and `virtual-tools.json` and tracked
as `security-host-paths-follow-agent-symlinks` in `TODO.md`. A bare agent runs
as Brenn's own uid with no filesystem restriction (§9d), and neither placement
claim bounds it. On a home the agent has not rewritten, the placement above is
exact: the file is in no git tree and no Brenn git operation touches it.

**Device location.** `DeviceLocationShare` (the user's menu action, which
always publishes a fix) and `DeviceLocationFix` (the PWA's periodic report,
published only while the device is sharing) carry a latitude, a longitude,
an accuracy in metres and the browser's IANA zone, bounded at intake: latitude finite and in
−90..=90, longitude finite and in −180..=180, accuracy finite and in
0..=20 000 000. A value outside a bound is refused and raised as a
`MalformedMessage` security event with the client IP; no browser's
Geolocation API produces such a value, so a refusal means a modified client.
The event names the field and the bound and never the value. The device and
user come from the connection, never the message, and no timestamp is taken
from the browser: the server stamps receipt time, so a phone's clock can
neither trigger a refusal nor change a stored age. A zone chrono-tz does not
know is logged at `warn` and published as `null`; a browser can be newer than
chrono-tz, so it is not a security event. An accepted report is published to
the sender's own channel, `brenn:device-location.<username>`, as
`system:device-location`. A device is sharing while its newest message on
that channel is a fix: a `DeviceLocationFix` from a device whose newest
message is `stopped`, or that has none in the window, publishes nothing and
is answered `DeviceLocationSharing { enabled: false }`, so a tab turned off
from another tab cannot turn sharing back on. The decision and the publish
run under a lock per user, so a fix cannot overtake a stop it read before.
The channel's send rate is the host's (240 burst, 30 a second), not the
operator's to lower. A fix that rate refuses is dropped, logged at `warn`
with user and device ids, and answered with the unchanged state. A stop it
refuses is logged at `error` and answered `enabled: false`, so the device
stops reporting, but the channel still records the device as sharing until
its next stop; only a session of the same user flooding shares above 30 a
second can bring that about. A share
or fix from an app without the `device-location` grant publishes nothing, is
answered `DeviceLocationSharing { enabled: false }` and logged at `warn`
without the IP — it is not a security event, because the message can touch
only the sender's own channel and an unmodified PWA sends one when a reload
removes the grant under a connection that is sharing. The device's sharing
state survives that reply: it is the user's consent, ended only by
`DeviceLocationClear`, and an app that regains the grant resumes reporting on
connect. `DeviceLocationClear` is honoured whatever the app's grants: if the
device is sharing it publishes a `stopped` fact for it, and it deletes
nothing. It is ungated because the consent outlives the grant: a stop the
gate refused would leave the device sharing when the grant returns.

**The surface route's wire.** A surface page attaches over the attach
protocol at version 5 and only 5: the route offers no range and no fallback,
and a page offering anything else is closed as incompatible. Every publish and
every delivery is a binary frame, whatever its body. A frame malformed for v5
— a text message of a binary kind, a binary message of a text kind, a header
whose lengths disagree with the bytes after it, a malformed content type, a
text body that is not UTF-8 — is a violation with no fallback decoding: the
session is closed, the `attach_protocol_violation` security event is logged,
and it is fail2ban signal. The websocket read cap and the frame cap are v5's,
204 800 bytes at the default body cap; a frame over it is the over-cap
violation. A page's bytes and content types are its assertion, as a remote's
and a guest's are: the type is validated for syntax and, for a text type, the
bytes for UTF-8, and the two are **never checked against each other**. A
non-text body is admitted only onto a channel declared `non_text`. Offered for
a text-only channel, it is a protocol violation on this route, where on the
remote route (§9a) it is answered `TextOnlyChannel`: the page is handed every
channel's declaration in its bindings document before it may publish, and its
kernel refuses such a body to the component synchronously, so no conforming
page ever sends one, whereas a remote cannot see the declaration. A reload
closes a surface's sessions, and waits for them to end, before it replaces any
directory entry they may name — a channel the surface binds, or its config,
geometry, status or error channel — so a page's publish never meets an entry
changing under it; a reload that would make a durable channel text-only while
a running surface may publish to it is refused and needs a restart.

**What the reviewer verifies:** authority comes from the session everywhere; the
inbound schema is closed and rejects+signals unknowns; every security-relevant
field is bound/allowlisted at intake; state-changing entry points carry CSRF-
equivalent protection; ingest is bounded; any browser-supplied data that feeds a
privileged operation is validated and cannot rewrite an approved action; every
value sent to the browser as markup is escape-guaranteed at its source.

### 6.1 Accepted risk — durable resume seq is the global message rowid

Durable-channel surface deliveries carry `Pos::Durable{seq}` where `seq` is the
global `messaging_messages.id` (SQLite rowid), not a per-channel counter. An
authenticated surface client subscribed to one channel can therefore observe
gaps between the seq values it receives and infer that *other* messages were
published on *other* channels in between — a cross-channel traffic-analysis side
channel.

- **What it leaks:** aggregate system-wide publish volume and timing only.
  Never message content, channel identity/address, or sender — the client sees
  only that *some* activity occurred between two of its own deliveries.
- **Why it is accepted:** the deployment model is single-operator. Every
  authenticated browser principal already belongs to the operator, so the leak
  crosses no tenant boundary — there is exactly one tenant, and it is inferring
  metadata about its own system.
- **Why the global rowid is used** (not a per-channel seq): it survives
  push-row GC, is subscriber-independent, and is the one value that serves both
  durable replay sources (parked push rows and the retained message window). A
  dense per-channel seq would need a schema column plus a re-derivation of those
  three properties.
- **Revisit trigger:** any move to a multi-user / multi-tenant deployment. At
  that point a per-channel seq becomes an isolation requirement, and the
  `Resume::Durable` / `Pos::Durable` resume-token contract is re-cut — an
  accepted contract break under the house no-compat-shim rule, costing each
  client at most one `BeyondRetained`-class gap on upgrade.

### 6.2 Accepted risk — the surface Subscribe/Unsubscribe rate bucket is per-connection

The surface WS session meters `Subscribe`/`Unsubscribe` frames with a
per-connection token bucket (`SUBSCRIBE_BURST` tokens, 1/sec refill). The bucket
lives for the connection's lifetime, so a client that drops and re-opens the WS
socket mints a fresh full bucket each time. Nothing bounds or signals the WS
*connection* rate itself beyond the per-surface session-count cap
(`MAX_SESSIONS_PER_SURFACE`, with a per-(surface, user) sub-cap
`MAX_SESSIONS_PER_USER_PER_SURFACE` bounding how much of it one account holds);
a reconnect is a normal close, not a fail2ban signal.

- **What it enables:** an authenticated principal (or a stolen session cookie, or
  a hostile out-of-tree surface component) can loop connect → spend the full
  Subscribe burst → drop → reconnect, sustaining subscribe/replay DB work above
  the 1/sec steady-state the bucket implies.
- **Why the blast radius is bounded:** the work *per* Subscribe is
  config-bounded — the resolved `push_depth`/`retain_depth` of a surface
  binding are boot-required to be bounded, whatever the channel's class, so
  each subscribe's parked load and retained re-send are capped, and the residual
  per-connection replay-dedup state is hard-capped (`REPLAY_SENT_MAX`). The
  abuse is therefore sustained
  *degradation* (extra contention on the shared DB connection mutex), never
  unbounded resource growth.
- **Why it is accepted:** the deployment model is single-operator. The only
  principal who can drive this loop is the operator (or someone who has already
  compromised the operator's session, which grants far more than a subscribe
  storm). The leak/abuse crosses no tenant boundary because there is exactly one
  tenant.
- **Revisit trigger:** any move to a multi-user / multi-tenant deployment, or any
  deployment exposing surface WS endpoints to principals outside the operator's
  own trust. At that point the subscribe bucket (or a coarser
  connects-per-interval bucket) must key on the authenticated identity or client
  IP rather than the connection, and a WS-connect-rate security signal should
  feed fail2ban.

### 6.3 Accepted risk — durable surface publish writes are gated only by the per-connection bucket

A surface component with an operator-authored durable output binding
(`grants = ["publish"]` + a covering `publish_acl` matcher + an
`[[surface.output]]` onto a `brenn:` channel — all three, all boot-validated)
publishes to the durable channel via `Messenger::publish_from_surface`. Every
such publish is a `System`-origin send: it takes **no** per-conversation send
budget (that gate is for LLM origins), so the only rate limit is the
same per-connection publish token bucket that already meters ephemeral surface
publishes, plus the session body cap. Unlike an ephemeral publish, a durable
publish **writes to SQLite** (a message row + per-subscriber pending-push rows).

- **What it enables:** the same reconnect-churn loop as §6.2 (connect → spend the
  full publish burst → drop → reconnect mints a fresh bucket), now driving durable
  *writes* — one message row plus one pending-push row per subscribed durable
  consumer per admitted publish — above the bucket's 1/sec steady state.
  Additionally — and unlike the ephemeral arm, which shares one bus-level
  per-sender gate across every connection of a `surface:<slug>` participant — the
  durable arm has **no aggregate gate at all**: N concurrent WS sessions for the
  same surface multiply admitted durable writes by N, with only each connection's
  own bucket in the way (no reconnect churn required). See
  `TODO(surface-publish-budget-layering)` in `bootstrap/messaging.rs`, whose
  durable analogue is precisely this "no aggregate gate" gap.
- **Why the blast radius is bounded:** growth is not unbounded. Per-subscriber
  push windows GC-retire rows beyond the binding's boot-bounded `push_depth`, and
  the retained window GCs per channel config; a channel with no durable
  subscribers persists only the message row, itself subject to the channel's
  retained-window GC. The residual is the same shape as §6.2 — sustained
  *degradation* (extra shared-DB-mutex contention and disk churn), never unbounded
  resource growth. Parent D7 already made the "no cross-restart DB send budget for
  surfaces in v1" call; this note records that the durable arm adds no unmetered
  work beyond that decision.
- **Why it is accepted:** identical to §6.2 — single-operator deployment, the only
  principal who can drive the loop is the operator (or someone who has already
  compromised the operator's session), and the abuse crosses no tenant boundary
  because there is exactly one tenant. The content reaching durable consumers is
  honestly attributed (`surface:<slug>` sender), so no downstream authorization is
  keyed on forgeable provenance (§8).
- **Revisit trigger:** the same as §6.2 — any multi-user / multi-tenant
  deployment, or exposing surface WS endpoints beyond the operator's trust. At
  that point durable surface publish needs a budget keyed on authenticated
  identity (a cross-restart send budget in front of `publish_from_surface`, per
  parent D7's "additive gate" note), not just the per-connection bucket.
- **A durable surface publish may be bound for a broker.** Where the operator
  bound an instance's `out` port to an MQTT topic, its port channel is a
  durable channel like any other here, and what the loop above drives is also
  publishes to that topic (§3, "A page bound to MQTT"). The bound is the same,
  plus the port channel's own window.

### 6.4 Malformed chat commands are outside fail2ban's perimeter, deliberately

A conversation's chat command channel carries JSON bodies the bus itself never
parses; the chat adapter decodes them and refuses what it cannot understand,
answering the peer with a correlated `error` on the conversation record and
logging a sender-keyed `schema_violation` security event.

That event is **not** a fail2ban signal and is not meant to become one. A body
that reaches the adapter has already passed session authentication *and* the
publish ACL gate on the command channel, so its author is one of: an
authenticated user's browser surface, an operator-granted app or WASM principal,
or in-process machinery. Banning the address behind an authenticated session
bans the user, not an attacker. There is also no participant → connection/IP
mapping at that depth — attribution is a `ParticipantId`, by design — and
building one to feed a mis-aimed signal would buy nothing.

- **The correct response** to a hostile or broken authenticated principal is
  alerting and grant revocation, not an IP ban. The sender-keyed warn-level event
  is that record; volume is the signal, so individual rejections raise no phone
  alert.
- **Where fail2ban's chat surface actually is:** the same place it is for
  everything else — the perimeter, where the IP exists and is already
  instrumented (§5): auth failures, unrecognized URLs, and surface-WS protocol
  violations, including a publish to an unbound port.
- **Not done, and why:** parsing chat bodies earlier, at the surface-WS publish
  path, would break the load-bearing invariant that the bus never parses bodies,
  and would cover only one of the doors a command can arrive through. A bus-level
  ACL denial on a surface's *bound* output is not attacker probing either — it is
  config skew between the binding and the ACL, which boot validation makes
  impossible and the session answers with a panic rather than a log.
- **What the log line must not contain:** the rejection detail embeds
  peer-supplied bytes (a decoder's rendering of the body it could not parse), so
  it is sanitized before interpolation like every other untrusted value that
  reaches a log.

---

### 6.5 Accepted risk — location frames are unmetered and each reads the user's window

`DeviceLocationShare`, `DeviceLocationFix` and `DeviceLocationClear` carry no
per-connection rate limit. Each reads the sender's location window (up to the
channel's `standing_retain_depth`, 2000 messages by default) under the shared
database lock to decide the report, and `DeviceLocationClear` needs no grant. A
clear from a device that is not sharing publishes nothing, so the channel's send
rate never meters it.

- **What it enables:** an authenticated user, or a stolen session, can loop
  these frames and keep the shared database lock busy with window reads that
  every other request waits on. Nothing logs the loop.
- **Why the blast radius is bounded:** each read is bounded by the channel's
  standing depth, which is bounded unless the operator writes `unbounded`. The
  per-user consent lock means a flood serialises only its own user's location
  decisions. The abuse is sustained *degradation* (shared database contention,
  the same shape as §6.2), never unbounded growth, and it reads only the
  sender's own channel.
- **Why it is accepted:** every authenticated frame that reads the database has
  the same exposure, and the deployment is a household whose users the operator
  admits. A per-connection meter would be a new mechanism for one frame family.
- **Revisit trigger:** users outside the operator's trust, or a window read that
  stops being bounded. The read's cost is `efficiency-full-window-scan-per-fix-under-global-lock`
  in `TODO.md`; once it is a per-device read, this exposure is that of any other
  database-reading frame.

### 6.6 The surface blob door

A surface page speaks attach v7 and reads, makes and attaches blobs through
the remote's blob door (§9a). What the door gives a page:

- **Who gets a door.** A surface session has one only when an instance on that
  surface is granted `blobs`. The door uploads only when some instance granted
  `blobs` has a declared wire output — a binding of one of its output ports to
  a channel that is not `local:`. A surface whose `blobs` instances only read,
  or publish only page-locally, has a door without upload, on which a
  `BlobCreate`, a `BlobWrite` and a `BlobSeal` are each a protocol violation.
  The upload door is derived from the grant and the bindings, never a separate
  operator word (`SurfaceProfile::blob_grant`).
- **Who may attach, and where.** A publish naming attachments is admitted only
  under an attribution granted `blobs`, and only on one of that instance's
  declared wire outputs (`SurfaceProfile::attribution_may_attach`); under the
  bare identity, under another instance, or on any other channel it is a
  protocol violation. The publish ACL still decides the publish; this is one
  more condition on a non-empty attachment list. The operator's error channel,
  which every attribution may publish plain reports on, is not a declared
  output, so no page attaches there unless the operator bound an output to it.
- **What it reaches.** The bytes of every attachment of every message inside
  the window of a wire channel the surface's own bindings name — the channel's
  window, not the binding's depth, and whether or not the row was delivered to
  this session. The admission is the remote door's,
  `Messenger::admit_retained_part`, asked afresh at every open; the surface's
  reach is its bound wire channels and its config channel, with no ACL lookup
  (`SurfaceProfile::subscribable`). An authenticated browser is untrusted: the
  page kernel's scope rules — a component opens only an attachment of a message
  in its own activation's windows, by port, index and name, never by id — bind
  components, not a page that speaks the wire itself. The profile is what
  protects the bytes.
- **What it could already do and still can.** Read the references. What is new
  besides bytes: with a door, a publish naming a handle the session opened is
  admitted onto a declared wire output of a `blobs`-granted instance, so a
  hostile page can forward an attachment it can read to such a channel. It
  gains no bytes it could not read and no channel it could not write.
- **What an upload door adds.** A hostile page can make blobs in the backend
  store: one session holds at most 64 handles and 4 × `max_blob_bytes` (256 MiB
  at the default) of blobs it made or opened; a surface takes 64 sessions, 16 a
  user. All of it draws on the one pool every blob user shares (1 GiB at the
  default), which is the only bound across sessions: one user's sessions can
  exhaust it, and every other maker of blobs is then refused `budget-exhausted`
  until those sessions end or close their handles. A blob no published message
  names dies with the session's handle. A blob a published message names lives
  as long as that message is in its channel's window, so occupancy by published
  messages is bounded by the windows of the declared wire outputs of the
  surface's `blobs`-granted instances, times 32 attachments, times
  `max_blob_bytes`. The per-session cap is not tightened for surfaces: at one
  blob per session sixteen sessions of one user still reach the default pool,
  and a tighter cap would take room from the page's own fetches, which count
  against the same bound. The bound that closes it is a share of the pool per
  publisher (`blob-budget-per-component` in `TODO.md`).
- **No token bucket.** Blob frames draw on none, upload frames included; a
  publish naming a blob draws what a plain publish draws. The static bounds per
  session: 64 handles, 4 read answers in flight, 256 KiB an answer or a write,
  4 × `max_blob_bytes` held; per surface, 64 sessions and 16 a user. Nothing
  bounds a session's transfer frames over time — the exposure §9a accepts for a
  remote's.
- **fail2ban.** A blob frame on a session without a door; a `BlobCreate`, a
  `BlobWrite` or a `BlobSeal` on a door without upload; a `BlobCreate` naming a
  live handle, a `BlobWrite` or `BlobSeal` naming a held blob; a `BlobOpen` on a
  channel the surface does not bind; a `BlobRead` over the chunk bound; a
  publish naming attachments under the bare identity, under an instance not
  granted `blobs`, or on a channel that is not one of its instance's declared
  wire outputs — the error channel among them; and a publish naming an
  attachment twice or more than 32 of them each end the session as
  `attach_protocol_violation` with the peer's address. An unknown handle, a
  read out of range and a fifth read in flight are answers, not violations —
  and so, on a door with upload, as §9a's table gives them, are a `BlobWrite`
  to an unknown handle (dropped, counted) and a `BlobSeal` of one
  (`UnknownHandle`), which is what a frame pipelined behind a refused create
  meets.
- **On the page.** Fetched bytes are held in the page's memory, at most 64 MiB,
  and only while their message is in the page's window of the channel; a
  component's handle dies with its activation (`docs/message-bus.md` §2.1.2a,
  "A surface page is a reader by place").

## 7. Boundaries B2 / B3 — The Claude Code Subprocess

CC is the most security-load-bearing boundary. The framing: **we control how CC
is launched (B2); we do not control what CC emits (B3).** CC output may shape
what the user sees and what host operations are proposed, but it must never (a)
bypass the human-approval gate for a privileged action, (b) reach the browser as
unescaped markup, or (c) inject into a host operation outside its sanctioned
scope.

### 7.1 Spawn parameters (B2)

CC's launch parameters — arguments, environment, working directory, the set of
servers it may talk to — come from operator configuration. The permission posture
CC runs under is established at spawn and must not be weakenable by any value that
originates outside operator config.

**Policies:**

- **No browser- or CC-supplied value reaches CC's launch parameters except
  through operator config or a validating transform.** A value that must pass
  through (e.g. a user-selected timezone) is validated/normalized to a known-safe
  form before it becomes a spawn parameter; anything else is a finding.
- **The configured permission posture is authoritative and non-overridable.** The
  spawn must not admit a path — including operator "extra args" — that silently
  downgrades the permission posture CC runs under. The posture must be asserted at
  spawn and re-checked against what CC reports at startup; a divergence must be
  surfaced, not ignored.
- **Version dependencies that the security posture relies on are enforced.** If a
  security-relevant behavior of CC depends on a minimum version, the backend must
  refuse to run against an older one rather than silently lose the guarantee.

### 7.1a Accepted risk — CC's account credential is readable from inside CC

The account a conversation runs under is `CLAUDE_CODE_OAUTH_TOKEN` in the CC
process's environment. CC's own tools inherit that environment: anything the
model can be induced to run — `Bash` with `env`, a script that posts its
environment somewhere — can read the token. Prompt injection through tool
results, fetched pages, or repository contents is the ordinary way that happens,
and the container sandbox does not help, because the token is inside the
container by design.

**Why it is accepted.** The alternative available today is the `/login`
credential in the home's `~/.claude/.credentials.json`, which is equally readable
from inside the container by the same means, so this is not a new class of
exposure. The environment variable does keep the token off the host's
world-readable `/proc/<pid>/cmdline`: the containerized spawn passes `-e NAME`
only, so podman copies the value from its own environment rather than putting it
on a command line.

**What is worse about it, and what follows.** A `claude setup-token` token is
minted for a year and revoked only out of band, where the `/login` credential is
short-lived and refreshed. So:

- Treat a profile's token file as a durable secret: 0600, one account per
  profile, and rotate by overwriting the file and restarting.
- An agent bound to a high-value account is a candidate for a narrowed tool set;
  a leak is not detectable from inside Brenn, only as spend on the account.
- A publish grant on a goal channel is authority over which account an agent's
  spend lands on, held by the same injectable principal. The authority reaches
  every agent bound to that channel, onto any account in *that* agent's allowed
  set — acceptance is per bound agent, not against the publisher's set — and it
  moves all of that agent's conversations, since a goal is per app. So `exact`
  on a goal channel the publisher does not share bounds the authority to the
  publisher's own accounts, while a shared channel widens it to the widest set
  among the sharers; `prefix "brenn:cc-profile."` extends it to every agent's
  account choice, and belongs only on an agent with a narrowed tool set.
- The image's environment and the home's `settings.json` `apiKeyHelper` are the
  operator's to keep clean: either one silently outranks the profile's token, and
  Brenn can only refuse the cases it can see. Which credentials outrank it, and
  which of those Brenn refuses, are in
  [the Claude accounts guide](claude-accounts.md#when-the-account-is-not-the-account).

**A key profile.** Under a key profile the same variable position holds an
Anthropic API key, `ANTHROPIC_API_KEY`, with the same exposure: CC's tools can
read it, and every process CC starts inherits it. A key is worse than a token in
one respect: it spends money directly, with no plan quota between a leak and the
bill, and it lives until revoked. Spend through the key by anything other than
Brenn's own turns — a descendant process calling the API itself, or the key
copied out — is invisible to Brenn's account ledger, which counts only the cost
Claude Code reports for each turn. The control is the spend limit set on the key
at the Anthropic Platform console; the ledger and its `budget_usd` are reporting,
not enforcement.

### 7.2 CC's output stream (B3)

CC's output is parsed and acted upon. The control path (where CC asks the backend
to make a decision) and the data path (content for display) have *different*
required dispositions of the unexpected.

**Policies:**

- **The control path is fail-closed.** A control request the backend does not
  recognize cannot be answered safely and must terminate the session and raise a
  high-severity alert — never be answered with a default or a guess. Making the
  control schema tolerant of unknown control requests, or answering one with a
  default verdict, is a finding.
- **The data path tolerates the unexpected but never silently.** Content-bearing
  messages may carry unknown subtypes (CC evolves), but unknowns must be surfaced
  as an observability signal, not swallowed.
- **Intake is bounded.** A single line/message from CC must have a hard size
  bound; exceeding it is a fatal session error, not a quiet truncation.

### 7.3 The approval gate — the central invariant

Any host side effect that CC proposes — running a subprocess, reading or writing a
file, committing — must be authorized before it executes, by exactly one of:

1. an **operator-configured auto-approve rule**, or
2. **explicit human approval**.

**Policies:**

- **No un-approved privileged action executes.** A path that performs a host side
  effect on CC's behalf without either an operator rule match or human approval is
  a **critical** finding.
- **Observation is not authorization.** Hooks or interception points that merely
  observe a tool call must not be repurposed into granting permission; doing so
  can bypass the real permission decision. "Optimizing" an observation point into
  an allow is a finding.
- **What executes must equal what was approved.** When a human approves an action,
  the action that runs must be the one displayed and approved. Where the protocol
  permits the browser to supply data back into the action (the interactive-answer
  case), that data must be a bounded, validated patch — it must not be able to
  rewrite a security-relevant parameter (command, path, target) of an
  already-approved action so that the executed action diverges from the approved
  one. An unbounded rewrite of an approved action without re-approval is a
  critical finding.
- **Auto-approve policy is operator-owned, with one bounded exception.** The
  auto-approve rule set is operator-controlled server-side. Where the protocol
  lets the browser contribute auto-approve patterns, those patterns must be
  validated before any rule is created, must be scoped so a rule cannot leak to
  another app or another user, and the matching grammar must be free of
  catastrophic-backtracking / resource-exhaustion hazards. A browser-contributed
  pattern that is persisted without validation or without scope binding is a
  finding.
- **The matching grammar is conservative.** Auto-approve matching must err toward
  *not* matching: input it cannot confidently parse (e.g. a shell construct it
  cannot fully decompose) must never be auto-approved. A grammar change that
  auto-approves on incomplete understanding is a finding.

### 7.4 CC-influenced sinks

CC-supplied data reaches several sinks. The standing policies, by sink class:

- **Subprocess arguments (hosted apps, version control).** CC-influenced values
  may become subprocess arguments. The argument-vector discipline (no shell
  interpretation) is mandatory and excludes shell injection. The *residual* risk
  is **option/path injection**: a value the receiving program interprets as a
  flag (leading `-`) or a path escape (`..`). The backend must either neutralize
  this at the boundary or the receiving program must treat such positionals
  strictly as data and enforce its own containment. Where containment is delegated
  to the receiving program, the reviewer must confirm that program actually
  enforces it — a delegated guarantee that no one enforces is a finding.
- **Filesystem reads/writes from a CC-supplied path.** Any path that originates
  outside the TCB must be confined to its sanctioned root by canonicalization plus
  a containment check that defeats `..` and symlink escape. A path outside all
  sanctioned roots must hard-deny. A path sink without this pattern is a finding.
- **Markup for the browser.** CC text rendered for display must pass the markdown/
  rendering trust boundary (§10). The approval-UI display of a proposed tool call
  must escape every CC-supplied string before it becomes markup.

**What CC is trusted with (and the limit of that trust):** CC-supplied
identifiers and labels may be used as opaque keys, stored, logged, and displayed —
**after escaping** where they become markup. They must **not** silently become a
security decision (a path, a command, an authorization) without validation. A
reviewer who finds a CC-supplied value used directly as a security decision
without validation has found a finding.

**What the reviewer verifies (B2/B3):** no untrusted value leaks into spawn
parameters; the permission posture cannot be downgraded; the control path is
fail-closed and the data path surfaces unknowns; the approval gate authorizes
every privileged action and what-runs equals what-was-approved; browser-
contributed auto-approve patterns are validated and scoped; every CC-influenced
sink (subprocess args, filesystem paths, markup) is guarded per the policies
above; and no bus message body that is not text reaches a conversation's
context or markup except as the §7.5 placeholder.

### 7.5 Bus message bodies in a conversation's context

A bus message body is bytes with an optional content type, and is *text* or
*not text* by one rule (`is_text_content_type`; `docs/message-bus.md` §2.1.2).

- **A text body reaches a conversation as text** — pushed batches,
  `MessageChannelGet`, `BrennPendingList` and the `BrennMessageEdit` result —
  with its `content_type` beside it when it has one.
- **A body that is not text reaches a conversation only as a metadata
  placeholder**: `{"binary": true, "content_type": …, "size": …}`. The legacy
  UI's message card shows the same thing as one escaped line
  (`binary body: <content type>, <size> bytes`).
- **A tool result that carries attachments reaches a conversation as its
  JSON value beside each attachment's name, size and content type** and the
  id of the message holding them on the app's result inbox — never a blob id
  and never the bytes (§7.6). The value is the tool's, as for any tool result.
- **No path decodes, base64-encodes or lossily converts a body's bytes into a
  conversation's context or into markup.** `from_utf8_lossy` and its kin are
  not used on a body anywhere.
- **At the transport edge the same rule holds** (`docs/message-bus.md`
  §2.7.1). A broker payload's or a webhook body's bytes are the message's
  body; a conversation is shown a non-text one as the placeholder above, with
  the message's `transport` metadata beside it. A payload over
  `max_body_bytes` is the message's `payload` attachment, shown to a
  conversation by name, size and content type only. The topic, the webhook
  request headers (credential values redacted), and an MQTT publisher's
  Response Topic, Correlation Data (as base64) and User Properties are
  sender-chosen text that reaches a conversation's context and every
  component's header; the JSON the three MQTT properties take there, framing
  included, is bounded at 8 KiB per message, and a message over it is
  dropped.
- **Ingress writes blobs on a sender's behalf.** A payload over
  `max_body_bytes` is written to the blob store: for a webhook only after the
  request is authenticated and within the endpoint's
  `transport_ceiling_bytes`, for MQTT within the client's
  `inbound_payload_cap_bytes`, from anyone the broker lets publish to a
  subscribed topic. Per channel the blobs held are bounded by its retain
  depth times that ceiling; the total is bounded only by the process-wide
  blob budget, which every blob writer shares. A sender outside Brenn can
  therefore exhaust it, refusing every blob writer until rows age out; an
  operator narrows the exposure with `inbound_payload_cap_bytes` per client
  (at or under `max_body_bytes`, no MQTT blob is possible) and the retain
  depth per channel.

The first producer of such bodies on the bus is a WASM component built against
the byte-carrying contract `brenn:processor@0.2.0` (§8), publishing onto a
channel declared `non_text`; a conversation subscribed to that channel is
shown the placeholder, under this rule unchanged.

The reason is the model's context, not the wire: bytes shown to a model are
either noise it will misread or an injection channel nobody reviewed, and a
lossy decoding is both.

**The save command is not a host path into the context.** `brenn-tool save`
writes a non-text body's bytes, or an attachment's, to a file in the
conversation's own environment, by the conversation's own act (§7.6). The
host never renders them; after the save they are a file like any other there,
and what the conversation then does with that file is its own business, as
with a file it downloaded. A *host* path that puts a non-text body's bytes, or
any encoding of them, in front of a model is a finding.

### 7.5a Context facts

An agent with a `context_handoff` block (`docs/config-dsl.md`, *Context
handoff*) keeps a list of facts, and Brenn puts that list, and the end of the
chat, into the context of its later sessions.

- **Text outlives the session that read it.** The agent writes the list, so what
  it copied there from an email, a web page or a bus message is in front of every
  later session of the conversation, and an instruction hidden in it is too. The
  block in which Brenn gives a session the list calls it notes and not
  instructions, which is a hint to the model and no boundary. The answer of
  `ContextFactsQuery`, and a list that the agent reads from its own file, come
  without that hint. The agent edits the list without approval, and the user sees
  it in the chat as a collapsed card each time a session is given it.
- **Little limits a session that follows such an instruction.** Do not count on a
  person to stop it. Claude Code runs in auto permission mode: its own classifier
  decides which calls run, which is a model's judgement and no boundary, and a
  person is asked rarely if ever. Section 7.3 describes an approval gate that
  does not match this; `security-posture-approval-gate-vs-auto-mode` in `TODO.md`
  tracks the difference. What holds whatever the model does is the authority the
  operator gave the agent. Brenn checks the agent's grants, ACLs and send budget
  when it publishes, and a containerized agent reaches only the files mounted
  into its container. Neither keeps what the agent can read from leaving, because
  the container shares the host's network. A bare agent can do whatever Brenn's
  own user can. For an agent that reads text from strangers, such as mail, the
  effective control is to give it less: fewer tools, mounts and grants.
- **The exposure is not new, but it lasts longer.** A compaction summary also
  carries such text forward, and so do memory files that the agent writes and
  Claude Code loads at the start of a session. A summary is rewritten at every
  compaction, and text can drop out of it. An item in the list stays word for
  word until the agent changes it.
- **Brenn itself carries the end of the chat into the next session,** word for
  word (`chat_history_chars`). Text that the assistant quoted from a mail or a
  web page arrives there without the agent choosing it, and so does every bus
  message the agent was given, such as a mail or a webhook's payload, each up to
  `bus_message_chars`, and up to 500 characters of the topic of an MQTT message
  from a wildcard filter. It drops out once newer chat fills the window. Nothing
  tells the session that quoted text is not an instruction, or what authority a
  bus message has. The heading of each turn, which names the channel and sender of
  a bus message, and the space Brenn puts before a quoted line that looks like the
  start of a turn are hints to the model, not a boundary. `chat_history_chars = 0`
  switches this off.
- **A list in a repo is read and replaced by the host in a tree that an agent can
  control.** The path comes from the operator's configuration, and the root it
  is beneath is trusted. The file is opened with `openat2` beneath that root,
  with no symlink allowed in any component, and is read only if it is a regular
  file with one hard link and at most 256 KiB (`read_beneath` in
  `brenn-server/src/confined_open.rs`). So the agent cannot have Brenn read
  another host file into its context by planting a link. An edit with
  `ContextFactsEdit` goes through `edit_beneath` in the same file. It opens the
  directory of the list under the same rules, creating missing ones step by step,
  and from then on uses only that open directory and the bare file name, so a
  directory swapped during the edit does not lead it elsewhere. It holds the file
  to the same conditions, and refuses a write-protected one. It writes a new file
  beside the old one and renames it over that, so it never writes into a file the
  agent made; the new file keeps the permission bits but no set-user-ID bit. It
  gives up after 10 seconds if the agent holds the lock on the directory. What it
  writes is a list in the facts format with, in markdown, the text that was
  around it. A second path that reads agent-controlled files into a context, or
  writes into a tree the agent controls, without this confinement is a finding.
- **A list in a repo can be read by every conversation of the agent, and by every
  other agent that mounts the repo.**
  With `{conversation}` in `file` each conversation has its own file, but all of
  them are in the same tree. So what one user said in a private conversation can
  reach another user's session. A list that Brenn keeps cannot, for a
  containerized agent.
- **The history of the lists that Brenn keeps is pushed to a remote if one is
  configured** (`context_facts { remote = …; }`). Whoever can read that remote
  can read the lists of every user of the server, and also what was deleted from
  them, which stays in the history. Without a remote the history is in the same
  directory as the lists, mode 0700. Brenn runs these git commands on the host
  with hooks switched off, and commits only the lists themselves.
- **A list in a read-only mount is committed by git on the host, in the clone.**
  Brenn commits only the lists, only while `main` is checked out, with hooks
  switched off, and pushes the clone's `main` to `main` of the remote, with the
  credentials of its own user and never by force. The push takes along whatever
  else is committed on the clone's `main`, but no other branch. If another agent
  mounts the same clone read-write, it controls the clone's `.git/config`, and
  with that what git runs on the host, as it already does for Brenn's pulls and
  pushes of any read-write mount. Whoever can read the repo's remote can read the
  lists and what was deleted from them. Only a container keeps the agent from
  writing a read-only mount.
- **A list that Brenn keeps** is in `<database path>.context`, mode 0700, in a
  file named by the conversation's id. `ContextFactsQuery` and
  `ContextFactsEdit` take no path and reach only their own conversation's list. A
  containerized agent cannot reach the file any other way, unless the operator
  mounts that directory into its container. A bare agent runs as Brenn's own user
  (§9d), so for it the file is out of sight and not out of reach.

### 7.6 The blob store and attachments

A message may name blobs — immutable byte objects in the host's blob store —
by reference (`docs/message-bus.md` §2.1.2a).

- **Host code and components granted `blobs` write the store.** A backend
  WASM component granted `blobs` reads and writes it through
  `brenn:processor/blobs@0.3.0`. It can name only a blob the host handed it in
  this activation — an attachment of a message in its windows, named by port,
  index and attachment name, looked up in a table the host built from what it
  delivered — or one it made in this activation, and it names either by a
  resource handle, never by id: no function of the interface takes an id, so
  an id read from a header, a body or a component's own store opens nothing.
  A handle dies with the activation, except one a tool completion named
  (below). Publishing with attachments needs `ports` as well. A conversation
  forwards, saves and attaches blobs by name (below). A remote on attach v6
  does both — reads an attachment's bytes and, with publish authority, creates
  a blob — through the session's blob door reviewed in §9a; a surface page
  reads attachments through the same door and, when the door uploads, creates
  and forwards blobs through it too (§6.6). Host code's
  `Messenger::publish_from_system_with_attachments` carries the tool
  substrate's requests and results, and `Messenger::publish_with_attachments`
  a conversation's sends. Every later door that admits an outside producer or
  reader is a boundary change to review here.
- **A tool call is a path for a blob between principals.** An asynchronous
  registry call and its result carry attachments by reference
  (`docs/message-bus.md` §2.1.2a). A caller gives a tool read access to
  exactly the blobs it names, and it can name only blobs it could itself read:
  a component by handle, a conversation by a name `admit_conversation_name`
  admits. A tool gives its caller the blobs it answers with. Neither side
  learns an id, and a provider still learns no caller (§8.4). A tool takes
  attachments only if its declaration says so, checked before it runs; a
  provider's completion holds the blobs it names past its activation's
  `Err` or trap, and they drop with the call if its waiter is gone. A blob
  handed to a provided tool stays on the provider's request inbox until the
  bus GC pass that follows its row leaving that inbox's window, whatever
  becomes of the call, and is held beside that by the request's pending
  record until the call ends: handing a provider a blob is giving it that
  blob.
- **What an app's result inbox exposes: nothing to any policy.** A tool
  result that carries attachments to a conversation is published on
  `brenn:app-tool-results/<app-slug>` and written into the calling
  conversation's read record, and into no other's. `AppPolicy::brenn_acl_covers`
  answers no for the namespace whatever an app's matchers say, so no
  conversation lists, reads, subscribes to or is delivered from any app's
  result inbox, its own included; `resolve_channel` refuses an authored
  matcher reaching into the namespace, for any owner, and the config language
  refuses an agent's position there. `admit_named` admits a name on the app's
  own inbox by the read record alone. So a result's attachments reach only
  the conversation that made the call — not another conversation of the same
  app, not another app, not another user — and that conversation cannot name
  them again after its context is reset.
- **A policy over the tool substrate is a watch of the traffic, never of its
  blobs.** The three older tool channels now carry blobs: a request on
  `brenn:tools/<tool>` carries what a component hands a tool, a request on
  `brenn:tool-requests/<slug>` carries what any caller — a conversation
  included — hands a provided tool, and a result on `brenn:tool-results/<slug>`
  carries what a tool answers a component with. An app whose policy covers
  them — an authored `acl` matcher, exact or prefix, read with
  `MessageChannelGet` or subscribed with `MessageSubscribe` — reads the call
  traffic of every user, and is shown each attachment's name, size and content
  type. No attachment on a channel of the four tool namespaces can be named by
  a conversation except on its own app's result inbox: `admit_named` refuses
  it `tool_channel_attachment` after the policy check and before any lookup or
  hold, whatever the policy says and however it came to cover the channel.
  Naming such a message's body is unaffected. A remote's `BlobOpen` on these
  channels is refused `ToolChannel` by the same check, in
  `Messenger::admit_retained_part`, the admission both doors call, whatever
  the remote's subscribe matchers cover. Any later door that lets a
  participant read an attachment by policy must exclude these channels the
  same way.
- **Who may redeem what: a conversation, by (message id, attachment name).** A
  conversation is still never shown an id. It names an attachment by the id
  of the message that carries it and the attachment's name, and one function,
  `Messenger::admit_conversation_name`, admits the name only when both hold of
  that one message: the host handed it to this conversation since the
  conversation's context was last reset as the host sees it (start,
  compaction, a user turn beginning with `/`; the record is in memory and lost
  at restart), and it is still inside the window of a channel the app's
  policy lets it read now. `docs/message-bus.md` §2.1.2a states the rule. An
  admitted name is held under the store's own lock, so the blob cannot lose
  its last holder between the check and the hold. A refusal of a name the
  host never handed over (`not_read`, `channel_not_readable`), or of an
  attachment on a tool-substrate channel (`tool_channel_attachment`, above),
  is logged at `warn` with app, conversation and message id: it is a
  mis-copied id, an injected one, or a model reaching for another principal's
  blob.
- **What the rule does not close.** A conversation induced — by text it read —
  to forward or save a blob it legitimately holds does so: the rule bounds
  what it can name, not why it names it. Forwarding onto a channel is a
  `BrennSend` under every policy `BrennSend` already has; sending the bytes to
  an MQTT broker is an `MqttSend` with `attachment`, under the app's
  `mqtt_publish` grant and per-topic ACL, the send budget and the client's
  `outbound_payload_cap_bytes`. A file of the conversation's own goes to a
  broker in one step, `brenn-tool send` to the `mqtt:` address, admitted as
  `MqttSend` and under exactly those policies; it needs no channel publish
  grant. Two resets of the conversation's
  context are not seen by the host: a resume Claude Code answers with a fresh
  session, after which the read record still stands, and a slash command a
  user sends while a turn is running, where messages handed over before Claude
  Code acts on the command stay in the record (`blob-handle-integrity` in
  `TODO.md`). A slash command sent to an idle conversation is closed: the host
  clears the record at every user turn that begins with `/`. What either gap
  admits is bounded: a message the host did hand this conversation, still
  retained on a channel its app may read.
- **Attachment bytes reach a file the model can open.** `brenn-tool save`
  writes them into the conversation's environment (§7.5); from there the
  conversation can read them with its own tools. That is the conversation's
  act on bytes it may name, not a host rendering.
- **A conversation is a producer.** `brenn-tool send` seals a new blob per
  file it sends. Before any byte crosses, the send is put to the publish
  path's admission with the declared sizes (address, grant, ACL, MQTT client,
  the client's payload cap), so a send the path would refuse is refused
  without an upload, and each file is reserved at its declared size, so
  `max_blob_bytes` and `blob_budget_bytes` refuse it up front; one
  send's files together are at most `max_blob_bytes`; with eight open socket
  connections per conversation, at most `8 × max_blob_bytes` is charged and
  unsealed at once. A send refused at publish, or a connection that drops,
  leaves no blob. Nothing bounds a conversation over time: over many sends it
  can fill the pool as a component can (`blob-budget-per-component`).
- **`api-request` is a producer, on a caller's behalf.** A call with
  `response_attachment` has a 2xx answer's body written into a new blob,
  streamed, never held whole. Per call the bound is `max_blob_bytes`: a
  declared length over it, or over what the pool has left, is refused before a
  body byte is read, and a body without one is refused at the write that would
  cross; either is an answer (`response_too_large`, `blob_store_full`), never a
  cut blob, and a refused or failed answer's unsealed writer is dropped, which
  deletes its file and returns its charge. In flight the bound is the tool's
  concurrency, 8 × `max_blob_bytes` charged and unsealed at once. Nothing bounds
  it over time. A sealed answer's one hold is the tool's output: the executor
  publishes it on the component caller's `brenn:tool-results/<slug>`, or the
  LLM path on the app's `brenn:app-tool-results/<app-slug>`, and a result the
  executor or the bridge cannot publish drops it, so no answer is left without
  a holder. `api-request` writes an answer into a blob only for a caller that
  can open it: a conversation, or a component whose instance is granted
  `blobs`. A component without the grant asking for `response_attachment` is
  refused `denied` in the tool's preparation, before anything is sent, and the
  refusal is logged at `warn` with caller and request line. A provided tool's
  completion has no such check: its attachments reach the caller's inbox
  whatever the caller is granted, so a provider answering a component without
  `blobs` with attachments leaves blobs on that inbox nobody can open
  (`tool-result-attachments-to-caller-without-blobs` in `TODO.md`).
- **An attachment answer rests for its inbox's window.** Whoever wrote it —
  `api-request`, or a provider completing with attachments — an answer stays
  on the caller's inbox, charged to the pool, after the caller has read it,
  until that many newer results arrive there; on a quiet inbox, indefinitely.
  Each inbox that receives attachment answers holds up to its depth ×
  `max_blob_bytes`, and for a provider's result inbox of depth 32 that is 2 GiB
  against the 1 GiB default pool. When the pool is full every producer in the
  deployment is refused until a window turns over; nothing is cut or evicted.
  The operator sizes `blob_budget_bytes` at or above the sum, over the inboxes
  that receive attachment answers, of depth × `max_blob_bytes`, or lowers
  `max_blob_bytes` (`docs/config-dsl.md`, "The OAuth tools";
  `docs/google-workspace.md` gives `GmailAttachment`'s figure).
- **A remote is a producer, and a holder.** A remote session on attach v6 with
  publish authority creates blobs, each reserved at its declared size before
  any byte crosses. Every v6 session with the door — subscribe-only included —
  can keep up to `max_bytes_held` (4 × `max_blob_bytes`) of the pool charged:
  the declared sizes of its uploads plus the sizes of the blobs it holds,
  sealed uploads and opened attachments alike, counted per handle, with at
  most 64 handles. An opened attachment stays charged by the session's hold
  after its message is evicted, which is why opens count. Over the bound a
  create or an open is refused `BytesHeldLimit`. Everything the session holds
  is let go when it ends. The bound is on what the session holds: a blob a
  durable row named stays charged after the session lets go of it until the
  next reap, as for every holder. Across a remote's sessions the bound multiplies by
  `max_sessions`; nothing bounds a remote over time: over many uploads it
  fills the pool through the windows of the channels it publishes to, as a
  component does (`blob-budget-per-component`).
- **What bounds one activation.** Host constants, not configuration: 1 MiB per
  read and per write call, 64 live `blob` and `writer` handles together,
  4,096 calls of `open`, `read`, `create`, `write` and `seal`, and 64 MiB of
  accepted writes summed over the activation. That last is the host's fixed
  per-activation write bound, apart from `max_blob_bytes`: since a writer does
  not outlive its activation and `seal` needs the whole extent written, no
  component can make a blob larger than that bound, however high
  `max_blob_bytes` is set. Each refusal is typed, and the
  host logs one `warn` per activation that hit a bound, naming the component,
  even when the guest swallows the error. Calls the store refuses — over its
  budget, or its filesystem failing (`storage-failed`) — are counted the same
  way into one `warn` per activation, and the activation's first storage
  failure is logged at `error` with its I/O error, so a guest retrying in a
  loop writes one line, not one per call.
  CPU grows with what an activation is handed and, for a provider, with what
  the host holds for it. An instance's fuel is computed from four figures: a
  floor, a rate per envelope, a rate per byte of body and, for an instance
  granted `blobs`, a rate per byte of attachment. The bytes are those of the
  messages delivered *new* to the activation and, for an instance that provides
  tools, those of each request the host holds pending for it. At most 16 MiB of
  body and 64 MiB of attachment count, whatever the figures. Window context adds
  no bytes, and an instance without `blobs` gets no attachment fuel. The grant
  is computed before the guest runs, and nothing the guest does changes it.

  **Who may raise a figure.** The standard is 50,000,000, 10,000,000 an
  envelope, 256 a byte and 256 a byte (`FuelFigures::STANDARD`), and it is what
  an instance gets when nothing is written. Only the operator's text raises it:
  the instance's own `fuel` line where the operator wrote the instance, and the
  `fuel` line of the ceiling where a package's or a mount's author did
  (`docs/config-dsl.md`, *Fuel* and *Principals*). A class's `fuel` is a
  request and grants nothing. No figure has an upper limit, because the
  operator is the one who writes it. An instance's four figures are on the
  `info` line that logs its load.

  **The worst case one activation can be granted** is `per_envelope` for each
  envelope of its windows — at most 1,000 a port, and the number of ports is
  the deployment's, with no ceiling — or `minimum` if that is larger, plus each
  byte rate times its cap. At the standard the two byte terms are at most
  256 × 16 MiB = 4,294,967,296 and 256 × 64 MiB = 17,179,869,184,
  21,474,836,480 together. Neither cap depends on
  `[messaging] max_body_bytes`, which has no ceiling, or on how many requests a
  provider holds. A provider may be granted for its pending requests
  on every activation, used or not: for their bodies up to the body cap and,
  granted `blobs`, for their attachments up to the attachment cap, for as long
  as the host holds each request — at most its 240 s. A provider that spins
  therefore burns a larger grant on each activation while it holds requests. The
  30 s epoch deadline is the same for every instance and is the wall-clock bound
  whatever the fuel, so what a high figure costs is a spinning component running
  up to that deadline.

  The body rate pays for a request's bytes as text. A request whose arguments
  are dense JSON — a long array of small values, an object of many keys — costs
  more to parse than the standard rate grants and many times its bytes in guest
  memory, so an activation handed enough of them traps, on fuel or on memory,
  and the host then fails every request delivered new to that activation, not
  only the dense ones. What reaches a provider is bounded by the host's
  argument check for a conversation's call (top-level keys and their JSON
  types, one level deep) and by the 64 KiB arguments cap for a component's;
  neither bounds the inside of an array or object a tool declares or of a
  property it leaves untyped, and no size keyword of a tool's schema is
  enforced before the guest parses the request
  (`dense-request-arguments-outgrow-guest` in `TODO.md`).

  The `provides` interface's `pending` lets a provider ask whether a request
  id is pending for it. It learns nothing new: `complete` with an outcome the
  host refuses already answers `not-pending` or `invalid-outcome` by whether
  the id is pending, and leaves it pending.
- **What does not bound a component.** Over many activations a component can
  fill the store: each activation may write 64 MiB, and what it publishes
  lives as long as the channels' windows hold it. The store's budget is one
  pool for every producer, so one component, or one conversation attaching
  files, can drive it to `budget-exhausted` for all of them. What limits a
  component's rate is the per-sink publish budget and the windows' depths;
  what tells the operator is the post-activation warning that counts the
  component's budget refusals. A conversation's rate is limited by its send
  budget and rate. A tool call's blobs rest on the rows of the call — the
  request on `brenn:tools/<tool>` and on a provider's request inbox, and the
  result on the caller's inbox, a component's or an app's — each until the bus
  GC pass that follows the row leaving that channel's window, and a provided
  call's request also on its pending record until the call ends, so a caller fills the pool through the channels of the
  tools it calls, and a provider through its callers' inboxes; after a
  restart an app's result inbox holds blobs no conversation can name until its
  window turns over. A per-producer share of the budget is
  `blob-budget-per-component` in `TODO.md`.
- **A bounded shared resource.** The store is one pool for every producer,
  bounded by `max_blob_bytes` per blob and `blob_budget_bytes` in total, both
  charged on a blob's extent before any byte is written, so a sparse write
  far out pays for everything below it. Over either bound a write is refused;
  nothing is evicted and nothing waits. A blob stays charged until its file
  is unlinked, which bounds the disk a pending reap holds.
- **The id is an unguessable capability nobody outside the host can
  redeem.** 128 random bits, not derived from content. Redemption also
  requires that the blob still has a holder; an id whose holders are gone is
  refused even while its file awaits the reap. A conversation is shown each
  attachment's name, size and content type, never its id and never its
  bytes in its context (§7.5's reason applies). A component is shown ids in
  its envelope headers and can redeem none of them by id. No door redeems by
  id: a component names by handle, a conversation by (message id,
  attachment name), under the rule above, and a remote by session handle,
  obtained by (channel, message id, attachment name) or by its own upload.
- **The attachment name is the bound on producer text a conversation sees.**
  1 to 64 bytes of `[A-Za-z0-9._-]`, starting alphanumeric, refused at
  construction: no whitespace, no markup, no control characters.
- **The directory.** Created mode 0700 if absent; each blob file is created
  exclusively with mode 0600. At boot the store refuses to start on a
  directory entry it does not recognise as a blob file or its owner record,
  rather than sweeping something it did not create. The owner record, a
  mode-0600 file `owner` holding the database's store generation, ties the
  directory to one database: a store refuses a directory whose record names
  another database, or that holds blob files and no record, before it deletes
  anything, so a host pointed at another host's directory cannot sweep it
  even while that host is down and its lock is free.

### 7.7 Recurring automation jobs: the fire bound

The automation engine (`brenn-automation`) fires recurring jobs that an app's
LLM creates with the automation tools. The engine is a host cron loop, which
the project's rule against a scheduler subsystem excludes. It is kept for now
and is **not a sanctioned exception**: its replacement by schedules owned by
components is tracked as `scheduling-component-managed` in `TODO.md`, and the
bound below is one that replacement has to carry. What follows is the bound on
a component awaiting replacement, not a description of a settled part of
Brenn.

**Policies:**

- **What a fire is.** A clock tick that publishes the payload its job holds at
  that moment — a `send_message` to a `brenn:` channel or an `mqtt_publish` to
  `mqtt:<client>:<topic>`. The tick reacts to nothing. The payload, the
  schedule and whether the job is enabled are whatever the app's LLM last
  wrote with the automation tools, on any turn, with no human approval. It is
  published under the owner app as principal, and the app's
  grant and ACL are checked again at every fire, with the same body caps, MQTT
  admission and per-(app, channel) send rate as any publish of that app.
- **Why a fire is outside the impetus pool.** A conversation's impetus pool
  (its send budget) is the count of reactions it may make before a person
  interacts with it again; it exists so that machinery cannot answer machinery
  without end (`docs/chat-protocol.md` §7). The reaction is the writing of the
  job, and that is what the pool prices (next bullet). A tick that repeats what
  was written answers nothing, and a pool that only a person's attention
  refills would stop every unattended schedule. A fire therefore draws no
  conversation's send budget (`PublishOrigin::AutomationFire`).
- **What writing a job costs.** A priced job write is an `AutoCreate`, or an
  `AutoEdit` whose input gives `action` or `trigger` or sets `enabled` true;
  the rule reads the request, not the job, so enabling a job already enabled
  is priced too. Each draws one unit of the calling conversation's pool, is
  refused at an empty pool, and gets its unit back when the engine refuses
  the write. Renaming, disabling, listing and deleting are free, so stopping a
  job never needs a unit. One unit buys one payload and schedule, published
  again at every slot for as long as the job exists, up to the caps below,
  with no further unit — where a `BrennSend` buys one message. The residue:
  the moment a job is disabled or deleted is free and visible to whoever
  subscribes to its destination, so each job can be silenced once per priced
  write.
- **What bounds it instead.** Three caps the operator sets in the
  configuration's `automation` block: `max_jobs_per_app` (default 50),
  `max_fires_per_hour_per_job` (default 60) and `max_fires_per_day_per_app`
  (default 500, over a sliding 24 hours). The worst case at the defaults is
  **500 fires per app in any 24 hours**, each one publish of at most the
  payload caps that already apply (`max_body_bytes` for a `send_message`, the
  MQTT client's `outbound_payload_cap_bytes` for an `mqtt_publish`), to
  addresses the app's ACL covers at the moment of the fire. The per-app count
  is kept in its own table, apart from the jobs: no tool call, job edit,
  deletion, re-creation or restart raises it or refills it; time alone does. A
  fire that is refused inside its action — by the ACL, a removed MQTT client
  or the send rate — still counts.
- **Who writes the job set.** All four automation tools are tools whose
  PreToolUse leg is an unconditional allow, as `BrennSend`'s is: no human
  approves a job, and what the tools cause is bounded by the price of each job
  write ("What writing a job costs", above), by the engine's caps and by the
  app's grant and ACL, which the operator configures, not by an authorization
  under §7.3. An LLM, including one steered by text it read, can therefore
  cause at most the worst case above and the reports below, to destinations its
  app could already publish to, carrying payloads and schedules it paid one
  unit each to choose; with an empty pool it can stop its jobs and change
  nothing else about what they publish. It cannot make a fire carry impetus,
  and it cannot use fires to exceed what its app's ACL allows.
- **What still bounds a fire that wakes an LLM.** A `send_message` fire
  delivered into a conversation costs that receiving conversation one unit of
  its impetus pool for the turn it provokes, and whatever that turn sends
  draws the same pool. Fires cannot refill any pool.
- **What a fire's error reports cost.** A report is delivered into the owner
  app's own conversation (its singleton conversation, or the app's
  automation-events conversation) and draws no impetus. It buys no spawn: a
  sleeping conversation is not woken for it and receives it at its next
  spawn. A conversation with a live bridge takes it at once, as a turn the
  pool does not price. Reports are therefore bounded by the engine: a refusal
  by the per-app cap is reported **once per app in any 24 hours**, whatever
  the number of jobs held, and never disables a job; a failing fire is
  reported under `max_error_reports_per_hour_per_job` (default 3), and
  `consecutive_failures_to_disable` (default 5) consecutive failures disable
  the job, so a job whose fires all fail reports at most 5 times before it
  stops — 250 for an app at `max_jobs_per_app`. Re-enabling or re-creating a
  job is a priced job write, so a conversation with an empty pool cannot
  re-arm a disabled job from a report turn.

**What the reviewer verifies:** every fire passes the per-app cap before its
action and the cap's count survives job deletion and restart; a fire's
publish takes the owner app's grant, ACL and caps; nothing but the engine
constructs `PublishOrigin::AutomationFire`; a cap refusal reaches the
owner's conversation at most once per app per 24 hours; every tool path that
creates a job, sets its action or trigger, or enables it draws the calling
conversation's send budget and is refused at an empty pool; and nothing an LLM
reaches writes a job by another path.

---

## 8. Boundary B4/B5 — WASM Guests

WASM serves two roles and the security bar is set by the harder one. Out-of-tree
guests are untrusted, third-party, adversarial; in-tree guests are first-party
but sandboxed to contain their own bugs. **The reviewer applies the
untrusted-guest bar to everything.** A guarantee that holds only for a
well-behaved guest is not a security guarantee.

**Threats:** sandbox escape (reaching host capabilities the guest was not
granted); resource exhaustion (CPU, memory, wall-clock, call volume, storage)
including denial of service against the host or other guests; cross-component data
access; injection or amplification through guest-produced strings that reach host
logs/alerts; laundering external-origin content through a guest so it appears
internally-originated.

**Policies the host must uphold:**

- **Deny-by-default capability model.** A guest can reach a host capability *only*
  if the operator explicitly granted it. The enforcement must be structural and
  fail-closed (refuse to run a guest that requires an ungranted capability), not a
  warn-and-continue. A capability reachable without a grant, or a grant check that
  degrades instead of refusing, is a finding. For an instance a packaged
  arrangement stamped, the operator's explicit grant is the principal the stamp is
  under together with the ceiling written on it — a delegation the compiler proves
  attenuates from the operator's own text (§9b).
- **No ambient host access.** Guests get no implicit access to filesystem,
  network, clock, randomness, or environment. Every host-exposed function is a
  deliberate, granted capability. A newly exposed host function without a grant
  gate is a finding.
- **The accepted instruction surface is a host-stated closed allow-list.** Which
  core-wasm proposals a guest component may contain is part of the guest contract,
  not an inherited property of whatever the engine release happens to default to.
  `GUEST_ALLOWED_FEATURES` in `brenn-wasm/src/lib.rs` names every allowed proposal
  and `pin_guest_feature_envelope` installs it on every engine that compiles guest
  code; `brenn-wasm/tests/feature_envelope.rs` asserts both halves against the
  production processor engine — allowed proposals compile *and execute*, denied
  ones are refused with the proposal named — plus a denied-proposal spot check on
  the production replay engine, proving the pin is installed on that engine family
  too. Widening the list is a guest-contract change
  and follows the procedure recorded on the constant (producer named, execution
  cargo features enabled, test matrix moved, resource-bounding review, browser
  co-host verified, this section updated). An engine that compiles guest code
  without the pin, or a proposal admitted without that procedure, is a finding.
  The browser co-host is a deliberate asymmetry: it runs whatever the browser
  accepts and Brenn controls no envelope there. The backend envelope is Brenn's
  security boundary; the browser's sandbox is the browser's.
- **Every untrusted-guest execution is resource-bounded.** A guest that runs on
  untrusted or external input must be bounded in CPU, wall-clock, and memory so it
  cannot hang or starve the host or block other work. A path that runs an
  untrusted guest with no effective CPU/wall-clock bound — particularly one fed by
  external input — is a finding. (If a given guest world cannot yet be bounded, it
  must be restricted to operator-trusted, in-tree guests only; accepting an
  out-of-tree guest into an unbounded world is a finding.) A backend
  processor's CPU bound is fuel, by figures only the operator's text can raise
  for an instance, scaled by the envelopes an activation is
  handed, by the bytes of body on its new messages and on a provider's
  pending requests up to a fixed cap and, for an instance granted `blobs`, by
  the bytes of attachment on its new messages and its pending requests up to
  a fixed cap (§7.6, "What bounds one activation"); the
  epoch deadline bounds its wall clock whatever its fuel, except the time it
  is stopped in `calls.call`, which the deadline does not count.
- **Output volume is bounded.** Per-activation call budgets and payload-size
  limits must bound what a guest can emit, and guest-produced strings that reach
  host logs/alerts/diagnostics must be sanitized (length-bounded and made
  control-character-safe) so a guest cannot flood or corrupt host observability.
- **Per-component storage is isolated.** A guest's storage must be inaccessible to
  other components, and guest-supplied keys/namespaces must be handled as data
  (parameterized, never concatenated into query text), with bounds that prevent
  resource abuse. Transaction handling must be fail-safe: a failure that cannot be
  cleanly rolled back must escalate (up to host shutdown) rather than leave
  inconsistent state.
- **No trust laundering across the boundary.** Content a guest forwards from an
  external origin must not become indistinguishable from internally-originated
  content. Until provenance is carried across the boundary, **downstream consumers
  must not base any authorization decision on a message's claimed sender or type
  for any channel that admits guest-forwarded content.** A downstream
  authorization decision keyed on forgeable provenance is a finding.
- **Subscribe authorization is re-decided at the read.** A guest's
  `subscribe_acl` is not merely validated at boot: the activation read
  (`Messenger::load_activation_snapshot`) asks the same fail-closed predicate per
  input port, and a port whose policy no longer covers its channel is served an
  empty window and advanced over nothing — so a revocation takes effect without a
  restart, and a restoration serves the retained backlog rather than skipping it.
  The boot panic remains the primary structural check; the read gate is what
  keeps enforcement from resting on that check holding forever. A delivery path
  that reads a channel without consulting the predicate is a finding.
- **A guest built against the byte-carrying contract hands the host arbitrary
  bytes and a content type.** Under `brenn:processor@0.2.0` a publish, a
  deferred publish or edit, a sync call and a sync reply each carry a body of
  bytes with an optional content type, not a string. The host validates the
  content type's syntax and, for a text type, that the bytes are UTF-8, in one
  place (`MessageBody::from_parts`), before the body reaches any gate that
  spends; the size caps count raw bytes. The content type is the guest's
  assertion and is **never checked against the bytes**: it carries exactly the
  trust of the body it labels, and a downstream decision that treats it as
  verified is a finding. A non-text body is admitted only onto a channel
  declared `non_text`, and every reader that can only represent text — a 0.1.0
  component, on the backend or hosted on a surface page, an attach v4
  session — is refused at binding or at subscribe rather than at delivery (an attach v4 session's deferred view
  leaves out a non-text entry a v5 sibling session parked); a store write of a non-text body to a
  text-only channel panics as a host bug.

**What the reviewer verifies:** capabilities are deny-by-default and
structurally enforced; no ambient access exists; every engine that compiles guest
code pins the feature allow-list; the delivery read consults the
subscribe policy per port; every untrusted-guest execution is
CPU/wall-clock/memory bounded (or restricted to in-tree only); every WASM
consumer's activation rate is bounded by the per-component activation pacer (no
unpaced consumer path exists); output volume and guest strings are bounded and
sanitized; per-component storage is isolated and injection-safe; no downstream
authorization trusts forgeable provenance.

### 8.1 The webhook ingress edge

Everything under `/webhooks/` is one wildcard route, registered pre-auth and
matched for **every** method; which endpoint a request reaches is decided in the
handler, on the raw requested path. Three consequences the reviewer should hold
the code to:

- **An unknown mount is an unrecognized URL, whatever the method.** It answers
  `404` and records the `UnrecognizedUrl` security event — the fail2ban lane,
  log-only, no phone alert, since this prefix is reachable pre-auth and paging
  on scans would burn the alert budget. A method router would have answered a
  scanner's `GET` with axum's own `405` before the handler ran, and the signal
  for the one internet-facing pre-auth prefix would be gone.
- **A declared mount addressed with the wrong method is `405` and no security
  event.** That is an integration mistake, not reconnaissance, and banning a
  legitimate sender's address for it would be wrong.
- **The endpoint's `transport_ceiling_bytes` is the only body limit, and it is
  enforced while the body is read** — on the running total, so a request that
  lies about its `Content-Length` is cut at the ceiling rather than buffered
  whole. The route disables the router's global limit deliberately: an endpoint
  whose ceiling is above it must serve, and a per-endpoint ceiling that some
  outer layer silently overrode would be a limit nobody could reason about.
- **A body that is not UTF-8 is refused before authentication** — 400
  `{"error":"schema"}` and a `SchemaViolation` event — on an endpoint whose
  content type is a text type. An endpoint with a non-text type accepts any
  bytes, and authentication runs over them as received; its
  `transport_ceiling_bytes` may not exceed the bus's `max_blob_bytes`.

The endpoint table is swapped by a reload rather than rebuilt, so a request
holds the endpoint it resolved at arrival for its whole life: the scheme it was
verified against, the ceiling it was read under and the owner it is delivered to
are the entity's as of arrival. A retired mount is a `404` from the instant the
swap lands.

### 8.2 MQTT echo and republish loops

Brenn runs one MQTT session per `[[mqtt_client]]`, shared by both the publish
(egress) path and the ingress-delivery path. Because publisher and subscriber are
now the same MQTT client id, a publish to a topic that matches one of that
session's own subscribed bridge filters is delivered back to Brenn as an ingress
message — standard MQTT semantics (there is no `nolocal` suppression). This is
deliberate and does not create an unbounded loop:

- **LLM republish loop.** Each ingress→publish→ingress hop consumes the
  conversation's send budget (`SendBudget::Conversation`), and an ingress message
  only *wakes* the LLM when its subscription has `push_depth > 0`. The normal LLM
  MQTT mode is `push_depth == 0` (pull), which never wakes and so costs nothing.
- **WASM republish loop.** Bounded in code by the per-component activation pacer
  (`ActivationPacer`, `brenn-wasm-dispatch`). Every consumer activation —
  external wake, deadline wake, clamp self-renotify, and the mount activation — is
  admitted through a per-component token bucket over *activations* before its drain
  step: sustained rate is capped at one activation per `activation_min_period_ms`
  (default 1 s) after an `activation_burst` (default 60) burst. The gate **delays**
  activations, it never drops them — but "never drops" is a property of the *pacer*,
  not the composed system: while a consumer is paced, ingress continues and its
  bounded input channels still evict oldest rows past their retention limit
  (surfaced to the guest as `dropped`, unchanged from before pacing). Because
  pacing removes a consumer's ability to outrun a flood, a peer with publish
  rights to a subscribed filter can force such eviction of legitimate messages
  more readily than before; broker ACLs remain the write-side gate for that.
  Within each hop, egress is now bounded first by per-sink publish token buckets —
  one bucket per output port and per ACL-allowed MQTT client, so MQTT egress is
  covered too, not only the bus. Each bucket defaults to one token per new input
  envelope (amplification 1.0) plus a fill of 1.0, capacity 1.0 — i.e. roughly one
  publish per new envelope per sink, operator-tunable via `amplification` /
  `publish_per_activation` / `publish_capacity`, with `amplification < 1.0`
  attenuating below 1:1. The global per-activation quotas
  (`PROCESSOR_MAX_PUBLISHES_PER_ACTIVATION`,
  `PROCESSOR_MAX_PUBLISH_CALLS_PER_ACTIVATION`) remain as outer backstops behind
  the buckets, so a maximally-amplifying looping component's worst-case sustained
  pressure is `PROCESSOR_MAX_PUBLISHES_PER_ACTIVATION` publishes per period —
  bounded, and now conservative by default rather than only tunable downward. Echo fan-out does not defeat the limit: echoed rows
  batch into the *next* activation's snapshot (batched multi-port delivery), so N
  pending echoes cost one paced activation, not N. Throttle entry is
  **security-logged** (`WasmActivationThrottled`, component-attributed — no `ip`,
  never fail2ban-matched) and **phone-alerted** — the *first* throttle episode per
  process per slug pages; later episodes in the same process are security-log-only
  (the alert dedups for the process lifetime), so detection of a subsequent loop
  depends on reading the security log — so a triggered loop is *detected*, not just
  bounded. This pacing is per
  `[[wasm_consumer]]` and applies identically to in-tree and out-of-tree
  components; there is no opt-out (an operator who truly wants "unlimited" can
  author an extreme `activation_min_period_ms = 1` with a huge burst). **Residual,
  named honestly:** a loop that paces *itself* below the sustained rate is not
  throttled and never alerts — by design, it is indistinguishable from legitimate
  traffic; broker ACLs (the write-side authority — a component that cannot publish
  to its own input topics cannot loop) and operator review of config for
  input-filter/publish-matcher topic-space overlap remain the gates for that case,
  and the per-period cost is bounded regardless.
- **WASM status-port loop.** A component that names one of its own `io` ports
  as the status port of `mqtt-publish-tracked`, with a push depth on that
  binding, is woken by the statuses of its own publishes and may publish
  again. It is the WASM republish loop above through one more channel, and the
  same mechanisms bound it: the activation pacer; coalescing, which hands one
  activation at most the status binding's `push_depth` newest statuses as new;
  the per-client publish buckets, each seeded per activation from the same
  shared input grant; and the per-activation ceilings behind them. One
  property is new: a publish draws **two** statuses (`handed` and an outcome),
  so at the default amplification a component that republishes once per
  status grows each round instead of holding steady. The growth stops at the
  status binding's `push_depth` — at the default `amplification`,
  `publish_per_activation` and `publish_capacity`, at most `2 + push_depth`
  MQTT publishes per activation from the status port **to each client the
  component's ACL reaches**, so a component reaching K clients makes up to
  K × (2 + push_depth) and draws twice that many statuses; the whole loop
  never exceeds `PROCESSOR_MAX_PUBLISHES_PER_ACTIVATION` per activation, at no
  more than the pacer's rate — inside the worst case above. Raising a
  client's `publish_per_activation` or `publish_capacity` raises its share
  accordingly. Statuses
  draw no per-activation ceiling and no token of the port they arrive on: the
  host publishes them later, outside any activation, under
  `system:delivery-status`, drawing the status channel's send rate (shared by
  every sender naming the channel), so a flood of statuses is refused at the
  channel and reported to the operator, never queued. The operator's levers
  are on the status binding: `push_depth`, and `amplification`, where `0`
  makes a status wake the component without funding a publish beyond the
  bucket's fill.
- **Retained self-publish.** `retain=true` to a self-matched filter echoes now and
  re-delivers on every reconnect (`OnEverySubscribe`) — already true before
  unification, cross-session.

The write-side trust boundary is unchanged: broker ACLs remain the authority over
which topics a client may publish to and subscribe from. Inbound MQTT payloads are
untrusted (prompt-injection vector); the broker ACL, not `nolocal`, is what keeps a
client from injecting into topics it should not reach.

### 8.3 Component-to-component calls (the `calls` grant)

A component holding the `calls` grant can call the peer wired to one of its
declared `call` ports and read that peer's reply inline. The grant is
deny-by-default like every other: a component whose specification does not
require `calls` cannot reach the import at all, and a declared `call` port the
operator left unwired answers `unwired` rather than reaching anything. Who may
call whom is operator wiring — a `call` binding names one peer instance and one
port that peer declares `sync` — and the depth of any chain is bounded at
compile time, because a document whose `call` graph has a cycle is refused.

A call is charged against the caller's shared per-activation call ceiling
(`MAX_PUBLISH_CALLS_PER_ACTIVATION`, 512 — one counter over `ports.publish`,
`mqtt.mqtt-publish`, `mqtt.mqtt-publish-expiring`, `mqtt.mqtt-publish-tracked`
and `calls.call`) and its payload against the publish-body
cap; an oversize reply traps the callee. **What that bounds is how many peer
activations one activation raises, not what one of them costs.** A call is one
whole, uncoalesced activation of the peer under the peer's own ceilings —
unlike N publishes onto a channel, which coalesce into at most one wake of a
subscriber. Each peer's own ceilings bound what that peer then does, and the
acyclic graph bounds the depth.

Both substrate halves, and the residual each leaves:

- **Backend.** Every callee activation passes the callee's own activation pacer
  before it runs, on the same terms as any other activation: the pacer delays,
  it never refuses. The caller is stopped on its stack for the wait, and that
  wait is deliberately **not** charged against the caller's epoch deadline — a
  caller must not trap because its peer is slow. So one activation's fan-out
  costs about `call ceiling × pacing period` per level, plus one epoch per
  level, times the chain's depth: a caller that fans 512 calls at a peer paced
  to one activation per second after its burst waits on the order of minutes,
  uncharged. **Accepted risk, named:** for that whole time the caller holds one
  blocking-pool thread per chain level and its own serialized drain loop serves
  none of its bound inputs, whose bounded channels evict on exactly the terms
  §8.2 records for pacing; and the callee's single drain loop is the one running
  the fan-out, one paced admission at a time, so the callee's own bound inputs
  go unserved for the same duration. The cost is contained to the chain — the
  callee cannot be driven faster than its operator-set period, and the blocking
  pool holds one thread per level with the depth bounded — so no consumer
  outside the chain is reached. The operator's levers are the callee's pacer
  period and burst on one side and the `call` wiring on the other. The
  alternative, charging the wait to the caller's epoch, is rejected: it makes
  the outermost caller trap for somebody else's slowness.
- **Page.** There is no pacer and no epoch. A call runs the peer's activation
  nested inside the caller's, on the browser's main thread, so a chain's time is
  the sum of the chain's and is bounded by nothing but the browser's slow-script
  guard. That is the browser co-host asymmetry this section already records —
  a page component needs no grant at all to hold the main thread — and not a
  property of the `calls` grant.

`mqtt.mqtt-publish` (and `mqtt-publish-expiring` and `mqtt-publish-tracked`)
does not wait on the broker:
the call is admitted and buffered with the activation's other publishes, and
committed to the client's egress channel when the activation returns ok
(`docs/message-bus.md` §2.7.2). What bounds a component's MQTT output is the
shared per-activation call ceiling, the client's per-activation token bucket
(charged for each buffered publish; a refused call spends none of it, and the
call ceiling bounds the refusals one activation can raise), the per-activation
count of buffered publishes shared with `ports.publish`, and their total
payload bytes;
past any of them the call answers `quota-exceeded`. The token bucket is keyed
on the client the host parsed out of the `mqtt:<client>:<topic>` address — the
session the call reaches — not on the guest's `client` text, so a guest cannot
multiply it by respelling the address.

Cross-host calls do not exist: a call whose caller and callee are not placed
together is refused at compile time.

### 8.4 Component-provided tools (the `provides` grant)

A component class may declare `provide <tool>` statements; each becomes a
registry tool that agents, `brenn-tool` and other components call like any
other (`docs/config-dsl.md`, "Tool grants"). The component serves a call as an
ordinary activation on its reserved `tool-requests` port, and answers it
through `provides.complete`, or `blobs.complete` to answer with blobs. It may
act for the caller's user through `provides.call-async-for` or
`blobs.call-async-for`. A request and a result may carry attachments (§7.6).

**Trust decision: a provider decides nothing about its own authority.**
Admission happens before the provider sees a request. That covers the grant,
the ACL, the rate limit and the concurrency permit. A bus caller is admitted by
the tool executor; an agent or `brenn-tool` by the LLM path. The host mints the
pending id: 16 random bytes, never derived from the caller's call id. The host
also records the call's acting user on the host-side pending record. The
request body the provider receives carries the id, the tool and the arguments.
It carries no caller, no user and no reply address. A provider names no inbox,
no channel and no user. Its request inbox is minted by the host, subscribed by
the provider alone and published by the executor alone. It acts for a user
only through `call-async-for` on an id pending for it, and the executor stamps
that nested call with the user it reads from the pending record, never from a
body field.

**Policies:**

- **An id acts only while its caller waits.** A pending record lives exactly as
  long as its caller's wait, and no longer: completion, failure, expiry and a
  dropped waiter all remove it. `complete`, `call-async-for` and
  `open-request` on an id not pending for this component are refused
  (`not-pending`, `denied`, `not-pending`), and an id pending for another
  component is indistinguishable from an unknown one.
- **The acting user is read after admission.** The executor reads the user of a
  nested call from the pending record once, after the nested call's permit is
  acquired and immediately before it runs. A nested call whose record went away
  while it waited is refused and never runs.
- **The ceiling.** Every provided call is answered within 240 s of its
  admission, which covers the rate-limit and permit wait as well as the
  provider's work. A call parked behind busy permits past that deadline is
  answered `internal` with nothing published. A provider that does not complete
  in time is answered `internal`, and the first such expiry per tool raises an
  alert.
- **The result is bounded.** A completion's outcome text is capped at the WASM
  boundary, and its value, `ok` or error, is held to the async result budget. An
  error kind outside `denied`, `invalid_args` and `internal` is refused. A
  refused completion leaves the call pending, so the provider may answer again.

Limits, stated beside the guarantees:

- A provider's result is the caller's tool result and lands wherever tool
  results land: an agent's transcript and history, or a component's result
  inbox.
- The host cannot tell whether a provider acts for its caller's user, so every
  provided tool is taken to. A grant of one is refused on a `multiuser` agent
  and on an agent with no `container`, as `api-request`'s is, even for a
  provider that touches no credential.
- A request from a component calling on its own account carries no user. A
  nested call made for it is unstamped: it borrows the lent user and only
  reads, as the component's own calls do (§9f).
- A request delivered after its record is gone (restart, expiry) is served to a
  provider that then cannot act on it or complete it.
- A provider's reach to its requests' attachments is its pending requests. It
  opens one by pending id and attachment name (`blobs.open-request`); the id is
  checked against the pending table for the calling instance on every call,
  and the pending record holds the request's attachments until the call ends.
  Nothing wider is reachable: a request's attachments are what its caller
  handed it, and a provider that could already open them in the activation
  that delivered the request gains time, not blobs.
- A live request can be pushed out of a provider's request inbox unseen, when a
  later request expires or its caller abandons it before the provider runs. It
  is answered `internal` at its deadline and nothing runs for it. A drop on the
  inbox raises no alert of its own; the ceiling alert is the operator's signal.
- The acting user is read from the record when the nested call is admitted, so
  a nested *native* call already executing when the record goes away runs to
  completion under its own tool's timeouts. A nested call to a provided tool
  ends no later than the call it serves.
- Authority lent through a pending record never outlives the root call that
  lent it. A nested provided call, at any depth, is answered by the deadline of
  the call it serves. So every provided call in a chain is answered by the root
  call's deadline, including a chain through two components granted each
  other's tools. A nested native call already inside its tool when its record
  goes away runs to its own timeouts, as the item before says.
- A dropped or cancelled waiter leaves nothing pending: the record's lifetime
  is the waiter's.
- The executor's publish authority on `tool-requests/*` is the trusted
  substrate's wildcard.
- The executor's publishes onto a component's result inbox and a provider's
  request inbox run at a host-pinned rate, not the operator's
  `default_send_rate`. Each is already bounded upstream. A result is at most
  one per request the executor dequeues from a `brenn:tools/<tool>` channel,
  refused or run, so the caller's own send bucket on that channel bounds it.
  The per-grant limiter and the per-tool permits bound only what runs, and the
  executor answers refusals before either. A request is one per admitted call,
  which the caller's bucket, the limiter and the permit have all passed. The
  operator's rate governs the component's own publishes on `brenn:tools/<tool>`,
  which is where its call rate is decided. An executor publish the bus refuses
  anyway is a host bug and panics (result) or is answered `rate_limited`
  (request).

Component A serving user U may call provided tool T of component B through
`call-async-for`. The executor stamps U, B's call records U, and B's own nested
`api-request` acts as U (§9f). A provider granted an owner-bound tool (connect,
accounts, disconnect) is still refused at boot: stamping changes only the tools
that take an acting user when one is present.

**What the reviewer verifies:** admission happens before the provider sees a
request, on both the executor and the LLM path; the host mints the id and
stamps the user on the record; no request or result body names a user. Raise a
finding for any of these: a provider addressing an inbox or naming a user; a
nested call stamped from a body field rather than the pending record; a stamped
write admitted after the record is gone; a nested call admitted with a deadline
later than the call it serves; a substrate publish whose refusal drops a
completed call's answer.


---

## 9. Boundary B6 — Hosted-App Subprocesses

Hosted-app and version-control subprocesses are invoked by the backend with
inputs that may be CC- or browser-influenced.

**Threats:** command injection; option injection; path escape; resource
exhaustion via unbounded subprocess output; log corruption via subprocess output.

**Policies:**

- **No shell.** Subprocesses are invoked through an argument vector, never by
  building a shell command line with interpolated external input. Any sink that
  constructs a shell string from external input is a finding.
- **Static parameters stay static.** Working directory, container configuration,
  and any privileged invocation parameters come from operator config, not from CC
  or the browser.
- **Option/path injection is contained.** Externally-influenced positionals must
  be treated as data by the receiving program, and any path argument must be
  contained to its sanctioned scope. Where Brenn does not itself enforce
  containment, the receiving program must, and the reviewer must confirm that the
  guarantee actually lives somewhere — it cannot be assumed by both sides to be
  the other's job.
- **Output is bounded and sanitized.** Subprocess output is size-bounded and
  time-bounded, and is stripped of control characters before it reaches any log or
  security-signal field, so subprocess output cannot forge or split a
  security-event record.

**What the reviewer verifies:** no shell construction anywhere on this boundary;
privileged invocation parameters come only from operator config; option/path
injection is contained by someone and that someone is identified; subprocess
output is bounded and log-sanitized.

---

## 9a. Boundary B7 — Authenticated Remote Attacher → Backend

**Who:** a native daemon holding a `[[remote]]` bearer token, attached at
`/remote/{slug}/ws` and acting as the single principal `remote:<slug>`. The pod
bridge is the first one. It reaches the backend over the same attachment
transport the browser surface uses; everything below the route — the wire
contract, the session, the subscription and publish planes, the retention
machinery — is shared code, so this boundary is about the four things that are
*not*: authentication, authority lowering, session-cap posture, and deployment
coupling.

**Trust decision: mechanically identical to B1.** A hardened LAN daemon on
operator-controlled hardware is in practice *more* trustworthy than a browser —
no extensions, no tabs, no user pasting things into a console. That is a reason
to expect fewer violations from it, not a reason to check for fewer. Deny-by-
default grants, per-scheme ACLs, budgets, and protocol violations as
fail2ban-grade signal all apply unchanged, and will apply to an eventual peer
server too.

**Threats:** token theft or brute force; slug enumeration through differential
responses; reaching channels outside the operator's ACLs; unbounded
subscription or publish state from a principal whose grants are *prefixes*
rather than an enumerated set; log or security-event forgery through the
client-controlled path segment; resource exhaustion through concurrent sessions.

**Policies the backend must uphold:**

- **The credential is a file-backed bearer token, compared in constant time.**
  Each `[[remote]]` names a `token_file` loaded at boot through the
  mode-checked reader: missing, unreadable, empty, or group/world-accessible is
  a boot refusal, not a warning. Comparison is the crate's single constant-time
  helper, on every path.
- **Every authentication failure is one answer and one signal.** Unknown slug,
  missing header, malformed header, and wrong token all answer a byte-identical
  `401` and emit one `AuthFailure` carrying the client IP. The comparison runs
  even for an unknown slug, against a dummy credential, so every refusal walks
  the same code and no path skips the work — what that does and does not buy
  against timing is the accepted risk below. Unlike the cookie middleware — which ignores a
  *missing* cookie because browsers wander — a missing header here is logged: no
  legitimate anonymous traffic reaches `/remote/`. No redirect; daemons do not
  log in.
- **Authority is the operator's ACLs, re-derived per frame.** The profile
  answers every subscribe and publish from the resolved `[[remote]]` matchers,
  exhaustively by channel scheme, so a scheme with no remote vocabulary —
  `local:` most pointedly — is refused rather than defaulted. A remote publishes
  as itself only: a named attribution is a protocol violation.
- **Prefix grants are bounded by an explicit cap.** Because a remote's channels
  are minted at runtime, "how many subscriptions may one session hold" cannot be
  read off a config enumeration the way a surface's can; `max_subscriptions`
  answers it, and exceeding it is a violation.
- **No existence oracle outside the ACLs.** Within a granted matcher, a channel
  that does not exist answers `Unavailable` — the operator wrote the prefix, so
  disclosure inside it is authorized by construction. Outside it, "not yours"
  and "no such channel" are the same violation.
- **The client-controlled slug is sanitized before it reaches a record.** The
  path segment is attacker-chosen and lands in a security event; it goes through
  the same sanitizer every other client-derived log field does, so a probe
  cannot split or forge an event.
- **Session count is capped and answered without signal.** At `max_sessions`
  the route answers `503` with a warning and no security event: a remote at its
  cap is an operator's topology or a netsplit corpse awaiting the heartbeat
  watchdog, and banning the pod's IP for either turns a transient into an outage.
- **The route serves three wire versions and decodes once; v6 is strict, v4
  and v5 strict but for one gap.** It serves attach protocol v4 (every frame
  JSON text, bodies strings), v5 (the body-carrying frames binary: a
  big-endian `u32` header length, a strict JSON header with a
  `{len, content_type}` descriptor per body, then the raw bodies) and v6 (v5
  plus the blob transfer frames below), negotiated by the frozen `Hello`. v6
  refuses an unknown key in every frame; v4 and v5 accept an unknown key
  beside the tag of a field-less tagged variant — from a client, a
  `PublishBatch` deferred op `cancel` — without a violation, until
  `attach-tagged-unit-variant-strictness` in `TODO.md` is done. A frame
  malformed for the session's version is a violation with no fallback
  decoding: a binary message under v4, a text message of a binary kind or a
  binary message of a text kind under v5 and v6, a header whose lengths
  disagree with the bytes after it, a malformed content type, a text body
  that is not UTF-8. The decoder compares every peer-supplied length with the
  bytes that remain and never sums them, so no input makes it panic or wrap.
  The websocket read cap is set at the upgrade, before a version is agreed, to
  the largest frame cap among the served versions; after negotiation each
  frame is checked against its own version's cap (204 800 bytes for v5 and
  274 432 for v6 at the default body cap, against v4's 532 480), and a frame
  over it is the existing over-cap violation.
- **The transfer frames are strict and every number is a checked `u64`.** v6's
  blob frames are strict like the rest: an unknown field, `attachments` given
  as anything but a list, an attachment name outside the grammar, a
  `BlobWrite` or `BlobReadResult` whose `len` disagrees with its body section
  in either direction, a text `BlobWrite` or a binary `BlobRead` are
  violations. Offsets, lengths and sizes are `u64` from the peer, and every
  `offset + len` is a checked addition: overflow is `OutOfRange` for a read
  and a violation for a write, never a wrap or a panic.
- **Blob authority is the profile's, re-derived per frame.** A session has a
  blob door only on v6, with a profile that grants one and a host with a blob
  store; `Welcome.blobs` says so, and without it every blob frame and every
  publish with attachments is a violation. `BlobOpen` names an attachment by
  (channel, message id, attachment name), never by blob id, and is admitted
  only when the profile grants subscribe authority over the channel, asked at
  that open — outside it the same violation a `Subscribe` there is — and the
  message is inside the **channel's** window, not the remote's subscribe
  depth or ceiling. The tool substrate's channels are refused `ToolChannel`
  by the admission the conversation door shares (§7.6), logged at `warn` on a
  session's first. `BlobCreate` needs the door's `upload`, granted only to a
  remote with publish authority on some channel; a publish naming handles is
  judged by the existing publish authority for its channel. A surface session
  uses the same door, reaching the channels its surface's bindings name, with
  upload only where a `blobs`-granted instance has a declared wire output and
  attachments only under that instance on those outputs (§6.6).
- **What a stolen token now reaches.** On v6, the bytes of every attachment of
  every message in the window of every channel the remote may subscribe to,
  the tool channels excepted — where a v5 token reached their references
  only — and the ability to keep up to `max_bytes_held` (4 × `max_blob_bytes`)
  of the pool charged per session, by uploads or by holding opened attachments
  past their messages' eviction (the second is open to a subscribe-only
  remote), refused beyond that with a typed `BytesHeldLimit` on create and on
  open. The bound is on what the session holds: a blob a durable row named,
  once the session lets go of it, stays charged until the next reap, as it
  does for every holder (`docs/message-bus.md` §2.1.2a). A remote with publish
  authority is a producer against `blob_budget_bytes` as well (§7.6).
- **The session is the holder, and nothing survives a detach.** Handles are
  client-minted and attachment-scoped; the table holds every blob the session
  names and is dropped when the session ends, however it ends: an unsealed
  upload's bytes are deleted, holds are let go. A handle carries no
  attribution and outlives no attachment. The table is dropped before the
  session's place in the remote's session count is released, so a session that
  no longer counts against `max_sessions` holds no blob, and the per-session
  bound times `max_sessions` bounds what a remote's sessions hold at any
  moment. That closes the blob half only. The writer's queued frames — at most
  four read answers among them — are not blobs: an ended session's writer keeps
  them until they are written or its watchdog stops it, which can be after the
  slot is free. The number of ended sessions whose writers are still draining
  is not bounded — nothing counts them and the drain has no overall deadline —
  so the memory their queues pin is not bounded per remote
  (`attach-ended-session-drain-unbounded` in `TODO.md`).
- **A pipelined frame is answered, not punished.** A client may send a whole
  sequence — create, writes, seal, publish, close — without waiting, so every
  frame valid in the state its predecessors would leave is an answer or a
  no-op in the state a refused predecessor leaves; only states no refusal
  produces are violations. The table a reviewer checks a new blob frame
  against (a handle is absent, a writer, or held):

  | Frame | absent | writer | held |
  |---|---|---|---|
  | `BlobCreate`, `BlobOpen` | proceeds | violation | violation |
  | `BlobWrite` | dropped, counted; a violation on a door without upload | written | violation |
  | `BlobSeal` | answer `UnknownHandle`; a violation on a door without upload | answer `Ok` or `Incomplete` | violation |
  | `BlobRead` | answer `UnknownHandle` | answer `NotSealed` | read |
  | a publish naming it | answer `AttachmentNotHeld` | answer `AttachmentNotHeld` | published |
  | `BlobClose` | no-op, counted | bytes deleted | hold dropped |

  `NotRetained`, `NoSuchAttachment`, `ToolChannel` and `NotSealed` are answers
  and never fail2ban signal; a channel outside subscribe authority is a
  violation. Each per-session bound — 64 handles, `max_bytes_held`, four read
  answers in flight — is a typed answer advertised in `Welcome`, and a
  session's first refusal of each is logged at `warn`.
- **A remote's bytes and content types are its assertion.** A v5 remote
  publishes bodies of bytes with a content type; the type is validated for
  syntax and, for a text type, the bytes for UTF-8 (`MessageBody::from_parts`),
  and is **never checked against the bytes**, exactly as a guest's (§8). A
  non-text body is admitted only onto a channel declared `non_text`. Offered
  for a text-only channel, it is refused by the attach handler before the bus
  is asked, answered `TextOnlyChannel` with nothing stored: a conforming
  client's ordinary mistake (it cannot see the declaration), so not a
  violation and not fail2ban signal (on the surface route the same body is a
  violation; §6). On the remote route, offered for a channel the directory does
  not hold at that moment — deprovisioned, or mid-reload — it is answered as an
  absent channel is (`Failed` for a single publish, the entry dropped from a
  batch) and is never handed to the bus, whose own later read could find an
  entry the handler never checked. A refused single publish has already
  spent a connection-bucket token and a refused batch its send-budget draw, so
  a client looping on the mistake is metered like any other publisher. Each
  refusal is counted on the session's detach line, and the first on a
  connection is a warning naming the channel and the body's content type and
  size, never its bytes.

**Accepted risks:**

- **The token sits at rest on both hosts.** Mitigated by mode-checked `0600`
  files on each side and by the transport refusing to carry a credential over
  cleartext to a non-loopback host. Rotation is manual and coordinated: one
  operator, two files.
- **Token compromise equals full impersonation of that remote**, bounded by that
  remote's grants. There is no per-user grain inside a remote — one daemon, one
  principal — so the blast radius is exactly the ACLs the operator wrote.
- **mTLS is not used.** The reverse proxy terminates TLS, so client-certificate
  identity would arrive as trusted headers: more moving parts, no gain against
  this threat model.
- **The B1 accepted risks are inherited verbatim** by a second attacher on the
  same transport: the durable resume seq is the global message rowid (§6.1), the
  subscribe-op bucket is per-connection (§6.2), and durable publish writes are
  gated only by that per-connection bucket (§6.3).
- **An attacher holds resume cursors at rest.** The client libraries let an
  application save each channel's cursor and present it on a later attachment,
  after its own restart. The server's trust in a cursor is unchanged by where it
  was kept: it is unauthenticated, grants nothing, and the ACL is re-checked on
  every subscribe that presents one. A cursor names its channel's address in
  clear, so a stored one discloses that address to whoever reads the store, and
  nothing more than the remote's own grants already name. The §6.1 risk is
  unaffected: a stored durable cursor carries the same position a live one does.
  A cursor the server cannot honour — unreadable, minted for another channel, of
  an encoding version the running build does not read — is answered with a gap
  and the channel's current window and logged as a warning. It raises no
  security event and does not feed fail2ban: a cursor is unauthenticated and
  grants nothing, its encoding is public, and an honest attacher's own store is
  where a bad one comes from. The cost to the server is the replay a cursorless
  subscribe already gets, bounded by the same per-connection subscribe bucket.
- **Transfer frames are unmetered, and an unmetered `BlobOpen` on a durable
  channel contends for the host's one database lock.** `BlobWrite` and
  `BlobRead` are bounded in space (blob size, the pool, the session's handle
  and bytes-held bounds, the in-flight read window) and by the socket in time,
  with no rate: a camera at 15 frames a second of 300 KB is 4.5 MB/s of
  legitimate upload, so a default byte rate that admits it bounds nothing. A
  session can keep one 256 KiB disk operation in progress, continuously.
  `BlobOpen` on a `brenn:` channel runs its admission under the messenger's
  database lock — one lookup by message id and one count of the channel's
  newer retained rows; on an `ephemeral:` channel it takes only that ring's
  lock.
  - *What it enables:* a remote token, or a stolen one, looping
    `BlobOpen`/`BlobClose` over a durable channel it may subscribe to slows
    every durable publish and read on the host. Nothing but the session's
    open counter records the loop.
  - *Why it is bounded:* the lock grants in arrival order and a session
    handles one frame at a time, so each session has at most one admission
    waiting or running; another publisher waits behind at most one admission
    per looping session — two per remote at the default `max_sessions` —
    never indefinitely. One admission is an indexed lookup plus a count
    bounded by the channel's retained rows: sustained degradation, not a stall
    and not growth.
  - *Why it is accepted:* it is the exposure §6.5 accepts for another
    unmetered, database-reading frame family, on the same grounds — a
    household deployment whose remotes the operator admits — and an open's
    legitimate rate on a durable channel is whatever its publishers' rate is.
  - *What a later meter costs:* `BlobOpenOutcome` has no rate refusal and a
    conforming reader's open cannot be made a violation, so metering opens is
    a new wire version.
  - *Revisit trigger:* a remote outside the operator's trust, or an admission
    whose cost stops being bounded by the channel's window.

**What the reviewer verifies:** the token is file-backed, mode-checked, and
compared in constant time — the comparison is digest-based and fixed-width, so
neither a byte value nor a length class of a configured token is
timing-distinguishable, and an unknown slug is compared against an unmatchable
dummy digest for exactly the same work; every authentication failure is
indistinguishable to the caller and produces exactly one `AuthFailure`; the
profile's scheme match is exhaustive and denies by default; the subscription cap
is enforced; the slug is sanitized wherever it reaches a log or event; the cap
rejection emits no security event. For the blob door: every v6 frame decodes
strictly and every peer-supplied `offset + len` is a checked addition; the door
exists only where the version, the profile's grant and the store all allow it,
and `Welcome.blobs` agrees with the handlers; `BlobOpen` re-derives subscribe
authority from the profile at every open, admits by the channel's window and
refuses the tool channels through `Messenger::admit_retained_part`, and no blob
frame takes or returns a blob id; `BlobCreate` needs `upload`; each frame
behaves per the handle-state table above, so a pipelined frame behind a refusal
is an answer or a no-op; the handle bound and the bytes-held bound are checked
on both create and open — opens count their blob's size — and the read window
is held in the writer queue; the session's table is dropped at every kind of
session end, before its registry slot is released; and `BlobOpen` stays unmetered only under the accepted risk above.

---

## 9b. Boundary B8 — Packaged Module Text → Compiler

**Who:** the author of a component package or bundle, through the `.brenn` files
under every declared mount's `modules/` tree. Those files are the author's specifications and,
where the author ships assemblies, whole arrangements — surfaces, channels,
component instances, grants and ACL statements — that a deployment brings into
its own configuration with one `use` and one `new`.

**Trust decision: the author's text is untrusted for what it may *confer*.** It
is compiled together with the operator's document, so it is read at the trust
anchor, but the operator wrote none of it. The distinction the rest of this
document rests on — operator config is policy, not attack surface — does not
extend to text an out-of-tree author wrote and a pin bump can change without a
character moving in the operator's file.

**Threats:**

- **Authority injection.** An arrangement that confers more than the deployer
  consented to: capability words on the instances it stamps, surface attach
  grants, `acl` statements with free `prefix` matchers, a `grant` widening the
  deployer's own agent, durable channels at addresses of its choosing, bindings
  to the deployer's declared webhook and MQTT endpoints.
- **Namespace claims.** A durable address the deployer also declares (the
  existing duplicate-address refusal), or one the deployer does not — which is
  the arrangement's own channel and is consent the stamp already gave.
- **Parser robustness.** A document that panics the compiler is a boot refusal,
  which is the correct outcome under *better dead than wrong*. A document that
  compiles to something other than what it says is a finding.

**Policies the compiler must uphold:**

- **A packaged module declares no top-level entity and no principal.** The
  packaged-module discipline is what keeps an author's file from adding channels,
  surfaces, agents or authority declarations to the deployment at import; what an
  arrangement holds is the deployment's to give.
- **A stamp of a packaged assembly states what it accepts.** The deployer names a
  principal, writes a ceiling, or both, and the compiler proves that everything
  the arrangement confers — every word, every ACL entry, every `grant` it emits —
  attenuates from it. Nothing conferred beyond the ceiling, and nothing in the
  ceiling that confers nothing.
- **The chain bottoms out at the operator.** A principal's authority is written,
  not inherited from an ambient root, so every word and every reach entry a chain
  will ever delegate appears in the deployer's own text.
- **A binding to a deployment's broker is reach the stamp consents to.** An
  `out` port bound to an MQTT topic by a stamped instance, top-level or placed
  on a surface, confers publish reach on that client for the topic its
  template spells (each `{name}` level as `+`), and an `in` port bound to a
  filter confers subscribe reach on it; the stamp's ceiling must name each as
  a `topic_filter`. The same binding in the deployer's own text is its own
  authorization and needs no ceiling line.
- **Authority a bundle grows is authority the deployer re-consents to.** A pin
  bump that adds a grant word or an ACL statement to an arrangement turns the next
  config check into a refusal naming the new word and the stamp — before any host
  is touched.

**What the reviewer verifies:** a packaged assembly that can hold authority the
principal its stamp is under does not name is a finding. So is any path by which
packaged text reaches the deployment's authority without passing the ceiling
check — a new authority-bearing resolved entity that carries no stamp
attribution, a conferral the fold does not count, or a refusal that degrades to a
warning.

## 9c. Boundary B9 — Reload Requester → Running Configuration

**Who:** any principal holding `publish` on `brenn:config.reload`, plus anyone
who can send the process `SIGUSR1` — which, on a `systemctl --user` unit, is the
operator's own account and root.

**Trust decision: the request is a *trigger*, not an input.** Its body is never
read. What a reload applies is the document already on disk, compiled by the same
compiler under the same refusals a boot uses, with a further set of refusals
narrowing it to the changes the process can converge to (`docs/config-dsl.md`).
So the authority a holder of that ACL has is exactly the authority it would have
if it could restart the service with the same document — no more — and the
request channel's ACL is the whole of the gate.

**Threats:**

- **Applying a document nobody intended yet.** A half-synced config tree, a
  change staged for a maintenance window, a document that has not been checked.
  This is why the reload doors are the *only* things that apply a document:
  `SIGHUP` keeps its log-reopen-only meaning, and there is no file watcher and no
  poll. Nothing converges on a schedule nobody set.
- **Escalation through convergence.** A reload that left a consumer running
  authority the new document does not describe, or that kept a channel a fresh
  boot would not have, would be a running system no document describes. The
  refusal set exists for this: anything that cannot reach the state a fresh boot
  would have produced is refused whole, with the running system untouched.
- **Denial of service by request flooding.** Requests coalesce — the channel is
  a signal channel and the driver serializes — so N requests cost at most one
  further reload each time the driver goes idle. A reload that refuses mutates
  nothing.

**The mounts document is a second operator-owned input, and it is consent.**
What the host may resolve, load and serve is exactly what a declared mount
holds; nothing discovers a mount, so an attacker who can write a tree somewhere
on the host has gained nothing until an operator writes a line naming it. That
puts the mounts file in the same class as the unit: its path is on the command
line, it is owned by the operator, and nothing the process runs may write it.
A deployment that lets any principal write the mounts document has given that
principal the packaged-module and component authority of boundary B8 over any
tree it can also write, at the next reload rather than at the next bounce — the
same authorship exposure as below, with a wider blast radius.

**Who was allowed to write the file.** Nothing in *this* boundary says so: a
principal that can edit the deployment's root document can widen its own
ceiling, and reload turns that edit into a running change seconds later rather
than at the next bounce. The root document and the mounts document have no
authorship rule and are not getting one — they are the operator's text, and the
config tree's filesystem permissions are the whole answer for them. A deployment
that grants an agent `publish` on the request channel must grant it no write
access to either file.

What does exist now is a place such an agent may write whose contents the
compiler bounds: a **config-carrying mount** (B10). That is the answer to "the
assistant writes an automation and applies it" — not a loosening of this
paragraph.

The gap's reach grew with what a reload converges, and the shape is worth stating
plainly: such a principal can now widen any agent's authority, its own included
— grants, ACLs, tool grants, subscriptions, send budget — and change what that
agent's sessions *run with*, meaning its model, its MCP servers, its disabled
tools and its working directory, and have the running process pick all of it up
without a restart. It reaches the ingress edge too: such a principal can declare
a webhook endpoint or a broker client, point either at a `secret_file` or
`password_file` of its choosing, and have the process read those bytes and dial
that broker at the next reload. Nothing here is new in kind: the same principal could already
confer authority on itself by adding a consumer and a channel, and a restart
would have applied every one of these edits anyway. What changed is the latency
— the edit lands at the next reload and, for the spawn-shaped half, at each
session's next turn boundary — which is why the answer stays "grant the request
channel to no principal that can write the document".

**What the reviewer verifies:** any path by which the reload request's *content*
influences what is applied is a finding, as is any convergence outcome that is
not what a fresh boot of the same document would have produced. So is a refusal
that mutates anything.

---

## 9d. Boundary B10 — Mount Author → Running Configuration

**Who:** whoever can write a config-carrying mount's `config/` tree — in
practice, whoever can push to the repository a sync clones into it, or edit the
clone on the host. That is deliberately not the operator: the shape this
boundary exists for is an agent that authors its own automations.

**Trust decision: the author chooses the content; the ceiling chooses the
reach.** A config-carrying mount is declared `under` a `principal` the operator
writes in the deployment document, and the mount's whole `config/` tree is
compiled as one stamp under that principal's authority, with no default reach
of its own (`docs/config-dsl.md`, *Mounted documents*). Three inputs stay
outside every mount and stay the operator's: the root document, the mounts
document, and — where the author is a containerized agent — the container's
bind-mount set. Nothing the author can reach widens any of them.

**What the compiler bounds:**

- **Vocabulary.** A fragment declares channels, instantiates classes, stamps
  assemblies, links them, declares principals beneath its own ceiling, and
  places components on surfaces the deployment declared. It is
  refused an `agent`, a `surface`, a `remote`, a `webhook`, a `repo`, an
  `mqtt_client`, an `mcp_server`, a settings section, a `mount`, a component
  class, a channel tuning, and a top-level `grant` or `acl`. An assembly it
  stamps that places a surface or an agent in its body is refused at the `new`.
- **Placement.** A fragment may place components on the deployment's surfaces
  named in its ceiling's `surfaces` list and on no other; a ceiling with no
  `surfaces` line places on no page at all. It cannot mint a surface, so it
  chooses neither the slug — which is the URL and the participant identity —
  nor `allowed_users`, nor the attach `grants` and `acl` the server enforces
  for every `surface:<slug>#<instance>` principal. It cannot write the chrome:
  `chrome = true` in a fragment is refused at the attr, which is what keeps
  `page-dom` — the whole page document rather than a contained subtree — out of
  a mount's hands. A contributed binding is capped twice: by the ceiling's
  reach, and, where the surface writes an explicit `acl`, by that ACL, which the
  binding must be covered by exactly as a body instance's is.
- **Kind descriptions.** A fragment may declare the two description channels of
  a kind its own bundle ships. Their *content* is system-published from the
  kind's sidecars in the surface asset tree, so the declaration gives the author
  the channel's existence and depth and nothing else; two documents declaring
  one kind's pair is an address collision, and no document declaring it is a
  plan refusal.
- **Reach.** Every grant word, every binding and every channel the fragment
  declares must fit under the ceiling. Declaring a channel confers nothing: an
  address the ceiling reaches on neither plane is refused at the declaration, so
  the author cannot mint a namespace the operator did not write.
- **Fuel.** No instance the fragment declares is granted more fuel than the
  ceiling's `fuel` line allows, figure by figure, and a ceiling without one
  allows the standard. The cap is per instance: the number of instances is the
  author's.
- **Namespace.** Handles never cross an authority root. The fragment cannot name
  the deployment's entities, only its addresses, and only where the ceiling
  reaches them.
- **Identity.** Everything the fragment declares is handled under the mount's
  name, so no fragment can shadow or collide with the operator's handles or
  another fragment's.

**Threats:**

- **Escalation by authorship.** The author writes text the host runs. Bounded by
  the ceiling, and the ceiling is a line only the operator can edit. Widening it
  is a request the author makes to the operator, and the operator's `principal`
  and `mount … under` lines are what answer it — together, in one reload, since
  a ceiling nothing is under is refused as dead config.
- **Denial of change.** Accepted, and worth stating plainly: a config-carrying
  mount is a declared mount, so its author can refuse every subsequent reload —
  the operator's included — and every release and bundle install on the host, by
  emptying its `VERSION`, deleting its `config/` tree, or committing a fragment
  that does not compile. This is the first agent-writable directory inside the
  host's install gate. What is denied is the host's ability to *change*: the old
  document keeps running, a refused install stops nothing, and nothing outside
  the ceiling's reach is touched either way. The operator's lever is the mounts
  document and the root — removing the `mount` line and its ceiling in one
  reload — and both are outside the mount.
- **Exhausting the host's storage.** A standing decision, in four parts.
  - *What the rule bounds.* Under a ceiling, a channel declaration may not
    state an `unbounded` depth, a `send_rate` or a `sink`: those are the host's
    resource knobs, and a ceiling delegates addresses inside the operator's
    prefix and nothing more. So every fragment channel stays within the
    reaper's reach, publishes at the host's default rate and evicts to the
    host's default sink. That bounds the *rate* of growth, not the size: per
    channel, per publisher, the *permitted* growth between reaps is the default
    rate × `max_body_bytes` × the gap between reaps. The gap is
    `HOURLY_INTERVAL_SECS` in steady state and
    `BUS_GC_STAGGER_SECS + HOURLY_INTERVAL_SECS` for the first reap after boot
    (`bus_gc_loop`): at the shipped defaults, 30 bodies/s × 64 KiB over 1 h is
    about 6.6 GiB of transient rows, and over the 1 h 45 min post-boot gap
    about 11.5 GiB. These are permitted-load figures, not a measured filling
    time; a real publisher is far below them. The constants are named so that
    whoever changes the cadence finds this paragraph by grep.
  - *What it does not bound.* The size of one channel, and the aggregate. The
    residue a reap leaves is the standing depth × body size, and the standing
    depth is the author's count: the rule compares no depth values, so a large
    finite depth is reaped and deletes nothing, holding the store as an
    `unbounded` one would until the count is reached. The refusal of
    `unbounded` is a statement about who may opt a channel out of the reaper,
    not a size limit. Nor is there a limit across channels: a fragment may
    declare any number of channels and stamp any number of publishers, and no
    per-authority byte accounting exists in the messaging store. The SQLite
    file never shrinks (no `auto_vacuum`, no live `VACUUM`), and the reaper's
    first pass is 1 h 45 min after boot, hourly thereafter. Bounding either is
    a runtime accounting feature of a different order, not commissioned for a
    threat
    whose author is the operator's own assistant and whose live population is
    zero; if Brenn hosts fragments from untrusted authors, that is a new entry.
    This is the deliberate gap.
  - *What fires when the store fills.* Every statement on the insert path is
    an `expect`, so a full disk is a panic on the shared database. The global
    panic hook attempts synchronous Critical mail and queues an async Critical
    alert. That is failure-time notification, not a capacity warning, and the
    process may survive with the panicked task dead (`task-death-supervision`).
  - *The operator's lever.* The `mount … under` line and its `principal`,
    removed together in one reload, and a filesystem quota on the store's
    volume — a deployment fact the deploy record should carry, not something
    this repo provides.
- **Reading the host's channels.** A fragment reaches a deployment channel by
  address, never by handle, and only where the ceiling holds the matching reach.
  An operator who writes no reach has delegated no listening.

**The boundary this rule rests on is the author's filesystem reach.** The
compiler bounds what the *fragment* says; it says nothing about what else the
author can write. A containerized agent sees the container image, its home, and
its declared repo mounts, so its writable config surface is exactly the mounts
it was given. A **bare, non-containerized agent runs as the server's own user
with no filesystem restriction**, and for such an agent this rule bounds
nothing — it can edit the root document directly. So: an agent granted `publish`
on the reload channel is containerized, or it is trusted with the root. That is
a deployment posture, enforced by the operator's configuration rather than by
any code path.

**Reading the host through the compiler.** A fragment's files are the author's
bytes, and a `.brenn` file under `config/` can be a symbolic link to anything
the server's user reads — the operator's root document, a webhook `secret_file`,
a broker `password_file`. The compiler reports on whatever it is handed, on the
status channel the mount author already subscribes to, so following such a link
would make it a file oracle over the host and possibly a reader of secrets.
The loader refuses it: a mount's `config/` must be a directory of its own, and
every file read under it must canonicalize back inside it
(`brenn-dsl/src/resolve.rs`, `within`). The refusal names the path as written
and never what it resolved to, and containment is settled before existence is:
a link out of the tree is refused with one sentence whether or not its target is
there, so the *choice* of sentence is not a bit read off a host path either.

**What the reviewer verifies:** any path by which a fragment reaches authority
its mount's ceiling does not hold is a finding, as is any path by which the
compiler reads a `config/` tree of a mount the mounts document did not declare
`under` a principal, or reads any file a mount's `config/` tree does not itself
contain. So is any fragment vocabulary that lowers to an entity whose authority
is not spelled in ceiling words.

---

## 9e. Boundary B11 — Agent Container → Backend (Tool Socket)

**Who:** any process in a conversation's agent container — the agent's shell
commands, the scripts it writes, code from repositories it cloned, its
subagents. Everything there is CC-influenced, the B3 actor; the socket gives
that actor a path to the backend that does not run through CC's output stream
and so is never seen by a PreToolUse hook.

**Trust decision: identity is the mount, never a credential.** Each
conversation's backend owns one unix listener, in a directory under the
validated runtime directory, bind-mounted into that conversation's agent
container and into no other container. Whoever can connect *is* that
conversation; there is no token to steal or replay. A bare app has no container
and so no such boundary: any process of the server's uid can connect, which adds
nothing to what a bare CC can already do as that uid.

**Policies:**

- **One listener per conversation, mounted into that conversation's agent
  alone.** Hook containers, auto-pull containers and other conversations'
  containers get no socket. The per-conversation directory lives outside the
  app's home directory, which every container of the app shares.
- **Same identity, same executor.** Every call carries the conversation's own
  identity and runs the same executor, with the same argument validation, that
  the hook path runs for the same tool. No check the hook path makes may exist
  only in a hook arm.
- **Nothing the hook path would prompt for is reachable.** Only tools whose
  PreToolUse leg is an unconditional allow are callable; approval-gated and
  conversation-bound tools are refused by name. The socket is an
  observation-free path, so it may execute only what the hook path executes
  without asking — §7.3 is not bypassed because nothing that needs §7.3's
  authorization runs here.
- **Intake is bounded and refuses, never queues.** One request line per
  connection under a byte cap; a bounded time to send it; a bounded number of
  open requests per conversation, beyond which a connection is answered `busy`
  before any of its bytes are read. No waiting gate sits in front of any tool.
- **Raw bytes follow the request line for two ops, and stay bounded.** `save`
  answers a header line and then the blob's or body's bytes; `send_files`
  declares each file's size, is answered a go-ahead line only after every
  check that needs no byte — the tool's admission, the `BrennSend` argument
  checks, each forwarded name, each declaration, and a reservation of every
  file's declared size in the blob store — and then reads exactly the
  declared bytes. The request line keeps its byte cap and deadline; the byte
  phase has its own fixed deadline (300 s), after which the server ends the
  transfer; one send's files together are at most `max_blob_bytes`; a
  transfer holds its connection's permit until it ends, so the bound on open
  requests is a bound on open transfers. A transfer that ends early or hits
  the deadline is logged, not signalled: it is what a shell timeout killing
  the client looks like. The violations of the request line are signalled as
  for every op.
- **The server opens no path the conversation names.** `brenn-tool`, running
  in the conversation's environment as the conversation, opens and writes the
  files; only bytes cross the socket. For a bare app `brenn-tool` runs as the
  server's uid with no container, and this section claims no confinement of
  what it can open there.
- **The listener carries the container's label, never the server's widened
  policy.** Where the host confines containers with SELinux, the socket is
  created under the context configured on the container definition, so the
  confined container may connect to this one object. No host rule allows
  containers to `connectto` the server's own domain: agent containers share
  the host network namespace, and such a rule would open every
  abstract-namespace listener of that domain on the host to every container.
  The labelling context is cleared on the creating thread before it does
  anything else, so no other socket the server creates carries it.
- **Protocol violations are a security signal, sender-attributed.** A
  malformed, oversize or unterminated request is answered and recorded as a
  `ToolSocketViolation` event attributed by app and conversation, with the
  offending bytes sanitized and bounded before they reach the log. It is never
  fail2ban-matched (there is no IP); volume is the signal, as for malformed
  chat commands (§6.4).

**What the reviewer verifies:** any tool reachable through the socket that the
hook path would prompt for; any socket, or socket directory, mounted into a
container that is not the conversation's agent; any per-call policy (grant,
ACL, budget, rate, validation, publish-denial signal) applied on one origin and
not the other; any unbounded read on the socket; any proposal to allow
`container_t → unconfined_t connectto` (or the server's domain, whatever it
is), or to run agent containers with `label=disable`.

---

## 9f. Boundary B12 — Backend → Third-party API as the User or the Deployment

**Who:** an agent or a WASM component that asks the backend to call a
provider's API (a mailbox, a calendar) with a credential a user granted Brenn,
or a provider's API (weather, places) with an API key the operator gave the
deployment; and the provider itself on the way back, through the connect
redirect and in every answer.

**Trust decision: the credential is attached host-side and never enters the
container.** The caller names the request. The operator's grant bounds which
requests may be made. The backend picks the credential and attaches it. The
user whose credential is used is the conversation's owner, stamped by the
backend for the conversation. A caller never names it. A component has no
owner, so its credential is lent by the operator's own grant, which names the
user — unless the component is serving a provided-tool call whose caller had
a user (§8.4), in which case the executor stamps that user from the host's
pending record.
Tokens live in a vault the backend alone reads. No tool result, log line
or page carries a token.

**A deployment key is the operator's, not a user's.** An `api_key_provider`
holds one key for the whole deployment. The operator places it by hand in a
host file; the backend reads it at boot and at every reload and attaches it
host-side. It has
no owner, no account and no consent: every caller a grant admits sends the
same key, and its spend is the operator's. What Brenn guarantees for it is
exactly this: the key is sent only as a request header, to a configured
origin, by Brenn; redirects are not followed; Brenn never passes the key into
the container and never writes it to a diagnostic or security log line, a
transport error or reqwest's debug output (the header value is marked sensitive, and is
never-indexed under HPACK); a caller that sets the key's header,
`Authorization`, a transport header or `Cookie` is refused before anything is
sent. Two limits stand beside that guarantee:

- **Echo.** A provider that quotes request headers in its own error bodies
  would return the key in the tool result; Brenn does not inspect answers for
  it. The answer is kept as it is wherever Brenn keeps tool results: for an
  agent, the conversation's transcript in the log directory and the
  conversation's history in the database; for a component, the bus record of
  its `brenn:tool-results` inbox. The caller receives it unchanged, and a
  component that passes it to its `log` interface puts it in the diagnostic
  log as a guest log line.
- **Placement.** Keeping the key file outside agent-visible paths is the
  operator's responsibility; Brenn checks the file's mode and nothing else.

**A per-user key is a user's credential the operator placed.** An
`api_key_provider` may instead hold named accounts, each bound to a
registered user and holding that user's key in its own host file. The trust
decision above is unchanged: the backend picks the key by the stamped (or
lent) user, the caller names at most which of that user's accounts, by name,
and the grant's `user` and `account` keys bound the choice as on OAuth. A
caller can never reach another user's account: an account name that is not
one of the stamped user's is refused before anything is sent. Every guarantee
and limit stated for the deployment key — header-only, configured origins,
no redirects, never in the container or a log line, echo and placement — holds
for each account's file, and a caller with no user is admitted only to read.

**Policies:**

- **Vault placement.** The vault is a host directory owned by the server's
  user, mode `0700`, with credential files `0600`. It is disjoint, in both
  directions, from every agent-visible root the configuration declares:
  working directories, repo mounts, state directories, container homes, extra
  mounts and the sync directory. This is checked at boot and on every reload,
  and a vault that is not disjoint from those roots is refused. A container's
  `extra_args` reach podman unread, so a mount written there is not checked:
  host mounts belong in `extra_mounts`, where the check sees them.
- **Key placement.** A deployment key is a host file of mode `0600` or
  tighter, outside the vault, read at boot and at every reload and never
  written to the diagnostic or security log. Unlike the vault, its location
  is not checked against the agent-visible roots; the operator places it
  outside them.
- **Only container apps.** An app with no container runs its agent as the
  server's user, which could read the vault, so it is refused every
  credential-bearing grant. A `multiuser` app is refused too: whoever types in a
  shared conversation need not be its owner, and the owner's credential would
  act for them. The rule holds for a grant naming only key providers: a bare
  agent could read the key file as it could the vault.
- **No owner, no owner-bound tool.** A WASM component is never granted the tools
  that connect, list or disconnect an owner's accounts, because there is no
  owner to act for.
- **Unstamped component calls are read-only.** A component's credentialed
  request that carries no acting user is admitted for the reading methods `GET`
  and `HEAD` only; `PROPFIND` and `REPORT` are not among them. Such
  a call can be re-run from its channel window, and a re-run write (a second
  draft, a second event) is the wrong thing. So a lent credential does not
  write. The same holds for an unstamped call on a key provider: no user is
  lent, but a re-run write is as wrong with the deployment's key, so only
  reading methods are admitted.
- **A stamped component call is its user's call.** A call the executor stamped
  from a pending provided-tool call (§8.4) uses that user's credential, or the
  key, and may write within its clause; the lent user is not consulted. Neither
  kind of call is deduplicated. A re-run of a *stamped* request is harmless for
  a different reason: the pending id it serves is gone once its call completes,
  expires or is lost to a restart, so the re-run is refused before it reaches
  this tool. Deduplicating writes in general is still open
  (`tool-registry-idempotency-dedupe`).
- **The caller cannot touch the credential or the transport.** `Authorization`,
  `Cookie`, `Host` and the framing headers are refused from the caller.
  `Destination` is the caller's to name, as a path, and Brenn's to write: the
  header sent is the one Brenn builds, and a `Destination` Brenn did not build
  is never sent, on any method. A body from an attachment (`body_attachment`)
  changes none of this: the caller's `headers` are checked exactly as without
  one, the blob's content type reaches only `Content-Type` and only when the
  caller set none, built as a header value and refused if it is not one, and
  `Content-Length` is the blob's size, set by the transport. A blob cannot set
  `Authorization`, a transport header or a key's header.
- **Reserved injection name.** The key's header is Brenn's. A caller header of
  that name, in any case, is refused on a key-provider call before anything is
  sent. Boot and reload refuse `Destination` as a key's header, so the key
  never replaces the destination Brenn builds.
- **No redirect is followed.** A 3xx is returned to the caller, so the
  credential never goes to a `Location` the provider or an attacker chose.
- **Exact destination.** The host must be one of the provider's configured
  origins, matched exactly. Every credentialed URL is `https`; plain `http` is
  allowed only on loopback, for tests. The path is matched as a
  segment template on segments decoded exactly once. A trailing `/` is part of
  the path: matched, and sent as written. A path ending in `/` is admitted only
  by a template that ends in `/`, never by `*` or by a clause naming no
  `path`, so no clause written before a slashed path could be sent admits one.
  Brenn does not treat `/a` and `/a/` as one path; whether they name one
  resource is the server's. Traversal, an encoded separator and double
  encoding are refused before matching. The URL sent is built from the matched
  segments and the trailing `/`, so the bytes on the wire are the bytes that
  were authorized. A template whose last segment is `**` admits every path
  beneath its prefix with the same trailing-slash kind, and not the prefix
  itself; it is the only template that admits more than a fixed number of
  segments.
- **A clause bounds the request line, not what the request asks.**
    - A clause is matched against the method, the host and the path of the
      request, on `COPY` and `MOVE` against the second target as well, and
      against nothing else in its headers or body. What the body asks
      of the resource at that path is bounded by the credential and by the
      provider, not by the grant. This holds for every method and is not new:
      a `POST` to a JSON API endpoint names in its body whichever of the
      account's data the credential reaches. A body from a blob is as
      unbounded by the clause as any body, and larger: a caller can name as a
      body only a blob it could already read (a component by handle, a
      conversation by a name `admit_conversation_name` admits), and sending
      those bytes to an admitted request line is what `body_base64` already
      allowed, without its 48 KiB ceiling.
    - The DAV instances, named because a DAV `path` looks like a boundary
      between single resources and is not one. A `path` template is matched
      segment for segment against the request URI, and it confines a request
      to the resource at that URI and, when that resource is a collection, to
      everything beneath it — never to less. A collection's URL ends in `/`
      and is admitted only by a template that carries the slash; a server that
      also answers the slashless path as the collection (RFC 4918 section 5.2
      allows it) lets a slashless template reach it. `GET`, `HEAD` and `PUT`
      act on the resource at the request URI alone. A `DELETE` of a collection
      removes every member beneath it (RFC 4918 section 9.6.1: it acts as if
      `Depth: infinity` were given). `MKCOL` creates the collection at the
      request URI alone (RFC 4918 section 9.3). A `COPY` of a collection
      copies everything beneath it unless it carries `Depth: 0` (RFC 4918
      section 9.8.3), and a `MOVE` of a collection always moves everything
      beneath it (RFC 4918 section 9.9.2). A `COPY` or `MOVE` onto an existing
      resource replaces it, and for a collection everything beneath it,
      unless the request carries `Overwrite: F`; an absent `Overwrite` is `T`
      (RFC 4918 sections 9.8.4, 9.9.3 and 10.6). A `PROPFIND` on a collection returns
      its members unless it carries `Depth: 0` (RFC 4918 section 9.1: an
      absent `Depth` is treated as `infinity`), though the template admitted
      none of the members' own paths. A `REPORT` may return data from outside
      that subtree: `expand-property` (RFC 3253 section 3.8) returns properties
      of whatever resources the target's href-valued properties point at, and
      a principal search with `apply-to-principal-collection-set` (RFC 3744
      section 9.4) searches the server's principal collections in place of the
      target.
    - The consequence for an operator, in two parts. A `path` template does
      not separate the members of an admitted collection from one another, for
      reading (`PROPFIND`) or for deletion (`DELETE`): a clause that admits a
      collection's path to either method admits the whole subtree to it, so
      such a clause names a collection only where the whole subtree is meant.
      The same holds for `COPY` and `MOVE`: a clause that admits a
      collection's path admits its whole subtree as a source, and as a thing
      to be replaced when it is the destination. A clause's `path` does not
      tell a source from a destination: a grant cannot say "may be moved out
      of here but not into here". A `**` clause hands its method the whole
      subtree beneath the prefix by name, so a `**` clause on `DELETE`,
      `MOVE`, `COPY` or `PUT` is a grant of everything there that the
      credential can change.
      And a `path` template on `REPORT` is not a confidentiality boundary
      between resources one credential reaches on one host. There the boundary
      is the credential; data that must stay apart is put behind separate
      credentials (a second provider, or an account whose key the provider
      itself scopes).
    - `COPY` and `MOVE` carry a second target, in the `Destination` header
      (RFC 4918 section 10.3). The caller names it as an absolute path; it is
      on the request's origin by construction, decoded and refused as the
      request path is, admitted only by a clause for the same method,
      provider, user, account and host, and sent as the absolute URI Brenn
      builds from the matched segments. A second target on another host,
      another of the provider's own hosts included, cannot be sent, though
      RFC 4918 allows a copy or move across servers. No other header is
      matched: the `If` header (RFC 4918 section 10.4) may name resources,
      as conditions and not as targets.
- **Bounded results, inline and by attachment.** An inline response is cut to
  the provider's `max_response_bytes`, and then to what the tool result can
  carry, on every caller path. A response asked for with `response_attachment`
  is not bounded by `max_response_bytes`: a 2xx body is written whole into a
  blob up to `max_blob_bytes`, refused typed above it, and never cut (§7.6). A
  non-2xx answer is inline and cut as before. That an answer may be written
  into a blob is a second question beside the clause, answered by the caller's
  kind: a conversation always, a component only when its instance is granted
  `blobs`. The clause — provider, user, account, method, host, path — remains
  the whole question of which request a caller may make. What the attachment
  form adds is quantity, and one quality: a conversation can move a file
  between a provider's API and the bus without its bytes entering the model's
  context.
- **The redirect back is provider-authored data carried by a B1 browser.** The
  provider composes the query string of the callback, and its vocabulary is not
  Brenn's to allowlist. Unknown parameters are ignored and raise no event: a
  provider adding a parameter must never feed fail2ban against the user's own
  IP. Only the values Brenn minted (`state`) or relies on (`code`, `error`) are
  checked strictly. A missing, duplicated or malformed one is a B1 schema
  violation, since no provider echoes a `state` it was not given. A flow
  completes only for the user who started it, once, within a short lifetime. A
  different signed-in user is an authentication failure.
- **Login return is same-origin and narrow.** The path a login returns to is a
  same-origin path under a few fixed prefixes, bounded in length, with no
  fragment. Anything else is a schema violation and is ignored.
- **No login from another site.** The callback stores a credential under
  whichever Brenn user the browser's session names, so a page that could sign
  the browser into another user's session would send the next consent to that
  user's vault. A form post that mints a session (login, registration) is
  refused, with a schema violation, when the browser marks it as sent from
  another site (`Sec-Fetch-Site` other than `same-origin` or `none`), or, from
  a browser without fetch metadata, when its `Origin` is not the host it was
  sent to. The "Connected" page names the Brenn user the credential was
  stored under.

**What the reviewer verifies:** any token in a tool result, log line, page or
container-visible path; any route by which a caller names the user whose
credential is used; a credential-bearing grant admitted on a bare or
`multiuser` app, or an owner-bound one on a component; a write through a
lent credential or by any unstamped component call; a stamped write admitted
after its pending record is gone; a caller-supplied `Authorization` or transport header; a
redirect followed with the credential; a destination matched by prefix,
or a path sent other than the one matched; a vault location an agent can
reach; a session-minting form post admitted from another site; an unknown
callback parameter treated as a violation, or a missing `state` treated as
anything else. For a deployment key: the key in no diagnostic or security
log line, no transport error and no container path Brenn writes; the key sent
as a header only, to a configured origin, with redirects not followed; a
caller setting the key's header refused; the key file's mode `0600` or
tighter; that this text claims neither a key-free tool result, a key-free log
directory, nor a placement check as an absolute; and that
no text the feature ships — reference, changelog, operator guide, posture,
module doc — states an absolute about an agent's view of the key.

### 9f.1 `one-click-unsubscribe` — no credential, an address the caller names

`one-click-unsubscribe` is B12's outward direction without a credential: the
caller names the whole URL, and the backend sends the RFC 8058 one-click
request to it. Its use is a mail component acting on a message's own
`List-Unsubscribe` header, so the address is normally a third party's choice,
passed on by the caller. It reaches the host machine's network egress (§3).

**What the backend guarantees, whoever calls:**

- The caller is a WASM component. A call from any other caller, an agent
  holding the grant included, is refused `denied` before anything else in
  the tool, whatever the permission mode. The call has already been
  admitted, so it counts against the grant's rate limit.
- The request is one `POST` of the fixed body `List-Unsubscribe=One-Click`,
  `Content-Type: application/x-www-form-urlencoded` and a fixed `User-Agent`.
  No credential, no cookie, nothing from the caller but the URL.
- The URL is `https`, at most 2,048 bytes, with a host, no user info and no
  port other than 443. Anything else is refused `invalid_args`.
- The destination is public. An IP-literal host in a special-purpose range,
  a name that never denotes a public host (a single label, or `localhost`,
  `local`, `home.arpa`, `internal`, `lan`, `corp`, `intranet`, `private`,
  `localdomain` or a name under one; the push endpoint validator refuses the
  same names, through the same predicate) and a name that resolves only to
  special-purpose addresses are refused `denied`
  before anything is sent. A name with a public address is dialled at its
  public addresses only, pinned for the call, so the address checked is the
  address dialled; no proxy is used.
- No redirect is followed and the response body is not read: the answer is
  the status, or `unreachable` when no response came within 30 seconds, each
  with the host as the backend parsed and dialled it, so a caller reports
  the destination the request went to rather than its own reading of the
  URL.
- A call with no acting user is refused, as `api-request` lets such a caller
  only read.
- The log line names the caller, the acting user, the host and the status,
  and for `unreachable` the cause (resolution, connection, TLS or timeout),
  never the path or the query: they identify the recipient.

**What it does not guarantee: where the URL came from.** The backend knows
nothing of mail; a component that says it read the URL from a message's header
is trusted on that. A deployer who grants the tool to an instance trusts that
component with the choice of URL. The URL is also a channel out: a grantee can
put what it knows in it, at the grant's `rate_limit`. Nothing bounds the
content. A component's call has no approval step, so the grant is its
authorization.

**A refused destination is surfaced.** Each refusal writes one
`security_event = true`, `event_type = ssrf_attempt` line attributed to the
caller, with no `ip` field (there is no peer for fail2ban to ban), and raises
a `Warning` phone alert (`signal_refused_destination`). It fires on every
refused call, bounded by the grant's `rate_limit` and the alert dispatcher's
own limit. It names the host and nothing else of the URL. Its text names the
caller as the caller and says the host came in the caller's argument, which
is often a third party's choice: a refusal is a hostile or broken link in a
message more often than a hostile component. A name that does not resolve is
`unreachable` and raises nothing.

A finding here: a request that carries anything the caller chose beyond the
URL; a redirect followed; a dial to an address that was not checked; a
special-purpose destination reached; a path or a query in a log line or an
alert; a refused destination that raises no alert; the tool executing for a
caller that is not a component.

---

## 10. Rendering / XSS Boundary

The server renders untrusted content (CC-authored and artifact text) into markup
the browser displays. This server-side rendering path is *the* XSS trust boundary;
the browser does no sanitization and must not be relied on to.

**Policies:**

- **Raw HTML never passes through.** The renderer must strip embedded raw HTML
  from untrusted source content. Re-enabling raw HTML passthrough is a critical
  finding.
- **All rendered text is escaped.** Body text, code, and any interpolated
  user/CC/guest value reaching markup must be escaped. A rendering path that emits
  an unescaped externally-influenced value is a finding.
- **Dangerous link schemes are neutralized.** Links carrying executable or
  otherwise dangerous schemes (e.g. `javascript:`) must not survive rendering into
  an active form. Where a content-security policy is relied upon as the mitigation
  for a residual scheme risk, its sufficiency must be a conscious, reviewed
  decision rather than an accident.
- **Defense in depth at the policy layer.** A content-security policy should
  constrain script sources and the most dangerous sinks. Treat missing
  hardening directives as defense-in-depth gaps to weigh, given that the primary
  guard (raw-HTML stripping + escaping) is what actually stops injection.

**Why this matters even though CC is "ours":** CC is semi-trusted (§7). A
compromised or manipulated tool server can feed CC content that attempts HTML or
script injection. The rendering boundary is the standing defense, which is why CC-
and artifact-derived markup is treated as untrusted regardless of CC's
provenance.

**What the reviewer verifies:** raw HTML is stripped; every rendered value is
escaped at its source; dangerous link schemes do not survive into active markup;
the CSP's role as a backstop is deliberate and adequate for the residual cases.

**Surface components rendering markdown browser-side.** A surface component may
render publisher-supplied markdown in the browser, but **by DOM-API construction
only**: pulldown-cmark events are turned into DOM nodes via `createElement` (a
fixed, safe tag set) and `createTextNode` — no HTML string is ever produced, no
`innerHTML` is used, raw HTML events (`Html`/`InlineHtml`) are dropped at the
parser, and **no anchor element is ever created** (links degrade to their child
text). This is strictly stronger than escape-then-`innerHTML`, because
nothing ever parses untrusted text as markup — injection is impossible by
construction. Because no navigation affordance exists at all, the §12
dangerous-scheme question is moot for this path. This does **not** relax the
rule above: there is still no browser sanitizer, because there is still no
untrusted-HTML parse. The `'wasm-unsafe-eval'` analysis (§10.1) is unaffected —
no new CSP relaxation and no external fetch (images create no element and load
nothing).

**The `dom` capability's element vocabulary.** A page-hosted component reaches
the DOM through the `brenn:processor/dom` imports, and that reach is confined
twice over. *Which elements* it may touch is the per-instance handle table:
every handle derives from its own host element or its own `create-element`, and
a handle another instance minted names nothing. *What it may build* is an
allow-list, in the same construction-not-sanitization shape as the markdown path
above: a fixed set of tags and a fixed set of attribute names (plus the `data-`
and `aria-` prefixes), matched exactly, everything else a trap. No attribute
value is parsed, because no admitted name can carry a URL or an event handler;
the one value rule is `tabindex`'s, below. The admission rule for a new entry
is that on every allowed tag it causes no script execution, no navigation, no
resource fetch, and no effect outside the instance's subtree — which excludes
`script`, `iframe`, `object`, `embed`, `template`, `meta`, `base`, `style`,
`link`, `form`, `a`, every `on*` attribute and the element id, without
enumerating them. `tabindex` passes it only with the value `0` or `-1`, matched
exactly, and any other value traps: those two affect only whether the element
it is on can take focus and whether it takes its document-order place in the
keyboard sequence, which a `button` or `input` the component creates already
does. A positive value would move the element ahead of every other focusable
element on the page, chrome's included, which is an effect outside the
subtree. The user's own tap is what focuses it, and there is deliberately no
`focus()` import, because moving focus programmatically takes it from whatever
had it — an effect outside the subtree. Reaching outside one's own subtree at
all is a second capability, `page-dom`, which exactly one
instance per surface — its chrome — holds. This remains containment, not a
security boundary: the backend is the boundary, and it is unchanged. The
kernel's `contain: paint` on each instance's wrapper confines that instance's
painting only where the shell gives the wrapper a box; brenn's `Chrome` gives
every wrapper it places one.

**A kind's stylesheet is outside that containment.** A kind may ship one
stylesheet, which every page placing it links in its head as an ordinary
document-level sheet, same-origin under `style-src 'self'`. Nothing scopes,
rewrites or validates its rules. Inside the kind's own subtree that is
authority its wasm already holds through `set-style-property`; outside it the
reach is new — a mounted bundle's sheet can restyle the shell, another kind, or
hide the connection banner, which a kind's inline writes cannot reach without
`page-dom`. Mounting a bundle whose kinds ship sheets is the operator's consent
to that, on every page any document places those kinds. A kind installed by a
config-carrying mount (one with an `under` clause) is the exception: its sheet
is staged, recorded and served but linked by no page, because such a mount may
not ship a re-skin, and the asset scan logs a warning for each such sheet on
every scan. The exception follows the mount that installs the kind, not the
document that places it. A config-carrying mount's fragment that places a kind
another mount installs — brenn's own or a bundle's — on a page it extends links
that kind's sheet there, as any placement does. Such a mount therefore cannot
bring a sheet of its own onto a page, but can bring onto the pages it extends
any sheet the operator consented to by mounting the bundle that ships it. A
sheet can fetch nothing from another origin: the page CSP's `default-src
'self'` and `img-src 'self' blob:` block a cross-origin `@import` or `url()`.

**A skin's sheet is outside it too.** A skin package's sheet is document-level
and unconfined, like a kind's, and sits in a cascade layer that every kind's
sheet outranks unless the skin declares `!important`. It reaches a page only
where the deployment's own `surface` block names it in `skin`, which a fragment
cannot write, so the deployment's choice of skin is the consent the
config-carrying exception above finds missing for a kind's sheet. A
config-carrying mount may therefore ship a skin, and it is offered like any
other mount's. Staging refuses a skin whose sheet names anything by `url()`
that is not one of its own staged files, or pulls in another sheet by
`@import`.

### 10.1 `'wasm-unsafe-eval'` on surface documents

The strict Content-Security-Policy pins `script-src 'self'` site-wide. Surface
HTML documents (`GET /surface/{slug}`) carry one relaxation:
`script-src 'self' 'wasm-unsafe-eval'`. Every other response — legacy app
pages, login, static assets, the `/surface-static/` module tree — keeps the
strict policy byte-for-byte.

**What the keyword permits.** `'wasm-unsafe-eval'` unlocks *all* WebAssembly
compilation APIs at once: not only the streaming forms
(`WebAssembly.compileStreaming` / `instantiateStreaming`, whose fetched
`Response` is still origin-constrained by `connect-src`), but equally the
non-streaming forms — `WebAssembly.compile(bytes)`,
`WebAssembly.instantiate(bytes)`, `new WebAssembly.Module(bytes)` — which take
arbitrary `BufferSource`s that **no** CSP directive origin-constrains. The
bytes may come from anywhere page JS can already reach (a WS envelope, pasted
text, base64 in any content channel). The keyword is therefore **not** a
"same-origin wasm bytes only" guarantee — that framing is false.

**Why it exists.** Every shipped major engine (Chrome ≥97, Firefox ≥102,
Safari ≥16) refuses *all* wasm compilation under `script-src 'self'` without
`'wasm-unsafe-eval'` (or the broader `'unsafe-eval'`), including
`instantiateStreaming` of a same-origin response; no shipped CSP mechanism
allows origin-gated wasm compilation. The surface shell and every component are
wasm modules (wasm-bindgen `--target web`, `fetch` +
`instantiateStreaming` with a non-streaming `instantiate(bytes)` fallback), and
the shell is DOM-bound by design, so moving compilation into a worker with its
own CSP is not viable. Dropping the keyword means surfaces cannot run at all.

**The bounding argument.** The risk is bounded not by any origin restriction on
the bytes but by two facts: (a) invoking any `WebAssembly.*` API requires
pre-existing arbitrary JS execution, which the rest of the policy
(`script-src 'self'`, no `unsafe-inline`, no `unsafe-eval`) already denies to
injection-class attackers — unlike `'unsafe-eval'`, it creates no new
string→code primitive; and (b) a wasm module's capabilities are strictly a
subset of the instantiating JS's — it touches the outside world only through
imports that JS supplies.

**Scope and mechanism.** The relaxation is confined to surface documents
because only they benefit; legacy pages would otherwise carry a bytes→code
capability they never use, against deny-by-default posture. The strict policy
is the unconditional default: the `surface_page` handler stamps a response
*extension* marker (never a header, so it cannot leak to the client), and the
outer security-headers path swaps the relaxed CSP in only when the marker is
present. There is deliberately no "respect a handler-supplied CSP header" path
— that would let any future handler silently weaken the policy; a handler must
opt in through the marker, and only `surface_page` does.

---

## 11. What Counts as a Finding (reviewer rubric)

Raise a finding when any of the following hold. Severity in brackets is guidance.

1. **Fail-open on a security path.** [Critical] A control message, permission
   decision, capability/grant check, auth check, or path-containment check that
   defaults to *allow* / proceeds on the unexpected case instead of failing loud
   and surfacing a signal. (§1, §5–§9)
2. **Authority not re-derived from the session.** [Critical] A handler that trusts
   a browser-supplied identity/owner/user field instead of the authenticated
   session. (§6)
3. **Approval-gate bypass or approved-action substitution.** [Critical] A
   privileged action (subprocess, file read/write, commit) executed without an
   operator rule match or explicit human approval; **or** browser-supplied data
   that rewrites a security-relevant parameter of an already-approved action so
   what runs diverges from what was approved, without re-approval or bounded
   validation. (§7.3)
4. **Unescaped external value into rendered markup.** [High] A value that reaches
   the browser as markup whose producer does not escape or safely render it.
   (§6, §10)
5. **Raw HTML or dangerous link scheme survives rendering.** [High] Re-enabling
   raw-HTML passthrough, or rendering an executable-scheme link into active form
   without mitigation. Introducing `innerHTML` — or any equivalent markup parse
   of untrusted text (`insertAdjacentHTML`, `DOMParser` into a live tree) — under
   `surface/`, or creating an anchor element in a surface component's rendered
   output, falls under this class at the same [High] tag. (§10)
6. **WASM capability or isolation escape.** [Critical] A guest reaching a
   capability outside its grants; a host function exposed without a grant gate; an
   untrusted guest run without effective resource bounds (especially on external
   input); or cross-component storage access. (§8)
7. **Shell command construction.** [Critical] A subprocess invoked via a shell
   string with interpolated external input. **Option/path injection** (an
   unguarded `-`-prefixed positional or `..` path with no containment owner) is
   [High]. (§9)
8. **Filesystem path sink without canonicalize + containment.** [High] An
   externally-derived path joined to a root without canonicalization and a
   containment check that defeats `..` and symlinks. (§7.4, §9)
9. **Missing/weakened security signal.** [Medium] A malformed or unauthorized
   input path that drops input silently without recording a security signal; or a
   closed protocol schema (inbound browser messages, CC control requests) made
   tolerant of unknown variants it should reject. (§6, §7.2)
10. **Log/observability integrity.** [Medium] External input reaching a log/signal
    field unsanitized such that it can forge or split a security-event record.
    (§3, §8, §9)
11. **Crypto/secret handling regression.** [High] Reversible password storage,
    weakened hashing parameters, non-CSPRNG security tokens, predictable
    session/CSRF/registration values, or non-constant-time secret comparison on an
    oracle-exposed path. (§5)
12. **Resource-exhaustion gap on an untrusted boundary.** [Medium] A boundary that
    ingests external input without a size/CPU/wall-clock bound where one is
    structurally expected. (§6, §8)
13. **Tool-socket reach or exposure.** [Critical] A tool reachable through
    the agent tool socket that the hook path would prompt for. [High] The
    socket mounted into a container that is not the conversation's agent, or a
    call policy enforced on the hook path but not at the socket. (§9e)

A reviewer should **not** raise as a finding: operator-config trust (the operator
is the trust anchor); a behavior the project has consciously accepted as tracked
debt (raise only *new* regressions of that class); or a defense-in-depth gap
explicitly weighed and accepted as such (raise it only if the *primary* guard for
that risk is also missing). (NOTE: Config *footguns* may be raised as concerns; if
it is difficult for an operator to create a secure configuration, or easy for them
to get it wrong in a non-obvious way, that's a legitimate complaint.)

---

## 12. Open Questions (policy / judgment)

These are genuine policy and threat-tolerance questions for the operator/owner.
They are *not* code-detail questions — those belong in review and exploration
artifacts, not in this standing policy.

- **Out-of-tree extension acceptance.** Out-of-tree WASM guests are first-class
  per project philosophy and are treated as adversarial here. Which guest *worlds*
  is the operator willing to expose to out-of-tree code, given that an unbounded
  world must be restricted to in-tree until it can be bounded (§8)? This is a risk-
  tolerance decision, not a code question.
- **`javascript:` / dangerous-scheme link policy.** Is stripping dangerous link
  schemes at render time required policy, or is the content-security policy an
  acceptable sole mitigation for the residual case (§10)? A defense-in-depth call
  for the owner.
- **CSRF posture for future entry points.** The current state-changing surface is
  protected structurally and by token where applicable. Is that the standing
  policy for *all* future entry points, including any non-form, non-session-channel
  endpoint, or should a uniform token requirement be mandated (§6)?
- **Forwarded-external provenance.** Until provenance is carried across the WASM
  boundary, downstream consumers must not authorize on claimed sender/type (§8).
  Is "no authorization on provenance for guest-admitting channels" the accepted
  long-term policy, or is carrying provenance a required capability the system
  must add before such channels are trusted?

---

## 13. Maintenance

This document changes only when the *security model* changes — not when the code
changes. Update it when:

- a trust boundary is added, removed, or re-scoped;
- the trust decision for an actor changes (e.g. a previously trusted party becomes
  attacker-influenceable, or a new class of actor appears);
- a new asset worth protecting, or a new major external-input surface, is
  introduced;
- a standing policy or invariant is added, removed, or changed.

Do **not** update this document to track an implementation change, a bug fix, a
refactor, or the resolution of a specific review finding. If a proposed edit would
be invalidated by a future code change, it does not belong here — it belongs in an
exploration or review artifact.
