# Guest scaffolding

A component's specification is the single, hash-bound statement of its shape:
its abi, its ports, their doctypes and directions, and the capabilities it
needs. Everything on the guest side that names a port or reaches a capability
is generated from it, so guest source cannot drift from the shape the host was
configured against.

The generator is `dsl_cli scaffold`; its output is a module the guest crate
declares as `mod spec;`. Nothing about it is committed.

```
dsl_cli scaffold [--class <Name>] -o <out.rs> <spec.brenn>
```

## Why generation, and why from this file

Before it, every port name was a free string on both sides of every ABI. A
typo was detected at the first publish rather than at boot; inbound dispatch
was a hand-written string match whose arms nothing checked; documentation
tables were held shut by comments saying that nothing compiled them shut.

For a scaffolded guest the typo is now a compile error. For a raw-WIT guest
that skips the scaffold, the first publish is still where it surfaces — but as a
trap naming the instance and the port, not as a per-call refusal the component
can ignore: both hosts are handed the class's declared out-port vocabulary and
treat a name outside it as the component contradicting its own specification.

The input label is the *same label* the component package embeds and the host
hash-binds at boot (`component-packages.md`). So the bytes that generate the
code are the bytes the running system checks, and the generated module inherits
the whole binding chain for free: a port the module does not know about is a
port no configuration could have bound.

## What is generated

The abi is read from the class's `abi` attribute, not passed as a flag.

### Both abis

- **`InPort`** — one variant per port facing inbound (`in` and `io`), with
  `ALL` in declaration order, `name()`, and `from_name()`. Dispatch on this
  enum and adding a port to the specification breaks every guest that has not
  handled it; transposing two arms is a type error where the arms bind
  differently. A class with no inbound ports yields an uninhabited enum, which
  is correct — such a component is activated only for its own deferred views.
  A class that requires `tools` declares `in tool-results;`, so its `InPort`
  carries a `ToolResults` variant like any other — the declaration is what
  generates it. Nothing in any document binds that port: the host wires it from
  the instance's `tool` grants and delivers async tool results as activations on
  it.
- **`pub mod port`** — the raw name of every port, every direction, as a
  `&'static str` constant, for the parts of the SDK that take a name as text
  (`publish_deferred`, `deferred_for`, `defer_cancel`).
- **Doctypes** carried as doc comments on the variant, the handle and the
  constant. They are nominal tags with no runtime consumer; the comment is the
  whole of their appearance here. A doctype written as an interpolated string
  carries no note: interpolation names constants only the resolver has scope
  for.
- The class's own prose becomes the module's `//!` documentation.

### Processor only

- **`InPort::of(&PortWindow)`** — classifies an activation window. An
  undeclared port is not bad input but host misbehavior, since the artifact is
  hash-bound to the specification that generated the module, so it fails the
  activation.
- **A payload marker trait and a `const fn` publish handle per outbound port**
  (`out` and `io`). The handle's type parameter is bounded by the port's own
  trait, so the guest binds a payload type to a port once, as an impl:

  ```rust
  impl spec::ResultsPayload for Body<'_> {}
  ```

  and then publishes through either idiom — a `const` for an owned payload,
  `const OUT: OutPort<Body> = spec::results();`, or an inline call for a
  borrowed one, `spec::results().publish(&body)?`, whose lifetime no `const`
  can name. Publishing a type that is not bound to the port does not compile.
  Two types may bind to one port; two message shapes on one channel is
  expressible, and the impls are the visible record of it. The SDK's own
  `OutPort::new` stays public and unbounded, for a guest with no generated
  module. The binding covers publishes through the handle and nothing else:
  the string-taking SDK surface — `publish_json`, `publish`,
  `publish_deferred` — takes any payload and is deliberately left that way,
  which is the idiom for a raw-string body. There the generated module is
  name-only, through the `port` constant.
- **A port that declares parameters** (`out reading(site, sensor-id);`) gets,
  beside its payload marker trait, a values struct with one `&str` field per
  declared parameter in declaration order, and a handle type of its own in
  place of `OutPort<T>`:

  ```rust
  pub struct ReadingParameters<'a> { pub site: &'a str, pub sensor_id: &'a str }
  pub const fn reading<T: ReadingPayload>() -> ReadingOutPort<T>
  ```

  `ReadingOutPort::publish(&value, parameters, options)` serializes the value
  as `brenn_guest::publish_parameterized_json` does, passes each parameter
  under the name the specification writes, and returns the id the message is
  committed under. Both idioms hold: `const READING:
  spec::ReadingOutPort<Body> = spec::reading();`, and inline,
  `spec::reading().publish(&body, spec::ReadingParameters { site, sensor_id },
  PublishOptions::default())?`. A struct literal names every field once and no
  other, so a missing, extra or repeated parameter — which the host traps on —
  is a compile error here. Values are not checked: one outside the grammar is
  the `InvalidParameter` refusal, wrapped in `PublishParameterizedJsonError`.
  The handle takes no attachments; a publish with both goes through
  `publish_parameterized` with the `port` constant. The handle is not an
  `OutPort`, so the retained-state helper, which stores through the
  parameterless publish, cannot be handed it: a retained-state port declares
  no parameters.
- **A port typed to MQTT** (`out state(device) on mqtt;`) gets a handle type
  of its own in place of `OutPort<T>`, and, where it declares parameters, the
  values struct a parameterized port gets:

  ```rust
  pub const fn state<T: StatePayload>() -> StateOutPort<T>
  ```

  `StateOutPort::publish(&value, parameters, options)` — without
  `parameters` on a port that declares none — serializes the value as
  `brenn_guest::mqtt_port::publish_json` does and returns the id the message
  is committed under. `options` is `brenn_guest::mqtt_port::PublishOptions`:
  urgency and `deliver_after` as on any publish, and the message's QoS, retain
  flag and lifetime, each `None` for the binding's. The handle hands the
  struct's values to the publish as its parameters, so a literal names each
  parameter once. `StateOutPort::outcome_port()` is
  `brenn_guest::mqtt_port::outcome_port` for the port: the input port on which
  this component reads the reports about the port's messages, or `None` when
  none will reach it. The handle calls `blobs` and `mqtt-port` functions, so
  a class that publishes through it lists `ports`, `blobs` and `mqtt-port`
  under `requires`; a class whose artifact never calls the handle need not,
  and the grant-parity check holds `requires` to what the artifact imports.
  The generator reads only the legal clause, `on mqtt` on an `out` port; any
  other the compiler refuses, and the generator emits that port as though it
  had none.
- **One capability re-export per declared grant word that names an SDK
  module** — `store`, `log`, `alert`, `config`, `tools`, `mqtt`, `blobs`,
  `mqtt_port`. Reaching a capability through `spec::` means deleting the
  word from the specification breaks the guest compile. It is a nudge and not a wall: a guest can still
  `use brenn_guest::store` directly, and what actually enforces the
  specification against the artifact is the grant-parity check below. `ports`
  is embodied by the handles themselves; a parameterized port's handle also
  calls a `blobs` function, so a class declaring one must list `blobs` under
  `requires`, and nothing but the grant-parity check catches its absence.
  `takeover` names no SDK module, being consent to a binding the page gates.

## Identifier mapping

Port names are kebab-case on the wire. They map to:

| namespace | form | `self-tick` becomes |
|---|---|---|
| `InPort` variant | `CamelCase` | `InPort::SelfTick` |
| payload marker trait | `CamelCase` + `Payload` | `spec::SelfTickPayload` |
| publish handle | `snake_case` | `spec::self_tick()` |
| `port` constant | `SCREAMING_SNAKE_CASE` | `spec::port::SELF_TICK` |
| parameters struct (parameterized port) | `CamelCase` + `Parameters` | `spec::SelfTickParameters` |
| handle type (parameterized or typed port) | `CamelCase` + `OutPort` | `spec::SelfTickOutPort` |

A parameter maps to its struct field as a port maps to its handle:
`sensor-id` becomes the field `sensor_id`.

The three namespaces — type name, publish handle, constant — cannot collide
with each other, only within themselves. The variant, the payload trait, the
parameters struct and the handle type share the type namespace, so no reader is
asked to tell one `SelfTickPayload` from another.

## What the generator refuses

Each refusal is a diagnostic with a span into the specification.

- Zero component classes, or more than one without `--class`; a `--class` that
  names no class in the document. Non-class items — `assembly`, `const`,
  `use` — are ignored, so a specification shipping an assembly beside its class
  generates fine.
- An unknown abi word, or an unknown capability word.
- A port name that does not map to a legal Rust identifier, that collides with
  another port's mapped identifier within one namespace (two ports differing
  only in `-` versus `_`), or whose mapped identifier would be a Rust keyword.
  Both checks are per *emitted* identifier, not per port: an inbound port named
  `in` emits `InPort::In` and `port::IN` and no function, so the keyword its
  handle would have been is never written. There is no raw-identifier escape
  hatch — refusal keeps names boring.
- On a port that gets a publish handle, a parameter name that does not map to
  a legal Rust field, that maps to a Rust keyword, or that maps to the field
  another parameter of the same port took.

The generator's validation stops there, deliberately. The compiler — class
resolution, the grant lists, the spec fit check — remains the sole authority on
what a specification may say. The generator refuses only what it cannot emit,
so it never becomes a second opinion on legality: a specification it accepts
and the resolver refuses fails at deployment compile, as it always did.

## The build wiring

`guest_spec_scaffold(name, spec, class_name = ...)` in `bazel/wasm/defs.bzl`
runs the generator in the exec configuration, runs rustfmt over what it wrote,
and declares `src/spec.rs` as its output. Crates take it through the
`generated_srcs` parameter — `{"src/spec.rs": ":spec"}`, the path a generated
module occupies in the crate mapped to the target producing it — which filters
that path out of the source glob and appends the generated file:
`wasm_guest_cdylib` for backend components, `surface_processor_component` for
surface ones, feeding both its host `rust_library` and its wasm32
`rust_shared_library`, since the generated module is plain Rust. A raw-WIT
crate's `src/bindings.rs` arrives instead through `wasm_guest_cdylib`'s
`shared_bindings`, which names the shared generation of that world and wires
the substitution itself; `generated_srcs` remains the specification scaffold's
slot. A surface kind's specification label is derived from its package
directory, so `surface_processor_component` wires this with no per-component
editing.

**The output is untracked.** `.gitignore` covers `src/spec.rs` under both
component trees. Bazel's dependency tracking replaces a drift gate: the
specification label is an action input, so editing the specification rebuilds
the module and every stale guest fails to compile. There are no committed
copies and no parity test over the output. What is pinned instead is the
generator itself — `brenn-dsl/tests/corpus/scaffold/` holds specifications and
their expected modules as committed goldens, generated and formatted exactly as
a component's module is, so a golden is byte-for-byte what a real crate
compiles.

Layout is rustfmt's, not the emitter's: the build rule formats the generator's
output, so the emitter states the code and the toolchain states how it looks.
The goldens are additionally compiled, which is what puts rustc and clippy on
the shapes no in-tree component has — an uninhabited port enum, a class with no
ports at all. The emission names the guest SDK and so builds for wasm32,
reached from a host command line through
`//brenn-dsl:scaffold_processor_goldens_wasm32`.

One consequence to expect while working in a checkout: `rustfmt` cannot be run
by hand over a crate whose `mod spec;` target is absent from the worktree.
Generate the module into `src/` temporarily and delete it afterwards. The
build's rustfmt aspect formats only a target's committed sources, so it never
hits that.

## The grant-parity check

Generation makes the guest agree with the specification. The other edge — that
the *artifact* agrees with it — is a Bazel test per packaged processor
component:

```
reflected_imports(artifact) − {brenn:processor/types} == { g.wit_import() | g ∈ spec.requires }
```

Set equality, both directions. An import the specification does not require is
drift, because the code grew a need the author never declared; a required grant
the artifact never imports is drift too, because the author declared a need the
code does not have. Replay-world packages have no specification and are
excluded, as everywhere.

The grant-to-import mapping is single-sourced in
`brenn-envelope/src/grants.rs` (`ComponentGrant::wit_import`), and the host
linker gates on those same words — there is no parallel capability enum to
drift from them. A word naming no interface (`takeover`, which is consented to
at a page binding) is refused in a processor class's `requires` rather than
skipped, so the equality is total over the list.

Names are compared *with* their versions, byte for byte against the canonical
name each word links. That is stricter than the host, which resolves an import
by semver compatibility, so the check can refuse an artifact the host would have
bound — never the reverse. The alternative, comparing version-stripped names,
lets an artifact built against another version of an interface pass here and
then be refused at load, which is the failure this edge exists to move to build
time. If an interface version ever moves, the host's matching rule and this
check are updated together.

Making it a test rather than a packaging step keeps the emit script free of
grant knowledge and still gates every release: `make check` runs the full test
graph, and CD re-runs it against the pinned ref.

With this in place the triangle closes on all three edges — specification
against instance at compile, instance against artifact at boot, specification
against artifact in CI.

### A specification has no optional interface grants

The check formalizes a consequence worth stating on its own. Under the host's
link-only-when-granted policy, importing an ungranted interface is a load-time
panic, and an artifact cannot import conditionally. So an `optional` grant
naming an interface is unexercisable: if the artifact imports the interface, an
instance omitting the word — which the fit check permits for `optional` — is a
guaranteed boot panic; if the artifact does not import it, granting it does
nothing. The resolver refuses the word where it is written. `takeover` keeps
`optional`, because it names no interface the linker decides. See
`config-dsl.md`, *Authority*.

## Status

**`dsl_cli scaffold` is reachable by an out-of-tree author**, as
`@brenn//brenn-dsl:dsl_cli`, built from source in the consumer's execution
configuration when its `BUILD.bazel` calls `guest_spec_scaffold` from
`@brenn//bazel/wasm:defs.bzl`. No binary is shipped; the distribution is the
Bazel module dependency (`component-packages.md`, *Authoring an out-of-tree
component*), and `examples/component/` is the consumer that proves it.

**The generated module's shape is a build-time contract**
(`component-packages.md`, *Contract evolution*): it is consumed at the commit a
consumer names in its own `git_override`, so it may move as a hard cut updated
everywhere at once, and the cut costs a consumer a migration at its next pin
bump and nothing before. `examples/component/` is the canary that a cut is
complete on brenn's side. Reachable is not frozen, and deliberately so — what a
running host reads out of an installed bundle is a different set of shapes,
under the additive rule the same section states.
