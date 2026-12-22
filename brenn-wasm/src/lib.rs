// Host-side wasmtime integration for the replay-check and processor WASM components.
//
// The bindgen! macro generates typed Rust bindings from the WIT world at
// compile time. The generated code may trigger clippy lints; any specific
// lints that fire at the pinned toolchain (1.95.0) + wasmtime 48 are
// suppressed with targeted #[allow(...)]. Blanket -A clippy::all is not used.
use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, OnceLock};
use std::time::Instant;

use tracing::{debug, error, info, trace, warn};
use uuid::Uuid;

use wasmtime::component::{Component, HasSelf, Linker, Resource, ResourceTable, bindgen};
use wasmtime::{Config, Engine, EngineWeak, Store, StoreLimits, StoreLimitsBuilder, WasmFeatures};

pub mod blobs;
pub mod store;
pub use store::KvStore;
use store::Transaction;

// Generates types in this module: CheckInput, Header, ReplayError (from
// world-level `use types.{...}`), plus Replay, ReplayPre in this module.
// The store interface generates Host + HostTransaction traits we implement
// on StoreData, plus the add_to_linker function.
//
// with = { "brenn:replay/store/transaction": crate::store::Transaction }
// tells bindgen to use our Transaction type for Resource<Transaction> handles
// rather than the default generated opaque placeholder enum.
bindgen!({
    world: "replay",
    path: "wit/replay.wit",
    with: {
        "brenn:replay/store.transaction": crate::store::Transaction,
    },
});

// bindgen! generates CheckInput and ReplayError at this module's scope via
// the world-level `use types.{check-input, replay-error}` clause. Header is
// only in brenn::replay::types so must be re-exported explicitly.
pub use brenn::replay::store::StoreError;
pub use brenn::replay::types::Header;

use brenn_activation::WINDOW_DEPTH_CEILING;
use brenn_activation::sync::CallDisposition;
use brenn_common::sanitize_untrusted_str;
use brenn_envelope::addressing::PROVIDER_CONCURRENCY_CEILING;
use brenn_envelope::port_parameters::{ParametersFault, judge_port_parameters};
use brenn_envelope::{
    GuestBody, MessageBody, MessageEnvelope, MqttPortOptions, PublishParameters,
    StatedMqttLifetime, StatedMqttPortOptions,
};
/// The blobs a completion or a published message carries, named in the
/// [`ProvidesHost`] and [`ProcessorPublish`] seams.
pub use brenn_messaging_store::blob::{BlobHold, HeldAttachments};

pub use brenn_envelope::fuel::{FuelFigure, FuelFigures};
/// The grant vocabulary, re-exported: what a load spec grants, what this host
/// links and what an operator writes are one set of words, and a caller
/// building a `ProcessorLoadSpec` names them without reaching past this crate.
pub use brenn_envelope::grants::{ComponentGrant, ComponentHost, ProcessorContract, ServedMembers};

/// Grace period added on top of SKEW_WINDOW_MS when computing the `last` namespace prune cutoff.
///
/// Exported so integration tests can compute the same cutoff boundary without duplicating the
/// constant. The component defines its own copy in-crate (WASM cannot import from this crate);
/// if the component's value ever changes, update both.
pub const LAST_GRACE_MS: i64 = 60 * 1000; // 60 s

/// Amortization factor for the `last` namespace prune scan.
///
/// Prune runs when `received_at_ms.rem_euclid(PRUNE_GATE_MODULUS) == 0`, i.e. on approximately
/// 1/PRUNE_GATE_MODULUS of accepted checks. Exported for integration tests. The component defines
/// its own copy in-crate; if the value changes, update both.
pub const PRUNE_GATE_MODULUS: i64 = 64;

/// Store data for KV-store host support.
struct StoreData {
    resource_table: ResourceTable,
    kv_store: Arc<KvStore>,
    config: Arc<HashMap<String, String>>,
    /// Per-store resource limits (memory/table/instance caps). Installed via
    /// `store.limiter(...)` in `make_store`.
    limits: StoreLimits,
}

// --- Host impl for the `store` interface ---
//
// The bindgen-generated Host trait returns Result<T, StoreError> directly (not
// wrapped in wasmtime::Result). The wasmtime machinery wraps the return in
// wasmtime::Result at the call site; panics from our impl become traps.

impl brenn::replay::store::Host for StoreData {
    fn begin(&mut self) -> Result<Resource<Transaction>, StoreError> {
        store::host_begin(&mut self.resource_table, &self.kv_store)
    }
}

impl brenn::replay::store::HostTransaction for StoreData {
    fn get(
        &mut self,
        tx: Resource<Transaction>,
        namespace: String,
        key: Vec<u8>,
    ) -> Result<Option<Vec<u8>>, StoreError> {
        let kv = Arc::clone(
            &self
                .resource_table
                .get(&tx)
                .unwrap_or_else(|e| panic!("Transaction resource invalid in get: {e}"))
                .kv_store,
        );
        store::tx_get(&kv, &namespace, &key)
    }

    fn put(
        &mut self,
        tx: Resource<Transaction>,
        namespace: String,
        key: Vec<u8>,
        value: Vec<u8>,
    ) -> Result<(), StoreError> {
        let kv = Arc::clone(
            &self
                .resource_table
                .get(&tx)
                .unwrap_or_else(|e| panic!("Transaction resource invalid in put: {e}"))
                .kv_store,
        );
        store::tx_put(&kv, &namespace, &key, &value)
    }

    fn delete(
        &mut self,
        tx: Resource<Transaction>,
        namespace: String,
        key: Vec<u8>,
    ) -> Result<(), StoreError> {
        let kv = Arc::clone(
            &self
                .resource_table
                .get(&tx)
                .unwrap_or_else(|e| panic!("Transaction resource invalid in delete: {e}"))
                .kv_store,
        );
        store::tx_delete(&kv, &namespace, &key)
    }

    fn scan(
        &mut self,
        tx: Resource<Transaction>,
        namespace: String,
        start: Vec<u8>,
        end: Option<Vec<u8>>,
        limit: u32,
    ) -> Result<store::KvPairs, StoreError> {
        let kv = Arc::clone(
            &self
                .resource_table
                .get(&tx)
                .unwrap_or_else(|e| panic!("Transaction resource invalid in scan: {e}"))
                .kv_store,
        );
        store::tx_scan(&kv, &namespace, &start, end.as_deref(), limit)
    }

    fn commit(&mut self, tx: Resource<Transaction>) -> Result<(), StoreError> {
        // The replay endpoint slug exists on `ReplayComponent` but is not threaded
        // into `StoreData`, so pass "" for log context here.
        store::host_commit(&mut self.resource_table, &tx, "")
    }

    fn rollback(&mut self, tx: Resource<Transaction>) {
        // See `commit`: replay slug exists on the component but is not in `StoreData`, so
        // pass "" for log context.
        store::host_rollback(&mut self.resource_table, &tx, "")
    }

    fn drop(&mut self, tx: Resource<Transaction>) -> wasmtime::Result<()> {
        store::host_drop(&mut self.resource_table, tx)
    }
}

// --- config::Host impl (replay world) ---

impl brenn::replay::config::Host for StoreData {
    fn get(&mut self, key: String) -> Option<String> {
        self.config.get(&key).cloned()
    }
}

/// Loaded, pre-linked replay-check WASM component.
///
/// `ReplayPre<StoreData>` is built once in `load`; per-call cost is
/// instantiation + store-build + the single WIT call (no per-call linker pass).
pub struct ReplayComponent {
    engine: Engine,
    replay_pre: ReplayPre<StoreData>,
    /// Present but unopened between [`load`](ReplayComponent::load) and
    /// [`open_store`](ReplayComponent::open_store).
    store: DeferredStore,
    config: Arc<HashMap<String, String>>,
    /// Endpoint slug, used for the epoch-ticker thread name and the leaked-tx
    /// cleanup `warn`.
    slug: Arc<str>,
}

/// The complete set of core-wasm proposals a guest component may use.
///
/// This is a closed allow-list, not a deny-list: everything absent is refused.
/// A deny-list is open at the wrong end — a proposal a future wasmtime promotes
/// to on-by-default would enter the sandbox's accepted instruction surface with
/// nobody choosing it.
///
/// **Do not collapse this to `WasmFeatures::WASM2`/`WASM3` or any other upstream
/// aggregate.** Two reasons: the aggregates move with upstream releases, which is
/// exactly what this constant exists to stop; and `WASM2` contains the `GC_TYPES`
/// pseudo-feature (via `MVP`), which this build cannot execute — enabling it makes
/// `Engine::new` fail at boot because wasmtime is compiled without its `gc` cargo
/// feature. Spell every flag out.
///
/// What is in, and why:
///
/// - `FLOATS`, `MUTABLE_GLOBAL`, `SIGN_EXTENSION`, `SATURATING_FLOAT_TO_INT`,
///   `MULTI_VALUE`, `BULK_MEMORY`, `REFERENCE_TYPES`, `SIMD` — the WebAssembly
///   2.0 set minus `GC_TYPES`. A superset of everything stable Rust emits for
///   `wasm32-unknown-unknown`, and of what browsers have required for years.
///   `SIMD` is deterministic per spec, so a `-C target-feature=+simd128` guest is
///   not gratuitously refused.
/// - `BULK_MEMORY` and `REFERENCE_TYPES` are bit-supersets of the
///   `BULK_MEMORY_OPT` and `CALL_INDIRECT_OVERLONG` encodings, so allowing the
///   parents allows those; LLVM emits overlong `call_indirect` encodings.
/// - `TAIL_CALL`, `EXTENDED_CONST` — the WebAssembly 3.0 additions that are
///   deterministic, executable on cranelift with no extra cargo feature,
///   opt-in-able from stable Rust, and long-shipped in browsers.
/// - `COMPONENT_MODEL` — required for any component to load at all.
///
/// What is out, and why:
///
/// - `GC`, `GC_TYPES`, `FUNCTION_REFERENCES`, `EXCEPTIONS` — the GC-language
///   cluster. Not executable in this build (no `gc` cargo feature), no producer
///   in the tree, and no verified browser co-host path.
/// - `THREADS` — breaks activation hermeticity and determinism. An architectural
///   rejection, not a deferral.
/// - `RELAXED_SIMD` — specified to give implementation-dependent results, which
///   is incompatible with byte-identical transcripts across hosts.
/// - `MULTI_MEMORY`, `MEMORY64` — no producer, no purpose under a per-memory
///   size cap, and each multiplies a resource bound (address range, memory count).
/// - `CM_ASYNC` and every other component-model sub-flag — component-model async
///   would reintroduce mid-activation delivery, which the hermetic activation
///   model excludes by design. Held out by this allow-list, not by wasmtime's
///   own build-time errors.
///
/// # Widening procedure
///
/// Admitting a proposal is a guest-contract change and takes all of the following
/// in one change:
///
/// 1. The flag added here with a rationale naming the real toolchain or component
///    that needs it — a producer, not a speculation.
/// 2. Any wasmtime cargo features needed to *execute* it (not merely validate it)
///    enabled in the same change. `Engine::new` fails loudly on the mismatch, but
///    the change must not lean on that.
/// 3. `brenn-wasm/tests/feature_envelope.rs` updated: the proposal moves from the
///    rejected set to the accepted set with a probe that compiles **and runs** on
///    the production engine.
/// 4. A resource-bounding review recorded in the change: which allocation surfaces
///    the proposal opens and which limiter bounds each. (The GC cluster, for one,
///    grows its heap through `ResourceLimiter` as an additional per-memory budget,
///    so admitting it chooses a doubling of the per-store budget.)
/// 5. The browser co-host verified if the feature can reach surface-hosted
///    components — the jco pin demonstrably transpiles an artifact containing the
///    proposal — or the component class confined to backend-only hosting by a
///    stated decision.
/// 6. The WASM-guest boundary section of `docs/security-posture.md` updated.
const GUEST_ALLOWED_FEATURES: WasmFeatures = WasmFeatures::FLOATS
    .union(WasmFeatures::MUTABLE_GLOBAL)
    .union(WasmFeatures::SIGN_EXTENSION)
    .union(WasmFeatures::SATURATING_FLOAT_TO_INT)
    .union(WasmFeatures::MULTI_VALUE)
    .union(WasmFeatures::BULK_MEMORY)
    .union(WasmFeatures::REFERENCE_TYPES)
    .union(WasmFeatures::SIMD)
    .union(WasmFeatures::TAIL_CALL)
    .union(WasmFeatures::EXTENDED_CONST)
    .union(WasmFeatures::COMPONENT_MODEL);

/// Pin the core-wasm proposal set a guest component is allowed to use.
///
/// wasmtime's default feature set is whatever proposals the release in use has
/// promoted to on-by-default, so an engine built from a bare `Config` accepts
/// whatever instruction surface upstream currently ships. Every Brenn engine that
/// compiles guest code calls this so the accepted surface is a host decision
/// instead: the sandbox exists to contain out-of-tree components, and what a
/// component may contain is part of the guest-visible contract.
///
/// The two calls compose to "exactly [`GUEST_ALLOWED_FEATURES`], nothing else":
/// `Config::wasm_features` writes both the enabled and the disabled set per flag,
/// later calls override earlier ones for the flags they name, and the embedder's
/// sets are applied after wasmtime's defaults and its crate-feature conditionals.
/// So the envelope is independent both of the release's default set and of how the
/// `wasmtime` dependency's cargo features are configured.
#[doc(hidden)]
pub fn pin_guest_feature_envelope(cfg: &mut Config) {
    cfg.wasm_features(WasmFeatures::all(), false);
    cfg.wasm_features(GUEST_ALLOWED_FEATURES, true);
}

impl ReplayComponent {
    /// Load from a .wasm component artifact at the given path, naming the SQLite
    /// KV store at `store_path` without opening it — see
    /// [`open_store`](Self::open_store).
    ///
    /// `max_page_count` is the host-enforced `PRAGMA max_page_count` value
    /// derived from the configured byte limit for this store (from
    /// `ResolvedReplayProtection.max_page_count`). Use
    /// `store::DEFAULT_MAX_PAGE_COUNT` in tests that do not need a tight cap.
    ///
    /// `config` is the operator-supplied config map (plus any host-injected
    /// `brenn.*` keys). Pass an empty map for components that read no config.
    ///
    /// `slug` is the endpoint slug, used for the epoch-ticker thread name and the
    /// leaked-tx cleanup `warn`.
    ///
    /// Panics on any failure — per backend robustness rules.
    pub fn load(
        slug: &str,
        path: &Path,
        store_path: &Path,
        max_page_count: u32,
        config: HashMap<String, String>,
    ) -> Self {
        // Enable fuel consumption AND epoch interruption so a pathological replay
        // guest traps (bounded) instead of hanging — mirrors the processor engine
        // config.
        let mut cfg = Config::new();
        cfg.consume_fuel(true);
        cfg.epoch_interruption(true);
        pin_guest_feature_envelope(&mut cfg);
        let engine = Engine::new(&cfg)
            .unwrap_or_else(|e| panic!("failed to initialize wasmtime replay engine: {e}"));
        let mut linker: Linker<StoreData> = Linker::new(&engine);
        brenn::replay::store::add_to_linker::<_, HasSelf<StoreData>>(&mut linker, |s| s)
            .unwrap_or_else(|e| panic!("failed to add store to linker: {e}"));
        brenn::replay::config::add_to_linker::<_, HasSelf<StoreData>>(&mut linker, |s| s)
            .unwrap_or_else(|e| panic!("failed to add config to replay linker: {e}"));
        let component = Component::from_file(&engine, path).unwrap_or_else(|e| {
            panic!(
                "failed to load WASM component from {}: {e}\n\
                 Rebuild the component artifacts",
                path.display()
            )
        });
        let instance_pre = linker.instantiate_pre(&component).unwrap_or_else(|e| {
            panic!(
                "WASM component pre-instantiation failed — import not linked \
                 (grant missing or WIT namespace mismatch): {e}"
            )
        });
        let replay_pre = ReplayPre::new(instance_pre).unwrap_or_else(|e| {
            panic!(
                "WASM component pre-instantiation failed — export type-check failed \
                 (stale .wasm or WIT signature changed): {e}"
            )
        });
        // Spawn an epoch ticker thread for this engine, mirroring the processor world.
        // Uses an EngineWeak so the thread exits naturally when the
        // ReplayComponent is dropped (engine is the only strong ref). N replay-protected
        // endpoints = N ticker threads; N is small (single digits), acceptable.
        {
            let engine_weak: EngineWeak = engine.weak();
            std::thread::Builder::new()
                .name(format!("wasm-epoch-replay-{slug}"))
                .spawn(move || {
                    loop {
                        std::thread::sleep(std::time::Duration::from_millis(REPLAY_EPOCH_TICK_MS));
                        match engine_weak.upgrade() {
                            Some(e) => e.increment_epoch(),
                            None => break, // ReplayComponent dropped; exit ticker.
                        }
                    }
                })
                .unwrap_or_else(|e| {
                    panic!("failed to spawn replay epoch ticker thread for {slug}: {e}")
                });
        }

        Self {
            engine,
            replay_pre,
            store: DeferredStore {
                path: store_path.to_path_buf(),
                max_page_count,
                opened: OnceLock::new(),
            },
            config: Arc::new(config),
            slug: Arc::from(slug),
        }
    }

    /// Open this component's KV store.
    ///
    /// Separate from [`load`](Self::load) because a store file admits at most
    /// one `KvStore` in the process, so a host that compiles a replacement for a
    /// running endpoint must be able to verify and link it while the entry it
    /// replaces still holds the file. The open happens once the old component is
    /// gone.
    ///
    /// # Panics
    ///
    /// If called twice, or if the path is already open elsewhere in the process.
    pub fn open_store(&self) {
        self.store.open(&self.holder());
    }

    /// The opened store.
    ///
    /// # Panics
    ///
    /// If [`open_store`](Self::open_store) was never called: a check against a
    /// store that silently went missing would read an empty nonce namespace and
    /// accept every replay.
    fn kv_store(&self) -> &Arc<KvStore> {
        self.store.handle(&self.holder())
    }

    /// How this component names itself in a store panic.
    fn holder(&self) -> String {
        format!("replay component {}", self.slug)
    }

    fn make_store(&self) -> Store<StoreData> {
        // Mirrors the processor world's bounding.
        let limits = replay_store_limits();
        let mut store = Store::new(
            &self.engine,
            StoreData {
                resource_table: ResourceTable::new(),
                kv_store: Arc::clone(self.kv_store()),
                config: Arc::clone(&self.config),
                limits,
            },
        );
        store.limiter(|d| &mut d.limits);
        store
            .set_fuel(REPLAY_FUEL)
            .unwrap_or_else(|e| panic!("failed to set fuel on replay store: {e}"));
        store.set_epoch_deadline(REPLAY_EPOCH_DEADLINE_TICKS);
        store
    }

    /// Invoke the component's `check` export.
    ///
    /// Returns `(verdict, quota_hit)` where:
    /// - `verdict` is `Ok(())` for accept, `Err(ReplayError)` for a typed reject.
    /// - `quota_hit` is `true` if the store's host-quota was hit during this call
    ///   (SQLITE_FULL fired in `tx_put`). The flag is read-and-cleared from the
    ///   KvStore's `quota_hit` AtomicBool so subsequent calls start clean.
    ///
    /// A trap (component panic, unreachable, resource exhaustion, etc.) causes this
    /// function to panic — per backend robustness rules.
    pub fn check(&self, input: &CheckInput) -> (Result<(), ReplayError>, bool) {
        let verdict = self
            .run_check(input, None)
            .unwrap_or_else(|e| panic!("WASM runtime error (guest trap or instantiation): {e:#}"));
        // Read-and-clear the quota_hit flag. SeqCst to ensure we see the write
        // that happened inside tx_put (same thread in spawn_blocking, but use
        // SeqCst for clarity and cross-thread-safe-at-Arc-boundary).
        let quota_hit = self
            .kv_store()
            .quota_hit
            .swap(false, std::sync::atomic::Ordering::SeqCst);
        (verdict, quota_hit)
    }

    /// Shared dispatch core: build the store, instantiate, call `check`, then run the
    /// unconditional leaked-transaction cleanup on **every** exit path (both the
    /// instantiate-fail `Err` and the `call_check` result), and return the captured
    /// outcome.
    ///
    /// Both production `check` and the test hatches `check_raw_for_testing` /
    /// `check_with_limits` funnel through here, so the cleanup is reachable from the
    /// production path **structurally** — not by happenstance of delegation — and fires
    /// even when instantiation traps. Mirrors the processor world's
    /// `invoke`/`cleanup_leaked_tx`.
    ///
    /// `overrides` is `Some((epoch_deadline, fuel))` for the test hatch that needs to
    /// drive the epoch/fuel interrupt paths fast; production passes `None` and keeps the
    /// store's installed `REPLAY_*` budgets. Routing both through this single core (rather
    /// than letting `check_with_limits` inline its own instantiate+call+cleanup copy) keeps
    /// the cleanup path single-sourced — the test accessor exercises the same dispatch core
    /// the production path uses.
    fn run_check(
        &self,
        input: &CheckInput,
        overrides: Option<(u64, u64)>,
    ) -> wasmtime::Result<Result<(), ReplayError>> {
        let mut store = self.make_store();
        if let Some((epoch_deadline, fuel)) = overrides {
            store
                .set_fuel(fuel)
                .unwrap_or_else(|e| panic!("run_check override: set_fuel: {e}"));
            store.set_epoch_deadline(epoch_deadline);
        }
        let epoch_ticks = overrides.map_or(REPLAY_EPOCH_DEADLINE_TICKS, |(ticks, _)| ticks);
        self.run_on_store(store, input, epoch_ticks)
    }

    /// Instantiate-and-call on an already-built store, then run the unconditional
    /// leaked-transaction cleanup on **every** exit path. This is the single copy of the
    /// instantiate→call→cleanup sequence; `run_check` (production + epoch/fuel-override
    /// test hatches) and `check_with_memory_limit` (memory-override test hatch) both build
    /// their store, then delegate here — so the cleanup is single-sourced and the test
    /// accessors exercise the same dispatch body the production path uses.
    ///
    /// `epoch_ticks` is the deadline the caller installed on the store, for the trap-path
    /// diagnostic only.
    fn run_on_store(
        &self,
        mut store: Store<StoreData>,
        input: &CheckInput,
        epoch_ticks: u64,
    ) -> wasmtime::Result<Result<(), ReplayError>> {
        // The budgets reported on the trap path are the ones installed on *this* store, not
        // the `REPLAY_*` constants: two of the three callers override them, and a diagnostic
        // that names a budget the run was not held to is worse than none. Fuel is read back
        // off the store; the epoch deadline cannot be read back, so the caller passes the
        // tick count it installed.
        let fuel_budget = store.get_fuel().ok();
        // Capture each fallible step into a local instead of `?`-propagating mid-body,
        // so cleanup runs once on the way out regardless of where the failure occurred.
        let started = Instant::now();
        let outcome = self
            .replay_pre
            .instantiate(&mut store)
            .and_then(|replay| replay.call_check(&mut store, input));
        let elapsed = started.elapsed();
        self.cleanup_leaked_tx();
        // wasmtime renders an epoch interrupt and a fuel exhaustion as bare trap strings
        // with no numbers attached, and the remediation differs (a spinning guest, a guest
        // stalled in a store lock, a slow host). Remaining fuel plus wall time separate
        // them: near-zero fuel is exhaustion, intact fuel at the wall budget is a stall.
        outcome.map_err(|e| {
            let fuel = store
                .get_fuel()
                .map_or_else(|_| "unavailable".to_string(), |f| f.to_string());
            let budget = fuel_budget.map_or_else(|| "unavailable".to_string(), |f| f.to_string());
            e.context(format!(
                "replay check failed after {elapsed:?} (slug={}, fuel remaining={fuel}, \
                 fuel budget={budget}, wall budget={} ms)",
                self.slug,
                epoch_ticks * REPLAY_EPOCH_TICK_MS,
            ))
        })
    }

    /// If a store transaction is still active after `run_check`'s call returns (trap or
    /// `mem::forget` in a buggy guest), roll it back and clear the `tx_active` flag.
    ///
    /// On a guest trap the WIT `drop` destructor never runs (no guest execution after
    /// trap), so a leaked transaction on the shared `Arc<KvStore>` is not rolled back via
    /// the normal `HostTransaction::drop` path and would wedge every later check on this
    /// endpoint. Roll it back explicitly to release the write lock. Modeled on the
    /// processor world's `cleanup_leaked_tx`. Rollback failure
    /// escalates to panic (an unrollback-able store is corruption, not a tolerable state).
    fn cleanup_leaked_tx(&self) {
        let kv = self.kv_store();
        if kv.is_tx_active() {
            warn!(
                slug = %self.slug,
                "wasm replay: store transaction leaked (guest trapped mid-transaction); \
                 rolling back to release write lock"
            );
            let conn = kv.lock_conn();
            store::rollback_tx(&conn).unwrap_or_else(|e| {
                panic!(
                    "cleanup_leaked_tx: ROLLBACK failed ({e}) — store may be corrupted \
                     (slug={})",
                    self.slug
                )
            });
            drop(conn);
            kv.clear_tx();
        }
    }

    /// Like `check`, but surfaces the outer `wasmtime::Result` instead of
    /// collapsing a trap to a panic.
    ///
    /// Test-only escape hatch so integration tests can distinguish a trap
    /// (outer `Err`) from a typed reject (inner `Err`). Not for production
    /// callers; use `check` instead. A thin wrapper over `run_check` — it carries
    /// no cleanup of its own; the leaked-tx cleanup lives in `run_check`.
    #[doc(hidden)]
    pub fn check_raw_for_testing(
        &self,
        input: &CheckInput,
    ) -> wasmtime::Result<Result<(), ReplayError>> {
        self.run_check(input, None)
    }

    /// Like `check_raw_for_testing`, but with an overridden epoch deadline and fuel —
    /// test use only.
    ///
    /// Allows tests to pass a tiny epoch deadline and high fuel to drive the epoch
    /// interrupt path without waiting for the production ≈ 30 s wall budget. Mirrors
    /// `ProcessorComponent::handle_with_limits`.
    ///
    /// A thin wrapper over `run_check` with the override applied — it carries no
    /// instantiate/call/cleanup body of its own, so the test accessor exercises the same
    /// dispatch core (and the same leaked-tx cleanup) the production path uses.
    #[doc(hidden)]
    pub fn check_with_limits(
        &self,
        input: &CheckInput,
        epoch_deadline: u64,
        fuel: u64,
    ) -> wasmtime::Result<Result<(), ReplayError>> {
        self.run_check(input, Some((epoch_deadline, fuel)))
    }

    /// Like `check_raw_for_testing`, but with an overridden store `memory_size` limit —
    /// test use only.
    ///
    /// Sets the store-level memory cap below a fixture's initial memory declaration so the
    /// limit fires during `replay_pre.instantiate` (an instantiation-time resource-limit
    /// failure → outer `Err`), proving the `make_store` limiter applies to instantiation
    /// and not only to a later `memory.grow`. Mirrors
    /// `ProcessorComponent::handle_with_memory_limit`.
    ///
    /// Pass a `memory_limit_bytes` well below the fixture's initial memory (e.g. 1) to
    /// guarantee the limit fires during instantiation rather than later.
    #[doc(hidden)]
    pub fn check_with_memory_limit(
        &self,
        input: &CheckInput,
        memory_limit_bytes: usize,
    ) -> wasmtime::Result<Result<(), ReplayError>> {
        let mut store = self.make_store();
        // StoreLimits is not mutable after construction; replace the whole limits field.
        // The rest of the store settings (fuel, epoch) come from make_store.
        store.data_mut().limits = replay_store_limits_with_memory(memory_limit_bytes);
        self.run_on_store(store, input, REPLAY_EPOCH_DEADLINE_TICKS)
    }

    /// The underlying KvStore, for test assertions (e.g. `is_tx_active` after a leak-trap).
    ///
    /// `pub` because integration tests are external crates; `pub(crate)` would not reach them.
    #[doc(hidden)]
    pub fn kv_store_for_testing(&self) -> &Arc<KvStore> {
        self.kv_store()
    }

    /// The engine replay guest code is compiled by — test use only.
    ///
    /// Twin of `ProcessorComponent::engine`: lets a test compile arbitrary wasm
    /// against the exact engine a loaded replay component uses, so the accepted
    /// core-wasm feature envelope is asserted on both engine families that run
    /// guest code rather than on a re-derived copy of the configuration.
    #[doc(hidden)]
    pub fn engine(&self) -> &Engine {
        &self.engine
    }
}

// ---------------------------------------------------------------------------
// Processor-component runtime
//
// Bindgen for the `processor` WIT world: one export (`receive`), imports for
// `ports` (publish) and `store` (KV transactions).
// Generates `ProcessorPre<T>`, `Activation`, `PortWindow`, `ReceiveError` and
// the `brenn::processor::ports` / `brenn::processor::store` Host traits.
// ---------------------------------------------------------------------------

// The generated `processor` world types may trigger clippy lints (e.g. dead_code
// on generated trait impls). Suppress targeted lints only.
#[allow(dead_code)]
mod processor_bindings {
    wasmtime::component::bindgen!({
        world: "processor",
        path: "wit/processor.wit",
        with: {
            "brenn:processor/store.transaction": crate::store::Transaction,
        },
        // `ports`, `calls`, `provides` and `mqtt` are the imports that can end
        // an activation rather than answer it: naming a port the component's
        // specification does not declare, or completing more requests than any
        // provider can hold, is a contract violation, and the host traps
        // instead of refusing call by call. Every other interface keeps the
        // plain result signature.
        imports: {
            "brenn:processor/ports": trappable,
            "brenn:processor/calls": trappable,
            "brenn:processor/provides": trappable,
            "brenn:processor/mqtt": trappable,
        },
    });
}

// Bindgen for the `brenn:processor@0.2.0` world. Every interface it imports at
// `@0.1.0` is mapped onto the module above, so one host implementation serves
// both contracts; only `bus`, `ports`, `calls` and the world are generated here.
#[allow(dead_code)]
mod processor_v0_2_bindings {
    wasmtime::component::bindgen!({
        world: "brenn:processor/processor@0.2.0",
        path: ["wit/processor.wit", "wit/processor-0.2.wit"],
        with: {
            "brenn:processor/types@0.1.0": crate::processor_bindings::brenn::processor::types,
            "brenn:processor/store@0.1.0": crate::processor_bindings::brenn::processor::store,
            "brenn:processor/log@0.1.0": crate::processor_bindings::brenn::processor::log,
            "brenn:processor/alert@0.1.0": crate::processor_bindings::brenn::processor::alert,
            "brenn:processor/config@0.1.0": crate::processor_bindings::brenn::processor::config,
            "brenn:processor/mqtt@0.1.0": crate::processor_bindings::brenn::processor::mqtt,
            "brenn:processor/tools@0.1.0": crate::processor_bindings::brenn::processor::tools,
            "brenn:processor/provides@0.1.0": crate::processor_bindings::brenn::processor::provides,
            "brenn:processor/dom@0.1.0": crate::processor_bindings::brenn::processor::dom,
            "brenn:processor/page-dom@0.1.0": crate::processor_bindings::brenn::processor::page_dom,
        },
        // Trappable for the reason the 0.1.0 counterparts are.
        imports: {
            "brenn:processor/ports@0.2.0": trappable,
            "brenn:processor/calls@0.2.0": trappable,
        },
    });
}

// Bindgen for the `brenn:processor@0.3.0` world, which is the 0.2.0 world
// with `blobs` imported. Every other interface is mapped onto the modules
// above, so only `blobs` is generated here. A 0.2.0 artifact that imports
// `blobs` is still instantiated through the 0.2.0 `ProcessorPre`: the two
// worlds export the same `receive`.
#[allow(dead_code)]
mod processor_v0_3_bindings {
    wasmtime::component::bindgen!({
        world: "brenn:processor/processor@0.3.0",
        path: ["wit/processor.wit", "wit/processor-0.2.wit", "wit/processor-0.3.wit"],
        with: {
            "brenn:processor/types@0.1.0": crate::processor_bindings::brenn::processor::types,
            "brenn:processor/store@0.1.0": crate::processor_bindings::brenn::processor::store,
            "brenn:processor/log@0.1.0": crate::processor_bindings::brenn::processor::log,
            "brenn:processor/alert@0.1.0": crate::processor_bindings::brenn::processor::alert,
            "brenn:processor/config@0.1.0": crate::processor_bindings::brenn::processor::config,
            "brenn:processor/mqtt@0.1.0": crate::processor_bindings::brenn::processor::mqtt,
            "brenn:processor/tools@0.1.0": crate::processor_bindings::brenn::processor::tools,
            "brenn:processor/provides@0.1.0": crate::processor_bindings::brenn::processor::provides,
            "brenn:processor/dom@0.1.0": crate::processor_bindings::brenn::processor::dom,
            "brenn:processor/page-dom@0.1.0": crate::processor_bindings::brenn::processor::page_dom,
            "brenn:processor/bus@0.2.0": crate::processor_v0_2_bindings::brenn::processor0_2_0::bus,
            "brenn:processor/ports@0.2.0": crate::processor_v0_2_bindings::brenn::processor0_2_0::ports,
            "brenn:processor/calls@0.2.0": crate::processor_v0_2_bindings::brenn::processor0_2_0::calls,
            "brenn:processor/blobs@0.3.0.blob": crate::blobs::BlobHandle,
            "brenn:processor/blobs@0.3.0.writer": crate::blobs::WriterHandle,
        },
        // `publish` traps on an undeclared port, and a spent writer traps.
        imports: {
            "brenn:processor/blobs@0.3.0": trappable,
        },
    });
}

// Bindgen for the `brenn:processor@0.4.0` world, which is the 0.3.0 world
// with `mqtt-port` imported. Every other interface is mapped onto the modules
// above, so only `mqtt-port` is generated here; a 0.2.0 artifact that imports
// it is instantiated through the 0.2.0 `ProcessorPre`, as one importing
// `blobs` is.
#[allow(dead_code)]
mod processor_v0_4_bindings {
    wasmtime::component::bindgen!({
        world: "brenn:processor/processor@0.4.0",
        path: [
            "wit/processor.wit",
            "wit/processor-0.2.wit",
            "wit/processor-0.3.wit",
            "wit/processor-0.4.wit",
        ],
        with: {
            "brenn:processor/types@0.1.0": crate::processor_bindings::brenn::processor::types,
            "brenn:processor/store@0.1.0": crate::processor_bindings::brenn::processor::store,
            "brenn:processor/log@0.1.0": crate::processor_bindings::brenn::processor::log,
            "brenn:processor/alert@0.1.0": crate::processor_bindings::brenn::processor::alert,
            "brenn:processor/config@0.1.0": crate::processor_bindings::brenn::processor::config,
            "brenn:processor/mqtt@0.1.0": crate::processor_bindings::brenn::processor::mqtt,
            "brenn:processor/tools@0.1.0": crate::processor_bindings::brenn::processor::tools,
            "brenn:processor/provides@0.1.0": crate::processor_bindings::brenn::processor::provides,
            "brenn:processor/dom@0.1.0": crate::processor_bindings::brenn::processor::dom,
            "brenn:processor/page-dom@0.1.0": crate::processor_bindings::brenn::processor::page_dom,
            "brenn:processor/bus@0.2.0": crate::processor_v0_2_bindings::brenn::processor0_2_0::bus,
            "brenn:processor/ports@0.2.0": crate::processor_v0_2_bindings::brenn::processor0_2_0::ports,
            "brenn:processor/calls@0.2.0": crate::processor_v0_2_bindings::brenn::processor0_2_0::calls,
            "brenn:processor/blobs@0.3.0": crate::processor_v0_3_bindings::brenn::processor0_3_0::blobs,
        },
        // `publish` and `outcome-port` trap on a port not declared `on mqtt`.
        imports: {
            "brenn:processor/mqtt-port@0.4.0": trappable,
        },
    });
}

mod mqtt_port;

pub use blobs::{BlobHost, BlobHostFn};
use processor_bindings::ProcessorPre;
use processor_bindings::brenn::processor::calls::CallError as CallWitError;
use processor_bindings::brenn::processor::mqtt::MqttPublishError as MqttPublishWitError;
use processor_bindings::brenn::processor::mqtt::{
    MessageLifetime as MessageLifetimeWit, TrackedPublishError as TrackedPublishWitError,
    TrackedPublishOptions as TrackedPublishWitOptions,
};
use processor_bindings::brenn::processor::ports::DeferError;
use processor_bindings::brenn::processor::ports::PublishError;
use processor_bindings::brenn::processor::provides::CompleteError as CompleteWitError;
use processor_bindings::brenn::processor::store::StoreError as ProcessorStoreError;
use processor_bindings::brenn::processor::tools::ToolError as ToolWitError;
use processor_v0_2_bindings::brenn::processor0_2_0::bus as bus_v0_2;
use processor_v0_2_bindings::brenn::processor0_2_0::calls as calls_v0_2;
use processor_v0_2_bindings::brenn::processor0_2_0::ports as ports_v0_2;
use processor_v0_4_bindings::brenn::processor0_4_0::mqtt_port as mqtt_port_wit;

// Re-export the receive-error type so callers can match on `ProcessorOutcome::Err(e)`.
pub use processor_bindings::brenn::processor::types::ReceiveError as ProcessorReceiveError;

/// Alert severity as seen at the brenn-wasm API boundary.
///
/// Mirror of the WIT `alert.severity` enum so the host-callback trait does not
/// expose bindgen-generated types across crate boundaries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GuestAlertSeverity {
    Info,
    Warning,
    Critical,
}

/// Host callback for guest-originated alerts.
///
/// `brenn-wasm` cannot depend on `brenn-lib` (where `AlertDispatcher` lives);
/// the binary crate implements this trait by wrapping `AlertDispatcher`.
/// Receives already-sanitized, already-truncated strings; the impl adds
/// component attribution.
pub trait ProcessorAlerter: Send + Sync {
    fn alert(&self, severity: GuestAlertSeverity, title: &str, body: &str);
}

/// The host's decision on one guest MQTT publish, as seen at the
/// `brenn-wasm` API boundary.
///
/// A `brenn-wasm`-local shape so the host seam ([`MqttPublisher`]) never
/// exposes a bindgen-generated WIT type, nor a type of the crate that owns the
/// admission rules. Same crate-boundary seam as `OutputAclFn` and
/// `ProcessorAlerter`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MqttAdmission {
    /// The publish may be made; the host buffers it with the activation.
    /// `response_topic` is the bare reply topic the admission parsed out of
    /// the stated reply address: `Some` exactly when `reply_topic` was stated.
    Admitted { response_topic: Option<String> },
    /// The consumer's publish ACL does not admit the target.
    NotPermitted,
    /// The payload or its properties break a rule of the target client.
    /// Diagnostic string.
    InvalidPayload(String),
    /// The stated reply topic is well formed and outside the consumer's MQTT
    /// publish ACL.
    ReplyTopicNotPermitted,
    /// The channel named as `status_to` cannot take this consumer's delivery
    /// statuses. `cause` is for the operator's log, never the guest.
    StatusChannelRefused { cause: StatusChannelRefusal },
}

/// Why a wired status channel cannot take a consumer's delivery statuses.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StatusChannelRefusal {
    /// Not a plain `brenn:` channel: another scheme, or a name outside the
    /// characters a `brenn:` status channel may use.
    NotPlainBrenn,
    /// The consumer's `brenn:` publish ACL does not cover it.
    NotCovered,
    /// The channel directory does not hold it.
    NotInDirectory,
}

impl std::fmt::Display for StatusChannelRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::NotPlainBrenn => "not a plain `brenn:` channel",
            Self::NotCovered => "not covered by the component's `brenn:` publish ACL",
            Self::NotInDirectory => "not in the channel directory",
        })
    }
}

/// How long the host keeps an MQTT message it has not yet sent, counted from
/// commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MqttPublishLifetime {
    /// Kept until sent.
    Forever,
    /// Kept this many seconds; the `mqtt` imports refuse zero before the
    /// callback runs.
    Seconds(u32),
}

/// The per-publish MQTT properties of a guest's publish, as the host hands
/// them to the [`MqttPublisher`] seam.
///
/// Like [`MqttAdmission`], this is the `brenn-wasm`-local shape at the
/// seam; the host maps it onto the bus's own publish options.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MqttPublishProps {
    /// MQTT 5 content type; `None` sends none.
    pub content_type: Option<String>,
    /// Delivery QoS as the guest sent it; [`MqttPublisher::admit`] answers
    /// `InvalidPayload` for a value above 2.
    pub qos: u8,
    /// Whether the broker retains the message.
    pub retain: bool,
    /// `Forever` for `mqtt-publish`, `Seconds` for `mqtt-publish-expiring`,
    /// as stated for `mqtt-publish-tracked`.
    pub lifetime: MqttPublishLifetime,
    /// The address of the channel the deployer wired to the guest's status
    /// port, resolved by the host; `None` when no status port was named or
    /// the named one is unwired.
    pub status_to: Option<String>,
    /// The reply topic as the guest stated it, a bare topic on the publish's
    /// own client.
    pub reply_topic: Option<String>,
}

/// Where a guest's MQTT publish goes, as the host's address parser resolved it
/// from the guest's `(client, topic)`.
///
/// `client` is the broker session the publish reaches, exactly as the ACL and
/// the session lookup see it. It, not the guest's `client` text, keys
/// everything the publish routine charges per client: the guest's two strings are
/// joined and split again by the parser, so several spellings name one session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MqttTarget {
    /// The client slug the publish goes to.
    pub client: String,
    /// The topic within that client.
    pub topic: String,
}

/// Host seam deciding a guest's MQTT publish for the `mqtt` interface.
///
/// `brenn-wasm` cannot depend on the crates that own the address parser and the
/// publish rules; the host implements this over the bus, the consumer's policy
/// and the consumer slug. Same seam as `OutputAclFn` / `ProcessorAlerter`.
///
/// Neither method performs I/O or waits. The decision is two steps so that the
/// host's one parser hands the publish routine the key it charges per client
/// before anything is charged: [`resolve`](Self::resolve) parses,
/// [`admit`](Self::admit) decides. An admitted publish is buffered with the
/// activation and committed to the client's egress channel with the
/// activation's other publishes.
///
/// Contract: neither method may panic on any *guest-supplied input* — bad
/// client/topic/payload/props must map to an `Err` from `resolve` or a refusal
/// from `admit`, never a panic, because the publish routine invokes both without
/// a `catch_unwind` boundary. A *host-side invariant violation* (a wiring bug
/// in the implementation's own plumbing, not a guest input) SHOULD panic per
/// the project posture. Out-of-tree hosts must likewise handle every guest
/// input total.
pub trait MqttPublisher: Send + Sync {
    /// Parse and validate the guest's `(client, topic)` exactly as received over
    /// the WIT boundary. No I/O and no wait. `Err` is the text of an
    /// `invalid-payload`.
    fn resolve(&self, client: &str, topic: &str) -> Result<MqttTarget, String>;

    /// Whether this consumer may publish `payload_len` bytes to a target
    /// [`resolve`](Self::resolve) returned, with `props`. No I/O, no wait,
    /// nothing spent. A QoS above 2 is `InvalidPayload`.
    fn admit(
        &self,
        target: &MqttTarget,
        payload_len: usize,
        props: &MqttPublishProps,
    ) -> MqttAdmission;
}

/// The shared form of [`MqttPublisher`] a processor holds. Callers with no MQTT
/// egress pass `None` (the `Mqtt` capability is then never linked, so the host
/// fn is unreachable; the `None` is a structural backstop).
pub type MqttPublishFn = Arc<dyn MqttPublisher>;

/// Port name → the parameter names its declaration lists, for each declared
/// port that lists any.
pub type PortParameters = std::collections::BTreeMap<String, std::collections::BTreeSet<String>>;

/// The ports a class declares `on mqtt`, each with the input port its
/// reports arrive on, where one does.
pub type MqttTypedPorts = std::collections::BTreeMap<String, Option<String>>;

/// Failure modes returned across the `ToolHost` seam.
///
/// Mirror of the WIT `tools.tool-error` variant (see `processor.wit`) so the
/// host-callback seam (`ToolHost`) never exposes a bindgen-generated WIT type —
/// and, more importantly, never a `brenn-lib`/`brenn-server` type (`brenn-wasm`
/// cannot depend on either). The binary crate builds a `ToolHost` over the native
/// `ToolRegistry` + the consumer's `AppPolicy` and maps its own `ToolError` into
/// this enum. Same crate-boundary seam as `MqttAdmission`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ToolCallError {
    /// Unknown tool OR ungranted tool — deliberately indistinguishable.
    NotGranted,
    /// ACL clause miss; the string names the offending resource.
    Denied(String),
    /// Args JSON malformed / failed the tool's arg deserialization.
    InvalidArgs(String),
    /// The caller's per-(participant, tool) rate bucket was empty (fast class).
    RateLimited,
    /// `call-fast` on an async tool, or `call-async` on a fast tool.
    WrongClass,
    /// Tool bug the host has already alerted on; stable coarse token.
    Internal(String),
    /// The call carries attachments and the tool takes none. Drawn only by a
    /// call made with attachments, after every other check passed.
    AttachmentsNotAccepted,
}

/// A validated, host-resolved async tool request awaiting the activation's
/// transactional flush.
///
/// `ToolHost::queue_async` performs the grant/ACL/tool-resolution work (which
/// needs `brenn-lib` types the guest side cannot see) and hands back these
/// already-resolved envelope pieces; `brenn-wasm` buffers them and the dispatch
/// layer publishes them iff the activation returns ok (increment 6). The guest
/// never names channels — `channel` and `reply_to` are host-resolved here.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueuedToolRequest {
    /// System request channel for the target tool (`brenn:tools/<tool>`).
    pub channel: String,
    /// The caller's implicit result inbox (`brenn:tool-results/<slug>`).
    pub reply_to: String,
    /// The request envelope body JSON (`{ v, tool, call_id, caller, args, ... }`).
    pub body_json: String,
}

/// Host seam for the `tools` WIT interface — the native tool substrate as seen
/// from `brenn-wasm`.
///
/// `Some(tool_host)` on `ProcessorLoadSpec` iff the component holds the `Tools`
/// capability (asserted at load, like `mqtt_publish`). The binary crate builds
/// the concrete impl over the `ToolRegistry` + the consumer's resolved
/// `AppPolicy`; grant/ACL/class checks and the fast-tool time budget live behind
/// this seam because they need types `brenn-wasm` cannot depend on.
///
/// Contract: neither method may panic on *guest-supplied input* — a bad
/// tool/args must map to a `ToolCallError`, never a panic (the host binding calls
/// them without a `catch_unwind` boundary). A host-side wiring invariant may
/// panic per the project posture.
pub trait ToolHost: Send + Sync {
    /// Execute a fast-class tool synchronously and return its result JSON.
    ///
    /// Runs the grant + ACL (against `args_json`) + class checks, enforces the
    /// per-tool time budget (overrun = tool-bug alert, call still returns), and
    /// dispatches to the tool's synchronous `execute`.
    fn fast_call(&self, tool: &str, args_json: &str) -> Result<String, ToolCallError>;

    /// Validate an async-class tool call and resolve it into a `QueuedToolRequest`.
    ///
    /// Runs the grant + ACL + class checks synchronously (so caller mistakes fail
    /// fast) and resolves the request/reply channels; does NOT publish — the
    /// caller buffers the returned request for transactional flush. A call
    /// `with_attachments` to a tool that takes none is, after those checks,
    /// [`ToolCallError::AttachmentsNotAccepted`].
    fn queue_async(
        &self,
        tool: &str,
        args_json: &str,
        call_id: &str,
        with_attachments: bool,
    ) -> Result<QueuedToolRequest, ToolCallError>;
}

/// Host callback for the `tools` interface. `Some` iff the `Tools` capability is
/// linked; `None` = no tool surface (the interface is then unlinked and the host
/// fns unreachable, so `None` is a structural backstop, like `mqtt_publish`).
pub type ToolHostFn = Arc<dyn ToolHost>;

/// Failure modes returned across the `ProvidesHost` seam by `complete`.
///
/// Mirror of the WIT `provides.complete-error` variant, so the seam exposes no
/// bindgen-generated type. Same crate-boundary seam as [`ToolCallError`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProvidesCallError {
    /// The id is not pending for this component — completed, expired, from
    /// before a restart, or never this component's. Indistinguishable.
    NotPending,
    /// The outcome JSON is malformed, names an error kind a provider may not
    /// produce, or exceeds the result cap. The id stays pending.
    InvalidOutcome(String),
}

/// Why [`ProvidesHost::request_attachment`] gave no hold.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RequestAttachmentRefusal {
    /// The id is not pending for this component — answered, failed, expired,
    /// abandoned by its caller, from before a restart, or never this
    /// component's. Indistinguishable.
    NotPending,
    /// The request is pending and carries no attachment of that name.
    NotAttached,
}

/// Host seam for the `provides` WIT interface — the pending-call table and the
/// native tool substrate as seen from `brenn-wasm`.
///
/// `Some(provides_host)` on `ProcessorLoadSpec` iff the component holds the
/// `Provides` capability (asserted at load, as for `tool_host`). The binary
/// crate builds the concrete impl over the pending-call table and the
/// consumer's tool grants; checking that an id is pending for *this* component
/// lives behind this seam.
///
/// Contract: no method may panic on guest-supplied input — an unknown id,
/// malformed outcome or bad tool/args maps to a typed error. A host-side wiring
/// invariant may panic per the project posture.
pub trait ProvidesHost: Send + Sync {
    /// Answer the pending request `id` with `outcome_json`
    /// (`{"ok": value}` / `{"err": {"kind", "detail"}}`) and `attachments`,
    /// which an `err` outcome may not carry. Immediate: the waiting caller is
    /// answered before this returns, and an accepted completion holds the
    /// blobs from then on.
    fn complete(
        &self,
        id: &str,
        outcome_json: &str,
        attachments: HeldAttachments,
    ) -> Result<(), ProvidesCallError>;

    /// `ToolHost::queue_async` on behalf of the user whose request `serving`
    /// is. Does NOT publish — the caller buffers the returned request for the
    /// activation's transactional flush, exactly as for `call-async`.
    fn queue_async_for(
        &self,
        serving: &str,
        tool: &str,
        args_json: &str,
        call_id: &str,
        with_attachments: bool,
    ) -> Result<QueuedToolRequest, ToolCallError>;

    /// A hold on attachment `name` of the request `id`, when `id` is pending
    /// for this component.
    fn request_attachment(
        &self,
        id: &str,
        name: &str,
    ) -> Result<BlobHold, RequestAttachmentRefusal>;

    /// Whether `id` is pending for this component: true exactly where
    /// `complete` would not refuse it `NotPending`. Changes nothing.
    ///
    /// The provider kit drops, unbuilt and unissued, every call of a request
    /// this answers `false` for. An implementation that tracks no requests
    /// answers `true` for the ids it hands the component, or the component
    /// issues no call for them.
    fn is_pending(&self, id: &str) -> bool;

    /// What the requests pending for this component weigh, for the fuel of
    /// the activation about to run. `new_requests` are the bodies of the
    /// requests that activation is handed new; each is a request body the
    /// host wrote, and a request whose id one of them carries adds nothing,
    /// its body and attachments being counted with its message. An
    /// implementation that tracks no requests answers an empty load.
    fn pending_load(&self, new_requests: &[&MessageBody]) -> PendingLoad;
}

/// The weight of the requests the host holds pending for one component, read
/// once before an activation runs.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PendingLoad {
    /// The summed body length of the pending requests not handed new.
    pub body_bytes: u64,
    /// One reference per distinct blob each pending request not handed new
    /// holds.
    pub attachments: Vec<brenn_envelope::BlobRef>,
}

/// Host callback for the `provides` interface. `Some` iff the `Provides`
/// capability is linked; `None` = the interface is unlinked and its host fns
/// unreachable, a structural backstop like [`ToolHostFn`].
pub type ProvidesHostFn = Arc<dyn ProvidesHost>;

/// One `call` port of a component, resolved to the peer it reaches.
///
/// The document is the only source of call wiring, so this table is complete:
/// a declared port absent from it is one the deployer left unbound, and the
/// guest is answered `unwired`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProcessorCallTarget {
    /// The peer consumer's slug, as the host looks it up.
    pub target_slug: String,
    /// The peer's declared `sync` port that answers.
    pub target_port: String,
}

/// Host callback performing one synchronous call to a peer component.
///
/// The seam between this crate and whatever owns the other consumers: it takes
/// the target slug and port, the request body and the call chain the callee
/// must be handed, and answers with [`SyncAnswer`]. Blocking is the caller's
/// business — the guest is already stopped on the stack, and the backend runs
/// every activation on a blocking thread.
///
/// Contract: it MUST NOT panic on guest-supplied input. A body the callee
/// cannot take, a peer that is gone, a peer that trapped — each is a
/// [`SyncAnswer`] variant, never a panic, because [`ProcessorData::do_call`]
/// invokes it without a `catch_unwind` boundary. Same seam as
/// [`MqttPublishFn`] and [`ToolHostFn`].
pub type SyncCallerFn = Arc<
    dyn Fn(&str, &str, MessageBody, &[String]) -> brenn_activation::sync::SyncAnswer + Send + Sync,
>;

/// Cap + debug-escape a guest-controlled port name for safe logging, using the
/// `{:?}`-quoted form.
///
/// Thin wrapper over [`brenn_common::sanitize_untrusted_str`] with the
/// `PROCESSOR_MAX_PORT_NAME_LOG_BYTES` output cap, wrapped in quotes. The shared
/// function bounds the escaped output and appends its own truncation marker
/// (inside the quotes) when input is dropped, so a hostile guest cannot emit a
/// multi-megabyte log line or inject ANSI escapes.
fn cap_guest_for_log(raw: &str) -> String {
    format!(
        "\"{}\"",
        sanitize_untrusted_str(raw, PROCESSOR_MAX_PORT_NAME_LOG_BYTES)
    )
}

/// Epoch ticker interval: how often the epoch is incremented.
const PROCESSOR_EPOCH_TICK_MS: u64 = 100;

/// Epoch deadline ticks per activation (300 × 100 ms ≈ 30 s wall).
const PROCESSOR_EPOCH_DEADLINE_TICKS: u64 = 300;

// The floor and the three rates are figures of one instance
// (`ProcessorLoadSpec::fuel`), set by whoever configures the host. The
// constants below are the standard figures, and no instance runs on less: a
// guest cannot learn a limit at run time, so a component's bounds are compiled
// in against the figures it was measured on. The byte caps and guest memory
// are constants of the host. The epoch deadline bounds an activation's running
// time whatever its figures.

/// Fuel per envelope in an activation's windows.
///
/// At 10M instructions per envelope entry and a default window of 32
/// entries this gives 320M instructions — comfortably above any reasonable
/// stateless JSON-processing loop, well below a CPU-spin blowup.
pub const PROCESSOR_FUEL_PER_ENVELOPE: u64 = FuelFigures::STANDARD.per_envelope;
/// Minimum fuel even for an empty window (startup/invocation overhead).
pub const PROCESSOR_FUEL_MINIMUM: u64 = FuelFigures::STANDARD.minimum;
/// Fuel added per byte of attachment on the new messages of an activation of
/// a component granted `blobs`.
///
/// An attachment is input the envelope count does not weigh, and a component
/// that reads a blob needs CPU in proportion to its size; it cannot learn its
/// fuel or refuse by size before a trap. The figure is sized on a component
/// that holds an attachment whole and parses it in the guest. At 19/28 of the
/// grant, the margin a component's bounds are held to, 256 leaves 173.7 a
/// byte beyond the floor. Measured on the real host: `GmailBody`'s costliest
/// test shape in fuel, an answer of many one-character HTML parts at its
/// bound, completes on about 125 fuel per byte of the answer, floor included;
/// `GmailAttachment`'s base64url decode, read and written through the kit by
/// range, about 79 per byte of the encoded answer.
/// A parse costlier than 173.7 a byte is covered only while the floor makes
/// up the difference, so a component that parses an attachment measures its
/// bound against the grant. Forwarding a blob costs no fuel.
pub const PROCESSOR_FUEL_PER_ATTACHMENT_BYTE: u64 = FuelFigures::STANDARD.per_attachment_byte;
/// Fuel added per byte of body (`MessageBody::len()`) on the new messages of
/// an activation, for every component whatever its grants, and per byte of
/// the body of each request the host holds pending for a providing component
/// and does not hand it new.
///
/// A body is input the envelope count does not weigh: the guest validates,
/// copies and parses every byte of it, and a component that builds from a
/// request's arguments works through them again. Measured on the real host
/// under production limits, on `processor-kit-file-test`'s `KitBodyPut` at
/// 65,536 and 393,216 bytes of body, in the activation that receives,
/// parses, plans, builds and issues a request and in the one that settles
/// earlier answers and builds queued requests out of the backlog: the
/// costliest slope was the arriving activation on a `text` of one `a` and
/// then line feeds, 137.1 fuel a byte. At 19/28 of the grant, the margin a
/// component's bounds are held to, 256 leaves 173.7 a byte.
///
/// The figure is for a guest on the byte-carrying contract, which is handed
/// the body's bytes as they are. A string-contract guest is handed them
/// escaped inside JSON, up to six for one; it is granted the same fuel and no
/// margin is stated for it.
///
/// The rate was sized on arguments that are strings. Arguments that are
/// dense JSON cost more to parse: about 212 fuel a byte for an array of `0`s,
/// 163 for an array of empty arrays and 654 for an object of distinct
/// three-character keys, the last measured two requests an activation, close
/// to the guest's memory limit, and so an upper figure. The standard rate
/// claims no margin for such arguments, which reach a guest inside an array,
/// object or untyped property a tool declares, or from a component caller. A
/// class whose tools take them can declare a higher rate, which pays for the
/// parse and not for the memory it takes
/// (`dense-request-arguments-outgrow-guest` in `TODO.md`).
pub const PROCESSOR_FUEL_PER_BODY_BYTE: u64 = FuelFigures::STANDARD.per_body_byte;

/// The new envelopes of `window` as the fuel rule weighs them. A window whose
/// `new_from` passes its length is the guest's to refuse as a host invariant
/// violation, and is weighed here as delivering nothing new.
fn new_for_fuel(window: &HostPortWindow) -> &[Arc<MessageEnvelope>] {
    window.checked_new_envelopes().unwrap_or_default()
}

/// The summed body length of the new messages of `activation`'s input
/// windows, on every port. Context messages add nothing: their bytes were
/// weighed on the activation that delivered them new.
fn new_body_bytes(activation: &HostActivation) -> u64 {
    activation
        .ports
        .iter()
        .flat_map(new_for_fuel)
        .fold(0u64, |sum, envelope| {
            sum.saturating_add(envelope.body.len() as u64)
        })
}

/// The summed size of the attachments on the new messages of `activation`'s
/// input windows, plus every blob in `pending`. Context messages add nothing.
/// A new message's attachments count as given, one blob under two names
/// twice. `pending` holds the attachments of the pending requests not handed
/// new, so a request both new and pending counts once, with its message, and
/// a blob held by several requests counts once for each.
fn attachment_bytes(activation: &HostActivation, pending: &[brenn_envelope::BlobRef]) -> u64 {
    activation
        .ports
        .iter()
        .flat_map(new_for_fuel)
        .flat_map(|envelope| envelope.attachments.iter())
        .map(|(_, blob)| blob)
        .chain(pending)
        .fold(0u64, |sum, blob| sum.saturating_add(blob.size))
}

/// The bodies of the requests `activation` hands a provider new: the new
/// envelopes of its `tool-requests` window, and nothing on any other port.
fn new_request_bodies(activation: &HostActivation) -> Vec<&MessageBody> {
    activation
        .ports
        .iter()
        .filter(|pw| pw.port == brenn_envelope::addressing::TOOL_REQUEST_INPUT_PORT)
        .flat_map(new_for_fuel)
        .map(|envelope| &envelope.body)
        .collect()
}

/// The fuel `activation` runs on by `figures`, asking `provides`, when the
/// component has that seam, for the load of its pending requests.
fn seam_fuel(
    figures: &FuelFigures,
    activation: &HostActivation,
    blobs_granted: bool,
    provides: Option<&dyn ProvidesHost>,
) -> u64 {
    let pending = provides.map(|host| host.pending_load(&new_request_bodies(activation)));
    activation_fuel(figures, activation, blobs_granted, pending.as_ref())
}

/// `numerator / denominator` of `fuel`, rounded down, `u64::MAX` where the
/// share passes it.
///
/// # Panics
///
/// If `denominator` is zero.
fn fuel_share(fuel: u64, numerator: u64, denominator: u64) -> u64 {
    assert!(denominator > 0, "a fuel share needs a nonzero denominator");
    let share = u128::from(fuel) * u128::from(numerator) / u128::from(denominator);
    u64::try_from(share).unwrap_or(u64::MAX)
}

/// The fuel `activation` runs on: [`processor_fuel`] by `figures` over its
/// envelope count, its new bodies, the `pending` load a providing component's
/// host reports and, when `blobs_granted`, the attachment bytes new and
/// pending.
fn activation_fuel(
    figures: &FuelFigures,
    activation: &HostActivation,
    blobs_granted: bool,
    pending: Option<&PendingLoad>,
) -> u64 {
    let total_envelopes: usize = activation.ports.iter().map(|pw| pw.envelopes.len()).sum();
    let pending_attachments = pending.map_or(&[][..], |load| load.attachments.as_slice());
    processor_fuel(
        figures,
        total_envelopes,
        new_body_bytes(activation),
        pending.map_or(0, |load| load.body_bytes),
        blobs_granted.then(|| attachment_bytes(activation, pending_attachments)),
    )
}

/// An activation's fuel by an instance's `figures`:
///
/// ```text
/// max(minimum, per_envelope × total_envelopes)
///   + per_body_byte × min(new_body_bytes + pending_body_bytes,
///                         PROCESSOR_MAX_MEMORY_BYTES)
///   + per_attachment_byte × min(attachment_bytes,
///                               PROCESSOR_MAX_BLOB_BYTES_WRITTEN_PER_ACTIVATION)
///                                               (granted `blobs` only)
/// ```
///
/// `attachment_bytes` is `None` for a component without the grant, which
/// gains nothing whatever its messages carry. The caps bound what bytes add
/// at any rate: body bytes, new and pending together, count up to the most a
/// guest's memory can hold, whatever a deployment sets for the bus cap, the
/// window depths, the ports or the requests a provider holds, and attachment
/// bytes up to the activation's blob write bound. Every product and sum
/// saturates: no cap bounds the number of ports, nor a figure.
pub fn processor_fuel(
    figures: &FuelFigures,
    total_envelopes: usize,
    new_body_bytes: u64,
    pending_body_bytes: u64,
    attachment_bytes: Option<u64>,
) -> u64 {
    let envelopes = figures
        .minimum
        .max(figures.per_envelope.saturating_mul(total_envelopes as u64));
    let bodies = new_body_bytes
        .saturating_add(pending_body_bytes)
        .min(PROCESSOR_MAX_MEMORY_BYTES as u64)
        .saturating_mul(figures.per_body_byte);
    let attachments = attachment_bytes.map_or(0, |bytes| {
        bytes
            .min(PROCESSOR_MAX_BLOB_BYTES_WRITTEN_PER_ACTIVATION)
            .saturating_mul(figures.per_attachment_byte)
    });
    envelopes.saturating_add(bodies).saturating_add(attachments)
}
// TODO(guest-memory-and-fuel-fixed-constants): decide whether guest memory
// rises.
/// Maximum memory a guest may grow to (bytes). 16 MiB per activation.
///
/// Cap excess is a deterministic trap: `trap_on_grow_failure(true)` is set on
/// the processor store limiter, so `memory.grow` raises a trap (never returns
/// -1) when the guest attempts to exceed this bound. The activation resolves to
/// `ProcessorOutcome::Trap` regardless of the guest's allocator behavior.
pub const PROCESSOR_MAX_MEMORY_BYTES: usize = 16 * 1024 * 1024;
/// Maximum elements **per table** a processor guest's store may hold. wasmtime's
/// `table_elements` ceiling is applied to each table individually (wasmtime 48
/// `StoreLimitsBuilder::table_elements` docs), NOT as a store-wide total.
pub const PROCESSOR_MAX_TABLE_ELEMENTS: usize = 65_536;
/// Maximum WASM instances a processor guest's store may hold.
pub const PROCESSOR_MAX_INSTANCES: usize = 16;
/// Maximum number of WASM tables a processor guest's store may hold.
pub const PROCESSOR_MAX_TABLES: usize = 64;
/// Maximum number of linear memories a processor guest's store may hold.
///
/// `PROCESSOR_MAX_MEMORY_BYTES` is a *per-memory* ceiling, so the aggregate linear
/// memory a store can hold is `memories × memory_size`. Without this cap wasmtime's
/// default of 10,000 memories applies and that aggregate is nominally 156 GiB.
/// At 16 (matching `PROCESSOR_MAX_INSTANCES`) the worst case is 16 × 16 MiB =
/// 256 MiB, transient, per serialized activation. With multi-memory outside the
/// guest feature envelope a guest gets at most one memory per module instance, so
/// the instance cap bites first in practice — this states the bound rather than
/// leaving it emergent.
pub const PROCESSOR_MAX_MEMORIES: usize = 16;
/// Maximum length of a guest-supplied port name in the `publish` import.
///
/// Port names from a guest are wholly guest-controlled and must be bounded before
/// logging to prevent multi-megabyte log lines. Config-validated port names are
/// always ≤ this limit; unrecognized longer names are truncated in the log.
pub const PROCESSOR_MAX_PORT_NAME_LOG_BYTES: usize = 256;
/// Maximum `log.log` calls per activation (256).
///
/// Bounds log-flood DoS from hostile or buggy out-of-tree components. Calls
/// beyond this quota are dropped; the suppressed count is emitted as a single
/// post-activation `warn` (not one warn per dropped call).
pub const PROCESSOR_MAX_LOG_CALLS_PER_ACTIVATION: usize = 256;
/// Maximum `alert.alert` calls per activation (4).
///
/// Alerts page a human and are expensive; more than 4 per activation is
/// pathological and would consume process-wide rate-limit budget needed for host
/// alerts. Suppressed counts follow the same post-activation warn as logs.
pub const PROCESSOR_MAX_ALERT_CALLS_PER_ACTIVATION: usize = 4;
/// Maximum bytes in a guest-supplied log message (4 KiB).
pub const PROCESSOR_MAX_LOG_MESSAGE_BYTES: usize = 4096;
/// Maximum bytes in a guest-supplied alert title (256 B).
pub const PROCESSOR_MAX_ALERT_TITLE_BYTES: usize = 256;
/// Maximum bytes in a guest-supplied alert body (4 KiB).
pub const PROCESSOR_MAX_ALERT_BODY_BYTES: usize = 4096;
/// Maximum bytes in a guest-supplied trap/error diagnostic string (4 KiB).
///
/// Applied at `sanitize_untrusted_str` call sites in the binary crate where trap messages
/// and `ReceiveError` diagnostics (guest-controlled strings) are sanitized before being
/// logged and included in alert bodies. Kept distinct from `PROCESSOR_MAX_LOG_MESSAGE_BYTES`
/// and `PROCESSOR_MAX_ALERT_BODY_BYTES` because trap/err diagnostics are a separate signal
/// path and the cap may diverge from the interactive log/alert caps in the future.
pub const PROCESSOR_MAX_DIAG_BYTES: usize = 4096;

/// Maximum bytes in a guest-supplied `tools` `args-json` (64 KiB, both classes).
///
/// A guest-controlled argument blob; over-cap is a permanent `invalid-args` (never
/// forwarded to a tool). The cap is fixed, not a setting, and is checked here
/// only, at the guest import, on a component's own `args-json`. A body larger
/// than it travels as an attachment of the call, the form the provider kit
/// builds (`Body::Built`). A larger cap would still carry a body as text inside
/// JSON, and a guest cannot learn a deployment's limit at run time, so a setting
/// would lift nothing until every component also learned it. It does not size a
/// provider's request window: a request to a provided tool is bounded by
/// `[messaging] max_body_bytes` on the whole request body.
pub const PROCESSOR_MAX_TOOL_ARGS_BYTES: usize = 64 * 1024;
/// Maximum bytes in a fast-tool result JSON returned to the guest (256 KiB).
///
/// Over-cap is a *tool bug*: the host returns `internal` and alerts (a tool must
/// not hand a guest an unbounded result). Async results are bounded separately on
/// the executor side (increment 6).
pub const PROCESSOR_MAX_FAST_TOOL_RESULT_BYTES: usize = 256 * 1024;
/// Maximum fast-tool calls per activation (64).
///
/// Bounds host-fn flood from a hostile or buggy component. Calls beyond the cap
/// return `internal`; the overflow is surfaced as a single post-activation warn
/// (same family as the publish/log per-activation quotas). `call-async` and
/// `provides.call-async-for` count against the same cap. Buffered async calls
/// ride the publish gate's entry ceiling with the port publishes, so the cap is
/// held to half of `brenn_budget::MAX_PUBLISHES_PER_ACTIVATION`: an activation
/// that spends every call still has half its publishes.
pub const PROCESSOR_MAX_FAST_TOOL_CALLS_PER_ACTIVATION: usize = 64;
const _: () = assert!(
    2 * PROCESSOR_MAX_FAST_TOOL_CALLS_PER_ACTIVATION <= brenn_budget::MAX_PUBLISHES_PER_ACTIVATION,
    "an activation's nested calls must fit in half of its publish budget"
);
/// Maximum `provides.complete` calls per activation (2 × the most completes one
/// activation can owe).
///
/// A `complete` is called once per delivered request (`tool-requests`, a window
/// never deeper than [`PROVIDER_CONCURRENCY_CEILING`]), once per delivered
/// result that carries `serving` (`tool-results`, a window the operator may
/// deepen to [`WINDOW_DEPTH_CEILING`]), and once per request a
/// `brenn-provider-kit` provider holds in its backlog and answers when it can
/// no longer be served (never more than the request window). Live or stale,
/// each costs one call, and `invalid-outcome` allows one retry. A call past
/// this is a guest looping on `complete`, and traps the activation.
pub const PROCESSOR_MAX_COMPLETE_CALLS_PER_ACTIVATION: usize =
    2 * (2 * PROVIDER_CONCURRENCY_CEILING + WINDOW_DEPTH_CEILING) as usize;
/// Maximum bytes in a guest-supplied `provides.complete` `outcome-json`
/// (512 KiB, the registry's async result cap).
///
/// Bounds the text before any host parses it: over-cap is `invalid-outcome`
/// and never reaches the provides host, so the id stays pending. Duplicated
/// across the crate boundary because `brenn-wasm` cannot depend on the
/// registry; the registry asserts the two agree.
pub const PROCESSOR_MAX_COMPLETE_OUTCOME_BYTES: usize = 512 * 1024;

/// The largest single `blobs` read, in bytes. A guest has 16 MiB of memory, so
/// a megabyte per call leaves it room for several ranges at once. Host policy,
/// reported to the guest by `blobs.limits`.
pub const PROCESSOR_MAX_BLOB_READ_BYTES: u32 = 1024 * 1024;

/// The largest single `blobs` write, in bytes; host policy, as
/// [`PROCESSOR_MAX_BLOB_READ_BYTES`].
pub const PROCESSOR_MAX_BLOB_WRITE_BYTES: u32 = 1024 * 1024;

/// The most `blob` and `writer` handles one activation may hold live at once.
/// A sealed writer passes its slot to the blob it became; dropping a handle
/// frees one.
pub const PROCESSOR_MAX_BLOB_HANDLES: usize = 64;

/// The most calls of `open`, `read`, `create`, `write` and `seal` one
/// activation may make, refused or not: the flood bound on blob calls.
pub const PROCESSOR_MAX_BLOB_CALLS_PER_ACTIVATION: usize = 4096;

/// The most bytes one activation may write to blobs, summed over every
/// accepted write's length, so rewrites count. A writer does not outlive its
/// activation, so no component can create a blob larger than this.
// `docs/message-bus.md` (blob bounds), `docs/security-posture.md` (what bounds
// one activation) and the header of `wit/processor-0.3.wit` state this figure
// as 64 MiB.
// TODO(blob-budget-per-component): this bounds one activation; nothing bounds
// one component's share of the store's budget over many.
pub const PROCESSOR_MAX_BLOB_BYTES_WRITTEN_PER_ACTIVATION: u64 = 64 * 1024 * 1024;

// ---------------------------------------------------------------------------
// Replay-world resource-bound constants.
//
// The replay check runs an operator-supplied guest on every inbound webhook POST
// (external/untrusted input). These constants mirror the processor world's proven
// bounding mechanism — fuel, epoch deadline, and store limits — onto the replay
// engine and store. A replay check is a single fixed-shape KV-backed nonce/timestamp
// operation (no per-envelope window), so the fuel budget is flat (not scaled) and the
// wall budget is tighter than the processor's multi-envelope window.
// ---------------------------------------------------------------------------

/// Replay epoch ticker interval: how often the replay engine's epoch is incremented.
/// Same cadence as the processor world (`PROCESSOR_EPOCH_TICK_MS`).
///
/// Crate-private — an internal ticker detail with no external consumer, matching the
/// processor precedent (`PROCESSOR_EPOCH_TICK_MS` is also `const`, not `pub const`).
const REPLAY_EPOCH_TICK_MS: u64 = 100;

/// Replay epoch deadline ticks per check (300 × 100 ms ≈ 30 s wall budget).
///
/// The epoch deadline is wall clock over the whole guest call, *including* the time the
/// guest is parked in a host import doing SQLite work, so it is not a guest-CPU budget:
/// `REPLAY_FUEL` bounds instructions executed and is the instrument for a spinning guest,
/// while this deadline must cover honest host I/O as well as guest stalls.
///
/// What the budget is *not* sized by: the check's own cost. Measured on a developer host,
/// the honest worst case — the cap-scan/prune walk at the high end of a full 1024-nonce
/// window — is 69 ms for the most expensive single check and 8.3 ms mean over 1024
/// sequential accepts. Even at the widest local-to-runner factor this repo has measured
/// (~21x, `surface/server/BUILD.bazel`) that is ~1.5 s, and the CI runner nonetheless
/// trapped these checks at a 5 s deadline. So the binding terms are the two things that
/// stop the guest without costing it instructions: `store::KV_BUSY_TIMEOUT_MS`, a single
/// honest contended-write wait the guest is parked in for its whole duration, and
/// descheduling — the epoch ticker is a free-running thread, so it keeps counting while a
/// loaded runner starves the guest thread. Hence a budget that is a multiple of the lock
/// wait rather than a multiple of the check cost:
/// `replay_wall_budget_clears_the_store_lock_wait` asserts the floor mechanically.
/// The direction to be wrong in matters — a budget under the honest wall time makes
/// production `check` panic on legitimate traffic, which the webhook route re-raises as
/// a 500.
///
/// The cost of the margin: `ReplayComponent::check` runs while the request holds the
/// per-endpoint mutex, so this deadline is also the head-of-line blocking window for every
/// inbound webhook on that endpoint — a wedged guest takes the endpoint out for this long
/// per request, with nothing shedding in front of it. Tighter is strictly better for that
/// window and strictly worse for false traps; 30 s is 6x the lock-wait floor, which leaves
/// room for one wait plus a starved guest thread and is the smallest bucket that does.
///
/// Not operator-configurable.
///
/// TODO(replay-epoch-host-io): charge only guest execution against this budget — pause or
/// re-arm the epoch deadline around host store imports — so the guest-misbehavior bound
/// stops having to be sized for worst-case honest SQLite I/O.
///
/// Crate-private — an internal tuning detail with no external consumer, matching the
/// processor precedent (`PROCESSOR_EPOCH_DEADLINE_TICKS` is also `const`, not `pub const`).
/// Tests drive the epoch path with a literal `1`-tick deadline via `check_with_limits`,
/// so they do not import this constant.
const REPLAY_EPOCH_DEADLINE_TICKS: u64 = 300;

/// Fixed per-call fuel for a replay check (320M instructions).
///
/// A replay check is a single fixed-shape operation (no per-envelope window), so a flat
/// budget is correct — there is no envelope count to scale by. 320M is ≈ 5.5× the
/// measured honest worst case (a cap-scan/prune walk over a full 1024-nonce window),
/// and still finite — a CPU-spinning guest exhausts it well within the epoch window,
/// and `REPLAY_EPOCH_DEADLINE_TICKS` is the wall-clock backstop. That worst case is
/// `REPLAY_MEASURED_WORST_CASE_FUEL`, and
/// `replay_fuel_budget_clears_the_measured_worst_case` holds the ratio.
pub const REPLAY_FUEL: u64 = 320_000_000;

/// Maximum memory a replay guest may grow to (bytes). 16 MiB per check.
///
/// Same as `PROCESSOR_MAX_MEMORY_BYTES`. A replay guest holds only the request body plus
/// small KV scratch; 16 MiB is generous. Cap excess is a deterministic trap:
/// `trap_on_grow_failure(true)` is set on the replay store limiter, so `memory.grow`
/// raises a trap (never returns -1) when the guest attempts to exceed this bound.
pub const REPLAY_MAX_MEMORY_BYTES: usize = 16 * 1024 * 1024;

/// Maximum elements **per table** a replay guest's store may hold. Same as the processor
/// world; bounds structural growth with no honest reason to differ.
pub const REPLAY_MAX_TABLE_ELEMENTS: usize = 65_536;

/// Maximum WASM instances a replay guest's store may hold. Same as the processor world.
pub const REPLAY_MAX_INSTANCES: usize = 16;

/// Maximum number of WASM tables a replay guest's store may hold. Same as the processor world.
pub const REPLAY_MAX_TABLES: usize = 64;

/// Maximum number of linear memories a replay guest's store may hold. Same as the
/// processor world; see `PROCESSOR_MAX_MEMORIES` for the aggregate-bound reasoning.
pub const REPLAY_MAX_MEMORIES: usize = 16;

/// The store resource limiter every replay check runs under.
///
/// One place, so the caps a test asserts are the caps a guest runs against —
/// the replay twin of `processor_store_limits`. `trap_on_grow_failure` makes an
/// over-cap `memory.grow` / `table.grow` a deterministic trap instead of a `-1`
/// the guest could paper over.
pub fn replay_store_limits() -> StoreLimits {
    replay_store_limits_with_memory(REPLAY_MAX_MEMORY_BYTES)
}

/// `replay_store_limits` with the per-memory ceiling replaced by `memory_size`.
///
/// One builder behind both the production limiter and `check_with_memory_limit`,
/// so every cap but `memory_size` is spelled once.
fn replay_store_limits_with_memory(memory_size: usize) -> StoreLimits {
    StoreLimitsBuilder::new()
        .memory_size(memory_size)
        .memories(REPLAY_MAX_MEMORIES)
        .table_elements(REPLAY_MAX_TABLE_ELEMENTS)
        .instances(REPLAY_MAX_INSTANCES)
        .tables(REPLAY_MAX_TABLES)
        .trap_on_grow_failure(true)
        .build()
}

// ── Replay budget floors ──────────────────────────────────────────────────────
//
// The two replay budgets are sized against numbers that live outside their own
// declarations — the store's lock wait and a measured honest worst case — and
// crossing either floor turns legitimate webhook traffic into a trap, a panic and
// a 500. Timing tests cannot catch that: the honest worst case runs well inside
// both budgets on developer hardware whatever the constants say, which is how a
// 5 s wall budget survived until a slow CI runner hit it. These const asserts fail
// at compile time on the edit instead.

/// Instructions the honest worst-case replay check was measured at (a cap-scan /
/// prune walk over a full 1024-nonce window), the number `REPLAY_FUEL`'s
/// rationale is derived from.
#[cfg(test)]
const REPLAY_MEASURED_WORST_CASE_FUEL: u64 = 58_600_000;

#[cfg(test)]
mod replay_budget_floor_tests {
    use super::*;
    use crate::store::KV_BUSY_TIMEOUT_MS;

    /// The wall budget clears one full store lock wait with at least as much again
    /// left for the guest's own honest work.
    #[test]
    fn replay_wall_budget_clears_the_store_lock_wait() {
        const { assert!(REPLAY_EPOCH_DEADLINE_TICKS * REPLAY_EPOCH_TICK_MS >= 2 * KV_BUSY_TIMEOUT_MS) };
    }

    /// The fuel budget stays at least 2x the measured honest worst case, and stays
    /// finite enough that a spinning guest exhausts it inside the wall budget.
    #[test]
    fn replay_fuel_budget_clears_the_measured_worst_case() {
        const { assert!(REPLAY_FUEL >= 2 * REPLAY_MEASURED_WORST_CASE_FUEL) };
        const { assert!(REPLAY_FUEL <= 100 * REPLAY_MEASURED_WORST_CASE_FUEL) };
    }
}

/// One buffered publish from a guest activation.
#[derive(Debug)]
pub struct ProcessorPublish {
    /// Logical port name (carried for logging only; channel address is resolved).
    pub port: String,
    /// Resolved channel address (attenuation-resolved at buffer time).
    pub channel_address: String,
    /// Message body.
    pub body: MessageBody,
    /// Urgency for this publish: guest-supplied (via `publish-with-urgency`) or
    /// the port's configured default (via `publish`).
    pub urgency: ProcessorUrgency,
    /// Reply channel address, set only for async tool-call requests (the caller's
    /// result inbox `brenn:tool-results/<slug>`). `None` for ordinary port
    /// publishes. The host resolves this address to a channel reference at flush.
    pub reply_to: Option<String>,
    /// Requested release time (epoch milliseconds UTC) for a deferred publish, or
    /// `None` for an immediate one. A value at or before flush time publishes
    /// immediately; a future value parks until it. Set only via
    /// `ports.publish-deferred`.
    pub deliver_after: Option<u64>,
    /// The blobs the message names, held from the buffering call until the
    /// flush hands them to the store. Empty for a `ports` publish and an async
    /// tool request, which carry no attachments.
    pub attachments: HeldAttachments,
    /// The id the message is committed under, minted at the call where the
    /// guest is answered one; `None` lets the store mint it.
    pub message_id: Option<Uuid>,
    /// The per-publish parameters, name to value; empty for a publish that
    /// gave none.
    pub parameters: PublishParameters,
    /// `Some` for an `mqtt` publish, and for a publish on a port typed to
    /// MQTT that stated an option; `None` for every other publish.
    pub mqtt: Option<ProcessorMqtt>,
}

impl ProcessorPublish {
    /// The `mqtt` publish this entry is, if it is one.
    pub fn mqtt_publish(&self) -> Option<&ProcessorMqttPublish> {
        match &self.mqtt {
            Some(ProcessorMqtt::Publish(mqtt)) => Some(mqtt),
            Some(ProcessorMqtt::Port(_)) | None => None,
        }
    }

    /// The options its publisher stated on a port typed to MQTT, if any.
    pub fn mqtt_port_options(&self) -> Option<&MqttPortOptions> {
        match &self.mqtt {
            Some(ProcessorMqtt::Port(options)) => Some(options),
            Some(ProcessorMqtt::Publish(_)) | None => None,
        }
    }
}

/// What a buffered publish states about MQTT.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProcessorMqtt {
    /// An `mqtt` publish: where it goes and how. `channel_address` is then
    /// the client's egress channel and `port` a log label.
    Publish(ProcessorMqttPublish),
    /// The options a publisher on a port typed to MQTT stated, at least one.
    /// `channel_address` is then the port's channel.
    Port(MqttPortOptions),
}

/// Where a buffered `mqtt` publish goes and with what MQTT properties.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProcessorMqttPublish {
    /// The client and topic the host's parser resolved.
    pub target: MqttTarget,
    /// The guest's QoS, retain flag, content type and lifetime, and the
    /// host-resolved `status_to`.
    pub props: MqttPublishProps,
    /// The bare reply topic the admission parsed, sent as the MQTT 5 Response
    /// Topic.
    pub response_topic: Option<String>,
}

/// One buffered deferred-message control op from a guest activation.
///
/// Named by `(port, index)` where `index` is a position into the deferred-window
/// this activation delivered for `port`. The host resolves the index to a parked
/// message identity captured in the activation's snapshot at flush; `brenn-wasm`
/// itself never sees message identities, so it carries only the port + index the
/// guest named. Buffered like [`ProcessorPublish`] and applied atomically iff the
/// guest returns ok.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProcessorDeferredOp {
    /// Cancel the parked message at `index` in `port`'s deferred window.
    Cancel { port: String, index: u32 },
    /// Edit the parked message at `index` in `port`'s deferred window. `body`
    /// (content type and bytes together) and `deliver_after` are each `Some` to
    /// change, `None` to leave alone.
    Edit {
        port: String,
        index: u32,
        body: Option<MessageBody>,
        deliver_after: Option<u64>,
    },
}

/// Logical port label carried on the `ProcessorPublish` synthesized from an async
/// tool-call request (there is no bound output port — the request rides the
/// activation's transactional flush). Logging only; the channel address is the
/// resolved `brenn:tools/<tool>` request channel.
const TOOL_REQUEST_LOG_PORT: &str = "<async-tool-request>";

/// Logical port label carried on the `ProcessorPublish` of an `mqtt` publish,
/// which names no output port. Logging only; the channel address is the
/// client's egress channel.
const MQTT_PUBLISH_LOG_PORT: &str = "<mqtt-publish>";

/// Urgency as carried through the host buffer — mirrors the WIT `ports.urgency` enum.
///
/// Defined here (at the `brenn-wasm` API boundary) so callers don't depend on
/// bindgen-generated types. Maps 1:1 to `brenn_lib::messaging::Urgency` at the
/// `publish_from_wasm` call site in `brenn`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProcessorUrgency {
    VeryLow,
    Low,
    Normal,
    High,
}

use brenn_budget::{
    ActivationGate, DeferRefusalKind, GateRefusal, PublishCheck, PublishRefusalKind,
    check_deliver_after, defer_refusal_kind, publish_refusal_kind, seed_sink_budget,
};
/// The publish-budget vocabulary, re-exported: this crate's public API hands
/// out `SinkBudget`s and charges `MILLITOKENS_PER_PUBLISH` per publish, so the
/// names stay reachable from here. The definitions live in `brenn-budget`,
/// which every host that mints activations reads — the wasmtime host below, the
/// bus config resolver, and the surface kernel.
pub use brenn_budget::{MILLITOKENS_PER_PUBLISH, SinkBudget};

/// Resolved output-port binding plus its per-sink publish budget.
pub struct OutputPortSpec {
    /// Resolved channel address (the full `brenn:<name>` form).
    pub channel_address: String,
    /// Default urgency for publishes on this port (guest may override per call).
    pub default_urgency: ProcessorUrgency,
    /// Per-sink token-bucket budget for this port.
    pub budget: SinkBudget,
    /// Whether the bound channel may carry non-text bodies. A non-text publish
    /// or deferred edit on a port whose channel may not is refused.
    pub non_text: bool,
}

/// Key identifying one egress sink for per-sink publish budgeting.
///
/// `Port` is a bound `[[wasm_consumer.output]]` port name; `MqttClient` is an
/// ACL-allowed MQTT client slug. Both are host-config-derived (never
/// guest-controlled), so safe to log verbatim.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum SinkKey {
    Port(String),
    MqttClient(String),
}

/// Sum the input-driven token grant (millitokens) for one activation of this
/// host's activation type.
///
/// The arithmetic is `brenn_budget::grant_input_mt`; this reads the
/// `(amplification_mt, new_count)` pairs off the wasmtime host's windows. A
/// window port absent from `amplification_mt` is a host invariant violation
/// (windows are built from the same config that populates the map) — panic.
///
/// A sync-call activation's request window is the one window no binding backs:
/// it is fabricated around the caller's request rather than read off a channel,
/// so it names no bound input and carries no amplification. It grants nothing.
/// A caller's own `call` is weighed against the *caller's* budget, which is
/// where a chain's amplification is bounded; granting the callee for being
/// asked would let a pair of components mint budget by calling each other.
fn compute_grant_input_mt<E, D>(
    amplification_mt: &HashMap<String, u64>,
    activation: &brenn_activation::Activation<E, D>,
) -> u64 {
    let sync = activation.sync.as_deref();
    let windows = activation
        .ports
        .iter()
        .filter(move |pw| Some(pw.port.as_str()) != sync);
    brenn_budget::grant_input_mt(windows.map(|pw| {
        let amp = amplification_mt.get(&pw.port).copied().unwrap_or_else(|| {
            panic!(
                "host invariant: no amplification for activation window port {:?}",
                pw.port
            )
        });
        let new_count = pw.envelopes.len().saturating_sub(pw.new_from as usize) as u64;
        (amp, new_count)
    }))
}

/// One port-window handed to `ProcessorComponent::handle`: the window's
/// messages as the envelopes the store holds, shared rather than copied.
///
/// Lowered to what crosses the WIT boundary inside `handle`, by the component's
/// contract, which only this crate knows.
pub type HostPortWindow = brenn_activation::PortWindow<Arc<MessageEnvelope>>;

/// One output port's deferred-message view handed to `ProcessorComponent::handle`:
/// each parked message as its shared envelope, lowered inside `handle` like a
/// window.
pub type HostDeferredWindow = brenn_activation::DeferredWindow<Arc<MessageEnvelope>>;

/// One entry in a [`HostDeferredWindow`].
pub type HostDeferredEntry = brenn_activation::DeferredEntry<Arc<MessageEnvelope>>;

/// Host-side activation handed to `ProcessorComponent::handle`.
///
/// Contains one [`HostPortWindow`] per bound input port, in config (`inputs`)
/// order. Every bound port appears in every activation; ports without pending rows
/// arrive as pure-context windows (`new_from == envelopes.len()`). Guests must not
/// assume `ports.len() == 1`.
pub type HostActivation = brenn_activation::Activation<Arc<MessageEnvelope>, Arc<MessageEnvelope>>;

/// A body as the `brenn:processor@0.2.0` carrier holds it. The bytes are copied
/// once, out of the body's shared allocation into the record the lowering
/// hands to guest memory.
fn body_v0_2(body: &MessageBody) -> bus_v0_2::Body {
    bus_v0_2::Body {
        content_type: body.content_type().map(str::to_owned),
        bytes: body.as_bytes().to_vec(),
    }
}

/// Lower a host activation to the `brenn:processor@0.2.0` carrier: each window
/// envelope as its header and body, each parked message as its body. Every body
/// crosses byte-exact with its content type.
fn lower_v0_2(activation: HostActivation) -> bus_v0_2::Activation {
    bus_v0_2::Activation {
        ports: activation
            .ports
            .into_iter()
            .map(|pw| bus_v0_2::PortWindow {
                port: pw.port,
                envelopes: pw
                    .envelopes
                    .iter()
                    .map(|e| bus_v0_2::Envelope {
                        header: e.to_header_json(),
                        body: body_v0_2(&e.body),
                    })
                    .collect(),
                new_from: pw.new_from,
                dropped: brenn_activation::saturate_dropped(pw.dropped),
            })
            .collect(),
        deferred: activation
            .deferred
            .into_iter()
            .map(|dw| bus_v0_2::DeferredWindow {
                port: dw.port,
                entries: dw
                    .entries
                    .into_iter()
                    .map(|e| bus_v0_2::DeferredEntry {
                        index: e.index,
                        body: body_v0_2(&e.payload.body),
                        deliver_after: e.deliver_after,
                    })
                    .collect(),
            })
            .collect(),
        now: activation.now,
        sync: activation.sync,
    }
}

/// What `receive` returned, in either contract's terms: the guest's reply
/// unbuilt, or its typed rejection.
type Received = Result<Option<GuestBody>, ProcessorReceiveError>;

/// A guest's sync reply as the body its caller is handed, or the trap message
/// that ends the replying activation with nothing flushed.
///
/// The reply is judged against the replying component's own contract only:
/// built by the rule every guest body is, and bounded by the same cap as a
/// publish body, in raw bytes, so a callee cannot hand a caller more than it
/// could have published. Truncating it or answering in its place would hand
/// the caller something the callee never said.
fn reply_body(reply: GuestBody, max_body_bytes: usize) -> Result<MessageBody, String> {
    let body = reply
        .build()
        .map_err(|e| format!("receive replied with an invalid body: {e}"))?;
    if !brenn_activation::sync::within_body_cap(body.as_bytes(), max_body_bytes) {
        return Err(format!(
            "receive replied with {} bytes, over the {max_body_bytes}-byte reply cap",
            body.len()
        ));
    }
    Ok(body)
}

/// Outcome of one `ProcessorComponent::handle` invocation.
#[derive(Debug)]
pub enum ProcessorOutcome {
    /// Guest returned `result::ok`. `publishes` holds every buffered publish;
    /// `deferred_ops` holds every buffered deferred-message control op
    /// (`defer-cancel` / `defer-edit`). Both flush together, atomically.
    Ok {
        publishes: Vec<ProcessorPublish>,
        deferred_ops: Vec<ProcessorDeferredOp>,
        /// The reply, on a sync-call activation the guest answered with one.
        /// `None` on every async activation — the world admits a reply only
        /// where a caller asked for it — and on a sync call the guest answered
        /// without one.
        reply: Option<MessageBody>,
    },
    /// Guest returned `result::err` — typed batch rejection.
    Err(ProcessorReceiveError),
    /// Guest panicked, trapped, or exhausted a resource limit.
    Trap(String),
}

/// Predicate deciding whether this component may publish to a resolved channel
/// address (the full `brenn:<name>` form held in `output_ports`). Constructed by
/// the host over the component's `AppPolicy`; `brenn-wasm` never sees the policy
/// type and never parses the address — the closure owns the `brenn:`-prefix
/// convention. Returning `false` ⇒ `PublishError::NotPermitted`, identical to an
/// unbound port. Callers with no policy pass an allow-all closure (`Arc::new(|_| true)`).
///
/// Contract: the closure MUST NOT panic on any input (including non-`brenn:` or
/// empty addresses) — `do_publish` calls it without a `catch_unwind` boundary, so
/// a panic unwinds through the activation and the resulting message carries only
/// what the closure itself sets, without `do_publish`'s `slug`/`channel` context.
/// In-tree closures (`allows_brenn_publish` and allow-all) are non-panicking;
/// out-of-tree hosts must handle every input total.
pub type OutputAclFn = Arc<dyn Fn(&str) -> bool + Send + Sync>;

/// Per-invocation store data for the `processor` world.
struct ProcessorData {
    resource_table: ResourceTable,
    granted_fuel: u64,
    limits: StoreLimits,
    /// `None` when the component does not have the `Store` grant.
    /// Unreachable via the store host impls when unlinked; `.expect` there is the
    /// structural backstop (linker gating is the real gate).
    kv_store: Option<Arc<KvStore>>,
    /// Logical port name → resolved binding + per-sink budget.
    output_ports: Arc<HashMap<String, OutputPortSpec>>,
    /// The specification's declared `out`/`io` port vocabulary. A publish names
    /// a bound port (delivered), a declared-but-unwired port (dropped), or
    /// nothing in here at all (a contract violation that traps the activation).
    declared_out_ports: Arc<std::collections::BTreeSet<String>>,
    /// Port name → the parameters its declaration names, for each declared
    /// port that names any. A port absent here declares none.
    port_parameters: Arc<PortParameters>,
    /// The ports the class declares `on mqtt`, the only ports `mqtt-port`
    /// accepts, each with its `outcome-port` answer.
    mqtt_typed_ports: Arc<MqttTypedPorts>,
    config: Arc<HashMap<String, String>>,
    slug: Arc<str>,
    /// The shared per-activation gate: the payload cap, the per-sink millitoken
    /// buckets, the call/entry/op counts and the byte aggregate, and the order the
    /// checks fire in. Every budget answer a guest gets comes from here, so a rule
    /// cannot hold on this hosting and not the surface's.
    gate: ActivationGate<SinkKey>,
    /// Per-sink count of publishes this activation's gate refused for an exhausted
    /// bucket. Observability, not enforcement — the gate refuses, this counts, and
    /// the count drains into a single post-activation warn so the operator sees a
    /// budget being hit even when the guest swallows the error.
    publish_suppressed_by_sink: HashMap<SinkKey, u32>,
    /// Per `(port, channel address)` count of non-text bodies refused this
    /// activation because the bound channel is text-only — publishes, deferred
    /// publishes and deferred edits. Drains into a single post-activation warn:
    /// the channel is operator configuration, so a missing `non_text`
    /// declaration must reach the operator even when the guest swallows the
    /// error.
    text_only_refusals: HashMap<(String, String), u32>,
    publish_buffer: Vec<ProcessorPublish>,
    /// Host callback for guest-originated alerts (via the `alert` WIT interface).
    alerter: Arc<dyn ProcessorAlerter>,
    /// Output-channel ACL. Called in `do_publish` with the resolved channel
    /// address after the port→channel lookup; `false` ⇒ `NotPermitted`.
    output_acl: OutputAclFn,
    /// Host seam deciding MQTT publishes (via the `mqtt` WIT interface).
    /// `None` when the component lacks the `Mqtt` grant; the host fn is then
    /// unreachable (the interface is unlinked), so `None` is a structural
    /// backstop rather than a live path.
    mqtt_publish: Option<MqttPublishFn>,
    /// Count of `log.log` calls this activation; quota enforcement.
    log_call_count: usize,
    /// Count of `alert.alert` calls this activation; quota enforcement.
    alert_call_count: usize,
    /// Host seam for the `tools` interface (fast execution + async validation).
    /// `None` when the component lacks the `Tools` grant; the tool host fns are
    /// then unreachable (the interface is unlinked), so `None` is a structural
    /// backstop rather than a live path.
    tool_host: Option<ToolHostFn>,
    /// Host seam for the `provides` interface (completion + on-behalf-of async
    /// calls). `None` when the component lacks the `Provides` grant; the host
    /// fns are then unreachable, so `None` is a structural backstop.
    provides_host: Option<ProvidesHostFn>,
    /// Validated async tool requests buffered this activation. `take_ok_publishes`
    /// appends them to the publish flush iff the activation returns ok (a trap
    /// discards them); each publishes to its `brenn:tools/<tool>` request channel,
    /// which the host creates at bootstrap and the `ToolExecutor` drains.
    tool_request_buffer: Vec<BufferedToolRequest>,
    /// Count of fast-tool calls this activation; quota enforcement (anti-flood).
    tool_call_count: usize,
    /// Count of `provides.complete` calls this activation; quota enforcement.
    complete_call_count: usize,
    /// Deferred control ops (`defer-cancel` / `defer-edit`) buffered this
    /// activation. Flushed by `take_ok_deferred_ops` iff the guest returns ok; a
    /// trap/err drops the buffer with the store, so a failed activation cancels
    /// and edits nothing.
    deferred_op_buffer: Vec<ProcessorDeferredOp>,
    /// Per-output-port count of deferred-window entries this activation delivered
    /// — the range a `defer-cancel`/`defer-edit` index is validated against at
    /// buffer time. Populated in `invoke` before the guest runs; a port absent
    /// here (unbound, or one that carried no deferred window) admits no index.
    deferred_index_bounds: HashMap<String, u32>,
    /// Host seam for the `calls` interface. `None` when the component lacks the
    /// `Calls` grant; the host fn is then unreachable (the interface is
    /// unlinked), so `None` is a structural backstop rather than a live path.
    sync_caller: Option<SyncCallerFn>,
    /// This component's declared `call` port vocabulary. A name outside it is
    /// the component contradicting the specification its artifact is
    /// hash-bound to, and traps the activation.
    declared_call_ports: Arc<std::collections::BTreeSet<String>>,
    /// Declared `call` port → the peer it is wired to. A declared port absent
    /// here is unbound, and its caller is answered `unwired`.
    calls: Arc<HashMap<String, ProcessorCallTarget>>,
    /// The chain the callee of any call made from this activation is handed:
    /// every slug already running above it, this component last. A peer finding
    /// itself in it is a cycle the document was supposed to refuse.
    call_chain: Arc<Vec<String>>,
    /// When this activation's store was built. Paired with
    /// [`blocked`](Self::blocked) to charge the epoch deadline to the caller's
    /// own running time rather than to a peer's.
    activation_start: Instant,
    /// How long this activation has been stopped inside `calls.call` waiting on
    /// a peer. The epoch-deadline callback subtracts it from elapsed wall time,
    /// so an activation is never charged for somebody else's slowness.
    blocked: std::time::Duration,
    /// How much running time of its own this activation is allowed, as the
    /// deadline it was armed with. Read by the epoch-deadline callback, which
    /// re-arms the remainder rather than the whole; a test hatch that arms a
    /// shorter deadline overrides this so the two stay one number.
    epoch_budget: std::time::Duration,
    /// The `blobs` interface's seam, what this activation may open, and its
    /// counts against the blob bounds.
    blob: blobs::ActivationBlobs,
}

impl ProcessorData {
    fn kv_for_tx(&self, tx: &Resource<Transaction>, op: &str) -> Arc<KvStore> {
        let t = self
            .resource_table
            .get(tx)
            .unwrap_or_else(|e| panic!("Transaction resource invalid in {op}: {e}"));
        Arc::clone(&t.kv_store)
    }
}

// --- ports::Host impl ---

/// How many further epoch ticks an activation that has run `own` of its
/// `budget` is owed, or `None` when the budget is spent.
///
/// Rounded up: a remainder under one tick is still time the activation has not
/// spent, and a zero-tick extension would re-enter the deadline callback without
/// the guest making progress.
fn epoch_extension(own: std::time::Duration, budget: std::time::Duration) -> Option<u64> {
    let left = budget.checked_sub(own)?;
    if left.is_zero() {
        return None;
    }
    Some(
        left.as_millis()
            .div_ceil(u128::from(PROCESSOR_EPOCH_TICK_MS)) as u64,
    )
}

/// A gate verdict as the guest sees it on the publish path.
///
/// The classification is [`brenn_budget::publish_refusal_kind`], shared with the
/// surface kernel.
fn publish_error(refusal: GateRefusal) -> PublishRefusal {
    match publish_refusal_kind(refusal) {
        PublishRefusalKind::InvalidPayload(fault) => {
            PublishRefusal::InvalidPayload(fault.to_string())
        }
        PublishRefusalKind::QuotaExceeded => PublishRefusal::QuotaExceeded,
    }
}

/// Why a publish was refused, in the host's own terms; each contract's `Host`
/// impl spells it as its own `publish-error`.
#[derive(Debug, Clone, PartialEq, Eq)]
enum PublishRefusal {
    NotPermitted,
    InvalidPayload(String),
    /// The guest's body is malformed (`BodyError`).
    InvalidBody(String),
    /// A non-text body for a port whose channel carries only text.
    TextOnlyChannel,
    QuotaExceeded,
    /// An attachment name outside the grammar; the diagnostic.
    InvalidAttachmentName(String),
    /// An attachment name given twice; the name.
    DuplicateAttachmentName(String),
    TooManyAttachments,
    /// An MQTT reply topic outside the publish ACL.
    ReplyTopicNotPermitted,
    /// An MQTT status port wired to a channel that cannot take the
    /// component's delivery statuses.
    StatusChannelRefused,
    /// A port parameter's value outside the grammar; the diagnostic.
    InvalidParameter(String),
    /// An MQTT option a publisher stated on a typed port outside its range;
    /// the diagnostic. Only `mqtt-port.publish` states options.
    InvalidOption(String),
}

impl PublishRefusal {
    /// The refusal as a 0.1.0 guest reads it.
    ///
    /// # Panics
    ///
    /// On a body refusal: a 0.1.0 body is untyped text, which is always
    /// well-formed and always text, so drawing one is a host bug. On an
    /// attachment or MQTT refusal, which a port publish cannot draw.
    fn into_v0_1(self) -> PublishError {
        match self {
            Self::NotPermitted => PublishError::NotPermitted,
            Self::InvalidPayload(why) => PublishError::InvalidPayload(why),
            Self::QuotaExceeded => PublishError::QuotaExceeded,
            Self::InvalidBody(_) | Self::TextOnlyChannel => {
                panic!("host invariant: a 0.1.0 publish drew {self:?}, which untyped text cannot")
            }
            Self::InvalidAttachmentName(_)
            | Self::DuplicateAttachmentName(_)
            | Self::TooManyAttachments
            | Self::ReplyTopicNotPermitted
            | Self::StatusChannelRefused
            | Self::InvalidParameter(_)
            | Self::InvalidOption(_) => self.port_publish_cannot_draw(),
        }
    }

    /// The refusal as a 0.2.0 `ports` publish reads it.
    ///
    /// # Panics
    ///
    /// On an attachment or MQTT refusal, which a `ports` publish cannot draw.
    fn into_v0_2(self) -> ports_v0_2::PublishError {
        match self {
            Self::NotPermitted => ports_v0_2::PublishError::NotPermitted,
            Self::InvalidPayload(why) => ports_v0_2::PublishError::InvalidPayload(why),
            Self::InvalidBody(why) => ports_v0_2::PublishError::InvalidBody(why),
            Self::TextOnlyChannel => ports_v0_2::PublishError::TextOnlyChannel,
            Self::QuotaExceeded => ports_v0_2::PublishError::QuotaExceeded,
            Self::InvalidAttachmentName(_)
            | Self::DuplicateAttachmentName(_)
            | Self::TooManyAttachments
            | Self::ReplyTopicNotPermitted
            | Self::StatusChannelRefused
            | Self::InvalidParameter(_)
            | Self::InvalidOption(_) => self.port_publish_cannot_draw(),
        }
    }

    /// The refusal as `mqtt-publish` and `mqtt-publish-expiring` spell it.
    ///
    /// # Panics
    ///
    /// On a reply-topic or status-port refusal: a legacy call states neither.
    /// On a body or attachment refusal, which an MQTT publish cannot draw.
    fn into_mqtt_legacy(self) -> MqttPublishWitError {
        match self {
            Self::NotPermitted => MqttPublishWitError::NotPermitted,
            Self::InvalidPayload(why) => MqttPublishWitError::InvalidPayload(why),
            Self::QuotaExceeded => MqttPublishWitError::QuotaExceeded,
            Self::ReplyTopicNotPermitted | Self::StatusChannelRefused => panic!(
                "host invariant: a legacy mqtt publish drew {self:?}, and it states no reply \
                 topic and no status port"
            ),
            Self::InvalidBody(_)
            | Self::TextOnlyChannel
            | Self::InvalidAttachmentName(_)
            | Self::DuplicateAttachmentName(_)
            | Self::TooManyAttachments
            | Self::InvalidParameter(_)
            | Self::InvalidOption(_) => self.mqtt_publish_cannot_draw(),
        }
    }

    /// The refusal as `mqtt-publish-tracked` spells it.
    ///
    /// # Panics
    ///
    /// On a body or attachment refusal, which an MQTT publish cannot draw.
    fn into_mqtt_tracked(self) -> TrackedPublishWitError {
        match self {
            Self::NotPermitted => TrackedPublishWitError::NotPermitted,
            Self::InvalidPayload(why) => TrackedPublishWitError::InvalidPublish(why),
            Self::QuotaExceeded => TrackedPublishWitError::QuotaExceeded,
            Self::ReplyTopicNotPermitted => TrackedPublishWitError::ReplyTopicNotPermitted,
            Self::StatusChannelRefused => TrackedPublishWitError::StatusPortUnusable,
            Self::InvalidBody(_)
            | Self::TextOnlyChannel
            | Self::InvalidAttachmentName(_)
            | Self::DuplicateAttachmentName(_)
            | Self::TooManyAttachments
            | Self::InvalidParameter(_)
            | Self::InvalidOption(_) => self.mqtt_publish_cannot_draw(),
        }
    }

    fn port_publish_cannot_draw(&self) -> ! {
        panic!(
            "host invariant: a `ports` publish drew {self:?}, and it carries no attachments, \
             gives no parameters, states no MQTT option and names no MQTT topic"
        )
    }

    fn mqtt_publish_cannot_draw(&self) -> ! {
        panic!(
            "host invariant: an mqtt publish drew {self:?}; its body is the payload, never \
             text-only, and it carries no attachments, no parameters and no port options"
        )
    }
}

/// Why a deferred control op was refused, in the host's own terms; each
/// contract's `Host` impl spells it as its own `defer-error`.
#[derive(Debug, Clone, PartialEq, Eq)]
enum DeferRefusal {
    OutOfRange,
    QuotaExceeded,
    InvalidDeliverAfter,
    /// The guest's edit body is malformed (`BodyError`).
    InvalidBody(String),
    /// A non-text edit body for a port whose channel carries only text.
    TextOnlyChannel,
}

impl DeferRefusal {
    /// The refusal as a 0.1.0 guest reads it.
    ///
    /// # Panics
    ///
    /// On a body refusal, which untyped text cannot draw (see
    /// [`PublishRefusal::into_v0_1`]).
    fn into_v0_1(self) -> DeferError {
        match self {
            Self::OutOfRange => DeferError::OutOfRange,
            Self::QuotaExceeded => DeferError::QuotaExceeded,
            Self::InvalidDeliverAfter => DeferError::InvalidDeliverAfter,
            Self::InvalidBody(_) | Self::TextOnlyChannel => {
                panic!(
                    "host invariant: a 0.1.0 deferred op drew {self:?}, which untyped text cannot"
                )
            }
        }
    }

    fn into_v0_2(self) -> ports_v0_2::DeferError {
        match self {
            Self::OutOfRange => ports_v0_2::DeferError::OutOfRange,
            Self::QuotaExceeded => ports_v0_2::DeferError::QuotaExceeded,
            Self::InvalidDeliverAfter => ports_v0_2::DeferError::InvalidDeliverAfter,
            Self::InvalidBody(why) => ports_v0_2::DeferError::InvalidBody(why),
            Self::TextOnlyChannel => ports_v0_2::DeferError::TextOnlyChannel,
        }
    }
}

/// Why a peer call answered no reply, in the host's own terms; each contract's
/// `Host` impl spells it as its own `call-error`.
#[derive(Debug, Clone, PartialEq, Eq)]
enum CallRefusal {
    Unwired,
    Refused,
    Failed,
    InvalidPayload(String),
    /// The guest's request body is malformed (`BodyError`).
    InvalidBody(String),
    /// A non-text request to a peer whose contract carries only text.
    TextOnlyPeer,
    QuotaExceeded,
}

impl CallRefusal {
    /// The refusal as a 0.1.0 guest reads it.
    ///
    /// # Panics
    ///
    /// On a body refusal, which untyped text cannot draw (see
    /// [`PublishRefusal::into_v0_1`]).
    fn into_v0_1(self) -> CallWitError {
        match self {
            Self::Unwired => CallWitError::Unwired,
            Self::Refused => CallWitError::Refused,
            Self::Failed => CallWitError::Failed,
            Self::InvalidPayload(why) => CallWitError::InvalidPayload(why),
            Self::QuotaExceeded => CallWitError::QuotaExceeded,
            Self::InvalidBody(_) | Self::TextOnlyPeer => {
                panic!("host invariant: a 0.1.0 call drew {self:?}, which untyped text cannot")
            }
        }
    }

    fn into_v0_2(self) -> calls_v0_2::CallError {
        match self {
            Self::Unwired => calls_v0_2::CallError::Unwired,
            Self::Refused => calls_v0_2::CallError::Refused,
            Self::Failed => calls_v0_2::CallError::Failed,
            Self::InvalidPayload(why) => calls_v0_2::CallError::InvalidPayload(why),
            Self::InvalidBody(why) => calls_v0_2::CallError::InvalidBody(why),
            Self::TextOnlyPeer => calls_v0_2::CallError::TextOnlyPeer,
            Self::QuotaExceeded => calls_v0_2::CallError::QuotaExceeded,
        }
    }
}

impl From<bus_v0_2::Body> for GuestBody {
    fn from(body: bus_v0_2::Body) -> Self {
        Self::Parts {
            content_type: body.content_type,
            bytes: body.bytes,
        }
    }
}

/// A gate verdict as the guest sees it on the peer-call path.
///
/// The classification is [`brenn_budget::publish_refusal_kind`], shared with the
/// publish path above and with the surface kernel: a call's payload becomes the
/// one envelope in the callee's window, so it is judged — and spelled to the
/// guest — exactly as a published body is.
fn call_error(refusal: GateRefusal) -> CallRefusal {
    match publish_refusal_kind(refusal) {
        PublishRefusalKind::InvalidPayload(fault) => CallRefusal::InvalidPayload(fault.to_string()),
        PublishRefusalKind::QuotaExceeded => CallRefusal::QuotaExceeded,
    }
}

/// A gate verdict as the guest sees it on the control-op path.
///
/// The classification is [`brenn_budget::defer_refusal_kind`], shared with the
/// surface kernel.
fn defer_error(refusal: GateRefusal) -> DeferRefusal {
    match defer_refusal_kind(refusal) {
        DeferRefusalKind::InvalidDeliverAfter => DeferRefusal::InvalidDeliverAfter,
        DeferRefusalKind::QuotaExceeded => DeferRefusal::QuotaExceeded,
    }
}

/// The trap that ends an activation which named a port the component's
/// specification does not declare, on a publish or on a deferred control op.
///
/// The artifact is hash-bound to that specification, so a name outside its
/// declared vocabulary is the component contradicting its own author. The port
/// name is guest-controlled and reaches a diagnostic string, so it is capped and
/// debug-escaped exactly as it is on the logging paths.
fn undeclared_port_trap(slug: &str, port: &str) -> wasmtime::Error {
    wasmtime::Error::msg(format!(
        "processor {slug}: named port {} — not declared by the component's \
         specification",
        cap_guest_for_log(port),
    ))
}

/// A `defer-edit` as the guest made it, before any check has run: the body as
/// the guest handed it, and the new release time. Either may be absent.
struct GuestEdit {
    body: Option<GuestBody>,
    deliver_after: Option<u64>,
}

/// The MQTT options a guest stated on `mqtt-port.publish`, before any check
/// has run; a lifetime of zero seconds is refused at the publish.
#[derive(Debug, Clone, Copy, Default)]
struct GuestMqttPortOptions {
    qos: Option<u8>,
    retain: Option<bool>,
    lifetime: Option<mqtt_port_wit::MessageLifetime>,
}

impl GuestMqttPortOptions {
    /// The options as the row carries them, or the diagnostic of the first
    /// out of range: `qos`, then `lifetime`.
    fn checked(self) -> Result<MqttPortOptions, PublishRefusal> {
        StatedMqttPortOptions {
            qos: self.qos,
            retain: self.retain,
            lifetime: self.lifetime.map(|lifetime| match lifetime {
                mqtt_port_wit::MessageLifetime::Forever => StatedMqttLifetime::Forever,
                mqtt_port_wit::MessageLifetime::Seconds(seconds) => {
                    StatedMqttLifetime::Seconds(seconds)
                }
            }),
        }
        .checked()
        .map_err(PublishRefusal::InvalidOption)
    }
}

/// Where a component's publish goes, with its payload as the guest handed it.
enum GuestPublishTo {
    /// An output port, by the guest's name. `parameters` is `None` for a
    /// parameterless publish and the guest's `(name, value)` list for
    /// `publish-parameterized` and `mqtt-port.publish`. `mqtt_port` is the
    /// options `mqtt-port.publish` stated, and `None` for every other publish.
    Port {
        port: String,
        body: GuestBody,
        parameters: Option<Vec<(String, String)>>,
        mqtt_port: Option<GuestMqttPortOptions>,
    },
    /// A topic the guest names on a client, with the MQTT options it states:
    /// the destination of the three `mqtt` functions.
    Mqtt {
        client: String,
        topic: String,
        payload: Vec<u8>,
        publish: GuestMqttPublish,
    },
}

impl GuestPublishTo {
    fn port(port: String, body: GuestBody) -> Self {
        Self::Port {
            port,
            body,
            parameters: None,
            mqtt_port: None,
        }
    }

    fn parameterized(port: String, body: GuestBody, parameters: Vec<(String, String)>) -> Self {
        Self::Port {
            port,
            body,
            parameters: Some(parameters),
            mqtt_port: None,
        }
    }

    fn mqtt_port(
        port: String,
        body: GuestBody,
        parameters: Vec<(String, String)>,
        options: GuestMqttPortOptions,
    ) -> Self {
        Self::Port {
            port,
            body,
            parameters: Some(parameters),
            mqtt_port: Some(options),
        }
    }
}

/// A destination [`ProcessorData::do_publish`] has resolved, up to the
/// admission: a bound port's binding, or the MQTT target with the properties
/// its seam judges.
enum ResolvedPublishTo<'a> {
    Port {
        port: String,
        spec: &'a OutputPortSpec,
        parameters: PublishParameters,
        message_id: Option<Uuid>,
        mqtt_port: MqttPortOptions,
    },
    Mqtt {
        publisher: Arc<dyn MqttPublisher>,
        /// The guest's own text, for the denial logs.
        client: String,
        topic: String,
        status_port: Option<String>,
        target: MqttTarget,
        props: MqttPublishProps,
    },
}

/// A destination [`ProcessorData::do_publish`] has admitted: a bound port's
/// binding, or the MQTT publish the admission decided.
enum AdmittedPublishTo<'a> {
    Port {
        port: String,
        spec: &'a OutputPortSpec,
        parameters: PublishParameters,
        message_id: Option<Uuid>,
        mqtt_port: MqttPortOptions,
    },
    Mqtt(ProcessorMqttPublish),
}

impl AdmittedPublishTo<'_> {
    /// The rate-gate sink this publish is charged to.
    fn sink_key(&self) -> SinkKey {
        match self {
            Self::Port { port, .. } => SinkKey::Port(port.clone()),
            Self::Mqtt(mqtt) => SinkKey::MqttClient(mqtt.target.client.clone()),
        }
    }
}

impl ProcessorData {
    /// The one publish routine: the `ports` publishes, `blobs.publish`,
    /// `mqtt-port.publish` and the three `mqtt` functions all run it.
    ///
    /// `guest_urgency` is `Some(u)` for an explicit guest-supplied urgency (from
    /// `publish-with-urgency`) or `None` for the default: the port's configured
    /// one, or normal for an MQTT destination.
    ///
    /// A port name lands in one of three places. A **bound** port delivers. A
    /// port the specification **declares** that the deployer did not wire is a
    /// sink with no channel: the publish succeeds and the message is dropped,
    /// because wiring is the deployer's business and a guest does not get to read
    /// deployment topology out of error codes. A port the specification does not
    /// declare at all is a contract violation, and the outer `Err` traps the
    /// activation.
    ///
    /// An MQTT destination is resolved through the host's seam, and an address
    /// the seam cannot parse is `invalid-payload`. Its status port, when one is
    /// named, is judged by the same three-way rule: a wired port names its
    /// channel as `status_to`, a declared port the deployer left unwired names
    /// none, and a name the specification does not declare traps. Its body is
    /// the payload under the stated content type and is never text-only; its
    /// sink is the resolved client's bucket.
    ///
    /// A port's parameters are held to its declaration: a parameterless
    /// publish on a port that declares parameters, or a parameterized one
    /// giving any set of names but the declared one, traps; a value outside
    /// the grammar is `invalid-parameter`. Both are judged on a bound and on
    /// an unwired port alike.
    ///
    /// MQTT options stated on a port (`mqtt-port.publish`) need a port the
    /// class declares `on mqtt`: any other port traps. A QoS above 2 or a
    /// lifetime of zero seconds is `invalid-option`, judged on a bound and on
    /// an unwired port alike, after the parameters.
    ///
    /// Order: the call ceiling; the destination, and for stated options that
    /// it is typed; a port's parameters, names then values; stated options,
    /// `qos` then `lifetime`; the output ACL, for a port; the body and the text-only
    /// rule; the attachments, whose names are checked and whose blobs are held
    /// from the buffering on; the host's MQTT admission, for an MQTT
    /// destination; then the gate — body cap, `deliver-after`
    /// representability, the sink's bucket and the buffered ceilings. A
    /// refusal at any step buffers nothing and spends nothing but the call.
    /// Answers the id minted for an MQTT destination's entry and for a
    /// parameterized publish, and `None` for a parameterless one.
    fn do_publish(
        &mut self,
        to: GuestPublishTo,
        guest_urgency: Option<ProcessorUrgency>,
        deliver_after: Option<u64>,
        attachments: &[(String, Resource<blobs::BlobHandle>)],
    ) -> wasmtime::Result<Result<Option<Uuid>, PublishRefusal>> {
        // Per-activation total-call budget (successful + failed).
        // Checked first to bound log-flood DoS from repeated unbound-port calls by
        // hostile out-of-tree components. Failed calls consume budget because they
        // are otherwise free from the attacker's perspective (no payload bytes, no
        // successful buffer slot used). It is charged ahead of the vocabulary
        // check too, so a component looping on undeclared publishes cannot escape
        // the flood bound by trapping instead of being refused.
        if let Err(refusal) = self.gate.charge_call() {
            return Ok(Err(publish_error(refusal)));
        }

        // Held through a local `Arc` so the binding borrowed from it outlives
        // the `&mut self` calls below.
        let output_ports = Arc::clone(&self.output_ports);
        let (to, body) = match to {
            GuestPublishTo::Port {
                port,
                body,
                parameters,
                mqtt_port,
            } => {
                let spec = output_ports.get(&port);
                if spec.is_none() && !self.declared_out_ports.contains(&port) {
                    return Err(undeclared_port_trap(&self.slug, &port));
                }
                if mqtt_port.is_some() {
                    self.typed_port(&port, "publish")?;
                }
                let parameterized = parameters.is_some();
                let parameters = match self.port_parameters_given(&port, parameters)? {
                    Ok(parameters) => parameters,
                    Err(refusal) => return Ok(Err(refusal)),
                };
                let mqtt_port = match mqtt_port.map(GuestMqttPortOptions::checked) {
                    None => MqttPortOptions::default(),
                    Some(Ok(options)) => options,
                    Some(Err(refusal)) => return Ok(Err(refusal)),
                };
                // A parameterized publish answers the id its message is
                // committed under, on every kind of port.
                let message_id = parameterized.then(Uuid::new_v4);
                let Some(spec) = spec else {
                    return Ok(self
                        .publish_unwired(port, body, deliver_after, attachments)?
                        .map(|()| message_id));
                };
                // Output-channel ACL gate. The bound channel must also be in the
                // component's `brenn_publish` allowlist (belt-and-suspenders with
                // the static port binding; load-bearing if WASM ever gains dynamic
                // outputs). `channel_address` is host-resolved from operator
                // config, so it is logged verbatim; `port` is guest-controlled and
                // is capped and debug-escaped.
                if !(self.output_acl)(&spec.channel_address) {
                    warn!(
                        slug = %self.slug,
                        port = %cap_guest_for_log(&port),
                        channel = %spec.channel_address,
                        "wasm publish: not-permitted — channel outside output ACL"
                    );
                    return Ok(Err(PublishRefusal::NotPermitted));
                }
                let body = match body.build() {
                    Ok(body) => body,
                    Err(e) => return Ok(Err(PublishRefusal::InvalidBody(e.to_string()))),
                };
                // A text-only channel never holds a non-text body; refused here,
                // before anything is buffered or charged beyond the call.
                if !body.is_text() && !spec.non_text {
                    *self
                        .text_only_refusals
                        .entry((port, spec.channel_address.clone()))
                        .or_insert(0) += 1;
                    return Ok(Err(PublishRefusal::TextOnlyChannel));
                }
                (
                    ResolvedPublishTo::Port {
                        port,
                        spec,
                        parameters,
                        message_id,
                        mqtt_port,
                    },
                    body,
                )
            }
            GuestPublishTo::Mqtt {
                client,
                topic,
                payload,
                publish,
            } => {
                // The callback is `Some` iff the `Mqtt` capability is linked (the
                // host fn is unreachable otherwise). `.expect` is the structural
                // backstop; linker gating is the real gate.
                let publisher = Arc::clone(self.mqtt_publish.as_ref().expect(
                    "mqtt-publish host fn invoked without an mqtt_publish callback (Mqtt grant \
                     linked but callback unset)",
                ));
                // The host's parser names the session this call reaches;
                // everything charged per client below is keyed on it, not on the
                // guest's text.
                let target = match publisher.resolve(&client, &topic) {
                    Ok(target) => target,
                    Err(reason) => return Ok(Err(PublishRefusal::InvalidPayload(reason))),
                };
                let status_to = match publish.status_port.as_deref() {
                    None => None,
                    Some(port) => match output_ports.get(port) {
                        Some(spec) => Some(spec.channel_address.clone()),
                        None if self.declared_out_ports.contains(port) => None,
                        None => return Err(undeclared_port_trap(&self.slug, port)),
                    },
                };
                assert_ne!(
                    publish.lifetime,
                    MqttPublishLifetime::Seconds(0),
                    "consumer {}: a zero MQTT lifetime reached the publish routine; the mqtt \
                     imports refuse it (host bug)",
                    self.slug,
                );
                let props = MqttPublishProps {
                    content_type: publish.content_type,
                    qos: publish.qos,
                    retain: publish.retain,
                    lifetime: publish.lifetime,
                    status_to,
                    reply_topic: publish.reply_topic,
                };
                let body = MessageBody::carrying(props.content_type.as_deref(), &payload);
                (
                    ResolvedPublishTo::Mqtt {
                        publisher,
                        client,
                        topic,
                        status_port: publish.status_port,
                        target,
                        props,
                    },
                    body,
                )
            }
        };

        let held = match self.held_attachments(attachments) {
            Ok(held) => held,
            Err(refusal) => return Ok(Err(refusal.into())),
        };

        let admitted = match to {
            ResolvedPublishTo::Port {
                port,
                spec,
                parameters,
                message_id,
                mqtt_port,
            } => AdmittedPublishTo::Port {
                port,
                spec,
                parameters,
                message_id,
                mqtt_port,
            },
            ResolvedPublishTo::Mqtt {
                publisher,
                client,
                topic,
                status_port,
                target,
                props,
            } => {
                let response_topic = match self.admit_mqtt(
                    publisher.as_ref(),
                    &target,
                    body.len(),
                    &props,
                    (&client, &topic, status_port.as_deref()),
                ) {
                    Ok(response_topic) => response_topic,
                    Err(refusal) => return Ok(Err(refusal)),
                };
                AdmittedPublishTo::Mqtt(ProcessorMqttPublish {
                    target,
                    props,
                    response_topic,
                })
            }
        };
        let sink_key = admitted.sink_key();

        // Every sink a publish reaches here has a seeded bucket — a bound
        // port's, or the bucket of a client the admission found in the
        // component's MQTT publish ACL — so the gate's miss panic is a host
        // invariant violation. Buffered async tool requests ride the entry
        // ceiling with the publishes — both flush as bus publishes — so they
        // travel as the addend.
        if let Err(refusal) = self.gate.admit_publish(PublishCheck {
            sink: &sink_key,
            body_len: body.len(),
            deliver_after,
            entry_addend: self.tool_request_buffer.len(),
        }) {
            if refusal == GateRefusal::SinkExhausted {
                *self.publish_suppressed_by_sink.entry(sink_key).or_insert(0) += 1;
            }
            return Ok(Err(publish_error(refusal)));
        }

        let (port, channel_address, urgency, message_id, parameters, mqtt) = match admitted {
            AdmittedPublishTo::Port {
                port,
                spec,
                parameters,
                message_id,
                mqtt_port,
            } => (
                port,
                spec.channel_address.clone(),
                guest_urgency.unwrap_or(spec.default_urgency),
                message_id,
                parameters,
                (!mqtt_port.is_empty()).then_some(ProcessorMqtt::Port(mqtt_port)),
            ),
            AdmittedPublishTo::Mqtt(mqtt) => (
                MQTT_PUBLISH_LOG_PORT.to_string(),
                brenn_envelope::addressing::mqtt_egress_address(&mqtt.target.client),
                guest_urgency.unwrap_or(ProcessorUrgency::Normal),
                Some(Uuid::new_v4()),
                PublishParameters::new(),
                Some(ProcessorMqtt::Publish(mqtt)),
            ),
        };
        self.publish_buffer.push(ProcessorPublish {
            port,
            channel_address,
            body,
            urgency,
            reply_to: None,
            deliver_after,
            attachments: held,
            message_id,
            parameters,
            mqtt,
        });
        Ok(Ok(message_id))
    }

    /// Trap unless the class declares `port` `on mqtt`: a component naming
    /// any other port to `mqtt-port.<call>` contradicts its own specification.
    /// The port name is guest-controlled and capped for the diagnostic.
    fn typed_port(&self, port: &str, call: &str) -> wasmtime::Result<()> {
        if self.mqtt_typed_ports.contains_key(port) {
            return Ok(());
        }
        Err(wasmtime::Error::msg(format!(
            "processor {}: mqtt-port.{call} named port {} — not declared `on mqtt` by the \
             component's specification",
            self.slug,
            cap_guest_for_log(port),
        )))
    }

    /// The parameters a publish on `port` gave, held to the port's
    /// declaration. `given` is `None` for a parameterless publish.
    ///
    /// A set of names other than the declared one — including none given on
    /// a port that declares some, and one name given twice — is the component
    /// contradicting its specification, and the outer `Err` traps the
    /// activation. A value outside the grammar is `invalid-parameter`, judged
    /// in the order given.
    fn port_parameters_given(
        &self,
        port: &str,
        given: Option<Vec<(String, String)>>,
    ) -> wasmtime::Result<Result<PublishParameters, PublishRefusal>> {
        let none = std::collections::BTreeSet::new();
        let declared = self.port_parameters.get(port).unwrap_or(&none);
        let contradiction = match judge_port_parameters(declared, given) {
            Ok(parameters) => return Ok(Ok(parameters)),
            Err(ParametersFault::InvalidValue(diagnostic)) => {
                return Ok(Err(PublishRefusal::InvalidParameter(diagnostic)));
            }
            Err(ParametersFault::Contradiction(contradiction)) => contradiction,
        };
        Err(wasmtime::Error::msg(format!(
            "processor {}: {}",
            self.slug,
            contradiction.describe(port, declared, cap_guest_for_log),
        )))
    }

    /// Ask the host's MQTT admission about a resolved target, logging each
    /// security-relevant refusal. `guest` is the guest's own client, topic and
    /// status port, for the logs.
    ///
    /// Answers the response topic the admission parsed for a stated reply
    /// topic.
    fn admit_mqtt(
        &self,
        publisher: &dyn MqttPublisher,
        target: &MqttTarget,
        payload_len: usize,
        props: &MqttPublishProps,
        guest: (&str, &str, Option<&str>),
    ) -> Result<Option<String>, PublishRefusal> {
        let (client, topic, status_port) = guest;
        let response_topic = match publisher.admit(target, payload_len, props) {
            MqttAdmission::Admitted { response_topic } => response_topic,
            MqttAdmission::NotPermitted => {
                // Security-relevant: an operator policy actively blocking a WASM
                // publish. ACL denials must be logged on both the WASM and LLM
                // publish paths; without this a deny would be invisible.
                warn!(
                    slug = %self.slug,
                    client = %cap_guest_for_log(client),
                    topic = %cap_guest_for_log(topic),
                    "wasm mqtt-publish: not-permitted — target outside the publish ACL"
                );
                return Err(PublishRefusal::NotPermitted);
            }
            MqttAdmission::InvalidPayload(reason) => {
                return Err(PublishRefusal::InvalidPayload(reason));
            }
            MqttAdmission::ReplyTopicNotPermitted => {
                warn!(
                    slug = %self.slug,
                    client = %cap_guest_for_log(client),
                    reply_topic = %cap_guest_for_log(props.reply_topic.as_deref().unwrap_or("")),
                    "wasm mqtt-publish: reply-topic-not-permitted — reply topic outside the \
                     publish ACL"
                );
                return Err(PublishRefusal::ReplyTopicNotPermitted);
            }
            MqttAdmission::StatusChannelRefused { cause } => {
                // The channel is host-resolved from the deployer's binding, so it
                // is logged verbatim; the port name is the guest's.
                warn!(
                    slug = %self.slug,
                    port = %cap_guest_for_log(status_port.unwrap_or("")),
                    channel = %props.status_to.as_deref().unwrap_or(""),
                    cause = %cause,
                    "wasm mqtt-publish: status-port-unusable — the wired channel cannot take \
                     this component's delivery statuses"
                );
                return Err(PublishRefusal::StatusChannelRefused);
            }
        };
        assert_eq!(
            response_topic.is_some(),
            props.reply_topic.is_some(),
            "consumer {}: mqtt admission answered a response topic {response_topic:?} for a \
             stated reply topic {:?} (host bug)",
            self.slug,
            props.reply_topic.as_deref().map(cap_guest_for_log),
        );
        Ok(response_topic)
    }

    /// The publish path for a declared port the deployer left unwired. The
    /// caller has already trapped a name outside the specification and judged
    /// the port's parameters.
    ///
    /// Unwired is not a short-circuit. Everything a bound publish validates that
    /// does not need a sink still runs, in the same order, and charges the same
    /// activation-wide counters — the payload cap, `deliver-after`
    /// representability, the buffered-entry ceiling and the byte aggregate. Only
    /// what exists solely to serve a sink is skipped: the per-sink bucket, the
    /// output ACL, the buffer, and the carry. Answering `Ok` where a bound port
    /// answers `invalid-payload` would hand the guest its own wiring back through
    /// the error codes the attenuation doctrine hides.
    fn publish_unwired(
        &mut self,
        port: String,
        body: GuestBody,
        deliver_after: Option<u64>,
        attachments: &[(String, Resource<blobs::BlobHandle>)],
    ) -> wasmtime::Result<Result<(), PublishRefusal>> {
        // A malformed body is answered as on a wired port. The channel rule
        // needs a channel, so a well-formed non-text body is dropped like any
        // other.
        let body = match body.build() {
            Ok(body) => body,
            Err(e) => return Ok(Err(PublishRefusal::InvalidBody(e.to_string()))),
        };
        // The attachments are judged as on a wired port; their holds drop with
        // the message.
        if let Err(refusal) = self.held_attachments(attachments) {
            return Ok(Err(refusal.into()));
        }
        if let Err(refusal) = self.gate.admit_publish_without_sink(
            body.len(),
            deliver_after,
            self.tool_request_buffer.len(),
        ) {
            return Ok(Err(publish_error(refusal)));
        }
        // Logged only once the gate has accepted, so the line names a message
        // that was really dropped rather than one the gate went on to refuse.
        // Port name is guest-controlled: cap and debug-escape before logging to
        // prevent multi-megabyte log lines or ANSI-escape injection into the host
        // log pipeline. `debug!` because an unwired declared port is a legitimate
        // deployment, visible in dev without being prod noise.
        debug!(
            slug = %self.slug,
            port = %cap_guest_for_log(&port),
            "wasm publish: dropped — declared port is not wired"
        );
        Ok(Ok(()))
    }

    /// Buffer one deferred-message control op (`defer-cancel` / `defer-edit`).
    ///
    /// Validation is fail-fast at buffer time, while the guest still holds the
    /// error channel: an `index` outside the deferred window this activation
    /// delivered for the port is `OutOfRange` (a guest bug), and everything
    /// budgetary is the shared gate's — including an edit payload, which is
    /// capped and charged exactly as a published payload is. The actual
    /// cancel/edit is applied at flush by the host, which resolves `index`
    /// against the snapshot's captured identities — so a message that releases
    /// between drain and flush is a benign no-op there, not an error here.
    ///
    /// The port name is judged by the same three-way rule `do_publish` applies. A
    /// declared port the deployer did not wire has an empty deferred window —
    /// windows exist only for bound outputs — so every index is `OutOfRange`
    /// there, which is what the guest gets. A port outside the specification's
    /// vocabulary traps.
    ///
    /// `edit` is `None` for a cancel. The op is built at the last step, once
    /// every check has passed.
    fn do_defer(
        &mut self,
        port: String,
        index: u32,
        edit: Option<GuestEdit>,
    ) -> wasmtime::Result<Result<(), DeferRefusal>> {
        let edit_deliver_after = edit.as_ref().and_then(|e| e.deliver_after);
        // Reject a non-representable value here, where the guest still holds the
        // error channel, against the same shared bound `do_publish` uses — a value
        // outside it would otherwise panic the host at flush (`instant_of`).
        // Ahead of the call charge, so this one refusal draws no slot: it reads
        // the argument and returns, touching no map and writing no log, and the
        // activation deadline bounds a guest that loops on it.
        if let Err(refusal) = check_deliver_after(edit_deliver_after) {
            return Ok(Err(defer_error(refusal)));
        }
        // Per-activation total-call budget, shared with `do_publish` (anti-flood):
        // every op that gets this far consumes budget whether or not it is
        // accepted, so a guest cannot flood the host with failing control ops for
        // free.
        if let Err(refusal) = self.gate.charge_call() {
            return Ok(Err(defer_error(refusal)));
        }
        // The port must be in the specification's declared vocabulary; a name
        // outside it is the component contradicting its own author, and the
        // activation ends here rather than at every call.
        if !self.declared_out_ports.contains(&port) {
            return Err(undeclared_port_trap(&self.slug, &port));
        }
        // Index must be within the deferred window this activation delivered for
        // the port. An absent port bound is 0 (no deferred entries delivered), so
        // any index is out of range there — which is also the whole of the answer
        // for a declared port the deployer did not wire.
        let bound = self.deferred_index_bounds.get(&port).copied().unwrap_or(0);
        if index >= bound {
            return Ok(Err(DeferRefusal::OutOfRange));
        }
        let op = match edit {
            None => ProcessorDeferredOp::Cancel { port, index },
            Some(GuestEdit {
                body,
                deliver_after,
            }) => {
                let body = match body.map(GuestBody::build).transpose() {
                    Ok(body) => body,
                    Err(e) => return Ok(Err(DeferRefusal::InvalidBody(e.to_string()))),
                };
                if let Some(body) = &body
                    && !body.is_text()
                {
                    // An index in range means the port carried a deferred
                    // window, and only bound ports do.
                    let spec = self.output_ports.get(&port).unwrap_or_else(|| {
                        panic!(
                            "host invariant: processor {}: deferred index in range on port {} \
                             with no binding",
                            self.slug,
                            cap_guest_for_log(&port),
                        )
                    });
                    if !spec.non_text {
                        *self
                            .text_only_refusals
                            .entry((port, spec.channel_address.clone()))
                            .or_insert(0) += 1;
                        return Ok(Err(DeferRefusal::TextOnlyChannel));
                    }
                }
                ProcessorDeferredOp::Edit {
                    port,
                    index,
                    body,
                    deliver_after,
                }
            }
        };
        let edit_body_len = match &op {
            ProcessorDeferredOp::Edit { body, .. } => body.as_ref().map(MessageBody::len),
            ProcessorDeferredOp::Cancel { .. } => None,
        };
        if let Err(refusal) = self.gate.admit_op(edit_body_len) {
            return Ok(Err(defer_error(refusal)));
        }
        self.deferred_op_buffer.push(op);
        Ok(Ok(()))
    }

    /// Drain the activation's buffered deferred control ops. Called only on a
    /// guest `Ok` outcome; on `Err`/`Trap` the buffer drops with the store.
    fn take_ok_deferred_ops(&mut self) -> Vec<ProcessorDeferredOp> {
        std::mem::take(&mut self.deferred_op_buffer)
    }

    /// One synchronous call to a peer component (the `calls.call` import).
    ///
    /// The outer `wasmtime::Result` is the host's verdict on whether the
    /// activation may continue: a port outside the component's declared `call`
    /// vocabulary takes the outer `Err` and ends it, exactly as an undeclared
    /// publish port does. Everything else the guest sees as a `call-error`.
    ///
    /// Not transactional with the caller's outcome: the peer's activation runs
    /// to completion and its ok flushes its own buffer before this returns.
    fn do_call(
        &mut self,
        port: String,
        body: GuestBody,
    ) -> wasmtime::Result<Result<Option<MessageBody>, CallRefusal>> {
        // A name the specification never declared is the component
        // contradicting the artifact it is hash-bound to.
        if !self.declared_call_ports.contains(&port) {
            return Err(undeclared_port_trap(&self.slug, &port));
        }
        // Per-activation total-call budget, shared with `do_publish`: one
        // counter bounds how many publishes and calls this activation makes.
        // It does not make a call as cheap as a publish — a call runs a whole
        // peer activation, uncoalesced and with the peer's own budgets — so what is bounded here is the number of peers this
        // activation raises. Charged first, and a refused call consumes budget
        // too, exactly as on those paths.
        if let Err(refusal) = self.gate.charge_call() {
            return Ok(Err(call_error(refusal)));
        }
        // The body is judged after the trap and the charge and before every
        // spending gate, as a published body is.
        let body = match body.build() {
            Ok(body) => body,
            Err(e) => return Ok(Err(CallRefusal::InvalidBody(e.to_string()))),
        };
        // The body becomes the one envelope in the callee's fabricated window,
        // so it takes the same cap a publish body does.
        let cap = self.gate.max_body_bytes();
        if !brenn_activation::sync::within_body_cap(body.as_bytes(), cap) {
            return Ok(Err(call_error(GateRefusal::BodyTooLarge {
                len: body.len(),
                max: cap,
            })));
        }
        // A declared port the deployer left unbound reaches nobody. That is a
        // deployment fact, not a guest bug, so it is answered and not trapped.
        let Some(target) = self.calls.get(&port) else {
            return Ok(Err(CallRefusal::Unwired));
        };
        let target_slug = target.target_slug.clone();
        let target_port = target.target_port.clone();

        // The callback is `Some` iff the `Calls` capability is linked (the host
        // fn is unreachable otherwise). `.expect` is the structural backstop,
        // like `mqtt_publish` — linker gating is the real gate.
        let sync_caller = self.sync_caller.as_ref().expect(
            "calls.call host fn invoked without a sync_caller callback (Calls grant linked \
             but callback unset)",
        );
        let chain = Arc::clone(&self.call_chain);
        // The guest is stopped on this stack for the whole wait. Charge it to
        // `blocked` so the epoch deadline measures this activation's own
        // running time and not a peer's queue position, pacing delay or run.
        let waited_from = Instant::now();
        let answer = sync_caller(&target_slug, &target_port, body, &chain);
        self.blocked += waited_from.elapsed();

        // Which of the two words a non-reply is belongs to the answer's own
        // crate: both hosts speak one `SyncAnswer`, so a peer state a caller
        // cannot distinguish must not be two different `call-error`s depending
        // on where the caller was placed. This host lifts its bindgen type from
        // the disposition and decides nothing further.
        Ok(
            match brenn_activation::sync::call_disposition(answer, &self.slug, &port) {
                Ok(reply) => Ok(reply),
                Err(CallDisposition::Failed) => Err(CallRefusal::Failed),
                Err(CallDisposition::Refused) => Err(CallRefusal::Refused),
                Err(CallDisposition::TextOnlyPeer) => Err(CallRefusal::TextOnlyPeer),
            },
        )
    }
}

/// An MQTT publish as the guest made it, before any check has run. The status
/// port is the guest's name; `do_publish` resolves it to a channel.
struct GuestMqttPublish {
    content_type: Option<String>,
    qos: u8,
    retain: bool,
    lifetime: MqttPublishLifetime,
    status_port: Option<String>,
    reply_topic: Option<String>,
}

impl GuestMqttPublish {
    /// A legacy publish: no status port, no reply topic.
    fn legacy(
        content_type: Option<String>,
        qos: u8,
        retain: bool,
        lifetime: MqttPublishLifetime,
    ) -> Self {
        Self {
            content_type,
            qos,
            retain,
            lifetime,
            status_port: None,
            reply_topic: None,
        }
    }
}

/// The five `ports` entry points are trappable imports: the outer
/// `wasmtime::Result` is the host's own verdict on whether the activation may
/// continue, and the inner result is what the guest sees. Only a publish naming
/// a port outside the component's declared vocabulary takes the outer `Err`.
impl processor_bindings::brenn::processor::ports::Host for ProcessorData {
    fn publish(
        &mut self,
        port: String,
        payload: String,
    ) -> wasmtime::Result<Result<(), PublishError>> {
        Ok(self
            .do_publish(
                GuestPublishTo::port(port, GuestBody::Text(payload)),
                None,
                None,
                &[],
            )?
            .map(drop)
            .map_err(PublishRefusal::into_v0_1))
    }

    fn publish_with_urgency(
        &mut self,
        port: String,
        payload: String,
        urgency: processor_bindings::brenn::processor::ports::Urgency,
    ) -> wasmtime::Result<Result<(), PublishError>> {
        use processor_bindings::brenn::processor::ports::Urgency as WitUrgency;
        let urgency = match urgency {
            WitUrgency::VeryLow => ProcessorUrgency::VeryLow,
            WitUrgency::Low => ProcessorUrgency::Low,
            WitUrgency::Normal => ProcessorUrgency::Normal,
            WitUrgency::High => ProcessorUrgency::High,
        };
        Ok(self
            .do_publish(
                GuestPublishTo::port(port, GuestBody::Text(payload)),
                Some(urgency),
                None,
                &[],
            )?
            .map(drop)
            .map_err(PublishRefusal::into_v0_1))
    }

    fn publish_deferred(
        &mut self,
        port: String,
        payload: String,
        deliver_after: u64,
    ) -> wasmtime::Result<Result<(), PublishError>> {
        // No clock read here; the host decides park-vs-immediate at flush.
        Ok(self
            .do_publish(
                GuestPublishTo::port(port, GuestBody::Text(payload)),
                None,
                Some(deliver_after),
                &[],
            )?
            .map(drop)
            .map_err(PublishRefusal::into_v0_1))
    }

    fn defer_cancel(
        &mut self,
        port: String,
        index: u32,
    ) -> wasmtime::Result<Result<(), DeferError>> {
        Ok(self
            .do_defer(port, index, None)?
            .map_err(DeferRefusal::into_v0_1))
    }

    fn defer_edit(
        &mut self,
        port: String,
        index: u32,
        payload: Option<String>,
        deliver_after: Option<u64>,
    ) -> wasmtime::Result<Result<(), DeferError>> {
        Ok(self
            .do_defer(
                port,
                index,
                Some(GuestEdit {
                    body: payload.map(GuestBody::Text),
                    deliver_after,
                }),
            )?
            .map_err(DeferRefusal::into_v0_1))
    }
}

/// The `brenn:processor@0.2.0` `ports`: the same five entry points over bodies,
/// trappable for the same reason. Each hands the guest's body to the shared
/// port functions unbuilt.
impl ports_v0_2::Host for ProcessorData {
    fn publish(
        &mut self,
        port: String,
        body: bus_v0_2::Body,
    ) -> wasmtime::Result<Result<(), ports_v0_2::PublishError>> {
        Ok(self
            .do_publish(GuestPublishTo::port(port, body.into()), None, None, &[])?
            .map(drop)
            .map_err(PublishRefusal::into_v0_2))
    }

    fn publish_with_urgency(
        &mut self,
        port: String,
        body: bus_v0_2::Body,
        urgency: ports_v0_2::Urgency,
    ) -> wasmtime::Result<Result<(), ports_v0_2::PublishError>> {
        let urgency = match urgency {
            ports_v0_2::Urgency::VeryLow => ProcessorUrgency::VeryLow,
            ports_v0_2::Urgency::Low => ProcessorUrgency::Low,
            ports_v0_2::Urgency::Normal => ProcessorUrgency::Normal,
            ports_v0_2::Urgency::High => ProcessorUrgency::High,
        };
        Ok(self
            .do_publish(
                GuestPublishTo::port(port, body.into()),
                Some(urgency),
                None,
                &[],
            )?
            .map(drop)
            .map_err(PublishRefusal::into_v0_2))
    }

    fn publish_deferred(
        &mut self,
        port: String,
        body: bus_v0_2::Body,
        deliver_after: u64,
    ) -> wasmtime::Result<Result<(), ports_v0_2::PublishError>> {
        Ok(self
            .do_publish(
                GuestPublishTo::port(port, body.into()),
                None,
                Some(deliver_after),
                &[],
            )?
            .map(drop)
            .map_err(PublishRefusal::into_v0_2))
    }

    fn defer_cancel(
        &mut self,
        port: String,
        index: u32,
    ) -> wasmtime::Result<Result<(), ports_v0_2::DeferError>> {
        Ok(self
            .do_defer(port, index, None)?
            .map_err(DeferRefusal::into_v0_2))
    }

    fn defer_edit(
        &mut self,
        port: String,
        index: u32,
        body: Option<bus_v0_2::Body>,
        deliver_after: Option<u64>,
    ) -> wasmtime::Result<Result<(), ports_v0_2::DeferError>> {
        Ok(self
            .do_defer(
                port,
                index,
                Some(GuestEdit {
                    body: body.map(GuestBody::from),
                    deliver_after,
                }),
            )?
            .map_err(DeferRefusal::into_v0_2))
    }
}

impl bus_v0_2::Host for ProcessorData {}

/// Test-only conveniences for the publish and defer paths.
///
/// Both assert that the port is in the component's declared vocabulary, so a
/// test whose subject is something else does not have to thread the outer
/// trap result through every assertion. The vocabulary trap itself is exercised
/// through `do_publish` / `do_defer` directly.
#[cfg(test)]
impl ProcessorData {
    fn do_publish_declared(
        &mut self,
        port: String,
        payload: String,
        guest_urgency: Option<ProcessorUrgency>,
        deliver_after: Option<u64>,
    ) -> Result<(), PublishRefusal> {
        self.do_publish(
            GuestPublishTo::port(port, GuestBody::Text(payload)),
            guest_urgency,
            deliver_after,
            &[],
        )
        .expect("the port is in the component's declared vocabulary")
        .map(drop)
    }

    /// Takes the op a test expects buffered, so the test can compare the two;
    /// an edit's body must be text, which is all a 0.1.0 guest can hand over.
    fn do_defer_declared(&mut self, op: ProcessorDeferredOp) -> Result<(), DeferRefusal> {
        let (port, index, edit) = match op {
            ProcessorDeferredOp::Cancel { port, index } => (port, index, None),
            ProcessorDeferredOp::Edit {
                port,
                index,
                body,
                deliver_after,
            } => (
                port,
                index,
                Some(GuestEdit {
                    body: body.map(|b| {
                        GuestBody::Text(b.as_text().expect("a test's edit body is text").to_owned())
                    }),
                    deliver_after,
                }),
            ),
        };
        self.do_defer(port, index, edit)
            .expect("the port is in the component's declared vocabulary")
    }
}

/// Bind `ports` as the data's output ports and declare exactly those names — a
/// component whose deployer wired every port its author declared.
///
/// A test about an unwired declared port widens `declared_out_ports` itself.
#[cfg(test)]
fn bind_ports(data: &mut ProcessorData, ports: HashMap<String, OutputPortSpec>) {
    data.declared_out_ports = Arc::new(ports.keys().cloned().collect());
    data.output_ports = Arc::new(ports);
}

/// The one `calls` entry point is a trappable import: the outer
/// `wasmtime::Result` is the host's own verdict on whether the activation may
/// continue, and the inner result is what the guest sees. Two cases take the
/// outer `Err`: a call naming a port outside the component's declared
/// vocabulary, and a reply that is not text, which this contract cannot carry.
impl processor_bindings::brenn::processor::calls::Host for ProcessorData {
    fn call(
        &mut self,
        port: String,
        payload: String,
    ) -> wasmtime::Result<Result<Option<String>, CallWitError>> {
        let reply = match self.do_call(port.clone(), GuestBody::Text(payload))? {
            Ok(reply) => reply,
            Err(refusal) => return Ok(Err(refusal.into_v0_1())),
        };
        let Some(body) = reply else {
            return Ok(Ok(None));
        };
        match body.as_text() {
            Some(text) => Ok(Ok(Some(text.to_owned()))),
            None => Err(non_text_reply_trap(self, &port, &body)),
        }
    }
}

/// The trap that ends a 0.1.0 caller's activation when its peer answered with
/// a body the string contract cannot carry. The peer has already run and
/// flushed; this component is the one whose wiring must change.
fn non_text_reply_trap(data: &ProcessorData, port: &str, body: &MessageBody) -> wasmtime::Error {
    let target = data.calls.get(port).unwrap_or_else(|| {
        panic!(
            "host invariant: call port {port:?} of {:?} was answered but is not wired",
            data.slug
        )
    });
    wasmtime::Error::msg(format!(
        "processor {}: call port {} was answered by {:?} (sync port {:?}) with a non-text \
         reply ({body:?}); the calling component is built against brenn:processor@0.1.0, \
         which carries only text. The peer ran and its buffer was flushed",
        data.slug,
        cap_guest_for_log(port),
        target.target_slug,
        target.target_port,
    ))
}

/// The 0.2.0 `calls` entry point: the request and the reply are bodies.
impl calls_v0_2::Host for ProcessorData {
    fn call(
        &mut self,
        port: String,
        body: bus_v0_2::Body,
    ) -> wasmtime::Result<Result<Option<bus_v0_2::Body>, calls_v0_2::CallError>> {
        Ok(self
            .do_call(port, body.into())?
            .map(|reply| reply.as_ref().map(body_v0_2))
            .map_err(CallRefusal::into_v0_2))
    }
}

// --- mqtt::Host impl ---

impl processor_bindings::brenn::processor::mqtt::Host for ProcessorData {
    fn mqtt_publish(
        &mut self,
        client: String,
        topic: String,
        payload: Vec<u8>,
        content_type: Option<String>,
        qos: u8,
        retain: bool,
    ) -> wasmtime::Result<Result<(), MqttPublishWitError>> {
        let publish =
            GuestMqttPublish::legacy(content_type, qos, retain, MqttPublishLifetime::Forever);
        Ok(self
            .publish_to_topic(client, topic, payload, publish)?
            .map(drop)
            .map_err(PublishRefusal::into_mqtt_legacy))
    }

    #[allow(clippy::too_many_arguments)]
    fn mqtt_publish_expiring(
        &mut self,
        client: String,
        topic: String,
        payload: Vec<u8>,
        content_type: Option<String>,
        qos: u8,
        retain: bool,
        message_expiry_s: u32,
    ) -> wasmtime::Result<Result<(), MqttPublishWitError>> {
        // A zero lifetime would have the message expire on commit; it is a
        // guest bug, refused before anything is charged.
        if message_expiry_s == 0 {
            return Ok(Err(MqttPublishWitError::InvalidPayload(
                "message-expiry-s must be at least 1".into(),
            )));
        }
        let publish = GuestMqttPublish::legacy(
            content_type,
            qos,
            retain,
            MqttPublishLifetime::Seconds(message_expiry_s),
        );
        Ok(self
            .publish_to_topic(client, topic, payload, publish)?
            .map(drop)
            .map_err(PublishRefusal::into_mqtt_legacy))
    }

    fn mqtt_publish_tracked(
        &mut self,
        client: String,
        topic: String,
        payload: Vec<u8>,
        options: TrackedPublishWitOptions,
    ) -> wasmtime::Result<Result<String, TrackedPublishWitError>> {
        let lifetime = match options.lifetime {
            // A zero lifetime would have the message expire on commit; it is a
            // guest bug, refused before anything is charged.
            MessageLifetimeWit::Seconds(0) => {
                return Ok(Err(TrackedPublishWitError::InvalidPublish(
                    "lifetime seconds must be at least 1".into(),
                )));
            }
            MessageLifetimeWit::Seconds(s) => MqttPublishLifetime::Seconds(s),
            MessageLifetimeWit::Forever => MqttPublishLifetime::Forever,
        };
        let publish = GuestMqttPublish {
            content_type: options.content_type,
            qos: options.qos,
            retain: options.retain,
            lifetime,
            status_port: options.status_port,
            reply_topic: options.reply_topic,
        };
        Ok(self
            .publish_to_topic(client, topic, payload, publish)?
            .map(|id| id.to_string())
            .map_err(PublishRefusal::into_mqtt_tracked))
    }
}

impl ProcessorData {
    /// [`Self::do_publish`] to a topic the guest names, answering the id the
    /// buffered entry is committed under. The `mqtt` functions state no
    /// urgency, release time or attachment.
    fn publish_to_topic(
        &mut self,
        client: String,
        topic: String,
        payload: Vec<u8>,
        publish: GuestMqttPublish,
    ) -> wasmtime::Result<Result<Uuid, PublishRefusal>> {
        let to = GuestPublishTo::Mqtt {
            client,
            topic,
            payload,
            publish,
        };
        Ok(self
            .do_publish(to, None, None, &[])?
            .map(|id| id.expect("do_publish mints an id for every MQTT entry it buffers")))
    }
}

// --- tools host impls ---

/// Maximum length of a guest-supplied async `call-id`. Over-cap is
/// a permanent `invalid-args`.
const PROCESSOR_MAX_TOOL_CALL_ID_LEN: usize = 128;

/// Map a `ToolCallError` (host seam) to the WIT `tool-error` the guest observes,
/// logging the security-relevant denials keyed by slug.
///
/// `tool` is guest-controlled — cap + debug-escape before logging, like `port` in
/// `do_publish`. Denial detail strings are echoed back to the guest verbatim (the
/// caller already named the resource, so no information leak) but not logged.
fn tool_call_error_to_wit(e: ToolCallError, slug: &str, tool: &str) -> ToolWitError {
    log_tool_call_error(&e, slug, tool);
    tool_error_into_v0_1(e)
}

/// Log the security-relevant seam refusals, keyed by slug.
fn log_tool_call_error(e: &ToolCallError, slug: &str, tool: &str) {
    match e {
        ToolCallError::NotGranted => warn!(
            slug = %slug,
            tool = %cap_guest_for_log(tool),
            "wasm tool call: not-granted (unknown or ungranted tool)"
        ),
        ToolCallError::Denied(_) => warn!(
            slug = %slug,
            tool = %cap_guest_for_log(tool),
            "wasm tool call: denied — args named a resource outside the grant"
        ),
        ToolCallError::InvalidArgs(_)
        | ToolCallError::RateLimited
        | ToolCallError::WrongClass
        | ToolCallError::Internal(_)
        | ToolCallError::AttachmentsNotAccepted => {}
    }
}

/// A seam refusal as a plain `tools` / `provides` call reads it.
///
/// # Panics
///
/// On `AttachmentsNotAccepted`: a plain call carries no attachments, so the
/// seam cannot refuse it for them.
fn tool_error_into_v0_1(e: ToolCallError) -> ToolWitError {
    match e {
        ToolCallError::NotGranted => ToolWitError::NotGranted,
        ToolCallError::Denied(resource) => ToolWitError::Denied(resource),
        ToolCallError::InvalidArgs(detail) => ToolWitError::InvalidArgs(detail),
        ToolCallError::RateLimited => ToolWitError::RateLimited,
        ToolCallError::WrongClass => ToolWitError::WrongClass,
        ToolCallError::Internal(token) => ToolWitError::Internal(token),
        ToolCallError::AttachmentsNotAccepted => {
            panic!("host invariant: a tool call without attachments was refused for them")
        }
    }
}

/// An async tool request buffered for the activation's flush, with the
/// holds on the blobs it carries.
#[derive(Debug)]
struct BufferedToolRequest {
    request: QueuedToolRequest,
    attachments: HeldAttachments,
}

/// Why `do_queue_async` refused a call, before it is told in the form the
/// guest called.
#[derive(Debug, PartialEq, Eq)]
enum QueueRefusal {
    /// A refusal `tools.tool-error` states, or `attachments-not-accepted`.
    Tool(ToolCallError),
    /// The attachments failed their checks.
    Attachments(blobs::AttachmentRefusal),
}

impl QueueRefusal {
    /// The refusal as a plain `tools.call-async` or `provides.call-async-for`
    /// reads it.
    ///
    /// # Panics
    ///
    /// On an attachment refusal: a plain call carries none.
    fn into_v0_1(self) -> ToolWitError {
        match self {
            Self::Tool(e) => tool_error_into_v0_1(e),
            Self::Attachments(r) => {
                panic!("host invariant: a tool call without attachments drew {r:?}")
            }
        }
    }
}

/// Why `do_complete` refused a completion, before it is told in the form the
/// guest called.
#[derive(Debug, PartialEq, Eq)]
enum CompleteRefusal {
    Provides(ProvidesCallError),
    /// The attachments failed their checks.
    Attachments(blobs::AttachmentRefusal),
}

impl CompleteRefusal {
    /// The refusal as a plain `provides.complete` reads it.
    ///
    /// # Panics
    ///
    /// On an attachment refusal: a plain completion carries none.
    fn into_v0_1(self) -> CompleteWitError {
        match self {
            Self::Provides(ProvidesCallError::NotPending) => CompleteWitError::NotPending,
            Self::Provides(ProvidesCallError::InvalidOutcome(detail)) => {
                CompleteWitError::InvalidOutcome(detail)
            }
            Self::Attachments(r) => {
                panic!("host invariant: a completion without attachments drew {r:?}")
            }
        }
    }
}

impl ProcessorData {
    /// Synchronous fast-class tool call (the `tools.call-fast` import).
    ///
    /// Guest-facing bounds enforced here (brenn-wasm owns them): a per-activation
    /// call cap (anti-flood), the `args-json` byte cap, and the returned-result
    /// byte cap. The grant/ACL/class check and the per-tool time budget live behind
    /// the `ToolHost` seam (they need the native registry + policy). A tool bug
    /// (over-cap result) alerts; a guest flood (call-count overrun) warns — the same
    /// split the design draws.
    fn do_fast_call(&mut self, tool: String, args_json: String) -> Result<String, ToolWitError> {
        // Per-activation call cap. Bumped first (a rejected call still consumes the
        // slot, exactly like `publish_call_count`). Only the first over-cap call
        // warns, to bound one warn per activation (the publish/log-quota idiom).
        self.tool_call_count += 1;
        if self.tool_call_count > PROCESSOR_MAX_FAST_TOOL_CALLS_PER_ACTIVATION {
            if self.tool_call_count == PROCESSOR_MAX_FAST_TOOL_CALLS_PER_ACTIVATION + 1 {
                warn!(
                    slug = %self.slug,
                    cap = PROCESSOR_MAX_FAST_TOOL_CALLS_PER_ACTIVATION,
                    "wasm fast tool call: per-activation call cap exceeded; rejecting"
                );
            }
            return Err(ToolWitError::Internal("call-count-exceeded".to_string()));
        }
        // Guest-controlled args blob: cap before handing to the tool.
        if args_json.len() > PROCESSOR_MAX_TOOL_ARGS_BYTES {
            return Err(ToolWitError::InvalidArgs(format!(
                "args {} bytes exceeds max {}",
                args_json.len(),
                PROCESSOR_MAX_TOOL_ARGS_BYTES
            )));
        }
        // The seam is `Some` iff the `Tools` capability is linked (the host fn is
        // unreachable otherwise). `.expect` is the structural backstop, like the
        // `mqtt_publish` / `kv_store` host impls — linker gating is the real gate.
        let host = self.tool_host.as_ref().expect(
            "call-fast host fn invoked without a tool_host (Tools grant linked but host unset)",
        );
        match host.fast_call(&tool, &args_json) {
            Ok(result) => {
                // Over-cap result is a *tool bug*: alert + `internal`. The tool must
                // not hand a guest an unbounded blob.
                if result.len() > PROCESSOR_MAX_FAST_TOOL_RESULT_BYTES {
                    self.alerter.alert(
                        GuestAlertSeverity::Warning,
                        "fast tool result over cap",
                        &format!(
                            "fast tool {} returned {} bytes (cap {})",
                            cap_guest_for_log(&tool),
                            result.len(),
                            PROCESSOR_MAX_FAST_TOOL_RESULT_BYTES
                        ),
                    );
                    return Err(ToolWitError::Internal("result-too-large".to_string()));
                }
                Ok(result)
            }
            Err(e) => Err(tool_call_error_to_wit(e, &self.slug, &tool)),
        }
    }

    /// Validate + buffer an async-class tool call (the `tools.call-async` import,
    /// or `provides.call-async-for` when `serving` is `Some`).
    ///
    /// The grant/ACL/class check runs synchronously via the seam so caller mistakes
    /// fail fast; on success the resolved request is buffered for the activation's
    /// transactional flush. Bounds enforced here: the `call-id` length
    /// cap, the `args-json` byte cap, and the per-activation request-buffer cap
    /// (async requests flush as bus publishes, so they share the publish-count
    /// ceiling). Both imports share every bound; only the seam differs.
    ///
    /// `attachments` is empty for the plain forms. Otherwise they are judged
    /// after the `args-json` cap and before the seam, and the request holds
    /// their blobs from here until its flush or its drop.
    ///
    /// The seam host must be present: the plain forms are linked only under
    /// their grant, and the `blobs` forms check it before calling here.
    fn do_queue_async(
        &mut self,
        serving: Option<&str>,
        tool: String,
        args_json: String,
        call_id: &str,
        attachments: &[(String, Resource<blobs::BlobHandle>)],
    ) -> Result<(), QueueRefusal> {
        if !self.charge_tool_call() {
            return Err(QueueRefusal::Tool(ToolCallError::Internal(
                "call-count-exceeded".to_string(),
            )));
        }
        // Per-activation cap: buffered async requests become bus publishes at flush,
        // so they share the one per-activation publish ceiling with port publishes
        // (`do_publish` counts both buffers against the same bound). This keeps the
        // total per-activation bus writes bounded by a single constant.
        if self.gate.entries_at_ceiling(self.tool_request_buffer.len()) {
            return Err(QueueRefusal::Tool(ToolCallError::Internal(
                "too-many-async-requests".to_string(),
            )));
        }
        if call_id.len() > PROCESSOR_MAX_TOOL_CALL_ID_LEN {
            return Err(QueueRefusal::Tool(ToolCallError::InvalidArgs(format!(
                "call_id {} bytes exceeds max {}",
                call_id.len(),
                PROCESSOR_MAX_TOOL_CALL_ID_LEN
            ))));
        }
        if args_json.len() > PROCESSOR_MAX_TOOL_ARGS_BYTES {
            return Err(QueueRefusal::Tool(ToolCallError::InvalidArgs(format!(
                "args {} bytes exceeds max {}",
                args_json.len(),
                PROCESSOR_MAX_TOOL_ARGS_BYTES
            ))));
        }
        let held = self
            .held_attachments(attachments)
            .map_err(QueueRefusal::Attachments)?;
        let with_attachments = !held.is_empty();
        let queued = match serving {
            None => self
                .tool_host
                .as_ref()
                .expect(
                    "call-async host fn invoked without a tool_host (Tools grant linked but host \
                     unset)",
                )
                .queue_async(&tool, &args_json, call_id, with_attachments),
            Some(serving) => self
                .provides_host
                .as_ref()
                .expect(
                    "call-async-for host fn invoked without a provides_host (Provides grant \
                     linked but host unset)",
                )
                .queue_async_for(serving, &tool, &args_json, call_id, with_attachments),
        };
        match queued {
            Ok(request) => {
                // Buffered here; `take_ok_publishes` appends it to the activation's
                // publish flush iff the guest returns Ok. A trap/err drops the buffer
                // with the store, so no request is published and its holds go.
                self.tool_request_buffer.push(BufferedToolRequest {
                    request,
                    attachments: held,
                });
                Ok(())
            }
            Err(e) => {
                log_tool_call_error(&e, &self.slug, &tool);
                Err(QueueRefusal::Tool(e))
            }
        }
    }

    /// Count one async tool call against the per-activation cap shared with
    /// `do_fast_call`; `false` once it is passed.
    ///
    /// Charged first, refused or not: grant/ACL/parse failures go through the
    /// seam and never reach the request buffer, so the buffer cap cannot bound
    /// them, and without this a guest could loop failing `call-async` — each a
    /// full host-side JSON parse + ACL walk — unbounded within one activation.
    /// Only the first over-cap call warns (the publish/log-quota idiom).
    pub(crate) fn charge_tool_call(&mut self) -> bool {
        self.tool_call_count += 1;
        if self.tool_call_count > PROCESSOR_MAX_FAST_TOOL_CALLS_PER_ACTIVATION {
            if self.tool_call_count == PROCESSOR_MAX_FAST_TOOL_CALLS_PER_ACTIVATION + 1 {
                warn!(
                    slug = %self.slug,
                    cap = PROCESSOR_MAX_FAST_TOOL_CALLS_PER_ACTIVATION,
                    "wasm async tool call: per-activation call cap exceeded; rejecting"
                );
            }
            return false;
        }
        true
    }

    /// Drain the activation's buffered port publishes and buffered async tool
    /// requests into one publish batch for the transactional flush.
    ///
    /// Called only on a guest `Ok` outcome. Each async tool request becomes a
    /// publish to its resolved `brenn:tools/<tool>` request channel carrying the
    /// caller's result inbox as `reply_to`; ordinary port publishes keep
    /// `reply_to: None`. On `Err`/`Trap` this is never called and both buffers drop
    /// with the store — the trap-discard guarantee.
    ///
    /// `blobs.publish` entries are in `publish_buffer` itself, in call order
    /// with the `ports` publishes; tool requests follow them all.
    fn take_ok_publishes(&mut self) -> Vec<ProcessorPublish> {
        // The gate counts the entry ceiling, this buffer holds the entries: a push
        // that skipped `admit_publish` would let the two disagree and the ceiling
        // would bound nothing. Tool requests ride the ceiling as the gate's addend,
        // so they are not part of its count.
        assert_eq!(
            self.gate.entries(),
            self.publish_buffer.len() + self.gate.dropped(),
            "every publish the gate admitted must be buffered or accounted a drop"
        );
        let mut publishes = std::mem::take(&mut self.publish_buffer);
        for BufferedToolRequest {
            request,
            attachments,
        } in std::mem::take(&mut self.tool_request_buffer)
        {
            publishes.push(ProcessorPublish {
                port: TOOL_REQUEST_LOG_PORT.to_string(),
                channel_address: request.channel,
                body: MessageBody::text(request.body_json),
                urgency: ProcessorUrgency::Normal,
                reply_to: Some(request.reply_to),
                deliver_after: None,
                attachments,
                message_id: None,
                parameters: PublishParameters::new(),
                mqtt: None,
            });
        }
        publishes
    }
}

impl processor_bindings::brenn::processor::tools::Host for ProcessorData {
    fn call_fast(&mut self, tool: String, args_json: String) -> Result<String, ToolWitError> {
        self.do_fast_call(tool, args_json)
    }

    fn call_async(
        &mut self,
        tool: String,
        args_json: String,
        call_id: String,
    ) -> Result<(), ToolWitError> {
        self.do_queue_async(None, tool, args_json, &call_id, &[])
            .map_err(QueueRefusal::into_v0_1)
    }
}

// --- provides host impls ---

impl ProcessorData {
    /// Answer one pending request (the `provides.complete` import). Immediate:
    /// the seam completes the waiting caller before this returns, whatever the
    /// activation's own outcome turns out to be.
    ///
    /// The outer `Err` traps the activation once the guest passes
    /// [`PROCESSOR_MAX_COMPLETE_CALLS_PER_ACTIVATION`]. An outcome over
    /// [`PROCESSOR_MAX_COMPLETE_OUTCOME_BYTES`] is `invalid-outcome` without
    /// reaching the seam, whatever the id. `not-pending` is logged at
    /// debug: a restart's stale requests and a completion after the host's
    /// ceiling both produce it in normal operation, and the ceiling alerts on
    /// its own.
    ///
    /// `attachments` is empty for the plain form. Otherwise they are judged
    /// after the outcome's size, and an accepted completion holds their blobs
    /// whatever the activation's own outcome. The seam host must be present:
    /// the plain form is linked only under the `provides` grant, and the
    /// `blobs` form checks it before calling here.
    fn do_complete(
        &mut self,
        id: &str,
        outcome_json: &str,
        attachments: &[(String, Resource<blobs::BlobHandle>)],
    ) -> wasmtime::Result<Result<(), CompleteRefusal>> {
        self.charge_complete_call()?;
        // Guest-controlled outcome text: cap before any host parses it.
        if outcome_json.len() > PROCESSOR_MAX_COMPLETE_OUTCOME_BYTES {
            return Ok(Err(CompleteRefusal::Provides(
                ProvidesCallError::InvalidOutcome(format!(
                    "outcome {} bytes exceeds max {PROCESSOR_MAX_COMPLETE_OUTCOME_BYTES}",
                    outcome_json.len()
                )),
            )));
        }
        let held = match self.held_attachments(attachments) {
            Ok(held) => held,
            Err(refusal) => return Ok(Err(CompleteRefusal::Attachments(refusal))),
        };
        let host = self.provides_host.as_ref().expect(
            "complete host fn invoked without a provides_host (Provides grant linked but host \
             unset)",
        );
        Ok(match host.complete(id, outcome_json, held) {
            Ok(()) => Ok(()),
            Err(ProvidesCallError::NotPending) => {
                debug!(
                    slug = %self.slug,
                    id = %cap_guest_for_log(id),
                    "wasm provides: complete named an id not pending for this component"
                );
                Err(CompleteRefusal::Provides(ProvidesCallError::NotPending))
            }
            Err(e @ ProvidesCallError::InvalidOutcome(_)) => Err(CompleteRefusal::Provides(e)),
        })
    }

    /// Count one completion against the per-activation cap; past it, the
    /// activation traps.
    pub(crate) fn charge_complete_call(&mut self) -> wasmtime::Result<()> {
        self.complete_call_count += 1;
        if self.complete_call_count > PROCESSOR_MAX_COMPLETE_CALLS_PER_ACTIVATION {
            return Err(wasmtime::Error::msg(format!(
                "processor {}: more than {PROCESSOR_MAX_COMPLETE_CALLS_PER_ACTIVATION} \
                 provides.complete calls in one activation",
                self.slug
            )));
        }
        Ok(())
    }
}

/// The `provides` entry points are trappable imports: the outer
/// `wasmtime::Result` is the host's own verdict on whether the activation may
/// continue, and the inner result is what the guest sees. Only a `complete`
/// past the per-activation cap takes the outer `Err`.
impl processor_bindings::brenn::processor::provides::Host for ProcessorData {
    fn complete(
        &mut self,
        id: String,
        outcome_json: String,
    ) -> wasmtime::Result<Result<(), CompleteWitError>> {
        Ok(self
            .do_complete(&id, &outcome_json, &[])?
            .map_err(CompleteRefusal::into_v0_1))
    }

    fn call_async_for(
        &mut self,
        serving: String,
        tool: String,
        args_json: String,
        call_id: String,
    ) -> wasmtime::Result<Result<(), ToolWitError>> {
        Ok(self
            .do_queue_async(Some(&serving), tool, args_json, &call_id, &[])
            .map_err(QueueRefusal::into_v0_1))
    }

    fn pending(&mut self, id: String) -> wasmtime::Result<bool> {
        let host = self.provides_host.as_ref().expect(
            "pending host fn invoked without a provides_host (Provides grant linked but host \
             unset)",
        );
        Ok(host.is_pending(&id))
    }
}

// --- store::Host impl ---

impl processor_bindings::brenn::processor::store::Host for ProcessorData {
    fn begin(&mut self) -> Result<Resource<Transaction>, ProcessorStoreError> {
        // Borrow kv_store field directly (not via self.kv_store()) so the borrow
        // checker sees a disjoint field borrow from &mut self.resource_table.
        let kv = self
            .kv_store
            .as_ref()
            .expect("store host invoked without store grant — linker gating broken");
        store::host_begin(&mut self.resource_table, kv).map_err(|e| {
            // Log processor-specific context (slug, store_path) on BEGIN failure.
            // host_begin already cleared tx_active on the error path.
            // Skip logging on the nested-begin guard ("nested transaction not supported")
            // — that is a guest-side contract violation, not a host storage error.
            if let StoreError::Backend(ref detail) = e
                && detail != "nested transaction not supported"
            {
                error!(
                    slug = %self.slug,
                    store_path = %kv.path().display(),
                    err = %detail,
                    "WASM processor store BEGIN IMMEDIATE failed"
                );
            }
            store_error_to_processor(e)
        })
    }
}

// --- store::HostTransaction impl ---

impl processor_bindings::brenn::processor::store::HostTransaction for ProcessorData {
    fn get(
        &mut self,
        tx: Resource<Transaction>,
        namespace: String,
        key: Vec<u8>,
    ) -> Result<Option<Vec<u8>>, ProcessorStoreError> {
        let kv = self.kv_for_tx(&tx, "get");
        store::tx_get(&kv, &namespace, &key)
            .map_err(|e| log_and_convert_store_error(&self.slug, "get", e))
    }

    fn put(
        &mut self,
        tx: Resource<Transaction>,
        namespace: String,
        key: Vec<u8>,
        value: Vec<u8>,
    ) -> Result<(), ProcessorStoreError> {
        let kv = self.kv_for_tx(&tx, "put");
        store::tx_put(&kv, &namespace, &key, &value)
            .map_err(|e| log_and_convert_store_error(&self.slug, "put", e))
    }

    fn delete(
        &mut self,
        tx: Resource<Transaction>,
        namespace: String,
        key: Vec<u8>,
    ) -> Result<(), ProcessorStoreError> {
        let kv = self.kv_for_tx(&tx, "delete");
        store::tx_delete(&kv, &namespace, &key)
            .map_err(|e| log_and_convert_store_error(&self.slug, "delete", e))
    }

    fn scan(
        &mut self,
        tx: Resource<Transaction>,
        namespace: String,
        start: Vec<u8>,
        end: Option<Vec<u8>>,
        limit: u32,
    ) -> Result<store::KvPairs, ProcessorStoreError> {
        let kv = self.kv_for_tx(&tx, "scan");
        store::tx_scan(&kv, &namespace, &start, end.as_deref(), limit)
            .map_err(|e| log_and_convert_store_error(&self.slug, "scan", e))
    }

    fn commit(&mut self, tx: Resource<Transaction>) -> Result<(), ProcessorStoreError> {
        store::host_commit(&mut self.resource_table, &tx, &self.slug)
            .map_err(store_error_to_processor)
    }

    fn rollback(&mut self, tx: Resource<Transaction>) {
        store::host_rollback(&mut self.resource_table, &tx, &self.slug)
    }

    fn drop(&mut self, tx: Resource<Transaction>) -> wasmtime::Result<()> {
        store::host_drop(&mut self.resource_table, tx)
    }
}

// --- log::Host impl ---

impl processor_bindings::brenn::processor::log::Host for ProcessorData {
    fn log(&mut self, level: processor_bindings::brenn::processor::log::Level, message: String) {
        self.log_call_count += 1;
        if self.log_call_count > PROCESSOR_MAX_LOG_CALLS_PER_ACTIVATION {
            // Quota exceeded — drop and count. Suppressed count surfaced post-activation.
            return;
        }
        // Sanitize inside the macro field expression so the work is skipped when the
        // level is filtered out by the global subscriber (trace/debug in production).
        use processor_bindings::brenn::processor::log::Level;
        match level {
            Level::Trace => {
                trace!(target: "wasm_guest", slug = %self.slug, message = %sanitize_untrusted_str(&message, PROCESSOR_MAX_LOG_MESSAGE_BYTES), "wasm guest log")
            }
            Level::Debug => {
                debug!(target: "wasm_guest", slug = %self.slug, message = %sanitize_untrusted_str(&message, PROCESSOR_MAX_LOG_MESSAGE_BYTES), "wasm guest log")
            }
            Level::Info => {
                info!(target: "wasm_guest", slug = %self.slug, message = %sanitize_untrusted_str(&message, PROCESSOR_MAX_LOG_MESSAGE_BYTES), "wasm guest log")
            }
            Level::Warn => {
                warn!(target: "wasm_guest", slug = %self.slug, message = %sanitize_untrusted_str(&message, PROCESSOR_MAX_LOG_MESSAGE_BYTES), "wasm guest log")
            }
            Level::Error => {
                error!(target: "wasm_guest", slug = %self.slug, message = %sanitize_untrusted_str(&message, PROCESSOR_MAX_LOG_MESSAGE_BYTES), "wasm guest log")
            }
        }
    }
}

// --- alert::Host impl ---

impl processor_bindings::brenn::processor::alert::Host for ProcessorData {
    fn alert(
        &mut self,
        severity: processor_bindings::brenn::processor::alert::Severity,
        title: String,
        body: String,
    ) {
        self.alert_call_count += 1;
        if self.alert_call_count > PROCESSOR_MAX_ALERT_CALLS_PER_ACTIVATION {
            // Quota exceeded — drop and count. Suppressed count surfaced post-activation.
            return;
        }
        let title = sanitize_untrusted_str(&title, PROCESSOR_MAX_ALERT_TITLE_BYTES);
        let body = sanitize_untrusted_str(&body, PROCESSOR_MAX_ALERT_BODY_BYTES);
        use processor_bindings::brenn::processor::alert::Severity;
        let guest_severity = match severity {
            Severity::Info => GuestAlertSeverity::Info,
            Severity::Warning => GuestAlertSeverity::Warning,
            Severity::Critical => GuestAlertSeverity::Critical,
        };
        self.alerter.alert(guest_severity, &title, &body);
    }
}

// --- config::Host impl (processor world) ---

impl processor_bindings::brenn::processor::config::Host for ProcessorData {
    fn get(&mut self, key: String) -> Option<String> {
        self.config.get(&key).cloned()
    }
}

/// Map a `StoreError` (replay world) to `ProcessorStoreError` (processor world).
///
/// `StoreError::Backend` carries raw rusqlite/SQLite diagnostics; these must NOT
/// cross the external WIT boundary (information-disclosure risk, implicit API
/// stability commitment). Callers are responsible for logging the detail before
/// calling this function. The guest receives the stable opaque token `"storage
/// error"` instead.
fn store_error_to_processor(e: StoreError) -> ProcessorStoreError {
    match e {
        StoreError::Contention => ProcessorStoreError::Contention,
        StoreError::Backend(_) => ProcessorStoreError::Backend("storage error".to_string()),
        StoreError::QuotaExceeded => ProcessorStoreError::QuotaExceeded,
    }
}

/// Map a `StoreError` (replay world) to `ProcessorStoreError` (processor world),
/// logging the host-side detail before sanitizing.
///
/// Used by `get/put/delete/scan` where rusqlite errors flow through `StoreError::Backend`
/// and the slug/op context from the call site must be logged host-side.
fn log_and_convert_store_error(slug: &str, op: &str, e: StoreError) -> ProcessorStoreError {
    if let StoreError::Backend(ref detail) = e {
        error!(
            slug = slug,
            op = op,
            detail = detail,
            "WASM processor store operation failed"
        );
    }
    store_error_to_processor(e)
}

// ---------------------------------------------------------------------------
// Capability linking — the grant vocabulary, gated
// ---------------------------------------------------------------------------

/// Whether `name` is one of the type-only imports `contract` allows: never a
/// grant, always permitted.
///
/// Matched with the same semver rule as capabilities (see `capability_for_import`).
/// Public for drift-guard tests.
pub fn is_types_import(name: &str, contract: ProcessorContract) -> bool {
    contract
        .type_only_imports()
        .iter()
        .any(|canonical| semver_compat_match(name, canonical))
}

/// The contract a component importing `names` is built against, detected by
/// its activation interface under the loader's semver rule.
pub fn detect_contract<'a>(names: impl IntoIterator<Item = &'a str>) -> ProcessorContract {
    ProcessorContract::detect(names, semver_compat_match)
}

/// Check a component's import names against its grant set, under the contract
/// the imports themselves declare.
///
/// Returns the detected contract and the granted capabilities the component
/// imports, or every violation found: an ungranted capability, or a name that
/// is neither a type-only import nor a capability of that contract. A name of
/// the other contract is unrecognized, so an artifact mixing the two is
/// refused by name.
pub fn check_component_imports<'a>(
    slug: &str,
    names: impl IntoIterator<Item = &'a str> + Clone,
    grants: &std::collections::BTreeSet<ComponentGrant>,
) -> Result<(ProcessorContract, Vec<ComponentGrant>), Vec<String>> {
    let contract = detect_contract(names.clone());
    let mut violations: Vec<String> = Vec::new();
    let mut imported_caps: Vec<ComponentGrant> = Vec::new();
    for name in names {
        if is_types_import(name, contract) {
            // Type-only import: always permitted. Structural validation of the
            // item kind (instance vs function vs value) is deferred to
            // `instantiate_pre`, which is acceptable because no type-only
            // interface carries functions in any current WIT version.
        } else if let Some(cap) = capability_for_import(name, contract) {
            if grants.contains(&cap) {
                imported_caps.push(cap);
            } else {
                violations.push(format!(
                    "component {slug:?} requires ungranted capability {cap_name:?}",
                    cap_name = cap.word(),
                ));
            }
        } else {
            violations.push(format!(
                "component {slug:?} imports unrecognized interface {name:?} \
                 (component contract detected: {contract})",
            ));
        }
    }
    if violations.is_empty() {
        Ok((contract, imported_caps))
    } else {
        Err(violations)
    }
}

/// The fully qualified WIT interface names a component artifact imports, with any
/// `@version` suffix stripped — the component's **import profile**.
///
/// This is the in-process twin of what the surface asset build extracts with
/// `wasm-tools component wit` when it writes a transpiled kind's `manifest.json`
/// (`surface/emit-processor-manifest.sh`): same names, same version-stripping, so
/// a caller can ask an artifact what it imports without shelling out to the
/// toolchain. The name stays fully qualified (`brenn:processor/store`, never
/// `store`) because the package namespace is load-bearing — a foreign
/// `wasi:logging/log` must not be able to masquerade as the host `log`.
///
/// # Panics
///
/// If the artifact cannot be read or is not a valid component.
pub fn processor_component_imports(component_path: &Path) -> Vec<String> {
    let mut cfg = Config::new();
    pin_guest_feature_envelope(&mut cfg);
    let engine = Engine::new(&cfg)
        .unwrap_or_else(|e| panic!("failed to initialize wasmtime engine for import listing: {e}"));
    let component = Component::from_file(&engine, component_path).unwrap_or_else(|e| {
        panic!(
            "failed to load component from {} for import listing: {e}\n\
             Rebuild the component artifacts",
            component_path.display()
        )
    });
    normalize_import_names(
        component
            .component_type()
            .imports(&engine)
            .map(|(name, _)| name),
    )
}

/// The stage at which [`check_surface_component`] refused an artifact.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SurfaceComponentStage {
    /// The artifact is not a component, is not on `brenn:processor@0.2.0`, or
    /// imports an interface name the surface host does not serve under it.
    Name,
    /// The artifact imports a function or resource of an interface the surface
    /// host serves only in part ([`ServedMembers::Only`]), and that member is
    /// not one it serves.
    Member {
        /// The interface as the artifact imports it, alias included.
        interface: String,
        /// The member's name as the component model reports it.
        member: String,
        /// The members the host serves of that interface.
        served: &'static [&'static str],
    },
    /// A function the artifact imports from `ports@0.2.0`, `calls@0.2.0` or
    /// `blobs@0.3.0`, under any name the name stage accepts, does not have the
    /// host's type or is not one the host has; or an import under a served
    /// name is not an interface.
    ImportType,
    /// The artifact's `receive` export does not have the host's type.
    ExportType,
}

impl std::fmt::Display for SurfaceComponentStage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Name => "by import name",
            Self::Member { .. } => "by imported member",
            Self::ImportType => "by import type",
            Self::ExportType => "by export type",
        })
    }
}

/// Why a surface kind's component is not one this host serves as
/// `brenn:processor@0.2.0`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SurfaceComponentRefusal {
    /// Which check refused it.
    pub stage: SurfaceComponentStage,
    /// wasmtime's account, or the offending import name.
    pub detail: String,
}

impl std::fmt::Display for SurfaceComponentRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "refused {}: {}", self.stage, self.detail)
    }
}

/// The versioned interface names a surface host serves under
/// `brenn:processor@0.2.0`: the type-only imports and every interface a grant
/// legal on a surface links under that contract.
fn surface_v0_2_import_names() -> Vec<&'static str> {
    let contract = ProcessorContract::V0_2;
    let linked = ComponentGrant::ALL
        .into_iter()
        .filter(|grant| grant.illegal_on(ComponentHost::Surface).is_none())
        .filter_map(move |grant| grant.wit_import(contract));
    contract
        .type_only_imports()
        .iter()
        .copied()
        .chain(linked)
        .collect()
}

/// The interfaces a surface host serves only in part, by the name each is
/// linked under, with the members it serves.
fn surface_partly_served() -> Vec<(&'static str, &'static [&'static str])> {
    ComponentGrant::ALL
        .into_iter()
        .filter(|grant| grant.illegal_on(ComponentHost::Surface).is_none())
        .filter_map(|grant| match grant.served_members(ComponentHost::Surface) {
            ServedMembers::All => None,
            ServedMembers::Only(members) => grant
                .wit_import(ProcessorContract::V0_2)
                .map(|import| (import, members)),
        })
        .collect()
}

/// Whether a surface kind's component is built against the shapes this host
/// serves as `brenn:processor@0.2.0`: its import names, the members it imports
/// of an interface the host serves in part, the types of the `ports`, `calls`
/// and `blobs` functions it imports, and the type of its `receive` export.
/// Compiles the component from `bytes`, the artifact's contents, and
/// instantiates nothing. The caller reads the file, so an I/O failure is its to
/// name and never a refusal.
///
/// The page's transpiled glue is generated from the artifact's own types and
/// checks nothing against the host, so this is where an artifact that does not
/// have the contract's shape is refused rather than misread.
pub fn check_surface_component(bytes: &[u8]) -> Result<(), SurfaceComponentRefusal> {
    let refuse = |stage, detail: String| SurfaceComponentRefusal { stage, detail };
    let mut cfg = Config::new();
    pin_guest_feature_envelope(&mut cfg);
    let engine = Engine::new(&cfg).unwrap_or_else(|e| {
        panic!("failed to initialize wasmtime engine for a surface check: {e}")
    });
    let component = Component::new(&engine, bytes).map_err(|e| {
        refuse(
            SurfaceComponentStage::Name,
            format!("the artifact is not a loadable component: {e}"),
        )
    })?;

    let component_type = component.component_type();
    let names: Vec<&str> = component_type
        .imports(&engine)
        .map(|(name, _)| name)
        .collect();
    if detect_contract(names.iter().copied()) != ProcessorContract::V0_2 {
        return Err(refuse(
            SurfaceComponentStage::Name,
            format!(
                "it does not import {}, so it is not built against {}",
                ProcessorContract::V0_2_MARKER,
                ProcessorContract::V0_2,
            ),
        ));
    }
    let served = surface_v0_2_import_names();
    if let Some(name) = names.iter().find(|name| {
        !served
            .iter()
            .any(|canonical| semver_compat_match(name, canonical))
    }) {
        return Err(refuse(
            SurfaceComponentStage::Name,
            format!(
                "it imports {name:?}, which a surface host does not serve under {}; served: {}",
                ProcessorContract::V0_2,
                served.join(", "),
            ),
        ));
    }

    // An interface served in part: every function or resource the artifact
    // imports of it, under the served name or any semver-compatible alias the
    // typed definition below answers to, must be one the host serves. Types
    // cross no boundary unless a function uses them, so they pass.
    {
        use wasmtime::component::types::ComponentItem;
        let partly = surface_partly_served();
        for (name, import) in component_type.imports(&engine) {
            let Some((_, served)) = partly
                .iter()
                .find(|(linked, _)| semver_compat_match(name, linked))
            else {
                continue;
            };
            // A served name imported as something other than an instance is
            // refused at the type stage, as every served name is.
            let ComponentItem::ComponentInstance(instance) = import.ty else {
                continue;
            };
            for (member, export) in instance.exports(&engine) {
                if matches!(export.ty, ComponentItem::Type(_)) || served.contains(&member) {
                    continue;
                }
                return Err(refuse(
                    SurfaceComponentStage::Member {
                        interface: name.to_string(),
                        member: member.to_string(),
                        served,
                    },
                    format!(
                        "it imports {member:?} of {name:?}, which a surface host does not serve; \
                         served: {}",
                        served.join(", "),
                    ),
                ));
            }
        }
    }

    // `ports@0.2.0`, `calls@0.2.0`, `blobs@0.3.0` and `mqtt-port@0.4.0` are
    // linked with the backend's statically typed definitions, so
    // `instantiate_pre` type-checks each function the artifact imports from
    // them, and with them every `bus@0.2.0` type. Linking the whole of `blobs` is safe: the member stage
    // has refused every function of it a surface does not serve, under every
    // name the typed definition answers to. Nothing is instantiated, so no
    // backend implementation runs. The names they are linked under are listed
    // here, beside the definitions, because the stub pass must define nothing
    // under any name that aliases one: wasmtime looks an import up by its
    // exact name first, so a stub instance under the artifact's own `…/ports@0.2.1` would be found
    // before the typed `…/ports@0.2.0` and shadow it.
    let mut linker: Linker<ProcessorData> = Linker::new(&engine);
    ports_v0_2::add_to_linker::<_, HasSelf<ProcessorData>>(&mut linker, |d| d)
        .unwrap_or_else(|e| panic!("failed to add the 0.2.0 ports to a surface check: {e}"));
    calls_v0_2::add_to_linker::<_, HasSelf<ProcessorData>>(&mut linker, |d| d)
        .unwrap_or_else(|e| panic!("failed to add the 0.2.0 calls to a surface check: {e}"));
    processor_v0_3_bindings::brenn::processor0_3_0::blobs::add_to_linker::<
        _,
        HasSelf<ProcessorData>,
    >(&mut linker, |d| d)
    .unwrap_or_else(|e| panic!("failed to add the 0.3.0 blobs to a surface check: {e}"));
    processor_v0_4_bindings::brenn::processor0_4_0::mqtt_port::add_to_linker::<
        _,
        HasSelf<ProcessorData>,
    >(&mut linker, |d| d)
    .unwrap_or_else(|e| panic!("failed to add the 0.4.0 mqtt-port to a surface check: {e}"));
    let typed: Vec<&'static str> = [
        ComponentGrant::Ports,
        ComponentGrant::Calls,
        ComponentGrant::Blobs,
        ComponentGrant::MqttPort,
    ]
    .into_iter()
    .map(|grant| {
        grant
            .wit_import(ProcessorContract::V0_2)
            .unwrap_or_else(|| panic!("{} has no {} import", grant.word(), ProcessorContract::V0_2))
    })
    .collect();
    stub_untyped_surface_imports(&mut linker, &engine, &component, &typed)
        .map_err(|e| refuse(SurfaceComponentStage::ImportType, format!("{e:#}")))?;
    let instance_pre = linker
        .instantiate_pre(&component)
        .map_err(|e| refuse(SurfaceComponentStage::ImportType, format!("{e:#}")))?;

    processor_v0_2_bindings::ProcessorPre::new(instance_pre)
        .map(|_| ())
        .map_err(|e| refuse(SurfaceComponentStage::ExportType, format!("{e:#}")))
}

/// The surface check's stub pass: defines a trap for every function and
/// resource of each imported interface that has no typed definition, so that
/// `instantiate_pre` finds the interface linked and checks the rest.
///
/// An import whose name is a semver-compatible alias of one of `typed` gets
/// nothing, so wasmtime resolves it to the typed definition and refuses a
/// function that definition does not have. A root import that is not an
/// instance gets nothing either, and `instantiate_pre` refuses it as missing:
/// every name a surface host serves is an interface.
///
/// TODO(surface-check-untyped-imports): the functions of `log`, `alert`,
/// `config`, `dom` and `page-dom` are stubbed untyped here, so an import of one
/// of them with the wrong type passes this check and is misread on the page.
fn stub_untyped_surface_imports(
    linker: &mut Linker<ProcessorData>,
    engine: &Engine,
    component: &Component,
    typed: &[&str],
) -> wasmtime::Result<()> {
    use wasmtime::component::types::ComponentItem;
    for (name, import) in component.component_type().imports(engine) {
        if typed
            .iter()
            .any(|typed_name| semver_compat_match(name, typed_name))
        {
            continue;
        }
        if let ComponentItem::ComponentInstance(instance) = import.ty {
            stub_instance(&mut linker.instance(name)?, engine, name, &instance)?;
        }
    }
    Ok(())
}

/// Defines a trap for every function and resource `instance` exports, under
/// `linker`, which is the instance named `path`, walking nested instances.
fn stub_instance(
    linker: &mut wasmtime::component::LinkerInstance<'_, ProcessorData>,
    engine: &Engine,
    path: &str,
    instance: &wasmtime::component::types::ComponentInstance,
) -> wasmtime::Result<()> {
    use wasmtime::component::ResourceType;
    use wasmtime::component::types::ComponentItem;
    for (name, export) in instance.exports(engine) {
        match export.ty {
            ComponentItem::ComponentFunc(_) => {
                let qualified = format!("{path}#{name}");
                linker.func_new(name, move |_, _, _, _| {
                    wasmtime::bail!("unknown import: `{qualified}` has not been defined")
                })?;
            }
            ComponentItem::Resource(_) => {
                linker.resource(name, ResourceType::host::<()>(), |_, _| Ok(()))?;
            }
            ComponentItem::ComponentInstance(nested) => {
                stub_instance(&mut linker.instance(name)?, engine, name, &nested)?;
            }
            ComponentItem::CoreFunc(_)
            | ComponentItem::Module(_)
            | ComponentItem::Component(_)
            | ComponentItem::Type(_) => {}
        }
    }
    Ok(())
}

/// Version-strip, sort, and dedup a component's raw import names into the
/// manifest profile shape.
///
/// Sorting is by byte order, which `surface/emit-processor-manifest.sh` matches
/// with `LC_ALL=C sort -u`; the two must agree or the parity pin between them is
/// environment-dependent.
fn normalize_import_names<'a>(raw: impl Iterator<Item = &'a str>) -> Vec<String> {
    let mut names: Vec<String> = raw.map(|n| strip_import_version(n).to_string()).collect();
    names.sort_unstable();
    names.dedup();
    names
}

/// Drop a WIT import name's `@version` suffix, keeping the fully-qualified
/// package+interface portion (`brenn:processor/store@0.1.0` →
/// `brenn:processor/store`).
///
/// Splits at the *first* `@`: a legal WIT name carries at most one, after the
/// interface segment, so there is no second occurrence to preserve.
pub fn strip_import_version(name: &str) -> &str {
    name.split_once('@').map_or(name, |(base, _)| base)
}

/// Return `true` when `actual` is a semver-compatible version of `canonical`.
///
/// Mirrors wasmtime's own linker resolution (`alternate_lookup_key` and
/// `NameMap::get`):
/// - For `0.0.z`: only an identical name.
/// - For `0.minor.*`: same major (0) and same minor.
/// - For `>=1.x.*`: same major only.
///
/// Package+interface portion (before `@`) must be identical.
///
/// An identical name always matches, whatever the version shape. Past exact
/// equality, a prerelease on either side matches nothing, and `0.0.z` matches
/// nothing.
///
/// Uses `semver::Version` for parsing; build metadata is explicitly stripped
/// before parsing because wasmtime's `alternate_lookup_key` ignores it when
/// resolving imports.
///
/// `semver_mirror_matches_wasmtime_linker` in `tests/grants.rs` asserts this
/// function against a real `wasmtime::component::Linker` case by case.
pub fn semver_compat_match(actual: &str, canonical: &str) -> bool {
    if actual == canonical {
        return true;
    }
    // Split off version suffix: "brenn:processor/ports@0.1.0" → ("brenn:processor/ports", "0.1.0")
    let (actual_iface, actual_ver) = match actual.rsplit_once('@') {
        Some(pair) => pair,
        None => return actual == canonical,
    };
    let (canon_iface, canon_ver) = match canonical.rsplit_once('@') {
        Some(pair) => pair,
        None => return actual == canonical,
    };
    if actual_iface != canon_iface {
        return false;
    }
    // Build metadata (e.g. `+abc`) is stripped before parsing — wasmtime's own
    // alternate_lookup_key ignores build metadata when resolving imports.
    let av_str = actual_ver
        .split_once('+')
        .map(|(base, _)| base)
        .unwrap_or(actual_ver);
    let cv_str = canon_ver
        .split_once('+')
        .map(|(base, _)| base)
        .unwrap_or(canon_ver);

    let av = match semver::Version::parse(av_str) {
        Ok(v) => v,
        Err(_) => return false,
    };
    let cv = match semver::Version::parse(cv_str) {
        Ok(v) => v,
        Err(_) => return false,
    };

    // Reject prerelease versions (incompatible per wasmtime rule).
    if !av.pre.is_empty() || !cv.pre.is_empty() {
        return false;
    }

    // Rule selection is driven by the canonical (host-registered) version, mirroring
    // wasmtime's linker which resolves against the host-provided name.
    if cv.major >= 1 {
        // ≥1.0.0: same major only.
        av.major == cv.major
    } else if cv.minor > 0 {
        // 0.minor.*: same major (must both be 0) and same minor.
        av.major == cv.major && av.minor == cv.minor
    } else {
        // 0.0.z: nothing is compatible with it. Only the exact-name match above binds,
        // so two spellings of the same version (`0.0.1` vs `0.0.1+meta`) do not.
        false
    }
}

/// The capability a WIT import name is under `contract`, or `None` for a name
/// the host links nothing for under it.
///
/// Matching is semver-compatible rather than exact-string — see
/// [`semver_compat_match`] — because a component built against a compatible
/// version of an interface is one wasmtime's own linker binds.
///
/// The vocabulary is [`ComponentGrant`] itself: the words an operator writes,
/// the words a specification requires and the interfaces this host links are
/// one set, and the grant that names no interface simply never matches.
pub fn capability_for_import(name: &str, contract: ProcessorContract) -> Option<ComponentGrant> {
    ComponentGrant::ALL.into_iter().find(|grant| {
        grant
            .wit_import(contract)
            .is_some_and(|canonical| semver_compat_match(name, canonical))
    })
}

/// Add the host functions one granted capability names to the linker.
///
/// Deny-by-default is structural: a component importing an interface no grant
/// added here fails `instantiate_pre`.
///
/// `Ports` and `Calls` link the implementation of `contract`'s own shape;
/// `Blobs` links its one `@0.3.0` interface and `MqttPort` its one `@0.4.0`
/// interface under either contract, though only a 0.2.0 artifact can import
/// either; every other word links the one implementation both contracts
/// import.
fn add_capability_to_linker(
    grant: ComponentGrant,
    contract: ProcessorContract,
    linker: &mut Linker<ProcessorData>,
) -> wasmtime::Result<()> {
    match (grant, contract) {
        (ComponentGrant::Ports, ProcessorContract::V0_1) => {
            processor_bindings::brenn::processor::ports::add_to_linker::<_, HasSelf<ProcessorData>>(
                linker,
                |d| d,
            )
        }
        (ComponentGrant::Ports, ProcessorContract::V0_2) => {
            ports_v0_2::add_to_linker::<_, HasSelf<ProcessorData>>(linker, |d| d)
        }
        (ComponentGrant::Calls, ProcessorContract::V0_1) => {
            processor_bindings::brenn::processor::calls::add_to_linker::<_, HasSelf<ProcessorData>>(
                linker,
                |d| d,
            )
        }
        (ComponentGrant::Calls, ProcessorContract::V0_2) => {
            calls_v0_2::add_to_linker::<_, HasSelf<ProcessorData>>(linker, |d| d)
        }
        (ComponentGrant::Blobs, _) => {
            processor_v0_3_bindings::brenn::processor0_3_0::blobs::add_to_linker::<
                _,
                HasSelf<ProcessorData>,
            >(linker, |d| d)
        }
        (ComponentGrant::MqttPort, _) => {
            processor_v0_4_bindings::brenn::processor0_4_0::mqtt_port::add_to_linker::<
                _,
                HasSelf<ProcessorData>,
            >(linker, |d| d)
        }
        (grant, _) => add_shared_capability_to_linker(grant, linker),
    }
}

/// Add the host functions of a capability whose interface both contracts
/// import at its `@0.1.0` name.
fn add_shared_capability_to_linker(
    grant: ComponentGrant,
    linker: &mut Linker<ProcessorData>,
) -> wasmtime::Result<()> {
    match grant {
        ComponentGrant::Ports
        | ComponentGrant::Calls
        | ComponentGrant::Blobs
        | ComponentGrant::MqttPort => {
            unreachable!("`{}` links an interface of its own version", grant.word())
        }
        ComponentGrant::Store => processor_bindings::brenn::processor::store::add_to_linker::<
            _,
            HasSelf<ProcessorData>,
        >(linker, |d| d),
        ComponentGrant::Log => processor_bindings::brenn::processor::log::add_to_linker::<
            _,
            HasSelf<ProcessorData>,
        >(linker, |d| d),
        ComponentGrant::Alert => processor_bindings::brenn::processor::alert::add_to_linker::<
            _,
            HasSelf<ProcessorData>,
        >(linker, |d| d),
        ComponentGrant::Config => processor_bindings::brenn::processor::config::add_to_linker::<
            _,
            HasSelf<ProcessorData>,
        >(linker, |d| d),
        ComponentGrant::Mqtt => processor_bindings::brenn::processor::mqtt::add_to_linker::<
            _,
            HasSelf<ProcessorData>,
        >(linker, |d| d),
        ComponentGrant::Tools => processor_bindings::brenn::processor::tools::add_to_linker::<
            _,
            HasSelf<ProcessorData>,
        >(linker, |d| d),
        ComponentGrant::Provides => {
            processor_bindings::brenn::processor::provides::add_to_linker::<_, HasSelf<ProcessorData>>(
                linker,
                |d| d,
            )
        }
        // Callers must not pass a word that names no interface.
        ComponentGrant::Takeover => unreachable!("`takeover` links no interface"),
        // Callers must not pass a word this host cannot implement. Both are
        // refused on a top-level placement by the config front end, so reaching
        // here means that refusal was bypassed.
        ComponentGrant::Dom | ComponentGrant::PageDom => {
            unreachable!(
                "`{}` is a page capability and no backend host links it",
                grant.word()
            )
        }
    }
}

// ---------------------------------------------------------------------------

/// Load spec for `ProcessorComponent::load`.
pub struct ProcessorLoadSpec<'a> {
    pub component_path: &'a Path,
    pub slug: &'a str,
    /// Logical port name → resolved binding + per-sink publish budget.
    pub output_ports: HashMap<String, OutputPortSpec>,
    /// Every port name the component's specification declares with direction
    /// `out` or `io` — the complete vocabulary this component may legally
    /// publish to, wired or not. A superset of `output_ports`' keys: a declared
    /// port the deployer chose not to bind is here and not there, and a publish
    /// to it is dropped rather than refused. A name absent from this set is a
    /// contract violation and traps the activation.
    pub declared_out_ports: std::collections::BTreeSet<String>,
    /// Every declared port whose specification names parameters, with the
    /// names it declares. A publish on such a port gives exactly that set; one
    /// that gives another set, or none, traps the activation. Every key is in
    /// `declared_out_ports`.
    pub port_parameters: PortParameters,
    /// Every declared `out` port the class declares `on mqtt`: the ports
    /// `mqtt-port.publish` and `mqtt-port.outcome-port` accept, and no other.
    /// Each maps to `mqtt-port.outcome-port`'s answer: the input port bound to
    /// the outcome destination its binding names, or `None` when there is
    /// none. Every key is in `declared_out_ports` and every input port a key
    /// of `input_amplification_mt`.
    pub mqtt_typed_ports: MqttTypedPorts,
    /// Logical input port name → publish amplification in millitokens. Every
    /// bound input port must appear (windows are built from the same config);
    /// a missing entry for a driven window is a host invariant violation.
    pub input_amplification_mt: HashMap<String, u64>,
    /// ACL-allowed MQTT client slug → per-sink publish budget. Empty when the
    /// component has no MQTT publish ACL.
    pub mqtt_sinks: HashMap<String, SinkBudget>,
    /// Operator-supplied config map for this component. Pass an empty map for
    /// components that read no config.
    pub config: HashMap<String, String>,
    /// Capability interfaces to link for this component (deny-by-default).
    /// Only listed capabilities are added to the linker; all others are absent.
    /// Validated by the caller (bootstrap config cross-validation) and re-asserted
    /// in `load` via `enforce_grants`.
    pub grants: std::collections::BTreeSet<ComponentGrant>,
    /// Path to the per-component SQLite KV store. `Some` iff the component has
    /// the `Store` grant; `None` = no store linked. The caller (bootstrap) enforces
    /// the invariant; `load` re-asserts via `assert!` (fires in both debug and release).
    pub store_path: Option<&'a Path>,
    pub max_page_count: u32,
    pub max_payload_bytes: usize,
    /// Host callback for guest-originated alerts (via the `alert` WIT interface).
    /// Required — no `Option`: when alerting is unconfigured, pass a no-op impl.
    pub alerter: Arc<dyn ProcessorAlerter>,
    /// Output-channel ACL. Called in `do_publish` with the resolved channel
    /// address after the port→channel lookup. Required — no `Option`; pass an
    /// allow-all closure (`Arc::new(|_| true)`) for callers with no policy.
    pub output_acl: OutputAclFn,
    /// Host seam deciding MQTT publishes (the `mqtt` interface). `Some` iff
    /// the component has the `Mqtt` grant; `None` = no MQTT egress linked.
    /// The caller (bootstrap) enforces the invariant; the host fn is unreachable
    /// when the `Mqtt` capability is not linked, so `None` is a structural
    /// backstop.
    pub mqtt_publish: Option<MqttPublishFn>,
    /// Host seam for the `tools` interface (fast execution + async validation).
    /// `Some` iff the component has the `Tools` grant; `None` = no tool surface.
    /// The caller (bootstrap) enforces the invariant; the host fns are unreachable
    /// when the `Tools` capability is not linked, so `None` is a structural
    /// backstop.
    pub tool_host: Option<ToolHostFn>,
    /// Host seam for the `provides` interface (completion + on-behalf-of async
    /// calls). `Some` iff the component has the `Provides` grant; `None` = no
    /// provider surface. Asserted at load, as `tool_host` is.
    pub provides_host: Option<ProvidesHostFn>,
    /// Every port name the component's specification declares `call`. A call to
    /// a name in it that `calls` does not wire is answered `unwired`; a name
    /// outside it traps the activation.
    pub declared_call_ports: std::collections::BTreeSet<String>,
    /// The resolved `call` wiring: declared port → the peer it reaches. A subset
    /// of `declared_call_ports`' names, asserted so at load.
    pub calls: HashMap<String, ProcessorCallTarget>,
    /// Host seam for the `calls` interface. `Some` iff the component has the
    /// `Calls` grant; `None` = no peer-call surface. The caller (bootstrap)
    /// enforces the invariant; the host fn is unreachable when the `Calls`
    /// capability is not linked, so `None` is a structural backstop.
    pub sync_caller: Option<SyncCallerFn>,
    /// Host seam for the `blobs` interface. `Some` iff the component has the
    /// `Blobs` grant; asserted at load, as `tool_host` is.
    pub blob_host: Option<BlobHostFn>,
    /// The figures each activation's fuel is computed from. None may be below
    /// [`FuelFigures::STANDARD`]; asserted at load.
    pub fuel: FuelFigures,
}

impl<'a> ProcessorLoadSpec<'a> {
    /// The spec of a component that imports nothing and is wired to nothing:
    /// every capability seam absent, every table empty, the store closed.
    ///
    /// Every default is the deny-by-default answer — no grants, no peer caller,
    /// no MQTT, no tools, no store, an allow-all output ACL over an empty port
    /// table (which wires nothing) and an alerter that drops. The fuel figures are
    /// the standard ones.
    ///
    /// Not a `Default` impl: a component has no meaningful path or slug, and a
    /// `..Default::default()` that silently supplied "" for both would turn a
    /// forgotten field into a component that loads as somebody else.
    #[doc(hidden)]
    #[must_use]
    pub fn minimal(component_path: &'a Path, slug: &'a str) -> Self {
        /// Drops every guest alert: a fixture that means to read one passes its
        /// own.
        struct SilentAlerter;
        impl ProcessorAlerter for SilentAlerter {
            fn alert(&self, _severity: GuestAlertSeverity, _title: &str, _body: &str) {}
        }
        Self {
            component_path,
            slug,
            output_ports: HashMap::new(),
            declared_out_ports: std::collections::BTreeSet::new(),
            port_parameters: Default::default(),
            mqtt_typed_ports: MqttTypedPorts::new(),
            input_amplification_mt: HashMap::new(),
            mqtt_sinks: HashMap::new(),
            config: HashMap::new(),
            grants: std::collections::BTreeSet::new(),
            store_path: None,
            max_page_count: crate::store::DEFAULT_MAX_PAGE_COUNT,
            max_payload_bytes: 1024 * 1024,
            alerter: Arc::new(SilentAlerter),
            output_acl: Arc::new(|_| true),
            mqtt_publish: None,
            tool_host: None,
            provides_host: None,
            declared_call_ports: std::collections::BTreeSet::new(),
            calls: HashMap::new(),
            sync_caller: None,
            blob_host: None,
            fuel: FuelFigures::STANDARD,
        }
    }
}

/// A component's KV store: where it lives, and the handle once it is open.
///
/// The two are apart because a store file admits exactly one `KvStore` in the
/// process, so opening cannot be part of loading — see
/// [`ProcessorComponent::open_store`] and [`ReplayComponent::open_store`].
struct DeferredStore {
    path: std::path::PathBuf,
    max_page_count: u32,
    opened: OnceLock<Arc<KvStore>>,
}

impl DeferredStore {
    /// Open the file, once. `holder` names the component in either panic, which
    /// is the only thing the two callers differ in.
    ///
    /// # Panics
    ///
    /// If called twice, or if the path is already open elsewhere in the
    /// process.
    fn open(&self, holder: &str) {
        let opened = KvStore::open(&self.path, self.max_page_count);
        assert!(
            self.opened.set(opened).is_ok(),
            "{holder}: open_store called twice for {}",
            self.path.display(),
        );
    }

    /// The open handle.
    ///
    /// # Panics
    ///
    /// If [`open`](Self::open) was never called: reading a store that silently
    /// went missing would answer out of an empty namespace and write into
    /// nothing.
    fn handle(&self, holder: &str) -> &Arc<KvStore> {
        self.opened.get().unwrap_or_else(|| {
            panic!(
                "{holder}: its store at {} was never opened — call open_store before \
                 using it",
                self.path.display(),
            )
        })
    }
}

/// A pre-instantiated component, typed by the contract its artifact declares.
enum ContractPre {
    V0_1(ProcessorPre<ProcessorData>),
    V0_2(processor_v0_2_bindings::ProcessorPre<ProcessorData>),
}

impl ContractPre {
    fn contract(&self) -> ProcessorContract {
        match self {
            Self::V0_1(_) => ProcessorContract::V0_1,
            Self::V0_2(_) => ProcessorContract::V0_2,
        }
    }
}

/// Loaded, pre-linked processor component for bus consumption and publication.
///
/// The pre-instantiated handle is built once in `load`; per-call cost is
/// instantiation + store-build + the single `receive` WIT call.
pub struct ProcessorComponent {
    engine: Engine,
    processor_pre: ContractPre,
    /// `None` when the component does not have the `Store` grant. Present but
    /// unopened between [`load`](Self::load) and
    /// [`open_store`](Self::open_store).
    store: Option<DeferredStore>,
    /// Logical port name → resolved binding + per-sink publish budget.
    output_ports: Arc<HashMap<String, OutputPortSpec>>,
    /// The specification's declared `out`/`io` port vocabulary; a superset of
    /// `output_ports`' keys, asserted so at load.
    declared_out_ports: Arc<std::collections::BTreeSet<String>>,
    /// The declared parameters of each port that has any.
    port_parameters: Arc<PortParameters>,
    /// The ports the class declares `on mqtt`, with their `outcome-port`
    /// answers.
    mqtt_typed_ports: Arc<MqttTypedPorts>,
    /// Logical input port name → publish amplification in millitokens.
    input_amplification_mt: Arc<HashMap<String, u64>>,
    /// ACL-allowed MQTT client slug → per-sink publish budget.
    mqtt_sinks: Arc<HashMap<String, SinkBudget>>,
    /// Persistent per-sink token carryover between activations (millitokens).
    /// Activations for one component are serialized by the dispatch loop; the guard
    /// is held across the whole activation (`lock_carry_for_activation`), so a
    /// concurrent activation panics on `try_lock` rather than corrupting the bucket.
    publish_carry: std::sync::Mutex<HashMap<SinkKey, u64>>,
    config: Arc<HashMap<String, String>>,
    slug: Arc<str>,
    max_payload_bytes: usize,
    alerter: Arc<dyn ProcessorAlerter>,
    output_acl: OutputAclFn,
    /// `None` when the component lacks the `Mqtt` grant (the `mqtt` interface is
    /// then unlinked and the host fn unreachable).
    mqtt_publish: Option<MqttPublishFn>,
    /// `None` when the component lacks the `Tools` grant (the `tools` interface is
    /// then unlinked and the host fns unreachable).
    tool_host: Option<ToolHostFn>,
    /// `None` when the component lacks the `Provides` grant (the `provides`
    /// interface is then unlinked and the host fns unreachable).
    provides_host: Option<ProvidesHostFn>,
    /// The specification's declared `call` port vocabulary.
    declared_call_ports: Arc<std::collections::BTreeSet<String>>,
    /// Declared `call` port → the peer the document wired it to.
    calls: Arc<HashMap<String, ProcessorCallTarget>>,
    /// `None` when the component lacks the `Calls` grant (the `calls` interface
    /// is then unlinked and the host fn unreachable).
    sync_caller: Option<SyncCallerFn>,
    /// Whether the component holds the `Ports` grant.
    ports_granted: bool,
    /// `None` when the component lacks the `Blobs` grant (the `blobs`
    /// interface is then unlinked and its host fns unreachable).
    blob_host: Option<BlobHostFn>,
    fuel: FuelFigures,
}

/// The store resource limiter every processor activation runs under.
///
/// One place, so the caps a test asserts are the caps a guest runs against.
/// `trap_on_grow_failure` makes an over-cap `memory.grow` / `table.grow` a
/// deterministic trap instead of a `-1` the guest could paper over.
pub fn processor_store_limits() -> StoreLimits {
    processor_store_limits_with_memory(PROCESSOR_MAX_MEMORY_BYTES)
}

/// `processor_store_limits` with the per-memory ceiling replaced by `memory_size`.
///
/// The one builder both the production limiter and `handle_with_memory_limit` go
/// through: every cap but `memory_size` is spelled once, so a cap added here cannot
/// reach production while missing the store a memory-override test runs under.
fn processor_store_limits_with_memory(memory_size: usize) -> StoreLimits {
    StoreLimitsBuilder::new()
        .memory_size(memory_size)
        .memories(PROCESSOR_MAX_MEMORIES)
        .table_elements(PROCESSOR_MAX_TABLE_ELEMENTS)
        .instances(PROCESSOR_MAX_INSTANCES)
        .tables(PROCESSOR_MAX_TABLES)
        .trap_on_grow_failure(true)
        .build()
}

/// Panic unless a load spec's typed ports are declared out ports and each
/// outcome port is a bound input port.
///
/// Config resolution never builds either; asserted because a hand-built load
/// spec reaches this loader without it.
fn assert_mqtt_typed_ports(spec: &ProcessorLoadSpec<'_>) {
    for (port, outcome_port) in &spec.mqtt_typed_ports {
        assert!(
            spec.declared_out_ports.contains(port),
            "processor {}: port {port:?} is declared `on mqtt` but is not in the component's \
             declared port vocabulary {:?}",
            spec.slug,
            spec.declared_out_ports,
        );
        if let Some(input) = outcome_port {
            assert!(
                spec.input_amplification_mt.contains_key(input),
                "processor {}: port {port:?}'s outcome port {input:?} is not a bound input port",
                spec.slug,
            );
        }
    }
}

/// Panic unless a load spec's host seam is set exactly when its grant is held.
///
/// Bootstrap wires each seam iff it grants the matching word; `load` re-asserts
/// it because it is a public API callable by out-of-tree hosts that bypass the
/// config-layer cross-validation. A linked interface without its seam would
/// `.expect`-panic at the first guest call; a seam without its grant is wiring
/// the component was never given. `seam` names the field as the message shows
/// it (`"tool_host seam"`, `"store_path"`).
fn assert_seam_iff_grant(
    slug: &str,
    seam: &str,
    has_seam: bool,
    grants: &std::collections::BTreeSet<ComponentGrant>,
    grant: ComponentGrant,
) {
    let granted = grants.contains(&grant);
    assert_eq!(
        has_seam,
        granted,
        "component {slug}: {seam} ({}) and {grant:?} grant ({}) must both be set or both absent",
        if has_seam { "Some" } else { "None" },
        if granted { "granted" } else { "not granted" },
    );
}

/// Panic unless every figure of a load spec's fuel is at least the standard.
///
/// A figure written lower counts as the standard, so a lower one here is a
/// caller that did not apply [`FuelFigures::effective`].
fn assert_fuel_at_least_standard(slug: &str, fuel: FuelFigures) {
    let below: Vec<&str> = fuel
        .short_of(FuelFigures::STANDARD)
        .map(FuelFigure::key)
        .collect();
    assert!(
        below.is_empty(),
        "component {slug}: fuel figures {below:?} are below the standard: {fuel:?}",
    );
}

/// The message of a trap or failed instantiation in `store`.
///
/// The cause comes first, then the full error, so that the cause survives
/// truncation of a long backtrace. When the fuel ran out, the grant, which is
/// computed per activation, follows the cause.
fn trap_message(store: &Store<ProcessorData>, error: &wasmtime::Error) -> String {
    // The backtrace, when there is one, is the outermost layer.
    let backtrace = usize::from(error.is::<wasmtime::WasmBacktrace>());
    let cause: Vec<String> = error
        .chain()
        .skip(backtrace)
        .map(|layer| layer.to_string())
        .collect();
    let grant = match error.downcast_ref::<wasmtime::Trap>() {
        Some(wasmtime::Trap::OutOfFuel) => format!(" (granted {})", store.data().granted_fuel),
        _ => String::new(),
    };
    format!("{}{grant}: {error:#}", cause.join(": "))
}

impl ProcessorComponent {
    /// Load a processor component from a `.wasm` artifact at `spec.component_path`.
    ///
    /// Builds a dedicated wasmtime `Engine` with fuel consumption AND epoch
    /// interruption enabled. Links only the capability interfaces listed in
    /// `spec.grants` (deny-by-default); unlisted interfaces are absent from the
    /// linker — `instantiate_pre` will reject any component that imports them.
    /// Runs `enforce_grants` before `instantiate_pre` to surface the named
    /// capability diagnostic rather than a raw wasmtime error.
    /// Spawns one process-lifetime epoch ticker thread per component.
    /// Panics on any failure — per backend robustness rules; a
    /// missing/unloadable component at bootstrap is a fatal config error.
    pub fn load(spec: ProcessorLoadSpec<'_>) -> Self {
        let mut cfg = Config::new();
        cfg.consume_fuel(true);
        cfg.epoch_interruption(true);
        pin_guest_feature_envelope(&mut cfg);
        let engine = Engine::new(&cfg)
            .unwrap_or_else(|e| panic!("failed to initialize wasmtime engine for processor: {e}"));

        for grant in &spec.grants {
            // Hosting legality first, from its one home: a page capability in a
            // backend load spec is a caller that built its grant set wrong,
            // whether the word names an interface no backend host implements or
            // no interface at all.
            if let Some(why) = grant.illegal_on(ComponentHost::TopLevel) {
                panic!("component {}: {why}", spec.slug);
            }
            // Then the linker's own precondition. Every word legal here names an
            // interface, and the linker has an arm only for words that do.
            assert!(
                grant.names_interface(),
                "component {}: granted `{}`, which names no WIT interface",
                spec.slug,
                grant.word(),
            );
        }

        assert_seam_iff_grant(
            spec.slug,
            "store_path",
            spec.store_path.is_some(),
            &spec.grants,
            ComponentGrant::Store,
        );
        assert_seam_iff_grant(
            spec.slug,
            "mqtt_publish callback",
            spec.mqtt_publish.is_some(),
            &spec.grants,
            ComponentGrant::Mqtt,
        );
        assert_seam_iff_grant(
            spec.slug,
            "tool_host seam",
            spec.tool_host.is_some(),
            &spec.grants,
            ComponentGrant::Tools,
        );
        assert_seam_iff_grant(
            spec.slug,
            "provides_host seam",
            spec.provides_host.is_some(),
            &spec.grants,
            ComponentGrant::Provides,
        );
        assert_seam_iff_grant(
            spec.slug,
            "sync_caller seam",
            spec.sync_caller.is_some(),
            &spec.grants,
            ComponentGrant::Calls,
        );
        assert_seam_iff_grant(
            spec.slug,
            "blob_host seam",
            spec.blob_host.is_some(),
            &spec.grants,
            ComponentGrant::Blobs,
        );

        assert_fuel_at_least_standard(spec.slug, spec.fuel);

        let component = Component::from_file(&engine, spec.component_path).unwrap_or_else(|e| {
            panic!(
                "failed to load processor component from {}: {e}\n\
                     Rebuild the component artifacts",
                spec.component_path.display()
            )
        });

        // Import-reflection check: name each capability violation before
        // instantiate_pre's opaque error, and learn the contract the artifact is
        // built against, which decides what is linked. instantiate_pre remains
        // as the structural backstop (defense in depth).
        let contract = Self::enforce_grants(spec.slug, &engine, &component, &spec.grants);

        // Conditional linking: only granted capabilities are added to the
        // linker, each in the shape of the component's own contract.
        // Deny-by-default is structural — an ungranted import makes
        // instantiate_pre fail.
        let mut linker: Linker<ProcessorData> = Linker::new(&engine);
        for grant in &spec.grants {
            add_capability_to_linker(*grant, contract, &mut linker).unwrap_or_else(|e| {
                panic!(
                    "component {}: failed to add {} to the {contract} linker: {e}",
                    spec.slug,
                    grant.word()
                )
            });
        }

        // TODO(stale-contract-import-side-fixture): no test pins a refusal by
        // import type on this host; the panic below words a wrong type and a
        // missing grant alike.
        let instance_pre = linker.instantiate_pre(&component).unwrap_or_else(|e| {
            panic!(
                "processor component pre-instantiation failed — import not linked \
                 (grant missing or WIT namespace mismatch): {e}"
            )
        });
        let export_check = |e: wasmtime::Error| -> ! {
            panic!(
                "processor component pre-instantiation failed — export type-check failed \
                 (stale .wasm or WIT signature changed): {e}"
            )
        };
        let processor_pre = match contract {
            ProcessorContract::V0_1 => ContractPre::V0_1(
                ProcessorPre::new(instance_pre).unwrap_or_else(|e| export_check(e)),
            ),
            ProcessorContract::V0_2 => ContractPre::V0_2(
                processor_v0_2_bindings::ProcessorPre::new(instance_pre)
                    .unwrap_or_else(|e| export_check(e)),
            ),
        };

        // The file is not opened here: a store may be held by an instance of
        // this same consumer that is still running, and a host that loads a
        // replacement before retiring the old one must not be refused for it.
        // See `DeferredStore`.
        let store = spec.store_path.map(|path| DeferredStore {
            path: path.to_path_buf(),
            max_page_count: spec.max_page_count,
            opened: OnceLock::new(),
        });

        // Spawn an epoch ticker thread for this engine.
        // Uses an EngineWeak so the thread exits naturally when ProcessorComponent
        // is dropped (engine is the only strong ref). N consumers = N ticker threads;
        // N is small (single digits), acceptable.
        {
            let engine_weak: EngineWeak = engine.weak();
            std::thread::Builder::new()
                .name(format!("wasm-epoch-{}", spec.slug))
                .spawn(move || {
                    loop {
                        std::thread::sleep(std::time::Duration::from_millis(
                            PROCESSOR_EPOCH_TICK_MS,
                        ));
                        match engine_weak.upgrade() {
                            Some(e) => e.increment_epoch(),
                            None => break, // ProcessorComponent dropped; exit ticker.
                        }
                    }
                })
                .unwrap_or_else(|e| {
                    panic!("failed to spawn epoch ticker thread for {}: {e}", spec.slug)
                });
        }

        // A parameterized port outside the vocabulary would trap every publish
        // on it before its parameters were read.
        for port in spec.port_parameters.keys() {
            assert!(
                spec.declared_out_ports.contains(port),
                "processor {}: port {port:?} declares parameters but is not in the \
                 component's declared port vocabulary {:?}",
                spec.slug,
                spec.declared_out_ports,
            );
        }

        assert_mqtt_typed_ports(&spec);

        // Persistent carryover starts at 0 for every sink (each output port and
        // each MQTT client slug). Missing keys read as 0, but seeding them keeps
        // the map self-describing.
        let mut publish_carry: HashMap<SinkKey, u64> = HashMap::new();
        for port in spec.output_ports.keys() {
            // A bound port outside the declared vocabulary would make the host's
            // three-way publish rule incoherent — the port would deliver and
            // simultaneously be a contract violation. Config resolution already
            // refuses it; asserted again because a hand-built load spec reaches
            // this loader without passing through that refusal.
            assert!(
                spec.declared_out_ports.contains(port),
                "processor {}: output port {port:?} is bound but is not in the \
                 component's declared port vocabulary {:?}",
                spec.slug,
                spec.declared_out_ports,
            );
            publish_carry.insert(SinkKey::Port(port.clone()), 0);
        }
        for client in spec.mqtt_sinks.keys() {
            publish_carry.insert(SinkKey::MqttClient(client.clone()), 0);
        }

        // Same rule on the call side: a wired port outside the declared
        // vocabulary would be reachable by the host and unreachable by the
        // guest, which traps on it. Config resolution refuses it; asserted
        // again because a hand-built load spec does not pass through that.
        for port in spec.calls.keys() {
            assert!(
                spec.declared_call_ports.contains(port),
                "processor {}: call port {port:?} is wired but is not in the component's \
                 declared call vocabulary {:?}",
                spec.slug,
                spec.declared_call_ports,
            );
        }

        let ports_granted = spec.grants.contains(&ComponentGrant::Ports);
        Self {
            engine,
            processor_pre,
            store,
            output_ports: Arc::new(spec.output_ports),
            declared_out_ports: Arc::new(spec.declared_out_ports),
            port_parameters: Arc::new(spec.port_parameters),
            mqtt_typed_ports: Arc::new(spec.mqtt_typed_ports),
            input_amplification_mt: Arc::new(spec.input_amplification_mt),
            mqtt_sinks: Arc::new(spec.mqtt_sinks),
            publish_carry: std::sync::Mutex::new(publish_carry),
            config: Arc::new(spec.config),
            slug: Arc::from(spec.slug),
            max_payload_bytes: spec.max_payload_bytes,
            alerter: spec.alerter,
            output_acl: spec.output_acl,
            mqtt_publish: spec.mqtt_publish,
            tool_host: spec.tool_host,
            provides_host: spec.provides_host,
            declared_call_ports: Arc::new(spec.declared_call_ports),
            calls: Arc::new(spec.calls),
            sync_caller: spec.sync_caller,
            ports_granted,
            blob_host: spec.blob_host,
            fuel: spec.fuel,
        }
    }

    /// The figures each activation's fuel is computed from.
    pub fn fuel(&self) -> &FuelFigures {
        &self.fuel
    }

    /// The component contract the artifact was detected to be built against.
    pub fn contract(&self) -> ProcessorContract {
        self.processor_pre.contract()
    }

    /// Reflect the component's declared imports against the grant set.
    ///
    /// Called at load, between `Component::from_file` and `linker.instantiate_pre`,
    /// so capability problems surface with a named diagnostic rather than a raw
    /// wasmtime error. `instantiate_pre` remains as the structural backstop.
    ///
    /// Panics listing ALL violations so the operator can fix in one pass.
    fn enforce_grants(
        slug: &str,
        engine: &Engine,
        component: &Component,
        grants: &std::collections::BTreeSet<ComponentGrant>,
    ) -> ProcessorContract {
        let component_type = component.component_type();
        let names: Vec<&str> = component_type
            .imports(engine)
            .map(|(name, _)| name)
            .collect();
        let (contract, imported_caps) =
            check_component_imports(slug, names.iter().copied(), grants).unwrap_or_else(
                |violations| {
                    panic!(
                        "WASM component grant check failed:\n{}",
                        violations.join("\n")
                    )
                },
            );

        // Observability: log granted set and actually-imported capability set.
        let granted_names: Vec<&str> = grants.iter().map(|c| c.word()).collect();
        let imported_names: Vec<&str> = imported_caps.iter().map(|c| c.word()).collect();
        info!(
            slug = slug,
            contract = %contract,
            granted = ?granted_names,
            imported = ?imported_names,
            "WASM component grant check passed",
        );
        contract
    }

    /// Seed the per-sink activation budget map from persistent carryover plus
    /// this activation's fill and input grant. One entry per output port and per
    /// MQTT client sink.
    fn seed_publish_budgets(
        &self,
        carry: &HashMap<SinkKey, u64>,
        grant_input_mt: u64,
    ) -> HashMap<SinkKey, u64> {
        let mut budgets: HashMap<SinkKey, u64> =
            HashMap::with_capacity(self.output_ports.len() + self.mqtt_sinks.len());
        for (port, spec) in self.output_ports.iter() {
            let key = SinkKey::Port(port.clone());
            let carry_mt = carry.get(&key).copied().unwrap_or(0);
            let seeded = seed_sink_budget(carry_mt, spec.budget, grant_input_mt);
            budgets.insert(key, seeded);
        }
        for (client, budget) in self.mqtt_sinks.iter() {
            let key = SinkKey::MqttClient(client.clone());
            let carry_mt = carry.get(&key).copied().unwrap_or(0);
            let seeded = seed_sink_budget(carry_mt, *budget, grant_input_mt);
            budgets.insert(key, seeded);
        }
        budgets
    }

    fn make_store(
        &self,
        fuel: u64,
        publish_budget_by_sink: HashMap<SinkKey, u64>,
        call_chain: Vec<String>,
    ) -> Store<ProcessorData> {
        let limits = processor_store_limits();
        let mut store = Store::new(
            &self.engine,
            ProcessorData {
                resource_table: ResourceTable::new(),
                granted_fuel: fuel,
                limits,
                kv_store: self.kv_store(),
                output_ports: Arc::clone(&self.output_ports),
                declared_out_ports: Arc::clone(&self.declared_out_ports),
                port_parameters: Arc::clone(&self.port_parameters),
                mqtt_typed_ports: Arc::clone(&self.mqtt_typed_ports),
                config: Arc::clone(&self.config),
                slug: Arc::clone(&self.slug),
                gate: ActivationGate::new(self.max_payload_bytes, publish_budget_by_sink),
                publish_suppressed_by_sink: HashMap::new(),
                text_only_refusals: HashMap::new(),
                publish_buffer: Vec::new(),
                alerter: Arc::clone(&self.alerter),
                output_acl: Arc::clone(&self.output_acl),
                mqtt_publish: self.mqtt_publish.clone(),
                log_call_count: 0,
                alert_call_count: 0,
                tool_host: self.tool_host.clone(),
                provides_host: self.provides_host.clone(),
                tool_request_buffer: Vec::new(),
                tool_call_count: 0,
                complete_call_count: 0,
                deferred_op_buffer: Vec::new(),
                deferred_index_bounds: HashMap::new(),
                sync_caller: self.sync_caller.clone(),
                declared_call_ports: Arc::clone(&self.declared_call_ports),
                calls: Arc::clone(&self.calls),
                call_chain: Arc::new(call_chain),
                activation_start: Instant::now(),
                blocked: std::time::Duration::ZERO,
                // Overwritten by `arm_epoch` below, which is the only thing that
                // sets this field and the deadline it must agree with.
                epoch_budget: std::time::Duration::ZERO,
                blob: blobs::ActivationBlobs::new(self.blob_host.clone(), self.ports_granted),
            },
        );
        store.limiter(|d| &mut d.limits);
        store
            .set_fuel(fuel)
            .unwrap_or_else(|e| panic!("failed to set fuel on processor store: {e}"));
        Self::arm_epoch(&mut store, PROCESSOR_EPOCH_DEADLINE_TICKS);
        store
    }

    /// Arm this store's epoch deadline at `ticks`, and record the same number as
    /// the activation's own time budget.
    ///
    /// The two are one fact in two currencies — wasmtime counts ticks, the
    /// deadline callback below reasons in wall time — and nothing outside this
    /// function may set either, because a store whose `epoch_budget` disagrees
    /// with the deadline it was armed with either runs past the one hard time
    /// bound this host has against a runaway component, or traps early for no
    /// visible reason. Both are silent.
    ///
    /// The deadline bounds this activation's *own* running time. It is armed in
    /// wall-clock ticks against a free-running engine epoch, so a caller stopped
    /// inside `calls.call` would otherwise spend its budget on a peer's pacing
    /// delay, queue position and run — recursively down a chain, with the
    /// outermost caller trapping for somebody else's work. When the deadline
    /// fires, give back whatever the activation spent blocked in a call and let
    /// it run on; a chain's total wall time is still bounded by depth × the
    /// deadline, and the document's acyclicity bounds depth.
    fn arm_epoch(store: &mut Store<ProcessorData>, ticks: u64) {
        store.set_epoch_deadline(ticks);
        store.data_mut().epoch_budget =
            std::time::Duration::from_millis(PROCESSOR_EPOCH_TICK_MS * ticks);
        store.epoch_deadline_callback(|store| {
            let data = store.data();
            let own = data.activation_start.elapsed().saturating_sub(data.blocked);
            Ok(match epoch_extension(own, data.epoch_budget) {
                Some(ticks) => wasmtime::UpdateDeadline::Continue(ticks),
                None => wasmtime::UpdateDeadline::Interrupt,
            })
        });
    }

    /// Invoke the component's `receive` export with `activation`.
    ///
    /// Returns `ProcessorOutcome::Ok { publishes, deferred_ops }` on guest ok (the
    /// buffered messages to flush), `ProcessorOutcome::Err` on a typed guest reject,
    /// and `ProcessorOutcome::Trap` on a guest trap or resource exhaustion — does NOT
    /// panic on a trap (contained, alerted by caller).
    pub fn handle(&self, activation: HostActivation) -> ProcessorOutcome {
        self.handle_in_chain(activation, Vec::new())
    }

    /// [`handle`](Self::handle) with the call chain this activation was reached
    /// through, caller-first and excluding this component.
    ///
    /// A sync-call activation carries its requester's chain; an async one
    /// carries none. Either way this component is appended before the guest
    /// runs, so a peer it calls is handed the whole stack above it and can
    /// recognize a cycle the document was supposed to refuse.
    pub fn handle_in_chain(
        &self,
        activation: HostActivation,
        inbound_chain: Vec<String>,
    ) -> ProcessorOutcome {
        let fuel = self.fuel_for(&activation);
        let grant_input_mt = compute_grant_input_mt(&self.input_amplification_mt, &activation);
        let mut carry = self.lock_carry_for_activation();
        let budgets = self.seed_publish_budgets(&carry, grant_input_mt);
        let mut chain = inbound_chain;
        chain.push(self.slug.to_string());
        let store = self.make_store(fuel, budgets, chain);
        Self::invoke(store, activation, &self.processor_pre, &mut carry)
    }

    /// The fuel `activation` runs on; the `blobs` grant is the blob seam's
    /// presence, asserted equal at load, and a providing component's host
    /// reports what its pending requests weigh.
    fn fuel_for(&self, activation: &HostActivation) -> u64 {
        seam_fuel(
            &self.fuel,
            activation,
            self.blob_host.is_some(),
            self.provides_host.as_deref(),
        )
    }

    /// Acquire the per-component carry lock for the duration of one activation.
    ///
    /// The token-bucket accounting (seed from carry, spend during the guest call,
    /// write remaining back to carry) is correct only if activations for one
    /// component never overlap. The dispatch loop already serializes them; holding
    /// this guard across the whole activation makes the invariant self-enforcing —
    /// a concurrent second activation would fail `try_lock` and panic here rather
    /// than double-spend the carryover and lose the other activation's writeback.
    fn lock_carry_for_activation(&self) -> std::sync::MutexGuard<'_, HashMap<SinkKey, u64>> {
        self.publish_carry.try_lock().unwrap_or_else(|e| match e {
            std::sync::TryLockError::WouldBlock => panic!(
                "concurrent activation for component {:?} — the per-component \
                 serialization invariant is violated; token-bucket accounting is unsound",
                self.slug
            ),
            std::sync::TryLockError::Poisoned(_) => panic!("publish_carry mutex poisoned"),
        })
    }

    /// The engine guest code is compiled by — test use only.
    ///
    /// Lets a test compile arbitrary wasm against the exact engine a loaded
    /// processor uses, so the accepted core-wasm feature envelope can be asserted
    /// on the production configuration rather than a re-derived copy of it.
    #[doc(hidden)]
    pub fn engine(&self) -> &Engine {
        &self.engine
    }

    /// `handle` variant with an overridden epoch deadline and fuel limit — test use only.
    ///
    /// Allows tests to pass a tiny epoch deadline and high fuel to drive the epoch
    /// interrupt path without waiting for the production 30-second wall budget.
    #[doc(hidden)]
    pub fn handle_with_limits(
        &self,
        activation: HostActivation,
        epoch_deadline: u64,
        fuel: u64,
    ) -> ProcessorOutcome {
        // The fuel is the override; still computes the activation-derived input
        // grant so multi-envelope budget tests driven through this path see a
        // real per-sink budget.
        let grant_input_mt = compute_grant_input_mt(&self.input_amplification_mt, &activation);
        let mut carry = self.lock_carry_for_activation();
        let budgets = self.seed_publish_budgets(&carry, grant_input_mt);
        let mut store = self.make_store(fuel, budgets, vec![self.slug.to_string()]);
        // The override is the whole budget for this activation, so the deadline
        // and the budget the callback re-arms against move together.
        Self::arm_epoch(&mut store, epoch_deadline);
        Self::invoke(store, activation, &self.processor_pre, &mut carry)
    }

    /// `handle` variant granting `numerator / denominator` of the production
    /// fuel for `activation` — test use only.
    ///
    /// The share is taken of the grant the host computes for this activation,
    /// so a test states a margin without restating the grant's formula. The
    /// epoch deadline and every other setting are the production ones.
    #[doc(hidden)]
    pub fn handle_with_fuel_share(
        &self,
        activation: HostActivation,
        numerator: u64,
        denominator: u64,
    ) -> ProcessorOutcome {
        let fuel = fuel_share(self.fuel_for(&activation), numerator, denominator);
        self.handle_with_limits(activation, PROCESSOR_EPOCH_DEADLINE_TICKS, fuel)
    }

    /// `handle` variant with an overridden `memory_size` store limit — test use only.
    ///
    /// Allows tests to set a store-level memory cap below the fixture's initial memory
    /// declaration, forcing `processor_pre.instantiate` to fail with a resource-limit
    /// error and return `ProcessorOutcome::Trap("instantiation failed: …")`. This is
    /// the only way to reach that arm via the public API without a custom WIT-typed WAT
    /// fixture (the production `make_store` hardcodes `PROCESSOR_MAX_MEMORY_BYTES`; all
    /// real fixture components stay within that limit).
    ///
    /// Pass a `memory_limit_bytes` well below the fixture's initial memory (e.g. 1) to
    /// guarantee the limit fires during instantiation rather than later.
    #[doc(hidden)]
    pub fn handle_with_memory_limit(
        &self,
        activation: HostActivation,
        memory_limit_bytes: usize,
    ) -> ProcessorOutcome {
        let fuel = self.fuel_for(&activation);
        let grant_input_mt = compute_grant_input_mt(&self.input_amplification_mt, &activation);
        let mut carry = self.lock_carry_for_activation();
        let budgets = self.seed_publish_budgets(&carry, grant_input_mt);
        let mut store = self.make_store(fuel, budgets, vec![self.slug.to_string()]);
        // Override the memory_size limit on the already-constructed store's ProcessorData.
        // StoreLimits is not mutable after construction; instead we replace the entire limits
        // field. The rest of the store settings (fuel, epoch, etc.) come from make_store.
        store.data_mut().limits = processor_store_limits_with_memory(memory_limit_bytes);
        Self::invoke(store, activation, &self.processor_pre, &mut carry)
    }

    /// Shared dispatch core: lowers `activation` to the component's contract,
    /// calls `receive`, extracts publishes, and runs `cleanup_leaked_tx`
    /// unconditionally.
    fn invoke(
        mut store: Store<ProcessorData>,
        activation: HostActivation,
        processor_pre: &ContractPre,
        carry: &mut HashMap<SinkKey, u64>,
    ) -> ProcessorOutcome {
        // The sync-call activation is one shape on both hosts. What a backend
        // host has that a page does not is a *cause* — a browser gesture — and
        // that difference is upstream of here: this lowers whatever the caller
        // assembled, and a `some` means somebody is blocked on the reply.
        let activation_sync = activation.sync.clone();
        store.data_mut().deferred_index_bounds = activation
            .deferred
            .iter()
            .map(|dw| (dw.port.clone(), dw.entries.len() as u32))
            .collect();
        // What `blobs.open` can name: the attachments of the window messages,
        // read through the shared envelopes. No hold is taken until the guest
        // opens one.
        if store.data().blob.host.is_some() {
            store.data_mut().blob.handed = activation
                .ports
                .iter()
                .map(|pw| (pw.port.clone(), pw.envelopes.clone()))
                .collect();
        }
        let received = match processor_pre {
            ContractPre::V0_1(pre) => Self::receive_v0_1(&mut store, pre, activation),
            ContractPre::V0_2(pre) => Self::receive_v0_2(&mut store, pre, activation),
        };
        let received = match received {
            Ok(received) => received,
            // Deliberately skips the carry writeback tail below: the guest never ran,
            // so its seeded budget (carry-clamp + fill + input grant) is forfeited and
            // the prior carry is retained untouched. This is the conservative direction
            // — a component that cannot even instantiate must not accumulate budget.
            Err(e) => {
                return ProcessorOutcome::Trap(format!(
                    "instantiation failed: {}",
                    trap_message(&store, &e)
                ));
            }
        };
        let max_body_bytes = store.data().gate.max_body_bytes();
        let outcome = match received {
            // A reply answers a sync-call activation and nothing else. A `some`
            // on an async one is a guest that answered a cause that asked
            // nothing, and reading its ok would flush a buffer built under a
            // misapprehension — the same rule the page host applies.
            Ok(Ok(Some(_))) if activation_sync.is_none() => ProcessorOutcome::Trap(String::from(
                "receive replied to an activation that asked nothing",
            )),
            Ok(Ok(reply)) => match reply.map(|r| reply_body(r, max_body_bytes)).transpose() {
                Err(trap) => ProcessorOutcome::Trap(trap),
                Ok(reply) => {
                    // All buffers flush together, on Ok only. On Err/Trap this arm is
                    // never taken, so the buffers drop with the store below — a trapped
                    // activation therefore fires no port publish, no tool call, and no
                    // deferred cancel/edit.
                    let data = store.data_mut();
                    let publishes = data.take_ok_publishes();
                    let deferred_ops = data.take_ok_deferred_ops();
                    ProcessorOutcome::Ok {
                        publishes,
                        deferred_ops,
                        reply,
                    }
                }
            },
            Ok(Err(re)) => ProcessorOutcome::Err(re),
            Err(e) => ProcessorOutcome::Trap(trap_message(&store, &e)),
        };
        // Correctness: on a guest trap the WIT `drop` destructor never runs (no guest
        // execution after trap), so a leaked store transaction is not rolled back via the
        // normal HostTransaction::drop path. Roll back explicitly to release the write
        // lock and reset tx_active so subsequent activations can begin a transaction.
        Self::cleanup_leaked_tx(store.data_mut());

        // Post-activation suppression warn: one line per affected activation, not per
        // dropped call — the warn path must not itself be a log flood.
        {
            let data = store.data();
            let log_suppressed = data
                .log_call_count
                .saturating_sub(PROCESSOR_MAX_LOG_CALLS_PER_ACTIVATION);
            let alert_suppressed = data
                .alert_call_count
                .saturating_sub(PROCESSOR_MAX_ALERT_CALLS_PER_ACTIVATION);
            if log_suppressed > 0 || alert_suppressed > 0 {
                warn!(
                    slug = %data.slug,
                    log_suppressed = log_suppressed,
                    alert_suppressed = alert_suppressed,
                    "wasm guest log/alert quota exceeded — calls dropped"
                );
            }

            // Per-sink publish-budget suppression: one warn per activation with the
            // per-sink dropped counts (not one per dropped call). Sink keys are
            // host-config-derived, safe to log verbatim. This is the operator's
            // signal that a publish budget is being hit — the guest may swallow the
            // error, so the host must surface it.
            if !data.publish_suppressed_by_sink.is_empty() {
                warn!(
                    slug = %data.slug,
                    suppressed = ?data.publish_suppressed_by_sink,
                    "wasm publish budget exceeded — publishes dropped"
                );
            }

            // Blob calls refused at a host bound, by bound: one line per
            // activation, so an operator sees it when the guest swallows them.
            if !data.blob.refusals.is_empty() {
                warn!(
                    slug = %data.slug,
                    refused = ?data.blob.refusals,
                    "wasm blobs: calls refused at a per-activation bound"
                );
            }

            // Blob calls the store refused (over its budget, or its filesystem
            // failed), by kind: one line per activation, not one per call, so a
            // guest retrying in a loop writes one line. The first filesystem
            // failure of the activation was logged at `error` when it happened.
            if !data.blob.store_refusals.is_empty() {
                warn!(
                    slug = %data.slug,
                    refused = ?data.blob.store_refusals,
                    "wasm blobs: calls refused by the blob store"
                );
            }

            // Non-text bodies refused for a text-only bound channel: one warn per
            // activation with the per-port counts, not one per refused call, so a
            // frame publisher on an undeclared channel writes one line per
            // activation. Every key names a bound port and its host-resolved
            // channel, both operator configuration, safe to log verbatim.
            if !data.text_only_refusals.is_empty() {
                warn!(
                    slug = %data.slug,
                    refused = ?data.text_only_refusals,
                    "wasm publish: non-text bodies refused — bound channel is text-only \
                     (declare it non_text to carry them)"
                );
            }

            // Publishes to a declared-but-unwired port: one line per activation
            // with the count, not one per call. A drop is a legitimate
            // deployment, so this is `debug!` like its per-call sibling — but it
            // is the only account of messages that were published and never
            // arrived, which nothing else on this host reports.
            if data.gate.dropped() > 0 {
                debug!(
                    slug = %data.slug,
                    dropped = data.gate.dropped(),
                    "wasm publishes dropped — declared ports are not wired"
                );
            }

            // Write the remaining per-sink budget back as carryover (uncapped; the
            // capacity clamp applies at the next activation start). Consumed tokens
            // are not refunded on failure — a crash-retry loop must not amplify. The
            // caller holds the carry lock across the whole activation (seeded from
            // this same map), so the seed-spend-writeback cycle is atomic per sink.
            carry.clone_from(data.gate.sinks());
        }

        outcome
    }

    /// Instantiate a 0.1.0 component and call `receive` with the activation
    /// lowered to the string carrier. The outer `Err` is an instantiation
    /// failure; the inner one a trap.
    fn receive_v0_1(
        store: &mut Store<ProcessorData>,
        pre: &ProcessorPre<ProcessorData>,
        activation: HostActivation,
    ) -> wasmtime::Result<wasmtime::Result<Received>> {
        use processor_bindings::brenn::processor::types as wit;
        let activation = activation.lower_v0_1();
        let wit_activation = wit::Activation {
            ports: activation
                .ports
                .into_iter()
                .map(|pw| wit::PortWindow {
                    port: pw.port,
                    envelopes: pw.envelopes,
                    new_from: pw.new_from,
                    dropped: brenn_activation::saturate_dropped(pw.dropped),
                })
                .collect(),
            deferred: activation
                .deferred
                .into_iter()
                .map(|dw| wit::DeferredWindow {
                    port: dw.port,
                    entries: dw
                        .entries
                        .into_iter()
                        .map(|e| wit::DeferredEntry {
                            index: e.index,
                            payload: e.payload,
                            deliver_after: e.deliver_after,
                        })
                        .collect(),
                })
                .collect(),
            now: activation.now,
            sync: activation.sync,
        };
        let instance = pre.instantiate(&mut *store)?;
        Ok(instance
            .call_receive(&mut *store, &wit_activation)
            .map(|r| r.map(|reply| reply.map(GuestBody::Text))))
    }

    /// Instantiate a 0.2.0 component and call `receive` with the activation
    /// lowered to bodies: each envelope as its header, content type and bytes.
    /// The outer `Err` is an instantiation failure; the inner one a trap.
    fn receive_v0_2(
        store: &mut Store<ProcessorData>,
        pre: &processor_v0_2_bindings::ProcessorPre<ProcessorData>,
        activation: HostActivation,
    ) -> wasmtime::Result<wasmtime::Result<Received>> {
        let wit_activation = lower_v0_2(activation);
        let instance = pre.instantiate(&mut *store)?;
        Ok(instance
            .call_receive(&mut *store, &wit_activation)
            .map(|r| {
                r.map(|reply| reply.map(GuestBody::from))
                    .map_err(|e| match e {
                        bus_v0_2::ReceiveError::MalformedEnvelope(why) => {
                            ProcessorReceiveError::MalformedEnvelope(why)
                        }
                        bus_v0_2::ReceiveError::ProcessingFailed(why) => {
                            ProcessorReceiveError::ProcessingFailed(why)
                        }
                    })
            }))
    }

    /// If a store transaction is still active after `call_receive` returns (trap or
    /// mem::forget in a buggy guest), roll it back and clear the tx_active flag.
    /// This prevents the shared `Arc<KvStore>` from being permanently bricked.
    fn cleanup_leaked_tx(data: &mut ProcessorData) {
        if let Some(ref kv) = data.kv_store
            && kv.is_tx_active()
        {
            warn!(
                slug = %data.slug,
                "wasm processor: store transaction leaked (guest trapped mid-transaction); \
                 rolling back to release write lock"
            );
            let conn = kv.lock_conn();
            store::rollback_tx(&conn).unwrap_or_else(|e| {
                panic!(
                    "cleanup_leaked_tx: ROLLBACK failed ({e}) — store may be corrupted \
                     (slug={})",
                    data.slug
                )
            });
            kv.clear_tx();
        }
    }

    /// Open this component's KV store, if it has one.
    ///
    /// Separate from [`load`](Self::load) because the two happen at different
    /// moments and the file admits one holder: a store file may be open by at
    /// most one `KvStore` in the process, so a host that loads a replacement
    /// for a running consumer — which is what a config reload does before it
    /// retires anything — must be able to compile and instantiate the
    /// replacement while the old instance still holds the file. The open then
    /// happens once the old instance is gone.
    ///
    /// # Panics
    ///
    /// If the store is already open, and on anything that makes the file
    /// unusable — a store nobody can open is a consumer that cannot run.
    pub fn open_store(&self) {
        if let Some(store) = self.store.as_ref() {
            store.open(&self.store_holder());
        }
    }

    /// The deployment's body cap, as this component's host applies it.
    ///
    /// One number for every body that crosses this host's boundary in either
    /// direction: a publish payload, a reply handed back out of a sync-call
    /// activation, and the request body handed in to one.
    pub fn max_payload_bytes(&self) -> usize {
        self.max_payload_bytes
    }

    /// How this component names itself in a store panic.
    fn store_holder(&self) -> String {
        format!("component {}", self.slug)
    }

    /// The opened store, or `None` for a component without the `Store` grant.
    ///
    /// # Panics
    ///
    /// If the component has a store and [`open_store`](Self::open_store) was
    /// never called: a granted guest whose store silently went missing would
    /// read an empty namespace and write into nothing.
    fn kv_store(&self) -> Option<Arc<KvStore>> {
        self.store
            .as_ref()
            .map(|store| Arc::clone(store.handle(&self.store_holder())))
    }

    /// Expose the underlying KvStore for test assertions.
    ///
    /// Panics if this component was loaded without the `Store` grant, or with
    /// one whose store was never opened (every caller is a store-granting test;
    /// either is a test-setup error).
    #[doc(hidden)]
    pub fn kv_store_for_testing(&self) -> Arc<KvStore> {
        self.kv_store()
            .expect("kv_store_for_testing called on a component without the Store grant")
    }

    /// Expose the underlying wasmtime Engine for test-only use (e.g. calling
    /// `engine.increment_epoch()` to drive epoch-deadline tests).
    #[doc(hidden)]
    pub fn engine_for_testing(&self) -> &Engine {
        &self.engine
    }
}

// ── ProcessorData host-method unit tests ─────────────────────────────────────
//
// Direct unit tests for the store::Host / HostTransaction impls on ProcessorData.
// These test the shared free functions (host_begin, host_commit, host_rollback,
// host_drop) via ProcessorData without requiring a guest fixture component.
//
// The cleanup_leaked_tx path is also covered here because it is the correctness-1
// fix (a guest trap mid-transaction must not permanently brick the shared KvStore).

#[cfg(test)]
mod import_normalization_tests {
    use super::{normalize_import_names, strip_import_version};

    #[test]
    fn strips_only_the_version_suffix() {
        assert_eq!(
            strip_import_version("brenn:processor/store@0.1.0"),
            "brenn:processor/store"
        );
        // Unversioned names pass through untouched.
        assert_eq!(
            strip_import_version("brenn:processor/log"),
            "brenn:processor/log"
        );
    }

    #[test]
    fn keeps_names_fully_qualified() {
        // The namespace is the whole point: a foreign `wasi:logging/log` must
        // stay distinguishable from the host `brenn:processor/log`, so neither
        // may be reduced to a bare interface name.
        let names =
            normalize_import_names(["wasi:logging/log@0.2.0", "brenn:processor/log"].into_iter());
        assert_eq!(names, vec!["brenn:processor/log", "wasi:logging/log"]);
    }

    #[test]
    fn sorts_by_byte_order_and_dedups_across_versions() {
        // Two imports differing only by version collapse to one entry — the
        // case that makes dedup load-bearing rather than decorative.
        let names = normalize_import_names(
            [
                "brenn:processor/ports@0.2.0",
                "brenn:processor/config",
                "brenn:processor/ports@0.1.0",
            ]
            .into_iter(),
        );
        assert_eq!(
            names,
            vec!["brenn:processor/config", "brenn:processor/ports"]
        );
    }
}

#[cfg(test)]
mod blob_tool_call_tests;

#[cfg(test)]
mod processor_store_host_tests {
    use std::collections::HashMap;
    use std::num::NonZeroU32;
    use std::sync::{Arc, Mutex};
    use tempfile::NamedTempFile;
    use tracing_test::traced_test;
    use wasmtime::component::ResourceTable;

    use super::*;
    use crate::store::{DEFAULT_MAX_PAGE_COUNT, KvStore};
    use brenn_budget::{
        MAX_PUBLISH_BYTES_PER_ACTIVATION, MAX_PUBLISH_CALLS_PER_ACTIVATION,
        MAX_PUBLISHES_PER_ACTIVATION,
    };
    use brenn_envelope::MqttLifetime;
    use processor_bindings::brenn::processor::store::{Host, HostTransaction};

    /// No-op alerter for unit tests that don't exercise the alert path.
    struct NoopAlerter;
    impl ProcessorAlerter for NoopAlerter {
        fn alert(&self, _severity: GuestAlertSeverity, _title: &str, _body: &str) {}
    }

    /// Capturing alerter for unit tests that assert an alert fired.
    struct CapturingProcessorAlerter {
        calls: Mutex<Vec<(GuestAlertSeverity, String, String)>>,
    }
    impl CapturingProcessorAlerter {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                calls: Mutex::new(Vec::new()),
            })
        }
    }
    impl ProcessorAlerter for CapturingProcessorAlerter {
        fn alert(&self, severity: GuestAlertSeverity, title: &str, body: &str) {
            self.calls
                .lock()
                .unwrap()
                .push((severity, title.to_string(), body.to_string()));
        }
    }

    /// A per-sink budget large enough that it never trips first — for tests that
    /// exercise the global 256/512/byte backstops or non-budget behavior.
    const TEST_GENEROUS_MT: u64 = 1_000_000_000;

    /// Generous `SinkBudget` for tests that must not trip the per-sink gate.
    fn generous_budget() -> SinkBudget {
        SinkBudget {
            fill_mt: TEST_GENEROUS_MT,
            capacity_mt: TEST_GENEROUS_MT,
        }
    }

    /// The production default per-sink budget shape (fill 1.0, capacity 1.0).
    fn default_budget() -> SinkBudget {
        SinkBudget {
            fill_mt: 1000,
            capacity_mt: 1000,
        }
    }

    /// A bound output port with a generous per-sink budget.
    fn test_out_spec(channel_address: &str) -> OutputPortSpec {
        OutputPortSpec {
            channel_address: channel_address.to_string(),
            default_urgency: ProcessorUrgency::Normal,
            budget: generous_budget(),
            non_text: false,
        }
    }

    /// Build a minimal `ProcessorData` over a fresh tempfile KvStore.
    fn make_processor_data() -> (NamedTempFile, Arc<KvStore>, ProcessorData) {
        let db = NamedTempFile::new().unwrap();
        let kv = KvStore::open(db.path(), DEFAULT_MAX_PAGE_COUNT);
        let data = ProcessorData {
            resource_table: ResourceTable::new(),
            granted_fuel: 0,
            limits: StoreLimitsBuilder::new().build(),
            kv_store: Some(Arc::clone(&kv)),
            output_ports: Arc::new(HashMap::new()),
            declared_out_ports: Arc::new(std::collections::BTreeSet::new()),
            port_parameters: Arc::new(PortParameters::new()),
            mqtt_typed_ports: Arc::new(MqttTypedPorts::new()),
            config: Arc::new(HashMap::new()),
            slug: Arc::from("test-slug"),
            gate: ActivationGate::new(1024, HashMap::new()),
            publish_suppressed_by_sink: HashMap::new(),
            text_only_refusals: HashMap::new(),
            publish_buffer: Vec::new(),
            alerter: Arc::new(NoopAlerter),
            output_acl: Arc::new(|_| true),
            mqtt_publish: None,
            log_call_count: 0,
            alert_call_count: 0,
            tool_host: None,
            provides_host: None,
            tool_request_buffer: Vec::new(),
            tool_call_count: 0,
            complete_call_count: 0,
            deferred_op_buffer: Vec::new(),
            deferred_index_bounds: HashMap::new(),
            sync_caller: None,
            declared_call_ports: Arc::new(std::collections::BTreeSet::new()),
            calls: Arc::new(HashMap::new()),
            call_chain: Arc::new(Vec::new()),
            activation_start: Instant::now(),
            blocked: std::time::Duration::ZERO,
            epoch_budget: std::time::Duration::from_millis(
                PROCESSOR_EPOCH_TICK_MS * PROCESSOR_EPOCH_DEADLINE_TICKS,
            ),
            blob: blobs::ActivationBlobs::new(None, false),
        };
        (db, kv, data)
    }

    /// A port the component declares and the deployer did not wire: publishing
    /// there is legal and the message is dropped.
    const UNWIRED_PORT: &str = "unwired";

    /// A port name outside the component's declared vocabulary entirely:
    /// publishing there is a contract violation and traps.
    const UNDECLARED_PORT: &str = "nope";

    /// Build a `ProcessorData` with a single bound output port (`"out"` →
    /// `channel_address`) and a caller-supplied `output_acl`, for exercising the
    /// `do_publish` output-ACL gate at the host-fn level.
    ///
    /// The declared vocabulary is `"out"` plus [`UNWIRED_PORT`], so every test
    /// built on this data has all three publish cases within reach: the bound
    /// port, the declared-unwired port, and any other name at all.
    fn make_publish_data(channel_address: &str, output_acl: OutputAclFn) -> ProcessorData {
        let mut ports = HashMap::new();
        ports.insert("out".to_string(), test_out_spec(channel_address));
        let mut budgets = HashMap::new();
        budgets.insert(SinkKey::Port("out".to_string()), TEST_GENEROUS_MT);
        let declared: std::collections::BTreeSet<String> = ports
            .keys()
            .cloned()
            .chain(std::iter::once(UNWIRED_PORT.to_string()))
            .collect();
        ProcessorData {
            resource_table: ResourceTable::new(),
            granted_fuel: 0,
            limits: StoreLimitsBuilder::new().build(),
            kv_store: None,
            declared_out_ports: Arc::new(declared),
            port_parameters: Arc::new(Default::default()),
            mqtt_typed_ports: Arc::new(Default::default()),
            output_ports: Arc::new(ports),
            config: Arc::new(HashMap::new()),
            slug: Arc::from("test-slug"),
            gate: ActivationGate::new(1024, budgets),
            publish_suppressed_by_sink: HashMap::new(),
            text_only_refusals: HashMap::new(),
            publish_buffer: Vec::new(),
            alerter: Arc::new(NoopAlerter),
            output_acl,
            mqtt_publish: None,
            log_call_count: 0,
            alert_call_count: 0,
            tool_host: None,
            provides_host: None,
            tool_request_buffer: Vec::new(),
            tool_call_count: 0,
            complete_call_count: 0,
            deferred_op_buffer: Vec::new(),
            deferred_index_bounds: HashMap::new(),
            sync_caller: None,
            declared_call_ports: Arc::new(std::collections::BTreeSet::new()),
            calls: Arc::new(HashMap::new()),
            call_chain: Arc::new(Vec::new()),
            activation_start: Instant::now(),
            blocked: std::time::Duration::ZERO,
            epoch_budget: std::time::Duration::from_millis(
                PROCESSOR_EPOCH_TICK_MS * PROCESSOR_EPOCH_DEADLINE_TICKS,
            ),
            blob: blobs::ActivationBlobs::new(None, false),
        }
    }

    /// A publish to a declared port the deployer did not wire succeeds and the
    /// message is dropped. The guest sees `Ok`, nothing buffers, and no sink is
    /// charged — there is no sink. Publishing to nowhere is as legal as
    /// publishing to a channel with zero subscribers.
    #[test]
    fn a_declared_unwired_port_drops_the_message_and_answers_ok() {
        let mut data = make_publish_data("brenn:allowed", Arc::new(|_| true));
        data.do_publish_declared(UNWIRED_PORT.to_string(), "body".to_string(), None, None)
            .expect("publishing to a declared port is legal wired or not");
        assert!(
            data.publish_buffer.is_empty(),
            "a dropped publish buffers nothing"
        );
        // The activation-wide counters are charged exactly as a bound publish
        // charges them; only the per-sink bucket is untouched.
        assert_eq!(data.gate.entries(), 1);
        assert_eq!(data.gate.bytes(), 4);
        assert_eq!(data.gate.calls(), 1);
        assert_eq!(
            data.gate.sinks()[&SinkKey::Port("out".to_string())],
            TEST_GENEROUS_MT
        );
        assert!(data.publish_suppressed_by_sink.is_empty());
    }

    /// A deferred publish to a declared unwired port takes the same drop: the
    /// guest sees `Ok`, nothing buffers, and no park is scheduled against a port
    /// that has no channel to release onto.
    #[test]
    fn a_declared_unwired_port_drops_a_deferred_publish_and_answers_ok() {
        let mut data = make_publish_data("brenn:allowed", Arc::new(|_| true));
        data.do_publish_declared(
            UNWIRED_PORT.to_string(),
            "body".to_string(),
            None,
            Some(4_000_000_000_000),
        )
        .expect("a representable release time on a declared port is legal");
        assert!(
            data.publish_buffer.is_empty(),
            "a dropped deferred publish schedules nothing"
        );
        assert_eq!(data.gate.dropped(), 1);
        assert_eq!(data.gate.entries(), 1);
        assert_eq!(
            data.gate.sinks()[&SinkKey::Port("out".to_string())],
            TEST_GENEROUS_MT,
            "there is no sink to charge"
        );
    }

    /// The drop path is not a short-circuit: every buffer-time refusal a bound
    /// port can answer with, that does not need a sink, an unwired port answers
    /// with identically. Were it to answer `Ok` where the bound port beside it
    /// says `invalid-payload`, the guest could read its own wiring straight out
    /// of the error codes the attenuation doctrine hides.
    #[test]
    fn the_drop_path_validates_exactly_as_the_bound_path_does() {
        let oversize = "x".repeat(1025);
        // Oversize payload ⇒ invalid-payload, on both ports.
        let mut data = make_publish_data("brenn:allowed", Arc::new(|_| true));
        let bound = data
            .do_publish_declared("out".to_string(), oversize.clone(), None, None)
            .expect_err("a payload over the cap is refused on a bound port");
        let unwired = data
            .do_publish_declared(UNWIRED_PORT.to_string(), oversize, None, None)
            .expect_err("and on an unwired one");
        assert!(matches!(bound, PublishRefusal::InvalidPayload(_)));
        assert!(matches!(unwired, PublishRefusal::InvalidPayload(_)));

        // Unrepresentable deliver-after ⇒ invalid-payload on the publish path
        // (the WIT `publish-error` has no release-time variant), on both.
        let mut data = make_publish_data("brenn:allowed", Arc::new(|_| true));
        let bound = data
            .do_publish_declared("out".to_string(), "b".to_string(), None, Some(u64::MAX))
            .expect_err("an unrepresentable release time is refused on a bound port");
        let unwired = data
            .do_publish_declared(
                UNWIRED_PORT.to_string(),
                "b".to_string(),
                None,
                Some(u64::MAX),
            )
            .expect_err("and on an unwired one");
        assert!(matches!(bound, PublishRefusal::InvalidPayload(_)));
        assert!(matches!(unwired, PublishRefusal::InvalidPayload(_)));

        // The aggregate backstops ⇒ quota-exceeded. Drops charge the entry
        // ceiling, so filling it with drops refuses the next publish to either
        // port.
        let mut data = make_publish_data("brenn:allowed", Arc::new(|_| true));
        for _ in 0..MAX_PUBLISHES_PER_ACTIVATION {
            data.do_publish_declared(UNWIRED_PORT.to_string(), "x".to_string(), None, None)
                .expect("under the entry ceiling");
        }
        let unwired = data
            .do_publish_declared(UNWIRED_PORT.to_string(), "x".to_string(), None, None)
            .expect_err("the entry ceiling counts drops");
        let bound = data
            .do_publish_declared("out".to_string(), "x".to_string(), None, None)
            .expect_err("and it is the one ceiling both paths answer to");
        assert!(matches!(unwired, PublishRefusal::QuotaExceeded));
        assert!(matches!(bound, PublishRefusal::QuotaExceeded));
    }

    /// A publish naming a port the component's specification never declared is a
    /// contract violation: the host traps the activation rather than refusing
    /// call by call. The diagnostic names the slug, the port, and the reason.
    #[test]
    fn an_undeclared_port_traps_the_activation() {
        let mut data = make_publish_data("brenn:allowed", Arc::new(|_| true));
        let trap = data
            .do_publish(
                GuestPublishTo::port(
                    UNDECLARED_PORT.to_string(),
                    GuestBody::Text("body".to_string()),
                ),
                None,
                None,
                &[],
            )
            .expect_err("an undeclared port must trap");
        let msg = format!("{trap}");
        assert!(
            msg.contains("test-slug")
                && msg.contains(UNDECLARED_PORT)
                && msg.contains("not declared"),
            "the trap must name the component, the port and the reason, got {msg:?}"
        );
        assert!(data.publish_buffer.is_empty());
        // The call is charged before the vocabulary is consulted, so a component
        // cannot dodge the flood bound by trapping instead of being refused.
        assert_eq!(data.gate.calls(), 1);
    }

    /// [`make_publish_data`] with parameters declared: `device` and `site` on
    /// the bound `"out"`, `device` on [`UNWIRED_PORT`].
    fn make_parameterized_data(output_acl: OutputAclFn) -> ProcessorData {
        let mut data = make_publish_data("brenn:allowed", output_acl);
        data.port_parameters = Arc::new(PortParameters::from([
            (
                "out".to_string(),
                ["device", "site"].map(String::from).into(),
            ),
            (
                UNWIRED_PORT.to_string(),
                ["device"].map(String::from).into(),
            ),
        ]));
        data
    }

    fn params(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
        pairs
            .iter()
            .map(|(name, value)| (name.to_string(), value.to_string()))
            .collect()
    }

    fn publish_parameterized(
        data: &mut ProcessorData,
        port: &str,
        given: Vec<(String, String)>,
    ) -> wasmtime::Result<Result<Option<Uuid>, PublishRefusal>> {
        data.do_publish(
            GuestPublishTo::parameterized(
                port.to_string(),
                GuestBody::Text("body".to_string()),
                given,
            ),
            None,
            None,
            &[],
        )
    }

    /// A parameterized publish buffers its parameters and answers the id its
    /// entry carries, given in any order.
    #[test]
    fn a_parameterized_publish_buffers_its_parameters_under_the_id_it_answers() {
        let mut data = make_parameterized_data(Arc::new(|_| true));
        let id = publish_parameterized(
            &mut data,
            "out",
            params(&[("site", "home"), ("device", "kitchen-light")]),
        )
        .expect("the declared set")
        .expect("legal values")
        .expect("a parameterized publish answers an id");
        let [entry] = data.publish_buffer.as_slice() else {
            panic!("one entry: {:?}", data.publish_buffer);
        };
        assert_eq!(entry.message_id, Some(id));
        assert_eq!(
            entry.parameters,
            PublishParameters::from([
                ("device".to_string(), "kitchen-light".to_string()),
                ("site".to_string(), "home".to_string()),
            ])
        );
        assert_eq!(entry.channel_address, "brenn:allowed");
    }

    /// The id is owed on every port: one that declares no parameters takes the
    /// call with an empty list, and an unwired one answers an id that names
    /// nothing.
    #[test]
    fn every_kind_of_port_answers_a_parameterized_publish_with_an_id() {
        let mut data = make_publish_data("brenn:allowed", Arc::new(|_| true));
        let id = publish_parameterized(&mut data, "out", Vec::new())
            .expect("a port declaring none takes an empty list")
            .expect("accepted")
            .expect("an id");
        assert_eq!(data.publish_buffer[0].message_id, Some(id));
        assert!(data.publish_buffer[0].parameters.is_empty());

        let mut data = make_parameterized_data(Arc::new(|_| true));
        let id = publish_parameterized(&mut data, UNWIRED_PORT, params(&[("device", "a")]))
            .expect("the declared set")
            .expect("accepted");
        assert!(id.is_some(), "an unwired port still answers an id");
        assert!(data.publish_buffer.is_empty(), "and drops the message");
    }

    /// A parameterless publish keeps answering no id and buffering no
    /// parameters.
    #[test]
    fn a_parameterless_publish_carries_no_id_and_no_parameters() {
        let mut data = make_publish_data("brenn:allowed", Arc::new(|_| true));
        let id = data
            .do_publish(
                GuestPublishTo::port("out".to_string(), GuestBody::Text("b".to_string())),
                None,
                None,
                &[],
            )
            .expect("declared")
            .expect("accepted");
        assert_eq!(id, None);
        assert_eq!(data.publish_buffer[0].message_id, None);
        assert!(data.publish_buffer[0].parameters.is_empty());
    }

    /// Any set of names but the declared one is the component contradicting
    /// its specification, on a bound and on an unwired port: the activation
    /// traps after the call is charged, and nothing is buffered.
    #[test]
    fn a_parameter_set_other_than_the_declared_one_traps() {
        let cases = [
            ("out", params(&[("device", "a")]), "no value for"),
            (
                "out",
                params(&[("device", "a"), ("site", "b"), ("room", "c")]),
                "does not declare",
            ),
            (
                "out",
                params(&[("device", "a"), ("device", "b"), ("site", "c")]),
                "more than once",
            ),
            ("out", Vec::new(), "no value for"),
            (UNWIRED_PORT, params(&[("site", "a")]), "does not declare"),
            (UNWIRED_PORT, Vec::new(), "no value for"),
        ];
        for (port, given, why) in cases {
            let mut data = make_parameterized_data(Arc::new(|_| true));
            let trap = publish_parameterized(&mut data, port, given.clone())
                .expect_err("a mismatched set traps");
            let msg = trap.to_string();
            assert!(
                msg.contains("test-slug") && msg.contains(port) && msg.contains(why),
                "{port} {given:?}: {msg}"
            );
            assert!(data.publish_buffer.is_empty());
            assert_eq!(data.gate.calls(), 1);
        }
    }

    /// The parameterless publishes trap on a port that declares parameters,
    /// wired or not, since they cannot give what the specification requires.
    #[test]
    fn a_parameterless_publish_on_a_parameterized_port_traps() {
        for port in ["out", UNWIRED_PORT] {
            let mut data = make_parameterized_data(Arc::new(|_| true));
            let trap = data
                .do_publish(
                    GuestPublishTo::port(port.to_string(), GuestBody::Text("b".to_string())),
                    None,
                    None,
                    &[],
                )
                .expect_err("a parameterless publish on a parameterized port traps");
            let msg = trap.to_string();
            assert!(
                msg.contains(port) && msg.contains("without parameters"),
                "{msg}"
            );
            assert!(data.publish_buffer.is_empty());
        }
    }

    /// A value outside the grammar is `invalid-parameter` naming the
    /// parameter, the same on a bound and an unwired port; the first value at
    /// fault in the order given decides.
    #[test]
    fn a_parameter_value_outside_the_grammar_is_invalid_parameter() {
        let too_long = "x".repeat(129);
        let faults = [
            ("", "is empty"),
            (too_long.as_str(), "is longer than 128 bytes"),
            ("$SYS", "begins with `$`"),
            ("a\tb", "contains a control character"),
            ("a/b", "contains `/`, `+` or `#`"),
            ("+", "contains `/`, `+` or `#`"),
            ("#", "contains `/`, `+` or `#`"),
        ];
        for (value, fault) in faults {
            for port in ["out", UNWIRED_PORT] {
                let mut data = make_parameterized_data(Arc::new(|_| true));
                let mut given = params(&[("device", value)]);
                if port == "out" {
                    given.push(("site".to_string(), "home".to_string()));
                }
                let refusal = publish_parameterized(&mut data, port, given)
                    .expect("the declared set")
                    .expect_err("an illegal value is refused");
                assert_eq!(
                    refusal,
                    PublishRefusal::InvalidParameter(format!("parameter `device` {fault}")),
                    "{port} {value:?}"
                );
                assert!(data.publish_buffer.is_empty());
            }
        }
        let mut data = make_parameterized_data(Arc::new(|_| true));
        let refusal =
            publish_parameterized(&mut data, "out", params(&[("site", "a/b"), ("device", "")]))
                .expect("the declared set")
                .expect_err("two faults");
        assert_eq!(
            refusal,
            PublishRefusal::InvalidParameter("parameter `site` contains `/`, `+` or `#`".into()),
            "the first value given at fault decides"
        );
    }

    /// [`make_parameterized_data`] with both its parameterized ports declared
    /// `on mqtt`: the bound `"out"`, whose reports arrive on `delivery`, and
    /// [`UNWIRED_PORT`], which has none. [`GENERIC_PORT`] is declared and
    /// bound, and not typed.
    fn make_typed_data(output_acl: OutputAclFn) -> ProcessorData {
        let mut data = make_parameterized_data(output_acl);
        data.output_ports = Arc::new(HashMap::from([
            ("out".to_string(), test_out_spec("brenn:allowed")),
            (GENERIC_PORT.to_string(), test_out_spec("brenn:generic")),
        ]));
        let mut declared = (*data.declared_out_ports).clone();
        declared.insert(GENERIC_PORT.to_string());
        data.declared_out_ports = Arc::new(declared);
        data.mqtt_typed_ports = Arc::new(MqttTypedPorts::from([
            ("out".to_string(), Some("delivery".to_string())),
            (UNWIRED_PORT.to_string(), None),
        ]));
        data
    }

    /// A declared, bound port the class does not declare `on mqtt`.
    const GENERIC_PORT: &str = "generic";

    fn stated(
        qos: Option<u8>,
        retain: Option<bool>,
        lifetime: Option<mqtt_port_wit::MessageLifetime>,
    ) -> GuestMqttPortOptions {
        GuestMqttPortOptions {
            qos,
            retain,
            lifetime,
        }
    }

    fn publish_typed(
        data: &mut ProcessorData,
        port: &str,
        given: Vec<(String, String)>,
        options: GuestMqttPortOptions,
    ) -> wasmtime::Result<Result<Option<Uuid>, PublishRefusal>> {
        data.do_publish(
            GuestPublishTo::mqtt_port(
                port.to_string(),
                GuestBody::Text("body".to_string()),
                given,
                options,
            ),
            None,
            None,
            &[],
        )
    }

    fn out_params() -> Vec<(String, String)> {
        params(&[("device", "lamp"), ("site", "home")])
    }

    /// A typed publish buffers exactly the options it stated, beside its
    /// parameters, under the id it answers.
    #[test]
    fn a_typed_publish_buffers_the_options_it_stated() {
        let cases = [
            (
                stated(
                    Some(2),
                    Some(true),
                    Some(mqtt_port_wit::MessageLifetime::Seconds(90)),
                ),
                MqttPortOptions {
                    qos: Some(2),
                    retain: Some(true),
                    lifetime: Some(MqttLifetime::Seconds(NonZeroU32::new(90).unwrap())),
                },
            ),
            (
                stated(
                    None,
                    Some(false),
                    Some(mqtt_port_wit::MessageLifetime::Forever),
                ),
                MqttPortOptions {
                    qos: None,
                    retain: Some(false),
                    lifetime: Some(MqttLifetime::Forever),
                },
            ),
            (
                stated(Some(0), None, None),
                MqttPortOptions {
                    qos: Some(0),
                    retain: None,
                    lifetime: None,
                },
            ),
        ];
        for (options, buffered) in cases {
            let mut data = make_typed_data(Arc::new(|_| true));
            let id = publish_typed(&mut data, "out", out_params(), options)
                .expect("a typed port")
                .expect("legal options")
                .expect("a typed publish answers an id");
            let [entry] = data.publish_buffer.as_slice() else {
                panic!("one entry: {:?}", data.publish_buffer);
            };
            assert_eq!(entry.message_id, Some(id));
            assert_eq!(
                entry.mqtt,
                Some(ProcessorMqtt::Port(buffered)),
                "{options:?}"
            );
            assert_eq!(entry.parameters.len(), 2);
        }
    }

    /// Stating nothing buffers what `publish-parameterized` buffers.
    #[test]
    fn a_typed_publish_stating_nothing_buffers_a_parameterized_entry() {
        let mut typed = make_typed_data(Arc::new(|_| true));
        publish_typed(
            &mut typed,
            "out",
            out_params(),
            GuestMqttPortOptions::default(),
        )
        .expect("a typed port")
        .expect("accepted");
        let mut plain = make_typed_data(Arc::new(|_| true));
        publish_parameterized(&mut plain, "out", out_params())
            .expect("the declared set")
            .expect("accepted");
        let (typed, plain) = (&typed.publish_buffer[0], &plain.publish_buffer[0]);
        assert_eq!(typed.mqtt, None);
        assert_eq!(plain.mqtt, None);
        assert_eq!(typed.parameters, plain.parameters);
        assert_eq!(typed.channel_address, plain.channel_address);
        assert_eq!(typed.port, plain.port);
        assert_eq!(typed.urgency, plain.urgency);
    }

    /// A QoS above 2 and a lifetime of zero seconds are `invalid-option`, on a
    /// bound and an unwired typed port alike; nothing is buffered or spent but
    /// the call.
    #[test]
    fn an_option_out_of_range_is_invalid_option_wired_or_not() {
        let faults = [
            (stated(Some(3), None, None), "qos 3 is not 0, 1 or 2"),
            (
                stated(None, None, Some(mqtt_port_wit::MessageLifetime::Seconds(0))),
                "lifetime of zero seconds",
            ),
            // `qos` is judged before `lifetime`.
            (
                stated(
                    Some(9),
                    None,
                    Some(mqtt_port_wit::MessageLifetime::Seconds(0)),
                ),
                "qos 9 is not 0, 1 or 2",
            ),
        ];
        for (options, why) in faults {
            for port in ["out", UNWIRED_PORT] {
                let mut data = make_typed_data(Arc::new(|_| true));
                let given = if port == "out" {
                    out_params()
                } else {
                    params(&[("device", "lamp")])
                };
                let refusal = publish_typed(&mut data, port, given, options)
                    .expect("a typed port")
                    .expect_err("an option out of range is refused");
                assert_eq!(refusal, PublishRefusal::InvalidOption(why.to_string()));
                assert!(data.publish_buffer.is_empty());
                assert_eq!(data.gate.calls(), 1);
                assert_eq!(data.gate.entries(), 0);
                assert_eq!(data.gate.bytes(), 0);
            }
        }
    }

    /// The options are judged after the parameters and before the output ACL.
    #[test]
    fn the_options_are_judged_between_the_parameters_and_the_output_acl() {
        let mut data = make_typed_data(Arc::new(|_| false));
        let refusal = publish_typed(
            &mut data,
            "out",
            params(&[("device", "$x"), ("site", "home")]),
            stated(Some(3), None, None),
        )
        .expect("a typed port")
        .expect_err("refused");
        assert!(matches!(refusal, PublishRefusal::InvalidParameter(_)));
        let refusal = publish_typed(&mut data, "out", out_params(), stated(Some(3), None, None))
            .expect("a typed port")
            .expect_err("refused");
        assert!(matches!(refusal, PublishRefusal::InvalidOption(_)));
        let refusal = publish_typed(&mut data, "out", out_params(), stated(Some(1), None, None))
            .expect("a typed port")
            .expect_err("refused");
        assert_eq!(refusal, PublishRefusal::NotPermitted);
    }

    /// An unwired typed port drops a legal publish and answers an id that
    /// names nothing.
    #[test]
    fn an_unwired_typed_port_drops_the_message_and_answers_an_id() {
        let mut data = make_typed_data(Arc::new(|_| true));
        let id = publish_typed(
            &mut data,
            UNWIRED_PORT,
            params(&[("device", "lamp")]),
            stated(Some(1), Some(true), None),
        )
        .expect("a typed port")
        .expect("accepted");
        assert!(id.is_some());
        assert!(data.publish_buffer.is_empty());
    }

    /// Stating options on a port the class does not declare `on mqtt` traps,
    /// before the parameters are read; so does an undeclared port.
    #[test]
    fn a_typed_publish_on_a_port_not_typed_traps() {
        for (port, why) in [
            (GENERIC_PORT, "not declared `on mqtt`"),
            (UNDECLARED_PORT, "not declared by the component's"),
        ] {
            let mut data = make_typed_data(Arc::new(|_| true));
            let trap = publish_typed(&mut data, port, Vec::new(), stated(Some(3), None, None))
                .expect_err("a port not typed traps");
            let msg = trap.to_string();
            assert!(
                msg.contains("test-slug") && msg.contains(port) && msg.contains(why),
                "{port}: {msg}"
            );
            assert!(data.publish_buffer.is_empty());
            assert_eq!(data.gate.calls(), 1);
        }
    }

    /// The parameterless and parameterized publishes stay legal on a typed
    /// port and state nothing.
    #[test]
    fn the_other_publishes_on_a_typed_port_state_nothing() {
        let mut data = make_typed_data(Arc::new(|_| true));
        data.port_parameters = Arc::new(PortParameters::new());
        data.do_publish(
            GuestPublishTo::port("out".to_string(), GuestBody::Text("b".to_string())),
            None,
            None,
            &[],
        )
        .expect("a declared port")
        .expect("accepted");
        publish_parameterized(&mut data, "out", Vec::new())
            .expect("the declared set")
            .expect("accepted");
        assert_eq!(data.publish_buffer.len(), 2);
        assert!(data.publish_buffer.iter().all(|e| e.mqtt.is_none()));
    }

    /// `mqtt-port.publish` without the `ports` grant is charged and answered
    /// not-permitted, three wrappers deep.
    #[test]
    fn a_typed_publish_without_ports_is_not_permitted() {
        use processor_v0_3_bindings::brenn::processor0_3_0::blobs as blobs_wit;
        use processor_v0_4_bindings::brenn::processor0_4_0::mqtt_port as wit;
        use wit::Host as _;
        let mut data = make_typed_data(Arc::new(|_| true));
        let answer = data
            .publish(
                "out".to_string(),
                bus_v0_2::Body {
                    content_type: Some("text/plain".to_string()),
                    bytes: b"b".to_vec(),
                },
                Vec::new(),
                wit::PublishOptions {
                    urgency: None,
                    deliver_after: None,
                    parameters: out_params(),
                    qos: Some(3),
                    retain: None,
                    lifetime: None,
                },
            )
            .expect("no trap");
        assert!(matches!(
            answer,
            Err(wit::PublishError::Plain(
                blobs_wit::ParameterizedPublishError::Plain(blobs_wit::PublishError::Plain(
                    ports_v0_2::PublishError::NotPermitted
                ))
            ))
        ));
        assert_eq!(data.gate.calls(), 1);
        assert!(data.publish_buffer.is_empty());
    }

    /// Through the host function, with the grant: the options cross the
    /// boundary as stated and the id is the buffered entry's.
    #[test]
    fn the_host_function_states_the_guests_options() {
        use processor_v0_4_bindings::brenn::processor0_4_0::mqtt_port as wit;
        use wit::Host as _;
        let mut data = make_typed_data(Arc::new(|_| true));
        data.blob = blobs::ActivationBlobs::new(None, true);
        let id = data
            .publish(
                "out".to_string(),
                bus_v0_2::Body {
                    content_type: Some("text/plain".to_string()),
                    bytes: b"b".to_vec(),
                },
                Vec::new(),
                wit::PublishOptions {
                    urgency: None,
                    deliver_after: None,
                    parameters: out_params(),
                    qos: Some(1),
                    retain: Some(true),
                    lifetime: Some(wit::MessageLifetime::Seconds(30)),
                },
            )
            .expect("no trap")
            .expect("accepted");
        let entry = &data.publish_buffer[0];
        assert_eq!(entry.message_id.map(|id| id.to_string()), Some(id));
        assert_eq!(
            entry.mqtt_port_options(),
            Some(&MqttPortOptions {
                qos: Some(1),
                retain: Some(true),
                lifetime: Some(MqttLifetime::Seconds(NonZeroU32::new(30).unwrap())),
            })
        );
        let refusal = data
            .publish(
                "out".to_string(),
                bus_v0_2::Body {
                    content_type: Some("text/plain".to_string()),
                    bytes: b"b".to_vec(),
                },
                Vec::new(),
                wit::PublishOptions {
                    urgency: None,
                    deliver_after: None,
                    parameters: out_params(),
                    qos: None,
                    retain: None,
                    lifetime: Some(wit::MessageLifetime::Seconds(0)),
                },
            )
            .expect("no trap")
            .expect_err("zero seconds");
        assert!(matches!(
            refusal,
            wit::PublishError::InvalidOption(why) if why == "lifetime of zero seconds"
        ));
    }

    /// `outcome-port` answers the input port a typed port's reports arrive
    /// on, `none` where there is none, and traps on any other port; it
    /// charges nothing.
    #[test]
    fn outcome_port_answers_for_a_typed_port_and_traps_on_any_other() {
        use processor_v0_4_bindings::brenn::processor0_4_0::mqtt_port as wit;
        use wit::Host as _;
        let mut data = make_typed_data(Arc::new(|_| true));
        assert_eq!(
            data.outcome_port("out".to_string()).expect("typed"),
            Some("delivery".to_string())
        );
        assert_eq!(
            data.outcome_port(UNWIRED_PORT.to_string()).expect("typed"),
            None
        );
        for port in [GENERIC_PORT, UNDECLARED_PORT] {
            let msg = data
                .outcome_port(port.to_string())
                .expect_err("a port not typed traps")
                .to_string();
            assert!(
                msg.contains("mqtt-port.outcome-port") && msg.contains(port),
                "{msg}"
            );
        }
        assert_eq!(data.gate.calls(), 0);
    }

    /// The parameters are judged after the port and before the output ACL: a
    /// port outside the ACL still answers its parameter fault first.
    #[test]
    fn the_parameters_are_judged_before_the_output_acl() {
        let mut data = make_parameterized_data(Arc::new(|_| false));
        let refusal = publish_parameterized(
            &mut data,
            "out",
            params(&[("device", "$x"), ("site", "home")]),
        )
        .expect("the declared set")
        .expect_err("refused");
        assert!(matches!(refusal, PublishRefusal::InvalidParameter(_)));
        let refusal = publish_parameterized(
            &mut data,
            "out",
            params(&[("device", "x"), ("site", "home")]),
        )
        .expect("the declared set")
        .expect_err("refused");
        assert_eq!(refusal, PublishRefusal::NotPermitted);
    }

    /// The call ceiling is charged ahead of the vocabulary check, so a component
    /// that has already spent its calls gets the budget refusal rather than the
    /// trap — the flood bound answers first, on every port name.
    #[test]
    fn the_call_ceiling_answers_before_the_vocabulary_does() {
        let mut data = make_publish_data("brenn:allowed", Arc::new(|_| true));
        for _ in 0..MAX_PUBLISH_CALLS_PER_ACTIVATION {
            let _ = data.do_publish_declared(UNWIRED_PORT.to_string(), "x".to_string(), None, None);
        }
        let err = data
            .do_publish(
                GuestPublishTo::port(
                    UNDECLARED_PORT.to_string(),
                    GuestBody::Text("x".to_string()),
                ),
                None,
                None,
                &[],
            )
            .expect("a spent call ceiling answers before the vocabulary check")
            .expect_err("and it answers with a refusal");
        assert!(matches!(err, PublishRefusal::QuotaExceeded));
    }

    /// Output-ACL deny: a bound port whose channel is rejected by `output_acl`
    /// returns `PublishRefusal::NotPermitted` and buffers nothing. An unwired
    /// declared port never reaches this gate — there is no channel to judge.
    #[test]
    fn do_publish_acl_deny_returns_not_permitted_and_buffers_nothing() {
        // Deny exactly the bound channel.
        let acl: OutputAclFn = Arc::new(|addr: &str| addr != "brenn:secret");
        let mut data = make_publish_data("brenn:secret", acl);

        let err = data
            .do_publish_declared("out".to_string(), "payload".to_string(), None, None)
            .expect_err("publish to a channel outside the output ACL must be denied");
        assert!(
            matches!(err, PublishRefusal::NotPermitted),
            "ACL deny must reuse NotPermitted (same as unbound port); got {err:?}"
        );
        // Denied publish: nothing reaches the buffer.
        assert!(
            data.publish_buffer.is_empty(),
            "denied publish must not buffer the payload"
        );
        assert_eq!(
            data.gate.bytes(),
            0,
            "denied publish must not count payload bytes"
        );
        // The deny consumes the per-activation call budget (anti-flood), exactly
        // like the unbound-port path — the gate sits after the call-count bump.
        assert_eq!(
            data.gate.calls(),
            1,
            "denied publish must still consume the per-activation call budget"
        );
    }

    /// A bound port whose channel the `output_acl` permits publishes
    /// successfully, buffering the payload and counting its bytes.
    #[test]
    fn do_publish_acl_allow_buffers_publish() {
        // Allow exactly the bound channel.
        let acl: OutputAclFn = Arc::new(|addr: &str| addr == "brenn:allowed");
        let mut data = make_publish_data("brenn:allowed", acl);

        data.do_publish_declared("out".to_string(), "payload".to_string(), None, None)
            .expect("publish to an in-allowlist channel must succeed");
        assert_eq!(
            data.publish_buffer.len(),
            1,
            "allowed publish must buffer exactly one message"
        );
        let buffered = &data.publish_buffer[0];
        assert_eq!(buffered.channel_address, "brenn:allowed");
        assert_eq!(buffered.body.as_text(), Some("payload"));
        assert_eq!(
            data.gate.bytes(),
            "payload".len(),
            "allowed publish must count its payload bytes"
        );
        assert_eq!(data.gate.calls(), 1);
    }

    /// A `deliver_after` outside the representable timestamp range is rejected at
    /// buffer time — where the guest still holds the error channel — rather than
    /// collapsing host-side into an immediate publish.
    #[test]
    fn do_publish_rejects_unrepresentable_deliver_after() {
        let acl: OutputAclFn = Arc::new(|addr: &str| addr == "brenn:allowed");
        let mut data = make_publish_data("brenn:allowed", acl);

        let err = data
            .do_publish_declared(
                "out".to_string(),
                "payload".to_string(),
                None,
                Some(u64::MAX),
            )
            .expect_err("an unrepresentable deliver_after must be refused");
        assert!(
            matches!(err, PublishRefusal::InvalidPayload(_)),
            "unrepresentable deliver_after must be invalid-payload, got {err:?}"
        );
        assert_eq!(
            data.publish_buffer.len(),
            0,
            "a rejected deferred publish must buffer nothing"
        );
        assert_eq!(
            data.gate.bytes(),
            0,
            "a rejected deferred publish must count no bytes"
        );

        // A representable future time buffers normally.
        data.do_publish_declared(
            "out".to_string(),
            "payload".to_string(),
            None,
            Some(4_000_000_000_000),
        )
        .expect("a representable deliver_after must buffer");
        assert_eq!(data.publish_buffer.len(), 1);
        assert_eq!(
            data.publish_buffer[0].deliver_after,
            Some(4_000_000_000_000)
        );
    }

    /// An oversize payload is `invalid-payload` with the size detail, not a quota
    /// refusal: the guest can fix a body it made too big, and telling it
    /// `quota-exceeded` would tell it to retry the same body next activation
    /// forever. The surface kernel maps this verdict the same way, and the two
    /// hostings' guest-facing contracts have to agree.
    #[test]
    fn do_publish_rejects_oversize_payload_as_invalid_payload() {
        let acl: OutputAclFn = Arc::new(|addr: &str| addr == "brenn:allowed");
        // `make_publish_data` seeds the gate with a 1024-byte per-message cap.
        let mut data = make_publish_data("brenn:allowed", acl);

        let err = data
            .do_publish_declared("out".to_string(), "x".repeat(1025), None, None)
            .expect_err("a payload one byte over the cap must be refused");
        let PublishRefusal::InvalidPayload(detail) = &err else {
            panic!("an oversize payload must be invalid-payload, got {err:?}");
        };
        assert!(
            detail.contains("exceeds max"),
            "the refusal must name the size the guest has to fix, got {detail:?}"
        );
        assert_eq!(data.publish_buffer.len(), 0);
        assert_eq!(data.gate.bytes(), 0);

        data.do_publish_declared("out".to_string(), "x".repeat(1024), None, None)
            .expect("a payload exactly at the cap must buffer");
        assert_eq!(data.publish_buffer.len(), 1);
    }

    // --- defer-control host-fn tests (do_defer / defer-cancel / defer-edit) ---

    /// `make_publish_data` with a deferred-window of `n` entries delivered for
    /// port `"out"`, so `defer-cancel`/`defer-edit` indices `0..n` are in range.
    fn make_defer_data(entries: u32) -> ProcessorData {
        let mut data = make_publish_data("brenn:allowed", Arc::new(|_| true));
        data.deferred_index_bounds
            .insert("out".to_string(), entries);
        data
    }

    /// A valid `defer-cancel` / `defer-edit` (index within the delivered window,
    /// bound port) buffers the op; it is not applied here — the host flushes it.
    #[test]
    fn do_defer_buffers_valid_ops() {
        let mut data = make_defer_data(2);
        data.do_defer_declared(ProcessorDeferredOp::Cancel {
            port: "out".to_string(),
            index: 0,
        })
        .expect("index 0 is within the 2-entry window");
        data.do_defer_declared(ProcessorDeferredOp::Edit {
            port: "out".to_string(),
            index: 1,
            body: Some(MessageBody::text("new")),
            deliver_after: Some(4_000_000_000_000),
        })
        .expect("index 1 is within the 2-entry window");
        assert_eq!(data.deferred_op_buffer.len(), 2);
        assert_eq!(
            data.deferred_op_buffer[0],
            ProcessorDeferredOp::Cancel {
                port: "out".to_string(),
                index: 0
            }
        );
        assert_eq!(
            data.deferred_op_buffer[1],
            ProcessorDeferredOp::Edit {
                port: "out".to_string(),
                index: 1,
                body: Some(MessageBody::text("new")),
                deliver_after: Some(4_000_000_000_000),
            }
        );
        assert_eq!(data.take_ok_deferred_ops().len(), 2);
        assert_eq!(data.deferred_op_buffer.len(), 0, "taken buffer is drained");
    }

    /// An index at or beyond the delivered window is a guest bug: `OutOfRange`,
    /// buffering nothing. A port with no delivered window admits no index.
    #[test]
    fn do_defer_index_out_of_range_is_rejected_at_buffer_time() {
        let mut data = make_defer_data(1);
        let err = data
            .do_defer_declared(ProcessorDeferredOp::Cancel {
                port: "out".to_string(),
                index: 1,
            })
            .expect_err("index 1 is out of a 1-entry window");
        assert!(matches!(err, DeferRefusal::OutOfRange));
        assert_eq!(data.deferred_op_buffer.len(), 0);

        // A bound port that carried no deferred window this activation admits no
        // index at all.
        let mut none = make_publish_data("brenn:allowed", Arc::new(|_| true));
        let err = none
            .do_defer_declared(ProcessorDeferredOp::Cancel {
                port: "out".to_string(),
                index: 0,
            })
            .expect_err("no delivered window ⇒ index 0 is out of range");
        assert!(matches!(err, DeferRefusal::OutOfRange));
    }

    /// A declared port the deployer did not wire has an empty deferred window —
    /// windows exist only for bound outputs — so every index is `OutOfRange`,
    /// exactly as it is for a bound port that delivered nothing. The guest reads
    /// the same answer either way, which is the point: wiring is not observable
    /// through error codes.
    #[test]
    fn do_defer_on_a_declared_unwired_port_is_out_of_range() {
        let mut data = make_defer_data(2);
        let err = data
            .do_defer_declared(ProcessorDeferredOp::Cancel {
                port: UNWIRED_PORT.to_string(),
                index: 0,
            })
            .expect_err("an unwired port delivered no window");
        assert!(matches!(err, DeferRefusal::OutOfRange));
        assert_eq!(data.deferred_op_buffer.len(), 0);
        // The edit twin answers identically, and its body is not charged: the
        // port is judged before anything about the op is.
        let bytes_before = data.gate.bytes();
        let err = data
            .do_defer_declared(ProcessorDeferredOp::Edit {
                port: UNWIRED_PORT.to_string(),
                index: 0,
                body: Some(MessageBody::text("edited")),
                deliver_after: None,
            })
            .expect_err("an unwired port delivered no window to edit either");
        assert!(matches!(err, DeferRefusal::OutOfRange));
        assert_eq!(data.deferred_op_buffer.len(), 0);
        assert_eq!(data.gate.bytes(), bytes_before);
    }

    /// A control op naming a port outside the declared vocabulary is the
    /// component contradicting its own specification: the activation ends.
    #[test]
    fn do_defer_on_an_undeclared_port_traps() {
        let mut data = make_defer_data(2);
        let trap = data
            .do_defer(UNDECLARED_PORT.to_string(), 0, None)
            .expect_err("an undeclared port must trap the activation");
        let msg = format!("{trap}");
        assert!(
            msg.contains(UNDECLARED_PORT) && msg.contains("not declared"),
            "the trap must name the port and the reason, got {msg:?}"
        );
        assert_eq!(data.deferred_op_buffer.len(), 0);
        // And the edit twin, so the two hosts' control-op arms stay mirrored.
        let trap = data
            .do_defer(
                UNDECLARED_PORT.to_string(),
                0,
                Some(GuestEdit {
                    body: Some(GuestBody::Text("edited".to_string())),
                    deliver_after: None,
                }),
            )
            .expect_err("an undeclared port must trap the activation");
        let msg = format!("{trap}");
        assert!(
            msg.contains(UNDECLARED_PORT) && msg.contains("not declared"),
            "the trap must name the port and the reason, got {msg:?}"
        );
        assert_eq!(data.deferred_op_buffer.len(), 0);
    }

    /// A `defer-edit` release time outside the representable range is rejected at
    /// buffer time (`InvalidDeliverAfter`), before it can panic the host at flush.
    #[test]
    fn do_defer_edit_rejects_unrepresentable_deliver_after() {
        let mut data = make_defer_data(1);
        let err = data
            .do_defer_declared(ProcessorDeferredOp::Edit {
                port: "out".to_string(),
                index: 0,
                body: None,
                deliver_after: Some(u64::MAX),
            })
            .expect_err("an unrepresentable deliver_after must be refused");
        assert!(matches!(err, DeferRefusal::InvalidDeliverAfter));
        assert_eq!(data.deferred_op_buffer.len(), 0);

        // A representable value buffers.
        data.do_defer_declared(ProcessorDeferredOp::Edit {
            port: "out".to_string(),
            index: 0,
            body: None,
            deliver_after: Some(4_000_000_000_000),
        })
        .expect("a representable deliver_after must buffer");
        assert_eq!(data.deferred_op_buffer.len(), 1);
    }

    /// The per-activation total-call budget is *shared* with `do_publish`: a
    /// defer op consumes the same gate call count, and once the publishes
    /// have exhausted it the next (otherwise valid) defer op is `QuotaExceeded`,
    /// buffering nothing. This bounds a guest that mixes publishes and control
    /// ops to flood the flush surface.
    #[test]
    fn do_defer_shares_the_per_activation_call_budget_with_publishes() {
        let mut data = make_defer_data(1); // index 0 is in range on "out"
        // Exhaust the shared call budget with publishes to a declared port the
        // deployer did not wire: each is dropped (buffering nothing, whether the
        // gate accepts it or refuses it at the entry ceiling) and still consumes
        // a call.
        for _ in 0..MAX_PUBLISH_CALLS_PER_ACTIVATION {
            let _ = data.do_publish_declared(UNWIRED_PORT.to_string(), "x".to_string(), None, None);
        }
        assert_eq!(data.gate.calls(), MAX_PUBLISH_CALLS_PER_ACTIVATION);
        assert_eq!(
            data.publish_buffer.len(),
            0,
            "dropped publishes buffer nothing"
        );

        let err = data
            .do_defer_declared(ProcessorDeferredOp::Cancel {
                port: "out".to_string(),
                index: 0,
            })
            .expect_err("the shared call budget is exhausted by the publishes");
        assert!(matches!(err, DeferRefusal::QuotaExceeded));
        assert_eq!(
            data.deferred_op_buffer.len(),
            0,
            "a budget-rejected defer op buffers nothing"
        );
    }

    /// The defer buffer has its own per-activation ceiling
    /// (`MAX_PUBLISHES_PER_ACTIVATION`): valid ops buffer up to it, the next is
    /// `QuotaExceeded`, and the buffer does not grow past the cap.
    #[test]
    fn do_defer_buffer_cap_rejects_beyond_the_ceiling() {
        let mut data = make_defer_data(1); // index 0 stays in range every call
        for _ in 0..MAX_PUBLISHES_PER_ACTIVATION {
            data.do_defer_declared(ProcessorDeferredOp::Cancel {
                port: "out".to_string(),
                index: 0,
            })
            .expect("within the buffer ceiling");
        }
        assert_eq!(data.deferred_op_buffer.len(), MAX_PUBLISHES_PER_ACTIVATION);

        let err = data
            .do_defer_declared(ProcessorDeferredOp::Cancel {
                port: "out".to_string(),
                index: 0,
            })
            .expect_err("beyond the buffer ceiling");
        assert!(matches!(err, DeferRefusal::QuotaExceeded));
        assert_eq!(
            data.deferred_op_buffer.len(),
            MAX_PUBLISHES_PER_ACTIVATION,
            "a rejected op does not grow the buffer past its cap"
        );
    }

    /// An edit payload answers to the same per-message cap a published payload
    /// does. It is held in host memory until the flush exactly as a publish is, so
    /// an unbounded one is the same exposure.
    #[test]
    fn do_defer_edit_rejects_an_oversize_payload() {
        let mut data = make_defer_data(1); // the gate's cap is 1024 bytes
        let err = data
            .do_defer_declared(ProcessorDeferredOp::Edit {
                port: "out".to_string(),
                index: 0,
                body: Some(MessageBody::text("x".repeat(1025))),
                deliver_after: None,
            })
            .expect_err("an edit payload one byte over the cap must be refused");
        assert!(matches!(err, DeferRefusal::QuotaExceeded));
        assert_eq!(data.deferred_op_buffer.len(), 0);

        // A payload exactly at the cap buffers, so only the cap refused above.
        data.do_defer_declared(ProcessorDeferredOp::Edit {
            port: "out".to_string(),
            index: 0,
            body: Some(MessageBody::text("x".repeat(1024))),
            deliver_after: None,
        })
        .expect("a payload exactly at the cap must buffer");
        assert_eq!(data.deferred_op_buffer.len(), 1);
    }

    /// An edit payload is charged to the one per-activation byte aggregate the
    /// publishes draw on, in both directions. Without this an activation could
    /// hold a full aggregate of publishes *and* another of edit payloads.
    #[test]
    fn do_defer_edit_payload_is_charged_to_the_publish_byte_aggregate() {
        let budgets = HashMap::from([(SinkKey::Port("out".to_string()), TEST_GENEROUS_MT)]);
        // A per-message cap as wide as the aggregate, so one payload can reach it
        // and the op ceiling never gets a chance to answer first.
        let mut data = make_defer_data(1);
        data.gate = ActivationGate::new(MAX_PUBLISH_BYTES_PER_ACTIVATION, budgets.clone());
        data.do_defer_declared(ProcessorDeferredOp::Edit {
            port: "out".to_string(),
            index: 0,
            body: Some(MessageBody::text(
                "x".repeat(MAX_PUBLISH_BYTES_PER_ACTIVATION),
            )),
            deliver_after: None,
        })
        .expect("the edit payload fills the aggregate exactly");
        let err = data
            .do_publish_declared("out".to_string(), "y".to_string(), None, None)
            .expect_err("a one-byte publish is refused by the aggregate the edit spent");
        assert!(matches!(err, PublishRefusal::QuotaExceeded));
        assert_eq!(data.publish_buffer.len(), 0);
        assert!(
            data.publish_suppressed_by_sink.is_empty(),
            "a byte-aggregate refusal is not a sink suppression: the operator warn \
             names the one knob an operator can turn, and this is not it"
        );

        // And the converse: a publish that fills the aggregate refuses a later edit.
        let mut data = make_defer_data(1);
        data.gate = ActivationGate::new(MAX_PUBLISH_BYTES_PER_ACTIVATION, budgets);
        data.do_publish_declared(
            "out".to_string(),
            "x".repeat(MAX_PUBLISH_BYTES_PER_ACTIVATION),
            None,
            None,
        )
        .expect("the published payload fills the aggregate exactly");
        let err = data
            .do_defer_declared(ProcessorDeferredOp::Edit {
                port: "out".to_string(),
                index: 0,
                body: Some(MessageBody::text("y")),
                deliver_after: None,
            })
            .expect_err("a one-byte edit is refused by the aggregate the publish spent");
        assert!(matches!(err, DeferRefusal::QuotaExceeded));
        assert_eq!(data.deferred_op_buffer.len(), 0);
    }

    // --- mqtt host-fn tests ---

    /// What a [`ScriptedMqtt`] saw in one `admit` call.
    type SeenAdmit = (MqttTarget, usize, MqttPublishProps);

    /// An [`MqttPublisher`] with a caller-supplied `resolve` and an `admit` that
    /// records its arguments and returns `admission`.
    struct ScriptedMqtt {
        resolve: fn(&str, &str) -> Result<MqttTarget, String>,
        admission: MqttAdmission,
        seen: Arc<Mutex<Vec<SeenAdmit>>>,
    }

    impl MqttPublisher for ScriptedMqtt {
        fn resolve(&self, client: &str, topic: &str) -> Result<MqttTarget, String> {
            (self.resolve)(client, topic)
        }

        fn admit(
            &self,
            target: &MqttTarget,
            payload_len: usize,
            props: &MqttPublishProps,
        ) -> MqttAdmission {
            self.seen
                .lock()
                .unwrap()
                .push((target.clone(), payload_len, props.clone()));
            self.admission.clone()
        }
    }

    /// Install a [`ScriptedMqtt`] on `data`; returns what its `admit` sees.
    fn script_mqtt(
        data: &mut ProcessorData,
        resolve: fn(&str, &str) -> Result<MqttTarget, String>,
        admission: MqttAdmission,
    ) -> Arc<Mutex<Vec<SeenAdmit>>> {
        let seen = Arc::new(Mutex::new(Vec::new()));
        data.mqtt_publish = Some(Arc::new(ScriptedMqtt {
            resolve,
            admission,
            seen: Arc::clone(&seen),
        }));
        seen
    }

    /// The guest's `(client, topic)` as the target, unchanged.
    fn resolve_unchanged(client: &str, topic: &str) -> Result<MqttTarget, String> {
        Ok(MqttTarget {
            client: client.to_string(),
            topic: topic.to_string(),
        })
    }

    /// Every client string resolves to `home`, as `"home:a"` + `"b"` does under
    /// the host's parser.
    fn resolve_all_to_home(_client: &str, topic: &str) -> Result<MqttTarget, String> {
        Ok(MqttTarget {
            client: "home".to_string(),
            topic: topic.to_string(),
        })
    }

    /// A legacy `mqtt-publish` at QoS 1.
    fn mqtt_qos1() -> GuestMqttPublish {
        GuestMqttPublish::legacy(None, 1, false, MqttPublishLifetime::Forever)
    }

    /// An admission that admits and parsed no reply topic.
    fn admitted() -> MqttAdmission {
        MqttAdmission::Admitted {
            response_topic: None,
        }
    }

    /// The legacy imports' view of the publish routine: a call that must not
    /// trap, answered in `mqtt-publish-error`.
    trait LegacyMqtt {
        fn legacy_mqtt(
            &mut self,
            client: String,
            topic: String,
            payload: Vec<u8>,
            publish: GuestMqttPublish,
        ) -> Result<(), MqttPublishWitError>;
    }

    impl LegacyMqtt for ProcessorData {
        fn legacy_mqtt(
            &mut self,
            client: String,
            topic: String,
            payload: Vec<u8>,
            publish: GuestMqttPublish,
        ) -> Result<(), MqttPublishWitError> {
            self.publish_to_topic(client, topic, payload, publish)
                .expect("a legacy publish never traps")
                .map(drop)
                .map_err(PublishRefusal::into_mqtt_legacy)
        }
    }

    /// The publish routine for `mqtt-publish-tracked`, answered in its error
    /// variant; the outer `Err` is the trap.
    fn tracked(
        data: &mut ProcessorData,
        topic: &str,
        publish: GuestMqttPublish,
    ) -> wasmtime::Result<Result<Uuid, TrackedPublishWitError>> {
        Ok(data
            .publish_to_topic("home".into(), topic.into(), b"p".to_vec(), publish)?
            .map_err(PublishRefusal::into_mqtt_tracked))
    }

    /// A tracked publish at QoS 1, kept 60 seconds, naming `status_port` and
    /// `reply_topic`.
    fn tracked_publish(status_port: Option<&str>, reply_topic: Option<&str>) -> GuestMqttPublish {
        GuestMqttPublish {
            content_type: None,
            qos: 1,
            retain: false,
            lifetime: MqttPublishLifetime::Seconds(60),
            status_port: status_port.map(str::to_owned),
            reply_topic: reply_topic.map(str::to_owned),
        }
    }

    /// The entries `data` has buffered for an `mqtt` publish.
    fn mqtt_entries(data: &ProcessorData) -> Vec<&ProcessorPublish> {
        data.publish_buffer
            .iter()
            .filter(|p| p.mqtt_publish().is_some())
            .collect()
    }

    /// The gate `make_mqtt_data` seeds: body cap `max_body_bytes`, and a
    /// generous bucket for each of `home` and `office`, the clients its
    /// admissions admit.
    fn mqtt_gate(max_body_bytes: usize) -> ActivationGate<SinkKey> {
        ActivationGate::new(
            max_body_bytes,
            HashMap::from([
                (SinkKey::MqttClient("home".to_string()), TEST_GENEROUS_MT),
                (SinkKey::MqttClient("office".to_string()), TEST_GENEROUS_MT),
            ]),
        )
    }

    /// Build a `ProcessorData` whose MQTT seam resolves addresses unchanged and
    /// answers every admission with `admission`, gated by [`mqtt_gate`].
    fn make_mqtt_data(admission: MqttAdmission) -> ProcessorData {
        let mut data = ProcessorData {
            resource_table: ResourceTable::new(),
            granted_fuel: 0,
            limits: StoreLimitsBuilder::new().build(),
            kv_store: None,
            output_ports: Arc::new(HashMap::new()),
            declared_out_ports: Arc::new(std::collections::BTreeSet::new()),
            port_parameters: Arc::new(Default::default()),
            mqtt_typed_ports: Arc::new(Default::default()),
            config: Arc::new(HashMap::new()),
            slug: Arc::from("test-slug"),
            gate: mqtt_gate(1024),
            publish_suppressed_by_sink: HashMap::new(),
            text_only_refusals: HashMap::new(),
            publish_buffer: Vec::new(),
            alerter: Arc::new(NoopAlerter),
            output_acl: Arc::new(|_| true),
            mqtt_publish: None,
            log_call_count: 0,
            alert_call_count: 0,
            tool_host: None,
            provides_host: None,
            tool_request_buffer: Vec::new(),
            tool_call_count: 0,
            complete_call_count: 0,
            deferred_op_buffer: Vec::new(),
            deferred_index_bounds: HashMap::new(),
            sync_caller: None,
            declared_call_ports: Arc::new(std::collections::BTreeSet::new()),
            calls: Arc::new(HashMap::new()),
            call_chain: Arc::new(Vec::new()),
            activation_start: Instant::now(),
            blocked: std::time::Duration::ZERO,
            epoch_budget: std::time::Duration::from_millis(
                PROCESSOR_EPOCH_TICK_MS * PROCESSOR_EPOCH_DEADLINE_TICKS,
            ),
            blob: blobs::ActivationBlobs::new(None, false),
        };
        script_mqtt(&mut data, resolve_unchanged, admission);
        data
    }

    /// An admitted `mqtt-publish` buffers one entry for the client's egress
    /// channel carrying the target, the guest's properties and the payload as
    /// the body; nothing waits, so nothing is credited to `blocked`.
    #[test]
    fn an_admitted_publish_buffers_one_entry_for_the_egress_channel() {
        let mut data = make_mqtt_data(admitted());
        let seen = script_mqtt(&mut data, resolve_unchanged, admitted());
        let props = MqttPublishProps {
            content_type: Some("application/json".into()),
            qos: 2,
            retain: true,
            lifetime: MqttPublishLifetime::Forever,
            status_to: None,
            reply_topic: None,
        };
        data.legacy_mqtt(
            "home".into(),
            "sensors/temp".into(),
            br#"{"c":21}"#.to_vec(),
            GuestMqttPublish::legacy(
                Some("application/json".into()),
                2,
                true,
                MqttPublishLifetime::Forever,
            ),
        )
        .expect("admitted");

        let target = MqttTarget {
            client: "home".into(),
            topic: "sensors/temp".into(),
        };
        assert_eq!(
            *seen.lock().unwrap(),
            vec![(target.clone(), 8, props.clone())],
            "the admission sees the resolved target, the length and the props"
        );
        assert_eq!(data.publish_buffer.len(), 1);
        let entry = &data.publish_buffer[0];
        assert_eq!(entry.port, MQTT_PUBLISH_LOG_PORT);
        assert_eq!(
            entry.channel_address,
            brenn_envelope::addressing::mqtt_egress_address("home")
        );
        assert_eq!(entry.body.as_bytes(), br#"{"c":21}"#);
        assert_eq!(entry.body.content_type(), Some("application/json"));
        assert_eq!(entry.urgency, ProcessorUrgency::Normal);
        assert_eq!(entry.reply_to, None);
        assert_eq!(entry.deliver_after, None);
        assert!(entry.message_id.is_some(), "an mqtt entry is minted its id");
        assert!(entry.parameters.is_empty());
        let mqtt = entry.mqtt_publish().expect("an mqtt entry");
        assert_eq!(mqtt.target, target);
        assert_eq!(mqtt.props, props);
        assert_eq!(mqtt.response_topic, None);
        assert_eq!(data.gate.entries(), 1);
        assert_eq!(data.gate.bytes(), 8);
        assert_eq!(data.blocked, std::time::Duration::ZERO);
    }

    /// `mqtt-publish-expiring` buffers its interval in the entry's props, and a
    /// payload its content type cannot hold is carried as octet-stream.
    #[test]
    fn an_expiring_publish_carries_its_interval() {
        let mut data = make_mqtt_data(admitted());
        data.legacy_mqtt(
            "home".into(),
            "t".into(),
            vec![0xff, 0xfe],
            GuestMqttPublish::legacy(
                Some("text/plain".into()),
                1,
                false,
                MqttPublishLifetime::Seconds(90),
            ),
        )
        .expect("admitted");
        let entry = &data.publish_buffer[0];
        let mqtt = entry.mqtt_publish().expect("an mqtt entry");
        assert_eq!(mqtt.props.lifetime, MqttPublishLifetime::Seconds(90));
        assert_eq!(
            mqtt.props.content_type.as_deref(),
            Some("text/plain"),
            "the MQTT content type is the guest's, whatever the body's"
        );
        assert_eq!(entry.body.as_bytes(), &[0xff, 0xfe]);
        assert!(!entry.body.is_text());
    }

    /// MQTT entries and port publishes share one buffer in call order.
    #[test]
    fn mqtt_entries_and_port_publishes_keep_call_order() {
        let mut data = make_mqtt_data(admitted());
        bind_ports(
            &mut data,
            HashMap::from([("out".to_string(), test_out_spec("brenn:out"))]),
        );
        let mut sinks = mqtt_gate(1024).into_sinks();
        sinks.insert(SinkKey::Port("out".to_string()), TEST_GENEROUS_MT);
        data.gate = ActivationGate::new(1024, sinks);
        data.legacy_mqtt("home".into(), "a".into(), b"1".to_vec(), mqtt_qos1())
            .expect("mqtt 1");
        data.do_publish_declared("out".to_string(), "2".to_string(), None, None)
            .expect("port");
        data.legacy_mqtt("office".into(), "b".into(), b"3".to_vec(), mqtt_qos1())
            .expect("mqtt 2");
        let order: Vec<(&str, &[u8])> = data
            .publish_buffer
            .iter()
            .map(|p| (p.channel_address.as_str(), p.body.as_bytes()))
            .collect();
        let home = brenn_envelope::addressing::mqtt_egress_address("home");
        let office = brenn_envelope::addressing::mqtt_egress_address("office");
        assert_eq!(
            order,
            vec![
                (home.as_str(), &b"1"[..]),
                ("brenn:out", &b"2"[..]),
                (office.as_str(), &b"3"[..]),
            ]
        );
        assert_eq!(data.take_ok_publishes().len(), 3);
    }

    /// The admission's refusals reach the guest as their variants, buffer
    /// nothing, and spend none of the client's tokens.
    #[traced_test]
    #[test]
    fn admission_refusals_buffer_nothing_and_spend_no_token() {
        let mut np = make_mqtt_data(MqttAdmission::NotPermitted);
        np.gate = ActivationGate::new(
            1024,
            HashMap::from([(SinkKey::MqttClient("blocked-client".to_string()), 5000u64)]),
        );
        assert!(matches!(
            np.legacy_mqtt("blocked-client".into(), "t".into(), vec![], mqtt_qos1()),
            Err(MqttPublishWitError::NotPermitted)
        ));
        assert!(np.publish_buffer.is_empty());
        assert_eq!(np.gate.entries(), 0);
        assert_eq!(
            np.gate.sinks()[&SinkKey::MqttClient("blocked-client".to_string())],
            5000,
            "the denied call spent no token"
        );
        assert!(logs_contain("not-permitted"));
        assert!(logs_contain("test-slug"));
        assert!(logs_contain("blocked-client"));

        let mut ip = make_mqtt_data(MqttAdmission::InvalidPayload("bad content type".into()));
        match ip.legacy_mqtt("home".into(), "t".into(), vec![1], mqtt_qos1()) {
            Err(MqttPublishWitError::InvalidPayload(s)) => assert_eq!(s, "bad content type"),
            other => panic!("expected invalid-payload, got {other:?}"),
        }
        assert!(ip.publish_buffer.is_empty());
        assert_eq!(ip.gate.entries(), 0);
        assert_eq!(ip.gate.bytes(), 0);
    }

    /// The client's bucket is charged on acceptance: refused admissions leave
    /// it whole, and once admitted publishes have spent it the next admitted
    /// one is `quota-exceeded`, counted against the client.
    #[test]
    fn the_client_bucket_is_charged_on_acceptance() {
        let mut data = make_mqtt_data(MqttAdmission::NotPermitted);
        let home = SinkKey::MqttClient("home".to_string());
        data.gate = ActivationGate::new(1024, HashMap::from([(home.clone(), 2000u64)]));
        for _ in 0..2 {
            assert!(matches!(
                data.legacy_mqtt("home".into(), "t".into(), vec![], mqtt_qos1()),
                Err(MqttPublishWitError::NotPermitted)
            ));
        }
        assert_eq!(data.gate.sinks()[&home], 2000, "refusals spent nothing");
        let seen = script_mqtt(&mut data, resolve_unchanged, admitted());
        for _ in 0..2 {
            data.legacy_mqtt("home".into(), "t".into(), vec![], mqtt_qos1())
                .expect("the bucket pays");
        }
        assert!(matches!(
            data.legacy_mqtt("home".into(), "t".into(), vec![], mqtt_qos1()),
            Err(MqttPublishWitError::QuotaExceeded)
        ));
        assert_eq!(
            seen.lock().unwrap().len(),
            3,
            "the admission answers ahead of the bucket"
        );
        assert_eq!(mqtt_entries(&data).len(), 2);
        assert_eq!(data.publish_suppressed_by_sink.get(&home), Some(&1));
    }

    /// An admitted client with no bucket is a host bug: boot seeds a bucket
    /// for every client the component's MQTT publish ACL names.
    #[test]
    #[should_panic(expected = "no sink budget")]
    fn an_admitted_client_with_no_bucket_panics() {
        let mut data = make_mqtt_data(admitted());
        data.gate = ActivationGate::new(1024, HashMap::new());
        let _ = data.legacy_mqtt("home".into(), "t".into(), vec![], mqtt_qos1());
    }

    /// Spellings that resolve to one client share its one token bucket.
    #[test]
    fn spellings_of_one_client_share_its_token_bucket() {
        let mut data = make_mqtt_data(admitted());
        script_mqtt(&mut data, resolve_all_to_home, admitted());
        data.gate = ActivationGate::new(
            1024,
            HashMap::from([(SinkKey::MqttClient("home".to_string()), 1000u64)]),
        );
        data.legacy_mqtt("home:a".into(), "b".into(), vec![1], mqtt_qos1())
            .expect("the bucket's one token");
        assert!(matches!(
            data.legacy_mqtt("home:x".into(), "b".into(), vec![1], mqtt_qos1()),
            Err(MqttPublishWitError::QuotaExceeded)
        ));
        assert_eq!(
            data.publish_suppressed_by_sink
                .get(&SinkKey::MqttClient("home".to_string())),
            Some(&1)
        );
    }

    /// An address `resolve` refuses is `invalid-payload` with its text, never
    /// reaches the admission, and costs no token.
    #[test]
    fn an_unresolvable_address_is_invalid_payload_and_costs_no_token() {
        fn refuse(_client: &str, _topic: &str) -> Result<MqttTarget, String> {
            Err("bad address".to_string())
        }
        let mut data = make_mqtt_data(admitted());
        let seen = script_mqtt(&mut data, refuse, admitted());
        data.gate = ActivationGate::new(
            1024,
            HashMap::from([(SinkKey::MqttClient("home".to_string()), 1000u64)]),
        );
        match data.legacy_mqtt("home".into(), "t/#".into(), vec![1], mqtt_qos1()) {
            Err(MqttPublishWitError::InvalidPayload(text)) => assert_eq!(text, "bad address"),
            other => panic!("expected invalid-payload, got {other:?}"),
        }
        assert!(seen.lock().unwrap().is_empty());
        assert!(data.publish_buffer.is_empty());
        assert_eq!(data.gate.calls(), 1, "it still costs a call");
        assert_eq!(
            data.gate.sinks()[&SinkKey::MqttClient("home".to_string())],
            1000,
            "the token was not spent by the refused address"
        );
    }

    /// A payload over the body cap is `invalid-payload` from the gate, after
    /// the seam has admitted it, and buffers nothing; a payload exactly at the
    /// cap is accepted.
    #[test]
    fn a_payload_over_the_body_cap_is_invalid_payload() {
        let mut data = make_mqtt_data(admitted());
        let seen = script_mqtt(&mut data, resolve_unchanged, admitted());
        match data.legacy_mqtt("home".into(), "t".into(), vec![0u8; 1025], mqtt_qos1()) {
            Err(MqttPublishWitError::InvalidPayload(s)) => {
                assert_eq!(s, "payload 1025 bytes exceeds max 1024");
            }
            other => panic!("expected invalid-payload, got {other:?}"),
        }
        assert_eq!(seen.lock().unwrap().len(), 1);
        assert!(data.publish_buffer.is_empty());
        assert_eq!(data.gate.calls(), 1);
        data.legacy_mqtt("home".into(), "t".into(), vec![0u8; 1024], mqtt_qos1())
            .expect("a payload exactly at the body cap is accepted");
    }

    /// A QoS above 2 reaches the seam, whose admission judges it.
    #[test]
    fn a_qos_above_two_is_the_admissions_to_judge() {
        let mut data = make_mqtt_data(admitted());
        let seen = script_mqtt(
            &mut data,
            resolve_unchanged,
            MqttAdmission::InvalidPayload("invalid qos 3: must be 0, 1, or 2".into()),
        );
        let publish = GuestMqttPublish::legacy(None, 3, false, MqttPublishLifetime::Forever);
        match data.legacy_mqtt("home".into(), "t".into(), vec![], publish) {
            Err(MqttPublishWitError::InvalidPayload(s)) => {
                assert_eq!(s, "invalid qos 3: must be 0, 1, or 2");
            }
            other => panic!("expected invalid-payload, got {other:?}"),
        }
        assert_eq!(seen.lock().unwrap()[0].2.qos, 3);
    }

    /// `mqtt-publish-expiring` refuses a zero expiry before anything is
    /// charged or asked.
    #[test]
    fn a_zero_expiry_is_refused_by_the_import() {
        use processor_bindings::brenn::processor::mqtt::Host as _;
        let mut data = make_mqtt_data(admitted());
        let seen = script_mqtt(&mut data, resolve_unchanged, admitted());
        match data
            .mqtt_publish_expiring("home".into(), "t".into(), vec![1], None, 1, false, 0)
            .expect("no trap")
        {
            Err(MqttPublishWitError::InvalidPayload(s)) => {
                assert_eq!(s, "message-expiry-s must be at least 1");
            }
            other => panic!("expected invalid-payload, got {other:?}"),
        }
        assert!(seen.lock().unwrap().is_empty());
        assert!(data.publish_buffer.is_empty());
        assert_eq!(data.gate.calls(), 0);
    }

    /// The call ceiling is shared with `ports.publish` and counts refused calls:
    /// past it `mqtt-publish` is `quota-exceeded` and buffers nothing.
    #[test]
    fn the_call_ceiling_is_shared_and_counts_refusals() {
        let mut data = make_mqtt_data(MqttAdmission::NotPermitted);
        bind_ports(
            &mut data,
            HashMap::from([("out".to_string(), test_out_spec("brenn:out"))]),
        );
        let mut sinks = mqtt_gate(1024).into_sinks();
        sinks.insert(SinkKey::Port("out".to_string()), TEST_GENEROUS_MT);
        data.gate = ActivationGate::new(1024, sinks);
        let half = MAX_PUBLISH_CALLS_PER_ACTIVATION / 2;
        for _ in 0..half {
            data.do_publish_declared("out".to_string(), "p".to_string(), None, None)
                .expect("under budget");
        }
        for _ in half..MAX_PUBLISH_CALLS_PER_ACTIVATION {
            assert!(matches!(
                data.legacy_mqtt("home".into(), "t".into(), vec![], mqtt_qos1()),
                Err(MqttPublishWitError::NotPermitted)
            ));
        }
        assert_eq!(data.gate.calls(), MAX_PUBLISH_CALLS_PER_ACTIVATION);
        script_mqtt(&mut data, resolve_unchanged, admitted());
        assert!(matches!(
            data.legacy_mqtt("home".into(), "t".into(), vec![], mqtt_qos1()),
            Err(MqttPublishWitError::QuotaExceeded)
        ));
        assert_eq!(data.gate.calls(), MAX_PUBLISH_CALLS_PER_ACTIVATION + 1);
        assert!(mqtt_entries(&data).is_empty());
    }

    /// MQTT entries count against the buffered-entry ceiling with port
    /// publishes and buffered tool requests: the 257th buffered publish is
    /// `quota-exceeded`, and the gate's count and the buffer agree.
    #[test]
    fn the_buffered_entry_ceiling_bounds_mqtt_entries() {
        let mut data = make_mqtt_data(admitted());
        for i in 0..MAX_PUBLISHES_PER_ACTIVATION {
            data.legacy_mqtt("home".into(), "t".into(), vec![], mqtt_qos1())
                .unwrap_or_else(|e| panic!("entry {i} under the ceiling, got {e:?}"));
        }
        assert!(matches!(
            data.legacy_mqtt("home".into(), "t".into(), vec![], mqtt_qos1()),
            Err(MqttPublishWitError::QuotaExceeded)
        ));
        assert_eq!(data.publish_buffer.len(), MAX_PUBLISHES_PER_ACTIVATION);
        assert_eq!(
            data.take_ok_publishes().len(),
            MAX_PUBLISHES_PER_ACTIVATION,
            "the gate's entry count and the buffer agree"
        );
    }

    /// MQTT payloads are charged to the activation's byte aggregate: past it the
    /// call is `quota-exceeded` and buffers nothing.
    #[test]
    fn the_byte_aggregate_bounds_mqtt_payloads() {
        let mut data = make_mqtt_data(admitted());
        let chunk = MAX_PUBLISH_BYTES_PER_ACTIVATION / 4;
        data.gate = mqtt_gate(chunk);
        for _ in 0..4 {
            data.legacy_mqtt("home".into(), "t".into(), vec![0u8; chunk], mqtt_qos1())
                .expect("within the aggregate");
        }
        assert!(matches!(
            data.legacy_mqtt("home".into(), "t".into(), vec![0u8; 1], mqtt_qos1()),
            Err(MqttPublishWitError::QuotaExceeded)
        ));
        assert_eq!(data.publish_buffer.len(), 4);
        assert_eq!(data.gate.bytes(), MAX_PUBLISH_BYTES_PER_ACTIVATION);
    }

    /// The debug spelling of a tracked refusal, for comparison; the generated
    /// error type has no `PartialEq`.
    fn refused(answer: Result<Uuid, TrackedPublishWitError>) -> String {
        format!("{:?}", answer.expect_err("refused"))
    }

    /// `make_mqtt_data` with `delivery` wired to `brenn:light-status` and
    /// `spare` declared and left unwired.
    fn make_tracked_data(admission: MqttAdmission) -> ProcessorData {
        let mut data = make_mqtt_data(admission);
        bind_ports(
            &mut data,
            HashMap::from([("delivery".to_string(), test_out_spec("brenn:light-status"))]),
        );
        data.declared_out_ports = Arc::new(
            ["delivery", "spare"]
                .into_iter()
                .map(str::to_owned)
                .collect(),
        );
        data
    }

    /// A wired status port hands the seam its channel as `status_to`, the
    /// stated reply topic and lifetime reach the seam as stated, the entry
    /// carries the admission's response topic, and the call returns the id the
    /// entry is committed under. Naming the port charges none of its tokens.
    #[test]
    fn a_tracked_publish_names_the_wired_channel_and_returns_its_entry_id() {
        let mut data = make_tracked_data(admitted());
        let seen = script_mqtt(
            &mut data,
            resolve_unchanged,
            MqttAdmission::Admitted {
                response_topic: Some("lights/replies".into()),
            },
        );
        let id = tracked(
            &mut data,
            "lights/1/set",
            tracked_publish(Some("delivery"), Some("lights/replies")),
        )
        .expect("no trap")
        .expect("admitted");

        let expected = MqttPublishProps {
            content_type: None,
            qos: 1,
            retain: false,
            lifetime: MqttPublishLifetime::Seconds(60),
            status_to: Some("brenn:light-status".into()),
            reply_topic: Some("lights/replies".into()),
        };
        assert_eq!(seen.lock().unwrap()[0].2, expected);
        let entries = mqtt_entries(&data);
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].message_id, Some(id));
        let mqtt = entries[0].mqtt_publish().unwrap();
        assert_eq!(mqtt.props, expected);
        assert_eq!(mqtt.response_topic.as_deref(), Some("lights/replies"));
        assert_eq!(
            data.gate.entries(),
            1,
            "only the MQTT entry is buffered, nothing on the status port"
        );
    }

    /// A declared status port the deployer left unwired admits the publish
    /// with no `status_to`.
    #[test]
    fn an_unwired_status_port_admits_with_no_status_to() {
        let mut data = make_tracked_data(admitted());
        let seen = script_mqtt(&mut data, resolve_unchanged, admitted());
        tracked(&mut data, "t", tracked_publish(Some("spare"), None))
            .expect("no trap")
            .expect("admitted");
        assert_eq!(seen.lock().unwrap()[0].2.status_to, None);
        assert_eq!(mqtt_entries(&data).len(), 1);
    }

    /// A status port the specification does not declare `out` or `io` traps
    /// the activation, after the call ceiling is charged and before the seam
    /// is reached; nothing is buffered.
    #[test]
    fn an_undeclared_status_port_traps_after_the_call_charge() {
        for port in ["inbound", "nonesuch"] {
            let mut data = make_tracked_data(admitted());
            let seen = script_mqtt(&mut data, resolve_unchanged, admitted());
            let trap = tracked(&mut data, "t", tracked_publish(Some(port), None))
                .expect_err("an undeclared port traps");
            assert!(trap.to_string().contains(port), "{port}: {trap}");
            assert_eq!(data.gate.calls(), 1, "{port}: the call was charged");
            assert!(seen.lock().unwrap().is_empty(), "{port}: seam reached");
            assert!(data.publish_buffer.is_empty());
        }
    }

    /// Each refusal reaches the guest as its `tracked-publish-error` case and
    /// buffers nothing; an unusable status channel is logged with the port,
    /// the channel and the admission's reason.
    #[traced_test]
    #[test]
    fn tracked_refusals_map_to_their_cases() {
        let cases = [
            (
                MqttAdmission::NotPermitted,
                TrackedPublishWitError::NotPermitted,
            ),
            (
                MqttAdmission::InvalidPayload("bad content type".into()),
                TrackedPublishWitError::InvalidPublish("bad content type".into()),
            ),
            (
                MqttAdmission::ReplyTopicNotPermitted,
                TrackedPublishWitError::ReplyTopicNotPermitted,
            ),
            (
                MqttAdmission::StatusChannelRefused {
                    cause: StatusChannelRefusal::NotCovered,
                },
                TrackedPublishWitError::StatusPortUnusable,
            ),
        ];
        for (admission, expected) in cases {
            let mut data = make_tracked_data(admission.clone());
            let answer = tracked(
                &mut data,
                "t",
                tracked_publish(Some("delivery"), Some("replies")),
            )
            .expect("no trap");
            assert_eq!(refused(answer), format!("{expected:?}"), "{admission:?}");
            assert!(data.publish_buffer.is_empty(), "{admission:?}");
            assert_eq!(data.gate.entries(), 0);
        }
        assert!(logs_contain("reply-topic-not-permitted"));
        assert!(logs_contain("status-port-unusable"));
        assert!(logs_contain("brenn:light-status"));
        assert!(logs_contain("not covered by the component"));
    }

    /// A zero lifetime is refused by the import before anything is charged
    /// or asked, in the tracked function's own words.
    #[test]
    fn a_zero_lifetime_is_invalid_publish() {
        use processor_bindings::brenn::processor::mqtt::Host as _;
        let mut data = make_tracked_data(admitted());
        let seen = script_mqtt(&mut data, resolve_unchanged, admitted());
        let options = TrackedPublishWitOptions {
            content_type: None,
            qos: 1,
            retain: false,
            lifetime: MessageLifetimeWit::Seconds(0),
            status_port: None,
            reply_topic: None,
        };
        let answer = data
            .mqtt_publish_tracked("home".into(), "t".into(), b"p".to_vec(), options)
            .expect("no trap");
        assert_eq!(
            format!("{:?}", answer.expect_err("refused")),
            format!(
                "{:?}",
                TrackedPublishWitError::InvalidPublish(
                    "lifetime seconds must be at least 1".into()
                )
            )
        );
        assert!(seen.lock().unwrap().is_empty());
        assert_eq!(data.gate.calls(), 0);
    }

    /// `forever` reaches the seam as `Forever`; the call ceiling's refusal is
    /// `quota-exceeded`.
    #[test]
    fn a_forever_lifetime_reaches_the_seam_and_the_ceiling_is_quota() {
        let mut data = make_tracked_data(admitted());
        let seen = script_mqtt(&mut data, resolve_unchanged, admitted());
        let mut publish = tracked_publish(None, None);
        publish.lifetime = MqttPublishLifetime::Forever;
        tracked(&mut data, "t", publish).unwrap().unwrap();
        assert_eq!(
            seen.lock().unwrap()[0].2.lifetime,
            MqttPublishLifetime::Forever
        );
        for _ in 1..MAX_PUBLISH_CALLS_PER_ACTIVATION {
            assert!(matches!(
                data.legacy_mqtt("home".into(), "t".into(), vec![], mqtt_qos1()),
                Ok(()) | Err(MqttPublishWitError::QuotaExceeded)
            ));
        }
        assert!(matches!(
            tracked(&mut data, "t", tracked_publish(Some("nonesuch"), None)).expect(
                "the ceiling answers before the port check, so an undeclared port does not trap"
            ),
            Err(TrackedPublishWitError::QuotaExceeded)
        ));
    }

    /// Every buffered MQTT entry carries its own id, legacy entries included,
    /// and the tracked call returns its entry's.
    #[test]
    fn every_mqtt_entry_carries_a_distinct_id() {
        let mut data = make_tracked_data(admitted());
        data.legacy_mqtt("home".into(), "a".into(), vec![], mqtt_qos1())
            .unwrap();
        let id = tracked(&mut data, "b", tracked_publish(None, None))
            .unwrap()
            .unwrap();
        data.legacy_mqtt("home".into(), "c".into(), vec![], mqtt_qos1())
            .unwrap();
        let ids: Vec<Uuid> = mqtt_entries(&data)
            .iter()
            .map(|p| p.message_id.expect("an mqtt entry is minted its id"))
            .collect();
        assert_eq!(ids.len(), 3);
        assert_eq!(ids[1], id);
        assert!(ids[0] != ids[1] && ids[1] != ids[2] && ids[0] != ids[2]);
    }

    /// A legacy call states no reply topic and no status port, so drawing
    /// either refusal is a host bug.
    #[test]
    #[should_panic(expected = "a legacy mqtt publish drew")]
    fn a_legacy_call_drawing_a_status_port_refusal_panics() {
        PublishRefusal::StatusChannelRefused.into_mqtt_legacy();
    }

    /// An admission answering a response topic for a publish that stated no
    /// reply topic is a host bug.
    #[test]
    #[should_panic(expected = "answered a response topic")]
    fn a_response_topic_without_a_reply_topic_panics() {
        let mut data = make_tracked_data(MqttAdmission::Admitted {
            response_topic: Some("replies".into()),
        });
        tracked(&mut data, "t", tracked_publish(None, None))
            .expect("the assertion panics first")
            .expect("the assertion panics first");
    }

    // --- do_fast_call / do_queue_async host-fn tests ---

    type StubFastFn = Box<dyn Fn(&str, &str) -> Result<String, ToolCallError> + Send + Sync>;
    type StubQueueFn = Box<
        dyn Fn(&str, &str, &str, bool) -> Result<QueuedToolRequest, ToolCallError> + Send + Sync,
    >;

    /// Recording `ToolHost` whose fast/async responses are supplied per-test.
    struct StubToolHost {
        fast: Mutex<StubFastFn>,
        queue: Mutex<StubQueueFn>,
        /// (tool, args_json) recorded for each `fast_call`.
        fast_calls: Mutex<Vec<(String, String)>>,
    }

    impl StubToolHost {
        fn fast_ok(body: &'static str) -> Arc<Self> {
            Arc::new(Self {
                fast: Mutex::new(Box::new(move |_t, _a| Ok(body.to_string()))),
                queue: Mutex::new(Box::new(|_t, _a, _c, _w| Err(ToolCallError::WrongClass))),
                fast_calls: Mutex::new(Vec::new()),
            })
        }
        fn fast_err(err: ToolCallError) -> Arc<Self> {
            Arc::new(Self {
                fast: Mutex::new(Box::new(move |_t, _a| Err(err.clone()))),
                queue: Mutex::new(Box::new(|_t, _a, _c, _w| Err(ToolCallError::WrongClass))),
                fast_calls: Mutex::new(Vec::new()),
            })
        }
        fn queue_ok(req: QueuedToolRequest) -> Arc<Self> {
            Arc::new(Self {
                fast: Mutex::new(Box::new(|_t, _a| Err(ToolCallError::WrongClass))),
                queue: Mutex::new(Box::new(move |_t, _a, _c, _w| Ok(req.clone()))),
                fast_calls: Mutex::new(Vec::new()),
            })
        }
    }

    impl ToolHost for StubToolHost {
        fn fast_call(&self, tool: &str, args_json: &str) -> Result<String, ToolCallError> {
            self.fast_calls
                .lock()
                .unwrap()
                .push((tool.to_string(), args_json.to_string()));
            (self.fast.lock().unwrap())(tool, args_json)
        }
        fn queue_async(
            &self,
            tool: &str,
            args_json: &str,
            call_id: &str,
            with_attachments: bool,
        ) -> Result<QueuedToolRequest, ToolCallError> {
            (self.queue.lock().unwrap())(tool, args_json, call_id, with_attachments)
        }
    }

    /// Build a `ProcessorData` wired to `host` (Tools-grant present in effect).
    pub(crate) fn make_tool_data(host: ToolHostFn) -> ProcessorData {
        ProcessorData {
            resource_table: ResourceTable::new(),
            granted_fuel: 0,
            limits: StoreLimitsBuilder::new().build(),
            kv_store: None,
            output_ports: Arc::new(HashMap::new()),
            declared_out_ports: Arc::new(std::collections::BTreeSet::new()),
            port_parameters: Arc::new(Default::default()),
            mqtt_typed_ports: Arc::new(Default::default()),
            config: Arc::new(HashMap::new()),
            slug: Arc::from("test-slug"),
            gate: ActivationGate::new(1024, HashMap::new()),
            publish_suppressed_by_sink: HashMap::new(),
            text_only_refusals: HashMap::new(),
            publish_buffer: Vec::new(),
            alerter: Arc::new(NoopAlerter),
            output_acl: Arc::new(|_| true),
            mqtt_publish: None,
            log_call_count: 0,
            alert_call_count: 0,
            tool_host: Some(host),
            provides_host: None,
            tool_request_buffer: Vec::new(),
            tool_call_count: 0,
            complete_call_count: 0,
            deferred_op_buffer: Vec::new(),
            deferred_index_bounds: HashMap::new(),
            sync_caller: None,
            declared_call_ports: Arc::new(std::collections::BTreeSet::new()),
            calls: Arc::new(HashMap::new()),
            call_chain: Arc::new(Vec::new()),
            activation_start: Instant::now(),
            blocked: std::time::Duration::ZERO,
            epoch_budget: std::time::Duration::from_millis(
                PROCESSOR_EPOCH_TICK_MS * PROCESSOR_EPOCH_DEADLINE_TICKS,
            ),
            blob: blobs::ActivationBlobs::new(None, false),
        }
    }

    /// Happy path: a fast tool returns its result JSON verbatim, and the seam
    /// received the guest's (tool, args) unchanged.
    #[test]
    fn do_fast_call_returns_result_and_forwards_args() {
        let host = StubToolHost::fast_ok("{\"ok\":true}");
        let mut data = make_tool_data(host.clone());
        let out = data
            .do_fast_call("git-status".into(), "{\"repo\":\"brenn\"}".into())
            .expect("fast call must succeed");
        assert_eq!(out, "{\"ok\":true}");
        let recorded = host.fast_calls.lock().unwrap();
        assert_eq!(recorded.len(), 1);
        assert_eq!(recorded[0].0, "git-status");
        assert_eq!(recorded[0].1, "{\"repo\":\"brenn\"}");
        assert_eq!(data.tool_call_count, 1);
    }

    /// A seam `NotGranted` maps to the WIT `not-granted` variant and emits a
    /// slug-keyed warn. Unknown and ungranted are one variant.
    #[traced_test]
    #[test]
    fn do_fast_call_not_granted_maps_and_warns() {
        let mut data = make_tool_data(StubToolHost::fast_err(ToolCallError::NotGranted));
        let err = data
            .do_fast_call("mystery".into(), "{}".into())
            .expect_err("ungranted tool must error");
        assert!(matches!(err, ToolWitError::NotGranted));
        assert!(logs_contain("not-granted"));
        assert!(logs_contain("test-slug"));
    }

    /// `wrong-class` from the seam (call-fast on an async tool) passes through.
    #[test]
    fn do_fast_call_wrong_class_maps() {
        let mut data = make_tool_data(StubToolHost::fast_err(ToolCallError::WrongClass));
        let err = data
            .do_fast_call("git-repo-pull".into(), "{}".into())
            .expect_err("call-fast on an async tool must error");
        assert!(matches!(err, ToolWitError::WrongClass));
    }

    /// A seam `Denied` maps to `denied(resource)`, echoing the resource verbatim.
    #[test]
    fn do_fast_call_denied_echoes_resource() {
        let mut data = make_tool_data(StubToolHost::fast_err(ToolCallError::Denied("pfin".into())));
        let err = data
            .do_fast_call("git-status".into(), "{\"repo\":\"pfin\"}".into())
            .expect_err("out-of-ACL resource must be denied");
        assert!(matches!(err, ToolWitError::Denied(ref r) if r == "pfin"));
    }

    /// Over-cap `args-json` is rejected as `invalid-args` without reaching the seam.
    #[test]
    fn do_fast_call_oversize_args_rejected_before_seam() {
        let host = StubToolHost::fast_ok("{}");
        let mut data = make_tool_data(host.clone());
        let big = "x".repeat(PROCESSOR_MAX_TOOL_ARGS_BYTES + 1);
        let err = data
            .do_fast_call("git-status".into(), big)
            .expect_err("oversize args must be rejected");
        assert!(matches!(err, ToolWitError::InvalidArgs(_)));
        assert!(
            host.fast_calls.lock().unwrap().is_empty(),
            "oversize args must not reach the tool host"
        );
    }

    /// An over-cap fast result is a tool bug: `internal` + an alert fires; the
    /// guest never receives the unbounded blob.
    #[test]
    fn do_fast_call_oversize_result_alerts_and_errors() {
        let host: Arc<StubToolHost> = Arc::new(StubToolHost {
            fast: Mutex::new(Box::new(|_t, _a| {
                Ok("y".repeat(PROCESSOR_MAX_FAST_TOOL_RESULT_BYTES + 1))
            })),
            queue: Mutex::new(Box::new(|_t, _a, _c, _w| Err(ToolCallError::WrongClass))),
            fast_calls: Mutex::new(Vec::new()),
        });
        let alerter = CapturingProcessorAlerter::new();
        let mut data = make_tool_data(host);
        data.alerter = alerter.clone();
        let err = data
            .do_fast_call("git-status".into(), "{}".into())
            .expect_err("oversize result must error");
        assert!(matches!(err, ToolWitError::Internal(_)));
        assert_eq!(
            alerter.calls.lock().unwrap().len(),
            1,
            "an over-cap fast result must alert (tool bug)"
        );
    }

    /// The per-activation fast-call cap trips at 64: the 65th call returns
    /// `internal` and does not reach the seam.
    #[test]
    fn do_fast_call_per_activation_cap() {
        let host = StubToolHost::fast_ok("{}");
        let mut data = make_tool_data(host.clone());
        for _ in 0..PROCESSOR_MAX_FAST_TOOL_CALLS_PER_ACTIVATION {
            data.do_fast_call("git-status".into(), "{}".into())
                .expect("calls within the cap succeed");
        }
        let err = data
            .do_fast_call("git-status".into(), "{}".into())
            .expect_err("the over-cap call must be rejected");
        assert!(matches!(err, ToolWitError::Internal(_)));
        assert_eq!(
            host.fast_calls.lock().unwrap().len(),
            PROCESSOR_MAX_FAST_TOOL_CALLS_PER_ACTIVATION,
            "the over-cap call must not reach the tool host"
        );
    }

    /// The per-activation call cap is shared with the fast path: a flood of
    /// `call-async` — even validated ones — trips `internal` at the 65th call,
    /// and the over-cap call never buffers a request. This bounds a guest looping
    /// failing async calls (each a full host-side parse + ACL walk).
    #[test]
    fn do_queue_async_per_activation_cap() {
        let req = QueuedToolRequest {
            channel: "brenn:tools/apull".to_string(),
            reply_to: "brenn:tool-results/sync".to_string(),
            body_json: "{\"v\":1}".to_string(),
        };
        let mut data = make_tool_data(StubToolHost::queue_ok(req));
        for _ in 0..PROCESSOR_MAX_FAST_TOOL_CALLS_PER_ACTIVATION {
            data.do_queue_async(None, "apull".into(), "{}".into(), "c", &[])
                .expect("calls within the cap succeed");
        }
        let err = data
            .do_queue_async(None, "apull".into(), "{}".into(), "c", &[])
            .expect_err("the over-cap async call must be rejected");
        assert!(matches!(
            err,
            QueueRefusal::Tool(ToolCallError::Internal(_))
        ));
        assert_eq!(
            data.tool_request_buffer.len(),
            PROCESSOR_MAX_FAST_TOOL_CALLS_PER_ACTIVATION,
            "the over-cap call must not buffer a request"
        );
    }

    /// `ProvidesHost` that answers every completion `not-pending` and counts
    /// the calls that reach it.
    struct CountingProvidesHost {
        completes: Mutex<usize>,
    }

    impl ProvidesHost for CountingProvidesHost {
        fn complete(
            &self,
            _id: &str,
            _outcome_json: &str,
            _attachments: HeldAttachments,
        ) -> Result<(), ProvidesCallError> {
            *self.completes.lock().unwrap() += 1;
            Err(ProvidesCallError::NotPending)
        }
        fn queue_async_for(
            &self,
            _serving: &str,
            _tool: &str,
            _args_json: &str,
            _call_id: &str,
            _with_attachments: bool,
        ) -> Result<QueuedToolRequest, ToolCallError> {
            Err(ToolCallError::Denied("not pending".to_string()))
        }
        fn request_attachment(
            &self,
            _id: &str,
            _name: &str,
        ) -> Result<BlobHold, RequestAttachmentRefusal> {
            Err(RequestAttachmentRefusal::NotPending)
        }

        fn is_pending(&self, _id: &str) -> bool {
            false
        }

        fn pending_load(&self, _new_requests: &[&MessageBody]) -> PendingLoad {
            PendingLoad::default()
        }
    }

    /// `complete` answers the guest up to the per-activation cap; the call
    /// past it traps the activation and never reaches the seam.
    #[test]
    fn do_complete_per_activation_cap_traps() {
        let host = Arc::new(CountingProvidesHost {
            completes: Mutex::new(0),
        });
        let mut data = make_tool_data(StubToolHost::fast_ok("{}"));
        data.provides_host = Some(host.clone());
        for _ in 0..PROCESSOR_MAX_COMPLETE_CALLS_PER_ACTIVATION {
            let answer = data
                .do_complete("feedface", "{\"ok\":1}", &[])
                .expect("calls within the cap do not trap");
            assert!(matches!(
                answer,
                Err(CompleteRefusal::Provides(ProvidesCallError::NotPending))
            ));
        }
        let trap = data
            .do_complete("feedface", "{\"ok\":1}", &[])
            .expect_err("the over-cap call must trap");
        assert!(
            trap.to_string()
                .contains("provides.complete calls in one activation")
        );
        assert_eq!(
            *host.completes.lock().unwrap(),
            PROCESSOR_MAX_COMPLETE_CALLS_PER_ACTIVATION,
            "the over-cap call must not reach the provides host"
        );
    }

    /// An outcome over the byte cap is `invalid-outcome` naming its size and
    /// the cap, and never reaches the provides host; one at the cap does.
    #[test]
    fn do_complete_rejects_oversize_outcome() {
        let host = Arc::new(CountingProvidesHost {
            completes: Mutex::new(0),
        });
        let mut data = make_tool_data(StubToolHost::fast_ok("{}"));
        data.provides_host = Some(host.clone());
        let over = "x".repeat(PROCESSOR_MAX_COMPLETE_OUTCOME_BYTES + 1);
        match data.do_complete("feedface", &over, &[]) {
            Ok(Err(CompleteRefusal::Provides(ProvidesCallError::InvalidOutcome(detail)))) => {
                assert!(
                    detail.contains(&over.len().to_string())
                        && detail.contains(&PROCESSOR_MAX_COMPLETE_OUTCOME_BYTES.to_string()),
                    "{detail}"
                );
            }
            other => panic!("expected invalid-outcome, got {other:?}"),
        }
        assert_eq!(*host.completes.lock().unwrap(), 0);
        let at = "x".repeat(PROCESSOR_MAX_COMPLETE_OUTCOME_BYTES);
        assert!(matches!(
            data.do_complete("feedface", &at, &[]),
            Ok(Err(CompleteRefusal::Provides(
                ProvidesCallError::NotPending
            )))
        ));
        assert_eq!(*host.completes.lock().unwrap(), 1);
    }

    /// Buffered async requests and port publishes answer to one entry ceiling,
    /// in both directions: each is the other's addend. Both host sites pass the
    /// *other* buffer's length to the gate, and passing the wrong one (or zero)
    /// would let an activation buffer half again as many bus writes as the stated
    /// bound — invisibly, since the flush-time invariant compares the gate against
    /// the publish buffer alone.
    #[test]
    fn publishes_and_async_requests_share_one_entry_ceiling() {
        let req = QueuedToolRequest {
            channel: "brenn:tools/apull".to_string(),
            reply_to: "brenn:tool-results/sync".to_string(),
            body_json: "{\"v\":1}".to_string(),
        };
        let mut data = make_tool_data(StubToolHost::queue_ok(req));
        let mut ports = HashMap::new();
        ports.insert("out".to_string(), test_out_spec("brenn:allowed"));
        bind_ports(&mut data, ports);
        data.gate = ActivationGate::new(
            1024,
            HashMap::from([(SinkKey::Port("out".to_string()), TEST_GENEROUS_MT)]),
        );

        for _ in 0..MAX_PUBLISHES_PER_ACTIVATION - 1 {
            data.do_publish_declared("out".to_string(), "x".to_string(), None, None)
                .expect("under the shared entry ceiling");
        }
        assert_eq!(data.gate.entries(), MAX_PUBLISHES_PER_ACTIVATION - 1);

        data.do_queue_async(None, "apull".into(), "{}".into(), "c", &[])
            .expect("the last slot is free");
        let err = data
            .do_queue_async(None, "apull".into(), "{}".into(), "c", &[])
            .expect_err("the combined count is at the ceiling");
        assert!(
            matches!(&err, QueueRefusal::Tool(ToolCallError::Internal(m)) if m == "too-many-async-requests"),
            "the async site must refuse on the shared entry ceiling, got {err:?}"
        );
        assert_eq!(data.tool_request_buffer.len(), 1);

        let err = data
            .do_publish_declared("out".to_string(), "x".to_string(), None, None)
            .expect_err("the buffered async request holds the last entry slot");
        assert!(matches!(err, PublishRefusal::QuotaExceeded));
        assert_eq!(data.publish_buffer.len(), MAX_PUBLISHES_PER_ACTIVATION - 1);
    }

    /// A validated async call is buffered with the host-resolved envelope pieces,
    /// pending the activation's transactional flush (`take_ok_publishes`).
    #[test]
    fn do_queue_async_buffers_resolved_request() {
        let req = QueuedToolRequest {
            channel: "brenn:tools/git-repo-pull".to_string(),
            reply_to: "brenn:tool-results/webhook-sync".to_string(),
            body_json: "{\"v\":1}".to_string(),
        };
        let mut data = make_tool_data(StubToolHost::queue_ok(req.clone()));
        data.do_queue_async(
            None,
            "git-repo-pull".into(),
            "{\"repos\":[]}".into(),
            "call-1",
            &[],
        )
        .expect("valid async call must buffer");
        let buffered: Vec<_> = data
            .tool_request_buffer
            .iter()
            .map(|b| &b.request)
            .collect();
        assert_eq!(buffered, vec![&req]);
    }

    /// `take_ok_publishes` (the Ok-path flush) appends each buffered async request
    /// as a publish to its `brenn:tools/<tool>` request channel carrying the
    /// caller's inbox as `reply_to`, after any ordinary port publishes, and drains
    /// both buffers. This is the only drain, and `handle` calls it solely on Ok —
    /// so an Err/Trap activation (which never reaches this call) publishes nothing.
    #[test]
    fn take_ok_publishes_appends_tool_requests_with_reply_to() {
        let req = QueuedToolRequest {
            channel: "brenn:tools/git-repo-pull".to_string(),
            reply_to: "brenn:tool-results/sync".to_string(),
            body_json: r#"{"v":1,"tool":"git-repo-pull","call_id":"c1"}"#.to_string(),
        };
        let mut data = make_tool_data(StubToolHost::queue_ok(req.clone()));
        // A prior ordinary port publish already in the buffer, put there the only
        // way production does it — through the gate, so its entry count matches.
        let mut ports = HashMap::new();
        ports.insert("out".to_string(), test_out_spec("brenn:some-port"));
        bind_ports(&mut data, ports);
        let mut budgets = HashMap::new();
        budgets.insert(SinkKey::Port("out".to_string()), TEST_GENEROUS_MT);
        data.gate = ActivationGate::new(1024, budgets);
        data.do_publish_declared("out".into(), "port-body".into(), None, None)
            .expect("a bound port publish must buffer");
        data.do_queue_async(None, "git-repo-pull".into(), "{}".into(), "c1", &[])
            .expect("valid async call must buffer");
        assert_eq!(data.tool_request_buffer.len(), 1);

        let publishes = data.take_ok_publishes();
        assert_eq!(publishes.len(), 2, "port publish + tool request");
        // Port publish first, unchanged (no reply_to).
        assert_eq!(publishes[0].channel_address, "brenn:some-port");
        assert_eq!(publishes[0].reply_to, None);
        // Tool request second: on its request channel, body verbatim, reply_to set.
        assert_eq!(publishes[1].channel_address, "brenn:tools/git-repo-pull");
        assert_eq!(publishes[1].body.as_text(), Some(req.body_json.as_str()));
        assert_eq!(
            publishes[1].reply_to.as_deref(),
            Some("brenn:tool-results/sync")
        );
        // Both buffers drained by the take.
        assert!(data.tool_request_buffer.is_empty());
        assert!(data.publish_buffer.is_empty());
    }

    /// An over-length `call-id` is rejected as `invalid-args`.
    #[test]
    fn do_queue_async_rejects_oversize_call_id() {
        let req = QueuedToolRequest {
            channel: "c".to_string(),
            reply_to: "r".to_string(),
            body_json: "{}".to_string(),
        };
        let mut data = make_tool_data(StubToolHost::queue_ok(req));
        let long_id = "z".repeat(PROCESSOR_MAX_TOOL_CALL_ID_LEN + 1);
        let err = data
            .do_queue_async(None, "git-repo-pull".into(), "{}".into(), &long_id, &[])
            .expect_err("over-length call_id must be rejected");
        assert!(matches!(
            err,
            QueueRefusal::Tool(ToolCallError::InvalidArgs(_))
        ));
        assert!(data.tool_request_buffer.is_empty());
    }

    /// A seam error on async validation propagates and buffers nothing.
    #[test]
    fn do_queue_async_seam_error_buffers_nothing() {
        let host: Arc<StubToolHost> = Arc::new(StubToolHost {
            fast: Mutex::new(Box::new(|_t, _a| Err(ToolCallError::WrongClass))),
            queue: Mutex::new(Box::new(|_t, _a, _c, _w| Err(ToolCallError::NotGranted))),
            fast_calls: Mutex::new(Vec::new()),
        });
        let mut data = make_tool_data(host);
        let err = data
            .do_queue_async(None, "mystery".into(), "{}".into(), "c1", &[])
            .expect_err("ungranted async tool must error");
        assert_eq!(err, QueueRefusal::Tool(ToolCallError::NotGranted));
        assert!(data.tool_request_buffer.is_empty());
    }

    /// The call-budget gate sits *before* the output-ACL gate, so a
    /// component that floods publishes against a denying ACL still trips
    /// `QuotaExceeded` once the per-activation call budget is exhausted — it does
    /// not get `NotPermitted` forever. Pins that ordering: the first
    /// `MAX_PUBLISH_CALLS_PER_ACTIVATION` denied calls return
    /// `NotPermitted`, and the next one returns `QuotaExceeded`.
    #[test]
    fn do_publish_acl_deny_still_trips_call_budget() {
        // Deny every channel.
        let acl: OutputAclFn = Arc::new(|_| false);
        let mut data = make_publish_data("brenn:secret", acl);

        for i in 0..MAX_PUBLISH_CALLS_PER_ACTIVATION {
            let err = data
                .do_publish_declared("out".to_string(), "payload".to_string(), None, None)
                .expect_err("denied publish must return an error");
            assert!(
                matches!(err, PublishRefusal::NotPermitted),
                "call {i} within budget must be NotPermitted (ACL deny), got {err:?}"
            );
        }
        // Budget now exhausted: the gate that fires first is the call-budget check,
        // so the next call is QuotaExceeded, not NotPermitted.
        let err = data
            .do_publish_declared("out".to_string(), "payload".to_string(), None, None)
            .expect_err("over-budget publish must return an error");
        assert!(
            matches!(err, PublishRefusal::QuotaExceeded),
            "over-budget call must be QuotaExceeded (budget gate precedes ACL gate), got {err:?}"
        );
        assert!(
            data.publish_buffer.is_empty(),
            "no denied publish may ever buffer a payload"
        );
    }

    /// A malformed 0.2.0 body.
    fn malformed_body() -> GuestBody {
        GuestBody::Parts {
            content_type: Some("noslash".to_string()),
            bytes: vec![0],
        }
    }

    /// A well-formed non-text 0.2.0 body.
    fn non_text_body() -> GuestBody {
        GuestBody::Parts {
            content_type: Some("image/png".to_string()),
            bytes: vec![0x89, 0x50, 0xff],
        }
    }

    /// Both body refusals sit after the call charge and before every spending
    /// gate: each costs one call and nothing else.
    #[test]
    fn a_body_refusal_charges_the_call_and_nothing_else() {
        let mut data = make_publish_data("brenn:out", Arc::new(|_| true));
        let sink = SinkKey::Port("out".to_string());
        let refusal = data
            .do_publish(
                GuestPublishTo::port("out".to_string(), malformed_body()),
                None,
                None,
                &[],
            )
            .expect("declared");
        assert!(
            matches!(refusal, Err(PublishRefusal::InvalidBody(_))),
            "{refusal:?}"
        );
        let refusal = data
            .do_publish(
                GuestPublishTo::port("out".to_string(), non_text_body()),
                None,
                None,
                &[],
            )
            .expect("declared");
        assert_eq!(refusal, Err(PublishRefusal::TextOnlyChannel));
        assert_eq!(data.gate.calls(), 2);
        assert_eq!(data.gate.entries(), 0);
        assert_eq!(data.gate.bytes(), 0);
        assert_eq!(data.gate.sinks().get(&sink), Some(&TEST_GENEROUS_MT));
        assert!(data.publish_buffer.is_empty());
        assert_eq!(
            data.text_only_refusals,
            HashMap::from([(("out".to_string(), "brenn:out".to_string()), 1)]),
            "only the text-only refusal is counted for the operator's warn"
        );
    }

    #[test]
    fn a_non_text_body_on_a_non_text_port_is_buffered() {
        let mut data = make_publish_data("brenn:out", Arc::new(|_| true));
        let mut ports = HashMap::new();
        ports.insert(
            "out".to_string(),
            OutputPortSpec {
                non_text: true,
                ..test_out_spec("brenn:out")
            },
        );
        data.output_ports = Arc::new(ports);
        data.do_publish(
            GuestPublishTo::port("out".to_string(), non_text_body()),
            None,
            None,
            &[],
        )
        .expect("declared")
        .expect("a non-text channel takes a non-text body");
        let published = &data.publish_buffer[0].body;
        assert_eq!(published.content_type(), Some("image/png"));
        assert_eq!(published.as_bytes(), [0x89, 0x50, 0xff]);
        assert_eq!(data.gate.bytes(), 3, "the aggregate counts raw bytes");
        assert!(data.text_only_refusals.is_empty());
    }

    #[test]
    fn a_malformed_body_past_the_call_budget_is_quota_exceeded() {
        let mut data = make_publish_data("brenn:out", Arc::new(|_| true));
        for _ in 0..MAX_PUBLISH_CALLS_PER_ACTIVATION {
            data.do_publish(
                GuestPublishTo::port("out".to_string(), malformed_body()),
                None,
                None,
                &[],
            )
            .expect("declared")
            .expect_err("malformed");
        }
        let refusal = data
            .do_publish(
                GuestPublishTo::port("out".to_string(), malformed_body()),
                None,
                None,
                &[],
            )
            .expect("declared");
        assert_eq!(refusal, Err(PublishRefusal::QuotaExceeded));
    }

    #[test]
    fn an_edit_body_is_judged_after_the_index_and_charges_only_the_call() {
        let mut data = make_publish_data("brenn:out", Arc::new(|_| true));
        data.deferred_index_bounds.insert("out".to_string(), 1);
        let edit = |body| {
            Some(GuestEdit {
                body: Some(body),
                deliver_after: None,
            })
        };
        let refusal = data
            .do_defer("out".to_string(), 5, edit(malformed_body()))
            .expect("declared");
        assert_eq!(refusal, Err(DeferRefusal::OutOfRange));
        let refusal = data
            .do_defer("out".to_string(), 0, edit(malformed_body()))
            .expect("declared");
        assert!(
            matches!(refusal, Err(DeferRefusal::InvalidBody(_))),
            "{refusal:?}"
        );
        let refusal = data
            .do_defer("out".to_string(), 0, edit(non_text_body()))
            .expect("declared");
        assert_eq!(refusal, Err(DeferRefusal::TextOnlyChannel));
        assert_eq!(data.gate.calls(), 3);
        assert_eq!(data.gate.ops(), 0);
        assert_eq!(data.gate.bytes(), 0);
        assert!(data.deferred_op_buffer.is_empty());
        assert_eq!(
            data.text_only_refusals,
            HashMap::from([(("out".to_string(), "brenn:out".to_string()), 1)]),
        );
    }

    #[test]
    #[should_panic(expected = "a 0.1.0 publish drew")]
    fn a_body_refusal_has_no_0_1_spelling() {
        let _ = PublishRefusal::TextOnlyChannel.into_v0_1();
    }

    // ── per-sink publish token buckets ────────────────

    /// Helper: build a single-window activation with `envelopes.len()` total and
    /// `new_from` retained-context split.
    fn window_activation(
        port: &str,
        total: usize,
        new_from: u32,
    ) -> brenn_activation::ProcessorActivation {
        brenn_activation::ProcessorActivation {
            ports: vec![brenn_activation::ProcessorPortWindow {
                port: port.to_string(),
                envelopes: (0..total).map(|i| i.to_string()).collect(),
                new_from,
                dropped: 0,
            }],
            deferred: vec![],
            now: None,
            sync: None,
        }
    }

    /// `compute_grant_input_mt` sums `amplification × new_envelopes` over all
    /// windows, counting only new (unprocessed) envelopes.
    #[test]
    fn grant_sums_over_windows_new_envelopes_only() {
        let amp = HashMap::from([("a".to_string(), 1000u64), ("b".to_string(), 500u64)]);
        // Window a: 5 envelopes, 2 retained ⇒ 3 new ⇒ 3000. Window b: 4 envelopes,
        // all new ⇒ 4 × 500 = 2000. A pure-context window contributes 0.
        let act = brenn_activation::ProcessorActivation {
            ports: vec![
                brenn_activation::ProcessorPortWindow {
                    port: "a".to_string(),
                    envelopes: (0..5).map(|i| i.to_string()).collect(),
                    new_from: 2,
                    dropped: 0,
                },
                brenn_activation::ProcessorPortWindow {
                    port: "b".to_string(),
                    envelopes: (0..4).map(|i| i.to_string()).collect(),
                    new_from: 0,
                    dropped: 0,
                },
            ],
            deferred: vec![],
            now: None,
            sync: None,
        };
        assert_eq!(compute_grant_input_mt(&amp, &act), 3000 + 2000);
    }

    /// Attenuation is exact in millitokens: 0.1 (= 100 mt) × 1 new envelope = 100,
    /// and a zero-new (pure-context) window grants 0.
    #[test]
    fn grant_attenuation_exact_and_zero_new() {
        let amp = HashMap::from([("in".to_string(), 100u64)]);
        assert_eq!(
            compute_grant_input_mt(&amp, &window_activation("in", 1, 0)),
            100
        );
        // 3 envelopes, all retained ⇒ 0 new ⇒ 0.
        assert_eq!(
            compute_grant_input_mt(&amp, &window_activation("in", 3, 3)),
            0
        );
    }

    /// The fabricated request window of a sync-call activation grants nothing.
    /// A caller's `call` is weighed against the caller's own budget, so granting
    /// the callee for being asked is how a pair of components would mint budget
    /// by calling each other.
    #[test]
    fn a_sync_request_window_grants_no_budget() {
        let amp = HashMap::from([("a".to_string(), 1000u64)]);
        let mut act = brenn_activation::ProcessorActivation {
            ports: vec![
                brenn_activation::ProcessorPortWindow {
                    port: "a".to_string(),
                    envelopes: (0..3).map(|i| i.to_string()).collect(),
                    new_from: 0,
                    dropped: 0,
                },
                brenn_activation::ProcessorPortWindow {
                    port: "ask".to_string(),
                    envelopes: vec!["the request".to_string()],
                    new_from: 0,
                    dropped: 0,
                },
            ],
            deferred: vec![],
            now: None,
            sync: Some("ask".to_string()),
        };
        assert_eq!(
            compute_grant_input_mt(&amp, &act),
            3000,
            "the bound window's contribution alone"
        );

        // And a request window whose port *is* in the map still grants nothing:
        // the filter is on the activation's own `sync` port, not on whether an
        // amplification happens to be registered for the name.
        let amp = HashMap::from([("a".to_string(), 1000u64), ("ask".to_string(), 9000u64)]);
        assert_eq!(compute_grant_input_mt(&amp, &act), 3000);

        // Without the request the same activation is the ordinary arithmetic —
        // so the number above is the filter's doing and not an empty window's.
        act.ports.pop();
        act.sync = None;
        assert_eq!(compute_grant_input_mt(&amp, &act), 3000);
    }

    /// A window port absent from the amplification map is a host invariant
    /// violation — panic.
    #[test]
    #[should_panic(expected = "no amplification")]
    fn grant_panics_on_unknown_window_port() {
        let amp = HashMap::from([("known".to_string(), 1000u64)]);
        compute_grant_input_mt(&amp, &window_activation("unknown", 1, 0));
    }

    /// Defaults (fill 1, capacity 1, amplification 1): an N-new-envelope batch
    /// yields a budget of N+1 tokens on one port — exactly N+1 publishes succeed,
    /// the next trips `quota-exceeded` and is counted once per sink.
    #[test]
    fn per_sink_budget_allows_n_plus_one_then_rejects() {
        let n: u64 = 4;
        let grant = 1000 * n; // amplification 1.0 × N new envelopes
        let budget_mt = seed_sink_budget(0, default_budget(), grant);
        assert_eq!(budget_mt, 1000 * (n + 1));

        let mut data = make_publish_data("brenn:allowed", Arc::new(|_| true));
        data.gate = ActivationGate::new(
            1024,
            HashMap::from([(SinkKey::Port("out".to_string()), budget_mt)]),
        );

        for i in 0..(n + 1) {
            data.do_publish_declared("out".to_string(), "p".to_string(), None, None)
                .unwrap_or_else(|e| panic!("publish {i} within budget must succeed, got {e:?}"));
        }
        let err = data
            .do_publish_declared("out".to_string(), "p".to_string(), None, None)
            .expect_err("the N+2nd publish must be rejected");
        assert!(matches!(err, PublishRefusal::QuotaExceeded));
        assert_eq!(
            data.publish_suppressed_by_sink
                .get(&SinkKey::Port("out".to_string())),
            Some(&1),
            "one suppression counted for the port sink"
        );
    }

    /// Buckets are per sink: draining port A does not affect port B.
    #[test]
    fn per_sink_independence_across_ports() {
        let mut ports = HashMap::new();
        ports.insert("a".to_string(), test_out_spec("brenn:a"));
        ports.insert("b".to_string(), test_out_spec("brenn:b"));
        let mut budgets = HashMap::new();
        // Port A: exactly one token. Port B: generous.
        budgets.insert(SinkKey::Port("a".to_string()), 1000u64);
        budgets.insert(SinkKey::Port("b".to_string()), TEST_GENEROUS_MT);
        let mut data = ProcessorData {
            resource_table: ResourceTable::new(),
            granted_fuel: 0,
            limits: StoreLimitsBuilder::new().build(),
            kv_store: None,
            declared_out_ports: Arc::new(ports.keys().cloned().collect()),
            port_parameters: Arc::new(Default::default()),
            mqtt_typed_ports: Arc::new(Default::default()),
            output_ports: Arc::new(ports),
            config: Arc::new(HashMap::new()),
            slug: Arc::from("test-slug"),
            gate: ActivationGate::new(1024, budgets),
            publish_suppressed_by_sink: HashMap::new(),
            text_only_refusals: HashMap::new(),
            publish_buffer: Vec::new(),
            alerter: Arc::new(NoopAlerter),
            output_acl: Arc::new(|_| true),
            mqtt_publish: None,
            log_call_count: 0,
            alert_call_count: 0,
            tool_host: None,
            provides_host: None,
            tool_request_buffer: Vec::new(),
            tool_call_count: 0,
            complete_call_count: 0,
            deferred_op_buffer: Vec::new(),
            deferred_index_bounds: HashMap::new(),
            sync_caller: None,
            declared_call_ports: Arc::new(std::collections::BTreeSet::new()),
            calls: Arc::new(HashMap::new()),
            call_chain: Arc::new(Vec::new()),
            activation_start: Instant::now(),
            blocked: std::time::Duration::ZERO,
            epoch_budget: std::time::Duration::from_millis(
                PROCESSOR_EPOCH_TICK_MS * PROCESSOR_EPOCH_DEADLINE_TICKS,
            ),
            blob: blobs::ActivationBlobs::new(None, false),
        };
        // Drain A.
        data.do_publish_declared("a".to_string(), "p".to_string(), None, None)
            .expect("A first publish ok");
        assert!(matches!(
            data.do_publish_declared("a".to_string(), "p".to_string(), None, None),
            Err(PublishRefusal::QuotaExceeded)
        ));
        // B is unaffected.
        data.do_publish_declared("b".to_string(), "p".to_string(), None, None)
            .expect("B publishes despite A being dry");
        assert_eq!(
            data.publish_suppressed_by_sink
                .get(&SinkKey::Port("b".to_string())),
            None,
            "B has no suppression"
        );
    }

    /// begin → put → commit → begin → get round-trip.
    ///
    /// The WIT-generated Host/HostTransaction traits take Resource<T> by value.
    /// After each consuming call (put, commit) we reconstruct a borrow handle from
    /// the rep so the resource table entry remains valid for subsequent operations.
    #[test]
    fn processor_store_begin_put_commit_get() {
        let (_db, _kv, mut data) = make_processor_data();

        // begin
        let tx1 = data.begin().expect("begin must succeed");
        let rep1 = tx1.rep();
        // put (consumes tx1 handle; resource table entry persists)
        data.put(
            Resource::new_borrow(rep1),
            "ns".into(),
            b"k".to_vec(),
            b"v".to_vec(),
        )
        .expect("put must succeed");
        // commit (uses get not delete, so entry persists until drop)
        data.commit(Resource::new_borrow(rep1))
            .expect("commit must succeed");
        assert!(
            !data.kv_store.as_ref().unwrap().is_tx_active(),
            "tx_active must be false after commit"
        );
        // Explicitly drop the resource table entry (simulates guest drop after commit).
        data.drop(Resource::new_own(rep1))
            .expect("drop of committed tx must succeed");

        // begin again for the read-back
        let tx2 = data.begin().expect("second begin must succeed");
        let rep2 = tx2.rep();
        // get (consumes tx2 handle)
        let val = data
            .get(Resource::new_borrow(rep2), "ns".into(), b"k".to_vec())
            .expect("get must succeed");
        assert_eq!(val, Some(b"v".to_vec()), "committed value must be readable");
        data.commit(Resource::new_borrow(rep2))
            .expect("second commit must succeed");
        data.drop(Resource::new_own(rep2))
            .expect("drop of second tx must succeed");
    }

    /// Double-commit returns Backend error; does not panic.
    #[test]
    fn processor_store_double_commit_returns_error() {
        let (_db, _kv, mut data) = make_processor_data();
        let tx = data.begin().expect("begin must succeed");
        let rep = tx.rep();
        data.commit(Resource::new_borrow(rep))
            .expect("first commit must succeed");
        let err = data
            .commit(Resource::new_borrow(rep))
            .expect_err("second commit must return Err");
        assert!(
            matches!(err, ProcessorStoreError::Backend(_)),
            "double-commit must return Backend error, got: {err:?}"
        );
        data.drop(Resource::new_own(rep))
            .expect("drop after double-commit must succeed");
    }

    /// rollback-after-commit is a no-op (warns, does not panic).
    #[test]
    fn processor_store_rollback_after_commit_noop() {
        let (_db, _kv, mut data) = make_processor_data();
        let tx = data.begin().expect("begin must succeed");
        let rep = tx.rep();
        data.commit(Resource::new_borrow(rep))
            .expect("commit must succeed");
        // rollback after commit: should warn and return, not panic
        data.rollback(Resource::new_borrow(rep));
        assert!(
            !data.kv_store.as_ref().unwrap().is_tx_active(),
            "tx_active must remain false"
        );
        data.drop(Resource::new_own(rep))
            .expect("drop after rollback-after-commit must succeed");
    }

    /// Dropped transaction (without commit/rollback) triggers cleanup_leaked_tx correctly.
    ///
    /// Simulates the correctness-1 scenario: guest traps mid-transaction, leaving
    /// tx_active set. cleanup_leaked_tx must roll back and clear the flag so the
    /// next begin succeeds.
    #[test]
    fn processor_store_cleanup_leaked_tx_allows_next_begin() {
        let (_db, _kv, mut data) = make_processor_data();

        // Simulate a guest trap mid-transaction: begin without commit/rollback,
        // then invoke cleanup_leaked_tx as ProcessorComponent::handle does.
        let _tx = data.begin().expect("begin must succeed");
        assert!(
            data.kv_store.as_ref().unwrap().is_tx_active(),
            "tx_active must be set after begin"
        );

        // Simulate the trap path: cleanup_leaked_tx clears the leaked transaction.
        ProcessorComponent::cleanup_leaked_tx(&mut data);
        assert!(
            !data.kv_store.as_ref().unwrap().is_tx_active(),
            "tx_active must be cleared after cleanup"
        );

        // The store must now accept a fresh begin.
        let tx2 = data.begin().expect("begin after cleanup must succeed");
        data.commit(tx2).expect("commit after cleanup must succeed");
    }

    /// Nested begin returns Backend error, does not clear the first transaction.
    #[test]
    fn processor_store_nested_begin_returns_error() {
        let (_db, _kv, mut data) = make_processor_data();
        let tx1 = data.begin().expect("first begin must succeed");
        let rep1 = tx1.rep();
        let err = data.begin().expect_err("nested begin must return Err");
        assert!(
            matches!(err, ProcessorStoreError::Backend(_)),
            "nested begin must return Backend error"
        );
        // First transaction must still be active.
        assert!(
            data.kv_store.as_ref().unwrap().is_tx_active(),
            "tx_active must still be set after nested-begin error"
        );
        // Must be able to rollback the first transaction cleanly.
        data.rollback(Resource::new_borrow(rep1));
        assert!(
            !data.kv_store.as_ref().unwrap().is_tx_active(),
            "tx_active must be false after rollback"
        );
        data.drop(Resource::new_own(rep1))
            .expect("drop after rollback must succeed");
    }

    /// Attachments named by handles this test never resolves: every refusal
    /// below is reached before a hold would be taken.
    fn unresolved(names: &[&str]) -> Vec<(String, Resource<blobs::BlobHandle>)> {
        names
            .iter()
            .enumerate()
            .map(|(i, n)| ((*n).to_string(), Resource::new_borrow(i as u32)))
            .collect()
    }

    fn publish_with(
        data: &mut ProcessorData,
        port: &str,
        body: GuestBody,
        attachments: &[(String, Resource<blobs::BlobHandle>)],
    ) -> Result<(), PublishRefusal> {
        data.do_publish(
            GuestPublishTo::port(port.to_string(), body),
            None,
            None,
            attachments,
        )
        .expect("declared")
        .map(drop)
    }

    #[test]
    fn attachment_refusals_come_in_the_stated_order_and_charge_only_the_call() {
        let mut data = make_publish_data("brenn:out", Arc::new(|_| true));
        let text = || GuestBody::Text("x".to_string());
        let names: Vec<String> = (0..=brenn_envelope::MAX_ATTACHMENTS_PER_MESSAGE)
            .map(|i| format!("a{i}"))
            .collect();
        let many: Vec<&str> = names.iter().map(String::as_str).collect();

        // The body is judged before the attachments.
        assert!(matches!(
            publish_with(
                &mut data,
                "out",
                malformed_body(),
                &unresolved(&["bad name"])
            ),
            Err(PublishRefusal::InvalidBody(_))
        ));
        assert_eq!(
            publish_with(&mut data, "out", text(), &unresolved(&many)),
            Err(PublishRefusal::TooManyAttachments)
        );
        // Too many is answered before a bad name among them.
        let mut bad_and_many = many.clone();
        bad_and_many[0] = "-x";
        assert_eq!(
            publish_with(&mut data, "out", text(), &unresolved(&bad_and_many)),
            Err(PublishRefusal::TooManyAttachments)
        );
        assert!(matches!(
            publish_with(&mut data, "out", text(), &unresolved(&["ok", "-x"])),
            Err(PublishRefusal::InvalidAttachmentName(why)) if why.contains("index 0")
        ));
        assert_eq!(
            publish_with(&mut data, "out", text(), &unresolved(&["a", "b", "a"])),
            Err(PublishRefusal::DuplicateAttachmentName("a".to_string()))
        );
        assert_eq!(data.gate.calls(), 5);
        assert_eq!(data.gate.entries(), 0);
        assert_eq!(data.gate.bytes(), 0);
        assert!(data.publish_buffer.is_empty());
    }

    #[test]
    fn an_unwired_port_judges_the_attachments_too() {
        let mut data = make_publish_data("brenn:out", Arc::new(|_| true));
        assert_eq!(
            publish_with(
                &mut data,
                UNWIRED_PORT,
                GuestBody::Text("x".to_string()),
                &unresolved(&["a", "a"])
            ),
            Err(PublishRefusal::DuplicateAttachmentName("a".to_string()))
        );
        assert_eq!(data.gate.entries(), 0);
    }

    #[test]
    fn a_blobs_publish_without_ports_is_not_permitted_and_charges_the_call() {
        use processor_v0_3_bindings::brenn::processor0_3_0::blobs::{
            Host as BlobsHost, PublishError, PublishOptions,
        };
        let mut data = make_publish_data("brenn:out", Arc::new(|_| true));
        let body = || bus_v0_2::Body {
            content_type: None,
            bytes: b"x".to_vec(),
        };
        let options = || PublishOptions {
            urgency: None,
            deliver_after: None,
        };
        let refused =
            BlobsHost::publish(&mut data, "out".to_string(), body(), Vec::new(), options())
                .expect("no trap");
        assert!(matches!(
            refused,
            Err(PublishError::Plain(ports_v0_2::PublishError::NotPermitted))
        ));
        assert_eq!(data.gate.calls(), 1);
        assert!(data.publish_buffer.is_empty());

        // Each refused call is charged, so a loop reaches the shared ceiling.
        for _ in 1..MAX_PUBLISH_CALLS_PER_ACTIVATION {
            let refused =
                BlobsHost::publish(&mut data, "out".to_string(), body(), Vec::new(), options())
                    .expect("no trap");
            assert!(matches!(
                refused,
                Err(PublishError::Plain(ports_v0_2::PublishError::NotPermitted))
            ));
        }
        assert_eq!(data.gate.calls(), MAX_PUBLISH_CALLS_PER_ACTIVATION);
        let refused =
            BlobsHost::publish(&mut data, "out".to_string(), body(), Vec::new(), options())
                .expect("no trap");
        assert!(matches!(
            refused,
            Err(PublishError::Plain(ports_v0_2::PublishError::QuotaExceeded))
        ));
        assert!(data.publish_buffer.is_empty());

        // With `ports`, an empty list behaves as `ports.publish`.
        let mut data = make_publish_data("brenn:out", Arc::new(|_| true));
        data.blob = blobs::ActivationBlobs::new(None, true);
        BlobsHost::publish(&mut data, "out".to_string(), body(), Vec::new(), options())
            .expect("no trap")
            .expect("published");
        assert_eq!(data.publish_buffer.len(), 1);
        assert!(data.publish_buffer[0].attachments.is_empty());
    }

    #[test]
    #[traced_test]
    fn store_refusals_are_counted_and_the_first_storage_failure_logged() {
        use brenn_messaging_store::blob::BlobError;
        let mut data = make_publish_data("brenn:out", Arc::new(|_| true));
        for _ in 0..3 {
            data.note_store_error("write", &BlobError::Io(std::io::Error::other("disk full")));
        }
        data.note_store_error("create", &BlobError::BudgetExhausted { budget: 1 });
        data.note_store_error("write", &BlobError::TooFragmented);
        assert_eq!(
            data.blob.store_refusals,
            std::collections::BTreeMap::from([
                (blobs::StoreRefusal::BudgetExhausted, 1),
                (blobs::StoreRefusal::StorageFailed, 3),
            ])
        );
        logs_assert(|lines: &[&str]| {
            let n = lines
                .iter()
                .filter(|l| l.contains("wasm blobs: storage failed"))
                .count();
            if n == 1 {
                Ok(())
            } else {
                Err(format!("expected one storage-failed line, got {n}"))
            }
        });
    }

    /// Interleaved `ports` and `blobs` publishes land in one buffer, in call
    /// order.
    #[test]
    fn ports_and_blobs_publishes_share_one_buffer_in_call_order() {
        use processor_v0_3_bindings::brenn::processor0_3_0::blobs::{
            Host as BlobsHost, PublishOptions,
        };
        let mut data = make_publish_data("brenn:out", Arc::new(|_| true));
        data.blob = blobs::ActivationBlobs::new(None, true);
        let body = |t: &str| bus_v0_2::Body {
            content_type: None,
            bytes: t.as_bytes().to_vec(),
        };
        ports_v0_2::Host::publish(&mut data, "out".to_string(), body("1"))
            .unwrap()
            .unwrap();
        BlobsHost::publish(
            &mut data,
            "out".to_string(),
            body("2"),
            Vec::new(),
            PublishOptions {
                urgency: Some(processor_v0_3_bindings::brenn::processor0_3_0::blobs::Urgency::High),
                deliver_after: Some(7),
            },
        )
        .unwrap()
        .unwrap();
        ports_v0_2::Host::publish_deferred(&mut data, "out".to_string(), body("3"), 9)
            .unwrap()
            .unwrap();
        let got: Vec<(&[u8], ProcessorUrgency, Option<u64>)> = data
            .publish_buffer
            .iter()
            .map(|p| (p.body.as_bytes(), p.urgency, p.deliver_after))
            .collect();
        assert_eq!(
            got,
            [
                (&b"1"[..], ProcessorUrgency::Normal, None),
                (&b"2"[..], ProcessorUrgency::High, Some(7)),
                (&b"3"[..], ProcessorUrgency::Normal, Some(9)),
            ]
        );
    }
}

// ── calls::Host unit tests ────────────────────────────────────────────────────
//
// Direct trait-impl tests for `do_call` on ProcessorData: the host's three
// dispositions for a named port (trap, `unwired`, reach the peer), the budget it
// shares with publishes, and the `SyncAnswer` → `call-error` mapping.

#[cfg(test)]
mod activation_fuel_tests {
    use super::*;
    use brenn_envelope::addressing::TOOL_REQUEST_INPUT_PORT;
    use brenn_envelope::testutils::fixture_envelope;
    use brenn_envelope::{AttachmentName, Attachments, BlobId, BlobRef};
    use std::collections::BTreeMap;
    use std::sync::Mutex;

    const STANDARD: FuelFigures = FuelFigures::STANDARD;

    /// The fuel each one-byte fixture body adds.
    const ONE_BODY: u64 = PROCESSOR_FUEL_PER_BODY_BYTE;

    fn blob(id: &str, size: u64) -> BlobRef {
        BlobRef {
            id: BlobId::new(id.to_string()),
            size,
            content_type: "application/octet-stream".to_string(),
        }
    }

    /// An envelope with a one-byte body carrying one attachment per entry of
    /// `sizes`.
    fn carrying(id: &str, sizes: &[u64]) -> Arc<MessageEnvelope> {
        let mut envelope = fixture_envelope("ephemeral:in", id, MessageBody::text("x"));
        let map: BTreeMap<AttachmentName, BlobRef> = sizes
            .iter()
            .enumerate()
            .map(|(i, &size)| {
                let name = AttachmentName::new(format!("a{i}")).expect("fixture name");
                (name, blob(&format!("blob-{id}-{i}"), size))
            })
            .collect();
        envelope.attachments = Attachments::from_map(map);
        Arc::new(envelope)
    }

    /// An envelope whose body is `body`.
    fn with_body(id: &str, body: &str) -> Arc<MessageEnvelope> {
        Arc::new(fixture_envelope(
            "ephemeral:in",
            id,
            MessageBody::text(body),
        ))
    }

    fn window(port: &str, envelopes: Vec<Arc<MessageEnvelope>>, new_from: u32) -> HostPortWindow {
        HostPortWindow {
            port: port.to_string(),
            envelopes,
            new_from,
            dropped: 0,
        }
    }

    fn on_ports(ports: Vec<HostPortWindow>) -> HostActivation {
        HostActivation {
            ports,
            deferred: Vec::new(),
            now: None,
            sync: None,
        }
    }

    fn activation(ports: Vec<(Vec<Arc<MessageEnvelope>>, u32)>) -> HostActivation {
        on_ports(
            ports
                .into_iter()
                .enumerate()
                .map(|(i, (envelopes, new_from))| window(&format!("in{i}"), envelopes, new_from))
                .collect(),
        )
    }

    fn load(body_bytes: u64, attachments: Vec<BlobRef>) -> PendingLoad {
        PendingLoad {
            body_bytes,
            attachments,
        }
    }

    #[test]
    fn only_new_messages_attachments_count() {
        // Port 0: one context message (1,000 bytes) then two new ones.
        // Port 1: a pure-context window.
        let a = activation(vec![
            (
                vec![
                    carrying("c", &[1_000]),
                    carrying("n1", &[10, 20]),
                    carrying("n2", &[]),
                ],
                1,
            ),
            (vec![carrying("c2", &[5_000])], 1),
        ]);
        assert_eq!(attachment_bytes(&a, &[]), 30);
    }

    #[test]
    fn a_component_granted_blobs_gains_fuel_per_new_attachment_byte() {
        let base = processor_fuel(&STANDARD, 3, 0, 0, None);
        assert_eq!(base, PROCESSOR_FUEL_MINIMUM);
        assert_eq!(processor_fuel(&STANDARD, 3, 0, 0, Some(0)), base);
        assert_eq!(
            processor_fuel(&STANDARD, 3, 0, 0, Some(1_000_000)),
            base + 1_000_000 * PROCESSOR_FUEL_PER_ATTACHMENT_BYTE
        );
        // The envelope rule above its floor is kept and added to.
        assert_eq!(
            processor_fuel(&STANDARD, 10, 0, 0, Some(1)),
            10 * PROCESSOR_FUEL_PER_ENVELOPE + PROCESSOR_FUEL_PER_ATTACHMENT_BYTE
        );
    }

    #[test]
    fn attachment_fuel_is_capped() {
        let base = processor_fuel(&STANDARD, 1, 0, 0, None);
        let at_cap = PROCESSOR_MAX_BLOB_BYTES_WRITTEN_PER_ACTIVATION;
        let most = 17_179_869_184;
        assert_eq!(
            processor_fuel(&STANDARD, 1, 0, 0, Some(at_cap)),
            base + most
        );
        assert_eq!(
            processor_fuel(&STANDARD, 1, 0, 0, Some(at_cap + 1)),
            base + most
        );
        assert_eq!(
            processor_fuel(&STANDARD, 1, 0, 0, Some(u64::MAX)),
            base + most
        );
    }

    #[test]
    fn the_grant_decides_and_context_adds_nothing() {
        // One new one-byte body in each case below.
        let a = activation(vec![(
            vec![carrying("c", &[4_000_000]), carrying("n", &[1_000_000])],
            1,
        )]);
        assert_eq!(
            activation_fuel(&STANDARD, &a, false, None),
            PROCESSOR_FUEL_MINIMUM + ONE_BODY
        );
        assert_eq!(
            activation_fuel(&STANDARD, &a, true, None),
            PROCESSOR_FUEL_MINIMUM + ONE_BODY + 1_000_000 * PROCESSOR_FUEL_PER_ATTACHMENT_BYTE
        );
        let context_only = activation(vec![(vec![carrying("c", &[4_000_000])], 1)]);
        assert_eq!(
            activation_fuel(&STANDARD, &context_only, true, None),
            PROCESSOR_FUEL_MINIMUM
        );
    }

    #[test]
    fn new_bodies_count_on_every_port_and_context_adds_nothing() {
        let a = activation(vec![
            (
                vec![
                    with_body("c", &"c".repeat(1_000)),
                    with_body("n1", &"a".repeat(300)),
                    with_body("n2", "é"),
                ],
                1,
            ),
            (
                vec![with_body("c2", &"c".repeat(5_000)), with_body("n3", "abc")],
                1,
            ),
            (vec![with_body("c3", &"c".repeat(7_000))], 1),
        ]);
        // "é" is two bytes of body.
        assert_eq!(new_body_bytes(&a), 300 + 2 + 3);
        // Six envelopes put the envelope term above its floor.
        let expected = 6 * PROCESSOR_FUEL_PER_ENVELOPE + 305 * PROCESSOR_FUEL_PER_BODY_BYTE;
        assert_eq!(activation_fuel(&STANDARD, &a, false, None), expected);
        assert_eq!(activation_fuel(&STANDARD, &a, true, None), expected);
    }

    #[test]
    fn a_window_whose_new_from_passes_its_length_weighs_nothing_new() {
        let a = activation(vec![(vec![carrying("only", &[1_000])], 2)]);
        assert_eq!(new_body_bytes(&a), 0);
        assert_eq!(
            activation_fuel(&STANDARD, &a, true, None),
            PROCESSOR_FUEL_MINIMUM
        );
        assert!(new_request_bodies(&a).is_empty());
    }

    #[test]
    fn body_fuel_is_capped_over_new_and_pending_together_and_saturates() {
        let base = processor_fuel(&STANDARD, 1, 0, 0, None);
        let at_cap = PROCESSOR_MAX_MEMORY_BYTES as u64;
        let most = 4_294_967_296;
        assert_eq!(processor_fuel(&STANDARD, 1, at_cap, 0, None), base + most);
        assert_eq!(
            processor_fuel(&STANDARD, 1, at_cap - 10, 10, None),
            base + most
        );
        assert_eq!(processor_fuel(&STANDARD, 1, at_cap, 1, None), base + most);
        assert_eq!(
            processor_fuel(&STANDARD, 1, 0, at_cap + 1, None),
            base + most
        );
        assert_eq!(
            processor_fuel(&STANDARD, 1, u64::MAX, u64::MAX, None),
            base + most
        );
        // Every term at its cap, and an envelope count no product can hold.
        assert_eq!(
            processor_fuel(&STANDARD, usize::MAX, u64::MAX, u64::MAX, Some(u64::MAX)),
            u64::MAX
        );
    }

    #[test]
    fn pending_bodies_add_at_the_body_rate_with_and_without_blobs() {
        let a = activation(vec![(vec![carrying("n", &[])], 0)]);
        let pending = load(1_000, Vec::new());
        let expected = PROCESSOR_FUEL_MINIMUM + ONE_BODY + 1_000 * PROCESSOR_FUEL_PER_BODY_BYTE;
        assert_eq!(
            activation_fuel(&STANDARD, &a, false, Some(&pending)),
            expected
        );
        assert_eq!(
            activation_fuel(&STANDARD, &a, true, Some(&pending)),
            expected
        );
        // Without the `provides` seam there is no load and nothing is granted.
        assert_eq!(
            activation_fuel(&STANDARD, &a, false, None),
            PROCESSOR_FUEL_MINIMUM + ONE_BODY
        );
    }

    #[test]
    fn pending_attachments_add_per_request_and_only_with_blobs() {
        // A new message carries `blob-n-0` (100 bytes) twice over two names
        // and `blob-n-1` (10 bytes). Requests not handed new hold `blob-n-0`
        // and two blobs of their own pending.
        let mut envelope = fixture_envelope("ephemeral:in", "n", MessageBody::text("x"));
        envelope.attachments = Attachments::from_map(BTreeMap::from([
            (
                AttachmentName::new("a").expect("fixture name"),
                blob("blob-n-0", 100),
            ),
            (
                AttachmentName::new("b").expect("fixture name"),
                blob("blob-n-0", 100),
            ),
            (
                AttachmentName::new("c").expect("fixture name"),
                blob("blob-n-1", 10),
            ),
        ]));
        let a = activation(vec![(vec![Arc::new(envelope)], 0)]);
        let pending = load(
            0,
            vec![
                blob("blob-n-0", 100),
                blob("pending-0", 2_000),
                blob("pending-1", 30_000),
            ],
        );
        // The new message's attachments count as given, duplicates and all,
        // and another request's hold on `blob-n-0` counts again: each
        // request may work through it.
        assert_eq!(
            attachment_bytes(&a, &pending.attachments),
            210 + 100 + 32_000
        );
        assert_eq!(
            activation_fuel(&STANDARD, &a, true, Some(&pending)),
            PROCESSOR_FUEL_MINIMUM + ONE_BODY + 32_310 * PROCESSOR_FUEL_PER_ATTACHMENT_BYTE
        );
        assert_eq!(
            activation_fuel(&STANDARD, &a, false, Some(&pending)),
            PROCESSOR_FUEL_MINIMUM + ONE_BODY
        );
    }

    #[test]
    fn pending_and_new_attachments_together_stop_at_the_cap() {
        let at_cap = PROCESSOR_MAX_BLOB_BYTES_WRITTEN_PER_ACTIVATION;
        let a = activation(vec![(vec![carrying("n", &[at_cap / 2])], 0)]);
        let pending = load(0, vec![blob("p", at_cap / 2 + 1), blob("q", u64::MAX)]);
        assert_eq!(
            activation_fuel(&STANDARD, &a, true, Some(&pending)),
            PROCESSOR_FUEL_MINIMUM + ONE_BODY + at_cap * PROCESSOR_FUEL_PER_ATTACHMENT_BYTE
        );
    }

    /// A seam that records the bodies it is asked about and answers a fixed
    /// load.
    struct LoadSeam {
        asked: Mutex<Vec<String>>,
    }

    impl ProvidesHost for LoadSeam {
        fn complete(
            &self,
            _id: &str,
            _outcome_json: &str,
            _attachments: HeldAttachments,
        ) -> Result<(), ProvidesCallError> {
            unreachable!("the grant completes nothing")
        }

        fn queue_async_for(
            &self,
            _serving: &str,
            _tool: &str,
            _args_json: &str,
            _call_id: &str,
            _with_attachments: bool,
        ) -> Result<QueuedToolRequest, ToolCallError> {
            unreachable!("the grant calls nothing")
        }

        fn request_attachment(
            &self,
            _id: &str,
            _name: &str,
        ) -> Result<BlobHold, RequestAttachmentRefusal> {
            unreachable!("the grant opens nothing")
        }

        fn is_pending(&self, _id: &str) -> bool {
            unreachable!("the grant asks after no id")
        }

        fn pending_load(&self, new_requests: &[&MessageBody]) -> PendingLoad {
            self.asked.lock().unwrap().extend(
                new_requests
                    .iter()
                    .map(|body| body.as_text().expect("fixture bodies are text").to_string()),
            );
            load(7, Vec::new())
        }
    }

    #[test]
    fn the_seam_is_handed_the_new_request_bodies_only() {
        let a = on_ports(vec![
            window(
                TOOL_REQUEST_INPUT_PORT,
                vec![
                    with_body("c", "request-context"),
                    with_body("n1", "request-1"),
                    with_body("n2", "request-2"),
                ],
                1,
            ),
            window("tool-results", vec![with_body("r", "result")], 0),
            window("in", vec![with_body("m", "message")], 0),
        ]);
        let seam = LoadSeam {
            asked: Mutex::new(Vec::new()),
        };
        // Five envelopes leave the envelope term at its floor. The new bodies
        // are "request-1", "request-2", "result" and "message", 31 bytes.
        let without_seam = PROCESSOR_FUEL_MINIMUM + 31 * PROCESSOR_FUEL_PER_BODY_BYTE;
        assert_eq!(seam_fuel(&STANDARD, &a, false, None), without_seam);
        assert!(seam.asked.lock().unwrap().is_empty());
        assert_eq!(
            seam_fuel(&STANDARD, &a, false, Some(&seam)),
            without_seam + 7 * PROCESSOR_FUEL_PER_BODY_BYTE,
            "the seam's pending body bytes reach the grant"
        );
        assert_eq!(
            *seam.asked.lock().unwrap(),
            vec!["request-1".to_string(), "request-2".to_string()]
        );
    }

    #[test]
    fn a_fuel_share_rounds_down_and_saturates() {
        assert_eq!(fuel_share(28_000, 1, 1), 28_000);
        assert_eq!(fuel_share(28_000, 19, 28), 19_000);
        assert_eq!(fuel_share(27, 19, 28), 18);
        assert_eq!(fuel_share(28_000, 28, 19), 41_263);
        assert_eq!(fuel_share(u64::MAX, 19, 28), 12_517_433_478_588_624_310);
        assert_eq!(fuel_share(u64::MAX, 2, 1), u64::MAX);
    }

    #[test]
    #[should_panic(expected = "nonzero denominator")]
    fn a_fuel_share_over_zero_panics() {
        fuel_share(1, 1, 0);
    }

    #[test]
    fn each_raised_figure_changes_only_its_own_term() {
        // One envelope leaves the envelope term at the floor; ten pass it.
        let grant = |figures: &FuelFigures, envelopes| {
            processor_fuel(figures, envelopes, 1_000, 500, Some(2_000))
        };
        let floor = grant(&STANDARD, 1);
        let enveloped = grant(&STANDARD, 10);
        assert_eq!(floor, 50_000_000 + 1_500 * 256 + 2_000 * 256);
        assert_eq!(enveloped, 100_000_000 + 1_500 * 256 + 2_000 * 256);

        let minimum = FuelFigures {
            minimum: 80_000_000,
            ..STANDARD
        };
        assert_eq!(grant(&minimum, 1), floor + 30_000_000);
        assert_eq!(grant(&minimum, 10), enveloped);

        let per_envelope = FuelFigures {
            per_envelope: 12_000_000,
            ..STANDARD
        };
        assert_eq!(grant(&per_envelope, 1), floor);
        assert_eq!(grant(&per_envelope, 10), enveloped + 20_000_000);

        let per_body_byte = FuelFigures {
            per_body_byte: 640,
            ..STANDARD
        };
        assert_eq!(grant(&per_body_byte, 1), floor + 1_500 * 384);

        let per_attachment_byte = FuelFigures {
            per_attachment_byte: 640,
            ..STANDARD
        };
        assert_eq!(grant(&per_attachment_byte, 1), floor + 2_000 * 384);
        assert_eq!(
            processor_fuel(&per_attachment_byte, 1, 0, 0, None),
            PROCESSOR_FUEL_MINIMUM,
            "a component without `blobs` gains nothing by the rate"
        );
    }

    #[test]
    fn the_byte_caps_hold_at_a_raised_rate_and_a_huge_figure_saturates() {
        let raised = FuelFigures {
            per_body_byte: 1_000,
            per_attachment_byte: 2_000,
            ..STANDARD
        };
        let body_cap = 16 * 1024 * 1024;
        let attachment_cap = 64 * 1024 * 1024;
        let at_caps = 50_000_000 + body_cap * 1_000 + attachment_cap * 2_000;
        assert_eq!(
            processor_fuel(&raised, 1, body_cap, 0, Some(attachment_cap)),
            at_caps
        );
        assert_eq!(
            processor_fuel(&raised, 1, body_cap, 1, Some(attachment_cap + 1)),
            at_caps
        );
        let huge = FuelFigures {
            minimum: u64::MAX,
            per_envelope: u64::MAX,
            per_body_byte: u64::MAX,
            per_attachment_byte: u64::MAX,
        };
        assert_eq!(processor_fuel(&huge, 2, 2, 0, Some(2)), u64::MAX);
    }
}

#[cfg(test)]
mod epoch_extension_tests {
    use std::time::Duration;

    use super::{PROCESSOR_EPOCH_TICK_MS, epoch_extension};

    /// The `Continue` arm is what gives a caller back the time it spent stopped
    /// inside `calls.call`. An arm that never converges is an activation with no
    /// time bound at all — a runaway component holding a blocking thread, which
    /// the pacer does not cover because it delays and does not kill.
    #[test]
    fn an_activation_under_its_budget_is_extended_by_what_is_left() {
        let budget = Duration::from_millis(PROCESSOR_EPOCH_TICK_MS * 10);
        assert_eq!(
            epoch_extension(Duration::ZERO, budget),
            Some(10),
            "nothing spent is the whole budget"
        );
        assert_eq!(
            epoch_extension(Duration::from_millis(PROCESSOR_EPOCH_TICK_MS * 4), budget),
            Some(6)
        );
    }

    /// Rounded up, and never to zero: a zero-tick extension re-enters the
    /// callback without the guest having made progress, which is a spin.
    #[test]
    fn a_remainder_under_one_tick_is_still_one_tick() {
        let budget = Duration::from_millis(PROCESSOR_EPOCH_TICK_MS * 2);
        let own = Duration::from_millis(PROCESSOR_EPOCH_TICK_MS * 2 - 1);
        assert_eq!(epoch_extension(own, budget), Some(1));
    }

    #[test]
    fn a_spent_budget_is_no_extension() {
        let budget = Duration::from_millis(PROCESSOR_EPOCH_TICK_MS * 3);
        assert_eq!(epoch_extension(budget, budget), None, "exactly spent");
        assert_eq!(
            epoch_extension(budget + Duration::from_millis(1), budget),
            None,
            "overspent: the subtraction must not wrap into a fresh budget"
        );
    }
}

#[cfg(test)]
mod processor_calls_host_tests {
    use std::collections::{BTreeSet, HashMap};
    use std::sync::{Arc, Mutex};

    use brenn_activation::sync::{SyncAnswer, SyncRefusal};

    use super::*;

    /// No-op alerter: nothing here exercises the alert path.
    struct NoopAlerter;
    impl ProcessorAlerter for NoopAlerter {
        fn alert(&self, _severity: GuestAlertSeverity, _title: &str, _body: &str) {}
    }

    /// The declared, wired call port every test here reaches through.
    const WIRED: &str = "lookup";
    /// A declared call port the document left unbound.
    const UNBOUND: &str = "orphan";

    /// What the seam was asked, so a test can assert the host passed the target
    /// and the chain through unchanged.
    type Seen = Arc<Mutex<Vec<(String, String, MessageBody, Vec<String>)>>>;

    /// The `call-error` variant as a stable word, so a test can compare two
    /// without the bindgen type carrying an `Eq` it does not need in production.
    fn word(answer: &Result<Option<MessageBody>, CallRefusal>) -> String {
        match answer {
            Ok(None) => "ok".to_string(),
            Ok(Some(reply)) => format!("ok:{}", reply.as_text().expect("a text reply")),
            Err(CallRefusal::Unwired) => "unwired".to_string(),
            Err(CallRefusal::Refused) => "refused".to_string(),
            Err(CallRefusal::Failed) => "failed".to_string(),
            Err(CallRefusal::InvalidPayload(m)) => format!("invalid-payload:{m}"),
            Err(CallRefusal::InvalidBody(m)) => format!("invalid-body:{m}"),
            Err(CallRefusal::TextOnlyPeer) => "text-only-peer".to_string(),
            Err(CallRefusal::QuotaExceeded) => "quota-exceeded".to_string(),
        }
    }

    /// A 0.1.0 call: untyped text.
    fn text(body: impl Into<String>) -> GuestBody {
        GuestBody::Text(body.into())
    }

    /// A `ProcessorData` with one wired call port and one unbound declared one,
    /// over a caller that answers `answer` and records what it was asked.
    fn make_call_data(answer: SyncAnswer) -> (ProcessorData, Seen) {
        let seen: Seen = Arc::new(Mutex::new(Vec::new()));
        let recorded = Arc::clone(&seen);
        let caller: SyncCallerFn =
            Arc::new(move |slug: &str, port: &str, body, chain: &[String]| {
                recorded.lock().unwrap().push((
                    slug.to_string(),
                    port.to_string(),
                    body,
                    chain.to_vec(),
                ));
                answer.clone()
            });
        let mut calls = HashMap::new();
        calls.insert(
            WIRED.to_string(),
            ProcessorCallTarget {
                target_slug: "geo".to_string(),
                target_port: "resolve".to_string(),
            },
        );
        let declared: BTreeSet<String> = [WIRED.to_string(), UNBOUND.to_string()].into();
        let data = ProcessorData {
            resource_table: ResourceTable::new(),
            granted_fuel: 0,
            limits: StoreLimitsBuilder::new().build(),
            kv_store: None,
            output_ports: Arc::new(HashMap::new()),
            declared_out_ports: Arc::new(BTreeSet::new()),
            port_parameters: Arc::new(Default::default()),
            mqtt_typed_ports: Arc::new(Default::default()),
            config: Arc::new(HashMap::new()),
            slug: Arc::from("menu"),
            gate: ActivationGate::new(1024, HashMap::new()),
            publish_suppressed_by_sink: HashMap::new(),
            text_only_refusals: HashMap::new(),
            publish_buffer: Vec::new(),
            alerter: Arc::new(NoopAlerter),
            output_acl: Arc::new(|_| true),
            mqtt_publish: None,
            log_call_count: 0,
            alert_call_count: 0,
            tool_host: None,
            provides_host: None,
            tool_request_buffer: Vec::new(),
            tool_call_count: 0,
            complete_call_count: 0,
            deferred_op_buffer: Vec::new(),
            deferred_index_bounds: HashMap::new(),
            sync_caller: Some(caller),
            declared_call_ports: Arc::new(declared),
            calls: Arc::new(calls),
            call_chain: Arc::new(vec!["menu".to_string()]),
            activation_start: Instant::now(),
            blocked: std::time::Duration::ZERO,
            epoch_budget: std::time::Duration::from_millis(
                PROCESSOR_EPOCH_TICK_MS * PROCESSOR_EPOCH_DEADLINE_TICKS,
            ),
            blob: blobs::ActivationBlobs::new(None, false),
        };
        (data, seen)
    }

    #[test]
    fn a_port_the_specification_does_not_declare_traps_the_activation() {
        let (mut data, seen) = make_call_data(SyncAnswer::Ok(None));
        let err = data
            .do_call("stranger".to_string(), text("{}".to_string()))
            .expect_err("an undeclared call port ends the activation");
        assert!(err.to_string().contains("stranger"), "{err}");
        assert!(
            seen.lock().unwrap().is_empty(),
            "the peer must not be asked"
        );
    }

    #[test]
    fn a_declared_port_the_document_left_unbound_answers_unwired() {
        let (mut data, seen) = make_call_data(SyncAnswer::Ok(None));
        let answer = data
            .do_call(UNBOUND.to_string(), text("{}".to_string()))
            .unwrap();
        assert_eq!(word(&answer), "unwired");
        assert!(
            seen.lock().unwrap().is_empty(),
            "the peer must not be asked"
        );
    }

    #[test]
    fn a_wired_port_reaches_its_peer_with_the_chain_this_activation_carries() {
        let (mut data, seen) = make_call_data(SyncAnswer::Ok(Some(MessageBody::text("42"))));
        let answer = data
            .do_call(WIRED.to_string(), text("{\"q\":1}".to_string()))
            .unwrap();
        assert_eq!(word(&answer), "ok:42");
        assert_eq!(
            seen.lock().unwrap().as_slice(),
            [(
                "geo".to_string(),
                "resolve".to_string(),
                MessageBody::text("{\"q\":1}"),
                vec!["menu".to_string()],
            )]
        );
    }

    #[test]
    fn a_peer_that_answered_nothing_is_an_ok_with_no_reply() {
        let (mut data, _) = make_call_data(SyncAnswer::Ok(None));
        assert_eq!(
            word(
                &data
                    .do_call(WIRED.to_string(), text(String::new()))
                    .unwrap()
            ),
            "ok"
        );
    }

    #[test]
    fn an_erring_or_trapping_peer_is_failed_and_a_refusal_is_refused() {
        for (answer, expected) in [
            (SyncAnswer::Err("boom".to_string()), "failed"),
            (SyncAnswer::Trap, "failed"),
            (SyncAnswer::Refused(SyncRefusal::Unregistered), "refused"),
            (SyncAnswer::Refused(SyncRefusal::Failed), "refused"),
            (SyncAnswer::Refused(SyncRefusal::Unwired), "refused"),
            (SyncAnswer::Refused(SyncRefusal::Unmounted), "refused"),
        ] {
            let (mut data, _) = make_call_data(answer.clone());
            assert_eq!(
                word(
                    &data
                        .do_call(WIRED.to_string(), text(String::new()))
                        .unwrap()
                ),
                expected,
                "{answer:?}"
            );
        }
    }

    #[test]
    #[should_panic(expected = "acyclicity check was bypassed")]
    fn a_re_entrant_refusal_reaching_the_mapping_is_a_host_panic() {
        let (mut data, _) = make_call_data(SyncAnswer::Refused(SyncRefusal::ReEntrant));
        let _ = data.do_call(WIRED.to_string(), text(String::new()));
    }

    /// The wait is charged to `blocked`, which is the whole of what keeps a
    /// caller from spending its epoch budget on a peer's queue position, pacing
    /// delay and run. Without this the outermost caller of a slow chain traps
    /// for somebody else's work.
    #[test]
    fn the_wait_for_a_slow_peer_is_charged_to_the_activations_blocked_time() {
        let seen: Seen = Arc::new(Mutex::new(Vec::new()));
        let recorded = Arc::clone(&seen);
        let caller: SyncCallerFn =
            Arc::new(move |slug: &str, port: &str, body, chain: &[String]| {
                std::thread::sleep(std::time::Duration::from_millis(60));
                recorded.lock().unwrap().push((
                    slug.to_string(),
                    port.to_string(),
                    body,
                    chain.to_vec(),
                ));
                SyncAnswer::Ok(None)
            });
        let (mut data, _) = make_call_data(SyncAnswer::Ok(None));
        data.sync_caller = Some(caller);
        assert_eq!(data.blocked, std::time::Duration::ZERO);
        let answer = data
            .do_call(WIRED.to_string(), text(String::new()))
            .unwrap();
        assert_eq!(word(&answer), "ok");
        assert!(
            data.blocked >= std::time::Duration::from_millis(50),
            "the peer slept 60ms and the caller was charged {:?}",
            data.blocked
        );
    }

    #[test]
    fn an_oversize_payload_is_refused_before_the_peer_is_asked() {
        let (mut data, seen) = make_call_data(SyncAnswer::Ok(None));
        let cap = data.gate.max_body_bytes();
        let answer = data
            .do_call(WIRED.to_string(), text("x".repeat(cap + 1)))
            .unwrap();
        assert!(word(&answer).starts_with("invalid-payload:"), "{answer:?}");
        assert!(
            seen.lock().unwrap().is_empty(),
            "the peer must not be asked"
        );
        // Exactly at the cap is legal: the cap is inclusive, as it is on the
        // reply side.
        let (mut data, _) = make_call_data(SyncAnswer::Ok(None));
        assert_eq!(
            word(
                &data
                    .do_call(WIRED.to_string(), text("x".repeat(cap)))
                    .unwrap()
            ),
            "ok"
        );
    }

    /// The two paths have to meet for this to say anything: draining one and
    /// asking the other is what "one counter" means, and it is the whole of the
    /// bound on how many peer activations one activation can induce.
    #[test]
    fn calls_share_the_activations_call_budget_with_publishes() {
        let (mut data, _) = make_call_data(SyncAnswer::Ok(None));
        // Drain the shared per-activation call budget through the call path.
        while word(
            &data
                .do_call(WIRED.to_string(), text(String::new()))
                .unwrap(),
        ) == "ok"
        {}
        assert_eq!(
            word(
                &data
                    .do_call(WIRED.to_string(), text(String::new()))
                    .unwrap()
            ),
            "quota-exceeded",
        );
        assert!(
            matches!(
                data.do_publish(
                    GuestPublishTo::port("out".to_string(), GuestBody::Text(String::new())),
                    None,
                    None,
                    &[]
                )
                .unwrap(),
                Err(PublishRefusal::QuotaExceeded)
            ),
            "a publish spends the counter the calls drained"
        );
    }

    /// A 0.2.0 body reaches the peer as it was given, and a non-text reply
    /// comes back as a body.
    #[test]
    fn a_0_2_0_call_carries_bytes_both_ways() {
        let reply = MessageBody::from_parts(Some("image/png"), &[0x89, 0x50]).unwrap();
        let (mut data, seen) = make_call_data(SyncAnswer::Ok(Some(reply.clone())));
        let request = GuestBody::Parts {
            content_type: Some("application/octet-stream".to_string()),
            bytes: vec![0xff, 0x00],
        };
        let answer = data.do_call(WIRED.to_string(), request).unwrap();
        assert_eq!(answer, Ok(Some(reply)));
        let seen = seen.lock().unwrap();
        assert_eq!(seen.len(), 1);
        assert_eq!(seen[0].2.content_type(), Some("application/octet-stream"));
        assert_eq!(seen[0].2.as_bytes(), [0xff, 0x00]);
    }

    /// A malformed body is refused after the trap and the charge and before
    /// the cap, the wiring and the peer: it costs one call and nothing else.
    #[test]
    fn a_malformed_body_is_invalid_body_and_charges_the_call_only() {
        let malformed = || GuestBody::Parts {
            content_type: None,
            bytes: vec![0xff],
        };
        let (mut data, seen) = make_call_data(SyncAnswer::Ok(None));
        let before = data.gate.calls();
        for port in [WIRED, UNBOUND] {
            let answer = data.do_call(port.to_string(), malformed()).unwrap();
            assert!(word(&answer).starts_with("invalid-body:"), "{answer:?}");
        }
        assert_eq!(data.gate.calls(), before + 2);
        assert!(
            seen.lock().unwrap().is_empty(),
            "the peer must not be asked"
        );
        // Undeclared still traps first.
        data.do_call("stranger".to_string(), malformed())
            .expect_err("an undeclared call port ends the activation whatever the body");
    }

    #[test]
    fn a_malformed_body_past_the_call_budget_is_quota_exceeded() {
        let (mut data, _) = make_call_data(SyncAnswer::Ok(None));
        while word(&data.do_call(WIRED.to_string(), text("")).unwrap()) == "ok" {}
        let answer = data
            .do_call(
                WIRED.to_string(),
                GuestBody::Parts {
                    content_type: Some("not a type".to_string()),
                    bytes: vec![],
                },
            )
            .unwrap();
        assert_eq!(word(&answer), "quota-exceeded");
    }

    /// The cap counts raw bytes of a non-text body as it does text.
    #[test]
    fn an_oversize_non_text_body_is_invalid_payload() {
        let (mut data, seen) = make_call_data(SyncAnswer::Ok(None));
        let cap = data.gate.max_body_bytes();
        let body = |len| GuestBody::Parts {
            content_type: Some("application/octet-stream".to_string()),
            bytes: vec![0; len],
        };
        let answer = data.do_call(WIRED.to_string(), body(cap + 1)).unwrap();
        assert!(word(&answer).starts_with("invalid-payload:"), "{answer:?}");
        assert!(seen.lock().unwrap().is_empty());
        let answer = data.do_call(WIRED.to_string(), body(cap)).unwrap();
        assert_eq!(word(&answer), "ok");
    }

    #[test]
    fn a_text_only_target_is_text_only_peer_to_a_0_2_0_caller() {
        let (mut data, _) = make_call_data(SyncAnswer::Refused(SyncRefusal::TextOnlyTarget));
        let request = GuestBody::Parts {
            content_type: Some("application/octet-stream".to_string()),
            bytes: vec![1],
        };
        let answer = data.do_call(WIRED.to_string(), request).unwrap();
        assert!(
            matches!(
                answer.map_err(CallRefusal::into_v0_2),
                Err(calls_v0_2::CallError::TextOnlyPeer)
            ),
            "a text-only target is the caller's own refusal"
        );
    }

    #[test]
    #[should_panic(expected = "a 0.1.0 call drew TextOnlyPeer")]
    fn a_text_only_peer_refusal_for_a_0_1_0_caller_is_a_host_panic() {
        let _ = CallRefusal::TextOnlyPeer.into_v0_1();
    }

    /// The 0.1.0 `calls.call` import, as the guest reaches it.
    fn call_v0_1(
        data: &mut ProcessorData,
        port: &str,
    ) -> wasmtime::Result<Result<Option<String>, CallWitError>> {
        processor_bindings::brenn::processor::calls::Host::call(
            data,
            port.to_string(),
            "{}".to_string(),
        )
    }

    /// A peer may answer with a body the string contract cannot carry. The
    /// caller is the end that cannot read it, so the caller's activation
    /// traps, naming its own port, the peer and the reply.
    #[test]
    fn a_non_text_reply_traps_the_0_1_0_caller() {
        let reply = MessageBody::from_parts(Some("image/png"), &[0x89, 0x50]).unwrap();
        let (mut data, seen) = make_call_data(SyncAnswer::Ok(Some(reply)));
        let err = call_v0_1(&mut data, WIRED).expect_err("a non-text reply ends the caller");
        let msg = err.to_string();
        for needle in [
            "processor menu",
            "\"lookup\"",
            "\"geo\"",
            "\"resolve\"",
            "BinaryBody",
            "image/png",
            "brenn:processor@0.1.0",
            "buffer was flushed",
        ] {
            assert!(msg.contains(needle), "{needle:?} missing from {msg}");
        }
        assert_eq!(seen.lock().unwrap().len(), 1, "the peer was asked once");
    }

    /// A typed text reply reaches a 0.1.0 caller as its text; no reply is no
    /// reply.
    #[test]
    fn a_text_reply_reaches_the_0_1_0_caller_as_its_text() {
        let reply = MessageBody::from_parts(Some("text/markdown"), b"# hi").unwrap();
        let (mut data, _) = make_call_data(SyncAnswer::Ok(Some(reply)));
        assert_eq!(
            call_v0_1(&mut data, WIRED).unwrap().unwrap(),
            Some("# hi".to_string())
        );
        let (mut data, _) = make_call_data(SyncAnswer::Ok(None));
        assert_eq!(call_v0_1(&mut data, WIRED).unwrap().unwrap(), None);
    }
}

// ── config::Host unit tests ───────────────────────────────────────────────────
//
// Direct trait-impl tests for config::Host on ProcessorData and StoreData.
// Same style as processor_store_host_tests above.

#[cfg(test)]
mod processor_config_host_tests {
    use std::collections::HashMap;
    use std::sync::Arc;
    use tempfile::NamedTempFile;
    use wasmtime::component::ResourceTable;

    use super::*;
    use crate::store::{DEFAULT_MAX_PAGE_COUNT, KvStore};
    use processor_bindings::brenn::processor::config::Host;

    struct NoopAlerter;
    impl ProcessorAlerter for NoopAlerter {
        fn alert(&self, _severity: GuestAlertSeverity, _title: &str, _body: &str) {}
    }

    fn make_data_with_config(
        entries: &[(&str, &str)],
    ) -> (NamedTempFile, Arc<KvStore>, ProcessorData) {
        let db = NamedTempFile::new().unwrap();
        let kv = KvStore::open(db.path(), DEFAULT_MAX_PAGE_COUNT);
        let config: HashMap<String, String> = entries
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        let data = ProcessorData {
            resource_table: ResourceTable::new(),
            granted_fuel: 0,
            limits: StoreLimitsBuilder::new().build(),
            kv_store: Some(Arc::clone(&kv)),
            output_ports: Arc::new(HashMap::new()),
            declared_out_ports: Arc::new(std::collections::BTreeSet::new()),
            port_parameters: Arc::new(Default::default()),
            mqtt_typed_ports: Arc::new(Default::default()),
            config: Arc::new(config),
            slug: Arc::from("test-slug"),
            gate: ActivationGate::new(1024, HashMap::new()),
            publish_suppressed_by_sink: HashMap::new(),
            text_only_refusals: HashMap::new(),
            publish_buffer: Vec::new(),
            alerter: Arc::new(NoopAlerter),
            output_acl: Arc::new(|_| true),
            mqtt_publish: None,
            log_call_count: 0,
            alert_call_count: 0,
            tool_host: None,
            provides_host: None,
            tool_request_buffer: Vec::new(),
            tool_call_count: 0,
            complete_call_count: 0,
            deferred_op_buffer: Vec::new(),
            deferred_index_bounds: HashMap::new(),
            sync_caller: None,
            declared_call_ports: Arc::new(std::collections::BTreeSet::new()),
            calls: Arc::new(HashMap::new()),
            call_chain: Arc::new(Vec::new()),
            activation_start: Instant::now(),
            blocked: std::time::Duration::ZERO,
            epoch_budget: std::time::Duration::from_millis(
                PROCESSOR_EPOCH_TICK_MS * PROCESSOR_EPOCH_DEADLINE_TICKS,
            ),
            blob: blobs::ActivationBlobs::new(None, false),
        };
        (db, kv, data)
    }

    #[test]
    fn processor_config_get_present_key() {
        let (_db, _kv, mut data) = make_data_with_config(&[("foo", "bar"), ("baz", "qux")]);
        assert_eq!(data.get("foo".to_string()), Some("bar".to_string()));
        assert_eq!(data.get("baz".to_string()), Some("qux".to_string()));
    }

    #[test]
    fn processor_config_get_absent_key() {
        let (_db, _kv, mut data) = make_data_with_config(&[("foo", "bar")]);
        assert_eq!(data.get("absent".to_string()), None);
    }

    #[test]
    fn processor_config_get_empty_map() {
        let (_db, _kv, mut data) = make_data_with_config(&[]);
        assert_eq!(data.get("any".to_string()), None);
    }
}

#[cfg(test)]
mod replay_config_host_tests {
    use std::collections::HashMap;
    use std::sync::Arc;
    use tempfile::NamedTempFile;
    use wasmtime::component::ResourceTable;

    use super::*;
    use crate::store::{DEFAULT_MAX_PAGE_COUNT, KvStore};
    use brenn::replay::config::Host;

    fn make_store_data_with_config(
        entries: &[(&str, &str)],
    ) -> (NamedTempFile, Arc<KvStore>, StoreData) {
        let db = NamedTempFile::new().unwrap();
        let kv = KvStore::open(db.path(), DEFAULT_MAX_PAGE_COUNT);
        let config: HashMap<String, String> = entries
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        let data = StoreData {
            resource_table: ResourceTable::new(),
            kv_store: Arc::clone(&kv),
            config: Arc::new(config),
            // These config-host unit tests never run the store through a limiter;
            // a default (unbounded) StoreLimits is fine here.
            limits: StoreLimitsBuilder::new().build(),
        };
        (db, kv, data)
    }

    #[test]
    fn replay_config_get_present_key() {
        let (_db, _kv, mut data) = make_store_data_with_config(&[("brenn.max-skew-secs", "300")]);
        assert_eq!(
            data.get("brenn.max-skew-secs".to_string()),
            Some("300".to_string())
        );
    }

    #[test]
    fn replay_config_get_absent_key() {
        let (_db, _kv, mut data) = make_store_data_with_config(&[]);
        assert_eq!(data.get("brenn.max-skew-secs".to_string()), None);
    }
}
