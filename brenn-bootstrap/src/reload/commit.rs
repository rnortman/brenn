//! The commit phase: walking the running process to the prepared plan.
//!
//! [`prepare`](super::driver::ReloadDriver::prepare) has already refused
//! everything that could be refused — the document compiles, lowers, and
//! differs from the baseline only in ways this phase knows how to walk, and
//! every component the delta brings into service is loaded and instantiated.
//! One question is asked again here before anything is touched — whether a
//! subscriber the plan cannot see has landed, since that answer moves while
//! prepare runs — and past that there is nothing left that can decline: a
//! failure is a host bug and panics as one, and the panic takes the process
//! with it, because a half-applied reload is a running system no document
//! describes.
//!
//! The order of the steps below is the whole of the design. Consumers and
//! surfaces leave before channels move, so nothing wakes a task that is on its
//! way out; channels are described, then removed, then added, so a rename frees
//! its address before the new entry claims it; the key table, then the tool
//! registry, then the tool executor's subscription to each added tool's
//! request channel go in before the agent map and the arriving consumers, so a
//! tool is registered and served before any caller is granted it, and its
//! position exists before the directory shows the subscription the executor's
//! drain loop reads; the surface asset roots and the
//! two surface-description registrations are swapped next, so the documents
//! republished after them have a writer whose policy admits their addresses;
//! surfaces and then consumers arrive last, so every channel they are folded
//! onto is already there. What each step touches is exactly what a fresh boot
//! of the candidate would have produced, which is the property the whole
//! facility rests on.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use tracing::{info, warn};
use uuid::Uuid;

use brenn_lib::messaging::config::{Depth, DormantSubscription};
use brenn_lib::messaging::{
    ChannelEntry, ParticipantId, PortOwner, SubscriberEntryKind, mqtt_egress_address,
};
use brenn_lib::mqtt::config::MqttClientConfig;
use brenn_lib::panic_util::join_set_reraising;
use brenn_lib::wasm_package::Verified;
use brenn_messaging::Messenger;
use brenn_messaging::mqtt_outbound::MQTT_OUTBOUND_COMPONENT;
use brenn_messaging_boot::MessagingPlan;
use brenn_server::messaging_router::DeliveryBinding;

use brenn_wasm_dispatch::ConsumerHandle;

use super::webhook::WebhookArrivals;

use brenn_mqtt::{
    ArrivingFilters, ConnectorHealthLabel, IngressSubscribeOutcome, IngressUnsubscribeOutcome,
    register_and_spawn,
};

use brenn_lib::messaging::identity::AttachScope;
use brenn_server::routes::surface::SurfaceCloseReason;
use brenn_surface_server::SurfaceRuntime;

use crate::consumers::{ConsumerRegistry, LoadedConsumer, RunningConsumer, start_consumer};
use crate::reload::agents::AgentChange;
use crate::reload::delta::{PlanDelta, live_subscriber_refusals};
use crate::reload::driver::ReloadEnv;
use crate::reload::dynamic::{DynamicSnapshot, RevokeReason};
use crate::reload::mqtt::address_of;
use crate::reload::subscribers::PlannedSubscribers;
use crate::reload::surfaces::{Arrival, SurfaceDocs};

/// What the broker did not take during the walk, split by direction and by
/// whether anything in this process will take it later.
///
/// Every list holds addresses of moved filters and each is reported in the
/// status body. `deferred` converges by waiting and `failed` converges only
/// after an operator fixes the client declaration and restarts;
/// `unsubscribe_deferred` holds the withdrawals that wait for the client's next
/// connection.
#[derive(Debug, Default)]
pub(crate) struct MqttCommitReport {
    pub(crate) deferred: Vec<String>,
    pub(crate) unsubscribe_deferred: Vec<String>,
    pub(crate) failed: Vec<String>,
}

impl MqttCommitReport {
    /// File `address` under the list `report` names, if any.
    fn record(&mut self, report: SubscribeReport, address: String) {
        match report {
            SubscribeReport::AtBroker => {}
            SubscribeReport::Deferred => self.deferred.push(address),
            SubscribeReport::Failed => self.failed.push(address),
        }
    }
}

/// The two halves of the walk prepare could not measure: what the broker did
/// with each moved filter, and which condemned sessions died at the swap.
#[derive(Debug, Default)]
pub(crate) struct CommitReport {
    pub(crate) mqtt: MqttCommitReport,
    /// `"<slug> conv <id>"`, the sessions killed now and the ones left to die
    /// at their turn end.
    pub(crate) sessions_retired: Vec<String>,
    pub(crate) sessions_retire_pending: Vec<String>,
}

/// Apply a prepared reload to the running process.
///
/// Four checks run before the first mutation and can still decline. Two of
/// them ask a question prepare asked whose answer can change between the two —
/// whether a subscriber the plan cannot see has landed on a channel this walk
/// would take away (a dynamic app subscription or an attach-minted surface
/// entry arriving while prepare hashes and compiles the arriving components),
/// and whether a changed agent's dynamic subscriptions still are what the
/// re-merge classified. The other two are asked here alone, because they read
/// the store: whether an arriving channel's address already belongs to a
/// different channel row, and whether a channel the candidate declares
/// text-only already holds a non-text body. Nothing has been touched yet at
/// that point, so each is a refusal like any other.
///
/// # Panics
///
/// When a check whose answer a departing consumer or surface can still change
/// — the two prepare also asked, and the non-text one — is asked once more
/// after the retirements and its answer has moved: by then the walk has begun
/// and there is nothing to decline with.
///
/// On anything else that does not go through. Every one of them is a host bug:
/// a consumer the delta names that the registry does not hold, a registration
/// the plan does not carry, a channel the directory will not take. The
/// alternative to panicking is a process running half of two documents; the
/// reload driver task's own abort guard is what makes the panic mean process
/// death rather than one unwound task.
pub(crate) async fn apply(
    env: &ReloadEnv,
    registry: &mut ConsumerRegistry,
    plan: &MessagingPlan,
    delta: &PlanDelta,
    artifacts: CommitArtifacts<'_>,
) -> Result<CommitReport, Vec<String>> {
    let CommitArtifacts {
        loaded,
        records,
        surfaces,
        webhook,
    } = artifacts;
    let surfaces = &surfaces;
    let arrived = live_subscriber_refusals(delta, env.messenger.directory());
    if !arrived.is_empty() {
        return Err(arrived);
    }
    let moved = dynamic_subscriptions_moved(env, delta).await;
    if !moved.is_empty() {
        return Err(moved);
    }
    let collisions = channel_rows_collide(env, delta).await;
    if !collisions.is_empty() {
        return Err(collisions);
    }
    let held_non_text = text_only_channels_holding_non_text(env, plan).await;
    if !held_non_text.is_empty() {
        return Err(held_non_text);
    }

    let channels = plan.directory.list();
    let planned = PlannedSubscribers::of(&channels);

    retire_webhook_endpoints(env, delta);
    retire_consumers(env, registry, plan, delta).await;
    retire_surfaces(env, delta).await;
    // Asked again, because the two retirements' waits — for a stopping consumer
    // and for a closing attach session — are unbounded
    // and a subscriber can arrive during either. Past them nothing can be
    // declined, so a hit here is the process's life against a subscriber
    // silently dropped from a channel that is about to be re-created.
    let arrived = live_subscriber_refusals(delta, env.messenger.directory());
    assert!(
        arrived.is_empty(),
        "reload commit: a subscriber arrived on a channel this reload is taking away, after the \
         departing consumers and surfaces had already stopped: {arrived:?}",
    );
    // The same input hazard, for the same reason: a live session of a changed
    // agent can mint a dynamic row at any moment, authorized under the old
    // policy, and a row minted during either wait is one the re-merge never
    // classified. Past the retirements nothing can be declined.
    let moved = dynamic_subscriptions_moved(env, delta).await;
    assert!(
        moved.is_empty(),
        "reload commit: a changed agent's dynamic subscriptions moved after the departing \
         consumers and surfaces had already stopped: {moved:?}",
    );
    assert_no_text_only_channel_holds_non_text(env, plan).await;
    retire_agent_subscriptions(env, delta).await;
    describe_channels(env, delta).await;
    start_added_clients(env, delta).await;
    let mut report = MqttCommitReport {
        unsubscribe_deferred: mqtt_outgoing(env, delta).await,
        ..MqttCommitReport::default()
    };
    retire_egress_readers(env, delta).await;
    remove_channels(env, delta);
    add_channels(env, delta).await;
    swap_api_keys(env, delta);
    swap_tools(env, delta);
    subscribe_tool_executor(env, delta, &planned).await;
    start_egress_readers(env, delta, &planned).await;
    swap_agents(env, plan, delta);
    let sessions = retire_stale_sessions(env, delta).await;
    start_agent_subscriptions(env, delta, &planned).await;
    restart_changed_and_stop_removed_clients(env, delta).await;
    let incoming = mqtt_incoming(env, delta).await;
    report.deferred = incoming.deferred;
    report.failed = incoming.failed;
    refresh_surface_roots(env, surfaces.roots.clone());
    swap_surface_registrations(env, surfaces.docs);
    publish_surface_docs(env, surfaces.docs).await;
    start_surfaces(env, plan, delta, surfaces, &planned).await;
    release_retiring_replay_stores(webhook).await;
    start_consumers(env, registry, plan, delta, loaded, &planned).await;
    install_webhook_endpoints(env, webhook);
    refresh_records(registry, records);

    // The same cross-check boot runs over its own wiring, asked of the wiring
    // this reload just produced. A failure is a defect in the steps above, not
    // a verdict on the document — the document was accepted before any of this
    // ran.
    crate::assert_every_subscriber_wired(&env.messenger, &env.router);
    Ok(CommitReport {
        mqtt: report,
        sessions_retired: sessions.retired,
        sessions_retire_pending: sessions.pending,
    })
}

/// Whether a changed agent's dynamic subscriptions still are what prepare
/// classified.
///
/// The re-merge is a verdict about a set of rows, and that set is the one input
/// to a reload a live session can change while prepare runs: `MessageSubscribe`
/// mints a durable row or a non-durable registration at any moment, authorized
/// under the *old* policy until the swap. A pair minted after prepare read the
/// set would be left folded on terms neither document describes — an entry and
/// a cursor the candidate's ACL denies, and for `mqtt:` a broker filter and a
/// route the delta did not account for. A row dropped and re-minted at other
/// depths is the same hazard: the commit would fold it back in at the depths
/// prepare saw, so the comparison is on each pair's whole identity and not on
/// its channel.
///
/// Asked of exactly the agents this reload walks, because they are the only
/// ones whose classification this reload acts on. Asked before anything is
/// touched, so it declines like any other refusal, and once more after the
/// unbounded waits, where it can only assert.
async fn dynamic_subscriptions_moved(env: &ReloadEnv, delta: &PlanDelta) -> Vec<String> {
    if delta.agents_changed.is_empty() {
        return Vec::new();
    }
    let rows = {
        let conn = env.messenger.db().lock().await;
        brenn_messaging_store::db::load_dynamic_subscriptions(&conn)
    };
    let now = DynamicSnapshot {
        rows,
        nondurable: env.messenger.nondurable_dynamic_subs(),
    };
    let live = env.messenger.directory();
    let mut refusals = Vec::new();
    for change in &delta.agents_changed {
        let held = now.keys_of(&change.slug);
        let classified = delta.dynamic_observed.keys_of(&change.slug);
        if held == classified {
            continue;
        }
        // Named by address wherever the directory holds the channel, and by
        // uuid where it does not: a dormant row can outlive its channel entry,
        // and an operator reading this needs the pair that moved either way.
        // Deduplicated because a row re-minted on other terms is two keys on
        // one channel, which the operator reads as one moved subscription.
        let mut moved: Vec<String> = held
            .symmetric_difference(&classified)
            .map(|key| {
                let uuid = key.channel_uuid();
                match live.by_uuid(&uuid) {
                    Some(entry) => entry.address.clone(),
                    None => uuid.to_string(),
                }
            })
            .collect();
        moved.sort();
        moved.dedup();
        refusals.push(format!(
            "agent {:?} subscribed or unsubscribed dynamically while this reload was being \
             prepared ({}); reload again",
            change.slug,
            moved.join(", "),
        ));
    }
    refusals
}

/// Whether an arriving durable channel's address already belongs to a different
/// channel row.
///
/// `messaging_channels.address` is unique and a channel's store row is never
/// deleted — removing a `[[channel]]` block takes the directory entry away and
/// leaves the row for the operator to delete deliberately. So a candidate that
/// declares an address under a uuid other than the one the row carries has no
/// place to write: the insert is refused by the unique index, the update by uuid
/// matches nothing, and the directory would hold a channel with no row of its
/// own until the first publish failed the foreign key. Boot answers this with a
/// panic in the store; a reload can still decline, and does, because the whole
/// point of the door is that a document the process cannot run leaves the
/// running one alone.
///
/// A declared durable channel derives its uuid from its address, so reaching
/// this needs a `uuid_pins` entry moving one — which is exactly the shape an
/// operator re-declaring a removed channel writes when they mint a fresh uuid
/// instead of reusing the row's. Only reachable once the block's own removal has
/// been applied: while the address is still in the live directory, the arriving
/// entry is refused at prepare as a channel newly minted over one that exists.
async fn channel_rows_collide(env: &ReloadEnv, delta: &PlanDelta) -> Vec<String> {
    let arriving: Vec<(Uuid, String)> = delta
        .joining()
        .filter(|entry| entry.capabilities().durable)
        .map(|entry| (entry.uuid, entry.address.clone()))
        .collect();
    if arriving.is_empty() {
        return Vec::new();
    }
    let conn = env.messenger.db().lock().await;
    arriving
        .into_iter()
        .filter_map(|(uuid, address)| {
            let held = brenn_messaging_store::db::channel_uuid_by_address(&conn, &address)
                .unwrap_or_else(|e| {
                    panic!("reload commit: reading the channel row for {address:?}: {e}")
                })?;
            (held != uuid).then(|| {
                format!(
                    "channel {address:?} is declared under uuid {uuid}, but its address already \
                     belongs to the channel row under uuid {held}; reuse that uuid or delete the \
                     row",
                )
            })
        })
        .collect()
}

/// Whether a channel the candidate declares text-only already holds a non-text
/// message in its durable store; the same refusal a boot makes with a panic
/// (`brenn_messaging_boot::text_only_channels_holding_non_text`).
///
/// Asked of the whole planned directory rather than the delta's arms: one
/// indexed read, and no dependence on which arm a redeclared channel lands in.
/// Asked before anything is touched, so it declines like any other refusal, and
/// once more after the retirements, where it can only assert
/// ([`assert_no_text_only_channel_holds_non_text`]).
async fn text_only_channels_holding_non_text(env: &ReloadEnv, plan: &MessagingPlan) -> Vec<String> {
    let held = {
        let conn = env.messenger.db().lock().await;
        brenn_messaging_store::db::channels_holding_non_text_rows(&conn)
    };
    if held.is_empty() {
        return Vec::new();
    }
    brenn_messaging_boot::text_only_channels_holding_non_text(
        &held,
        plan.directory.list().iter().map(|entry| &**entry),
    )
}

/// [`text_only_channels_holding_non_text`] asked again once the departing
/// consumers and surfaces have stopped, panicking on a hit.
///
/// Three kinds of writer can put a non-text body on a channel this reload
/// makes text-only. A byte-carrying consumer bound to it is re-planned by the
/// changed declaration, so it is among the departing; the retirement wait is
/// unbounded and lets it finish its activation and flush or edit its buffer
/// through the declaration it was started under, so a row can land after the
/// up-front check said none. A remote whose publish ACL covers the channel is
/// neither re-planned nor retired, and a surface's attached pages are an
/// untrusted client that would time the window, so for both prepare refuses
/// the reload instead
/// ([`text_only_flips_under_remote_publishers`](super::delta::text_only_flips_under_remote_publishers),
/// [`text_only_flips_under_surface_publishers`](super::delta::text_only_flips_under_surface_publishers)).
/// Past the retirements nothing can be declined; the alternative to dying here
/// is a text-only channel holding a body its readers cannot represent.
pub(super) async fn assert_no_text_only_channel_holds_non_text(
    env: &ReloadEnv,
    plan: &MessagingPlan,
) {
    let held = text_only_channels_holding_non_text(env, plan).await;
    assert!(
        held.is_empty(),
        "reload commit: a non-text body landed on a channel this reload declares text-only \
         while the departing consumers were stopping:\n{}",
        held.join("\n"),
    );
}

/// Step 3: take every changed agent off the channels the candidate no longer
/// has it reading.
///
/// Runs before the channel steps because the detach resolves an address in the
/// live directory, and a genuine removal — an entry that does not come back on
/// this reload's other side — owes the cursor row a deletion, which is the
/// orphan a fresh boot's reconcile would reap. A retune and a moved channel put
/// the same uuid on both sides, so neither detaches: the position is kept and
/// step 6 re-attaches it where it was.
async fn retire_agent_subscriptions(env: &ReloadEnv, delta: &PlanDelta) {
    let live = env.messenger.directory();
    let mut pruned_rows: Vec<(Uuid, String)> = Vec::new();
    for change in &delta.agents_changed {
        let kind = SubscriberEntryKind::App(change.slug.clone());
        let returning: HashSet<Uuid> = change.subs_added.iter().map(|(uuid, _)| *uuid).collect();
        for (uuid, address) in &change.subs_removed {
            let removed = live.remove_subscriber(uuid, &kind);
            assert!(
                removed.is_some(),
                "reload commit: agent {:?} is losing its subscription to {address:?}, which the \
                 live directory does not hold — host bug",
                change.slug,
            );
            if !returning.contains(uuid) {
                env.messenger
                    .detach_conversation(address, &change.slug)
                    .await;
            }
            info!(agent = %change.slug, address = %address, "reload: agent subscription removed");
        }
        for revoked in &change.dynamic.revoke {
            let moved = &revoked.moved;
            let removed = live.remove_subscriber(&moved.channel_uuid, &kind);
            assert!(
                removed.is_some(),
                "reload commit: agent {:?} has its dynamic subscription to {:?} revoked, which \
                 the live directory does not hold — host bug",
                change.slug,
                moved.address,
            );
            if moved.row.is_none() {
                let held = env
                    .messenger
                    .remove_nondurable_dynamic_sub(&moved.channel_uuid, &change.slug);
                assert!(
                    held,
                    "reload commit: agent {:?} has its non-durable dynamic subscription to {:?} \
                     revoked, but the messenger holds no registration for it — the in-memory set \
                     and the directory disagree (host bug)",
                    change.slug, moved.address,
                );
            }
            // The durable row and the cursor both stay: dormancy preserves
            // the cursor position so the subscription can resume if the ACL
            // comes back.
            match &revoked.reason {
                RevokeReason::AclDenies => info!(
                    agent = %change.slug,
                    address = %moved.address,
                    "reload: agent dynamic subscription revoked — the agent's policy no longer \
                     authorizes delivery on this channel; durable row retained (not pruned), \
                     subscription dormant until the ACL is re-granted",
                ),
                RevokeReason::OverStanding {
                    field,
                    granted,
                    standing,
                } => info!(
                    agent = %change.slug,
                    address = %moved.address,
                    field,
                    granted = ?granted,
                    standing = ?standing,
                    "reload: agent dynamic subscription revoked — its depth exceeds the \
                     channel's current standing_retain_depth; durable row retained (not pruned), \
                     subscription dormant until the operator raises standing or the agent \
                     re-subscribes with a conforming depth",
                ),
            }
        }
        for pruned in &change.dynamic.prune {
            // The entry itself is not removed here: the static replacement
            // is on `subs_added` and applied when those are started. Only the
            // durable row is deleted, below, in one lock scope for the whole
            // reload.
            if pruned.row.is_some() {
                pruned_rows.push((pruned.channel_uuid, change.slug.clone()));
            } else {
                // Not asserted, unlike the revoke arm: the prune arm classifies
                // a pair the candidate declares statically whether or not it is
                // folded, so a dormant durable row and a registration this
                // process never held both reach here legitimately.
                env.messenger
                    .remove_nondurable_dynamic_sub(&pruned.channel_uuid, &change.slug);
            }
            info!(
                agent = %change.slug,
                address = %pruned.address,
                "reload: agent dynamic subscription replaced by a static one",
            );
        }
        reap_previous_owner_positions(env, change).await;
    }
    // One lock scope and one batch call for every pruned row of every agent:
    // the global db mutex is what publish, delivery and wake need, and this
    // walk is inside the window where nothing can be declined.
    if !pruned_rows.is_empty() {
        let conn = env.messenger.db().lock().await;
        brenn_messaging_store::db::prune_dropped_dynamic_subscriptions(&conn, &pruned_rows);
    }
}

/// The departure an owner change is: every position the old owner's
/// conversation held on the agent's channels.
///
/// Must match what a fresh boot's reconcile would delete for the same owner
/// change: static, dynamic-live and dormant positions alike, but not the
/// conversation itself or its chat family.
///
/// The conversation is resolved in a lock scope of its own: the db mutex is not
/// reentrant and every messenger method called below takes it itself. A user or
/// conversation that does not exist held no positions.
async fn reap_previous_owner_positions(env: &ReloadEnv, change: &AgentChange) {
    if !change.owner_changed {
        return;
    }
    let Some(previous) = &change.previous_owner else {
        // Open to all: no owner resolved, so no position was held under one.
        return;
    };
    let conversation = {
        let conn = env.messenger.db().lock().await;
        brenn_db::auth::user::get_user_by_username(&conn, previous).and_then(|user| {
            brenn_db::conversation::get_singleton_conversation_id(&conn, user.id, &change.slug)
        })
    };
    let Some(conversation) = conversation else {
        return;
    };
    env.messenger
        .reap_conversation_positions(&change.slug, conversation)
        .await;
    info!(
        agent = %change.slug,
        previous_owner = %previous,
        conversation,
        "reload: the former owner's positions on the agent's channels are reaped",
    );
}

/// Install the candidate's key table. Before the agent swap, so a candidate
/// clause naming an account this reload adds is admitted only once the table
/// holds it. A call carries the grant it was issued under through admission,
/// so one issued before this reload and executed after it is judged by its old
/// clause against this table: it can reach an account this reload adds that
/// the old clause did not exclude, but it is only ever sent with a key of the
/// user it acts as or is lent.
///
/// The name-collision invariant `ApiRequestTool::new` asserts at boot is not
/// asserted again: a name declared as both kinds is refused by lowering, which
/// prepare runs on every candidate, and `oauth_providers` cannot move at
/// reload, so a colliding table never reaches this step.
fn swap_api_keys(env: &ReloadEnv, delta: &PlanDelta) {
    if delta.api_keys.is_empty() {
        return;
    }
    env.api_keys.store(Arc::clone(&delta.api_keys.candidate));
}

/// Install the candidate's tool registry. After the key table, so a newly
/// registered `api-request` never stands over a table that lacks the provider
/// that caused it; before the executor's subscriptions, so a request it
/// dequeues from a new channel resolves its tool; before the agent swap and the
/// arriving consumers, so no caller is granted a tool the registry lacks.
///
/// Every tool already registered is the same entry in the candidate, so a call
/// in flight on the snapshot it loaded shares its semaphore and rate buckets
/// with a call admitted on the new one.
fn swap_tools(env: &ReloadEnv, delta: &PlanDelta) {
    if delta.tools.added.is_empty() {
        return;
    }
    env.tool_registry.store(Arc::clone(&delta.tools.candidate));
    info!(tools = ?delta.tools.added, "reload: tools registered");
}

/// Give the running tool executor its subscription to each request channel
/// this reload adds.
///
/// Every position before any directory entry: the executor's drain loop
/// derives its channels from the directory on every pass and panics on one it
/// holds no position on. Until the subscriber entries land the added channels
/// have no subscriber, so neither the drain loop nor the dispatcher's
/// owed-subscriber walk sees them. Positions and entries are taken from the
/// same planned entries, so every entry the fold adds has its position. The
/// entries are the candidate plan's verbatim. The kick runs the dispatcher's
/// owed-subscriber walk now, which wakes the executor for any request a channel
/// row retained from an earlier life of the same tool name, as a fresh boot's
/// first drain pass would.
async fn subscribe_tool_executor(
    env: &ReloadEnv,
    delta: &PlanDelta,
    planned: &PlannedSubscribers<'_>,
) {
    let component = brenn_tool_registry::TOOL_EXECUTOR_COMPONENT;
    let kind = SubscriberEntryKind::System(component.to_string());
    let participant = ParticipantId::for_system(component);
    let added: HashSet<Uuid> = delta
        .channels_added
        .iter()
        .map(|entry| entry.uuid)
        .collect();
    let subscribing: Vec<_> = planned
        .of_principal(&kind)
        .iter()
        .filter(|(entry, _)| added.contains(&entry.uuid))
        .collect();
    if subscribing.is_empty() {
        return;
    }
    for (entry, subscriber) in &subscribing {
        env.messenger
            .attach_subscriber(
                &entry.address,
                component,
                &participant,
                subscriber.push_depth,
            )
            .await;
    }
    planned.fold_onto(
        env.messenger.directory(),
        &kind,
        "system participant",
        &added,
    );
    for (entry, _) in &subscribing {
        info!(address = %entry.address, "reload: tool executor subscription started");
    }
    env.messenger.dispatch_kick();
}

/// Put each client this reload adds into egress service: its position on its
/// egress channel and its connection-state writer (`prepare_client`), the
/// candidate plan's subscriber entry for the participant, and its reader on
/// the session `start_added_clients` registered. Put each port channel this
/// reload adds into its client's sources the same way: the position (taken
/// here for a client that is already open, and by `prepare_client` with the
/// client's others for one this reload adds), then the entry. Give each
/// retuned binding's options to its client's reader.
///
/// After `add_channels`, so the channel is in the directory; position before
/// entry, for the reason `subscribe_tool_executor` gives. Before `swap_agents`,
/// and no policy names a client before the swap that introduces it, so no
/// publish precedes the position; before `start_consumers`, which starts the
/// one publisher a port channel has. A position created over a channel row an
/// earlier client of the slug, or an earlier binding of the port, left skips
/// what that row retains.
async fn start_egress_readers(
    env: &ReloadEnv,
    delta: &PlanDelta,
    planned: &PlannedSubscribers<'_>,
) {
    for bound in &delta.mqtt_bound.changed {
        env.mqtt_egress.rebind(bound.clone());
        info!(channel = %bound.address, "reload: MQTT bound output retuned");
    }
    if delta.mqtt_clients.added.is_empty() && delta.mqtt_bound.added.is_empty() {
        return;
    }
    let kind = SubscriberEntryKind::System(MQTT_OUTBOUND_COMPONENT.to_string());
    let mut arriving: HashSet<Uuid> = HashSet::new();
    let addresses = delta
        .mqtt_clients
        .added
        .iter()
        .map(|client| mqtt_egress_address(&client.identity.slug))
        .chain(
            delta
                .mqtt_bound
                .added
                .iter()
                .map(|bound| bound.address.clone()),
        );
    for address in addresses {
        let entry = planned
            .of_principal(&kind)
            .iter()
            .find(|(entry, _)| entry.address == address)
            .unwrap_or_else(|| {
                panic!(
                    "reload commit: {address:?} is added but the plan holds no egress subscriber \
                     entry on it — the plan derives one per declared client and per bound \
                     output, so this is a host bug",
                )
            });
        arriving.insert(entry.0.uuid);
    }
    for bound in &delta.mqtt_bound.added {
        env.mqtt_egress.open_source(bound.clone()).await;
        info!(channel = %bound.address, "reload: MQTT port channel opened");
    }
    let found_at_ms = chrono::Utc::now().timestamp_millis();
    let mut buses = Vec::new();
    for client in &delta.mqtt_clients.added {
        let slug = &client.identity.slug;
        let handle = env.mqtt_service.get_client(slug).unwrap_or_else(|| {
            panic!(
                "reload commit: client {slug:?} is added but the registry holds no session for \
                 it — `start_added_clients` registered one, so this is a host bug",
            )
        });
        let bus = crate::mqtt::prepare_client(
            &env.mqtt_egress,
            &env.mqtt_connection,
            &handle,
            found_at_ms,
        )
        .await;
        buses.push((slug, handle, bus));
    }
    planned.fold_onto(
        env.messenger.directory(),
        &kind,
        "system participant",
        &arriving,
    );
    for (slug, handle, bus) in buses {
        brenn_mqtt::start_egress_reader(&handle, bus);
        info!(client = %slug, "reload: MQTT egress reader started");
    }
}

/// Take each client this reload removes out of egress service while its
/// channel is still in the directory: retire its reader (which waits up to the
/// client's `stop_wait_secs` for the outcomes of what it has in flight, then
/// reports what it had outstanding), remove the participant's subscriber
/// entry, and close the channel: in one step with respect to commits, the
/// position is dropped and everything the channel held unread is taken, then
/// reported `dropped`, `removed`. From then on a commit to the channel is
/// refused. A reader that had already ended for the session's stop is closed
/// the same way. The client's port channels were closed by
/// `retire_consumers`. Then the client's connection-state writer is finished,
/// so `stopped` is the last message on its state channel before that channel
/// leaves. The session stops later, after `swap_agents`.
///
/// The retires run concurrently, so the step waits up to the largest
/// `stop_wait_secs` among the removed clients, not their sum; the directory
/// work follows, client by client. A panic in a retire is carried back out of
/// the join.
///
/// The channel row and what it retains stay, as for every durable channel
/// that leaves the directory.
async fn retire_egress_readers(env: &ReloadEnv, delta: &PlanDelta) {
    // TODO(mqtt-egress-removed-client-rows): nothing reaps a removed client's
    // egress channel row or its retained messages.
    let kind = SubscriberEntryKind::System(MQTT_OUTBOUND_COMPONENT.to_string());
    let live = env.messenger.directory();
    let mut retires = tokio::task::JoinSet::new();
    for slug in &delta.mqtt_clients.removed {
        let handle = env.mqtt_service.get_client(slug).unwrap_or_else(|| {
            panic!(
                "reload commit: client {slug:?} is removed but the registry holds no session \
                 for it — the delta was computed against the registry, so this is a host bug",
            )
        });
        retires.spawn(async move { handle.retire_egress_reader().await });
    }
    join_set_reraising(
        retires,
        "reload commit: retiring removed mqtt egress readers",
    )
    .await;
    for slug in &delta.mqtt_clients.removed {
        let address = mqtt_egress_address(slug);
        let channel = live.resolve(&address).unwrap_or_else(|| {
            panic!(
                "reload commit: client {slug:?} is removed but its egress channel {address:?} is \
                 not in the live directory — host bug",
            )
        });
        assert!(
            live.remove_subscriber(&channel.uuid, &kind).is_some(),
            "reload commit: client {slug:?}'s egress channel {address:?} holds no subscriber \
             entry for the egress participant — host bug",
        );
        env.mqtt_egress.close(slug).await;
        env.mqtt_connection.finish(slug).await;
        info!(client = %slug, "reload: MQTT egress reader retired");
    }
}

/// Take each port channel this reload removes that `owns` accepts the owner
/// of out of its client's sources while the channel is still in the
/// directory: remove the participant's subscriber entry, then close the
/// source, which gives up the position, takes everything the channel held
/// unread or parked, and reports it `dropped`, `removed`, while the client's
/// reader keeps reading its other sources. A port channel of a client this
/// reload removes is closed here too, so the client's `close` settles only its
/// egress channel.
///
/// Called by `retire_consumers` for each departing consumer after its task
/// has stopped, and by `retire_surfaces` for each departing surface after its
/// sessions are quiet, so the channel's one publisher has stopped and nothing
/// is committed to it after the take; and before the owner's registration is
/// retired or replaced, so each status is published on the authority of the
/// owner that sent the message.
///
/// The channel row and what it retains stay, as for every durable channel
/// that leaves the directory.
async fn close_port_channels_of(
    env: &ReloadEnv,
    delta: &PlanDelta,
    owns: impl Fn(&PortOwner) -> bool,
) {
    // TODO(mqtt-egress-removed-client-rows): nothing reaps a removed binding's
    // port channel row or its retained messages.
    let kind = SubscriberEntryKind::System(MQTT_OUTBOUND_COMPONENT.to_string());
    let live = env.messenger.directory();
    for bound in delta.mqtt_bound.removed.iter().filter(|b| owns(&b.owner)) {
        let address = &bound.address;
        let channel = live.resolve(address).unwrap_or_else(|| {
            panic!(
                "reload commit: the port channel {address:?} is removed but is not in the live \
                 directory — host bug",
            )
        });
        assert!(
            live.remove_subscriber(&channel.uuid, &kind).is_some(),
            "reload commit: the port channel {address:?} holds no subscriber entry for the \
             egress participant — host bug",
        );
        env.mqtt_egress.close_source(address).await;
        info!(channel = %address, "reload: MQTT port channel closed");
    }
}

/// Step 5: install the candidate's agent map, and with it the tool list every
/// successor process will read.
///
/// From this instant every gate decides on the candidate's authority, every
/// per-call reader serves the candidate's value, and every new spawn — wake or
/// browser — builds from the candidate's per-process fields. The rename is
/// atomic on one filesystem; a failure is a host bug, because the file was
/// written into that directory a moment ago.
fn swap_agents(env: &ReloadEnv, plan: &MessagingPlan, delta: &PlanDelta) {
    let apps = plan.planned_apps().unwrap_or_else(|| {
        panic!(
            "reload commit: the plan carries no agent map, but a reload only ever plans with one \
             — host bug"
        )
    });
    env.apps.store(Arc::clone(apps));
    for change in &delta.agents_changed {
        if !change.virtual_tools_staged {
            continue;
        }
        let app = apps.get(&change.slug).unwrap_or_else(|| {
            panic!(
                "reload commit: agent {:?} is in the delta but not in the map being installed — \
                 host bug",
                change.slug,
            )
        });
        let staged = crate::reload::agents::staged_virtual_tools_path(app);
        let live = app.virtual_tools_path();
        std::fs::rename(&staged, &live).unwrap_or_else(|error| {
            panic!(
                "reload commit: renaming {} onto {} failed: {error} — the staged file was written \
                 into that directory in prepare, so this is a host bug",
                staged.display(),
                live.display(),
            )
        });
    }
}

/// Step 5b: condemn the sessions this reload moved out from under.
///
/// After the swap, so a successor is spawned from the candidate; before the
/// fold-in, so a bridge retired here is not the target of step 6's roster
/// publish. A denied user's bridge is retired whether or not the process view
/// moved: no allowed user can attach to it and no delivery targets its
/// conversation. Denied is asked of the candidate's own list, so restricting an
/// agent that was open to all severs the users it now denies even though the
/// document names none of them.
async fn retire_stale_sessions(env: &ReloadEnv, delta: &PlanDelta) -> SessionRetirements {
    let mut retired = Vec::new();
    let mut pending = Vec::new();
    let mut any_user_restricted = false;
    for change in &delta.agents_changed {
        if !change.respawn && !change.users_restricted {
            continue;
        }
        any_user_restricted |= change.users_restricted;
        if !change.users_removed.is_empty() {
            info!(
                agent = %change.slug,
                users = ?change.users_removed,
                "reload: agent no longer allows these users",
            );
        }
        // The candidate's list, resolved to ids: a bridge whose owner it does
        // not name is one no allowed user can attach to. Asked this way round
        // because an agent that was open to all and is now restricted names no
        // removed user at all.
        let allowed_ids = if change.users_restricted {
            Some(user_ids(env, &change.allowed_users).await)
        } else {
            None
        };
        let outcome = env
            .active_bridges
            .retire_for_reload(&change.slug, change.respawn, allowed_ids.as_deref())
            .await;
        retired.extend(
            outcome
                .retired
                .iter()
                .map(|id| format!("{} conv {id}", change.slug)),
        );
        pending.extend(
            outcome
                .pending
                .iter()
                .map(|id| format!("{} conv {id}", change.slug)),
        );
    }
    if any_user_restricted {
        // A connection is authorized once, at connect. The pulse is what makes
        // every open socket ask the swapped table again, so a user the
        // candidate denies is severed here rather than at their next reconnect
        // — which is what a restart would have done to them.
        // The one expected error is "no subscribers": a host with no open
        // sockets has nobody to re-ask. Every open connection is a receiver.
        let _: Result<usize, tokio::sync::broadcast::error::SendError<()>> =
            env.apps_swapped_tx.send(());
    }
    SessionRetirements { retired, pending }
}

/// The session lists the status body carries: `"<slug> conv <id>"` for what
/// died at the swap and for what is condemned and finishing its turn.
#[derive(Default)]
struct SessionRetirements {
    retired: Vec<String>,
    pending: Vec<String>,
}

/// The user ids of `usernames`, skipping any the users table does not hold.
///
/// A username in `allowed_users` with no row is a config/wiring mismatch that
/// `app_owner` already reports per delivery; a user who has never existed owns
/// no bridge, so their absence from the resolved list denies nothing that
/// exists.
async fn user_ids(env: &ReloadEnv, usernames: &[String]) -> Vec<i64> {
    if usernames.is_empty() {
        return Vec::new();
    }
    let conn = env.messenger.db().lock().await;
    usernames
        .iter()
        .filter_map(|name| {
            brenn_db::auth::user::get_user_by_username(&conn, name).map(|user| user.id)
        })
        .collect()
}

/// Step 6: put every changed agent on the channels the candidate says it reads.
///
/// The entry each subscription joins with is the candidate plan's verbatim, so
/// what the live directory ends up holding is what a fresh boot would have
/// folded. The attach is not an in-memory edit: on an agent's *first*
/// push-enabled subscription it mints the agent's singleton conversation,
/// provisions its chat channel family into the live directory and republishes
/// the agent's roster — the same sequence a runtime `MessageSubscribe` runs, and
/// the same one boot runs for the same entry.
///
/// An agent whose owner moved is re-attached over every push-enabled `App`
/// entry the *live* directory holds for it — its unmoved static entries, the
/// ones just folded, kept dynamic ones and revived ones alike — not only the
/// ones this reload moved: positions are held under the owner's conversation,
/// so a new owner has none until this runs.
async fn start_agent_subscriptions(
    env: &ReloadEnv,
    delta: &PlanDelta,
    planned: &PlannedSubscribers<'_>,
) {
    let live = env.messenger.directory();
    for change in &delta.agents_changed {
        let kind = SubscriberEntryKind::App(change.slug.clone());
        let arriving: HashSet<Uuid> = change.subs_added.iter().map(|(uuid, _)| *uuid).collect();
        planned.fold_onto(live, &kind, "agent", &arriving);
        for (entry, subscriber) in planned.of_principal(&kind) {
            if !subscriber.push_depth.is_push_enabled() {
                continue;
            }
            if !arriving.contains(&entry.uuid) {
                continue;
            }
            env.messenger
                .attach_conversation(&entry.address, &change.slug, subscriber.push_depth)
                .await;
        }
        for (_, address) in &change.subs_added {
            info!(agent = %change.slug, address = %address, "reload: agent subscription started");
        }
        for revived in &change.dynamic.revive {
            // At the row's own depths, which is what boot folds a restored row
            // back in at — the subscription the agent asked for, not the one
            // the document would have given it.
            let row = revived.row.as_ref().unwrap_or_else(|| {
                panic!(
                    "reload commit: agent {:?} has its dynamic subscription to {:?} restored, but \
                     the re-merge carried no durable row for it — a non-durable registration is \
                     registered folded and can only be revoked (host bug)",
                    change.slug, revived.address,
                )
            });
            let applied = live.add_subscriber(
                &revived.channel_uuid,
                brenn_lib::messaging::SubscriberEntry {
                    kind: kind.clone(),
                    push_depth: row.push_depth,
                    retain_depth: row.retain_depth,
                    noise: row.noise,
                    wake_min: Some(row.wake_min),
                },
            );
            assert!(
                applied,
                "reload commit: agent {:?} has its dynamic subscription to {:?} restored, but the \
                 live directory holds no such channel — host bug",
                change.slug, revived.address,
            );
            if row.push_depth.is_push_enabled() {
                env.messenger
                    .attach_conversation(&revived.address, &change.slug, row.push_depth)
                    .await;
            }
            info!(
                agent = %change.slug,
                address = %revived.address,
                "reload: agent dynamic subscription revived",
            );
        }
        if change.owner_changed {
            env.messenger
                .attach_conversation_subscribers_of(&change.slug)
                .await;
            info!(
                agent = %change.slug,
                "reload: the new owner is seated on every push-enabled entry the agent holds",
            );
        }
    }
}

/// Register and spawn a supervisor for every client the candidate adds.
///
/// Before the outgoing step and before the agent swap, so an agent whose new
/// authority names the client finds it registered from the first instant that
/// authority is live, and so the incoming step has a session to subscribe its
/// filters on.
///
/// The handle is built with an **empty** subscription list: the incoming step
/// is about to `subscribe_filter` every one of the client's filters and record
/// each outcome, and a handle pre-loaded with the union would leave those
/// moves unreported. The end state is a fresh boot's — the same filter set on
/// the handle and at the broker.
///
/// Its first connection is a clean start ([`ArrivingFilters::Added`]): a
/// session the broker kept under the slug belongs to an earlier declaration,
/// and its backlog would arrive before the incoming step has added a filter to
/// route it by.
///
/// Between here and the incoming step the handle is registered and connecting,
/// so a publish through it is a normal not-connected outcome.
async fn start_added_clients(env: &ReloadEnv, delta: &PlanDelta) {
    let router: Arc<dyn brenn_mqtt::MqttEventRouter> = env.mqtt_event_router.clone();
    for client in &delta.mqtt_clients.added {
        register_and_spawn(
            &env.mqtt_service,
            Arc::clone(client),
            ArrivingFilters::Added,
            router.clone(),
        )
        .await;
        info!(
            client = %client.identity.slug,
            host = %client.identity.host,
            port = client.identity.port,
            subscriptions = 0,
            "reload: mqtt client supervisor spawned; its first connection is a clean start"
        );
    }
}

/// Which half of a restarted client's resolved value moved, for the journal.
///
/// The headline case this facility adds is a rotated `password_file` or
/// `ca_file` under an unmoved document, where the successor's broker
/// coordinates are the predecessor's: without this field the line says a
/// session was torn down and rebuilt and gives no reason, and the `Failed`
/// health a rejected credential produces afterwards has no antecedent in the
/// journal.
fn what_moved(old: &MqttClientConfig, new: &MqttClientConfig) -> &'static str {
    let identity = old.identity != new.identity;
    let credential = old.password != new.password || old.ca_cert_pem != new.ca_cert_pem;
    match (identity, credential) {
        (true, true) => "identity+credential",
        (true, false) => "identity",
        (false, true) => "credential",
        (false, false) => panic!(
            "reload commit: client {:?} is being restarted with nothing moved — the delta and \
             this comparison disagreeing is a host bug",
            old.identity.slug,
        ),
    }
}

/// Restart every client whose resolved value moved, then stop every one the
/// candidate no longer declares.
///
/// After the agent swap, which is the last step at which anything authorized to
/// name a removed client could have been live: its consumers were retired
/// before the channel walk, its ingress channels all left with it — the planner
/// refuses a binding on an undeclared client — and its ACL-holding agents were
/// swapped. Before the incoming step, so the filter moves land on the handle
/// that will assert them.
///
/// A changed client is swapped into the registry **first** and stopped second,
/// so `get_client` never answers `None` for a slug the document still declares.
/// The successor inherits the predecessor's subscription list — the live union
/// of static and dynamic filters as the outgoing step left it, copied after the
/// predecessor's supervisor has joined so a filter a concurrent subscribe added
/// late is not dropped — and the
/// broker sees an orderly DISCONNECT followed by a CONNECT with the same client
/// id and `clean_start(false)`, so the persistent session resumes and the new
/// supervisor re-asserts every filter on its first connect.
///
/// A removed client ends its session at the broker
/// ([`brenn_mqtt::MqttClientHandle::end_session_and_join`]); one with no
/// connection at the stop leaves the session at the broker until it expires.
///
/// One task per client, all in flight together: a changed client's stop waits
/// up to its `stop_wait_secs` for the outcomes of what its reader has in
/// flight and for its DISCONNECT, and only the stop-then-spawn pair *within*
/// one client is ordered — distinct clients share nothing. Serially, a
/// document re-credentialling K clients against brokers not answering would
/// stretch this step, and the whole commit with it, to K bounds, with no
/// `mqtt:` route installed and no status published until it finished.
/// Concurrently the step is bounded by the largest `stop_wait_secs` among the
/// clients it stops. A removed client's reader was retired earlier in the
/// commit, so its stop here only writes its DISCONNECT. A panic in any of them
/// is carried back out of the join, so a commit-step assertion still takes the
/// process down with its own payload.
async fn restart_changed_and_stop_removed_clients(env: &ReloadEnv, delta: &PlanDelta) {
    let router: Arc<dyn brenn_mqtt::MqttEventRouter> = env.mqtt_event_router.clone();
    let mut sessions = tokio::task::JoinSet::new();
    for new in &delta.mqtt_clients.changed {
        let service = env.mqtt_service.clone();
        let hub = env.mqtt_egress.clone();
        let connection = env.mqtt_connection.clone();
        let router = router.clone();
        let new = Arc::clone(new);
        sessions.spawn(async move {
            let slug = new.identity.slug.clone();
            let old = service.get_client(&slug).unwrap_or_else(|| {
                panic!(
                    "reload commit: client {slug:?} is being restarted but the registry holds \
                     no session for it — {SESSION_INVARIANT}, so it is a host bug",
                )
            });
            let moved = what_moved(&old.config, &new);
            let (host, port) = (new.identity.host.clone(), new.identity.port);
            let successor =
                register_and_spawn(&service, new, ArrivingFilters::Successor(&old), router).await;
            // The predecessor's reader was joined with its session; the
            // successor resumes from the same position on the same channel,
            // and its state is followed from here with the client's previous
            // session unchanged.
            connection.follow(&slug, successor.subscribe_state()).await;
            brenn_mqtt::start_egress_reader(&successor, hub.open(&slug).await.bus);
            // The inherited set lands on the successor after the predecessor's
            // join, so a filter a concurrent subscribe added late is in this
            // count.
            let count = successor.subscriptions.read().await.len();
            info!(
                client = %slug,
                host = %host,
                port = port,
                subscriptions = count,
                moved = moved,
                "reload: mqtt client supervisor restarted"
            );
        });
    }
    for slug in &delta.mqtt_clients.removed {
        let service = env.mqtt_service.clone();
        let slug = slug.clone();
        sessions.spawn(async move {
            service.remove_client(&slug).end_session_and_join().await;
            info!(client = %slug, "reload: removed mqtt client's supervisor stopped");
        });
    }
    join_set_reraising(
        sessions,
        "reload commit: restarting and stopping mqtt sessions",
    )
    .await;
}

/// The outgoing MQTT step, between the descriptions and the channel removals.
///
/// The filter leaves the held set, and its UNSUBSCRIBE is handed to the
/// supervisor, before the route goes. On a broker that returns Subscription
/// Identifiers, a copy already in flight for a withdrawn filter is dropped
/// whether or not the route is still there: its identifier left the client's
/// set with the filter. On a broker that does not, such a copy is routed by
/// topic and finds its route; one that arrives after the route is gone is a
/// benign zero-match drop.
///
/// A `qos` edit is not a withdrawal: the restarted client re-subscribes each
/// filter in place.
///
/// Returns the filters whose withdrawal waits for the client's next
/// connection, for the status body.
async fn mqtt_outgoing(env: &ReloadEnv, delta: &PlanDelta) -> Vec<String> {
    let mut deferred = Vec::new();
    for client in &delta.mqtt.clients {
        for filter in client.leaving() {
            let address = address_of(&client.client, filter);
            let service = &env.mqtt_service;
            let outcome = session_or_bug(
                service.unsubscribe_filter(&client.client, filter).await,
                &client.client,
                &address,
                "unsubscribed",
            );
            if record_unsubscribe(&outcome, &address) {
                deferred.push(address);
            }
        }
    }
    for route in &delta.mqtt.routes_removed {
        let removed = env.mqtt_event_router.remove_route(route.channel_uuid);
        assert!(
            removed,
            "reload commit: mqtt channel {:?} is in the delta but the router holds no route for \
             it — host bug",
            route.channel_address,
        );
        info!(address = %route.channel_address, "reload: mqtt route removed");
    }
    deferred
}

/// The incoming MQTT step, after the channels are in the directory.
///
/// Route before SUBSCRIBE, so the first matching publish after the SUBACK has
/// somewhere to go. A filter a `qos` edit re-subscribes is sent nothing here and
/// its set is not touched: the edit restarted the client, and the successor's
/// connect subscribes every filter it inherited at its own `qos`. The filter is
/// reported from the successor's health, which this step reads after the
/// restart.
async fn mqtt_incoming(env: &ReloadEnv, delta: &PlanDelta) -> MqttCommitReport {
    for route in &delta.mqtt.routes_added {
        let address = route.channel_address.clone();
        // Idempotent on the channel uuid, and the uuid is the plan's, so a
        // `false` here means the table already held a route the plan also
        // wants — which rule 2's added arm refused before the walk.
        let added = env.mqtt_event_router.add_route(route.clone());
        assert!(
            added,
            "reload commit: the router already holds a route for mqtt channel {address:?}, which \
             this reload is adding — host bug",
        );
        info!(address = %address, "reload: mqtt route added");
    }
    let mut report = MqttCommitReport::default();
    let service = &env.mqtt_service;
    for client in &delta.mqtt.clients {
        for filter in client.joining() {
            let address = address_of(&client.client, filter);
            let outcome = session_or_bug(
                service
                    .subscribe_filter(&client.client, filter.clone())
                    .await,
                &client.client,
                &address,
                "subscribed",
            );
            report.record(record_subscribe(&outcome, &address), address);
        }
        let Some(first) = client.resubscribe.first() else {
            continue;
        };
        let session = session_or_bug(
            service.get_client(&client.client),
            &client.client,
            &address_of(&client.client, first),
            "subscribed",
        );
        let (health, _) = session.health_snapshot();
        for filter in &client.resubscribe {
            let address = address_of(&client.client, filter);
            report.record(record_resubscribe(health, &address), address);
        }
    }
    report
}

/// Take every removed endpoint out of the table.
///
/// From this instant a request to one of their mounts is an unrecognized URL.
/// Ordered before the consumers leave so no request can reach the event
/// router's WASM-owner guard for an endpoint whose owner is gone. A removed
/// endpoint's replay guard keeps its component until
/// [`release_retiring_replay_stores`], so an in-flight request that already
/// holds the entry still gets a real replay check.
fn retire_webhook_endpoints(env: &ReloadEnv, delta: &PlanDelta) {
    if delta.webhook.removed.is_empty() {
        return;
    }
    env.webhook.retire(&delta.webhook.removed_slugs());
    for entry in &delta.webhook.removed {
        info!(
            endpoint = %entry.slug(),
            mount = %entry.endpoint.mount,
            "reload: webhook endpoint retired"
        );
    }
}

/// Drop every replay component this reload is taking out of service.
///
/// The store-path namespace is one namespace across the webhook and consumer
/// subsystems, and the planner's uniqueness check is over the candidate alone —
/// so a candidate may hand a retiring endpoint's store path to an arriving
/// consumer, and only this order keeps the two holders from overlapping. Every
/// retiring holder is dropped here, before the first arriving store of either
/// subsystem is opened.
///
/// The lock wait is bounded by one replay `check`, which the replay wall budget
/// bounds. A request that takes the lock afterwards finds an empty slot and
/// answers `503` rather than publishing a message nothing replay-checked.
///
/// # Panics
///
/// On a retiring guard that is already empty. Every guard here is either a
/// removed endpoint's — still holding, since retiring the table entry does not
/// touch the slot — or the old guard of a changed endpoint whose component this
/// reload replaced. An empty one means requests have been answering `503`
/// against an entry nothing replaced, which is a host bug and not a state to
/// walk past.
async fn release_retiring_replay_stores(webhook: &WebhookArrivals) {
    for guard in &webhook.retiring {
        let mut slot = guard.slot.lock().await;
        assert!(
            slot.take().is_some(),
            "reload commit: the retiring replay guard over {} was already empty — host bug",
            guard.store_path.display(),
        );
        info!(
            store_path = %guard.store_path.display(),
            "reload: replay store released"
        );
    }
}

/// Open every arriving replay store, then swap the endpoint table.
///
/// In that order, and after the arriving consumers' stores: `open_store` panics
/// on a path some other component still holds, which past
/// [`release_retiring_replay_stores`] and `retire_consumers` would be a host
/// bug — a component holding a file the planner proved unique.
///
/// The swap is last so that the first request to an added mount finds the
/// channel it publishes to already in the directory and the subscriber that
/// reads it already folded on. For a changed endpoint the old entry serves
/// until the swap.
fn install_webhook_endpoints(env: &ReloadEnv, webhook: &WebhookArrivals) {
    for guard in &webhook.opening {
        let slot = guard
            .slot
            .try_lock()
            .expect("an arriving replay guard is not installed yet, so nothing else holds it");
        let component = slot.as_ref().unwrap_or_else(|| {
            panic!(
                "reload commit: the arriving replay guard over {} carries no component — host bug",
                guard.store_path.display(),
            )
        });
        component.open_store();
        info!(
            store_path = %guard.store_path.display(),
            "reload: replay store opened"
        );
    }
    if webhook.runtimes.is_empty() {
        return;
    }
    for runtime in &webhook.runtimes {
        info!(
            endpoint = %runtime.slug(),
            mount = %runtime.endpoint.mount,
            "reload: webhook endpoint installed"
        );
    }
    env.webhook.install(webhook.runtimes.clone());
}

/// Point every running consumer's record at the tree this reload resolved it
/// out of.
///
/// A consumer whose package moved but whose release did not is deliberately not
/// restarted, so the record it was loaded with still names the versioned tree
/// the previous install staged — a directory the installer prunes. Nothing
/// reads the paths after the load, but the registry is what a later reload
/// compares against and what an operator reads to learn where this process's
/// bytes came from, so it is the new one that is kept.
pub(crate) fn refresh_records(
    registry: &mut ConsumerRegistry,
    records: &HashMap<String, Verified>,
) {
    for (slug, record) in records {
        if let Some(running) = registry.get_mut(slug) {
            running.verified = record.clone();
        }
    }
}

/// Point the served surface asset tree at the roots this reload scanned, and
/// alert on every kind this makes withheld that was not withheld before.
///
/// The alert belongs here and not at the scan: a refused reload changes
/// nothing — the old roots are still being served and nothing is withheld — so
/// an alert raised from a candidate the process never adopted names a state
/// that never existed, and would be raised again at every refused reload, since
/// the "already told" question is asked of the roots being replaced.
///
/// A kind whose mount swapped its symlink onto a fresh versioned tree is
/// byte-for-byte the installation this process is already serving, so nothing
/// about it is refused and nothing about it moves — but the path the cell holds
/// names the tree the installer is about to prune, and `/surface-static` would
/// start answering 404 for every asset under it. Installing the scan's paths is
/// what makes the relocation a relocation.
///
/// Runs on the applied and the unchanged path alike: a byte-identical
/// re-install is exactly the case that produces no delta.
pub(crate) fn refresh_surface_roots(env: &ReloadEnv, roots: brenn_surface_server::SurfaceRoots) {
    let replaced = env.surface_roots();
    // Newly withheld only: a kind withheld before this adoption and after it,
    // over the same record in the same tree, has already been alerted (at boot,
    // or at the reload that first adopted it), and an alert repeated at every
    // reload is one an operator learns to ignore. A re-installed bundle whose
    // record this host still does not read is not that case: the operator acted
    // on the first alert and the kind is still dead, which is the one moment
    // they most need told — so the "already said" question is asked of the
    // record and the tree, not of the kind name.
    let newly_withheld: Vec<brenn_surface_server::WithheldKind> = roots
        .withheld
        .iter()
        .filter(|(kind, held)| {
            replaced
                .withheld
                .get(*kind)
                .is_none_or(|before| before.record_v != held.record_v || before.root != held.root)
        })
        .map(|(_, held)| held.clone())
        .collect();
    *env.surface_roots
        .write()
        .expect("the surface-roots lock is held only for a clone and a swap") = Arc::new(roots);
    for held in newly_withheld {
        env.alert_dispatcher.alert(
            brenn_obs::alerting::AlertSeverity::Warning,
            brenn_surface_server::WITHHELD_ALERT_TITLE.to_string(),
            held.alert_body(),
        );
    }
}

/// Log one UNSUBSCRIBE outcome and say whether its withdrawal waits for the
/// client's next connection: the status body's `mqtt_unsubscribe_deferred`.
///
/// Both outcomes are a success *in this process*: the filter is out of the
/// held set, so brenn's own ingress set is the planned one. On the deferred
/// one the client has no connection; the filter stays asserted and the next
/// connection that finds the broker's session withdraws it.
fn record_unsubscribe(outcome: &IngressUnsubscribeOutcome, address: &str) -> bool {
    match outcome {
        IngressUnsubscribeOutcome::UnsubscribedLive => {
            info!(address = %address, "reload: mqtt filter unsubscribed");
            false
        }
        IngressUnsubscribeOutcome::DeferredDisconnected => {
            info!(
                address = %address,
                "reload: mqtt filter withdrawn at the client's next connection"
            );
            true
        }
    }
}

/// Where one SUBSCRIBE's filter belongs in the status body.
#[derive(Debug, PartialEq, Eq)]
enum SubscribeReport {
    /// The broker has it now.
    AtBroker,
    /// The broker does not have it and a reconnect in this process will assert
    /// it: `mqtt_deferred`.
    Deferred,
    /// The broker does not have it and nothing in this process will assert it:
    /// `mqtt_failed`.
    Failed,
}

/// The same for a SUBSCRIBE: the filter is in the reconnect-survival set in all
/// four outcomes, and the three that did not reach the broker now are what the
/// status body reports — as `mqtt_deferred` where a reconnect is coming, as
/// `mqtt_failed` where the supervisor has stopped retrying.
///
/// Never a refusal and never a panic, for the reason `record_unsubscribe` is
/// not either: the walk is past the point where anything may decline.
fn record_subscribe(outcome: &IngressSubscribeOutcome, address: &str) -> SubscribeReport {
    match outcome {
        IngressSubscribeOutcome::SubscribedLive => {
            info!(address = %address, "reload: mqtt filter subscribed");
            SubscribeReport::AtBroker
        }
        IngressSubscribeOutcome::DeferredDisconnected => {
            info!(address = %address, "reload: mqtt filter subscribed on reconnect");
            SubscribeReport::Deferred
        }
        IngressSubscribeOutcome::ClientFailed(reason) => {
            // The supervisor has stopped retrying, so there is no reconnect to
            // defer to: this filter will not reach the broker until the
            // client's block is edited, which restarts its supervisor. The
            // filter is registered, so the reload applied — but an operator
            // reading `mqtt_deferred` would wait for a convergence that is not
            // coming, which is why this one is reported in a list of its own.
            warn!(
                address = %address,
                %reason,
                "reload: mqtt filter registered but its client's session has failed \
                 authoritatively; nothing will be subscribed until the client is fixed and \
                 reloaded"
            );
            SubscribeReport::Failed
        }
        IngressSubscribeOutcome::SendFailed(error) => {
            warn!(address = %address, %error, "reload: mqtt SUBSCRIBE send failed");
            SubscribeReport::Deferred
        }
    }
}

/// Where a filter a `qos` edit re-subscribes belongs in the status body, from
/// the health of the restarted client whose connect subscribes it: connected,
/// the connect has sent it or is sending it; disconnected, the next connect
/// sends it; failed, nothing will until the client is fixed.
fn record_resubscribe(health: ConnectorHealthLabel, address: &str) -> SubscribeReport {
    match health {
        ConnectorHealthLabel::Connected => {
            info!(address = %address, "reload: mqtt filter re-subscribed by the client's connect");
            SubscribeReport::AtBroker
        }
        ConnectorHealthLabel::Disconnected => {
            info!(address = %address, "reload: mqtt filter re-subscribed on reconnect");
            SubscribeReport::Deferred
        }
        ConnectorHealthLabel::Failed => {
            warn!(
                address = %address,
                "reload: mqtt filter carried, but its client's session has failed \
                 authoritatively; nothing will be subscribed until the client is fixed and \
                 reloaded"
            );
            SubscribeReport::Failed
        }
    }
}

/// Why a missing broker session is a host bug in this walk and not a state the
/// document could have asked for.
const SESSION_INVARIANT: &str = "every `mqtt:` address a plan can carry names a declared client, \
                                 and a declared client has a session";

/// One broker-subscription move's outcome, or the host bug of the named client
/// having no session. `verb` is the past participle for the direction —
/// `"subscribed"` or `"unsubscribed"`.
fn session_or_bug<T>(outcome: Option<T>, client: &str, address: &str, verb: &str) -> T {
    outcome.unwrap_or_else(|| {
        panic!(
            "reload commit: {address} is being {verb} but client {client:?} has no broker \
             session — {SESSION_INVARIANT}, so it is a host bug"
        )
    })
}

/// Everything prepare built for the walk to install: the consumers it loaded,
/// what each candidate consumer's package binds to, the surface half, and the
/// webhook half. All of it built before anything could be refused, so none of
/// it can fail here — which is why it travels as one value rather than as four
/// more parameters.
pub(crate) struct CommitArtifacts<'a> {
    /// One loaded component per consumer the delta adds or changes, by slug.
    pub loaded: Vec<(String, LoadedConsumer)>,
    /// What every candidate consumer resolved to, by slug; the registry adopts
    /// these at the end of the walk.
    pub records: &'a HashMap<String, Verified>,
    pub surfaces: SurfaceCommit<'a>,
    pub webhook: &'a WebhookArrivals,
}

/// Everything the walk's surface steps install: the scanned asset roots, the
/// arriving runtimes, and the documents to republish. All of it built in
/// prepare, so none of it can fail here.
pub(crate) struct SurfaceCommit<'a> {
    /// The asset roots this reload's scan resolved, installed in the cell
    /// `/surface-static` reads whether or not any surface moved.
    pub roots: &'a brenn_surface_server::SurfaceRoots,
    /// One runtime per arriving surface, by slug.
    pub runtimes: &'a HashMap<String, Arc<SurfaceRuntime>>,
    /// The description and bindings documents to republish, and the
    /// surface-description registrations to swap before publishing them.
    pub docs: &'a SurfaceDocs,
    /// `[surface_description] prefix`, which roots the status channel an
    /// arriving surface's `disconnected` stamp is written to.
    pub prefix: &'a str,
}

/// Step 2: take every retired and replaced surface out of service.
///
/// The runtime leaves the table first, so no attach lands on
/// a surface that is about to lose its wiring — a replaced slug is marked
/// reconfiguring and answers `503` until step 6 installs its successor, a
/// retired one answers `404` because that is the truth about it. The live
/// sessions are then asked to close and awaited, so each page leaves through
/// its own detach path and publishes the terminal stamp it owes. Only then do
/// the registration, the binding and the budgets go, for a surface that is
/// leaving for good; a replaced one keeps all three until step 6 overwrites
/// them, so no window exists in which a publish finds a surface half-wired.
/// Between the sessions going quiet and the registration going, the port
/// channels this reload removes that the surface's instances own are closed.
///
/// Every surface is marked and signalled before any of them is waited on.
/// Nothing orders the departing surfaces against each other, and the whole
/// reload is stalled for the length of this step, so the window is the longest
/// surface's socket close rather than the sum of them — which is what a kind
/// upgrade, promoting every surface mounting it, would otherwise pay.
async fn retire_surfaces(env: &ReloadEnv, delta: &PlanDelta) {
    let live = env.messenger.directory();
    let departing = departing_surfaces(delta);
    for bound in &delta.mqtt_bound.removed {
        let Some(surface) = bound.owner.surface() else {
            continue;
        };
        assert!(
            departing.iter().any(|(s, _)| s.slug == surface),
            "reload commit: the port channel {:?} is removed but its surface {surface:?} is not \
             departing — a binding's channel moving changes the surface's resolved outputs, so \
             this is a host bug",
            bound.address,
        );
    }

    for (surface, reason) in &departing {
        let slug = surface.slug.as_str();
        match reason {
            SurfaceCloseReason::Retired => env.surfaces.retire(slug),
            SurfaceCloseReason::Reconfigured => env.surfaces.begin_reconfigure(slug),
        }
        let asked = env.attach_registry.close_all(slug, &reason.close());
        info!(slug = %slug, sessions = asked, "reload: surface sessions asked to close");
    }

    for (surface, reason) in &departing {
        let slug = surface.slug.as_str();
        let kind = SubscriberEntryKind::Surface(slug.to_string());
        report_while("surface sessions", slug, sessions_quiet(env, slug, reason)).await;
        // No page of this surface can publish now, and its registration still
        // carries the authority the `dropped` statuses are published on.
        close_port_channels_of(env, delta, |owner| owner.surface() == Some(slug)).await;

        if *reason == SurfaceCloseReason::Retired {
            env.router.retire_delivery_binding(&kind);
            env.messenger.retire_subscriber_registration(&kind);
            env.messenger
                .remove_attach_send_budgets(AttachScope::surface(slug));
        }

        // Every entry the old value folded into, whether or not the channel
        // itself moved: a replaced surface's entries are re-derived from the
        // candidate's plan in step 6, and a retired one's are simply gone.
        //
        // By channel, not by binding: `wire_subscriptions` carries one entry
        // per (instance, channel) and the directory folds a surface onto a
        // channel once, so two components of one surface reading one channel
        // are one subscriber to remove.
        let mut unfolded: HashSet<Uuid> = HashSet::new();
        for sub in &surface.wire_subscriptions {
            let uuid = sub.subscription.channel_uuid;
            if !unfolded.insert(uuid) {
                continue;
            }
            assert!(
                live.remove_subscriber(&uuid, &kind).is_some(),
                "reload commit: surface {slug:?} was planned as a subscriber of channel {:?} and \
                 the live directory does not hold it there — host bug",
                sub.subscription.channel_address,
            );
        }
        info!(slug = %slug, "reload: surface retired");
    }
}

/// Resolves once nothing under `slug` is attached or still draining.
///
/// Polled rather than signalled: each session exits through its own task, and
/// the registry going quiet is the only fact this step needs. The wait is
/// unbounded, and [`report_while`] is what names a socket the OS will not close
/// rather than stepping over it and installing a new runtime while an old page
/// still holds the old one.
///
/// The close is re-asked on every pass, not only once before the loop. The
/// surface door resolves the runtime before it registers its session, so a
/// handler that passed that lookup before this step marked the slug can still
/// register after [`AttachRegistry::close_all`] took its snapshot; a session
/// nobody asked to leave would then hold this wait open until its user closed
/// the tab. Asking again is documented as harmless, and it is what makes the
/// wait independent of the door's internal ordering.
async fn sessions_quiet(env: &ReloadEnv, slug: &str, reason: &SurfaceCloseReason) {
    while !env.attach_registry.is_quiet(slug) {
        env.attach_registry.close_all(slug, &reason.close());
        tokio::time::sleep(SESSION_CLOSE_POLL_INTERVAL).await;
    }
}

/// How often the wait above re-reads the registry.
const SESSION_CLOSE_POLL_INTERVAL: std::time::Duration = std::time::Duration::from_millis(20);

/// Step 5b: install the surface-description participants' new registrations.
///
/// Swapped under one lock, as an arriving surface's own registration is: both
/// participants are pushed unconditionally by the planner, so the key is always
/// live, and a replace leaves no moment in which it resolves "gone".
///
/// Runs on a removal-only delta too — the specs lose a matcher then, and the
/// oracle's standard is the registrations a fresh boot of the candidate builds.
fn swap_surface_registrations(env: &ReloadEnv, docs: &SurfaceDocs) {
    for (kind, registration) in &docs.registrations {
        env.messenger
            .replace_subscriber_registration(kind, registration.clone());
        info!(participant = ?kind, "reload: surface-description registration swapped");
    }
}

/// Step 5c: republish the documents prepare built.
///
/// Under the two boot identities, which step 5b has just widened to admit every
/// address in the set. Publishing before the arriving runtimes exist is safe
/// and deliberate: the channels are in the directory as of step 3, every one of
/// them is retained, and no page can attach to an arriving surface until step 6
/// inserts its runtime — so the kernel reads a retained document on attach,
/// exactly as at boot.
///
/// # Panics
///
/// On any publish that is not `Ok`. Prepare size-checked every body against the
/// same ceiling the publisher enforces and step 5b installed the writer, so
/// what is left is a host bug in a walk that is past declining.
async fn publish_surface_docs(env: &ReloadEnv, docs: &SurfaceDocs) {
    if let Err((address, outcome)) = brenn_surface_server::description::try_publish_description(
        &env.messenger,
        &docs.description,
    )
    .await
    {
        panic!(
            "reload commit: publishing the surface description document onto {address} returned \
             {outcome:?} — prepare proved the body publishable and step 5b installed the writer, \
             so this is a host bug"
        );
    }
    if let Err((address, outcome)) =
        brenn_surface_server::bindings_doc::try_publish_bindings_documents(
            &env.messenger,
            &docs.bindings,
        )
        .await
    {
        panic!(
            "reload commit: publishing the surface bindings document onto {address} returned \
             {outcome:?} — prepare proved the body publishable and step 5b installed the writer, \
             so this is a host bug"
        );
    }
    for (address, _) in docs.description.iter().chain(docs.bindings.iter()) {
        info!(address = %address, "reload: surface document republished");
    }
}

/// Step 6: put every arriving and replaced surface into service.
///
/// The wiring goes in before the runtime, in boot's order: the registration
/// first, because a delivery gate that finds a subscriber without one treats it
/// as a host bug; then the subscriber entries, taken verbatim from the
/// candidate's plan so the entry a surface joins a channel with is the one a
/// fresh boot would have folded; then the send budgets and the delivery
/// binding; then, for a surface that did not exist a moment ago, the
/// `disconnected` stamp boot writes for every surface it configures. The
/// runtime lands last, which is the write that reopens the door.
async fn start_surfaces(
    env: &ReloadEnv,
    plan: &MessagingPlan,
    delta: &PlanDelta,
    arriving: &SurfaceCommit<'_>,
    planned: &PlannedSubscribers<'_>,
) {
    let live = env.messenger.directory();
    for (surface, arrival) in crate::reload::surfaces::arriving(&delta.surfaces) {
        let slug = surface.slug.as_str();
        let kind = SubscriberEntryKind::Surface(slug.to_string());
        let registration = plan.registrations.get(&kind).cloned().unwrap_or_else(|| {
            panic!(
                "reload commit: the plan carries no subscriber registration for surface \
                 {slug:?} — every resolved surface has one, so this is a host bug"
            )
        });
        // Step 2 keeps the registration, binding, and budgets for a replaced
        // surface, so the registration is swapped in place — never absent — and
        // the binding, whose value is the same constant for every surface, is
        // left standing.
        let added = arrival == Arrival::Added;
        match added {
            true => env
                .messenger
                .register_subscriber_registration(kind.clone(), registration),
            false => env
                .messenger
                .replace_subscriber_registration(&kind, registration),
        }

        planned.fold(live, &kind, "surface");

        env.messenger.set_attach_send_budgets(
            AttachScope::surface(slug),
            brenn_messaging::attach_principal_budgets(
                AttachScope::surface(slug),
                surface.principal_send_budgets().collect(),
            ),
        );
        if added {
            env.router.register_surface_delivery_routes(surface);
        }

        let runtime = arriving.runtimes.get(slug).cloned().unwrap_or_else(|| {
            panic!(
                "reload commit: surface {slug:?} is arriving but prepare built no runtime for it \
                 — host bug"
            )
        });
        if added {
            brenn_surface_server::telemetry::publish_boot_disconnected_stamps(
                &env.messenger,
                arriving.prefix,
                std::slice::from_ref(surface),
                env.messenger.ring_epoch(),
            )
            .await;
        }
        env.surfaces.install(slug.to_string(), runtime);
        info!(slug = %slug, "reload: surface started");
    }
}

/// The surfaces leaving service, each with the reason its pages are told.
///
/// A replacement's old value is what is walked: the entries to unfold and the
/// sessions to close are the running surface's, not its successor's.
fn departing_surfaces(
    delta: &PlanDelta,
) -> Vec<(
    &brenn_lib::messaging::config::ResolvedSurface,
    SurfaceCloseReason,
)> {
    delta
        .surfaces
        .removed
        .iter()
        .map(|surface| (surface, SurfaceCloseReason::Retired))
        .chain(
            delta
                .surfaces
                .changed
                .iter()
                .map(|change| (&change.old, SurfaceCloseReason::Reconfigured)),
        )
        .collect()
}

/// Step 1: take every departing and replaced consumer out of service.
///
/// The order inside is load-bearing. The directory entries go first, so no new
/// snapshot names the consumer and no further wake is raised for it. The stop
/// signal and the join come next, so the activation in flight finishes and its
/// publishes go out — they were owed to the old document, and they are made
/// under a registration that is still live, so they are ACL-checked and
/// delivered as any other. The port channels this reload removes that the
/// consumer publishes on are closed next, while its registration still
/// carries the authority their `dropped` statuses are published on. Only then
/// do the binding and the registration become tombstones, which is what makes
/// a wake still in flight resolve "gone" instead of tearing the process down.
async fn retire_consumers(
    env: &ReloadEnv,
    registry: &mut ConsumerRegistry,
    plan: &MessagingPlan,
    delta: &PlanDelta,
) {
    let departing = departing(delta);
    for bound in &delta.mqtt_bound.removed {
        let PortOwner::Consumer(consumer) = &bound.owner else {
            continue;
        };
        assert!(
            departing.contains(consumer),
            "reload commit: the port channel {:?} is removed but its consumer {consumer:?} is \
             not departing — a binding's channel moving changes its consumer, so this is a host \
             bug",
            bound.address,
        );
    }
    for slug in departing {
        let kind = SubscriberEntryKind::Wasm(slug.clone());
        let live = env.messenger.directory();

        // Where it was subscribed, read before the entries are edited: the
        // positions it holds are on exactly these channels.
        let was_on: Vec<(Uuid, String)> = live
            .list()
            .iter()
            .filter(|entry| holds(entry, &kind))
            .map(|entry| (entry.uuid, entry.address.clone()))
            .collect();
        for (uuid, address) in &was_on {
            assert!(
                live.remove_subscriber(uuid, &kind).is_some(),
                "reload commit: consumer {slug:?} was read as a subscriber of channel \
                 {address:?} and the directory no longer holds it there — host bug",
            );
        }

        let running = registry.remove(&slug).unwrap_or_else(|| {
            panic!(
                "reload commit: consumer {slug:?} is in the delta but not in the registry — the \
                 delta was computed against what is running, so this is a host bug"
            )
        });
        let RunningConsumer {
            component, handle, ..
        } = running;
        stop_and_report(&slug, handle).await;
        close_port_channels_of(
            env,
            delta,
            |owner| matches!(owner, PortOwner::Consumer(consumer) if *consumer == slug),
        )
        .await;
        // The component holds the consumer's KV store open, and the store file
        // admits one holder. Dropping it here — after the task that shares it
        // has joined — is what lets a replacement under the same slug open the
        // same file when it starts.
        drop(component);

        env.router.retire_delivery_binding(&kind);
        env.messenger.retire_subscriber_registration(&kind);
        if let Some(grants) = &env.tool_caller_grants {
            grants.remove_caller(ParticipantId::for_wasm(&slug).as_str());
        }

        // The cursor rows a fresh boot of the candidate would reap as orphans,
        // and only those: a position on a channel the candidate still has this
        // consumer reading is what a restart carries over, so a replaced
        // consumer resumes where it was rather than re-reading the retained
        // tail. A removed consumer keeps none, because the candidate holds no
        // subscription of its at all.
        let keeping: HashSet<Uuid> = plan
            .directory
            .list()
            .iter()
            .filter(|entry| holds(entry, &kind))
            .map(|entry| entry.uuid)
            .collect();
        let participant = ParticipantId::for_wasm(&slug);
        for (uuid, address) in &was_on {
            if !keeping.contains(uuid) {
                env.messenger.detach_subscriber(address, &participant).await;
            }
        }
        info!(slug = %slug, "reload: consumer retired");
    }
}

/// How often a wait that has not finished is named in the journal.
const STOP_WAIT_REPORT_INTERVAL: std::time::Duration = std::time::Duration::from_secs(30);

/// Stop one consumer's task and wait for it, saying so while the wait lasts.
///
/// The wait is unbounded on purpose — a drain step that has begun runs to
/// completion, and cutting it short would drop publishes the old document was
/// owed. A guest that wedges anyway wedges this await, and with it every later
/// trigger, since the driver decides one reload at a time. So the wait is
/// reported rather than worked around: the slug is in the journal before the
/// await, and again every [`STOP_WAIT_REPORT_INTERVAL`] until it returns, which
/// is what turns "reload does nothing" into a name and an elapsed time.
async fn stop_and_report(slug: &str, handle: ConsumerHandle) {
    report_while("consumer", slug, handle.stop_and_join()).await;
}

/// Await `waiting`, naming `what` and `slug` in the journal until it resolves.
///
/// The one implementation of the reload's unbounded-but-reported wait, shared
/// by the consumer stop and the surface session close: both are waits on
/// something outside this process's control, both stall the whole reload, and
/// an operator watching the journal during one has to be told the same three
/// things.
///
/// Returns only when `waiting` does. The tick arm is a report and never an
/// exit: for a consumer, returning early would drop the component — and with it
/// the consumer's KV store handle — while the task that shares it is still
/// alive, so a replacement under the same slug could not open the store; for a
/// surface, it would install a new runtime while an old page still holds the
/// old one.
async fn report_while(what: &str, slug: &str, waiting: impl Future<Output = ()>) {
    info!(slug = %slug, "reload: waiting for {what} to finish");
    let since = std::time::Instant::now();
    let mut waiting = std::pin::pin!(waiting);
    let mut ticks = tokio::time::interval(STOP_WAIT_REPORT_INTERVAL);
    // The first tick completes immediately; it is this moment, already logged.
    ticks.tick().await;
    loop {
        tokio::select! {
            () = &mut waiting => return,
            _ = ticks.tick() => warn!(
                slug = %slug,
                waited_secs = since.elapsed().as_secs(),
                "reload: {what} still has not finished"
            ),
        }
    }
}

/// Step 2a: the entries that differ only in their description.
///
/// Metadata, so it is set in place: the entry keeps its uuid, its tuning and
/// every subscriber on it, and no consumer is restarted. A durable entry's row
/// is re-upserted; the resume epoch must be preserved.
async fn describe_channels(env: &ReloadEnv, delta: &PlanDelta) {
    let live = env.messenger.directory();
    let mut rows = Vec::new();
    for entry in &delta.channels_described {
        let applied = live.set_description(&entry.uuid, entry.description.clone());
        assert!(
            applied,
            "reload commit: channel {:?} took a description update but is not in the live \
             directory",
            entry.address,
        );
        if entry.capabilities().durable {
            let updated = live.by_uuid(&entry.uuid).expect("just described");
            rows.push(ChannelEntry::clone(&updated));
        }
        info!(address = %entry.address, "reload: channel described");
    }
    upsert(&env.messenger, &rows).await;
}

/// Step 2b: the entries the candidate does not have, and the old side of every
/// entry that moved.
///
/// A non-durable entry's ring goes with it — that is where its messages lived —
/// and so do the send-rate buckets every sender holds against it, which were
/// built at the departing entry's rate. A durable entry's row stays:
/// `upsert_channels`' contract is that a UUID the config no longer names is kept
/// for an operator to delete deliberately, which is what a restart does with it,
/// so it is what a reload does with it.
///
/// A durable dynamic subscription row on a leaving entry is left where it is,
/// and journalled here rather than in the status body: nothing about it moved.
/// The line is the boot merge's own, at the boot merge's level, because the
/// state is identical — anything watching the journal for a dormant
/// subscription has to see a reload-produced one too.
/// Every row that reaches this walk is one both dynamic refusals deliberately
/// passed over — a folded row's channel is rule 2's refusal and a dormant row
/// on a reconstructible address is the other's, and either would have stopped
/// the reload at prepare — so what is left is the dormant row on a removed
/// operator-declared channel, which a fresh boot of the candidate holds dormant
/// with its cursor. Logged at commit and not at prepare because prepare may
/// still refuse for another reason, and a "left dormant" line for a reload that
/// changed nothing would be false.
fn remove_channels(env: &ReloadEnv, delta: &PlanDelta) {
    let live = env.messenger.directory();
    let mut forgotten: Vec<Uuid> = Vec::new();
    for entry in delta.leaving() {
        let removed = live.remove_channel(&entry.uuid);
        assert!(
            removed,
            "reload commit: channel {:?} is in the delta but not in the live directory",
            entry.address,
        );
        if !entry.capabilities().durable {
            env.messenger.ring_stores().deregister(&entry.uuid);
        }
        forgotten.push(entry.uuid);
        info!(address = %entry.address, "reload: channel removed");
        for row in delta
            .dynamic_observed
            .rows
            .iter()
            .filter(|row| row.channel_uuid == entry.uuid)
        {
            DormantSubscription {
                channel_uuid: row.channel_uuid,
                app_slug: row.app_slug.clone(),
                channel_address: entry.address.clone(),
            }
            .warn();
        }
    }
    env.messenger.forget_send_rate_buckets(&forgotten);
}

/// Step 3: the entries the candidate has and the baseline did not, and the new
/// side of every entry that moved.
///
/// Each goes in with no subscribers. Rule 1 of the convergibility rules has
/// already established that every subscriber on a channel-delta entry is a
/// consumer, surface or agent the delta also moves, or the tool executor on an
/// added tool's request channel, and a later step folds each of those in — so
/// an entry that arrives empty here is an entry that is complete here.
///
/// A dormant durable dynamic subscription row on an *arriving* uuid is the
/// mirror of the removal walk above, and the one case that reaches it is a
/// channel this reload re-declares under a row an earlier reload left dormant.
/// A declared durable channel's uuid is derived from its address unless the
/// document pins one, so the re-declared block lands on the same uuid the row
/// names; a pin that moves it is refused before any of this runs, because the
/// address already belongs to another channel row. A fresh boot of this
/// document re-classifies such a row — folding it, holding it dormant, or
/// deleting it where the candidate declares a static subscription — and this
/// reload re-classifies only the last of those, so the rest wait for a restart.
/// Journalled at the one moment the operator is looking, because they just
/// re-declared the block and expect delivery to resume.
async fn add_channels(env: &ReloadEnv, delta: &PlanDelta) {
    let live = env.messenger.directory();
    let arriving: Vec<ChannelEntry> = delta
        .joining()
        .map(|entry| {
            let mut fresh = ChannelEntry::clone(entry);
            fresh.subscribers.clear();
            fresh
        })
        .collect();
    // The row before the directory entry, as at boot: an existing row keeps its
    // resume epoch, so a channel that was retuned rather than renamed keeps its
    // history.
    let rows: Vec<ChannelEntry> = arriving
        .iter()
        .filter(|entry| entry.capabilities().durable)
        .cloned()
        .collect();
    upsert(&env.messenger, &rows).await;
    for entry in arriving {
        if !entry.capabilities().durable {
            env.messenger.ring_stores().register(&entry);
        }
        info!(address = %entry.address, "reload: channel added");
        for row in delta
            .dynamic_observed
            .rows
            .iter()
            .filter(|row| row.channel_uuid == entry.uuid)
            .filter(|row| !pruned_here(delta, row.channel_uuid, &row.app_slug))
        {
            warn!(
                channel_uuid = %row.channel_uuid,
                channel = %entry.address,
                app = %row.app_slug,
                "reload: dynamic subscription still dormant — the channel is declared again but \
                 the reload does not re-classify the row against it; a restart does, and folds \
                 it back in if the agent's policy still authorizes delivery here",
            );
        }
        live.add_channel(entry);
    }
}

/// Whether this reload deleted the dynamic row for `(channel, agent)` because
/// the candidate declares a static subscription in its place.
///
/// The row is still in `dynamic_observed`, which is the set prepare classified
/// against, so the "still dormant" line has to ask: a pruned row is gone and
/// the static entry the arrival step folds in is what serves the channel.
fn pruned_here(delta: &PlanDelta, channel_uuid: Uuid, app_slug: &str) -> bool {
    delta
        .agents_changed
        .iter()
        .filter(|change| change.slug == app_slug)
        .flat_map(|change| &change.dynamic.prune)
        .any(|pruned| pruned.channel_uuid == channel_uuid)
}

/// Step 4: put every arriving and replaced consumer into service.
///
/// The wiring is registered before the task exists, in the order boot uses: the
/// registration first, because a delivery gate that finds a subscriber without
/// one treats it as a host bug; then the subscriber entries, taken from the
/// plan rather than re-derived, so the entry this consumer joins a channel with
/// is byte-for-byte the one a fresh boot would have folded; then the delivery
/// binding, so a wake raised while the task is coming up has somewhere to land;
/// then
/// the position, which primes behind the retained tail exactly as at boot; and
/// only then the task.
async fn start_consumers(
    env: &ReloadEnv,
    registry: &mut ConsumerRegistry,
    plan: &MessagingPlan,
    delta: &PlanDelta,
    loaded: Vec<(String, LoadedConsumer)>,
    planned: &PlannedSubscribers<'_>,
) {
    let mut loaded: HashMap<String, LoadedConsumer> = loaded.into_iter().collect();
    let live = env.messenger.directory();

    for slug in arriving(delta) {
        let kind = SubscriberEntryKind::Wasm(slug.clone());
        let consumer = plan
            .wasm_consumers
            .iter()
            .find(|consumer| consumer.slug == slug)
            .unwrap_or_else(|| {
                panic!(
                    "reload commit: consumer {slug:?} is in the delta but not in the plan it was \
                     computed from — host bug"
                )
            });
        let registration = plan.registrations.get(&kind).cloned().unwrap_or_else(|| {
            panic!(
                "reload commit: the plan carries no subscriber registration for consumer \
                 {slug:?} — every resolved consumer has one, so this is a host bug"
            )
        });
        env.messenger
            .register_subscriber_registration(kind.clone(), registration);

        planned.fold(live, &kind, "consumer");

        let one = loaded.remove(&slug).unwrap_or_else(|| {
            panic!(
                "reload commit: consumer {slug:?} is arriving but prepare loaded no component for \
                 it — host bug"
            )
        });
        env.router.register_delivery_binding(
            kind.clone(),
            DeliveryBinding::WasmConsumer {
                notify: one.notify.clone(),
                sync: one.sync_tx.clone(),
            },
        );
        if let Some(grants) = &env.tool_caller_grants {
            // Off the plan, which is the one derivation of this table: a caller
            // the plan does not name may address no tool, and withdrawing it is
            // how a consumer that lost its grants stops being able to.
            let caller = ParticipantId::for_wasm(&slug).as_str().to_owned();
            match plan.tool_caller_grants.get(&caller) {
                Some(granted) => grants.set_caller(caller, granted.clone()),
                None => grants.remove_caller(&caller),
            }
        }

        let participant = ParticipantId::for_wasm(&slug);
        for input in &consumer.inputs {
            // Must match the depth the port's window reads at, or the first
            // read retunes the cursor. Resolution has already refused anything
            // above the ceiling, so a miss here is a resolution bug.
            let push_depth = input.sub.push_depth;
            assert!(
                matches!(push_depth, Depth::Bounded(n) if n <= brenn_activation::WINDOW_DEPTH_CEILING),
                "reload: consumer {slug:?} port {:?} resolved to push_depth {push_depth:?}, above \
                 the window ceiling ({})",
                input.port,
                brenn_activation::WINDOW_DEPTH_CEILING,
            );
            // The `Attached` verdict is not read here: whether this attach
            // primed a fresh position or carried one over, the consumer's mount
            // activation windows and advances every port from its task's first
            // instruction, so a primed backlog is drained before any kick raised
            // here could land.
            env.messenger
                .attach_subscriber(&input.sub.channel_address, &slug, &participant, push_depth)
                .await;
        }

        registry.insert(
            slug.clone(),
            start_consumer(
                one,
                consumer,
                &env.messenger,
                &env.alert_dispatcher,
                &env.provider_runtime,
            ),
        );
        info!(slug = %slug, "reload: consumer started");
    }

    assert!(
        loaded.is_empty(),
        "reload commit: prepare loaded components nothing started ({:?}) — host bug",
        loaded.keys().collect::<Vec<_>>(),
    );
}

/// The consumers leaving service: removed outright, or replaced by a new
/// instance under the same slug.
fn departing(delta: &PlanDelta) -> Vec<String> {
    delta
        .consumers_removed
        .iter()
        .chain(delta.consumers_changed.iter())
        .cloned()
        .collect()
}

/// The consumers entering service: added outright, or the replacement half of a
/// change.
fn arriving(delta: &PlanDelta) -> Vec<String> {
    delta
        .consumers_added
        .iter()
        .chain(delta.consumers_changed.iter())
        .cloned()
        .collect()
}

/// Whether an entry carries this subscriber.
fn holds(entry: &ChannelEntry, kind: &SubscriberEntryKind) -> bool {
    entry
        .subscribers
        .iter()
        .any(|sub| sub.kind.same_principal(kind))
}

/// Write the durable rows of `entries`, if there are any.
async fn upsert(messenger: &Arc<Messenger>, entries: &[ChannelEntry]) {
    if entries.is_empty() {
        return;
    }
    let conn = messenger.db().lock().await;
    brenn_messaging_store::db::upsert_channels(&conn, entries);
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    /// A filter a `qos` edit re-subscribes is reported from the restarted
    /// client's health: deferred on a disconnected session, failed on a failed
    /// one, and neither on a connected one.
    #[test]
    fn a_resubscribed_filter_lands_where_its_clients_health_puts_it() {
        assert_eq!(
            record_resubscribe(ConnectorHealthLabel::Connected, "mqtt:ha:a/b"),
            SubscribeReport::AtBroker
        );
        assert_eq!(
            record_resubscribe(ConnectorHealthLabel::Disconnected, "mqtt:ha:a/b"),
            SubscribeReport::Deferred
        );
        assert_eq!(
            record_resubscribe(ConnectorHealthLabel::Failed, "mqtt:ha:a/b"),
            SubscribeReport::Failed
        );
    }

    /// Every SUBSCRIBE outcome is a success, and the status body sorts them
    /// three ways: at the broker, coming on a reconnect, and coming only after
    /// an operator fixes the client. A mapping that put the live arm on a list
    /// would make an operator read a converged reload as a pending one; one
    /// that put the failed arm on `mqtt_deferred` would have them wait forever.
    #[test]
    fn each_subscribe_outcome_lands_in_its_own_status_list() {
        assert_eq!(
            record_subscribe(&IngressSubscribeOutcome::SubscribedLive, "mqtt:ha:a/b"),
            SubscribeReport::AtBroker
        );
        assert_eq!(
            record_subscribe(
                &IngressSubscribeOutcome::DeferredDisconnected,
                "mqtt:ha:a/b"
            ),
            SubscribeReport::Deferred
        );
        assert_eq!(
            record_subscribe(
                &IngressSubscribeOutcome::ClientFailed("bad user name or password".to_string()),
                "mqtt:ha:a/b",
            ),
            SubscribeReport::Failed
        );
        // A send failure on a dying event loop is the reconnect's to retry.
        assert_eq!(
            record_subscribe(
                &IngressSubscribeOutcome::SendFailed("the request channel is closed".to_string()),
                "mqtt:ha:a/b",
            ),
            SubscribeReport::Deferred
        );
    }

    /// The restart reason the journal carries, one assertion per arm.
    ///
    /// The field is the only operator-facing account of *why* a session was
    /// torn down and rebuilt mid-flight, and the credential arm is the headline
    /// case: nothing in the document moved, so a line without it is a restart
    /// with no antecedent and the `Failed` health a rejected credential
    /// produces afterwards has none either. Swap two arms and every reload case
    /// stays green while the explanation is inverted, which is what this holds.
    #[test]
    fn every_restart_reason_names_the_half_that_moved() {
        let base = brenn_lib::mqtt::test_support::test_client_config("ha");

        let mut elsewhere = base.clone();
        elsewhere.identity.port += 1;
        assert_eq!(what_moved(&base, &elsewhere), "identity");

        let mut rotated = base.clone();
        rotated.password = Some("second".to_string());
        assert_eq!(what_moved(&base, &rotated), "credential");

        let mut both = elsewhere.clone();
        both.ca_cert_pem = Some(b"-----BEGIN CERTIFICATE-----".to_vec());
        assert_eq!(what_moved(&base, &both), "identity+credential");
    }

    /// A restart with nothing moved means the delta and this comparison
    /// disagree, which no document can produce.
    #[test]
    #[should_panic(expected = "nothing moved")]
    fn a_restart_with_nothing_moved_is_a_host_bug() {
        let config = brenn_lib::mqtt::test_support::test_client_config("ha");
        let _ = what_moved(&config, &config.clone());
    }

    /// The same for the outgoing direction: a withdrawal made while the client
    /// is disconnected is reported as a deferred withdrawal, and a live one is
    /// not.
    #[test]
    fn a_live_unsubscribe_is_not_deferred_and_a_disconnected_one_is() {
        assert!(!record_unsubscribe(
            &IngressUnsubscribeOutcome::UnsubscribedLive,
            "mqtt:ha:a/b"
        ));
        assert!(record_unsubscribe(
            &IngressUnsubscribeOutcome::DeferredDisconnected,
            "mqtt:ha:a/b"
        ));
    }

    /// The grouping key [`PlannedSubscribers`] hashes by is the identity the
    /// fold uses to compute a principal at a time.
    ///
    /// Derived `Eq` and [`SubscriberEntryKind::same_principal`] must agree on
    /// every pair of kinds. They do because each variant carries nothing but
    /// the fields both compare; this test notices if one ever grows a field
    /// that only the derived equality reads.
    #[test]
    fn a_planned_group_is_exactly_what_same_principal_matches() {
        let kinds = [
            SubscriberEntryKind::App("a".to_string()),
            SubscriberEntryKind::App("b".to_string()),
            SubscriberEntryKind::Wasm("a".to_string()),
            SubscriberEntryKind::System("a".to_string()),
            SubscriberEntryKind::Surface("a".to_string()),
            SubscriberEntryKind::Surface("b".to_string()),
            SubscriberEntryKind::Remote("a".to_string()),
            SubscriberEntryKind::ChatConversation {
                app_slug: "a".to_string(),
                conversation_id: 1,
            },
            SubscriberEntryKind::ChatConversation {
                app_slug: "a".to_string(),
                conversation_id: 2,
            },
        ];
        for left in &kinds {
            for right in &kinds {
                assert_eq!(
                    left.same_principal(right),
                    left == right,
                    "{left:?} and {right:?} are one subscriber by one rule and two by the other",
                );
            }
        }
    }

    /// The wait loop returns when the stop does, and not on a report tick.
    ///
    /// Time is paused, so the several reporting intervals this passes through
    /// cost nothing; what they buy is the arm that a fixture consumer — which
    /// always stops at once — never reaches.
    #[tokio::test(start_paused = true)]
    async fn the_stop_wait_reports_and_never_returns_early() {
        let stopped = Arc::new(AtomicBool::new(false));
        let waiting = {
            let stopped = stopped.clone();
            async move {
                tokio::time::sleep(STOP_WAIT_REPORT_INTERVAL * 5).await;
                stopped.store(true, Ordering::SeqCst);
            }
        };
        report_while("consumer", "wedged", waiting).await;
        assert!(
            stopped.load(Ordering::SeqCst),
            "the wait returned before the consumer stopped, which would drop the component out \
             from under a task still holding its store",
        );
    }
}
