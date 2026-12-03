//! The bus side of the MQTT egress readers: each client's positions on its
//! sources, and the one sink for what became of the messages handed from
//! them.
//!
//! A client's sources are its egress channel, whose messages carry the MQTT
//! options their publisher stated, and the port channel of each component
//! `out` port bound to a topic on it, whose messages carry none and are sent
//! with the binding's options, read when the message is read. One identity,
//! `system:mqtt-outbound`, holds one position per source.
//! [`MqttEgressHub::open`] gives a client's reader its view of those positions
//! as an [`EgressBus`]; the reader reads, advances and reports through it and
//! never touches the bus directly. [`MqttEgressHub::close`] settles a removed
//! client's sources: it gives up each position and reports every message a
//! source held unread or parked `dropped`, `removed`, whether or not the
//! client's reader was still running. [`MqttEgressHub::open_source`],
//! [`MqttEgressHub::close_source`] and [`MqttEgressHub::rebind`] add, remove
//! and retune one port channel of a client whose reader runs.
//! [`MqttEgressHub::tell_restarted`] tells every status channel named behind a
//! resumed position that the client's previous session ended uncleanly.
//!
//! Every report but `Delivered`, `Drained`, `Handed` and `PayloadGone` is
//! logged and counted. One whose message names a `status_to` is first
//! published there as a delivery status, on the authority of the message's
//! sender; a failure whose status was published told its sender and raises
//! nothing, except a broker's rejection, which is raised whether or not its
//! sender was told; any other failure is raised to the operator. Repeats of a kind
//! while its episode is open are logged and counted but withheld from the
//! alert path; the episode closes, with one summary alert for what it
//! withheld, when the client next delivers or runs dry, or is removed. A
//! status the bus refused is a failure of its own kind, whose episode only
//! running dry or the removal closes: refusals arrive interleaved with
//! deliveries and with published statuses. A message the channel's window
//! drops before the reader reached it is not a report: the bus counts and
//! raises it under the participant's `Alarm` rung.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::sync::{Arc, Mutex, Weak};

use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use tokio::sync::watch;
use uuid::Uuid;

use brenn_common::sanitize_untrusted_str;
use brenn_envelope::delivery::{
    DELIVERY_REASON_MAX_BYTES, DeliveryDropCause, DeliveryKind, DeliveryStatus,
    DeliveryUnknownCause, MqttDelivery, MqttRestarted, StatusBody, TransportRestarted,
};
use brenn_envelope::{MessageEnvelope, MqttPortOptions, MqttPublishTransport, TransportMeta};
use brenn_lib::messaging::config::Depth;
use brenn_lib::messaging::{ParticipantId, mqtt_egress_address};
use brenn_lib::mqtt::MqttPublishOptions;
use brenn_messaging::mqtt_outbound::{
    MQTT_OUTBOUND_COMPONENT, MQTT_OUTBOUND_NOISE, MqttBoundOutput, mqtt_outbound_participant,
};
use brenn_messaging::publish::{
    DeliveryStatusPublish, DeliveryStatusRefusal, mqtt_payload_len, mqtt_transport,
};
use brenn_messaging::{DetachedTaking, Messenger};
use brenn_messaging_store::blob::BlobError;
use brenn_messaging_store::store::{Attached, MessageSeq};
use brenn_mqtt::reader::{
    Advanced, EgressBus, EgressItem, EgressKey, EgressMessage, EgressMeta, EgressReport, Sent,
    UnknownCause,
};
use brenn_obs::alerting::{AlertDispatcher, AlertSeverity};

#[cfg(test)]
mod tests;

const HUB_POISONED: &str = "MQTT egress hub lock poisoned";

/// Byte cap on each piece of external text (sender, topic, broker reason) a
/// log line or alert carries.
const UNTRUSTED_TEXT_MAX: usize = 256;

/// What became of one client's handed messages since its channel was opened
/// in this process, plus the bus's overflow tally for its position.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct EgressCounts {
    pub delivered: u64,
    pub rejected: u64,
    pub expired: u64,
    pub unknown: u64,
    /// Messages given up unsent, by count: by the reader as it ended, whether
    /// or not the client library ever accepted them, and by the hub, unread,
    /// when the client was removed.
    pub dropped: u64,
    /// Delivery statuses the bus refused to publish.
    pub status_unpublished: u64,
    /// Messages the channel's window dropped before the reader reached them,
    /// as the bus counted them for the participant's position.
    pub overflow: u64,
}

/// The kinds of failure report, each with its own episode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum FailureKind {
    Rejected,
    Expired,
    Unknown,
    Dropped,
    StatusUnpublished,
}

impl FailureKind {
    fn label(self) -> &'static str {
        match self {
            Self::Rejected => "rejected",
            Self::Expired => "expired",
            Self::Unknown => "outcome unknown",
            Self::Dropped => "dropped",
            Self::StatusUnpublished => "status not published",
        }
    }
}

/// What the hub records: a report from a client's reader, or one of the two
/// reports [`MqttEgressHub::close`] and [`MqttEgressHub::close_source`] make
/// for what a closed source held unread.
#[derive(Debug, Clone, PartialEq, Eq)]
enum HubReport {
    Reader(EgressReport),
    /// `count` unread messages naming no `status_to`.
    Removed {
        count: u64,
        removal: Removal,
    },
    /// One unread message naming a `status_to`.
    RemovedMessage(EgressMeta, Removal),
}

/// What took a closed source's messages out of service.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Removal {
    /// The client was removed.
    Client,
    /// The binding of the port channel at this address was removed, or moved
    /// to another client, while the client stays.
    Binding(String),
}

/// Why messages were given up unsent.
#[derive(Debug, Clone, PartialEq, Eq)]
enum DropCause {
    /// The session stopped, or the reader was retired, while the reader held
    /// them for a resubmit.
    Stopped,
    /// Their source was closed with them unread on its channel.
    Removed(Removal),
}

/// What a refused status was about.
#[derive(Debug, Clone, Copy)]
enum Concerning {
    /// One message, by id, and the status's kind word.
    Message { id: Uuid, kind: &'static str },
    /// The client's unclean restart.
    Restart,
}

/// Whether a report's message was told of it on its `status_to`.
#[derive(Debug)]
enum Told {
    /// The message names no `status_to`, or the report has no status.
    NoStatus,
    Published,
    /// The bus refused the status: what the operator is told of it.
    Refused {
        concerning: Concerning,
        status_to: String,
        refusal: DeliveryStatusRefusal,
    },
}

/// A client's sources as [`MqttEgressHub::open`] left them.
pub struct OpenedEgress {
    /// The reader's view of the participant's positions.
    pub bus: Arc<dyn EgressBus>,
    /// Whether the position on the client's egress channel already existed
    /// and resumed, rather than being created here.
    pub resumed: bool,
}

/// One client's tallies and open episodes.
#[derive(Debug, Default)]
struct ClientState {
    counts: EgressCounts,
    /// The open episode of each kind, with how many messages it has withheld
    /// from the alert path.
    episodes: HashMap<FailureKind, u64>,
}

/// One alert the hub raises, built under the lock and sent after it.
struct Alert {
    title: String,
    body: String,
}

pub struct MqttEgressHub {
    messenger: Arc<Messenger>,
    alerts: AlertDispatcher,
    participant: ParticipantId,
    wake: watch::Sender<u64>,
    clients: Mutex<HashMap<String, ClientState>>,
    /// Every `out` port bound to a topic, by its port channel's address.
    bound: Mutex<BTreeMap<String, Arc<MqttBoundOutput>>>,
    /// The view `open` last gave each open client's reader. Weak, because the
    /// view holds the hub; a view no reader holds any more is one no reader
    /// reads.
    buses: Mutex<HashMap<String, Weak<ClientEgress>>>,
}

impl MqttEgressHub {
    /// A hub whose clients' sources are their egress channels and the port
    /// channels of `bound`.
    ///
    /// # Panics
    ///
    /// If two of `bound` share a port channel.
    pub fn new(
        messenger: Arc<Messenger>,
        alerts: AlertDispatcher,
        bound: &[MqttBoundOutput],
    ) -> Arc<Self> {
        let mut by_address = BTreeMap::new();
        for output in bound {
            let previous = by_address.insert(output.address.clone(), Arc::new(output.clone()));
            assert!(
                previous.is_none(),
                "MQTT egress: two bound outputs share the port channel {}",
                output.address
            );
        }
        Arc::new(Self {
            messenger,
            alerts,
            participant: mqtt_outbound_participant(),
            wake: watch::Sender::new(0),
            clients: Mutex::new(HashMap::new()),
            bound: Mutex::new(by_address),
            buses: Mutex::new(HashMap::new()),
        })
    }

    /// `bound`'s port channel as a source, at the channel's retain depth.
    fn source_of(&self, bound: Arc<MqttBoundOutput>) -> Source {
        Source {
            push_depth: self.channel_depth(&bound.address),
            address: bound.address.clone(),
            binding: Some(bound),
        }
    }

    /// Whether `open` has opened `client` and `close` has not closed it.
    fn is_open(&self, client: &str) -> bool {
        self.clients
            .lock()
            .expect(HUB_POISONED)
            .contains_key(client)
    }

    /// The view a reader of `client` still holds, if any.
    fn live_bus(&self, client: &str) -> Option<Arc<ClientEgress>> {
        self.buses
            .lock()
            .expect(HUB_POISONED)
            .get(client)
            .and_then(Weak::upgrade)
    }

    /// `client`'s sources: its egress channel, then the port channel of each
    /// output bound to it, in address order.
    fn sources_of(&self, client: &str) -> Vec<Source> {
        let address = mqtt_egress_address(client);
        let mut sources = vec![Source {
            push_depth: self.channel_depth(&address),
            address,
            binding: None,
        }];
        let bound: Vec<Arc<MqttBoundOutput>> = self
            .bound
            .lock()
            .expect(HUB_POISONED)
            .values()
            .filter(|output| output.client == client)
            .cloned()
            .collect();
        sources.extend(bound.into_iter().map(|output| self.source_of(output)));
        sources
    }

    /// Wake every reader: each reads its own channel once, if it may hand
    /// off.
    pub fn wake_all(&self) {
        self.wake.send_modify(|n| *n = n.wrapping_add(1));
    }

    /// Attach the participant's position on each of `client`'s sources and
    /// return the reader's view of them, with whether the position on the
    /// client's egress channel resumed.
    ///
    /// An existing position resumes, so a restart or a successor session
    /// hands off exactly what was not handed. A position created here first
    /// deletes every message still parked on its channel, then moves past
    /// everything the channel retains, in that order: those messages were
    /// committed for an earlier client of this slug, or an earlier binding of
    /// this port, that was since removed, and are logged by count and not
    /// handed.
    ///
    /// # Panics
    ///
    /// If a source's channel is not in the directory.
    pub async fn open(self: &Arc<Self>, client: &str) -> OpenedEgress {
        let sources = self.sources_of(client);
        // Per source, in `sources`' order: the client's egress channel first.
        let mut resumed = Vec::with_capacity(sources.len());
        for source in &sources {
            resumed.push(self.attach_source(client, source).await);
        }
        self.clients
            .lock()
            .expect(HUB_POISONED)
            .entry(client.to_string())
            .or_default();
        let channels: Vec<SourceChannel> = sources.iter().map(Source::channel).collect();
        let bus = Arc::new(ClientEgress {
            hub: Arc::clone(self),
            client: client.to_string(),
            window: Mutex::new(window_depth(&channels)),
            reading: tokio::sync::Mutex::new(Reading {
                channels,
                taken: BTreeSet::new(),
                served: BTreeSet::new(),
            }),
        });
        self.buses
            .lock()
            .expect(HUB_POISONED)
            .insert(client.to_string(), Arc::downgrade(&bus));
        OpenedEgress {
            bus,
            resumed: resumed[0],
        }
    }

    /// Tell every status channel named by a message behind the participant's
    /// position on any of `client`'s sources that the client's previous
    /// session ended uncleanly, found at `found_at_ms`, and return how many
    /// were told. A port channel's message names its binding's `outcomes`.
    ///
    /// One `restarted` per distinct status channel, published on the
    /// authority of the newest sender that named it whose publish is
    /// admitted; when every such sender is refused, the last refusal is
    /// logged, counted and alerted as a status not published. Messages ahead
    /// of a position are not consulted: the reader hands them as usual.
    ///
    /// # Panics
    ///
    /// If a source's channel is not in the directory or `open` has not
    /// attached the participant's position on it.
    pub async fn tell_restarted(&self, client: &str, found_at_ms: i64) -> u64 {
        // Every message behind a position that names a status channel, as
        // (commit time, status channel, sender), newest first.
        let mut behind: Vec<(DateTime<Utc>, String, String)> = Vec::new();
        for source in self.sources_of(client) {
            let window = self
                .messenger
                .store_for_address(&source.address)
                .window(&self.participant, source.push_depth, source.push_depth)
                .await
                .unwrap_or_else(|| {
                    panic!(
                        "MQTT egress: the restart pass of client {client:?} found no position on \
                         {}",
                        source.address
                    )
                });
            for (_, envelope) in window.entries[..window.new_from].iter().rev() {
                if let Some(status_to) = source.status_to(envelope) {
                    behind.push((
                        envelope.publish_ts,
                        status_to.to_owned(),
                        envelope.sender.clone(),
                    ));
                }
            }
        }
        behind.sort_by_key(|entry| std::cmp::Reverse(entry.0));
        // Each status channel with its senders, newest message first.
        let mut named: Vec<(String, Vec<String>)> = Vec::new();
        for (_, status_to, sender) in behind {
            let senders = match named.iter_mut().find(|(to, _)| *to == status_to) {
                Some((_, senders)) => senders,
                None => {
                    named.push((status_to, Vec::new()));
                    &mut named.last_mut().expect("just pushed").1
                }
            };
            if !senders.contains(&sender) {
                senders.push(sender);
            }
        }
        let marker = StatusBody::Restarted(TransportRestarted {
            found_at_ms,
            mqtt: Some(MqttRestarted {
                client: client.to_owned(),
            }),
        });
        let mut told = 0u64;
        for (status_to, senders) in named {
            let mut refused = None;
            for sender in &senders {
                match self
                    .messenger
                    .publish_delivery_status(sender, &status_to, &marker)
                    .await
                {
                    DeliveryStatusPublish::Published => {
                        refused = None;
                        told += 1;
                        break;
                    }
                    DeliveryStatusPublish::Refused(refusal) => refused = Some(refusal),
                }
            }
            if let Some(refusal) = refused {
                let mut alerts = Vec::new();
                {
                    let mut clients = self.clients.lock().expect(HUB_POISONED);
                    let state = clients.get_mut(client).unwrap_or_else(|| {
                        panic!(
                            "MQTT egress: the restart pass of client {client:?}, whose channel \
                             is not open"
                        )
                    });
                    Recording {
                        client,
                        state,
                        alerts: &mut alerts,
                    }
                    .status_refused(Concerning::Restart, &status_to, &refusal);
                }
                self.raise(alerts);
            }
        }
        told
    }

    /// Settle a removed client's sources: on each, give up the participant's
    /// position, taking in the same step every message it had not been
    /// served and removing every message parked on the channel; report each
    /// `dropped`, `removed` — one count for those naming no status channel,
    /// if any, then one report per message naming one, source by source, the
    /// retained in channel order before the parked in release order — then
    /// close every open episode with its summary alert, forget the client's
    /// counts and the outputs bound to it. A commit or park to a source after
    /// the take is refused, so nothing committed to it goes unreported.
    ///
    /// The client's reader must have exited: one still running panics at its
    /// next bus call on a missing position or binding.
    ///
    /// # Panics
    ///
    /// If a source's channel is not in the directory, or the participant
    /// holds no position on it.
    pub async fn close(&self, client: &str) {
        let mut taken = Taken::default();
        for source in self.sources_of(client) {
            self.take(client, &source, &mut taken).await;
        }
        self.bound
            .lock()
            .expect(HUB_POISONED)
            .retain(|_, output| output.client != client);
        self.buses.lock().expect(HUB_POISONED).remove(client);
        self.report_taken(client, taken, &Removal::Client).await;
        let mut alerts = Vec::new();
        {
            let mut clients = self.clients.lock().expect(HUB_POISONED);
            let mut state = clients.remove(client).unwrap_or_else(|| {
                panic!("MQTT egress: close of client {client:?}, whose channel is not open")
            });
            Recording {
                client,
                state: &mut state,
                alerts: &mut alerts,
            }
            .close_episodes(Closer::Removed);
        }
        self.raise(alerts);
    }

    /// Give up the participant's position on `source`, taking in the same step
    /// every message it had not been served and removing every message parked
    /// on the channel, and add them to `taken`: the retained in channel order,
    /// then the parked in release order.
    ///
    /// # Panics
    ///
    /// If the participant holds no position on the source's channel.
    async fn take(&self, client: &str, source: &Source, taken: &mut Taken) {
        let DetachedTaking { unseen, parked } = self
            .messenger
            .detach_subscriber_taking_all(
                &source.address,
                &self.participant,
                source.push_depth,
                MQTT_OUTBOUND_NOISE,
            )
            .await
            .unwrap_or_else(|| {
                panic!(
                    "MQTT egress: a close on client {client:?}, whose position on {} the hub \
                     never took or has already given up",
                    source.address
                )
            });
        let messages = unseen
            .iter()
            .map(|(_, envelope)| envelope)
            .chain(parked.iter().map(|message| &message.envelope));
        for envelope in messages {
            if source.status_to(envelope).is_some() {
                let (publish, _) = source.publish(envelope);
                taken.named.push(EgressMeta::new(
                    envelope.message_id,
                    &envelope.sender,
                    &publish,
                ));
            } else {
                taken.unnamed += 1;
            }
        }
    }

    /// Report what a close took `dropped`, `removed`: one count for the
    /// messages naming no status channel, if any, then one report per message
    /// naming one, in the order taken.
    async fn report_taken(&self, client: &str, taken: Taken, removal: &Removal) {
        if taken.unnamed > 0 {
            self.record(
                client,
                HubReport::Removed {
                    count: taken.unnamed,
                    removal: removal.clone(),
                },
            )
            .await;
        }
        for message in taken.named {
            self.record(client, HubReport::RemovedMessage(message, removal.clone()))
                .await;
        }
    }

    /// Add `bound`'s port channel to its client's sources.
    ///
    /// For a client `open` has not opened, the binding is only recorded: its
    /// `open` attaches the position with the client's others. For an open
    /// client, the participant's position on the channel is attached here,
    /// with `open`'s rule for one it creates, and the source joins the view
    /// the client's reader holds, if one does, and so its next head read and
    /// its window depth.
    ///
    /// Before anything can publish to the channel: the bound consumer starts
    /// after this.
    ///
    /// # Panics
    ///
    /// If the channel is not in the directory, or the hub already reads a
    /// port channel at its address.
    pub async fn open_source(&self, bound: MqttBoundOutput) {
        let bound = Arc::new(bound);
        let client = bound.client.clone();
        let previous = self
            .bound
            .lock()
            .expect(HUB_POISONED)
            .insert(bound.address.clone(), Arc::clone(&bound));
        assert!(
            previous.is_none(),
            "MQTT egress: a port channel {} opened twice",
            bound.address
        );
        if !self.is_open(&client) {
            return;
        }
        let source = self.source_of(bound);
        self.attach_source(&client, &source).await;
        if let Some(bus) = self.live_bus(&client) {
            let mut reading = bus.reading.lock().await;
            reading.channels.push(source.channel());
            bus.set_window(&reading.channels);
        }
        self.wake_all();
    }

    /// Take the port channel at `address` out of its open client's sources:
    /// under the lock the client's reader reads and advances under, give up
    /// the participant's position, taking every message it had not been
    /// served and every message parked on the channel, and drop the source;
    /// then report each taken message `dropped`, `removed`, to the binding's
    /// `outcomes` or by count. A message the reader's last head read served
    /// from the channel and has not advanced over is answered
    /// [`Advanced::Closed`] and is not sent.
    ///
    /// # Panics
    ///
    /// If the hub reads no port channel at `address`, its client is not open,
    /// or the participant holds no position on the channel.
    pub async fn close_source(&self, address: &str) {
        let client = self
            .bound
            .lock()
            .expect(HUB_POISONED)
            .get(address)
            .map(|bound| bound.client.clone())
            .unwrap_or_else(|| {
                panic!("MQTT egress: a close of {address}, which is no port channel the hub reads")
            });
        assert!(
            self.is_open(&client),
            "MQTT egress: a close of {address}, whose client {client:?} is not open"
        );
        let mut taken = Taken::default();
        match self.live_bus(&client) {
            Some(bus) => {
                // The binding leaves the hub under the view's lock, so a head
                // read never meets a channel of its view with no binding.
                let mut reading = bus.reading.lock().await;
                let source = self.forget_binding(address);
                self.take(&client, &source, &mut taken).await;
                reading.close(address);
                bus.set_window(&reading.channels);
            }
            None => {
                let source = self.forget_binding(address);
                self.take(&client, &source, &mut taken).await;
            }
        }
        self.report_taken(&client, taken, &Removal::Binding(address.to_string()))
            .await;
    }

    /// Remove the binding of the port channel at `address` and return the
    /// channel as a source.
    fn forget_binding(&self, address: &str) -> Source {
        let bound = self
            .bound
            .lock()
            .expect(HUB_POISONED)
            .remove(address)
            .expect("the binding a close just found");
        self.source_of(bound)
    }

    /// Replace the options of the port channel `bound` names: its messages
    /// still on the channel, and every one after, are sent under `bound` from
    /// the reader's next head read.
    ///
    /// # Panics
    ///
    /// If the hub reads no port channel at `bound`'s address, or one of
    /// another client, owner or port.
    pub fn rebind(&self, bound: MqttBoundOutput) {
        let mut outputs = self.bound.lock().expect(HUB_POISONED);
        let current = outputs.get_mut(&bound.address).unwrap_or_else(|| {
            panic!(
                "MQTT egress: a rebind of {}, which is no port channel the hub reads",
                bound.address
            )
        });
        assert!(
            (&current.client, &current.owner, &current.port)
                == (&bound.client, &bound.owner, &bound.port),
            "MQTT egress: a rebind of {} names another port",
            bound.address
        );
        *current = Arc::new(bound);
    }

    /// `channels` of `client`'s view as sources, each port channel with the
    /// binding the hub holds for it now.
    ///
    /// # Panics
    ///
    /// If the hub holds no binding for a port channel of `channels`: a reader
    /// still running after its client's `close`.
    fn sources_at(&self, client: &str, channels: &[SourceChannel]) -> Vec<Source> {
        let egress = mqtt_egress_address(client);
        let bound = self.bound.lock().expect(HUB_POISONED);
        channels
            .iter()
            .map(|channel| Source {
                address: channel.address.clone(),
                push_depth: channel.push_depth,
                binding: (channel.address != egress).then(|| {
                    Arc::clone(bound.get(&channel.address).unwrap_or_else(|| {
                        panic!(
                            "MQTT egress: the reader of client {client:?} reads {}, a port \
                             channel its hub no longer binds",
                            channel.address
                        )
                    }))
                }),
            })
            .collect()
    }

    /// `client`'s tallies; zeros for a client never opened. The overflow is
    /// the sum over its sources.
    ///
    /// # Panics
    ///
    /// If a source's channel is not in the directory.
    pub fn counts(&self, client: &str) -> EgressCounts {
        let mut counts = self
            .clients
            .lock()
            .expect(HUB_POISONED)
            .get(client)
            .map(|state| state.counts)
            .unwrap_or_default();
        counts.overflow = self
            .sources_of(client)
            .iter()
            .map(|source| {
                self.messenger
                    .drop_counter(&source.address, &self.participant)
            })
            .sum();
        counts
    }

    /// Attach the participant's position on `source` and return whether it
    /// already existed. A position created here first discards what it
    /// inherits ([`Self::discard_inherited`]), logged by count.
    async fn attach_source(&self, client: &str, source: &Source) -> bool {
        let attached = self
            .messenger
            .attach_subscriber(
                &source.address,
                MQTT_OUTBOUND_COMPONENT,
                &self.participant,
                source.push_depth,
            )
            .await;
        if attached == Attached::Existing {
            return true;
        }
        // Only the counts are logged: every skipped or deleted message has
        // had its report, an outcome while its client ran or `dropped`,
        // `removed` when the client was removed, except what a client or
        // binding deleted from the configuration while the server was down
        // left unread or parked, which nothing reports
        // (TODO(mqtt-egress-removed-client-rows)).
        let (parked, skipped) = self.discard_inherited(client, source).await;
        if parked > 0 || skipped > 0 {
            tracing::warn!(
                mqtt_client = client,
                channel = %source.address,
                skipped,
                parked,
                "MQTT egress: a new position deleted messages parked and skipped messages \
                 retained on its channel from before it was added; they are not published"
            );
        }
        false
    }

    /// Discard what a fresh position on `source` inherits from an earlier
    /// client of the slug or binding of the port, and return
    /// `(parked deleted, retained skipped)`:
    ///
    /// 1. delete every message parked on the channel;
    /// 2. move the position past every retained message the head read would
    ///    serve. Anything below the first of them was outrun by the window and
    ///    is the bus's to count.
    ///
    /// The order is the guard. The steps are separate holds of the database
    /// lock, and on a reload the dispatcher is running and the channel is in
    /// the directory, so a parked message already due can be released at any
    /// moment between them:
    ///
    /// - a release before the take puts the message into retention, and the
    ///   skip that follows passes it;
    /// - after the take nothing is parked, so nothing can be released between
    ///   the take and the skip, or between the skip's read and its advance;
    /// - skipping first would let a release between the skip and the take land
    ///   above the new position, where the reader would hand it to this
    ///   client's broker.
    ///
    /// No park can land between the attach and the take: no sender can yet
    /// name a client being opened, and a port channel's consumer starts after
    /// its client's reader.
    async fn discard_inherited(&self, client: &str, source: &Source) -> (u64, u64) {
        let parked = self.messenger.take_deferred(&source.address).await.len() as u64;
        let window = self
            .messenger
            .store_for_address(&source.address)
            .window(&self.participant, source.push_depth, Depth::Bounded(0))
            .await
            .unwrap_or_else(|| no_position(client, &source.address));
        let new = window.new_entries();
        let (Some((first, _)), Some((last, _))) = (new.first(), new.last()) else {
            return (parked, 0);
        };
        self.advance_over(client, &source.address, *last, *first)
            .await;
        (parked, new.len() as u64)
    }

    async fn advance_over(
        &self,
        client: &str,
        address: &str,
        through: MessageSeq,
        seen_floor: MessageSeq,
    ) {
        self.messenger
            .advance_subscriber(
                address,
                &self.participant,
                through,
                seen_floor,
                MQTT_OUTBOUND_NOISE,
            )
            .await
            .unwrap_or_else(|| no_position(client, address));
    }

    /// The participant's push depth on `address`: the channel's retain depth,
    /// as every system subscriber follows its channel's window.
    fn channel_depth(&self, address: &str) -> Depth {
        self.messenger
            .directory()
            .resolve(address)
            .unwrap_or_else(|| panic!("MQTT egress: channel {address:?} is not in the directory"))
            .resolved_channel
            .retain_depth
    }

    /// Publish `report`'s status, if it has one, then log, count and alert
    /// `report` for `client`, unless an open episode withholds the alert. A
    /// failure whose status was published is not alerted, except a broker's
    /// rejection.
    async fn record(&self, client: &str, report: HubReport) {
        let told = match delivery_status(client, &report) {
            Some((message, status)) => self.tell(message, &status).await,
            None => Told::NoStatus,
        };
        let mut alerts = Vec::new();
        {
            let mut clients = self.clients.lock().expect(HUB_POISONED);
            let state = clients.get_mut(client).unwrap_or_else(|| {
                panic!("MQTT egress: a report for client {client:?}, whose channel is not open")
            });
            let mut recording = Recording {
                client,
                state,
                alerts: &mut alerts,
            };
            if let Told::Refused {
                concerning,
                status_to,
                refusal,
            } = &told
            {
                recording.status_refused(*concerning, status_to, refusal);
            }
            let told = matches!(told, Told::Published);
            match report {
                HubReport::Reader(EgressReport::Handed(message)) => {
                    tracing::debug!(
                        mqtt_client = client,
                        message_id = %message.id,
                        "MQTT egress: handed"
                    );
                }
                HubReport::Reader(EgressReport::PayloadGone(message)) => {
                    tracing::debug!(
                        mqtt_client = client,
                        message_id = %message.id,
                        "MQTT egress: a message naming a status channel left retention before \
                         it was read"
                    );
                }
                HubReport::Reader(EgressReport::Delivered(message)) => {
                    tracing::debug!(
                        mqtt_client = client,
                        message_id = %message.id,
                        "MQTT egress: delivered"
                    );
                    recording.state.counts.delivered += 1;
                    recording.close_episodes(Closer::Delivered);
                }
                HubReport::Reader(EgressReport::Drained) => {
                    recording.close_episodes(Closer::Drained);
                }
                HubReport::Reader(EgressReport::Rejected {
                    message,
                    reason,
                    code,
                    earlier: _,
                }) => {
                    let reason = sanitize_untrusted_str(&reason, UNTRUSTED_TEXT_MAX);
                    recording.state.counts.rejected += 1;
                    // TODO(mqtt-egress-operator-text-unsent-of-possibly-sent)
                    // A reason code is the broker's answer. Without one, Brenn
                    // refused the message before any broker saw it: the hub
                    // found it unsendable, or the packet was over the
                    // broker's Maximum Packet Size.
                    let broker_answered = code.is_some();
                    let detail = if broker_answered {
                        format!("the broker rejected it: {reason}")
                    } else {
                        format!("Brenn could not send it: {reason}")
                    };
                    // A broker's rejection usually means Brenn's per-topic ACL
                    // admits what the broker forbids, which only the operator
                    // can fix. Every rejection that carries a reason code is
                    // alerted, a quota refusal and a refused QoS 2 completion
                    // among them.
                    recording.failure(
                        FailureKind::Rejected,
                        &message,
                        &detail,
                        told,
                        !told || broker_answered,
                    );
                }
                HubReport::Reader(EgressReport::Expired { message, sent: _ }) => {
                    recording.state.counts.expired += 1;
                    // TODO(mqtt-egress-operator-text-unsent-of-possibly-sent)
                    let detail = "its lifetime passed before it could be handed to the broker";
                    recording.failure(FailureKind::Expired, &message, detail, told, !told);
                }
                HubReport::Reader(EgressReport::Unknown { message, cause }) => {
                    recording.state.counts.unknown += 1;
                    let detail = match cause {
                        UnknownCause::ConnectionLost => {
                            "its session ended before the broker answered; it is not resent"
                        }
                        UnknownCause::SessionStopped => {
                            "the client session stopped before the broker answered"
                        }
                    };
                    recording.failure(FailureKind::Unknown, &message, detail, told, !told);
                }
                HubReport::Reader(EgressReport::Dropped { count }) => {
                    recording.state.counts.dropped += count;
                    recording.dropped(&DropCause::Stopped, count, false, true);
                }
                HubReport::Removed { count, removal } => {
                    recording.state.counts.dropped += count;
                    recording.dropped(&DropCause::Removed(removal), count, false, true);
                }
                HubReport::Reader(EgressReport::DroppedMessage { message, sent: _ }) => {
                    recording.dropped_message(&message, &DropCause::Stopped, told);
                }
                HubReport::RemovedMessage(message, removal) => {
                    recording.dropped_message(&message, &DropCause::Removed(removal), told);
                }
            }
        }
        self.raise(alerts);
    }

    fn raise(&self, alerts: Vec<Alert>) {
        for alert in alerts {
            self.alerts
                .alert(AlertSeverity::Warning, alert.title, alert.body);
        }
    }

    /// Publish `status` about `message` to its `status_to`.
    async fn tell(&self, message: &EgressMeta, status: &DeliveryStatus) -> Told {
        let status_to = message
            .status_to
            .as_deref()
            .expect("only a message naming a status_to has a status");
        let kind = kind_label(&status.kind);
        match self
            .messenger
            .publish_delivery_status(
                &message.sender,
                status_to,
                &StatusBody::Message(status.clone()),
            )
            .await
        {
            DeliveryStatusPublish::Published => Told::Published,
            DeliveryStatusPublish::Refused(refusal) => Told::Refused {
                concerning: Concerning::Message {
                    id: message.id,
                    kind,
                },
                status_to: status_to.to_string(),
                refusal,
            },
        }
    }
}

/// The delivery status `report` tells, and the message it concerns, when that
/// message names a `status_to`. The one mapping from the reports and causes
/// to the status kinds and causes. A message that ends undelivered with a copy
/// the library accepted and the broker never answered is told `unknown`;
/// `rejected`, `expired` and `dropped` only a message with no such copy.
fn delivery_status<'a>(
    client: &str,
    report: &'a HubReport,
) -> Option<(&'a EgressMeta, DeliveryStatus)> {
    let report = match report {
        HubReport::Reader(report) => report,
        HubReport::RemovedMessage(message, _) => {
            return status_of(
                client,
                message,
                DeliveryKind::Dropped {
                    cause: DeliveryDropCause::Removed,
                },
                None,
            );
        }
        HubReport::Removed { .. } => return None,
    };
    let (message, kind, reason_code) = match report {
        EgressReport::Handed(message) => (message, DeliveryKind::Handed, None),
        EgressReport::Delivered(message) => (message, DeliveryKind::Delivered, None),
        EgressReport::Rejected {
            message,
            reason,
            code,
            earlier: Sent::Never,
        } => (
            message,
            DeliveryKind::Rejected {
                reason: sanitize_untrusted_str(reason, DELIVERY_REASON_MAX_BYTES),
            },
            *code,
        ),
        EgressReport::Rejected {
            message,
            reason: _,
            code,
            earlier: Sent::Possibly,
        } => (
            message,
            DeliveryKind::Unknown {
                cause: DeliveryUnknownCause::ResendRefused,
            },
            *code,
        ),
        EgressReport::Expired {
            message,
            sent: Sent::Never,
        } => (message, DeliveryKind::Expired, None),
        EgressReport::Expired {
            message,
            sent: Sent::Possibly,
        } => (
            message,
            DeliveryKind::Unknown {
                cause: DeliveryUnknownCause::LifetimeEnded,
            },
            None,
        ),
        EgressReport::Unknown { message, cause } => {
            let cause = match cause {
                UnknownCause::ConnectionLost => DeliveryUnknownCause::ConnectionLost,
                UnknownCause::SessionStopped => DeliveryUnknownCause::Stopped,
            };
            (message, DeliveryKind::Unknown { cause }, None)
        }
        EgressReport::DroppedMessage {
            message,
            sent: Sent::Never,
        } => (
            message,
            DeliveryKind::Dropped {
                cause: DeliveryDropCause::Stopped,
            },
            None,
        ),
        EgressReport::DroppedMessage {
            message,
            sent: Sent::Possibly,
        } => (
            message,
            DeliveryKind::Unknown {
                cause: DeliveryUnknownCause::Stopped,
            },
            None,
        ),
        EgressReport::PayloadGone(message) => (
            message,
            DeliveryKind::Dropped {
                cause: DeliveryDropCause::LeftRetention,
            },
            None,
        ),
        EgressReport::Dropped { .. } | EgressReport::Drained => return None,
    };
    status_of(client, message, kind, reason_code)
}

/// The status of kind `kind` about `message`, when it names a `status_to`.
fn status_of<'a>(
    client: &str,
    message: &'a EgressMeta,
    kind: DeliveryKind,
    reason_code: Option<u8>,
) -> Option<(&'a EgressMeta, DeliveryStatus)> {
    message.status_to.as_ref()?;
    let status = DeliveryStatus {
        message_id: message.id,
        kind,
        mqtt: Some(MqttDelivery {
            client: client.to_string(),
            topic: message.topic.clone(),
            qos: message.qos,
            reason_code,
        }),
    };
    Some((message, status))
}

/// A status kind's wire word.
fn kind_label(kind: &DeliveryKind) -> &'static str {
    match kind {
        DeliveryKind::Handed => "handed",
        DeliveryKind::Delivered => "delivered",
        DeliveryKind::Rejected { .. } => "rejected",
        DeliveryKind::Expired => "expired",
        DeliveryKind::Unknown { .. } => "unknown",
        DeliveryKind::Dropped { .. } => "dropped",
    }
}

/// What a refusal means, for the operator.
fn refusal_text(refusal: &DeliveryStatusRefusal) -> String {
    match refusal {
        DeliveryStatusRefusal::ChannelGone => "the channel is no longer declared".to_string(),
        DeliveryStatusRefusal::SenderGone => {
            "no app, component or surface with the sender's identity holds the publish grant \
             any more"
                .to_string()
        }
        DeliveryStatusRefusal::SenderNotPermitted => {
            "the sender's publish ACL no longer admits the channel".to_string()
        }
        DeliveryStatusRefusal::RateLimited => {
            "the channel's send rate for delivery statuses refused it".to_string()
        }
        DeliveryStatusRefusal::BodyTooLarge { len, max } => {
            format!("the status is {len} bytes and the bus's body cap is {max} bytes")
        }
    }
}

/// One report's accounting for one client: its state under the hub's lock,
/// and the alerts to raise once the lock is dropped.
struct Recording<'a> {
    client: &'a str,
    state: &'a mut ClientState,
    alerts: &'a mut Vec<Alert>,
}

impl Recording<'_> {
    /// Log the status `concerning` a message or the restart that the bus
    /// refused on `status_to`, count it, and open the "status not published"
    /// episode with an alert or count it as withheld.
    fn status_refused(
        &mut self,
        concerning: Concerning,
        status_to: &str,
        refusal: &DeliveryStatusRefusal,
    ) {
        let client = self.client;
        self.state.counts.status_unpublished += 1;
        let address = sanitize_untrusted_str(status_to, UNTRUSTED_TEXT_MAX);
        let why = refusal_text(refusal);
        let body = match concerning {
            Concerning::Message { id, kind } => {
                tracing::warn!(
                    mqtt_client = client,
                    message_id = %id,
                    status = kind,
                    status_to = %address,
                    refusal = %why,
                    "MQTT egress: a delivery status was not published"
                );
                format!(
                    "MQTT client {client:?}: the {kind:?} status of message {id} could not be \
                     published to {address}: {why}. Its sender was not told."
                )
            }
            Concerning::Restart => {
                tracing::warn!(
                    mqtt_client = client,
                    status = "restarted",
                    status_to = %address,
                    refusal = %why,
                    "MQTT egress: a delivery status was not published"
                );
                format!(
                    "MQTT client {client:?}: the \"restarted\" status could not be published to \
                     {address}: {why}. Senders that name that channel were not told of the \
                     unclean restart."
                )
            }
        };
        self.open_or_withhold(FailureKind::StatusUnpublished, 1, body);
    }

    /// Log one failure report about `message`, whose sender was `told` of it
    /// on its `status_to`, and, when `alert`, open its kind's episode with an
    /// alert or count it as withheld.
    fn failure(
        &mut self,
        kind: FailureKind,
        message: &EgressMeta,
        detail: &str,
        told: bool,
        alert: bool,
    ) {
        let client = self.client;
        let sender = sanitize_untrusted_str(&message.sender, UNTRUSTED_TEXT_MAX);
        let topic = sanitize_untrusted_str(&message.topic, UNTRUSTED_TEXT_MAX);
        tracing::warn!(
            mqtt_client = client,
            kind = kind.label(),
            message_id = %message.id,
            sender = %sender,
            topic = %topic,
            qos = message.qos,
            detail,
            told,
            "MQTT egress: message not delivered"
        );
        if !alert {
            return;
        }
        let mut body = format!(
            "MQTT client {client:?}: message {} from {sender} for topic {topic} (QoS {}) was \
             not delivered: {detail}.",
            message.id, message.qos
        );
        if told {
            body.push_str(" Its sender was told on its status channel.");
        }
        self.open_or_withhold(kind, 1, body);
    }

    /// Log a drop of `count` messages, whose sender was `told` of them on its
    /// `status_to`, and, when `alert`, open the dropped episode with an alert
    /// or count them as withheld.
    fn dropped(&mut self, cause: &DropCause, count: u64, told: bool, alert: bool) {
        let client = self.client;
        let detail = match cause {
            DropCause::Stopped => {
                "the client session stopped while they waited to be resubmitted".to_string()
            }
            DropCause::Removed(Removal::Client) => {
                "the client was removed with them still on its channel".to_string()
            }
            DropCause::Removed(Removal::Binding(address)) => format!(
                "the binding of port channel {address} was removed with them still on that \
                 channel"
            ),
        };
        // TODO(mqtt-egress-operator-text-unsent-of-possibly-sent)
        tracing::warn!(
            mqtt_client = client,
            kind = FailureKind::Dropped.label(),
            count,
            detail = detail.as_str(),
            told,
            "MQTT egress: messages dropped unsent"
        );
        if !alert {
            return;
        }
        let body = format!("MQTT client {client:?}: {count} message(s) dropped unsent: {detail}.");
        self.open_or_withhold(FailureKind::Dropped, count, body);
    }

    /// Count and log one dropped message naming a `status_to`, whose sender
    /// was `told` of it, and alert it as [`Self::dropped`] does when it was
    /// not.
    fn dropped_message(&mut self, message: &EgressMeta, cause: &DropCause, told: bool) {
        self.state.counts.dropped += 1;
        tracing::debug!(
            mqtt_client = self.client,
            message_id = %message.id,
            "MQTT egress: the dropped message names a status channel"
        );
        self.dropped(cause, 1, told, !told);
    }

    fn open_or_withhold(&mut self, kind: FailureKind, messages: u64, body: String) {
        match self.state.episodes.get_mut(&kind) {
            Some(withheld) => *withheld += messages,
            None => {
                self.state.episodes.insert(kind, 0);
                self.alerts.push(Alert {
                    title: format!("MQTT egress: {} ({})", kind.label(), self.client),
                    body,
                });
            }
        }
    }

    /// Close the open episodes that `closer` closes, raising one summary
    /// alert for each that withheld anything.
    fn close_episodes(&mut self, closer: Closer) {
        let client = self.client;
        let closing: Vec<FailureKind> = self
            .state
            .episodes
            .keys()
            .copied()
            .filter(|kind| closer != Closer::Delivered || *kind != FailureKind::StatusUnpublished)
            .collect();
        for kind in closing {
            let withheld = self
                .state
                .episodes
                .remove(&kind)
                .expect("a kind just listed from the map");
            if withheld == 0 {
                continue;
            }
            let since = match (closer, kind) {
                (Closer::Removed, _) => "the client has since been removed",
                (_, FailureKind::StatusUnpublished) => "the client's reader has since run dry",
                _ => "the client has since delivered or run dry",
            };
            let body = if kind == FailureKind::StatusUnpublished {
                format!(
                    "MQTT client {client:?}: {withheld} more delivery status(es) could not be \
                     published after the first was reported; {since}."
                )
            } else {
                format!(
                    "MQTT client {client:?}: {withheld} more message(s) {} after the first was \
                     reported; {since}.",
                    kind.label()
                )
            };
            self.alerts.push(Alert {
                title: format!("MQTT egress: {} ({client}), summary", kind.label()),
                body,
            });
        }
    }
}

/// What closes episodes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Closer {
    /// A delivery: every episode but "status not published", whose refusals
    /// arrive interleaved with deliveries.
    Delivered,
    /// The reader ran dry: every episode.
    Drained,
    /// The client was removed: every episode, as nothing can close them later.
    Removed,
}

/// One channel a client's reader reads, as the reader's view holds it.
#[derive(Debug, Clone)]
struct SourceChannel {
    address: String,
    /// The participant's push depth on the channel: its retain depth.
    push_depth: Depth,
}

/// One channel a client's reader reads, with the binding it is read under.
#[derive(Debug, Clone)]
struct Source {
    address: String,
    /// The participant's push depth on the channel: its retain depth.
    push_depth: Depth,
    /// The output whose port channel this is; `None` for the client's egress
    /// channel, whose messages carry their own MQTT options.
    binding: Option<Arc<MqttBoundOutput>>,
}

impl Source {
    fn channel(&self) -> SourceChannel {
        SourceChannel {
            address: self.address.clone(),
            push_depth: self.push_depth,
        }
    }

    /// The status channel `envelope`'s delivery statuses go to, if any: the
    /// one its publisher stated, or the binding's `outcomes`.
    fn status_to<'a>(&'a self, envelope: &'a MessageEnvelope) -> Option<&'a str> {
        match &self.binding {
            None => egress_publish(&self.address, envelope).status_to.as_deref(),
            Some(binding) => binding.outcomes.as_deref(),
        }
    }

    /// What `envelope` is sent as, and, for a port channel's message, why it
    /// cannot be rendered: the first placeholder of the binding's template,
    /// or else of its `reply_topic`, that its parameters do not name. The
    /// topic of a message whose template does not render is the template as
    /// written.
    ///
    /// A port channel's message is sent with the binding's client and
    /// `outcomes`, to the template rendered with its parameters, with the
    /// content type of its payload (its one attachment's when it carries one,
    /// else its body's) and the binding's `reply_topic` rendered with its
    /// parameters as its response topic. Its QoS, retain flag and lifetime
    /// are each the one its publisher stated, else the binding's; the
    /// lifetime counts from when it could first be sent.
    fn publish(&self, envelope: &MessageEnvelope) -> (MqttPublishTransport, Option<String>) {
        let Some(binding) = &self.binding else {
            return (egress_publish(&self.address, envelope).clone(), None);
        };
        let (topic, mut unrendered) = match binding.template.render(&envelope.parameters) {
            Ok(topic) => (topic, None),
            Err(name) => (
                binding.template.to_string(),
                Some(format!(
                    "its parameters name no `{name}`, which the binding's topic template uses"
                )),
            ),
        };
        let response_topic = match binding
            .reply_topic
            .as_ref()
            .map(|reply| reply.render(&envelope.parameters))
        {
            None => None,
            Some(Ok(reply)) => Some(reply),
            Some(Err(name)) => {
                unrendered.get_or_insert_with(|| {
                    format!("its parameters name no `{name}`, which the binding's reply topic uses")
                });
                None
            }
        };
        let content_type = match envelope.attachments.iter().next() {
            Some((_, blob)) if envelope.attachments.len() == 1 => Some(blob.content_type.clone()),
            _ => envelope.body.content_type().map(str::to_owned),
        };
        let stated = port_options(&self.address, envelope);
        let options = MqttPublishOptions {
            qos: stated.qos.unwrap_or(binding.qos),
            retain: stated.retain.unwrap_or(binding.retain),
            lifetime: stated.lifetime.unwrap_or(binding.lifetime),
            content_type,
            status_to: binding.outcomes.clone(),
            reply_to: None,
        };
        let publish = mqtt_transport(
            &binding.client,
            &topic,
            &options,
            response_topic.as_deref(),
            sendable_at(envelope),
        );
        (publish, unrendered)
    }
}

/// When `envelope` could first be sent: its release time when it was parked,
/// its commit otherwise.
fn sendable_at(envelope: &MessageEnvelope) -> DateTime<Utc> {
    envelope.deferred_until.unwrap_or(envelope.publish_ts)
}

/// The smallest retain depth among `channels`; `None` when every one is
/// unbounded.
fn window_depth(channels: &[SourceChannel]) -> Option<usize> {
    channels
        .iter()
        .filter_map(|channel| match channel.push_depth {
            Depth::Bounded(n) => {
                Some(usize::try_from(n).expect("an egress window depth fits in usize"))
            }
            Depth::Unbounded => None,
        })
        .min()
}

fn no_position(client: &str, address: &str) -> ! {
    panic!(
        "MQTT egress: system:{MQTT_OUTBOUND_COMPONENT} holds no position on {address} — the \
         reader of client {client:?} runs over a channel its hub never opened or has closed"
    )
}

/// What a close took from one or more sources, to be reported.
#[derive(Default)]
struct Taken {
    /// How many name no status channel.
    unnamed: u64,
    /// Those naming one, in the order taken.
    named: Vec<EgressMeta>,
}

/// What a client's reader reads, and what a close took from under it.
struct Reading {
    /// The client's egress channel first, then its port channels. A port
    /// channel's binding is the hub's, read at each head read.
    channels: Vec<SourceChannel>,
    /// The keys the last head read served from a source closed since, which
    /// an advance answers [`Advanced::Closed`]. Each head read starts it
    /// empty: the reader advances only over what the last one served.
    taken: BTreeSet<EgressKey>,
    /// The keys the last head read served.
    served: BTreeSet<EgressKey>,
}

impl Reading {
    /// Drop the source at `address`; what the last head read served from it
    /// is taken.
    fn close(&mut self, address: &str) {
        self.channels.retain(|channel| channel.address != address);
        let (taken, served) = std::mem::take(&mut self.served)
            .into_iter()
            .partition(|key| key.channel == address);
        self.served = served;
        self.taken.extend::<BTreeSet<EgressKey>>(taken);
    }
}

/// One client's reader's view of its sources.
struct ClientEgress {
    hub: Arc<MqttEgressHub>,
    client: String,
    /// The smallest retain depth among the channels read.
    window: Mutex<Option<usize>>,
    reading: tokio::sync::Mutex<Reading>,
}

impl ClientEgress {
    /// Follow a change to the channels read in the window depth.
    fn set_window(&self, channels: &[SourceChannel]) {
        *self.window.lock().expect(HUB_POISONED) = window_depth(channels);
    }

    /// The reader's item for one retained entry of `source`.
    async fn item(
        &self,
        source: &Source,
        seq: MessageSeq,
        envelope: &MessageEnvelope,
    ) -> EgressItem {
        let key = EgressKey {
            channel: source.address.clone(),
            seq,
        };
        let (publish, unrendered) = source.publish(envelope);
        if source.binding.is_some()
            && let Some(reason) = self.unsendable(envelope, unrendered)
        {
            return EgressItem::Unsendable {
                key,
                meta: EgressMeta::new(envelope.message_id, &envelope.sender, &publish),
                reason,
            };
        }
        let payload = match envelope.attachments.len() {
            0 => Bytes::copy_from_slice(envelope.body.as_bytes()),
            1 => match self.attached_payload(envelope).await {
                Some(bytes) => Bytes::from(bytes),
                None => {
                    tracing::debug!(
                        mqtt_client = %self.client,
                        message_id = %envelope.message_id,
                        "MQTT egress: a message's payload blob left retention before it was read"
                    );
                    return EgressItem::PayloadGone {
                        key,
                        meta: EgressMeta::new(envelope.message_id, &envelope.sender, &publish),
                    };
                }
            },
            n => panic!(
                "MQTT egress: message {} on {} carries {n} attachments; the admission commits at \
                 most one",
                envelope.message_id, source.address
            ),
        };
        EgressItem::Message(EgressMessage {
            key,
            id: envelope.message_id,
            sender: envelope.sender.clone(),
            publish,
            payload,
        })
    }

    /// Why a port channel's message cannot be sent, if it cannot: a body
    /// beside an attachment, more than one attachment, a payload over the
    /// client's `outbound_payload_cap_bytes` (an attachment judged by its
    /// recorded size), or `unrendered`, why its topic or its response topic
    /// cannot be rendered from its parameters.
    ///
    /// # Panics
    ///
    /// If the messenger knows no such client.
    fn unsendable(&self, envelope: &MessageEnvelope, unrendered: Option<String>) -> Option<String> {
        let Some(len) = mqtt_payload_len(&envelope.body, &envelope.attachments) else {
            let attachments = envelope.attachments.len();
            return Some(if envelope.body.is_empty() {
                format!("it carries {attachments} attachments; an MQTT message carries one payload")
            } else {
                "it carries a body and an attachment; an MQTT message carries one payload"
                    .to_string()
            });
        };
        let cap = self
            .hub
            .messenger
            .mqtt_outbound_payload_cap(&self.client)
            .unwrap_or_else(|| {
                panic!(
                    "MQTT egress: client {:?} has a reader and no installed payload cap",
                    self.client
                )
            });
        if len > u64::from(cap) {
            return Some(format!(
                "its payload is {len} bytes, over the client's outbound payload cap of {cap} bytes"
            ));
        }
        unrendered
    }

    /// The whole of the one blob `envelope` carries, or `None` when nothing
    /// holds it any more. A blob store I/O error is a panic.
    async fn attached_payload(&self, envelope: &MessageEnvelope) -> Option<Vec<u8>> {
        let held = self
            .hub
            .messenger
            .hold_attachments(&envelope.attachments)
            .await
            .ok()?;
        let hold = held
            .holds()
            .first()
            .expect("one attachment is one hold")
            .clone();
        let len = usize::try_from(hold.reference().size).expect("a blob size fits in memory");
        let id = hold.id().clone();
        let read = tokio::task::spawn_blocking(move || hold.read(0, len))
            .await
            .expect("a blob read task does not panic or get cancelled");
        match read {
            Ok(bytes) => Some(bytes),
            Err(BlobError::Io(e)) => panic!("MQTT egress: reading blob {id}: {e}"),
            Err(e) => panic!("MQTT egress: a read of the whole of blob {id} ({len} bytes): {e}"),
        }
    }
}

#[async_trait]
impl EgressBus for ClientEgress {
    /// The oldest `limit` unhanded messages across the sources: each source's
    /// in its channel order, the sources interleaved by when each head
    /// message could first be sent, ties going to the earlier source.
    ///
    /// Which messages are served is decided under the view's lock; their
    /// items, blob reads included, are built after it. A source closed in
    /// between has taken what was served from it, and the advance over each
    /// answers [`Advanced::Closed`] before anything is sent or reported.
    async fn unhanded(&self, limit: usize) -> Vec<EgressItem> {
        let (sources, chosen) = {
            let mut reading = self.reading.lock().await;
            reading.taken.clear();
            reading.served.clear();
            let sources = self.hub.sources_at(&self.client, &reading.channels);
            // TODO(efficiency-head-read-rereads-every-source-each-pass): every
            // source's head is read whole each pass, and what the merge does
            // not take is read again by the next.
            let mut heads: Vec<VecDeque<(MessageSeq, Arc<MessageEnvelope>)>> =
                Vec::with_capacity(sources.len());
            for source in &sources {
                let head = self
                    .hub
                    .messenger
                    .store_for_address(&source.address)
                    .unseen_head(&self.hub.participant, source.push_depth, limit)
                    .await
                    .unwrap_or_else(|| no_position(&self.client, &source.address));
                heads.push(head.into());
            }
            let mut chosen = Vec::with_capacity(limit);
            while chosen.len() < limit {
                let next = heads
                    .iter()
                    .enumerate()
                    .filter_map(|(i, head)| head.front().map(|(_, e)| (sendable_at(e), i)))
                    .min();
                let Some((_, i)) = next else {
                    break;
                };
                let (seq, envelope) = heads[i].pop_front().expect("a head just read");
                let channel = sources[i].address.clone();
                reading.served.insert(EgressKey { channel, seq });
                chosen.push((i, seq, envelope));
            }
            (sources, chosen)
        };
        let mut items = Vec::with_capacity(chosen.len());
        for (i, seq, envelope) in chosen {
            items.push(self.item(&sources[i], seq, &envelope).await);
        }
        items
    }

    /// [`Advanced::Closed`] for a key the last head read served from a source
    /// closed since; otherwise the position on the key's source moves past
    /// it.
    async fn advance(&self, key: &EgressKey) -> Advanced {
        let reading = self.reading.lock().await;
        if reading.taken.contains(key) {
            return Advanced::Closed;
        }
        assert!(
            reading
                .channels
                .iter()
                .any(|channel| channel.address == key.channel),
            "MQTT egress: client {:?}'s reader advanced over a message of {}, a channel it does \
             not read",
            self.client,
            key.channel
        );
        self.hub
            .advance_over(&self.client, &key.channel, key.seq, key.seq)
            .await;
        Advanced::Moved
    }

    fn wakes(&self) -> watch::Receiver<u64> {
        self.hub.wake.subscribe()
    }

    fn window_depth(&self) -> Option<usize> {
        *self.window.lock().expect(HUB_POISONED)
    }

    async fn report(&self, report: EgressReport) {
        self.hub
            .record(&self.client, HubReport::Reader(report))
            .await;
    }
}

/// The MQTT options the publisher of a message on the port channel `address`
/// stated: none when the message carries no transport.
fn port_options(address: &str, envelope: &MessageEnvelope) -> MqttPortOptions {
    match &envelope.transport {
        None => MqttPortOptions::default(),
        Some(TransportMeta::MqttPortPublish(options)) => *options,
        Some(other) => panic!(
            "MQTT egress: message {} on the host-written port channel {address} carries \
             {other:?}, not the options of a port publish",
            envelope.message_id
        ),
    }
}

/// The MQTT publish metadata of a message on the egress channel `address`.
fn egress_publish<'a>(address: &str, envelope: &'a MessageEnvelope) -> &'a MqttPublishTransport {
    match &envelope.transport {
        Some(TransportMeta::MqttPublish(publish)) => publish,
        other => panic!(
            "MQTT egress: message {} on the host-written channel {address} carries {other:?}, not \
             MQTT publish metadata",
            envelope.message_id
        ),
    }
}
