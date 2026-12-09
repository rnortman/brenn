//! A whole attacher that is not a browser.
//!
//! [`AttachClient`] embeds `brenn-attach-client` the way a native daemon would:
//! it opens a native websocket, negotiates a version, subscribes channels,
//! publishes onto them one at a time or as one activation's atomic flush, parks
//! messages for later and acts on the parked set the peer mirrors back, reads
//! what comes back, moves blob bytes up and down through the client's blob
//! plane, and survives a severed transport by resuming each subscription from
//! the cursor it held. It knows nothing of
//! components, ports, mounts, or pixels — it has no surface crate to know them
//! from — so whatever it can drive is, by construction, drivable by an attacher
//! with no page behind it.
//!
//! That makes it two things at once: a second embedder shaping the client
//! crate's API against a non-browser caller, and the executable form of the
//! claim that the attachment protocol carries no browser assumptions.
//!
//! **It is a test instrument, not a library to build daemons on.** The
//! ergonomics are built for assertions: every server frame it absorbs becomes an
//! [`Observation`] in an ordered queue, and the awaited helpers pump the driver
//! until the observation they want appears, leaving the rest of the queue in
//! order behind them. A real daemon would keep the queue and hand the events to
//! its own logic instead.
//!
//! [`relay`] is the fault injection the reconnect run needs: a severable TCP
//! relay to put in front of the peer, so a test can cut a live transport at the
//! socket rather than asking either end to pretend.

pub mod relay;

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::time::Duration;

use brenn_attach_client::blobs::{BlobEvent, BlobPlane, BlobStep};
use brenn_attach_client::conn::{ConnConfig, ConnEvent};
use brenn_attach_client::driver::{AttachDriver, DriverStep, IoEvent};
use brenn_attach_client::publish::{DeferredViews, OutboxSteps, Outboxes, PendingPublishes};
use brenn_attach_client::subs::{DeliverDisposition, Subscriptions};
use brenn_attach_client::transport::native::NativeConnector;
use brenn_attach_proto::{
    AlertSeverity, ClientFrame, PublishOutcome, ServerFrame, Urgency, VersionRange,
};

// The vocabulary this client's own API is stated in, re-exported so a caller
// names it through the crate it is calling rather than reaching past it.
pub use brenn_attach_client::blobs::{OpenRefusal, ReadId, ReadRefusal, UploadRefusal};
pub use brenn_attach_client::conn::{AttachmentFacts, DetachReason};
pub use brenn_attach_client::publish::{FlushBatch, PublishRequest};
pub use brenn_attach_client::subs::{
    ResumePolicy, SubscribeAck, SubscribeSettlement, SubscriptionDepths,
};
pub use brenn_attach_proto::{
    AttachmentName, BatchDeferredOp, BatchEntry, BlobFacts, BlobHandle, Cursor, DeferredOpKind,
    DeferredViewEntry, GapReason, MessageBody, PublishAttachment, PublishBatchOutcome,
};
pub use brenn_envelope::Attachments;
pub use uuid::Uuid;

/// How long any awaited helper will pump before it gives up and panics.
///
/// A generous bound whose only job is turning a hang into a failure with a
/// message: every wait here is on a local peer that answers in milliseconds, so
/// reaching this means something is wedged, not slow.
const WAIT_TIMEOUT: Duration = Duration::from_secs(10);

/// One message this attacher was delivered, flattened to what an assertion
/// reads.
///
/// `sender` is the peer's stamp, not the publisher's claim, which is why it is
/// worth asserting on at all. `body` is the body as the wire delivered it: its
/// bytes and content type under a version that carries them, its text alone
/// under one that does not. The rest of the envelope is dropped here: a
/// conformance run asserts on what the protocol decided, not on what a message
/// carried — apart from the message's id and its attachment references, which
/// are what a blob case opens.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Delivery {
    pub channel: String,
    /// The delivered message's id, which names it to `BlobOpen`.
    pub message_id: Uuid,
    /// The references the message carries, by attachment name.
    pub attachments: Attachments,
    /// The envelope sender the peer minted — bare for the attacher itself, or
    /// carrying the sub-identity an `attribution` named.
    pub sender: String,
    pub body: MessageBody,
    /// The delivery's span sequence, restarting at 1 with each subscription
    /// span.
    pub seq: u64,
    /// Messages this attachment lost on the channel before this one.
    pub dropped: u64,
}

impl Delivery {
    /// The body's text, for the cases that published text.
    ///
    /// # Panics
    ///
    /// If the body is not text: a case reading text off a non-text delivery
    /// has its own expectation wrong.
    pub fn text(&self) -> &str {
        self.body.as_text().unwrap_or_else(|| {
            panic!(
                "attach conformance: a delivery on {} holds {}, not text",
                self.channel,
                self.body.summary()
            )
        })
    }
}

/// Why an attachment ended for good.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TerminalCause {
    /// A server frame could not be reconciled with the protocol.
    Fatal { detail: String },
    /// The two ends speak no version in common.
    Incompatible {
        ours: VersionRange,
        theirs: VersionRange,
    },
    /// The peer closed with the code this client declared terminal.
    PeerClosed { code: u16, reason: String },
}

/// Something the attachment did that a test may assert on, in the order it
/// happened.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Observation {
    /// Negotiation completed and `Welcome` was accepted. Every subscription that
    /// survived the previous attachment has already been re-sent by the time
    /// this is observed.
    Attached(AttachmentFacts),
    /// The transport went away; a reconnect is on the backoff schedule.
    Detached { reason: DetachReason },
    /// The attachment is over and will not reconnect.
    Terminal(TerminalCause),
    /// A subscription was acknowledged.
    Subscribed { channel: String, ack: SubscribeAck },
    /// A subscribe was answered `Unavailable`: the channel is granted but not
    /// there. The plane has dropped this client's hold on it, so a later
    /// [`AttachClient::subscribe`] is what asks again.
    SubscribeUnavailable { channel: String },
    /// An envelope arrived and the subscription plane accepted it.
    Delivered(Delivery),
    /// A single publish was answered.
    Published {
        correlation: u64,
        outcome: PublishOutcome,
    },
    /// A batch flush was answered, and the outbox plane has settled it.
    BatchPublished {
        correlation: u64,
        outcome: PublishBatchOutcome,
    },
    /// A whole flush the outbox plane dropped — at a registrant's depth cap, or
    /// with the registration that owned it. Named rather than counted, because a
    /// drop is never silent.
    FlushDropped { registrant: String },
    /// A flush the peer refused after nobody was left to own it: ok'd entries
    /// that will never be applied anywhere.
    FlushLost {
        registrant: String,
        batch: Box<FlushBatch>,
    },
    /// The peer's snapshot of what one sub-identity has parked on one channel.
    Deferred {
        channel: String,
        attribution: Option<String>,
        entries: Vec<DeferredViewEntry>,
    },
    /// A publish that will never be answered: the transport went away while it
    /// was outstanding.
    PublishLost { correlation: u64 },
    /// The outbox plane finished with flushes naming these handles: applied,
    /// handed back lost, or dropped. One occurrence per naming.
    Released { handles: Vec<BlobHandle> },
    /// An upload was sealed: the handle is a held blob.
    Sealed { handle: BlobHandle },
    /// An upload ended without a held blob.
    UploadRefused {
        handle: BlobHandle,
        reason: UploadRefusal,
    },
    /// An open succeeded: the handle is a held blob of `size` bytes.
    Opened {
        handle: BlobHandle,
        size: u64,
        content_type: String,
    },
    /// An open ended without a held blob.
    OpenRefused {
        handle: BlobHandle,
        reason: OpenRefusal,
    },
    /// A read delivered every chunk; `bytes` is the range, reassembled.
    ReadDone {
        read: ReadId,
        handle: BlobHandle,
        bytes: Vec<u8>,
    },
    /// A read ended before its last chunk.
    ReadRefused {
        read: ReadId,
        handle: BlobHandle,
        reason: ReadRefusal,
    },
    /// The answer to a blob frame sent with [`AttachClient::send_raw`],
    /// as the peer wrote it.
    RawAnswer(ServerFrame),
}

/// What a successful open told the attacher.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpenedBlob {
    pub handle: BlobHandle,
    pub size: u64,
    pub content_type: String,
}

/// Which credential this attacher presents on the handshake.
///
/// The whole of the per-route difference an attacher sees. One route
/// authenticates a browser session, another authenticates a daemon; below the
/// connector both are the same code reading the same frames.
pub enum Credential {
    /// The raw `brenn_session` token, sent as a cookie.
    SessionCookie(String),
    /// A bearer token, sent as an `Authorization` header.
    Bearer(String),
}

/// What an [`AttachClient`] needs to reach its peer.
pub struct ClientConfig {
    /// The fully-formed websocket URL, query included. Composing whatever a
    /// route demands ahead of the socket is the attacher's business, exactly as
    /// it is the browser kernel's.
    pub url: String,
    /// What the connector authenticates with.
    pub credential: Credential,
    /// The build string put on this end's `Hello`, for the peer's logs.
    pub ident: String,
    /// The protocol versions this end offers, within `SUPPORTED_VERSIONS`.
    pub versions: VersionRange,
}

/// A non-browser attachment, driven by awaited assertions.
pub struct AttachClient {
    driver: AttachDriver<NativeConnector>,
    subs: Subscriptions,
    /// Tagged with the correlation itself: this client answers its caller from
    /// the observation queue rather than from a routing table, so the tag exists
    /// only to name what was lost when a transport dies mid-publish.
    pending: PendingPublishes<u64>,
    /// The atomic-flush plane, keyed by a registrant name this crate's caller
    /// chooses. A daemon's registrant is whatever unit of its own produces one
    /// activation's flush; nothing about the key reaches the wire.
    outboxes: Outboxes<String>,
    /// The peer's parked-set mirrors. Read-only here — the server is the parked
    /// set's authority, and this is the client's copy of what it last said.
    views: DeferredViews,
    /// The blob plane. Its tags are unused: every outcome event carries its
    /// handle.
    blobs: BlobPlane<()>,
    /// Chunks of each read not yet ended, in the order the plane delivered
    /// them — ascending offset within a read.
    read_bytes: BTreeMap<ReadId, Vec<u8>>,
    /// Handles and read correlations named by raw frames, whose answers are
    /// observed as they are rather than handed to the plane, which never
    /// minted them.
    raw_handles: BTreeSet<BlobHandle>,
    raw_reads: BTreeSet<u64>,
    next_correlation: u64,
    observed: VecDeque<Observation>,
    started: bool,
}

impl AttachClient {
    /// Build the client. Nothing connects until [`AttachClient::attach`].
    ///
    /// The timings are test timings: a short backoff so a reconnect run finishes
    /// promptly, and a liveness multiplier of 3, which is the browser kernel's
    /// too — the rule is the protocol's, not the page's.
    pub fn new(config: ClientConfig) -> Self {
        let ClientConfig {
            url,
            credential,
            ident,
            versions,
        } = config;
        let connector = match credential {
            Credential::SessionCookie(token) => NativeConnector::new(token),
            Credential::Bearer(token) => NativeConnector::with_bearer(token),
        };
        let driver = AttachDriver::new(
            ConnConfig {
                url,
                ident,
                initial_backoff: Duration::from_millis(20),
                max_backoff: Duration::from_millis(200),
                connect_timeout: Duration::from_secs(5),
                liveness_multiplier: 3,
                // Fixed: this is load-spreading entropy across a fleet, and there
                // is one of these.
                backoff_jitter_seed: 0x5eed_c0de,
                // No close code means anything special to a conformance run:
                // every peer close is an ordinary drop to reconnect from.
                terminal_close_codes: Vec::new(),
                versions,
            },
            connector,
        );
        Self {
            driver,
            subs: Subscriptions::new(),
            pending: PendingPublishes::new(),
            outboxes: Outboxes::new(),
            views: DeferredViews::new(),
            blobs: BlobPlane::new(),
            read_bytes: BTreeMap::new(),
            raw_handles: BTreeSet::new(),
            raw_reads: BTreeSet::new(),
            next_correlation: 1,
            observed: VecDeque::new(),
            started: false,
        }
    }

    /// Connect, negotiate, and return the transport facts the peer stated.
    ///
    /// Also the way to await a *re*attachment: the driver reconnects on its own
    /// schedule after a severed transport, so a caller that has observed a
    /// [`Observation::Detached`] calls this again to wait out the backoff.
    pub async fn attach(&mut self) -> AttachmentFacts {
        match self
            .take_first("an attachment", true, |o| {
                matches!(o, Observation::Attached(_))
            })
            .await
        {
            Observation::Attached(facts) => facts,
            other => unreachable!("the predicate admits only Attached, got {other:?}"),
        }
    }

    /// Subscribe `channel` and return the peer's acknowledgement.
    ///
    /// The subscription is held until [`AttachClient::unsubscribe`], which is
    /// what makes it survive a severed transport: a surviving subscription is
    /// re-sent at the next attachment carrying the cursor of the last delivery
    /// accepted on it.
    pub async fn subscribe(
        &mut self,
        channel: &str,
        depths: SubscriptionDepths,
        resume_policy: ResumePolicy,
    ) -> SubscribeAck {
        match self
            .subscribe_settlement(channel, depths, resume_policy)
            .await
        {
            SubscribeSettlement::Opened(ack) => ack,
            SubscribeSettlement::Unavailable => {
                panic!("the peer answered Unavailable on {channel}")
            }
        }
    }

    /// Subscribe `channel` and return whatever the peer settled it as, including
    /// a refusal — for a caller asserting on the refusal itself.
    pub async fn subscribe_settlement(
        &mut self,
        channel: &str,
        depths: SubscriptionDepths,
        resume_policy: ResumePolicy,
    ) -> SubscribeSettlement {
        let frames = self.subs.acquire(channel, depths, resume_policy);
        self.write(frames).await;
        self.next_subscribe_settlement(channel).await
    }

    /// Subscribe `channel` presenting `seed` as its resume claim, as an
    /// attacher does with a cursor it kept across its own restart, and return
    /// the peer's acknowledgement.
    pub async fn subscribe_from(
        &mut self,
        channel: &str,
        depths: SubscriptionDepths,
        seed: Cursor,
    ) -> SubscribeAck {
        let frames = self.subs.acquire_from(channel, depths, seed);
        self.write(frames).await;
        match self.next_subscribe_settlement(channel).await {
            SubscribeSettlement::Opened(ack) => ack,
            SubscribeSettlement::Unavailable => {
                panic!("the peer answered Unavailable on {channel}")
            }
        }
    }

    /// Send a `Subscribe` for `channel` and return without waiting for an
    /// answer.
    ///
    /// For the cases whose expected answer is *no frame at all*. A subscribe the
    /// peer judges a protocol violation is answered by closing the socket, so
    /// [`AttachClient::subscribe`] would pump past the detach, reconnect, re-send
    /// the held subscription, and earn the same close again until it timed out.
    /// The caller reads [`AttachClient::next_observation`] instead and asserts on
    /// the detach — and, having taken the pump into its own hands, no reconnect
    /// happens behind its back.
    pub async fn send_subscribe(
        &mut self,
        channel: &str,
        depths: SubscriptionDepths,
        resume_policy: ResumePolicy,
    ) {
        let frames = self.subs.acquire(channel, depths, resume_policy);
        self.write(frames).await;
    }

    /// The next acknowledgement for `channel`, pumping until one arrives.
    ///
    /// What a caller awaits after a reattachment: the subscriptions that
    /// survived were re-sent before [`AttachClient::attach`] returned, and this
    /// is the answer to one of them.
    pub async fn next_subscribe_ack(&mut self, channel: &str) -> SubscribeAck {
        match self.next_subscribe_settlement(channel).await {
            SubscribeSettlement::Opened(ack) => ack,
            SubscribeSettlement::Unavailable => {
                panic!("the peer answered Unavailable on {channel}")
            }
        }
    }

    /// The next settlement for `channel` — an acknowledgement or a refusal —
    /// pumping until one arrives.
    pub async fn next_subscribe_settlement(&mut self, channel: &str) -> SubscribeSettlement {
        let channel = channel.to_string();
        match self
            .take_first("a subscribe answer", true, |o| match o {
                Observation::Subscribed { channel: c, .. }
                | Observation::SubscribeUnavailable { channel: c } => *c == channel,
                _ => false,
            })
            .await
        {
            Observation::Subscribed { ack, .. } => SubscribeSettlement::Opened(ack),
            Observation::SubscribeUnavailable { .. } => SubscribeSettlement::Unavailable,
            other => unreachable!("the predicate admits only subscribe answers, got {other:?}"),
        }
    }

    /// Drop this client's reference on `channel`, closing the subscription.
    pub async fn unsubscribe(&mut self, channel: &str) {
        let frames = self.subs.release(channel);
        self.write(frames).await;
    }

    /// Publish one message and return the outcome the peer answered with.
    pub async fn publish(&mut self, request: PublishRequest) -> PublishOutcome {
        let correlation = self.next_correlation;
        self.next_correlation += 1;
        let frame = self.pending.send(correlation, correlation, request);
        self.write(vec![frame]).await;
        match self
            .take_first(
                "a publish answer",
                true,
                |o| matches!(o, Observation::Published { correlation: c, .. } if *c == correlation),
            )
            .await
        {
            Observation::Published { outcome, .. } => outcome,
            other => unreachable!("the predicate admits only Published, got {other:?}"),
        }
    }

    /// Send one publish and return the correlation it went out under, without
    /// waiting for the outcome.
    ///
    /// The publish-side [`AttachClient::send_subscribe`], for the same reason: a
    /// publish the peer judges a violation is answered with a closed socket
    /// rather than a `PublishResult`.
    pub async fn send_publish(&mut self, request: PublishRequest) -> u64 {
        let correlation = self.next_correlation;
        self.next_correlation += 1;
        let frame = self.pending.send(correlation, correlation, request);
        self.write(vec![frame]).await;
        correlation
    }

    /// Open an outbox for `registrant`, flushing under `attribution` and holding
    /// at most `depth` whole flushes while there is no wire.
    ///
    /// The atomic-flush plane is where deferral lives: parking a message, and
    /// the control ops against one already parked, ride
    /// [`ClientFrame::PublishBatch`] and nothing else.
    pub fn register_outbox(&mut self, registrant: &str, attribution: Option<&str>, depth: u64) {
        self.outboxes.register(
            registrant.to_string(),
            attribution.map(str::to_string),
            depth,
        );
    }

    /// Offer one activation's whole flush to `registrant`'s outbox and send
    /// whatever that produced.
    ///
    /// Returns without waiting: a flush is answered by a
    /// [`Observation::BatchPublished`], which the caller awaits with
    /// [`AttachClient::next_batch_outcome`], and a flush offered while the outbox
    /// is blocked is not on the wire at all yet.
    pub async fn flush(&mut self, registrant: &str, batch: FlushBatch) {
        let now = self.driver.now();
        let steps = self.outboxes.flush(registrant, batch, now);
        let frames = self.take_outbox_steps(steps);
        self.write(frames).await;
    }

    /// One flush carrying one buffered publish, parked at `deliver_after` when
    /// that is `Some`.
    pub fn parking(
        channel: &str,
        body: impl Into<MessageBody>,
        deliver_after: Option<u64>,
    ) -> FlushBatch {
        FlushBatch {
            entries: vec![BatchEntry {
                channel: channel.to_string(),
                body: body.into(),
                urgency: Urgency::Normal,
                deliver_after,
                attachments: Vec::new(),
                parameters: Default::default(),
                mqtt: None,
                id_seed: None,
            }],
            ops: Vec::new(),
        }
    }

    /// One flush carrying one control op against a message this sender parked.
    ///
    /// The target is named by the view entry rather than by a bare id, which is
    /// the only way a conforming attacher can name one: the ids it may act on
    /// are exactly those a sender-scoped [`ServerFrame::DeferredView`] showed it.
    pub fn controlling(
        channel: &str,
        target: &DeferredViewEntry,
        op: DeferredOpKind,
    ) -> FlushBatch {
        FlushBatch {
            entries: Vec::new(),
            ops: vec![BatchDeferredOp {
                channel: channel.to_string(),
                message_id: target.message_id,
                op,
            }],
        }
    }

    /// The next batch answer, pumping until one arrives.
    pub async fn next_batch_outcome(&mut self) -> PublishBatchOutcome {
        match self
            .take_first("a batch answer", true, |o| {
                matches!(o, Observation::BatchPublished { .. })
            })
            .await
        {
            Observation::BatchPublished { outcome, .. } => outcome,
            other => unreachable!("the predicate admits only BatchPublished, got {other:?}"),
        }
    }

    /// The next parked-set snapshot for `channel`, pumping until one arrives.
    ///
    /// A snapshot, not a delta: what it carries is the whole of what the peer
    /// says that sender holds on that channel at that instant.
    pub async fn next_deferred_view(
        &mut self,
        channel: &str,
        attribution: Option<&str>,
    ) -> Vec<DeferredViewEntry> {
        let channel = channel.to_string();
        let attribution = attribution.map(str::to_string);
        match self
            .take_first("a deferred view", true, |o| {
                matches!(o, Observation::Deferred { channel: c, attribution: a, .. }
                    if *c == channel && *a == attribution)
            })
            .await
        {
            Observation::Deferred { entries, .. } => entries,
            other => unreachable!("the predicate admits only Deferred, got {other:?}"),
        }
    }

    /// The mirror this client holds for `(channel, attribution)` right now, with
    /// no pumping — what a daemon's own logic would read before it acts.
    pub fn parked_view(&self, channel: &str, attribution: Option<&str>) -> &[DeferredViewEntry] {
        self.views.get(channel, attribution)
    }

    /// Send an alert.
    ///
    /// Fire-and-forget by the protocol's own shape rather than by choice: the
    /// alert plane deliberately touches no channel and answers no frame, so what
    /// a granted alert produces is visible only at the peer's dispatcher, and
    /// what an ungranted one produces is a closed socket.
    /// `attribution` names a declared sub-identity paging on its own right, or
    /// `None` for the attacher itself.
    pub async fn send_alert(
        &mut self,
        attribution: Option<&str>,
        severity: AlertSeverity,
        title: &str,
        body: &str,
    ) {
        self.write(vec![ClientFrame::Alert {
            attribution: attribution.map(str::to_string),
            severity,
            title: title.to_string(),
            body: body.to_string(),
        }])
        .await;
    }

    /// The next delivery on `channel`, pumping until one arrives.
    pub async fn next_delivery(&mut self, channel: &str) -> Delivery {
        let channel = channel.to_string();
        match self
            .take_first(
                "a delivery",
                true,
                |o| matches!(o, Observation::Delivered(d) if d.channel == channel),
            )
            .await
        {
            Observation::Delivered(delivery) => delivery,
            other => unreachable!("the predicate admits only Delivered, got {other:?}"),
        }
    }

    /// The next observation of any kind, pumping until there is one.
    ///
    /// The raw entry point, and the only one that will hand back a
    /// [`Observation::Terminal`]: the typed helpers panic on a terminal
    /// attachment, because nothing they promise can arrive after one.
    pub async fn next_observation(&mut self) -> Observation {
        self.take_first("an observation", false, |_| true).await
    }

    /// Upload `bytes` as one blob and wait for its seal.
    ///
    /// The chunking is the plane's: every range [`BlobPlane::next_chunk`] names
    /// is handed over in order, and the plane puts the seal behind the last.
    ///
    /// # Panics
    ///
    /// When the plane refuses the create locally: a case that wants a server's
    /// refusal of what the plane would not send sends it with
    /// [`AttachClient::send_raw`].
    pub async fn upload(
        &mut self,
        content_type: &str,
        bytes: &[u8],
    ) -> Result<BlobHandle, UploadRefusal> {
        let handle = self.send_upload(content_type, bytes).await;
        self.next_upload_outcome(handle).await.map(|()| handle)
    }

    /// [`AttachClient::upload`] without waiting: the create, every chunk and
    /// the seal are written back to back, and the handle is returned.
    pub async fn send_upload(&mut self, content_type: &str, bytes: &[u8]) -> BlobHandle {
        let size = bytes.len() as u64;
        let (handle, mut frames) = self
            .blobs
            .create((), content_type, size)
            .unwrap_or_else(|e| panic!("attach conformance: the plane refused a create: {e:?}"));
        while let Some(range) = self.blobs.next_chunk(handle) {
            let start = usize::try_from(range.offset).expect("an offset inside a slice");
            let chunk = bytes[start..start + range.len].to_vec();
            frames.extend(self.blobs.write_chunk(handle, chunk));
        }
        self.write(frames).await;
        handle
    }

    /// The outcome of the upload `handle`, pumping until it arrives.
    pub async fn next_upload_outcome(&mut self, handle: BlobHandle) -> Result<(), UploadRefusal> {
        match self
            .take_first("an upload outcome", true, |o| match o {
                Observation::Sealed { handle: h }
                | Observation::UploadRefused { handle: h, .. } => *h == handle,
                _ => false,
            })
            .await
        {
            Observation::Sealed { .. } => Ok(()),
            Observation::UploadRefused { reason, .. } => Err(reason),
            other => unreachable!("the predicate admits only upload outcomes, got {other:?}"),
        }
    }

    /// Open the attachment `name` of `message_id` on `channel` and wait for the
    /// answer.
    pub async fn open(
        &mut self,
        channel: &str,
        message_id: Uuid,
        name: &str,
    ) -> Result<OpenedBlob, OpenRefusal> {
        let handle = self.send_open(channel, message_id, name).await;
        self.next_open_outcome(handle).await
    }

    /// [`AttachClient::open`] without waiting.
    ///
    /// # Panics
    ///
    /// On a name outside the attachment name grammar, or when the plane
    /// refuses the open locally.
    pub async fn send_open(&mut self, channel: &str, message_id: Uuid, name: &str) -> BlobHandle {
        let name = AttachmentName::new(name)
            .unwrap_or_else(|e| panic!("attach conformance: attachment name {name:?}: {e:?}"));
        let (handle, frame) = self
            .blobs
            .open((), channel, message_id, name)
            .unwrap_or_else(|e| panic!("attach conformance: the plane refused an open: {e:?}"));
        self.write(vec![frame]).await;
        handle
    }

    /// The outcome of the open `handle`, pumping until it arrives.
    pub async fn next_open_outcome(
        &mut self,
        handle: BlobHandle,
    ) -> Result<OpenedBlob, OpenRefusal> {
        match self
            .take_first("an open outcome", true, |o| match o {
                Observation::Opened { handle: h, .. }
                | Observation::OpenRefused { handle: h, .. } => *h == handle,
                _ => false,
            })
            .await
        {
            Observation::Opened {
                handle,
                size,
                content_type,
            } => Ok(OpenedBlob {
                handle,
                size,
                content_type,
            }),
            Observation::OpenRefused { reason, .. } => Err(reason),
            other => unreachable!("the predicate admits only open outcomes, got {other:?}"),
        }
    }

    /// Read `[offset, offset + len)` of the held blob `handle`, reassembled
    /// from the plane's chunks.
    ///
    /// # Panics
    ///
    /// When the plane refuses the read locally (a range past the size).
    pub async fn read(
        &mut self,
        handle: BlobHandle,
        offset: u64,
        len: u64,
    ) -> Result<Vec<u8>, ReadRefusal> {
        let (read, frames) = self
            .blobs
            .read(handle, (), offset, len)
            .unwrap_or_else(|e| panic!("attach conformance: the plane refused a read: {e:?}"));
        self.read_bytes.insert(read, Vec::new());
        self.write(frames).await;
        match self
            .take_first("a read outcome", true, |o| match o {
                Observation::ReadDone { read: r, .. }
                | Observation::ReadRefused { read: r, .. } => *r == read,
                _ => false,
            })
            .await
        {
            Observation::ReadDone { bytes, .. } => Ok(bytes),
            Observation::ReadRefused { reason, .. } => Err(reason),
            other => unreachable!("the predicate admits only read outcomes, got {other:?}"),
        }
    }

    /// Give the handle up, sending whatever the plane's `close` returns — no
    /// frame for a handle that is already closing or gone — and answering
    /// whether a `BlobClose` was sent. Returns without waiting: `BlobClose` has
    /// no answer, and whatever the close ended joins the observation queue.
    pub async fn close_blob(&mut self, handle: BlobHandle) -> bool {
        let step = self.blobs.close(handle);
        let frames = self.take_blob_step(step);
        let sent = !frames.is_empty();
        self.write(frames).await;
        sent
    }

    /// Send `frame` as it is, past every plane: for the cases that must put on
    /// the wire what a conforming plane refuses to.
    ///
    /// A blob answer to a handle or read correlation a raw frame named is
    /// observed as an [`Observation::RawAnswer`]. The plane mints handles and
    /// correlations upward from 1, so a raw frame names values far above any
    /// the plane will reach, or it takes over the plane's answers.
    pub async fn send_raw(&mut self, frame: ClientFrame) {
        match &frame {
            ClientFrame::BlobCreate { handle, .. }
            | ClientFrame::BlobSeal { handle }
            | ClientFrame::BlobOpen { handle, .. } => {
                self.raw_handles.insert(*handle);
            }
            ClientFrame::BlobRead { correlation, .. } => {
                self.raw_reads.insert(*correlation);
            }
            _ => {}
        }
        self.write(vec![frame]).await;
    }

    /// The next answer to a raw frame, pumping until one arrives.
    pub async fn next_raw_answer(&mut self) -> ServerFrame {
        match self
            .take_first("a raw answer", true, |o| {
                matches!(o, Observation::RawAnswer(_))
            })
            .await
        {
            Observation::RawAnswer(frame) => frame,
            other => unreachable!("the predicate admits only RawAnswer, got {other:?}"),
        }
    }

    /// The outcome of the publish sent under `correlation` by
    /// [`AttachClient::send_publish`], pumping until it arrives.
    pub async fn next_publish_outcome(&mut self, correlation: u64) -> PublishOutcome {
        match self
            .take_first(
                "a publish answer",
                true,
                |o| matches!(o, Observation::Published { correlation: c, .. } if *c == correlation),
            )
            .await
        {
            Observation::Published { outcome, .. } => outcome,
            other => unreachable!("the predicate admits only Published, got {other:?}"),
        }
    }

    /// The next handles the outbox plane released, pumping until some are.
    pub async fn next_released(&mut self) -> Vec<BlobHandle> {
        match self
            .take_first("released handles", true, |o| {
                matches!(o, Observation::Released { .. })
            })
            .await
        {
            Observation::Released { handles } => handles,
            other => unreachable!("the predicate admits only Released, got {other:?}"),
        }
    }

    /// Whether a live attachment is up right now.
    pub fn is_attached(&self) -> bool {
        self.driver.is_active()
    }

    /// Whether this channel has a live wire subscription right now.
    pub fn is_subscribed(&self, channel: &str) -> bool {
        self.subs.is_active(channel)
    }

    /// End the attachment at this client's own request. Terminal.
    pub async fn close(&mut self) {
        let step = self.driver.close().await;
        self.absorb(step).await;
    }

    // -----------------------------------------------------------------------
    // The pump
    // -----------------------------------------------------------------------

    /// Take the first queued observation the predicate admits, pumping the
    /// driver until one appears.
    ///
    /// Removal by index rather than a pop-and-hold: the observations the
    /// predicate rejected keep their order and their place, so a caller that
    /// awaits an answer first and reads the deliveries afterwards still sees
    /// them in the order the peer sent them.
    async fn take_first(
        &mut self,
        what: &str,
        terminal_is_fatal: bool,
        admits: impl Fn(&Observation) -> bool,
    ) -> Observation {
        loop {
            if let Some(index) = self.observed.iter().position(&admits) {
                return self
                    .observed
                    .remove(index)
                    .expect("an index just found in the queue");
            }
            if terminal_is_fatal
                && let Some(Observation::Terminal(cause)) = self
                    .observed
                    .iter()
                    .find(|o| matches!(o, Observation::Terminal(_)))
            {
                panic!(
                    "attach conformance: waiting for {what}, but the attachment ended: {cause:?}"
                );
            }
            assert!(
                !self.driver.is_terminal(),
                "attach conformance: waiting for {what} on an attachment that is over"
            );
            match tokio::time::timeout(WAIT_TIMEOUT, self.step()).await {
                Ok(()) => {}
                Err(_) => panic!("attach conformance: timed out waiting for {what}"),
            }
        }
    }

    /// One turn of the embedder's loop: start it, run a connect it asked for, or
    /// wait for the next thing that concerns it.
    ///
    /// A connect is checked before the wait for the reason the driver's doc
    /// gives: it is a long await of its own, and this loop has no other arms to
    /// race it against.
    async fn step(&mut self) {
        if !self.started {
            self.started = true;
            let step = self.driver.start().await;
            self.absorb(step).await;
            return;
        }
        if let Some(url) = self.driver.take_pending_connect() {
            let input = self.driver.connect(&url).await;
            let step = self.driver.on_input(input).await;
            self.absorb(step).await;
            return;
        }
        match self.driver.wait().await {
            IoEvent::Conn(input) => {
                let step = self.driver.on_input(input).await;
                self.absorb(step).await;
            }
            IoEvent::RetryDue => {
                let now = self.driver.now();
                let steps = self.outboxes.on_retry_tick(now);
                let frames = self.take_outbox_steps(steps);
                self.write(frames).await;
            }
            // The release deadline is never armed: this client hosts no confined
            // channel, so there is no page-local parked set to release from.
            other => panic!("attach conformance: an unarmed deadline fired: {other:?}"),
        }
    }

    /// Turn one driver step into observations, executing whatever the planes
    /// answer with.
    ///
    /// Iterative rather than recursive: writing frames produces a step of its
    /// own (a failed write is a lost transport), and that step joins the same
    /// queue instead of nesting an async call inside itself.
    async fn absorb(&mut self, step: DriverStep) {
        let mut queue = VecDeque::from([step]);
        while let Some(step) = queue.pop_front() {
            for event in step.events {
                if let Some(next) = self.on_event(event).await {
                    queue.push_back(next);
                }
            }
            let Some(frame) = step.routed else { continue };
            match self.route(frame) {
                Ok(frames) => {
                    if let Some(next) = self.emit(frames).await {
                        queue.push_back(next);
                    }
                }
                // The planes above the connection judge the peer against a
                // contract the connection cannot check. A frame that fails one
                // of those checks is a peer that is not keeping it, which is
                // terminal — the same verdict the connection reaches on a frame
                // it cannot parse.
                Err(detail) => queue.push_back(self.driver.host_fatal(detail).await),
            }
        }
    }

    /// Record one connection event, answering with the step any frames it owed
    /// produced.
    async fn on_event(&mut self, event: ConnEvent) -> Option<DriverStep> {
        match event {
            ConnEvent::Attached(facts) => {
                // Before the observation: a caller that awaits the attachment
                // and immediately asserts on a subscription must not be able to
                // observe the gap between the two.
                let mut frames = self.subs.on_attached();
                // Must clear before the peer's re-seed: a mirror that survived
                // the gap could name messages nobody holds.
                self.views.clear();
                let now = self.driver.now();
                // Every queued flush survives: this client states no contract of
                // its own that a flush could stop satisfying between two
                // attachments.
                let steps = self.outboxes.on_attached(
                    facts.codec(),
                    facts.max_body_bytes as usize,
                    now,
                    |_, _| true,
                );
                frames.extend(self.take_outbox_steps(steps));
                self.blobs.on_attached(&facts);
                self.observed.push_back(Observation::Attached(facts));
                self.emit(frames).await
            }
            ConnEvent::Detached { reason } => {
                self.subs.on_detached();
                let steps = self.outboxes.on_detached();
                let frames = self.take_outbox_steps(steps);
                debug_assert!(frames.is_empty(), "a detach produces no frames to send");
                let events = self.blobs.on_detached();
                self.take_blob_events(events);
                for (correlation, _) in self.pending.fail_all() {
                    self.observed
                        .push_back(Observation::PublishLost { correlation });
                }
                self.observed.push_back(Observation::Detached { reason });
                None
            }
            ConnEvent::Fatal { detail } => {
                self.observed
                    .push_back(Observation::Terminal(TerminalCause::Fatal { detail }));
                None
            }
            ConnEvent::Incompatible { ours, theirs } => {
                self.observed
                    .push_back(Observation::Terminal(TerminalCause::Incompatible {
                        ours,
                        theirs,
                    }));
                None
            }
            ConnEvent::PeerClosedTerminal { code, reason } => {
                self.observed
                    .push_back(Observation::Terminal(TerminalCause::PeerClosed {
                        code,
                        reason,
                    }));
                None
            }
        }
    }

    /// Route one server frame into the plane that owns it, answering with the
    /// frames that plane wants sent.
    ///
    /// An `Err` is the peer breaking the protocol, not this client's own bug:
    /// both planes below answer that way for a frame they cannot reconcile.
    fn route(&mut self, frame: ServerFrame) -> Result<Vec<ClientFrame>, String> {
        match frame {
            ServerFrame::SubscribeResult {
                channel,
                outcome,
                replay_count,
                gap,
            } => {
                match self
                    .subs
                    .on_subscribe_result(&channel, outcome, replay_count, gap)?
                {
                    SubscribeSettlement::Opened(ack) => {
                        let frames = ack.frames.clone();
                        self.observed
                            .push_back(Observation::Subscribed { channel, ack });
                        Ok(frames)
                    }
                    SubscribeSettlement::Unavailable => {
                        self.observed
                            .push_back(Observation::SubscribeUnavailable { channel });
                        Ok(Vec::new())
                    }
                }
            }
            ServerFrame::Deliver { channel, rows } => {
                match self.subs.on_deliver(&channel, &rows)? {
                    // The observation queue is delivery-granular, not
                    // frame-granular: one pass is one delivery point on the wire
                    // and still N messages a client reads, so each row is its own
                    // observation carrying its own wire facts.
                    DeliverDisposition::Accept { .. } => {
                        for row in rows {
                            self.observed.push_back(Observation::Delivered(Delivery {
                                channel: channel.clone(),
                                message_id: row.envelope.message_id,
                                attachments: row.envelope.attachments,
                                sender: row.envelope.sender,
                                body: row.envelope.body,
                                seq: row.seq,
                                dropped: row.dropped,
                            }));
                        }
                    }
                    // A pass from a span this client has already left. It
                    // advanced nothing below and is nothing to assert on.
                    DeliverDisposition::Discard { .. } => {}
                }
                Ok(Vec::new())
            }
            ServerFrame::PublishResult {
                correlation,
                outcome,
            } => {
                let correlation = self.pending.on_result(correlation)?;
                self.observed.push_back(Observation::Published {
                    correlation,
                    outcome,
                });
                Ok(Vec::new())
            }
            ServerFrame::PublishBatchResult {
                correlation,
                outcome,
            } => {
                let now = self.driver.now();
                let answer = self.outboxes.on_batch_result(correlation, outcome, now)?;
                if let Some(batch) = answer.lost {
                    self.observed.push_back(Observation::FlushLost {
                        registrant: answer.registrant,
                        batch: Box::new(batch),
                    });
                }
                let frames = self.take_outbox_steps(answer.steps);
                self.observed.push_back(Observation::BatchPublished {
                    correlation,
                    outcome,
                });
                Ok(frames)
            }
            ServerFrame::DeferredView {
                channel,
                attribution,
                entries,
            } => {
                self.views
                    .on_view(channel.clone(), attribution.clone(), entries.clone());
                self.observed.push_back(Observation::Deferred {
                    channel,
                    attribution,
                    entries,
                });
                Ok(Vec::new())
            }
            frame @ (ServerFrame::BlobCreateResult { .. }
            | ServerFrame::BlobSealResult { .. }
            | ServerFrame::BlobOpenResult { .. }
            | ServerFrame::BlobReadResult { .. }) => {
                let raw = match &frame {
                    ServerFrame::BlobCreateResult { handle, .. }
                    | ServerFrame::BlobSealResult { handle, .. }
                    | ServerFrame::BlobOpenResult { handle, .. } => {
                        self.raw_handles.contains(handle)
                    }
                    ServerFrame::BlobReadResult { correlation, .. } => {
                        self.raw_reads.remove(correlation)
                    }
                    _ => unreachable!("matched as a blob answer above"),
                };
                if raw {
                    self.observed.push_back(Observation::RawAnswer(frame));
                    return Ok(Vec::new());
                }
                let step = self.blobs.on_frame(frame)?;
                Ok(self.take_blob_step(step))
            }
            // The connection consumes its own frames and routes nothing else.
            other => Err(format!(
                "a frame the connection should have consumed reached a plane above it: {other:?}"
            )),
        }
    }

    /// Write frames the planes produced, or drop them when there is no wire.
    ///
    /// Dropping off `Active` is correct rather than lenient: the subscription
    /// plane answers with frames whenever its statement changes, and a statement
    /// made while detached is re-sent whole at the next attachment.
    async fn emit(&mut self, frames: Vec<ClientFrame>) -> Option<DriverStep> {
        if frames.is_empty() || !self.driver.is_active() {
            return None;
        }
        Some(self.driver.send(frames).await)
    }

    fn take_outbox_steps(&mut self, steps: OutboxSteps<String>) -> Vec<ClientFrame> {
        self.driver.set_retry_wakeup(steps.retry_wakeup);
        for registrant in steps.dropped {
            self.observed
                .push_back(Observation::FlushDropped { registrant });
        }
        if !steps.released.is_empty() {
            self.observed.push_back(Observation::Released {
                handles: steps.released,
            });
        }
        steps.frames
    }

    fn take_blob_step(&mut self, step: BlobStep<()>) -> Vec<ClientFrame> {
        self.take_blob_events(step.events);
        step.frames
    }

    /// Turn the plane's events into observations, and a read's chunks into
    /// its bytes.
    fn take_blob_events(&mut self, events: Vec<BlobEvent<()>>) {
        for event in events {
            let observation = match event {
                BlobEvent::Sealed { handle, .. } => Observation::Sealed { handle },
                BlobEvent::UploadRefused { handle, reason, .. } => {
                    Observation::UploadRefused { handle, reason }
                }
                BlobEvent::Opened {
                    handle,
                    size,
                    content_type,
                    ..
                } => Observation::Opened {
                    handle,
                    size,
                    content_type,
                },
                BlobEvent::OpenRefused { handle, reason, .. } => {
                    Observation::OpenRefused { handle, reason }
                }
                BlobEvent::Chunk { read, bytes, .. } => {
                    self.read_bytes
                        .get_mut(&read)
                        .expect("a chunk of a read this client started")
                        .extend(bytes);
                    continue;
                }
                BlobEvent::ReadDone { read, handle, .. } => Observation::ReadDone {
                    read,
                    handle,
                    bytes: self
                        .read_bytes
                        .remove(&read)
                        .expect("a read this client started"),
                },
                BlobEvent::ReadRefused {
                    read,
                    handle,
                    reason,
                    ..
                } => {
                    self.read_bytes.remove(&read);
                    Observation::ReadRefused {
                        read,
                        handle,
                        reason,
                    }
                }
            };
            self.observed.push_back(observation);
        }
    }

    /// [`emit`](AttachClient::emit) for a caller-initiated write, absorbing what
    /// it produced.
    async fn write(&mut self, frames: Vec<ClientFrame>) {
        if let Some(step) = self.emit(frames).await {
            self.absorb(step).await;
        }
    }
}
