//! A transport payload carried as a blob: the bytes written to one new blob,
//! named on the message as its one attachment `payload` beside an empty text
//! body. The one routine for both directions of a foreign transport: an
//! outbound MQTT publish over the body cap, and an inbound payload over it.

use std::fmt;
use std::sync::Arc;

use brenn_envelope::AttachmentName;
pub use brenn_envelope::PAYLOAD_ATTACHMENT;
use brenn_messaging_store::blob::{BlobError, BlobHold, BlobStore, HeldAttachments};

/// A payload's bytes, shared with whatever owns them (a broker packet, a
/// request body, an outbound publish's buffer) rather than copied.
pub(crate) type PayloadBytes = Arc<dyn AsRef<[u8]> + Send + Sync>;

/// Why the blob store refused a payload blob.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BlobRefusal {
    /// The payload is over the store's `max_blob_bytes`.
    TooLarge { reason: String },
    /// The store's budget is spent.
    BudgetExhausted { reason: String },
    /// The store failed to write the file.
    Io { reason: String },
}

impl fmt::Display for BlobRefusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            BlobRefusal::TooLarge { reason }
            | BlobRefusal::BudgetExhausted { reason }
            | BlobRefusal::Io { reason } => f.write_str(reason),
        }
    }
}

/// Write `bytes` to a new blob in `store`, typed `content_type`, on the
/// blocking pool.
///
/// # Panics
///
/// On a content type the store refuses (every caller checked it first) and
/// on any other refusal one whole write cannot meet.
pub(crate) async fn write_payload_blob(
    store: Arc<BlobStore>,
    bytes: PayloadBytes,
    content_type: String,
) -> Result<BlobHold, BlobRefusal> {
    tokio::task::spawn_blocking(move || write_blob(&store, &content_type, (*bytes).as_ref()))
        .await
        .expect("the payload blob write panicked")
}

/// `hold` as the one attachment `payload`.
pub(crate) fn payload_attachments(hold: BlobHold) -> HeldAttachments {
    let name = AttachmentName::new(PAYLOAD_ATTACHMENT)
        .expect("`payload` is a well-formed attachment name");
    HeldAttachments::new([(name, hold)]).expect("one attachment is within every bound")
}

/// Create, write and seal one blob holding `bytes`.
fn write_blob(
    store: &Arc<BlobStore>,
    content_type: &str,
    bytes: &[u8],
) -> Result<BlobHold, BlobRefusal> {
    let refused = |e: BlobError| match e {
        BlobError::TooLarge { .. } => BlobRefusal::TooLarge {
            reason: e.to_string(),
        },
        BlobError::BudgetExhausted { .. } => BlobRefusal::BudgetExhausted {
            reason: e.to_string(),
        },
        BlobError::Io(_) => BlobRefusal::Io {
            reason: e.to_string(),
        },
        other => panic!("writing a payload blob: {other}"),
    };
    let mut writer = store.create(content_type).map_err(refused)?;
    writer.write(0, bytes).map_err(refused)?;
    Ok(writer
        .seal()
        .unwrap_or_else(|_| panic!("a blob written whole in one write seals")))
}
