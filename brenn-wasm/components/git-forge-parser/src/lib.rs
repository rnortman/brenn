// Git forge push-webhook parser (brenn:processor world).
//
// The parser is the first sandboxed stage of the git webhook pipeline. It
// subscribes to per-forge webhook channels (one input port per forge) and
// republishes a normalized push event onto the repo-sync channel. Forge
// discrimination is structural: the input port names the forge, so the guest
// never sniffs headers to guess it.
//
// Grants: `ports` (publish) + `log` + `blobs` (a push body over the bus's body
// cap arrives as the `payload` attachment). Stateless — no store, config, or
// alert.
//
// Per new message on an input port:
//   1. Read the message's webhook transport metadata. A message without it
//      returns an activation error → host quarantine + alert (a webhook message
//      without its metadata is a host-side bug, not traffic).
//   2. Read the forge's event-type header (case-insensitive name). The forgejo
//      port reads `X-Forgejo-Event`, falling back to `X-Gitea-Event`; the github
//      port reads `X-GitHub-Event`. Value other than `push` → info log, drop.
//      Header absent → warn log, drop (authenticated sender, wrong dialect).
//   3. Parse the forge JSON payload (the body, or the `payload` attachment) for
//      `repository.ssh_url` / `repository.clone_url`.
//      Malformed JSON or no non-empty URL → warn log, drop.
//   4. Publish the normalized push event to the `push-events` port.

mod spec;

use crate::spec::{InPort, log};
use brenn_guest::{
    Activation, Body, Error, MessageEnvelopeExt, Processor, WebhookTransport, blobs, serde_json,
};
use serde::{Deserialize, Serialize};

/// Subset of a forge push payload we extract remotes from. Both Forgejo and
/// GitHub push payloads carry `repository.ssh_url` / `repository.clone_url`
/// (GitHub's is a superset for these fields). An empty string is treated as
/// absent.
#[derive(Deserialize)]
struct ForgePayload {
    repository: ForgeRepository,
}

#[derive(Deserialize)]
struct ForgeRepository {
    ssh_url: Option<String>,
    clone_url: Option<String>,
}

/// Normalized push event published on `push-events`. `remotes` is the ordered,
/// deduplicated list of non-empty ssh-then-clone URLs. Additive schema: `v`
/// bumps only on an incompatible change.
#[derive(Serialize)]
struct PushEvent<'a> {
    v: u32,
    event: &'a str,
    forge: &'a str,
    endpoint: &'a str,
    remotes: Vec<String>,
    received_at: String,
}

impl spec::PushEventsPayload for PushEvent<'_> {}

struct GitForgeParser;

/// Case-insensitive header lookup. Webhook transport headers carry lowercased
/// names, but `eq_ignore_ascii_case` keeps this robust regardless.
fn header<'a>(env: &'a WebhookTransport, name: &str) -> Option<&'a str> {
    env.headers
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case(name))
        .map(|(_, v)| v.as_str())
}

/// Resolve the forge name and event-type header value for an input port. Total
/// over the ports the specification declares, which is every port the host can
/// bind.
fn forge_and_event(port: InPort, env: &WebhookTransport) -> (&'static str, Option<&str>) {
    match port {
        InPort::Forgejo => (
            "forgejo",
            header(env, "x-forgejo-event").or_else(|| header(env, "x-gitea-event")),
        ),
        InPort::Github => ("github", header(env, "x-github-event")),
    }
}

/// Ordered, deduplicated non-empty remotes: ssh_url first, then clone_url.
fn extract_remotes(payload: &ForgePayload) -> Vec<String> {
    let mut remotes = Vec::new();
    for url in [&payload.repository.ssh_url, &payload.repository.clone_url]
        .into_iter()
        .flatten()
    {
        let url = url.trim();
        if !url.is_empty() && !remotes.iter().any(|r| r == url) {
            remotes.push(url.to_string());
        }
    }
    remotes
}

impl Processor for GitForgeParser {
    fn receive(activation: Activation) -> Result<Option<Body>, Error> {
        for window in activation.port_windows() {
            let in_port = InPort::of(window)?;
            let port = in_port.name();
            for msg in window.new_messages() {
                // Step 1: a webhook message without its metadata is a host-side
                // bug. The SDK helper also rejects a non-webhook message
                // misrouted here.
                let envelope = msg.envelope()?;
                let env = envelope.webhook_transport()?;

                // Step 2: event-type filter.
                let (forge, event_type) = forge_and_event(in_port, env);
                let Some(event_type) = event_type else {
                    log::warn(format!(
                        "git-forge-parser: {port} envelope (endpoint {}) missing event-type \
                         header; dropping",
                        env.endpoint_slug
                    ));
                    continue;
                };
                if event_type != "push" {
                    log::info(format!(
                        "git-forge-parser: non-push event '{event_type}' on {port}; dropping"
                    ));
                    continue;
                }

                // Step 3: parse the forge payload and extract remotes.
                let bytes = blobs::payload(msg)?;
                let payload: ForgePayload = match serde_json::from_slice(&bytes) {
                    Ok(p) => p,
                    Err(e) => {
                        log::warn(format!(
                            "git-forge-parser: {port} push payload JSON parse failed ({e}); \
                             dropping"
                        ));
                        continue;
                    }
                };
                let remotes = extract_remotes(&payload);
                if remotes.is_empty() {
                    log::warn(format!(
                        "git-forge-parser: {port} push payload has no remote URL; dropping"
                    ));
                    continue;
                }

                // Step 4: publish the normalized push event.
                let event = PushEvent {
                    v: 1,
                    event: "push",
                    forge,
                    endpoint: &env.endpoint_slug,
                    remotes,
                    received_at: env.received_at.to_rfc3339(),
                };
                spec::push_events().publish(&event)?;
            }
        }
        Ok(None)
    }
}

brenn_guest::export_processor!(GitForgeParser);
