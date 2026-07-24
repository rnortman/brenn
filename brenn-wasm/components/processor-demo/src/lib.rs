// Demo WASM component for the `brenn:processor` world.
//
// For each new envelope (activation.ports[*].envelopes[new_from..]):
//   - Parses the JSON; returns Err(MalformedEnvelope) on parse failure.
//   - Asserts the `channel` field is non-empty; returns Err(ProcessingFailed)
//     if not.
//   - If the body is exactly the sentinel `"__trap__"`, traps unconditionally
//     so the always-trap acceptance criterion is exercisable.
//   - If `envelope_type == Webhook`: parses `body` as a WebhookEnvelope,
//     then publishes the inner `body` on port "out". If the inner body is the
//     sentinel `"__defer__"`, schedules a deferred self-publish on "out" one
//     minute out (via the host-stamped activation `now`) instead of an immediate
//     publish. A publish error returns Err(ProcessingFailed) with the diagnostic.
//
// Does not import `store` (import-GC strips it; host links it regardless —
// exercising the subset-instantiation property).
//
// Returns Ok on success (all new entries processed).

use brenn_guest::{Activation, Error, MessageEnvelopeExt, Processor, publish, publish_deferred};

struct ProcessorDemo;

impl Processor for ProcessorDemo {
    fn receive(activation: Activation) -> Result<(), Error> {
        for window in activation.port_windows() {
            for env in window.new_envelopes() {
                let env = env?;

                if env.channel.is_empty() {
                    return Err(Error::failed("envelope missing non-empty 'channel' field"));
                }

                if env.body == "__trap__" {
                    unreachable!("processor-demo: deliberate trap on sentinel body __trap__");
                }

                if env.envelope_type == brenn_guest::ChannelScheme::Webhook {
                    let webhook = env.webhook_body()?;
                    // Backend activations always carry a host-stamped `now`;
                    // its absence traps.
                    if webhook.body == "__defer__" {
                        let now = activation
                            .now()
                            .expect("backend activation carries a host-stamped now");
                        publish_deferred("out", "deferred-payload", now + 60_000)?;
                    } else {
                        publish("out", &webhook.body)?;
                    }
                }
            }
        }

        Ok(())
    }
}

brenn_guest::export_processor!(ProcessorDemo);
