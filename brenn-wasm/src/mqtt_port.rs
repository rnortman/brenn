//! The backend host side of `brenn:processor/mqtt-port@0.4.0`.
//!
//! A publish here is a port publish: it runs `do_publish` with the options
//! the guest stated, is buffered, flushed and charged as
//! `blobs.publish-parameterized` is, and asks no MQTT admission. Where the
//! message goes is the port's binding; the options ride the buffered entry to
//! the committed row, where the reader lays them over the binding's.

use wasmtime::component::Resource;

use crate::blobs::{BlobHandle, processor_urgency};
use crate::processor_v0_2_bindings::brenn::processor0_2_0::bus as bus_v0_2;
use crate::processor_v0_4_bindings::brenn::processor0_4_0::mqtt_port as wit;
use crate::{GuestMqttPortOptions, GuestPublishTo, ProcessorData, PublishRefusal};

impl wit::Host for ProcessorData {
    fn publish(
        &mut self,
        port: String,
        body: bus_v0_2::Body,
        attachments: Vec<(String, Resource<BlobHandle>)>,
        options: wit::PublishOptions,
    ) -> wasmtime::Result<Result<String, wit::PublishError>> {
        if let Some(refusal) = self.refuse_without_ports() {
            return Ok(Err(refusal.into_mqtt_port()));
        }
        let stated = GuestMqttPortOptions {
            qos: options.qos,
            retain: options.retain,
            lifetime: options.lifetime,
        };
        Ok(self
            .do_publish(
                GuestPublishTo::mqtt_port(port, body.into(), options.parameters, stated),
                options.urgency.map(processor_urgency),
                options.deliver_after,
                &attachments,
            )?
            .map(|id| {
                id.expect("a publish stating parameters is answered with the id it minted")
                    .to_string()
            })
            .map_err(PublishRefusal::into_mqtt_port))
    }

    fn outcome_port(&mut self, port: String) -> wasmtime::Result<Option<String>> {
        self.typed_port(&port, "outcome-port")?;
        Ok(self.mqtt_typed_ports[&port].clone())
    }
}

impl PublishRefusal {
    /// The refusal as `mqtt-port.publish` reads it: an option fault in its
    /// own case, anything else as `blobs.publish-parameterized` spells it.
    pub(crate) fn into_mqtt_port(self) -> wit::PublishError {
        match self {
            Self::InvalidOption(why) => wit::PublishError::InvalidOption(why),
            plain => wit::PublishError::Plain(plain.into_parameterized()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::processor_v0_3_bindings::brenn::processor0_3_0::blobs as blobs_wit;

    /// An option fault has its own case; every other refusal is spelled as
    /// `publish-parameterized` spells it, parameter faults included.
    #[test]
    fn an_mqtt_port_refusal_wraps_what_publish_parameterized_answers() {
        assert!(matches!(
            PublishRefusal::InvalidOption("qos 3 is not 0, 1 or 2".into()).into_mqtt_port(),
            wit::PublishError::InvalidOption(why) if why == "qos 3 is not 0, 1 or 2"
        ));
        assert!(matches!(
            PublishRefusal::InvalidParameter("parameter `device` is empty".into()).into_mqtt_port(),
            wit::PublishError::Plain(blobs_wit::ParameterizedPublishError::InvalidParameter(_))
        ));
        assert!(matches!(
            PublishRefusal::NotPermitted.into_mqtt_port(),
            wit::PublishError::Plain(blobs_wit::ParameterizedPublishError::Plain(
                blobs_wit::PublishError::Plain(crate::ports_v0_2::PublishError::NotPermitted)
            ))
        ));
    }

    /// No other contract can carry an option fault: each converter panics.
    #[test]
    #[should_panic(expected = "InvalidOption")]
    fn a_ports_publish_cannot_carry_an_option_fault() {
        PublishRefusal::InvalidOption("x".into()).into_v0_2();
    }

    #[test]
    #[should_panic(expected = "InvalidOption")]
    fn a_parameterized_publish_cannot_carry_an_option_fault() {
        PublishRefusal::InvalidOption("x".into()).into_parameterized();
    }

    #[test]
    #[should_panic(expected = "InvalidOption")]
    fn an_mqtt_publish_cannot_carry_an_option_fault() {
        PublishRefusal::InvalidOption("x".into()).into_mqtt_tracked();
    }
}
