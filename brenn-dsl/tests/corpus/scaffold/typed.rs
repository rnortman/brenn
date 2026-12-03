// Generated from typed.brenn — do not edit.

//! A component with two `out` ports typed to MQTT — one declaring a parameter
//! and a doctype, one declaring none — beside a plain `out` port. A typed
//! port's handle publishes through the `mqtt-port` interface, so the class
//! requires it.
//!
//! The whole port surface the specification states; a guest uses the part of it
//! that it needs.

#![allow(dead_code, unused_imports, clippy::enum_variant_names)]

#[cfg(target_arch = "wasm32")]
use brenn_guest::serde;

/// The ports the specification declares as inbound — `in` and `io`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InPort {
    Delivery,
}

impl InPort {
    /// Every inbound port, in the order the specification declares them.
    pub const ALL: [InPort; 1] = [InPort::Delivery];

    /// The name this port is published and bound under.
    pub const fn name(self) -> &'static str {
        match self {
            InPort::Delivery => "delivery",
        }
    }

    /// The port a name spells, or nothing where it spells none.
    pub fn from_name(name: &str) -> Option<InPort> {
        match name {
            "delivery" => Some(InPort::Delivery),
            _ => None,
        }
    }

    /// Classify an activation window.
    ///
    /// A port the specification does not declare is not bad input: the
    /// artifact is hash-bound to the specification that generated this
    /// module, so an undeclared port means the host handed over a window it
    /// could not have been configured to produce. The activation fails.
    #[cfg(target_arch = "wasm32")]
    pub fn of(window: &brenn_guest::PortWindow) -> Result<InPort, brenn_guest::Error> {
        InPort::from_name(window.port()).ok_or_else(|| {
            brenn_guest::Error::failed(format!(
                "activation on port `{}`, which this component does not declare",
                window.port()
            ))
        })
    }
}

/// The ports the specification declares `sync` — the causes this component
/// answers a call on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SyncPort {}

impl SyncPort {
    /// Every sync port, in the order the specification declares them.
    pub const ALL: [SyncPort; 0] = [];

    /// The name this port is called on.
    pub const fn name(self) -> &'static str {
        match self {}
    }

    /// The port a name spells, or nothing where it spells none.
    pub fn from_name(_name: &str) -> Option<SyncPort> {
        None
    }

    /// The declared sync port this activation was called on: `Ok(None)` on an
    /// asynchronous activation, `Ok(Some(_))` on a sync call to a declared
    /// port.
    ///
    /// Any other sync cause — a name the specification does not declare, and
    /// the reserved mount port, which no specification declares — fails the
    /// activation: the artifact is hash-bound to the specification that
    /// generated this module, so the host handed over a cause it could not
    /// have been configured to produce. A kind that mounts asks
    /// `sync_is(MOUNT)` before classifying, as it must build its view before
    /// it handles anything.
    #[cfg(target_arch = "wasm32")]
    pub fn of(
        activation: &brenn_guest::Activation,
    ) -> Result<Option<SyncPort>, brenn_guest::Error> {
        let Some(port) = activation.sync() else {
            return Ok(None);
        };
        match SyncPort::from_name(port) {
            Some(port) => Ok(Some(port)),
            None => Err(brenn_guest::Error::failed(format!(
                "sync call on port `{port}`, which this component does not declare",
            ))),
        }
    }
}

// The SDK takes a declared port and nothing else: `Activation::sync_is` is
// generic over this trait, and the only other implementor is the reserved
// mount cause.
#[cfg(target_arch = "wasm32")]
impl brenn_guest::SyncPortName for SyncPort {
    fn name(self) -> &'static str {
        self.name()
    }
}

// A gesture may be wired to a declared port and to nothing else:
// `dom::listen` is generic over this trait, which the mount cause does not
// implement, and this enum is its only implementor.
#[cfg(target_arch = "wasm32")]
impl brenn_guest::ListenPort for SyncPort {}

/// The payload types this guest publishes on the `state` port. Bind a type to
/// the port once, as an impl:
/// `impl spec::StatePayload for Body<'_> {}`
#[cfg(target_arch = "wasm32")]
pub trait StatePayload: serde::Serialize {}

/// The values of the `state` port's parameters: one field per parameter the
/// specification declares, so a literal of this struct names each exactly
/// once.
#[cfg(target_arch = "wasm32")]
pub struct StateParameters<'a> {
    /// The `device` parameter.
    pub device: &'a str,
}

/// A typed publish handle for the `state` port, which the specification
/// declares `on mqtt`, over any payload bound to it by `StatePayload`.
/// Its publish may state the message's QoS, retain flag and lifetime.
///
/// **Requires grants:** `ports`, `blobs` and `mqtt-port`.
#[cfg(target_arch = "wasm32")]
pub struct StateOutPort<T> {
    _marker: ::core::marker::PhantomData<fn() -> T>,
}

/// The publish handle for the `state` port, over any payload bound to it by
/// `StatePayload`. An owned payload binds through a `const`:
/// `const STATE: spec::StateOutPort<Body> = spec::state();`
/// A borrowed payload cannot be named in one, so publish it inline:
/// `spec::state().publish(&body, spec::StateParameters { device }, PublishOptions::default())?`,
/// where `PublishOptions` is `brenn_guest::mqtt_port`'s.
///
/// **Requires grants:** `ports`, `blobs` and `mqtt-port`.
///
/// Doctype: `brenn.scaffold.state@1`.
#[cfg(target_arch = "wasm32")]
pub const fn state<T: StatePayload>() -> StateOutPort<T> {
    StateOutPort {
        _marker: ::core::marker::PhantomData,
    }
}

#[cfg(target_arch = "wasm32")]
impl<T: StatePayload> StateOutPort<T> {
    /// Serialize `value` and publish it, untyped text, with `parameters` and
    /// `options`; returns the id the message is committed under.
    pub fn publish(
        &self,
        value: &T,
        parameters: StateParameters<'_>,
        options: brenn_guest::mqtt_port::PublishOptions,
    ) -> Result<brenn_guest::uuid::Uuid, brenn_guest::mqtt_port::PublishJsonError> {
        brenn_guest::mqtt_port::publish_json(
            "state",
            value,
            &[("device", parameters.device)],
            options,
        )
    }

    /// This component's input port on which the reports about this port's
    /// messages arrive, or `None` when none will reach it.
    pub fn outcome_port(&self) -> Option<String> {
        brenn_guest::mqtt_port::outcome_port("state")
    }
}

/// The payload types this guest publishes on the `ended` port. Bind a type to
/// the port once, as an impl:
/// `impl spec::EndedPayload for Body<'_> {}`
#[cfg(target_arch = "wasm32")]
pub trait EndedPayload: serde::Serialize {}

/// A typed publish handle for the `ended` port, which the specification
/// declares `on mqtt`, over any payload bound to it by `EndedPayload`.
/// Its publish may state the message's QoS, retain flag and lifetime.
///
/// **Requires grants:** `ports`, `blobs` and `mqtt-port`.
#[cfg(target_arch = "wasm32")]
pub struct EndedOutPort<T> {
    _marker: ::core::marker::PhantomData<fn() -> T>,
}

/// The publish handle for the `ended` port, over any payload bound to it by
/// `EndedPayload`. An owned payload binds through a `const`:
/// `const ENDED: spec::EndedOutPort<Body> = spec::ended();`
/// A borrowed payload cannot be named in one, so publish it inline:
/// `spec::ended().publish(&body, PublishOptions::default())?`,
/// where `PublishOptions` is `brenn_guest::mqtt_port`'s.
///
/// **Requires grants:** `ports`, `blobs` and `mqtt-port`.
#[cfg(target_arch = "wasm32")]
pub const fn ended<T: EndedPayload>() -> EndedOutPort<T> {
    EndedOutPort {
        _marker: ::core::marker::PhantomData,
    }
}

#[cfg(target_arch = "wasm32")]
impl<T: EndedPayload> EndedOutPort<T> {
    /// Serialize `value` and publish it, untyped text, with `options`;
    /// returns the id the message is committed under.
    pub fn publish(
        &self,
        value: &T,
        options: brenn_guest::mqtt_port::PublishOptions,
    ) -> Result<brenn_guest::uuid::Uuid, brenn_guest::mqtt_port::PublishJsonError> {
        brenn_guest::mqtt_port::publish_json("ended", value, &[], options)
    }

    /// This component's input port on which the reports about this port's
    /// messages arrive, or `None` when none will reach it.
    pub fn outcome_port(&self) -> Option<String> {
        brenn_guest::mqtt_port::outcome_port("ended")
    }
}

/// The payload types this guest publishes on the `beats` port. Bind a type to
/// the port once, as an impl:
/// `impl spec::BeatsPayload for Body<'_> {}`
#[cfg(target_arch = "wasm32")]
pub trait BeatsPayload: serde::Serialize {}

/// A typed publish handle for the `beats` port, over any payload bound to it
/// by `BeatsPayload`. An owned payload binds through a `const`:
/// `const OUT: OutPort<Body> = spec::beats();`
/// A borrowed payload cannot be named in one, so publish it inline:
/// `spec::beats().publish(&body)?`.
#[cfg(target_arch = "wasm32")]
pub const fn beats<T: BeatsPayload>() -> brenn_guest::OutPort<T> {
    brenn_guest::OutPort::new("beats")
}

/// The port names as text, for the parts of the SDK that take one.
pub mod port {
    pub const DELIVERY: &str = "delivery";
    /// Doctype: `brenn.scaffold.state@1`.
    pub const STATE: &str = "state";
    pub const ENDED: &str = "ended";
    pub const BEATS: &str = "beats";
}

// One re-export per capability the specification declares. Reaching a
// capability through this module is what makes deleting its word from the
// specification break the guest compile.
#[cfg(target_arch = "wasm32")]
pub use brenn_guest::blobs;
#[cfg(target_arch = "wasm32")]
pub use brenn_guest::mqtt_port;
