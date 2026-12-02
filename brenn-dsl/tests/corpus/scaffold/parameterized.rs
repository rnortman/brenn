// Generated from parameterized.brenn — do not edit.

//! A component whose ports declare the parameters a publish on them supplies:
//! two on an `out` port with a doctype, one on an `io` port, and none on a
//! plain `out` port beside them. A parameterized port's handle publishes
//! through the `blobs` interface, so the class requires it.
//!
//! The whole port surface the specification states; a guest uses the part of it
//! that it needs.

#![allow(dead_code, unused_imports, clippy::enum_variant_names)]

#[cfg(target_arch = "wasm32")]
use brenn_guest::serde;

/// The ports the specification declares as inbound — `in` and `io`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InPort {
    Relay,
}

impl InPort {
    /// Every inbound port, in the order the specification declares them.
    pub const ALL: [InPort; 1] = [InPort::Relay];

    /// The name this port is published and bound under.
    pub const fn name(self) -> &'static str {
        match self {
            InPort::Relay => "relay",
        }
    }

    /// The port a name spells, or nothing where it spells none.
    pub fn from_name(name: &str) -> Option<InPort> {
        match name {
            "relay" => Some(InPort::Relay),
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

/// The payload types this guest publishes on the `reading` port. Bind a type to
/// the port once, as an impl:
/// `impl spec::ReadingPayload for Body<'_> {}`
#[cfg(target_arch = "wasm32")]
pub trait ReadingPayload: serde::Serialize {}

/// The values of the `reading` port's parameters: one field per parameter the
/// specification declares, so a literal of this struct names each exactly
/// once.
#[cfg(target_arch = "wasm32")]
pub struct ReadingParameters<'a> {
    /// The `site` parameter.
    pub site: &'a str,
    /// The `sensor-id` parameter.
    pub sensor_id: &'a str,
}

/// A typed publish handle for the `reading` port, over any payload bound to it
/// by `ReadingPayload`. Its publish takes a value for each parameter the port declares.
///
/// **Requires grants:** `ports` and `blobs`.
#[cfg(target_arch = "wasm32")]
pub struct ReadingOutPort<T> {
    _marker: ::core::marker::PhantomData<fn() -> T>,
}

/// The publish handle for the `reading` port, over any payload bound to it by
/// `ReadingPayload`. An owned payload binds through a `const`:
/// `const READING: spec::ReadingOutPort<Body> = spec::reading();`
/// A borrowed payload cannot be named in one, so publish it inline:
/// `spec::reading().publish(&body, spec::ReadingParameters { site, sensor_id }, PublishOptions::default())?`.
///
/// The port declares parameters, so the parameterless SDK publishes —
/// `publish` and its kin, by the port's name — trap on it.
///
/// **Requires grants:** `ports` and `blobs`.
///
/// Doctype: `brenn.scaffold.reading@1`.
#[cfg(target_arch = "wasm32")]
pub const fn reading<T: ReadingPayload>() -> ReadingOutPort<T> {
    ReadingOutPort {
        _marker: ::core::marker::PhantomData,
    }
}

#[cfg(target_arch = "wasm32")]
impl<T: ReadingPayload> ReadingOutPort<T> {
    /// Serialize `value` and publish it, untyped text, with `parameters` and
    /// `options`; returns the id the message is committed under.
    pub fn publish(
        &self,
        value: &T,
        parameters: ReadingParameters<'_>,
        options: brenn_guest::PublishOptions,
    ) -> Result<brenn_guest::uuid::Uuid, brenn_guest::PublishParameterizedJsonError> {
        brenn_guest::publish_parameterized_json(
            "reading",
            value,
            &[
                ("site", parameters.site),
                ("sensor-id", parameters.sensor_id),
            ],
            options,
        )
    }
}

/// The payload types this guest publishes on the `relay` port. Bind a type to
/// the port once, as an impl:
/// `impl spec::RelayPayload for Body<'_> {}`
#[cfg(target_arch = "wasm32")]
pub trait RelayPayload: serde::Serialize {}

/// The values of the `relay` port's parameters: one field per parameter the
/// specification declares, so a literal of this struct names each exactly
/// once.
#[cfg(target_arch = "wasm32")]
pub struct RelayParameters<'a> {
    /// The `device` parameter.
    pub device: &'a str,
}

/// A typed publish handle for the `relay` port, over any payload bound to it
/// by `RelayPayload`. Its publish takes a value for each parameter the port declares.
///
/// **Requires grants:** `ports` and `blobs`.
#[cfg(target_arch = "wasm32")]
pub struct RelayOutPort<T> {
    _marker: ::core::marker::PhantomData<fn() -> T>,
}

/// The publish handle for the `relay` port, over any payload bound to it by
/// `RelayPayload`. An owned payload binds through a `const`:
/// `const RELAY: spec::RelayOutPort<Body> = spec::relay();`
/// A borrowed payload cannot be named in one, so publish it inline:
/// `spec::relay().publish(&body, spec::RelayParameters { device }, PublishOptions::default())?`.
///
/// The port declares parameters, so the parameterless SDK publishes —
/// `publish` and its kin, by the port's name — trap on it.
///
/// **Requires grants:** `ports` and `blobs`.
#[cfg(target_arch = "wasm32")]
pub const fn relay<T: RelayPayload>() -> RelayOutPort<T> {
    RelayOutPort {
        _marker: ::core::marker::PhantomData,
    }
}

#[cfg(target_arch = "wasm32")]
impl<T: RelayPayload> RelayOutPort<T> {
    /// Serialize `value` and publish it, untyped text, with `parameters` and
    /// `options`; returns the id the message is committed under.
    pub fn publish(
        &self,
        value: &T,
        parameters: RelayParameters<'_>,
        options: brenn_guest::PublishOptions,
    ) -> Result<brenn_guest::uuid::Uuid, brenn_guest::PublishParameterizedJsonError> {
        brenn_guest::publish_parameterized_json(
            "relay",
            value,
            &[("device", parameters.device)],
            options,
        )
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
    /// Doctype: `brenn.scaffold.reading@1`.
    pub const READING: &str = "reading";
    pub const RELAY: &str = "relay";
    pub const BEATS: &str = "beats";
}

// One re-export per capability the specification declares. Reaching a
// capability through this module is what makes deleting its word from the
// specification break the guest compile.
#[cfg(target_arch = "wasm32")]
pub use brenn_guest::blobs;
