// Generated from no-inbound.brenn — do not edit.

//! A component nothing publishes to: it is activated only for its own deferred
//! views, so its inbound enum is uninhabited and classifying a window always
//! fails.
//!
//! The whole port surface the specification states; a guest uses the part of it
//! that it needs.

#![allow(dead_code, unused_imports)]

use brenn_guest::serde;

/// The ports the specification declares as inbound — `in` and `io`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InPort {}

impl InPort {
    /// Every inbound port, in the order the specification declares them.
    pub const ALL: [InPort; 0] = [];

    /// The name this port is published and bound under.
    pub const fn name(self) -> &'static str {
        match self {}
    }

    /// The port a name spells, or nothing where it spells none.
    pub fn from_name(_name: &str) -> Option<InPort> {
        None
    }

    /// Classify an activation window.
    ///
    /// A port the specification does not declare is not bad input: the
    /// artifact is hash-bound to the specification that generated this
    /// module, so an undeclared port means the host handed over a window it
    /// could not have been configured to produce. The activation fails.
    pub fn of(window: &brenn_guest::PortWindow) -> Result<InPort, brenn_guest::Error> {
        InPort::from_name(window.port()).ok_or_else(|| {
            brenn_guest::Error::failed(format!(
                "activation on port `{}`, which this component does not declare",
                window.port()
            ))
        })
    }
}

/// A typed publish handle for the `beats` port. Bind the payload type once:
/// `const OUT: OutPort<Body> = spec::beats();`
pub const fn beats<T: serde::Serialize>() -> brenn_guest::OutPort<T> {
    brenn_guest::OutPort::new("beats")
}

/// The port names as text, for the parts of the SDK that take one.
pub mod port {
    pub const BEATS: &str = "beats";
}
