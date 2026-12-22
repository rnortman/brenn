// Fuel-exhaustion test fixture for the `brenn:processor` world.
//
// Behaviour:
//   - A new envelope whose text contains `spins=<n>;`: spins `n` times and goes on,
//     so the outcome depends on the fuel granted.
//   - Any other new envelope: enters an infinite loop — the host fuel budget traps
//     it as ProcessorOutcome::Trap.
//   - If all port-windows are pure context (no new entries): returns Ok.

#[allow(dead_code, clippy::all)]
mod bindings;

use bindings::Guest;
use bindings::brenn::processor::types::{Activation, ReceiveError};

struct ProcessorExhaust;

/// The `n` of a `spins=<n>;` in `envelope`.
fn bounded_spins(envelope: &str) -> Option<u64> {
    let (_, rest) = envelope.split_once("spins=")?;
    let (count, _) = rest.split_once(';')?;
    Some(count.parse().expect("spins=<n>; states a count"))
}

/// `count` turns the optimizer cannot eliminate.
#[inline(never)]
fn spin(count: u64) {
    for turn in 0..count {
        std::hint::black_box(turn);
    }
}

/// Infinite spin loop that the optimizer cannot eliminate.
///
/// `std::hint::black_box` around the counter prevents the compiler from proving
/// the loop terminates and optimising it into a single return. Wasmtime's fuel
/// mechanism traps the loop before it ever finishes.
#[inline(never)]
fn spin_forever() {
    let mut x: u64 = std::hint::black_box(1u64);
    loop {
        x = std::hint::black_box(x).wrapping_add(std::hint::black_box(1u64));
        if std::hint::black_box(x) == std::hint::black_box(0u64) {
            return;
        }
    }
}

impl Guest for ProcessorExhaust {
    fn receive(a: Activation) -> Result<Option<String>, ReceiveError> {
        for port_window in &a.ports {
            for envelope in port_window
                .envelopes
                .iter()
                .skip(port_window.new_from as usize)
            {
                match bounded_spins(envelope) {
                    Some(count) => spin(count),
                    None => spin_forever(),
                }
            }
        }

        Ok(None)
    }
}

bindings::export!(ProcessorExhaust with_types_in bindings);
