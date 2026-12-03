//! Catching a deliberate panic and rendering its message.
//!
//! A panic is normally a death. In a few places it is a *verdict* instead: the
//! asserts are the single source of the refusal text, and a tool that reports
//! rather than dies catches the unwind and prints what the assert said. Those
//! places need two things, and both are here so that there is one answer to
//! each: suppress the default hook's own `thread '…' panicked at …` line so the
//! output does not carry two competing texts, and pull the message out of the
//! payload.

use std::any::Any;
use std::cell::{Cell, RefCell};
use std::future::Future;
use std::panic::{AssertUnwindSafe, PanicHookInfo, UnwindSafe};
use std::pin::Pin;
use std::sync::OnceLock;
use std::task::{Context, Poll};

/// The prefix a panic message carries when it refuses operator configuration.
///
/// A caught payload is classified by its text, so the producers and the
/// classifier have to agree on a spelling. This constant is that agreement: a
/// validator on a path a reporting tool runs builds its message with it, and
/// the classifier matches on it. On boot-only paths nothing classifies the
/// text, which is why refusals there are spelled freely.
pub const CONFIG_REFUSAL: &str = "config: ";

/// The prefix a panic message carries when it reports a host defect on a path a
/// reporting tool also runs.
///
/// The counterpart of [`CONFIG_REFUSAL`]: an assert that fires only when the
/// host is wrong, not when the configuration is, wants to reach the operator as
/// a bug report with its backtrace rather than as a verdict on a file that is
/// fine.
pub const HOST_DEFECT: &str = "boot: ";

thread_local! {
    /// Set only for the duration of a [`catch_quietly`] call on this thread.
    static SUPPRESS_HOOK: Cell<bool> = const { Cell::new(false) };
}

thread_local! {
    /// Panics observed on this thread that were not raised under
    /// [`catch_quietly`]'s quiet flag.
    static UNEXPECTED_PANICS: Cell<u64> = const { Cell::new(0) };
}

thread_local! {
    /// `(file, line)` of the last panic raised under [`catch_quietly`]'s quiet
    /// flag on this thread.
    static QUIET_PANIC_LOCATION: RefCell<Option<(String, u32)>> = const { RefCell::new(None) };
}

static HOOK_INSTALLED: OnceLock<()> = OnceLock::new();

/// Install the delegating hook once, for the whole process.
///
/// Taking the hook and putting it back around each `catch_unwind` is the
/// obvious shape and it is wrong: the hook is process-global, the test harness
/// runs threads in parallel, and two overlapping swaps lose the real hook for
/// the rest of the process — every later panic anywhere then prints nothing.
/// So the real hook is captured once and wrapped, and the suppression is a
/// thread-local flag: nothing is ever taken away from another thread.
///
/// A panic outside the quiet window is also counted on the panicking thread,
/// for [`unexpected_panics`]; a quiet-window panic is neither printed nor
/// counted; its location is kept for [`last_quiet_panic_location`].
fn install_hook() {
    HOOK_INSTALLED.get_or_init(|| {
        let previous = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |info: &PanicHookInfo<'_>| {
            if SUPPRESS_HOOK.with(Cell::get) {
                let location = info
                    .location()
                    .map(|location| (location.file().to_string(), location.line()));
                QUIET_PANIC_LOCATION.with(|slot| *slot.borrow_mut() = location);
                return;
            }
            UNEXPECTED_PANICS.with(|n| n.set(n.get() + 1));
            previous(info);
        }));
    });
}

/// Run `f`, catching a panic without letting the default hook print it.
///
/// Only this thread goes quiet, and only for this call: a panic on any other
/// thread reports normally throughout. The flag is restored rather than
/// cleared, so an inner call returning does not un-quiet an outer one still
/// running.
///
/// The caller decides what the payload means — [`panic_message`] renders the
/// ones that carry text, and a payload that carries none is the caller's to
/// re-panic on.
pub fn catch_quietly<R, F: FnOnce() -> R + UnwindSafe>(f: F) -> Result<R, Box<dyn Any + Send>> {
    install_hook();
    let previously_suppressed = SUPPRESS_HOOK.with(|s| s.replace(true));
    let outcome = std::panic::catch_unwind(f);
    SUPPRESS_HOOK.with(|s| s.set(previously_suppressed));
    outcome
}

/// `(file, line)` the last panic [`catch_quietly`] caught on this thread was
/// raised at, as the panic hook reports it — the location an operator's alert
/// carries. `None` before any such panic.
pub fn last_quiet_panic_location() -> Option<(String, u32)> {
    QUIET_PANIC_LOCATION.with(|slot| slot.borrow().clone())
}

/// Panics observed on this thread outside any [`catch_quietly`] window.
///
/// Installs the delegating hook if nothing on this process has yet, so a
/// reading taken before any `catch_quietly` call still counts what follows.
/// Monotonic per thread; callers compare two readings rather than testing for
/// zero.
pub fn unexpected_panics() -> u64 {
    install_hook();
    UNEXPECTED_PANICS.with(Cell::get)
}

/// Run `task`, aborting the process if polling it panics.
///
/// A panic in a spawned tokio task unwinds that task alone and leaves the
/// process serving without it. For a task the process cannot run correctly
/// without, spawn it through this: the panic then becomes process death, and
/// systemd restarts. The panic hook has already logged and alerted by the time
/// the panic is caught here, so the evidence is out first; `message` is logged
/// at `error` just before the abort.
///
/// Only a panic raised while polling `task` aborts. Dropping the task — runtime
/// teardown, or a test's runtime unwinding after its own assertion failed — is
/// not one, and a `catch_unwind` inside `task` still catches what it catches.
pub async fn abort_on_panic<F: Future>(message: &'static str, task: F) -> F::Output {
    AbortOnPanic {
        message,
        task: Box::pin(task),
    }
    .await
}

struct AbortOnPanic<F> {
    message: &'static str,
    task: Pin<Box<F>>,
}

impl<F: Future> Future for AbortOnPanic<F> {
    type Output = F::Output;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
        let message = self.message;
        let task = self.task.as_mut();
        match std::panic::catch_unwind(AssertUnwindSafe(|| task.poll(cx))) {
            Ok(poll) => poll,
            Err(_) => {
                tracing::error!("{message}");
                std::process::abort();
            }
        }
    }
}

/// Await every task in `set` and return their outputs in completion order.
///
/// A task that panicked re-raises its own payload here, so the caller dies with
/// the original message and location. A task that ended any other way — tokio
/// cancelled it, which only an abort or the runtime's teardown does — panics
/// naming `what`: nothing in the set is aborted, so a cancelled task means the
/// caller's assumption about its tasks is wrong.
pub async fn join_set_reraising<T: 'static>(
    mut set: tokio::task::JoinSet<T>,
    what: &str,
) -> Vec<T> {
    let mut outputs = Vec::with_capacity(set.len());
    while let Some(joined) = set.join_next().await {
        match joined {
            Ok(output) => outputs.push(output),
            Err(e) => match e.try_into_panic() {
                Ok(payload) => std::panic::resume_unwind(payload),
                Err(e) => panic!("{what}: a task ended without finishing: {e}"),
            },
        }
    }
    outputs
}

/// The text of a panic payload, if it carries any.
///
/// `String` is what a formatted `panic!("…{x}")` produces and `&'static str`
/// what a bare literal produces; those two are every panic that says something.
/// `None` means the payload came from `panic_any` with some other type, which no
/// assert produces.
pub fn panic_message(payload: &(dyn Any + Send)) -> Option<&str> {
    if let Some(message) = payload.downcast_ref::<String>() {
        return Some(message.as_str());
    }
    payload.downcast_ref::<&'static str>().copied()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_formatted_panic_renders_its_message() {
        let payload = catch_quietly(|| panic!("fmt {}", 42)).unwrap_err();
        assert_eq!(panic_message(&*payload), Some("fmt 42"));
    }

    #[test]
    fn a_literal_panic_renders_its_message() {
        let payload = catch_quietly(|| panic!("bare literal")).unwrap_err();
        assert_eq!(panic_message(&*payload), Some("bare literal"));
    }

    #[test]
    fn a_payload_carrying_no_text_renders_nothing() {
        let payload = catch_quietly(|| std::panic::panic_any(42u64)).unwrap_err();
        assert_eq!(panic_message(&*payload), None);
    }

    #[test]
    fn a_value_passes_through_when_nothing_panics() {
        assert_eq!(catch_quietly(|| 7).unwrap(), 7);
    }

    /// Nesting must not un-quiet an outer window: an inner call restores what
    /// it found rather than clearing, so the outer call's remaining statements
    /// panic as quietly as its first ones did.
    #[test]
    fn a_nested_call_leaves_the_outer_window_suppressed() {
        let still_suppressed = catch_quietly(|| {
            let _ = catch_quietly(|| panic!("inner"));
            SUPPRESS_HOOK.with(Cell::get)
        });
        assert!(still_suppressed.unwrap());
    }

    /// The suppression is this thread's and this call's. Were it the process's,
    /// a panic anywhere else during the window would print nothing — which is a
    /// red test run with no message and no location.
    #[test]
    fn suppression_ends_with_the_call() {
        let _ = catch_quietly(|| panic!("quiet"));
        assert!(!SUPPRESS_HOOK.with(Cell::get));
    }

    #[test]
    fn a_quiet_panic_leaves_its_location() {
        let line = line!() + 1;
        catch_quietly(|| panic!("located")).unwrap_err();
        assert_eq!(
            last_quiet_panic_location(),
            Some((file!().to_string(), line))
        );
    }

    #[tokio::test]
    async fn a_join_set_returns_every_output() {
        let mut set = tokio::task::JoinSet::new();
        for n in 0..3u32 {
            set.spawn(async move { n });
        }
        let mut outputs = join_set_reraising(set, "test").await;
        outputs.sort_unstable();
        assert_eq!(outputs, vec![0, 1, 2]);
    }

    #[tokio::test]
    async fn a_joined_panic_is_reraised_with_its_own_payload() {
        let mut set = tokio::task::JoinSet::<()>::new();
        // `resume_unwind` runs no panic hook, so the test prints nothing.
        set.spawn(async { std::panic::resume_unwind(Box::new("task's own")) });
        let payload = tokio::spawn(join_set_reraising(set, "test"))
            .await
            .unwrap_err()
            .into_panic();
        assert_eq!(panic_message(&*payload), Some("task's own"));
    }

    #[tokio::test]
    async fn a_cancelled_task_panics_naming_the_set() {
        let mut set = tokio::task::JoinSet::<()>::new();
        set.spawn(std::future::pending());
        set.abort_all();
        let payload = tokio::spawn(join_set_reraising(set, "the sessions"))
            .await
            .unwrap_err()
            .into_panic();
        assert!(
            panic_message(&*payload)
                .is_some_and(|m| m.starts_with("the sessions: a task ended without finishing")),
        );
    }

    // The counter tests compare two readings: libtest may reuse a thread, so
    // an earlier test's panics can already be in the count.

    #[test]
    fn a_raw_caught_panic_is_counted() {
        let before = unexpected_panics();
        std::panic::catch_unwind(|| panic!("raw")).unwrap_err();
        assert_eq!(unexpected_panics() - before, 1);
    }

    #[test]
    fn a_quiet_panic_is_not_counted() {
        let before = unexpected_panics();
        catch_quietly(|| panic!("quiet")).unwrap_err();
        assert_eq!(unexpected_panics() - before, 0);
    }

    #[test]
    fn a_quiet_window_inside_a_raw_catch_counts_only_the_outer_panic() {
        let before = unexpected_panics();
        std::panic::catch_unwind(|| {
            catch_quietly(|| panic!("inner")).unwrap_err();
            panic!("outer");
        })
        .unwrap_err();
        assert_eq!(unexpected_panics() - before, 1);
    }
}
