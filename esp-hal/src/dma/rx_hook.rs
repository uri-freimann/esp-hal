//! EOF hooks of RX buffers that process data without being awaited.

use esp_sync::NonReentrantMutex;

use super::*;
use crate::asynch::AtomicWaker;

// Keyed by the channel's RX waker, which leaves the DMA engines unchanged.
const SLOTS: usize = 4;

type Slot = Option<(usize, RxHook)>;

static HOOKS: NonReentrantMutex<[Slot; SLOTS]> = NonReentrantMutex::new([None; SLOTS]);

/// Called from the RX interrupt handler. See [`DmaRxBuffer::rx_hook`].
#[doc(hidden)]
#[derive(Clone, Copy)]

pub struct RxHook {
    /// The flag is set if reception failed.
    pub(super) call: fn(*const (), bool),
    pub(super) context: *const (),
}

// SAFETY: hooks are only created for `'static + Sync` contexts.
unsafe impl Send for RxHook {}

fn key(waker: &'static AtomicWaker) -> usize {
    core::ptr::from_ref(waker) as usize
}

fn failures() -> EnumSet<DmaRxInterrupt> {
    DmaRxInterrupt::DescriptorError | DmaRxInterrupt::DescriptorEmpty | DmaRxInterrupt::ErrorEof
}

pub(super) fn interrupts() -> EnumSet<DmaRxInterrupt> {
    failures() | DmaRxInterrupt::SuccessfulEof
}

pub(super) fn set(waker: &'static AtomicWaker, hook: Option<RxHook>) {
    let key = key(waker);
    HOOKS.with(|slots| {
        for slot in slots.iter_mut() {
            if matches!(slot, Some((k, _)) if *k == key) {
                *slot = None;
            }
        }
        if let Some(hook) = hook {
            let free = slots.iter_mut().find(|slot| slot.is_none());
            *unwrap!(free, "too many DMA RX hooks") = Some((key, hook));
        }
    });
}

pub(super) fn get(waker: &'static AtomicWaker) -> Option<RxHook> {
    let key = key(waker);
    HOOKS.with(|slots| {
        slots
            .iter()
            .flatten()
            .find(|(k, _)| *k == key)
            .map(|(_, hook)| *hook)
    })
}

pub(super) fn run(
    rx: &impl InterruptAccess<DmaRxInterrupt>,
    hook: RxHook,
    pending: EnumSet<DmaRxInterrupt>,
) {
    if pending.is_empty() {
        return;
    }

    let failed = !pending.is_disjoint(failures());
    if failed {
        // Failures stay pending, so that the driver can still report them.
        rx.unlisten(EnumSet::all());
    }
    // Clear before processing: a later EOF raises the interrupt again.
    rx.clear(DmaRxInterrupt::SuccessfulEof);

    (hook.call)(hook.context, failed);
}
