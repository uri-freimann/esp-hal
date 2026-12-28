//! Zero-copy pool of variable-size packets; the DMA is never restarted.
//!
//! All chunks that are not part of a packet are queued for the DMA. A packet is the chain of
//! chunks up to the one with `suc_eof`. The RX EOF interrupt cuts complete packets off the
//! head of the queue; dropping a [`Packet`] appends its chunks to the tail.

use core::{
    future::poll_fn,
    marker::PhantomData,
    ptr::{addr_of, addr_of_mut, null_mut},
    sync::atomic::{Ordering, fence},
    task::Poll,
};

use esp_sync::NonReentrantMutex;

use super::*;
use crate::{asynch::AtomicWaker, rtc_cntl::WakeLock};

const ALIGN: usize = 64;
const MAX_CHUNK: usize = 4096 - ALIGN;

/// Reception stopped: the queue ran out, or the DMA failed. Start the transfer again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct Overrun;

struct Core {
    /// Armed list: queued for the DMA.
    head: *mut DmaDescriptor,
    tail: *mut DmaDescriptor,
    armed: usize,
    /// Ready packets, oldest first, linked through the `next` of their last descriptor.
    ready_first: *mut DmaDescriptor,
    ready_last: *mut DmaDescriptor,
    ready: usize,
    largest: usize,
    min_reserve: usize,
    /// Keep only the latest ready packet.
    latest: bool,
    overrun: bool,
    dropped: u32,
}

// SAFETY: the pointers refer to memory exclusively borrowed by the pool.
unsafe impl Send for Core {}

impl Core {
    const fn new() -> Self {
        Self {
            head: null_mut(),
            tail: null_mut(),
            armed: 0,
            ready_first: null_mut(),
            ready_last: null_mut(),
            ready: 0,
            largest: 0,
            min_reserve: 0,
            latest: false,
            overrun: false,
            dropped: 0,
        }
    }

    unsafe fn next(d: *mut DmaDescriptor) -> *mut DmaDescriptor {
        unsafe { addr_of!((*d).next).read_volatile() }
    }

    unsafe fn set_next(d: *mut DmaDescriptor, next: *mut DmaDescriptor) {
        unsafe { addr_of_mut!((*d).next).write_volatile(next) }
    }

    /// Returns (last descriptor, chunks, bytes) of a complete packet.
    unsafe fn measure(mut d: *mut DmaDescriptor) -> (*mut DmaDescriptor, usize, usize) {
        let (mut chunks, mut bytes) = (0, 0);
        loop {
            let flags = unsafe { addr_of!((*d).flags).read_volatile() };
            chunks += 1;
            bytes += flags.length() as usize;
            if flags.suc_eof() {
                return (d, chunks, bytes);
            }
            d = unsafe { Self::next(d) };
        }
    }

    unsafe fn release(&mut self, mut d: *mut DmaDescriptor, chunks: usize) {
        for _ in 0..chunks {
            unsafe {
                let next = Self::next(d);
                (*d).next = null_mut();
                (*d).reset_for_rx();
                fence(Ordering::SeqCst);
                // Link only a complete descriptor: the DMA may be running.
                Self::set_next(self.tail, d);
                self.tail = d;
                d = next;
            }
            self.armed += 1;
        }
        fence(Ordering::SeqCst);
    }

    unsafe fn pop_ready(&mut self) -> Option<(*mut DmaDescriptor, usize, usize)> {
        if self.ready == 0 {
            return None;
        }
        let first = self.ready_first;
        let (last, chunks, bytes) = unsafe { Self::measure(first) };
        self.ready_first = unsafe { Self::next(last) };
        self.ready -= 1;
        Some((first, chunks, bytes))
    }

    unsafe fn discard_oldest(&mut self) -> bool {
        let Some((first, chunks, _)) = (unsafe { self.pop_ready() }) else {
            return false;
        };
        unsafe { self.release(first, chunks) };
        self.dropped = self.dropped.wrapping_add(1);
        true
    }

    unsafe fn collect(&mut self) -> Result<(), Overrun> {
        loop {
            let mut d = self.head;
            loop {
                let flags = unsafe { addr_of!((*d).flags).read_volatile() };
                if flags.owner() {
                    return Ok(()); // still being received
                }
                if d == self.tail {
                    return Err(Overrun);
                }
                if flags.suc_eof() {
                    break;
                }
                d = unsafe { Self::next(d) };
            }

            let first = self.head;
            let (last, chunks, bytes) = unsafe { Self::measure(first) };
            self.head = unsafe { Self::next(last) };
            self.armed -= chunks;

            if bytes == 0 {
                unsafe { self.release(first, chunks) };
                continue;
            }

            if self.latest {
                unsafe { self.discard_oldest() };
            }

            if self.ready == 0 {
                self.ready_first = first;
            } else {
                unsafe { Self::set_next(self.ready_last, first) };
            }
            self.ready_last = last;
            self.ready += 1;

            self.largest = self.largest.max(chunks);
            let reserve = (self.largest + self.largest.div_ceil(4)).max(self.min_reserve);
            while self.armed < reserve {
                if !unsafe { self.discard_oldest() } {
                    break;
                }
            }
        }
    }

    /// Prepares the armed list for a (re)start. Ready and taken packets stay valid.
    unsafe fn arm(&mut self) -> *mut DmaDescriptor {
        self.overrun = false;
        let mut d = self.head;
        loop {
            unsafe { (*d).reset_for_rx() };
            if d == self.tail {
                break;
            }
            d = unsafe { Self::next(d) };
        }
        unsafe { (*d).next = null_mut() };
        fence(Ordering::SeqCst);
        self.head
    }
}

/// Bookkeeping of a [`DmaRxPacketBuf`], provided by the caller.
pub struct DmaRxPacketBufState {
    core: NonReentrantMutex<Core>,
    waker: AtomicWaker,
}

impl DmaRxPacketBufState {
    /// Creates an empty state.
    pub const fn new() -> Self {
        Self {
            core: NonReentrantMutex::new(Core::new()),
            waker: AtomicWaker::new(),
        }
    }

    fn on_rx(context: *const (), failed: bool) {
        // SAFETY: `context` comes from a `&'static Self`, see `rx_hook`.
        let state = unsafe { &*context.cast::<Self>() };
        state.core.with(|core| {
            if unsafe { core.collect() }.is_err() || failed {
                core.overrun = true;
            }
        });
        state.waker.wake();
    }
}

impl Default for DmaRxPacketBufState {
    fn default() -> Self {
        Self::new()
    }
}

/// DMA receive buffer that yields variable-size packets without copying.
///
/// The source must generate EOF at each packet boundary. Reception may start in the middle
/// of a packet. It needs an async driver.
///
/// Memory is reserved for the next packet (the largest seen plus 25%, or `with_reserve`).
/// Ready packets are queued, or only the latest one is kept, see `with_latest_only`. They
/// are discarded, oldest first, to keep that reserve; this includes the newest
/// one if packets held by the application leave no other choice.
pub struct DmaRxPacketBuf {
    state: &'static DmaRxPacketBufState,
    chunk_size: usize,
    psram: bool,
}

impl DmaRxPacketBuf {
    /// Creates a pool of `buffer.len() / chunk_size` chunks.
    ///
    /// `buffer` and `chunk_size` must be 64-byte aligned, `chunk_size` at most 4032.
    /// One descriptor per chunk is required, in internal RAM.
    pub fn new(
        state: &'static mut DmaRxPacketBufState,
        descriptors: &'static mut [DmaDescriptor],
        buffer: &'static mut [u8],
        chunk_size: usize,
    ) -> Result<Self, DmaBufError> {
        if chunk_size == 0 || chunk_size > MAX_CHUNK || chunk_size % ALIGN != 0 {
            return Err(DmaBufError::InvalidAlignment(DmaAlignmentError::Size));
        }
        if buffer.as_ptr() as usize % ALIGN != 0 {
            return Err(DmaBufError::InvalidAlignment(DmaAlignmentError::Address));
        }
        let chunks = buffer.len() / chunk_size;
        if chunks < 2 {
            return Err(DmaBufError::BufferTooSmall);
        }
        if descriptors.len() < chunks {
            return Err(DmaBufError::InsufficientDescriptors);
        }
        if !crate::soc::is_valid_ram_address(descriptors.as_ptr() as usize) {
            return Err(DmaBufError::UnsupportedMemoryRegion);
        }
        let psram = in_psram(buffer.as_ptr());
        if !psram && !crate::soc::is_valid_ram_address(buffer.as_ptr() as usize) {
            return Err(DmaBufError::UnsupportedMemoryRegion);
        }
        #[cfg(dma_can_access_psram)]
        if psram {
            // No dirty line may be evicted on top of received data later.
            unsafe {
                crate::soc::cache_writeback_addr(buffer.as_ptr() as u32, buffer.len() as u32);
                crate::soc::cache_invalidate_addr(buffer.as_ptr() as u32, buffer.len() as u32);
            }
        }

        let base = descriptors.as_mut_ptr();
        let data = buffer.as_mut_ptr();
        for i in 0..chunks {
            unsafe {
                let d = base.add(i);
                *d = DmaDescriptor::EMPTY;
                (*d).buffer = data.add(i * chunk_size);
                (*d).set_size(chunk_size);
                (*d).reset_for_rx();
                if i + 1 < chunks {
                    (*d).next = base.add(i + 1);
                }
            }
        }

        let state: &'static DmaRxPacketBufState = state;
        state.core.with(|core| {
            *core = Core::new();
            core.head = base;
            core.tail = unsafe { base.add(chunks - 1) };
            core.armed = chunks;
        });

        Ok(Self {
            state,
            chunk_size,
            psram,
        })
    }

    /// Keeps only the latest ready packet, for consumers slower than the source.
    pub fn with_latest_only(self) -> Self {
        self.state.core.with(|core| core.latest = true);
        self
    }

    /// Sets the minimum memory, in bytes, kept queued for the next packet.
    pub fn with_reserve(self, bytes: usize) -> Self {
        let chunks = bytes.div_ceil(self.chunk_size);
        self.state.core.with(|core| core.min_reserve = chunks);
        self
    }
}

// SAFETY: descriptors and data are 'static, and only complete descriptors are linked in.
unsafe impl DmaRxBuffer for DmaRxPacketBuf {
    type View = DmaRxPacketBufView;
    type Final = Self;

    fn prepare(&mut self) -> Preparation {
        Preparation {
            start: self.state.core.with(|core| unsafe { core.arm() }),
            accesses_psram: self.psram,
            burst_align: Some(BurstSize::Size64),
            check_owner: None,
            auto_write_back: true,
        }
    }

    fn rx_hook(&self) -> Option<RxHook> {
        Some(RxHook {
            call: DmaRxPacketBufState::on_rx,
            context: core::ptr::from_ref(self.state).cast(),
        })
    }

    fn into_view(self) -> Self::View {
        DmaRxPacketBufView(self)
    }

    fn from_view(view: Self::View) -> Self {
        view.0
    }
}

/// Access to a [`DmaRxPacketBuf`] while the transfer runs.
pub struct DmaRxPacketBufView(DmaRxPacketBuf);

impl DmaRxPacketBufView {
    /// Waits for a packet and takes it: the oldest one, or the latest one with
    /// `with_latest_only`.
    ///
    /// Ready packets are returned before an [`Overrun`] is reported.
    ///
    /// Cancel safe.
    pub async fn take(&mut self) -> Result<Packet, Overrun> {
        let _wake_lock = WakeLock::new();
        poll_fn(|cx| {
            self.0.state.waker.register(cx.waker());
            if let Some(packet) = self.try_take() {
                Poll::Ready(Ok(packet))
            } else if self.0.state.core.with(|core| core.overrun) {
                Poll::Ready(Err(Overrun))
            } else {
                Poll::Pending
            }
        })
        .await
    }

    /// Takes a ready packet, if there is one.
    pub fn try_take(&mut self) -> Option<Packet> {
        let pool = &self.0;
        let (first, chunks, len) = pool.state.core.with(|core| unsafe { core.pop_ready() })?;
        Some(Packet {
            state: pool.state,
            first,
            chunks,
            len,
            psram: pool.psram,
        })
    }

    /// Number of ready packets replaced by newer ones or discarded to keep the reserve.
    pub fn dropped(&self) -> u32 {
        self.0.state.core.with(|core| core.dropped)
    }
}

/// A received packet. Dropping it returns its chunks to the DMA queue.
pub struct Packet {
    state: &'static DmaRxPacketBufState,
    first: *mut DmaDescriptor,
    chunks: usize,
    len: usize,
    psram: bool,
}

// SAFETY: a packet exclusively owns its chunks.
unsafe impl Send for Packet {}

impl Packet {
    /// Length in bytes.
    pub fn len(&self) -> usize {
        self.len
    }

    /// Always false: empty packets are not produced.
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// The data, in order. Chunks adjacent in memory are merged.
    pub fn slices(&self) -> PacketSlices<'_> {
        PacketSlices {
            d: self.first,
            left: self.chunks,
            psram: self.psram,
            _packet: PhantomData,
        }
    }
}

impl Drop for Packet {
    fn drop(&mut self) {
        self.state
            .core
            .with(|core| unsafe { core.release(self.first, self.chunks) });
    }
}

/// Iterator returned by [`Packet::slices`].
pub struct PacketSlices<'f> {
    d: *mut DmaDescriptor,
    left: usize,
    psram: bool,
    _packet: PhantomData<&'f [u8]>,
}

impl<'f> Iterator for PacketSlices<'f> {
    type Item = &'f [u8];

    fn next(&mut self) -> Option<Self::Item> {
        if self.left == 0 {
            return None;
        }
        let start = unsafe { (*self.d).buffer };
        let mut len = 0;
        while self.left > 0 && unsafe { (*self.d).buffer } == start.wrapping_add(len) {
            len += unsafe { (*self.d).flags.length() } as usize;
            self.left -= 1;
            if self.left > 0 {
                self.d = unsafe { Core::next(self.d) };
            }
        }
        #[cfg(dma_can_access_psram)]
        if self.psram {
            unsafe { crate::soc::cache_invalidate_addr(start as u32, len as u32) };
        }
        // SAFETY: the DMA is done with these chunks until the packet is dropped.
        Some(unsafe { core::slice::from_raw_parts(start, len) })
    }
}

fn in_psram(_ptr: *const u8) -> bool {
    #[cfg(dma_can_access_psram)]
    return crate::soc::is_valid_psram_address(_ptr as usize);
    #[cfg(not(dma_can_access_psram))]
    false
}
