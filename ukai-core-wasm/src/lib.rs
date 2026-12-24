//! `ukai-core` as one file that every client runs. It imports nothing, so any runtime loads it.
//!
//! What goes in lies in memory from [`alloc`], and the call that gets it frees it. What comes out
//! is a block: its length as a little-endian `u32`, and that many bytes. The shell reads it and
//! gives it back to [`free`], together with the four bytes of the length.
//!
//! Effects are a block of blocks. The first one is a JSON list of [`Effect`]s, in which no
//! [`Effect::Write`] has any bytes. Those are in the other blocks, one for each write, in order.
//!
//! A mistake of the shell and one of the core both end in a trap. After that only [`last_panic`]
//! may be called, and the shell begins again with a new instance and what was saved.

use std::{cell::RefCell, iter, mem, panic, ptr};

use ukai_core::{Clock, Core, Effect, Input, StreamId, Ticket, Time};

const LENGTH_BYTES: usize = size_of::<u32>();

thread_local! {
    static CORE: RefCell<Option<Core>> = const { RefCell::new(None) };
    static CLOCK: RefCell<Clock> = RefCell::default();
    static LAST_PANIC: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
}

fn length_of(bytes: &[u8]) -> [u8; LENGTH_BYTES] {
    u32::try_from(bytes.len())
        .expect("all memory has less than 4 GB")
        .to_le_bytes()
}

fn block<'a>(parts: impl Iterator<Item = &'a [u8]>) -> Vec<u8> {
    let mut block = vec![0; LENGTH_BYTES];
    parts.for_each(|part| block.extend_from_slice(part));
    let length = length_of(&block[LENGTH_BYTES..]);
    block[..LENGTH_BYTES].copy_from_slice(&length);
    block
}

fn given_away(block: Vec<u8>) -> *mut u8 {
    Box::leak(block.into_boxed_slice()).as_mut_ptr()
}

/// # Safety
///
/// `at` is from [`alloc`] or [`given_away`] with this length, and nobody uses it again.
unsafe fn taken(at: *mut u8, length: usize) -> Vec<u8> {
    unsafe { Box::from_raw(ptr::slice_from_raw_parts_mut(at, length)) }.into_vec()
}

fn told(mut effects: Vec<Effect>) -> *mut u8 {
    let writes = effects.iter_mut().filter_map(|effect| match effect {
        Effect::Write { bytes, .. } => Some(mem::take(bytes)),
        _ => None,
    });
    let writes: Vec<Vec<u8>> = writes.collect();
    let json = serde_json::to_vec(&effects).expect("effects can be written as JSON");
    let parts = iter::once(&json).chain(&writes);
    let parts: Vec<_> = parts.map(|part| (length_of(part), part)).collect();
    let parts = parts.iter();
    given_away(block(
        parts.flat_map(|(length, part)| [length.as_slice(), part.as_slice()]),
    ))
}

fn give(now: f64, input: Input) -> *mut u8 {
    let effects = CORE.with_borrow_mut(|core| {
        let core = core.as_mut().expect("the shell calls `start` first");
        core.handle(Time(now as u64), input)
    });
    told(effects)
}

/// Room for what goes in.
#[unsafe(no_mangle)]
pub extern "C" fn alloc(length: usize) -> *mut u8 {
    given_away(vec![0; length])
}

/// # Safety
///
/// `at` is what came out of a call, and `length` that of its block and [`LENGTH_BYTES`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn free(at: *mut u8, length: usize) {
    drop(unsafe { taken(at, length) });
}

/// Makes the core, in place of any other, from a `Start` as JSON.
///
/// # Safety
///
/// `at` is from [`alloc`] with this length, and the shell does not use it again.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn start(at: *mut u8, length: usize) {
    panic::set_hook(Box::new(|info| {
        let text = info.to_string();
        LAST_PANIC.set(block(iter::once(text.as_bytes())));
    }));
    let start = unsafe { taken(at, length) };
    let start = serde_json::from_slice(&start).expect("the shell gives a `Start` as JSON");
    CORE.set(Some(Core::new(&start)));
}

/// The time for the other calls, from the two clocks of the shell. See [`Clock::now`].
#[unsafe(no_mangle)]
pub extern "C" fn now(wall_ms: f64, steady_ms: f64) -> f64 {
    let now = CLOCK.with_borrow_mut(|clock| clock.now(wall_ms as u64, steady_ms as u64));
    now.0 as f64
}

/// Gives the effects of an [`Input`], which comes as JSON.
///
/// # Safety
///
/// `at` is from [`alloc`] with this length, and the shell does not use it again.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn handle(now: f64, at: *mut u8, length: usize) -> *mut u8 {
    let input = unsafe { taken(at, length) };
    let input = serde_json::from_slice(&input).expect("the shell gives an `Input` as JSON");
    give(now, input)
}

/// [`handle`] for [`Input::Received`], with the bytes as they are.
///
/// # Safety
///
/// `at` is from [`alloc`] with this length, and the shell does not use it again.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn received(now: f64, stream: u32, at: *mut u8, length: usize) -> *mut u8 {
    let bytes = unsafe { taken(at, length) };
    let stream = StreamId(stream);
    give(now, Input::Received { stream, bytes })
}

/// Why a text lets this device in nowhere, for the user, or null if it has a [`Ticket`] in it. For
/// a camera or a field, before anything is enrolled.
///
/// # Safety
///
/// `at` is from [`alloc`] with this length, and the shell does not use it again.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn ticket_problem(at: *mut u8, length: usize, needs_relay: bool) -> *mut u8 {
    let text = unsafe { taken(at, length) };
    match Ticket::find(&String::from_utf8_lossy(&text), needs_relay) {
        Ok(_) => ptr::null_mut(),
        Err(problem) => given_away(block(iter::once(problem.to_string().as_bytes()))),
    }
}

/// What ended the core, or null. It was written before the trap, and stays where it is.
#[unsafe(no_mangle)]
pub extern "C" fn last_panic() -> *const u8 {
    LAST_PANIC.with_borrow(|text| match text.as_slice() {
        [] => ptr::null(),
        text => text.as_ptr(),
    })
}
