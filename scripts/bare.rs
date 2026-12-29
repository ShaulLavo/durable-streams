//! Compile this consumer for an allocator-free target with no global allocator.
#![no_std]
#![forbid(unsafe_code)]
use durable_streams::{Append, AppendPlan, Format, Head, Offset, Position};

#[panic_handler]
fn panic(_: &core::panic::PanicInfo<'_>) -> ! {
    loop {
        core::hint::spin_loop()
    }
}

#[used]
static PLANNER: fn(&[u8]) -> Option<Offset> = round_trip;

fn round_trip(bytes: &[u8]) -> Option<Offset> {
    let mut head = Head::empty(Format::Binary);
    let AppendPlan::Write(batch) = head.plan_append(Append::data(bytes), None).ok()? else {
        return None;
    };
    head.tail = batch.tail;
    Some(head.plan_read(Position::Start, 1).ok()?.next())
}
