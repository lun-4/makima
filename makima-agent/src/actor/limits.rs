//! Capacity policy for what an actor holds pending: queued user instructions
//! and child-result deliveries waiting for their parent.

pub const MAX_PENDING_INSTRUCTIONS: usize = 64;
pub const MAX_PENDING_INSTRUCTION_BYTES: usize = 256 * 1024;
pub const MAX_PENDING_DELIVERIES: usize = MAX_PENDING_INSTRUCTIONS;
pub const MAX_PENDING_PREVIEW_BYTES: usize = MAX_PENDING_INSTRUCTION_BYTES;
pub const MAX_DELIVERY_PREVIEW_BYTES: usize = 16 * 1024;
pub const MAX_DELIVERY_BATCH: usize = 8;
pub const MAX_DELIVERY_BATCH_BYTES: usize = 32 * 1024;
