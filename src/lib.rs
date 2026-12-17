//! Value-carrying Weak-MVC: a synchronous, single-owner, sans-I/O core.
//!
//! This crate is an experimental implementation, NOT yet formally verified.
//! Callers authenticate peer identities and retain/retry deferred messages.
//! No crash recovery, epoch changes, or liveness guarantee is implemented.
#![forbid(unsafe_code)]

mod quorum;
mod replica;
mod rules;
mod sender_row;

pub use replica::{
    Config, Effect, Envelope, Error, Message, PeerId, Phase, Replica, Slot, Status, Step,
};
pub use rules::{BatchItem, Command, MAX_BATCH, Tail, Value, Vote};

mod application_order;
mod application_reply;
mod application_slot;
pub mod batch;
mod batch_apply;
mod batch_id;
mod decided_log;
pub mod kv;
pub mod ledger;
pub use rules::payload;
mod binary;
mod binary_store;
mod byte_pool;
pub mod pipeline;
pub mod request;
pub mod runtime;
pub mod smr;
mod sparse_decisions;
pub mod v16_application;
mod v16_index;
mod v16_limits;
pub mod v16_load;
pub mod v16_policy;
mod v16_prefix;
pub mod v16_reply_budget;
pub mod v16_wire;
pub mod wire;
