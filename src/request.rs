//! Typed client requests, with verified conversion to inline commands.
pub use crate::binary::{
    BinaryOperation, BinaryResponse, MAX_BATCH_BYTES as MAX_BINARY_REQUEST_BYTES,
};
pub use crate::kv::{Operation, Request, RequestId, Response};
pub use crate::ledger::request_of;
use crate::{Command, PeerId};
impl Request {
    pub fn command(self, proxy: PeerId, proxy_sequence: u64) -> Command {
        crate::ledger::command_from(self, proxy.0, proxy_sequence)
    }
}
