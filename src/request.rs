//! Typed client requests, with verified conversion to inline commands.
use crate::{Command, PeerId};
pub use crate::kv::{Operation, Request, RequestId, Response};
pub use crate::ledger::request_of;
impl Request {
    pub fn command(self, proxy: PeerId, proxy_sequence: u64) -> Command {
        crate::ledger::command_from(self, proxy.0, proxy_sequence)
    }
}
