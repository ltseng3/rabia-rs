//! Typed client requests. Request identity and proxy ordering are separate.
use crate::{Command, PeerId};

pub use crate::kv::{Operation, Request, RequestId, Response};

impl Request {
    pub fn command(self, proxy: PeerId, proxy_sequence: u64) -> Command {
        let (operation, key, value) = match self.operation {
            Operation::Get { key } => (0, key, 0),
            Operation::Put { key, value } => (1, key, value),
            Operation::Delete { key } => (2, key, 0),
        };
        Command {
            client: self.id.client,
            sequence: self.id.sequence,
            proxy_sequence,
            proxy: proxy.0,
            operation,
            key,
            value,
        }
    }
}

pub fn request_of(c: Command) -> Option<Request> {
    let operation = match c.operation {
        0 if c.value == 0 => Operation::Get { key: c.key },
        1 => Operation::Put {
            key: c.key,
            value: c.value,
        },
        2 if c.value == 0 => Operation::Delete { key: c.key },
        _ => return None,
    };
    Some(Request {
        id: RequestId {
            client: c.client,
            sequence: c.sequence,
        },
        operation,
    })
}
