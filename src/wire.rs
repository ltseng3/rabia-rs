//! Canonical, bounded binary peer codec. Tested, not yet formally verified.
//! Transport binds sender and cluster; decoded bytes alone are not authentic.
use crate::request::request_of;
use crate::smr::PeerMessage;
use crate::{Command, Message, Phase, Slot, Value, Vote};

pub const COMMAND_LEN: usize = 39;
pub const MAX_FRAME: usize = 64;
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DecodeError {
    Truncated,
    Invalid,
    Trailing,
}

fn put_command(out: &mut Vec<u8>, c: Command) {
    out.extend(c.client.to_be_bytes());
    out.extend(c.sequence.to_be_bytes());
    out.extend(c.proxy_sequence.to_be_bytes());
    out.extend(c.proxy.to_be_bytes());
    out.push(c.operation);
    out.extend(c.key.to_be_bytes());
    out.extend(c.value.to_be_bytes());
}
fn put_value(out: &mut Vec<u8>, v: Value) {
    match v {
        Value::Empty => out.push(0),
        Value::Command(c) => {
            out.push(1);
            put_command(out, c);
        }
    }
}
pub fn encode(m: PeerMessage) -> Vec<u8> {
    let mut out = Vec::with_capacity(MAX_FRAME);
    match m {
        PeerMessage::Request(c) => {
            out.push(0);
            put_command(&mut out, c);
        }
        PeerMessage::Consensus { slot, message } => match message {
            Message::Proposal(c) => {
                out.push(1);
                out.extend(slot.0.to_be_bytes());
                put_command(&mut out, c);
            }
            Message::State { phase, value } => {
                out.push(2);
                out.extend(slot.0.to_be_bytes());
                out.extend(phase.0.to_be_bytes());
                put_value(&mut out, value);
            }
            Message::Vote { phase, vote } => {
                out.push(3);
                out.extend(slot.0.to_be_bytes());
                out.extend(phase.0.to_be_bytes());
                match vote {
                    Vote::Unknown => out.push(0),
                    Vote::Known(v) => {
                        out.push(1);
                        put_value(&mut out, v);
                    }
                }
            }
        },
        PeerMessage::Decision { slot, value } => {
            out.push(4);
            out.extend(slot.0.to_be_bytes());
            put_value(&mut out, value);
        }
        PeerMessage::CatchUp { from } => {
            out.push(5);
            out.extend(from.0.to_be_bytes());
        }
    }
    out
}
struct Reader<'a> {
    bytes: &'a [u8],
}
impl Reader<'_> {
    fn take<const N: usize>(&mut self) -> Result<[u8; N], DecodeError> {
        let (head, tail) = self
            .bytes
            .split_at_checked(N)
            .ok_or(DecodeError::Truncated)?;
        self.bytes = tail;
        head.try_into().map_err(|_| DecodeError::Truncated)
    }
    fn u8(&mut self) -> Result<u8, DecodeError> {
        Ok(self.take::<1>()?[0])
    }
    fn u64(&mut self) -> Result<u64, DecodeError> {
        Ok(u64::from_be_bytes(self.take()?))
    }
    fn command(&mut self) -> Result<Command, DecodeError> {
        let c = Command {
            client: self.u64()?,
            sequence: self.u64()?,
            proxy_sequence: self.u64()?,
            proxy: u16::from_be_bytes(self.take()?),
            operation: self.u8()?,
            key: u32::from_be_bytes(self.take()?),
            value: self.u64()?,
        };
        request_of(c).ok_or(DecodeError::Invalid)?;
        Ok(c)
    }
    fn value(&mut self) -> Result<Value, DecodeError> {
        match self.u8()? {
            0 => Ok(Value::Empty),
            1 => Ok(Value::Command(self.command()?)),
            _ => Err(DecodeError::Invalid),
        }
    }
}
pub fn decode(bytes: &[u8]) -> Result<PeerMessage, DecodeError> {
    if bytes.len() > MAX_FRAME {
        return Err(DecodeError::Invalid);
    }
    let mut r = Reader { bytes };
    let m = match r.u8()? {
        0 => PeerMessage::Request(r.command()?),
        1 => PeerMessage::Consensus {
            slot: Slot(r.u64()?),
            message: Message::Proposal(r.command()?),
        },
        2 => PeerMessage::Consensus {
            slot: Slot(r.u64()?),
            message: Message::State {
                phase: Phase(r.u64()?),
                value: r.value()?,
            },
        },
        3 => {
            let slot = Slot(r.u64()?);
            let phase = Phase(r.u64()?);
            let vote = match r.u8()? {
                0 => Vote::Unknown,
                1 => Vote::Known(r.value()?),
                _ => return Err(DecodeError::Invalid),
            };
            PeerMessage::Consensus {
                slot,
                message: Message::Vote { phase, vote },
            }
        }
        4 => PeerMessage::Decision {
            slot: Slot(r.u64()?),
            value: r.value()?,
        },
        5 => PeerMessage::CatchUp {
            from: Slot(r.u64()?),
        },
        _ => return Err(DecodeError::Invalid),
    };
    if !r.bytes.is_empty() {
        return Err(DecodeError::Trailing);
    }
    Ok(m)
}

pub fn encode_client(r: crate::request::Request) -> Vec<u8> {
    encode(PeerMessage::Request(r.command(crate::PeerId(0), 0)))
}
pub fn decode_client(bytes: &[u8]) -> Result<crate::request::Request, DecodeError> {
    match decode(bytes)? {
        PeerMessage::Request(c) if c.proxy == 0 && c.proxy_sequence == 0 => {
            request_of(c).ok_or(DecodeError::Invalid)
        }
        _ => Err(DecodeError::Invalid),
    }
}
pub fn encode_response(r: crate::request::Response) -> Vec<u8> {
    use crate::request::Response;
    match r {
        Response::Value(None) => vec![0],
        Response::Value(Some(v)) => {
            let mut b = vec![1];
            b.extend(v.to_be_bytes());
            b
        }
        Response::IdConflict => vec![2],
    }
}
pub fn decode_response(bytes: &[u8]) -> Result<crate::request::Response, DecodeError> {
    use crate::request::Response;
    match bytes {
        [0] => Ok(Response::Value(None)),
        [2] => Ok(Response::IdConflict),
        [1, rest @ ..] if rest.len() == 8 => Ok(Response::Value(Some(u64::from_be_bytes(
            rest.try_into().map_err(|_| DecodeError::Invalid)?,
        )))),
        _ => Err(DecodeError::Invalid),
    }
}
