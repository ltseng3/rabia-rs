//! Deterministic V16 policy to compare across peers before enabling a backend.
use crate::v16_application::Limits;
use crate::v16_wire::{CommandLimits, reply_max_bytes};
use crate::{MAX_BATCH, binary};

const POLICY_MAGIC: [u8; 4] = *b"RV16";
const POLICY_FIELDS: usize = 8;
const POLICY_BYTES: usize = POLICY_MAGIC.len() + 2 + POLICY_FIELDS * size_of::<u32>();

/// A validated policy. It deliberately has no default or local admission settings.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Policy {
    application: Limits,
    commands: CommandLimits,
    peer_bytes: [u8; POLICY_BYTES],
}

impl Policy {
    pub fn new(application: Limits, commands: CommandLimits) -> Option<Self> {
        if !(1..=MAX_BATCH).contains(&commands.operations)
            || commands.batch_bytes < crate::v16_wire::MIN_COMMAND_BYTES
            || commands.batch_bytes > binary::MAX_BATCH_BYTES
            || commands.key_bytes == 0
            || commands.key_bytes > commands.batch_bytes
            || commands.value_bytes > commands.batch_bytes
        {
            return None;
        }
        reply_max_bytes(application)?;
        let mut peer_bytes = [0; POLICY_BYTES];
        peer_bytes[..4].copy_from_slice(&POLICY_MAGIC);
        peer_bytes[4] = 1; // Policy descriptor and application semantics version.
        peer_bytes[5] = crate::v16_wire::VERSION;
        let fields = [
            application.scan_entries,
            application.delete_entries,
            application.response_bytes,
            application.change_bytes,
            commands.batch_bytes,
            commands.operations,
            commands.key_bytes,
            commands.value_bytes,
        ];
        for (out, field) in peer_bytes[6..]
            .as_chunks_mut::<4>()
            .0
            .iter_mut()
            .zip(fields)
        {
            *out = u32::try_from(field).ok()?.to_be_bytes();
        }
        Some(Self {
            application,
            commands,
            peer_bytes,
        })
    }

    pub fn application(&self) -> Limits {
        self.application
    }

    pub fn commands(&self) -> CommandLimits {
        self.commands
    }

    /// An exact comparison covers every deterministic limit, the backend and the wire version.
    pub fn peer_descriptor(&self) -> &[u8] {
        &self.peer_bytes
    }

    pub fn accepts_peer(&self, peer: &[u8]) -> bool {
        peer == self.peer_descriptor()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn policy_pins_deterministic_limits_without_defaults() {
        let application = Limits {
            scan_entries: 16,
            delete_entries: 8,
            response_bytes: 4096,
            change_bytes: 8192,
        };
        let commands = CommandLimits {
            batch_bytes: 4096,
            operations: 8,
            key_bytes: 1024,
            value_bytes: 2048,
        };
        let policy = Policy::new(application, commands).unwrap();
        assert_eq!(policy.application(), application);
        assert_eq!(policy.commands(), commands);
        assert!(
            policy.accepts_peer(
                Policy::new(application, commands)
                    .unwrap()
                    .peer_descriptor()
            )
        );
        let other = Policy::new(
            Limits {
                change_bytes: application.change_bytes - 1,
                ..application
            },
            commands,
        )
        .unwrap();
        assert!(!policy.accepts_peer(other.peer_descriptor()));
        assert!(!policy.accepts_peer(&policy.peer_descriptor()[..POLICY_BYTES - 1]));
        assert!(
            Policy::new(
                application,
                CommandLimits {
                    operations: MAX_BATCH + 1,
                    ..commands
                }
            )
            .is_none()
        );
        assert!(
            Policy::new(
                application,
                CommandLimits {
                    batch_bytes: binary::MAX_BATCH_BYTES + 1,
                    ..commands
                }
            )
            .is_none()
        );
    }
}
