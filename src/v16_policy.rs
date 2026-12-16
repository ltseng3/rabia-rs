//! Deterministic V16 policy to compare across peers before enabling a backend.
use crate::v16_application::Limits;
use crate::v16_wire::{CommandLimits, WireError, reply_max_bytes, validate_command};
use crate::{MAX_BATCH, binary};

const POLICY_MAGIC: [u8; 4] = *b"RV16";
const POLICY_FIELDS: usize = 8;
const POLICY_BYTES: usize = POLICY_MAGIC.len() + 3 + POLICY_FIELDS * size_of::<u32>();
const POLICY_VERSION: u8 = 2;
const POINT_CODEC_VERSION: u8 = 1;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CommandFormat {
    Point,
    Canonical,
}

/// A validated policy. It deliberately has no default or local admission settings.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Policy {
    application: Limits,
    commands: CommandLimits,
    format: CommandFormat,
    peer_bytes: [u8; POLICY_BYTES],
}

impl Policy {
    pub fn new(application: Limits, commands: CommandLimits) -> Option<Self> {
        Self::with_format(application, commands, CommandFormat::Canonical)
    }

    /// The legacy point format is only for the benchmark adapter.
    pub(crate) fn point(application: Limits, commands: CommandLimits) -> Option<Self> {
        let entry = commands
            .key_bytes
            .checked_add(commands.value_bytes)?
            .checked_add(24)?;
        // Scalar keys/values are fixed 4/8-byte fields. Point compatibility
        // must permit every validated operation including full change images.
        if commands.key_bytes < 4
            || commands.value_bytes < 8
            || application.scan_entries < 1
            || application.delete_entries < 1
            || application.response_bytes < entry
            || application.change_bytes < entry.checked_mul(2)?
        {
            return None;
        }
        Self::with_format(application, commands, CommandFormat::Point)
    }

    fn with_format(
        application: Limits,
        commands: CommandLimits,
        format: CommandFormat,
    ) -> Option<Self> {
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
        peer_bytes[4] = POLICY_VERSION;
        let (kind, version) = match format {
            CommandFormat::Point => (0, POINT_CODEC_VERSION),
            CommandFormat::Canonical => (1, crate::v16_wire::VERSION),
        };
        peer_bytes[5] = kind;
        peer_bytes[6] = version;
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
        for (out, field) in peer_bytes[7..]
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
            format,
            peer_bytes,
        })
    }

    pub fn application(&self) -> Limits {
        self.application
    }

    pub fn commands(&self) -> CommandLimits {
        self.commands
    }

    pub(crate) fn is_canonical(&self) -> bool {
        self.format == CommandFormat::Canonical
    }

    /// Structural validation only; state-dependent application limits are
    /// evaluated by the ordered application, never by local admission.
    pub fn validate_binary(&self, bytes: &[u8]) -> Result<usize, WireError> {
        if self.is_canonical() {
            return validate_command(bytes, self.commands);
        }
        if bytes.len() > self.commands.batch_bytes {
            return Err(WireError::SizeLimit);
        }
        binary::visit_points(bytes, |_, key, value| self.accepts_point_fields(key, value))
            .map_err(|_| WireError::InvalidCommand)?;
        let count = usize::from(bytes[0]);
        if count > self.commands.operations {
            return Err(WireError::InvalidCount);
        }
        Ok(count)
    }

    pub(crate) fn accepts_point_fields(&self, key: &[u8], value: Option<&[u8]>) -> bool {
        !self.is_canonical()
            && !key.is_empty()
            && key.len() <= self.commands.key_bytes
            && value.is_none_or(|v| v.len() <= self.commands.value_bytes)
    }

    pub(crate) fn accepts_scalar(&self, count: usize) -> bool {
        !self.is_canonical() && (1..=self.commands.operations).contains(&count)
    }

    /// Exact comparison covers the descriptor/application version, command
    /// format and version, and every deterministic limit.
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
        for offset in 0..POLICY_BYTES {
            let mut changed = policy.peer_bytes;
            changed[offset] ^= 1;
            assert!(!policy.accepts_peer(&changed));
        }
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
