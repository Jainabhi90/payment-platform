use core::fmt;
use core::str::FromStr;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IdParseError {
    InvalidLength,
    InvalidHyphenPlacement,
    InvalidHexCharacter,
}

impl fmt::Display for IdParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidLength => f.write_str("UUID must be 36 characters in 8-4-4-4-12 format"),
            Self::InvalidHyphenPlacement => {
                f.write_str("UUID hyphens must be at indices 8, 13, 18, 23")
            }
            Self::InvalidHexCharacter => f.write_str("UUID contains invalid hexadecimal character"),
        }
    }
}

impl std::error::Error for IdParseError {}

/// Minimal, dependency-free 128-bit UUID representation (canonical 8-4-4-4-12 lowercase hex).
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Uuid([u8; 16]);

impl Uuid {
    pub const fn from_bytes(bytes: [u8; 16]) -> Self {
        Self(bytes)
    }

    pub const fn as_bytes(&self) -> &[u8; 16] {
        &self.0
    }

    pub fn is_nil(&self) -> bool {
        self.0 == [0u8; 16]
    }
}

impl fmt::Debug for Uuid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

impl fmt::Display for Uuid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        const HEX: &[u8; 16] = b"0123456789abcdef";
        let mut out = [0u8; 36];
        let mut out_idx = 0usize;
        for (byte_idx, &byte) in self.0.iter().enumerate() {
            if matches!(byte_idx, 4 | 6 | 8 | 10) {
                out[out_idx] = b'-';
                out_idx += 1;
            }
            out[out_idx] = HEX[usize::from(byte >> 4)];
            out[out_idx + 1] = HEX[usize::from(byte & 0x0f)];
            out_idx += 2;
        }
        let s = core::str::from_utf8(&out).map_err(|_| fmt::Error)?;
        f.write_str(s)
    }
}

impl FromStr for Uuid {
    type Err = IdParseError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let bytes = s.as_bytes();
        if bytes.len() != 36 {
            return Err(IdParseError::InvalidLength);
        }
        for idx in [8usize, 13, 18, 23] {
            if bytes[idx] != b'-' {
                return Err(IdParseError::InvalidHyphenPlacement);
            }
        }
        let mut out = [0u8; 16];
        let mut out_idx = 0usize;
        let mut i = 0usize;
        while i < 36 {
            if matches!(i, 8 | 13 | 18 | 23) {
                i += 1;
                continue;
            }
            let hi = decode_hex_nibble(bytes[i]).ok_or(IdParseError::InvalidHexCharacter)?;
            let lo = decode_hex_nibble(bytes[i + 1]).ok_or(IdParseError::InvalidHexCharacter)?;
            out[out_idx] = (hi << 4) | lo;
            out_idx += 1;
            i += 2;
        }
        Ok(Self(out))
    }
}

const fn decode_hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

macro_rules! define_uuid_id {
    ($name:ident) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
        pub struct $name(Uuid);

        impl $name {
            pub const fn new(id: Uuid) -> Self {
                Self(id)
            }

            pub const fn from_bytes(bytes: [u8; 16]) -> Self {
                Self(Uuid::from_bytes(bytes))
            }

            pub const fn as_uuid(&self) -> Uuid {
                self.0
            }

            pub const fn as_bytes(&self) -> &[u8; 16] {
                self.0.as_bytes()
            }
        }

        impl From<Uuid> for $name {
            fn from(value: Uuid) -> Self {
                Self(value)
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                fmt::Display::fmt(&self.0, f)
            }
        }

        impl FromStr for $name {
            type Err = IdParseError;

            fn from_str(s: &str) -> Result<Self, Self::Err> {
                Uuid::from_str(s).map(Self)
            }
        }
    };
}

define_uuid_id!(TenantId);
define_uuid_id!(OrderId);
define_uuid_id!(IntentId);
define_uuid_id!(AttemptId);
define_uuid_id!(OperationId);
define_uuid_id!(EvidenceId);
define_uuid_id!(EconomicEventId);
define_uuid_id!(RefundId);
define_uuid_id!(JournalId);
define_uuid_id!(AccountId);
define_uuid_id!(OutboxEventId);
define_uuid_id!(PaymentLinkId);
define_uuid_id!(PaymentLinkReservationId);
define_uuid_id!(SettlementBatchLineId);
define_uuid_id!(SettlementObservationId);
