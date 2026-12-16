use core::fmt;
use core::str::FromStr;

use crate::id::TenantId;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum EnvironmentMode {
    Test,
    Live,
}

impl EnvironmentMode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Test => "test",
            Self::Live => "live",
        }
    }
}

impl fmt::Display for EnvironmentMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModeParseError(String);

impl fmt::Display for ModeParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "invalid environment mode '{}'; expected 'test' or 'live'",
            self.0
        )
    }
}

impl std::error::Error for ModeParseError {}

impl FromStr for EnvironmentMode {
    type Err = ModeParseError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "test" => Ok(Self::Test),
            "live" => Ok(Self::Live),
            _ => Err(ModeParseError(s.to_string())),
        }
    }
}

/// Authoritative server-resolved tenant and mode boundary (`tenant_id + mode`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TenantContext {
    tenant_id: TenantId,
    mode: EnvironmentMode,
}

impl TenantContext {
    pub const fn new(tenant_id: TenantId, mode: EnvironmentMode) -> Self {
        Self { tenant_id, mode }
    }

    pub const fn tenant_id(self) -> TenantId {
        self.tenant_id
    }

    pub const fn mode(self) -> EnvironmentMode {
        self.mode
    }

    pub const fn is_test(self) -> bool {
        matches!(self.mode, EnvironmentMode::Test)
    }

    pub const fn is_live(self) -> bool {
        matches!(self.mode, EnvironmentMode::Live)
    }
}
