use core::fmt;
use core::str::FromStr;

/// Matches PostgreSQL `app.money_minor` domain bound: `abs(value) < 10^15`.
pub const MAX_MONEY_MINOR: i64 = 999_999_999_999_999;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Currency {
    Inr,
}

impl Currency {
    pub const fn code(self) -> &'static str {
        match self {
            Self::Inr => "INR",
        }
    }

    pub const fn minor_unit_digits(self) -> u8 {
        match self {
            Self::Inr => 2,
        }
    }
}

impl fmt::Display for Currency {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.code())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CurrencyParseError {
    UnsupportedCurrency(String),
}

impl fmt::Display for CurrencyParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnsupportedCurrency(code) => {
                write!(f, "unsupported currency '{code}'; V1 supports INR only")
            }
        }
    }
}

impl std::error::Error for CurrencyParseError {}

impl FromStr for Currency {
    type Err = CurrencyParseError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "INR" => Ok(Self::Inr),
            _ => Err(CurrencyParseError::UnsupportedCurrency(s.to_string())),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MoneyError {
    NegativeAmount,
    OutOfBounds,
    Overflow,
    Underflow,
    CurrencyMismatch {
        expected: Currency,
        actual: Currency,
    },
    InvalidDigitString,
}

impl fmt::Display for MoneyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NegativeAmount => f.write_str("monetary amount cannot be negative"),
            Self::OutOfBounds => f.write_str("monetary amount exceeds domain bounds"),
            Self::Overflow => f.write_str("monetary arithmetic overflow"),
            Self::Underflow => f.write_str("monetary arithmetic underflow"),
            Self::CurrencyMismatch { expected, actual } => {
                write!(f, "currency mismatch: expected {expected}, got {actual}")
            }
            Self::InvalidDigitString => f.write_str(
                "canonical money string must be '0' or ASCII digits without leading zeros",
            ),
        }
    }
}

impl std::error::Error for MoneyError {}

/// Exact non-negative monetary amount in integer minor units (paise for INR).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Money {
    amount_minor: i64,
    currency: Currency,
}

impl Money {
    pub fn new(amount_minor: i64, currency: Currency) -> Result<Self, MoneyError> {
        if amount_minor < 0 {
            return Err(MoneyError::NegativeAmount);
        }
        if amount_minor > MAX_MONEY_MINOR {
            return Err(MoneyError::OutOfBounds);
        }
        Ok(Self {
            amount_minor,
            currency,
        })
    }

    pub fn inr(amount_minor: i64) -> Result<Self, MoneyError> {
        Self::new(amount_minor, Currency::Inr)
    }

    pub const fn amount_minor(self) -> i64 {
        self.amount_minor
    }

    pub const fn currency(self) -> Currency {
        self.currency
    }

    pub const fn is_zero(self) -> bool {
        self.amount_minor == 0
    }

    /// Parses canonical non-negative digit-string minor units (`"0"` or `[1-9][0-9]*`).
    pub fn from_digit_str(s: &str, currency: Currency) -> Result<Self, MoneyError> {
        if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
            return Err(MoneyError::InvalidDigitString);
        }
        if s.len() > 1 && s.starts_with('0') {
            return Err(MoneyError::InvalidDigitString);
        }
        let parsed = s.parse::<i64>().map_err(|_| MoneyError::OutOfBounds)?;
        Self::new(parsed, currency)
    }

    pub fn to_digit_string(self) -> String {
        self.amount_minor.to_string()
    }

    pub fn checked_add(self, rhs: Self) -> Result<Self, MoneyError> {
        if self.currency != rhs.currency {
            return Err(MoneyError::CurrencyMismatch {
                expected: self.currency,
                actual: rhs.currency,
            });
        }
        let sum = i128::from(self.amount_minor)
            .checked_add(i128::from(rhs.amount_minor))
            .ok_or(MoneyError::Overflow)?;
        let narrowed = i64::try_from(sum).map_err(|_| MoneyError::Overflow)?;
        Self::new(narrowed, self.currency)
    }

    pub fn checked_sub(self, rhs: Self) -> Result<Self, MoneyError> {
        if self.currency != rhs.currency {
            return Err(MoneyError::CurrencyMismatch {
                expected: self.currency,
                actual: rhs.currency,
            });
        }
        let diff = i128::from(self.amount_minor)
            .checked_sub(i128::from(rhs.amount_minor))
            .ok_or(MoneyError::Underflow)?;
        if diff < 0 {
            return Err(MoneyError::Underflow);
        }
        let narrowed = i64::try_from(diff).map_err(|_| MoneyError::Overflow)?;
        Self::new(narrowed, self.currency)
    }

    pub fn checked_mul_i64(self, factor: i64) -> Result<Self, MoneyError> {
        if factor < 0 {
            return Err(MoneyError::NegativeAmount);
        }
        let prod = i128::from(self.amount_minor)
            .checked_mul(i128::from(factor))
            .ok_or(MoneyError::Overflow)?;
        let narrowed = i64::try_from(prod).map_err(|_| MoneyError::Overflow)?;
        Self::new(narrowed, self.currency)
    }
}
