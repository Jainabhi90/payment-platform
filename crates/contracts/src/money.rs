use domain::{Currency, CurrencyParseError, Money, MoneyError};
use serde::{Deserialize, Serialize};

/// Canonical JSON money representation (`"299900"`, `"INR"`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MoneyDto {
    pub amount_minor: String,
    pub currency: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MoneyDtoError {
    Currency(CurrencyParseError),
    Money(MoneyError),
}

impl From<Money> for MoneyDto {
    fn from(value: Money) -> Self {
        Self {
            amount_minor: value.to_digit_string(),
            currency: value.currency().code().to_string(),
        }
    }
}

impl TryFrom<&MoneyDto> for Money {
    type Error = MoneyDtoError;

    fn try_from(dto: &MoneyDto) -> Result<Self, Self::Error> {
        let currency = dto
            .currency
            .parse::<Currency>()
            .map_err(MoneyDtoError::Currency)?;
        Money::from_digit_str(&dto.amount_minor, currency).map_err(MoneyDtoError::Money)
    }
}
