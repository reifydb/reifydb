// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use serde::{Deserialize, Deserializer, Serialize, Serializer, de};

use crate::value::{constraint::precision::Precision, decimal::Decimal};

impl Serialize for Decimal {
	fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
	where
		S: Serializer,
	{
		(self.to_string(), self.precision).serialize(serializer)
	}
}

impl<'de> Deserialize<'de> for Decimal {
	fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
	where
		D: Deserializer<'de>,
	{
		let (text, precision) = <(String, u8)>::deserialize(deserializer)?;
		let parsed = Decimal::parse(&text)
			.map_err(|error| de::Error::custom(format!("invalid decimal {text:?}: {error:?}")))?;
		let precision = Precision::try_new(precision).map_err(|error| {
			de::Error::custom(format!("invalid decimal precision {precision}: {error}"))
		})?;
		Decimal::from_parts(parsed.unscaled, parsed.scale, precision).ok_or_else(|| {
			de::Error::custom(format!("decimal {text:?} does not fit precision {}", precision.value()))
		})
	}
}
