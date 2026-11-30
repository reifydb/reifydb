// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use ::uuid::Uuid;

use crate::{
	error::{TypeError, ValueError},
	fragment::Fragment,
	value::{
		identity::IdentityId,
		uuid::{Uuid4, Uuid7},
	},
};

pub fn parse_uuid4(fragment: Fragment) -> Result<Uuid4, ValueError> {
	let value = fragment.text().trim();

	if let Ok(uuid) = Uuid::parse_str(value)
		&& uuid.get_version_num() == 4
	{
		return Ok(Uuid4(uuid));
	}
	Err(TypeError::InvalidUuid4Format {
		fragment,
	}
	.into())
}

pub fn parse_uuid7(fragment: Fragment) -> Result<Uuid7, ValueError> {
	let value = fragment.text().trim();
	if let Ok(uuid) = Uuid::parse_str(value)
		&& uuid.get_version_num() == 7
	{
		return Ok(Uuid7(uuid));
	}

	Err(TypeError::InvalidUuid7Format {
		fragment,
	}
	.into())
}

pub fn parse_identity_id(fragment: Fragment) -> Result<IdentityId, ValueError> {
	let uuid7 = parse_uuid7(fragment)?;
	Ok(IdentityId(uuid7))
}

#[cfg(test)]
pub mod tests;
