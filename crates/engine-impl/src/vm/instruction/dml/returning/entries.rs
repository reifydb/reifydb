// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::{HashMap, HashSet};

use reifydb_model::{interface::catalog::dictionary::Dictionary, internal_err};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{error::ValueError, value::dictionary::DictionaryEntryId};

use super::{Decoded, DictionaryField, Image, PreImage, layout::ImageField};

struct WrittenImages<'a> {
	posts: &'a [Image],
	pres: &'a [Image],
}

pub(crate) fn decode_fields<'a>(
	transaction: &mut Transaction<'_>,
	fields: &'a [ImageField],
	posts: &[Image],
	pre: &PreImage,
) -> Result<Vec<DictionaryField<'a>>, ValueError> {
	let images = WrittenImages {
		posts,
		pres: pre.stored(),
	};
	let mut decoded = Vec::with_capacity(fields.len());
	for (index, field) in fields.iter().enumerate() {
		if let Some(dictionary) = field.dictionary() {
			decoded.push(DictionaryField {
				dictionary,
				entries: images.decode(transaction, dictionary, index)?,
				index,
				field_type: field.field_type(),
			});
		}
	}
	Ok(decoded)
}

impl WrittenImages<'_> {
	fn decode(
		&self,
		transaction: &mut Transaction<'_>,
		dictionary: &Dictionary,
		index: usize,
	) -> Result<Decoded, ValueError> {
		let ids = self.collect_entry_ids(index);
		read_entries(transaction, dictionary, ids)
	}

	fn collect_entry_ids(&self, index: usize) -> Vec<DictionaryEntryId> {
		let mut ids = Vec::new();
		let mut seen = HashSet::new();
		for image in self.posts.iter().chain(self.pres) {
			if let Some(id) = image.entry_id(index)
				&& seen.insert(id.to_u128())
			{
				ids.push(id);
			}
		}
		ids
	}
}

fn read_entries(
	transaction: &mut Transaction<'_>,
	dictionary: &Dictionary,
	ids: Vec<DictionaryEntryId>,
) -> Result<Decoded, ValueError> {
	if ids.is_empty() {
		return Ok(HashMap::new());
	}
	let values = transaction.get_from_dictionary(dictionary, &ids)?;
	if values.len() != ids.len() {
		return internal_err!("a dictionary batch get answered {} values for {} ids", values.len(), ids.len());
	}
	Ok(ids.into_iter().map(|id| id.to_u128()).zip(values).collect())
}
