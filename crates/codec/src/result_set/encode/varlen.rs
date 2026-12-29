// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::{
	EncodedColumn,
	scratch::{Cells, Scratch},
};
use crate::result_set::{
	encoding::{
		dict::{DictEncoded, try_dict_encode_blob, try_dict_encode_utf8},
		dict_ratio::DictRatio,
	},
	format::Encoding,
};

pub(crate) fn try_dict_varlen(scratch: &Scratch) -> Option<EncodedColumn> {
	let dict = match &scratch.cells {
		Cells::Utf8(cells) => try_dict_encode_utf8(cells, DictRatio::new(0.5))?,
		Cells::Blob(cells) => try_dict_encode_blob(cells, DictRatio::new(0.5))?,
		_ => return None,
	};
	Some(dict_column(dict))
}

fn dict_column(dict: DictEncoded) -> EncodedColumn {
	EncodedColumn {
		type_code: dict.type_code,
		encoding: Encoding::Dict,
		flags: dict.flags_bits,
		nones: vec![],
		data: dict.data,
		offsets: vec![],
		extra: dict.extra,
		row_count: 0,
	}
}
