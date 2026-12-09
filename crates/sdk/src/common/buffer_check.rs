// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::error::SdkError;

pub(crate) fn malformed(reason: String) -> SdkError {
	SdkError::InvalidInput(reason)
}

pub(crate) fn cell_range(
	offsets: &[u64],
	data_len: usize,
	index: usize,
	what: &str,
) -> Result<(usize, usize), SdkError> {
	let (Some(&start), Some(&end)) = (offsets.get(index), offsets.get(index + 1)) else {
		return Err(malformed(format!("{what} cell {index} has no offsets among the {} sent", offsets.len())));
	};
	let (start, end) = (start as usize, end as usize);
	if start > end || end > data_len {
		return Err(malformed(format!(
			"{what} cell {index} spans {start}..{end}, outside the {data_len} data bytes sent"
		)));
	}
	Ok((start, end))
}
