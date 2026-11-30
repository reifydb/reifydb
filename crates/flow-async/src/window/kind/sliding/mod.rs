// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub fn fits_slide<S: Ord + Default>(size: S, slide: S) -> bool {
	S::default() < slide && slide < size
}

#[cfg(test)]
mod tests;
