// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

#[test]
fn test_bloom_filter_basic() {
	let bloom = BloomFilter::new(100);

	assert!(bloom.is_empty());

	bloom.add(&"hello");
	bloom.add(&"world");
	bloom.add(&42);

	assert!(bloom.might_contain_hash(hash_item(&"hello")));
	assert!(bloom.might_contain_hash(hash_item(&"world")));
	assert!(bloom.might_contain_hash(hash_item(&42)));

	assert!(!bloom.might_contain_hash(hash_item(&"foo")) || !bloom.might_contain_hash(hash_item(&"bar")));

	bloom.clear();
	assert!(bloom.is_empty());
	assert!(!bloom.might_contain_hash(hash_item(&"hello")));
}

#[test]
fn test_bloom_filter_false_positive_rate() {
	let bloom = BloomFilterBuilder::new(1000).false_positive_rate(0.001).build();

	for i in 0..1000 {
		bloom.add(&i);
	}

	for i in 0..1000 {
		assert!(bloom.might_contain_hash(hash_item(&i)));
	}

	let mut false_positives = 0;
	for i in 1000..11000 {
		if bloom.might_contain_hash(hash_item(&i)) {
			false_positives += 1;
		}
	}

	assert!(false_positives < 30, "Too many false positives: {}", false_positives);
}

#[test]
fn test_bloom_filter_fill_ratio() {
	let bloom = BloomFilter::new(10);

	assert_eq!(bloom.fill_ratio(), 0.0);

	for i in 0..5 {
		bloom.add(&i);
	}

	let ratio = bloom.fill_ratio();
	assert!(ratio > 0.0 && ratio < 1.0);

	for i in 5..100 {
		bloom.add(&i);
	}

	let saturated_ratio = bloom.fill_ratio();
	assert!(saturated_ratio > ratio);
}
