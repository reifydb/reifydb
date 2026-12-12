// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;
use crate::value::value_type::type_spec::TypeSpec;

const ACCURACIES: [u32; 3] = [1_000, 10_000, 100_000];

pub struct Rng(u64);

impl Rng {
	pub fn new(seed: u64) -> Self {
		Self(seed)
	}

	pub fn next_u64(&mut self) -> u64 {
		self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
		let mut z = self.0;
		z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
		z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
		z ^ (z >> 31)
	}

	pub fn below(&mut self, bound: u64) -> u64 {
		self.next_u64() % bound
	}

	pub fn unit(&mut self) -> f64 {
		(self.next_u64() >> 11) as f64 / (1u64 << 53) as f64
	}
}

pub fn float_digest(accuracy: u32) -> Digest {
	Digest::new(ValueType::Float64, accuracy).unwrap()
}

pub fn built(accuracy: u32, values: &[f64]) -> Digest {
	let mut digest = float_digest(accuracy);
	for &value in values {
		digest.add(value);
	}
	digest
}

fn magnitude(rng: &mut Rng) -> f64 {
	10f64.powf(rng.unit() * 24.0 - 12.0)
}

pub fn any_value(rng: &mut Rng) -> f64 {
	match rng.below(40) {
		0 => f64::NEG_INFINITY,
		1 => f64::INFINITY,
		2..=6 => 0.0,
		7..=10 => [1.0, -2.5, 1000.0][rng.below(3) as usize],
		11..=24 => -magnitude(rng),
		_ => magnitude(rng),
	}
}

fn finite_value(rng: &mut Rng, sign: i32) -> f64 {
	match (sign, rng.below(10)) {
		(0, 0..=1) => 0.0,
		(0, 2..=5) => -magnitude(rng),
		(-1, _) => -magnitude(rng),
		_ => magnitude(rng),
	}
}

fn sorted(values: &[f64]) -> Vec<f64> {
	let mut sorted = values.to_vec();
	sorted.sort_by(f64::total_cmp);
	sorted
}

fn rank(p: f64, n: usize) -> usize {
	((p * n as f64).ceil() as usize).max(1)
}

fn bucketed(digest: &Digest, value: f64) -> f64 {
	if !value.is_finite() || value == 0.0 {
		value
	} else if value > 0.0 {
		digest.representative(digest.index(value))
	} else {
		-digest.representative(digest.index(-value))
	}
}

fn same(left: Option<f64>, right: Option<f64>) -> bool {
	match (left, right) {
		(Some(l), Some(r)) => l.to_bits() == r.to_bits(),
		(None, None) => true,
		_ => false,
	}
}

#[test]
fn new_digest_is_empty() {
	for accuracy in ACCURACIES {
		let digest = float_digest(accuracy);
		assert_eq!(digest.count(), 0);
		assert_eq!(digest.bucket_count(), 0);
		assert_eq!(digest.percentile(0.5), None);
		assert_eq!(digest.accuracy(), accuracy);
		assert_eq!(digest.inner(), &ValueType::Float64);
	}
}

#[test]
fn new_rejects_accuracy_outside_range() {
	for accuracy in [0, 999, 100_001, u32::MAX] {
		assert!(matches!(Digest::new(ValueType::Float64, accuracy), Err(DigestError::AccuracyOutOfRange)));
	}
	assert!(Digest::new(ValueType::Float64, 1_000).is_ok());
	assert!(Digest::new(ValueType::Float64, 100_000).is_ok());
}

#[test]
fn new_rejects_inner_types_outside_ints_floats_and_duration() {
	let rejected = [
		ValueType::Utf8,
		ValueType::Bool,
		ValueType::Date,
		ValueType::DateTime,
		ValueType::Time,
		ValueType::IdentityId,
		ValueType::Uuid4,
		ValueType::Uuid7,
		ValueType::Blob,
		ValueType::DECIMAL,
		ValueType::Any,
		ValueType::dictionary_id(TypeSpec::bare(ValueType::Utf8)),
		ValueType::list_of(ValueType::Float64),
	];
	for inner in rejected {
		let result = Digest::new(inner.clone(), 10_000);
		assert!(
			matches!(&result, Err(DigestError::UnsupportedInnerType { inner: got }) if *got == inner),
			"{inner} must be rejected"
		);
	}
}

#[test]
fn new_accepts_every_int_float_and_duration_type() {
	for (_, inner) in INNER_TAGS {
		assert_eq!(Digest::new(inner.clone(), 10_000).unwrap().inner(), &inner);
	}
	assert_eq!(INNER_TAGS.len(), 13);
}

#[test]
fn stable_bucket_formula() {
	let pins: [(u32, f64, i32, u64); 24] = [
		(1_000, 1.0, 0, 0x3feff7ced916872b),
		(1_000, 0.5, -346, 0x3fe000999322114d),
		(1_000, 2.0, 347, 0x3ffffecacc74c18e),
		(1_000, 1e-9, -10361, 0x3e112f2ee8f1db2a),
		(1_000, 123.456, 2408, 0x405ed63467efc900),
		(1_000, 1e300, 345388, 0x7e37e269c95c4dcc),
		(1_000, 5e-324, -372219, 0x0000000000000001),
		(1_000, f64::MAX, 354892, 0x7fefffffffffffff),
		(10_000, 1.0, 0, 0x3fefae147ae147af),
		(10_000, 0.5, -34, 0x3fe00c9c77c0ac0b),
		(10_000, 2.0, 35, 0x3fffe609cfee00de),
		(10_000, 1e-9, -1036, 0x3e110d4af35d841d),
		(10_000, 123.456, 241, 0x405eafb0b5c737bc),
		(10_000, 1e300, 34538, 0x7e37d4a690e10c14),
		(10_000, 5e-324, -37220, 0x0000000000000001),
		(10_000, f64::MAX, 35488, 0x7fefb5c3f47e6616),
		(100_000, 1.0, 0, 0x3feccccccccccccd),
		(100_000, 0.5, -3, 0x3fdf8c4a51a0ad8f),
		(100_000, 2.0, 4, 0x400011230bde91ab),
		(100_000, 1e-9, -103, 0x3e1052a20b63bdc0),
		(100_000, 123.456, 24, 0x405bc89289578722),
		(100_000, 1e300, 3443, 0x7e3893e644df1e51),
		(100_000, 5e-324, -3709, 0x0000000000000001),
		(100_000, f64::MAX, 3538, 0x7fefffffffffffff),
	];
	for (accuracy, value, index, representative) in pins {
		let digest = float_digest(accuracy);
		assert_eq!(digest.index(value), index, "index of {value:e} at {accuracy} ppm");
		assert_eq!(
			digest.representative(index).to_bits(),
			representative,
			"representative of bucket {index} at {accuracy} ppm"
		);
		assert_eq!(
			built(accuracy, &[-value]).negative,
			BTreeMap::from([(index, 1)]),
			"negative values bucket by magnitude"
		);
	}
}

#[test]
fn values_route_to_their_store() {
	let mut digest = float_digest(10_000);
	for value in [-3.0, -0.0, 0.0, 4.0, f64::NEG_INFINITY, f64::INFINITY] {
		digest.add(value);
	}
	assert_eq!(digest.negative, BTreeMap::from([(digest.index(3.0), 1)]));
	assert_eq!(digest.positive, BTreeMap::from([(digest.index(4.0), 1)]));
	assert_eq!(digest.zero, 2, "-0.0 must count as zero, not as a negative bucket");
	assert_eq!((digest.negative_infinity, digest.positive_infinity), (1, 1));
	assert_eq!(digest.count(), 6);
}

#[test]
fn subnormal_gets_a_bucket_within_index_range() {
	let mut digest = float_digest(1_000);
	for value in [5e-324, -5e-324, f64::MIN_POSITIVE / 2.0] {
		digest.add(value);
		assert!(digest.index(value.abs()).abs() <= 372_220);
	}
	assert_eq!(digest.zero, 0);
	assert_eq!(digest.bucket_count(), 3);
}

#[test]
fn largest_finite_values_read_back_finite_within_accuracy() {
	for accuracy in ACCURACIES {
		let relative = f64::from(accuracy) / 1_000_000.0;
		for value in [f64::MAX, -f64::MAX, f64::MAX / 1.05, -f64::MAX / 1.05] {
			let answer = built(accuracy, &[value]).percentile(1.0).unwrap();
			assert!(answer.is_finite(), "{value:e} at {accuracy} ppm read back as {answer}");
			assert!(
				(answer - value).abs() <= relative * value.abs(),
				"{value:e} at {accuracy} ppm read back as {answer:e}"
			);
		}
	}
}

#[test]
fn one_outlier_adds_one_bucket_and_remove_drops_it() {
	let mut digest = float_digest(10_000);
	for i in 0..1_000 {
		digest.add(100.0 + f64::from(i) / 1_000.0);
	}
	let cluster = digest.clone();
	let before = digest.bucket_count();
	digest.add(1e15);
	assert_eq!(digest.bucket_count(), before + 1);
	digest.add(-1e-15);
	assert_eq!(digest.bucket_count(), before + 2);
	digest.remove(1e15);
	digest.remove(-1e-15);
	assert_eq!(digest.bucket_count(), before);
	assert_eq!(digest, cluster, "an emptied bucket left behind breaks add then remove equality");
}

#[test]
fn add_then_remove_returns_the_empty_digest() {
	let mut digest = float_digest(10_000);
	for value in [5.0, -5.0, 0.0, f64::INFINITY, f64::NEG_INFINITY] {
		digest.add(value);
	}
	for value in [0.0, -5.0, f64::NEG_INFINITY, 5.0, f64::INFINITY] {
		digest.remove(value);
	}
	assert_eq!(digest, float_digest(10_000));
}

#[test]
#[should_panic(expected = "absent positive bucket")]
fn remove_from_absent_positive_bucket_panics() {
	let mut digest = built(10_000, &[1.0]);
	digest.remove(50.0);
}

#[test]
#[should_panic(expected = "absent negative bucket")]
fn remove_from_absent_negative_bucket_panics() {
	let mut digest = built(10_000, &[-1.0, 1.0]);
	digest.remove(-50.0);
}

#[test]
#[should_panic(expected = "from +inf count holding 0")]
fn remove_from_empty_special_count_panics() {
	let mut digest = built(10_000, &[1.0]);
	digest.remove(f64::INFINITY);
}

#[test]
#[should_panic(expected = "digest input is NaN")]
fn nan_input_panics_instead_of_landing_in_a_bucket() {
	let mut digest = built(10_000, &[1.0]);
	digest.add(f64::NAN);
}

#[test]
fn add_value_converts_each_supported_type() {
	let cases = [
		(ValueType::Float32, Value::float32(1.5f32), 1.5),
		(ValueType::Float64, Value::float64(-2.25), -2.25),
		(ValueType::Float64, Value::float64(f64::INFINITY), f64::INFINITY),
		(ValueType::Int8, Value::Int8(-7), -7.0),
		(ValueType::Int16, Value::Int16(300), 300.0),
		(ValueType::Int32, Value::Int32(-70_000), -70_000.0),
		(ValueType::Int64, Value::Int64(1 << 40), (1u64 << 40) as f64),
		(ValueType::Int128, Value::Int128(-(1i128 << 100)), -((1u128 << 100) as f64)),
		(ValueType::Uint8, Value::Uint8(200), 200.0),
		(ValueType::Uint16, Value::Uint16(60_000), 60_000.0),
		(ValueType::Uint32, Value::Uint32(4_000_000_000), 4_000_000_000.0),
		(ValueType::Uint64, Value::Uint64(u64::MAX), u64::MAX as f64),
		(ValueType::Uint128, Value::Uint128(u128::MAX), u128::MAX as f64),
		(ValueType::Duration, Value::Duration(Duration::from_milliseconds(1_500).unwrap()), 1.5e9),
		(ValueType::Duration, Value::Duration(Duration::from_days(-2).unwrap()), -1.728e14),
	];
	for (inner, value, expected) in cases {
		let mut through_value = Digest::new(inner.clone(), 10_000).unwrap();
		through_value.add_value(&value).unwrap();
		let mut direct = Digest::new(inner.clone(), 10_000).unwrap();
		direct.add(expected);
		assert_eq!(through_value, direct, "{inner} value {value:?}");
		through_value.remove_value(&value).unwrap();
		assert_eq!(through_value.count(), 0, "{inner} value {value:?}");
	}
}

#[test]
fn add_value_rejects_a_value_of_another_type() {
	let mut digest = built(10_000, &[1.0]);
	let before = digest.clone();
	let cases = [
		(Value::Int32(1), ValueType::Int32),
		(Value::utf8("1"), ValueType::Utf8),
		(Value::float32(1.0f32), ValueType::Float32),
	];
	for (value, actual) in cases {
		let added = digest.add_value(&value);
		assert!(
			matches!(&added, Err(DigestError::InputTypeMismatch { expected: ValueType::Float64, actual: got }) if *got == actual),
			"{value:?} added as {added:?}"
		);
		assert!(matches!(digest.remove_value(&value), Err(DigestError::InputTypeMismatch { .. })));
	}
	let none = Value::none_of(ValueType::Float64);
	assert!(matches!(
		digest.add_value(&none),
		Err(DigestError::NoneValue {
			expected: ValueType::Float64
		})
	));
	assert!(matches!(
		digest.remove_value(&none),
		Err(DigestError::NoneValue {
			expected: ValueType::Float64
		})
	));
	assert_eq!(digest, before);
}

#[test]
fn duration_with_a_month_part_is_rejected() {
	let rejected = [
		Duration::from_months(1).unwrap(),
		Duration::from_months(-1).unwrap(),
		Duration::from_years(1).unwrap(),
		Duration::new(1, 0, 5).unwrap(),
		Duration::new(-1, -2, -5).unwrap(),
		Duration::MAX,
	];
	let mut digest = Digest::new(ValueType::Duration, 10_000).unwrap();
	digest.add_value(&Value::Duration(Duration::from_days(30).unwrap())).unwrap();
	let before = digest.clone();
	for duration in rejected {
		let value = Value::Duration(duration);
		assert!(matches!(digest.add_value(&value), Err(DigestError::DurationMonthPart)), "add {duration:?}");
		assert!(
			matches!(digest.remove_value(&value), Err(DigestError::DurationMonthPart)),
			"remove {duration:?}"
		);
	}
	assert_eq!(digest, before, "a rejected duration must not touch any count");
}

#[test]
fn duration_with_a_day_part_counts_the_day_as_86400_seconds() {
	for accuracy in ACCURACIES {
		for hours in [25, -25, 24 * 400] {
			let duration = Duration::from_hours(hours).unwrap();
			assert_eq!(duration.get_days(), (hours / 24) as i32, "{hours}h must carry a day part");
			let mut digest = Digest::new(ValueType::Duration, accuracy).unwrap();
			digest.add_value(&Value::Duration(duration)).unwrap();
			let Value::Duration(answer) = digest.percentile_value(0.5).unwrap() else {
				panic!("duration digest must read back a duration");
			};
			let exact = hours as f64 * 3_600e9;
			let nanos = answer.get_days() as f64 * 86_400e9 + answer.get_nanos() as f64;
			assert!(
				(nanos - exact).abs() <= f64::from(accuracy) / 1_000_000.0 * exact.abs(),
				"{hours}h at {accuracy} ppm read back as {answer:?}"
			);
			assert!(answer.get_nanos().abs() < 86_400_000_000_000, "{answer:?} is not normalized");
			digest.remove_value(&Value::Duration(duration)).unwrap();
			assert_eq!(digest.count(), 0, "{hours}h at {accuracy} ppm");
		}
	}
}

#[test]
fn duration_whose_nanoseconds_overflow_i64_fails() {
	let overflowing = [
		Duration::from_days(106_752).unwrap(),
		Duration::from_days(-106_752).unwrap(),
		Duration::new(0, 106_751, 86_399_999_999_999).unwrap(),
		Duration::from_days(i64::from(i32::MIN)).unwrap(),
	];
	let mut digest = Digest::new(ValueType::Duration, 10_000).unwrap();
	for nanos in [i64::MAX, i64::MIN] {
		digest.add_value(&Value::Duration(Duration::from_nanoseconds(nanos).unwrap())).unwrap();
	}
	let before = digest.clone();
	for duration in overflowing {
		let value = Value::Duration(duration);
		assert!(
			matches!(digest.add_value(&value), Err(DigestError::DurationConversion(_))),
			"add {duration:?}"
		);
		assert!(
			matches!(digest.remove_value(&value), Err(DigestError::DurationConversion(_))),
			"remove {duration:?}"
		);
	}
	assert_eq!(digest, before, "an overflowing duration must not touch any count");
}

#[test]
fn percentile_value_is_float64_or_duration_from_the_inner_type() {
	let mut ints = Digest::new(ValueType::Int32, 10_000).unwrap();
	assert_eq!(ints.percentile_value(0.5).unwrap(), Value::none_of(ValueType::Float64));
	ints.add_value(&Value::Int32(40)).unwrap();
	assert_eq!(ints.percentile_value(0.5).unwrap(), Value::float64(ints.percentile(0.5).unwrap()));

	let mut durations = Digest::new(ValueType::Duration, 10_000).unwrap();
	assert_eq!(durations.percentile_value(0.5).unwrap(), Value::none_of(ValueType::Duration));
	for millis in 1..=100 {
		durations.add_value(&Value::Duration(Duration::from_milliseconds(millis).unwrap())).unwrap();
	}
	let nanos = durations.percentile(0.5).unwrap();
	assert_eq!(
		durations.percentile_value(0.5).unwrap(),
		Value::Duration(Duration::from_nanoseconds(nanos.round() as i64).unwrap())
	);
	assert!((nanos - 50e6).abs() <= 0.01 * 50e6);
}

#[test]
fn percentile_value_saturates_a_duration_representative_past_i64() {
	for accuracy in ACCURACIES {
		let mut digest = Digest::new(ValueType::Duration, accuracy).unwrap();
		for nanos in [i64::MAX, i64::MIN] {
			digest.add_value(&Value::Duration(Duration::from_nanoseconds(nanos).unwrap())).unwrap();
		}
		for (p, nanos) in [(1.0, i64::MAX), (0.0, i64::MIN)] {
			let Value::Duration(answer) = digest.percentile_value(p).unwrap() else {
				panic!("duration digest must read back a duration");
			};
			let answer = answer.as_nanos().unwrap() as f64;
			let exact = nanos as f64;
			assert!((answer - exact).abs() <= f64::from(accuracy) / 1_000_000.0 * exact.abs());
		}
	}
}

#[test]
fn merge_commutes_and_associates() {
	let mut rng = Rng::new(7);
	for accuracy in ACCURACIES {
		let parts: Vec<Vec<f64>> = (0..3).map(|_| (0..300).map(|_| any_value(&mut rng)).collect()).collect();
		let [a, b, c] = [0, 1, 2].map(|i| built(accuracy, &parts[i]));

		let mut ab = a.clone();
		ab.merge(&b).unwrap();
		let mut ba = b.clone();
		ba.merge(&a).unwrap();
		assert_eq!(ab, ba);

		let mut ab_c = ab.clone();
		ab_c.merge(&c).unwrap();
		let mut bc = b.clone();
		bc.merge(&c).unwrap();
		let mut a_bc = a.clone();
		a_bc.merge(&bc).unwrap();
		assert_eq!(ab_c, a_bc);

		assert_eq!(ab_c, built(accuracy, &parts.concat()), "merge must equal adding every value");
	}
}

#[test]
fn unmerge_undoes_merge() {
	let mut rng = Rng::new(11);
	for accuracy in ACCURACIES {
		let left: Vec<f64> = (0..400).map(|_| any_value(&mut rng)).collect();
		let right: Vec<f64> = (0..400).map(|_| any_value(&mut rng)).collect();
		let a = built(accuracy, &left);
		let b = built(accuracy, &right);
		let mut total = a.clone();
		total.merge(&b).unwrap();
		total.unmerge(&b).unwrap();
		assert_eq!(total, a, "buckets emptied by unmerge must be dropped");
		total.unmerge(&a).unwrap();
		assert_eq!(total, float_digest(accuracy));
	}
}

#[test]
fn merge_and_unmerge_reject_another_accuracy_or_inner_type() {
	let mut digest = built(10_000, &[1.0, 2.0]);
	let before = digest.clone();
	let other_accuracy = built(20_000, &[1.0]);
	let other_inner = Digest::new(ValueType::Int32, 10_000).unwrap();
	for other in [&other_accuracy, &other_inner] {
		assert!(matches!(digest.merge(other), Err(DigestError::MergeMismatch { .. })));
		assert!(matches!(digest.unmerge(other), Err(DigestError::MergeMismatch { .. })));
	}
	let Err(DigestError::MergeMismatch {
		left_inner,
		left_accuracy,
		right_inner,
		right_accuracy,
	}) = digest.merge(&other_inner)
	else {
		panic!("inner mismatch must be an error");
	};
	assert_eq!(
		(left_inner, left_accuracy, right_inner, right_accuracy),
		(ValueType::Float64, 10_000, ValueType::Int32, 10_000)
	);
	assert_eq!(digest, before);
}

#[test]
#[should_panic(expected = "absent positive bucket")]
fn unmerge_of_a_part_not_inside_the_total_panics() {
	let mut total = built(10_000, &[1.0, 2.0]);
	total.unmerge(&built(10_000, &[1.0, 3.0])).unwrap();
}

#[test]
#[should_panic(expected = "positive bucket 0 holding 1")]
fn unmerge_of_more_than_a_bucket_holds_panics() {
	let mut total = built(10_000, &[1.0]);
	total.unmerge(&built(10_000, &[1.0, 1.0])).unwrap();
}

#[test]
fn seeded_add_remove_equals_never_adding_the_removed_values() {
	for seed in 0..20 {
		let mut rng = Rng::new(seed);
		let accuracy = ACCURACIES[seed as usize % 3];
		let mut digest = float_digest(accuracy);
		let mut present = Vec::new();
		for _ in 0..2_000 {
			if !present.is_empty() && rng.below(3) == 0 {
				let at = rng.below(present.len() as u64) as usize;
				digest.remove(present.swap_remove(at));
			} else {
				let value = any_value(&mut rng);
				present.push(value);
				digest.add(value);
			}
		}
		let rebuilt = built(accuracy, &present);
		assert_eq!(digest, rebuilt, "seed {seed}");
		assert_eq!(digest.encode(), rebuilt.encode(), "seed {seed}");
	}
}

#[test]
fn percentile_equals_the_bucketed_oracle() {
	let mut rng = Rng::new(42);
	let ps = [0.0, 0.001, 0.01, 0.07, 0.1, 0.25, 0.333, 0.5, 0.75, 0.9, 0.99, 0.999, 1.0];
	for round in 0..60 {
		let accuracy = ACCURACIES[round % 3];
		let n = [1, 2, 3, 10, 100, 1_000][round % 6] + rng.below(5) as usize;
		let values: Vec<f64> = (0..n).map(|_| any_value(&mut rng)).collect();
		let digest = built(accuracy, &values);
		let sorted = sorted(&values);
		let random_ps: Vec<f64> = (0..20).map(|_| rng.unit()).collect();
		for &p in ps.iter().chain(&random_ps) {
			let expected = Some(bucketed(&digest, sorted[rank(p, n) - 1]));
			let answer = digest.percentile(p);
			assert!(same(answer, expected), "round {round} n {n} p {p}: {answer:?} != {expected:?}");
		}
	}
}

#[test]
fn rank_is_the_f64_ceil_of_p_times_n() {
	let values: Vec<f64> = (1..=100).map(f64::from).collect();
	let digest = built(1_000, &values);
	let eighth = digest.representative(digest.index(8.0));
	assert_ne!(eighth, digest.representative(digest.index(7.0)));
	assert_eq!(digest.percentile(0.07), Some(eighth));
	assert_eq!(digest.percentile(0.0), Some(digest.representative(digest.index(1.0))));
	assert_eq!(digest.percentile(1.0), Some(digest.representative(digest.index(100.0))));
}

#[test]
fn percentile_is_within_accuracy_for_positive_negative_and_zero_values() {
	let mut rng = Rng::new(3);
	for round in 0..90 {
		let accuracy = ACCURACIES[round % 3];
		let sign = [1, -1, 0][(round / 3) % 3];
		let n = 1 + rng.below(500) as usize;
		let values: Vec<f64> = (0..n).map(|_| finite_value(&mut rng, sign)).collect();
		let digest = built(accuracy, &values);
		let sorted = sorted(&values);
		let relative = f64::from(accuracy) / 1_000_000.0;
		for _ in 0..50 {
			let p = rng.unit();
			let exact = sorted[rank(p, n) - 1];
			let answer = digest.percentile(p).unwrap();
			assert!(
				(answer - exact).abs() <= relative * exact.abs(),
				"round {round} p {p}: {answer:e} is not within {accuracy} ppm of {exact:e}"
			);
		}
	}
}

#[test]
fn ranks_landing_on_infinity_return_it() {
	let digest = built(10_000, &[1.0, f64::INFINITY, 0.0, f64::NEG_INFINITY, -1.0]);
	assert_eq!(digest.percentile(0.0), Some(f64::NEG_INFINITY));
	assert_eq!(digest.percentile(0.1), Some(f64::NEG_INFINITY));
	assert_eq!(digest.percentile(0.3), Some(-digest.representative(digest.index(1.0))));
	assert_eq!(digest.percentile(0.5), Some(0.0));
	assert_eq!(digest.percentile(0.7), Some(digest.representative(digest.index(1.0))));
	assert_eq!(digest.percentile(0.9), Some(f64::INFINITY));
	assert_eq!(digest.percentile(1.0), Some(f64::INFINITY));
}

#[test]
#[should_panic(expected = "outside 0 to 1")]
fn percentile_outside_zero_to_one_panics() {
	built(10_000, &[1.0]).percentile(1.5);
}
