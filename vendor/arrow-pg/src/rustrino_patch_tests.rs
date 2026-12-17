//! RUSTRINO PATCH tests (see RUSTRINO_PATCH.md).
//!
//! They use only the crate's public encoding API (`encode_value`, `encode_list`,
//! `field_into_pg_type`, `deserialize_parameters`) through pgwire's real
//! `DataRowEncoder`, so this file also compiles against the unpatched crate. That is
//! how each test was shown to fail (or panic) before the fix. Panics are caught with
//! `catch_unwind` and reported as values, so one run lists every failing input.

use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::Arc;

use bytes::{BufMut, Bytes, BytesMut};
use datafusion::arrow::array::*;
use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::*;
use datafusion::common::ParamValues;
use datafusion::scalar::ScalarValue;
use pgwire::api::portal::Portal;
use pgwire::api::results::{DataRowEncoder, FieldFormat, FieldInfo};
use pgwire::api::stmt::StoredStatement;
use pgwire::messages::data::{FORMAT_CODE_BINARY, FORMAT_CODE_TEXT};
use pgwire::messages::extendedquery::Bind;
use pgwire::types::format::FormatOptions;
use pgwire::types::ToSqlText;
use postgres_types::{ToSql, Type};
use rust_decimal::Decimal;

use crate::datatypes::df::deserialize_parameters;
use crate::datatypes::{field_into_pg_type, into_pg_type};
use crate::encoder::encode_value;
use crate::list_encoder::encode_list;

// ---------------------------------------------------------------------------
// helpers
// ---------------------------------------------------------------------------

/// Result of encoding one value.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Enc {
    Null,
    Value(Vec<u8>),
    Error(String),
    Panic(String),
}

impl Enc {
    fn text(&self) -> String {
        match self {
            Enc::Null => "NULL".to_string(),
            Enc::Value(v) => String::from_utf8_lossy(v).into_owned(),
            Enc::Error(e) => format!("ERROR({e})"),
            Enc::Panic(p) => format!("PANIC({p})"),
        }
    }
}

fn panic_message(payload: Box<dyn std::any::Any + Send>) -> String {
    if let Some(s) = payload.downcast_ref::<&str>() {
        (*s).to_string()
    } else if let Some(s) = payload.downcast_ref::<String>() {
        s.clone()
    } else {
        "<non-string panic payload>".to_string()
    }
}

thread_local! {
    /// True while `quietly` runs on this thread: its caught panics are not printed
    /// (the unpatched crate panics thousands of times in the sweeps below).
    static QUIET: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

static QUIET_HOOK: std::sync::Once = std::sync::Once::new();

/// Runs `f`, turning a panic into `Err(message)` without printing it. One global
/// hook is installed once; it stays silent only on a thread inside `quietly`, so
/// other tests and every assertion message print normally. Set
/// RUSTRINO_TEST_LOUD_PANICS=1 to print the caught panics too.
fn quietly<T>(f: impl FnOnce() -> T) -> Result<T, String> {
    QUIET_HOOK.call_once(|| {
        let default_hook = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |info| {
            if !QUIET.with(|q| q.get()) {
                default_hook(info);
            }
        }));
    });
    let loud = std::env::var_os("RUSTRINO_TEST_LOUD_PANICS").is_some();
    let was_quiet = QUIET.with(|q| q.replace(!loud));
    let result = catch_unwind(AssertUnwindSafe(f));
    QUIET.with(|q| q.set(was_quiet));
    result.map_err(panic_message)
}

/// The single field of a one-column DataRow body: `int32 length` + bytes, -1 = NULL.
fn single_field(data: &[u8]) -> Enc {
    let Some((len, rest)) = data.split_first_chunk::<4>() else {
        return Enc::Error(format!("short DataRow body {data:?}"));
    };
    let len = i32::from_be_bytes(*len);
    if len < 0 {
        return Enc::Null;
    }
    match rest.get(..len as usize) {
        Some(v) if rest.len() == len as usize => Enc::Value(v.to_vec()),
        _ => Enc::Error(format!("bad DataRow length {len} for {} bytes", rest.len())),
    }
}

/// Encodes row `idx` of `arr` (column `field`) in `format` exactly as the server
/// does: pg type from `field_into_pg_type`, value through `encode_value` into
/// pgwire's `DataRowEncoder`.
fn encode(arr: &ArrayRef, idx: usize, field: &Field, format: FieldFormat) -> Enc {
    match quietly(|| {
        let pg_type = match field_into_pg_type(&Arc::new(field.clone())) {
            Ok(t) => t,
            Err(e) => return Enc::Error(format!("type mapping: {e}")),
        };
        let pg_field = FieldInfo::new(field.name().clone(), None, None, pg_type, format);
        let mut encoder = DataRowEncoder::new(Arc::new(vec![pg_field.clone()]));
        if let Err(e) = encode_value(&mut encoder, arr, idx, field, &pg_field) {
            return Enc::Error(e.to_string());
        }
        single_field(&encoder.take_row().data)
    }) {
        Ok(enc) => enc,
        Err(p) => Enc::Panic(p),
    }
}

fn text_of(arr: &ArrayRef, idx: usize, field: &Field) -> Enc {
    encode(arr, idx, field, FieldFormat::Text)
}

fn binary_of(arr: &ArrayRef, idx: usize, field: &Field) -> Enc {
    encode(arr, idx, field, FieldFormat::Binary)
}

fn field_for(arr: &ArrayRef) -> Field {
    Field::new("c", arr.data_type().clone(), true)
}

fn list_of(values: ArrayRef, offsets: Vec<i32>, nulls: Option<Vec<bool>>) -> ArrayRef {
    let item = Arc::new(Field::new_list_field(values.data_type().clone(), true));
    Arc::new(
        ListArray::try_new(
            item,
            OffsetBuffer::new(ScalarBuffer::from(offsets)),
            values,
            nulls.map(NullBuffer::from),
        )
        .unwrap(),
    )
}

fn dec128(values: Vec<Option<i128>>, precision: u8, scale: i8) -> ArrayRef {
    Arc::new(
        Decimal128Array::from(values)
            .with_precision_and_scale(precision, scale)
            .unwrap(),
    )
}

fn dec256(values: Vec<Option<i256>>, precision: u8, scale: i8) -> ArrayRef {
    Arc::new(
        Decimal256Array::from(values)
            .with_precision_and_scale(precision, scale)
            .unwrap(),
    )
}

/// Deterministic SplitMix64, so every run tests the same inputs.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
    fn i128_any(&mut self) -> i128 {
        (((self.next() as u128) << 64) | self.next() as u128) as i128
    }
    /// A random integer with a random number of decimal digits (0..=max_digits).
    fn i128_digits(&mut self, max_digits: u32) -> i128 {
        let digits = self.below(u64::from(max_digits) + 1) as u32;
        let modulus = 10u128.pow(digits.min(38));
        let magnitude = if modulus <= 1 {
            0
        } else {
            (((self.next() as u128) << 64) | self.next() as u128) % modulus
        };
        let magnitude = magnitude as i128;
        if self.next() & 1 == 1 {
            -magnitude
        } else {
            magnitude
        }
    }
}

// ---------------------------------------------------------------------------
// independent reference for decimal values
// ---------------------------------------------------------------------------

/// PostgreSQL text of `mantissa × 10^-scale`, computed with integer arithmetic
/// (independent of the encoder, which works on digit strings).
fn reference_decimal_text(mantissa: i128, scale: i8) -> String {
    let negative = mantissa < 0;
    let magnitude = mantissa.unsigned_abs();
    let body = if scale <= 0 {
        if magnitude == 0 {
            "0".to_string()
        } else {
            format!("{magnitude}{}", "0".repeat(scale.unsigned_abs() as usize))
        }
    } else {
        let s = scale as u32;
        if s <= 38 {
            let p = 10u128.pow(s);
            format!("{}.{:0width$}", magnitude / p, magnitude % p, width = s as usize)
        } else {
            format!("0.{:0>width$}", magnitude, width = s as usize)
        }
    };
    if negative {
        format!("-{body}")
    } else {
        body
    }
}

/// What the binary form decodes to: the text form, except that zero is sent as
/// (ndigits 0, weight 0, dscale 0) at every scale. That is rust_decimal's layout,
/// kept so that every value the old encoder could send is sent byte-identically
/// (see `characterisation_decimal128_matches_rust_decimal_where_it_fits`).
fn binary_want(text: &str) -> String {
    if text.bytes().all(|b| matches!(b, b'0' | b'.' | b'-')) {
        "0".to_string()
    } else {
        text.to_string()
    }
}

/// Decodes PostgreSQL binary NUMERIC into its text form (string arithmetic only)
/// and checks the wire invariants: digit count, every digit < 10000, no leading
/// zero digit, known sign word, no digit hidden below `dscale`.
fn decode_wire_numeric(b: &[u8]) -> Result<String, String> {
    let (hdr, payload) = b.split_first_chunk::<8>().ok_or("short header")?;
    let ndigits = i16::from_be_bytes([hdr[0], hdr[1]]);
    let weight = i16::from_be_bytes([hdr[2], hdr[3]]);
    let sign = u16::from_be_bytes([hdr[4], hdr[5]]);
    let dscale = u16::from_be_bytes([hdr[6], hdr[7]]) as usize;
    if ndigits < 0 || payload.len() != 2 * ndigits as usize {
        return Err(format!("ndigits {ndigits} vs payload {}", payload.len()));
    }
    let negative = match sign {
        0x0000 => false,
        0x4000 => true,
        other => return Err(format!("sign word {other:#x}")),
    };
    let mut digits = String::new();
    for (i, pair) in payload.as_chunks::<2>().0.iter().enumerate() {
        let d = u16::from_be_bytes(*pair);
        if d >= 10000 {
            return Err(format!("digit {d} >= 10000"));
        }
        if i == 0 && d == 0 {
            return Err("leading zero digit".into());
        }
        digits.push_str(&format!("{d:04}"));
    }
    if ndigits == 0 {
        return Ok(if dscale == 0 {
            "0".into()
        } else {
            format!("0.{}", "0".repeat(dscale))
        });
    }
    let exp = 4 * (i64::from(weight) - i64::from(ndigits) + 1);
    let (int_part, mut frac_part) = if exp >= 0 {
        (format!("{digits}{}", "0".repeat(exp as usize)), String::new())
    } else {
        let k = (-exp) as usize;
        if digits.len() > k {
            let (i, f) = digits.split_at(digits.len() - k);
            (i.to_string(), f.to_string())
        } else {
            (String::new(), format!("{}{digits}", "0".repeat(k - digits.len())))
        }
    };
    while frac_part.len() > dscale {
        if !frac_part.ends_with('0') {
            return Err(format!("non-zero digit below dscale {dscale}"));
        }
        frac_part.pop();
    }
    while frac_part.len() < dscale {
        frac_part.push('0');
    }
    let int_part = int_part.trim_start_matches('0');
    let int_part = if int_part.is_empty() { "0" } else { int_part };
    let body = if dscale > 0 {
        format!("{int_part}.{frac_part}")
    } else {
        int_part.to_string()
    };
    Ok(if negative { format!("-{body}") } else { body })
}

/// Element type oid and element payloads (None = NULL) of a binary array value.
type WireArray = (u32, Vec<Option<Vec<u8>>>);

/// Splits a binary one-dimensional array value into its element payloads.
fn decode_wire_array(b: &[u8]) -> Result<WireArray, String> {
    let mut pos = 0usize;
    let mut take = |n: usize| -> Result<&[u8], String> {
        let s = b.get(pos..pos + n).ok_or("short array")?;
        pos += n;
        Ok(s)
    };
    let ndim = i32::from_be_bytes(take(4)?.try_into().unwrap());
    let _flags = take(4)?;
    let elem = u32::from_be_bytes(take(4)?.try_into().unwrap());
    let mut count = if ndim == 0 { 0 } else { 1 };
    for _ in 0..ndim {
        count *= i32::from_be_bytes(take(4)?.try_into().unwrap());
        let _lower = take(4)?;
    }
    let mut out = Vec::new();
    for _ in 0..count {
        let len = i32::from_be_bytes(take(4)?.try_into().unwrap());
        if len < 0 {
            out.push(None);
        } else {
            out.push(Some(take(len as usize)?.to_vec()));
        }
    }
    Ok((elem, out))
}

fn rd_text(d: &Decimal) -> String {
    let mut out = BytesMut::new();
    d.to_sql_text(&Type::NUMERIC, &mut out, &FormatOptions::default())
        .unwrap();
    String::from_utf8(out.to_vec()).unwrap()
}

fn rd_wire(d: &Decimal) -> Vec<u8> {
    let mut out = BytesMut::new();
    d.to_sql(&Type::NUMERIC, &mut out).unwrap();
    out.to_vec()
}

/// A decoded binary array element: NULL, or the NUMERIC's text / a decode error.
type DecodedElement = Option<Result<String, String>>;

/// What a Decimal128 scalar and a `[v, NULL, -v]` list must encode to, compared
/// with the independent reference above. Returns mismatch descriptions.
fn check_decimal128(mantissa: i128, scale: i8) -> Vec<String> {
    let mut problems = Vec::new();
    let want = reference_decimal_text(mantissa, scale);
    let arr = dec128(vec![Some(mantissa)], 38, scale);
    let field = field_for(&arr);
    let t = text_of(&arr, 0, &field);
    if t != Enc::Value(want.clone().into_bytes()) {
        problems.push(format!("scalar text ({mantissa}, {scale}): want {want}, got {}", t.text()));
    }
    match binary_of(&arr, 0, &field) {
        Enc::Value(b) => match decode_wire_numeric(&b) {
            Ok(got) if got == binary_want(&want) => {}
            other => problems.push(format!("scalar binary ({mantissa}, {scale}): want {want}, got {other:?}")),
        },
        other => problems.push(format!("scalar binary ({mantissa}, {scale}): {}", other.text())),
    }
    let negated = mantissa.checked_neg().unwrap_or(0);
    let list = list_of(dec128(vec![Some(mantissa), None, Some(negated)], 38, scale), vec![0, 3], None);
    let lfield = field_for(&list);
    let want_list = format!("{{{want},NULL,{}}}", reference_decimal_text(negated, scale));
    let lt = text_of(&list, 0, &lfield);
    if lt != Enc::Value(want_list.clone().into_bytes()) {
        problems.push(format!("list text ({mantissa}, {scale}): want {want_list}, got {}", lt.text()));
    }
    match binary_of(&list, 0, &lfield) {
        Enc::Value(b) => match decode_wire_array(&b) {
            Ok((1700, elems)) => {
                let got: Vec<DecodedElement> = elems
                    .iter()
                    .map(|e| e.as_ref().map(|v| decode_wire_numeric(v)))
                    .collect();
                let expected = vec![
                    Some(Ok(binary_want(&want))),
                    None,
                    Some(Ok(binary_want(&reference_decimal_text(negated, scale)))),
                ];
                if got != expected {
                    problems.push(format!("list binary ({mantissa}, {scale}): got {got:?}"));
                }
            }
            other => problems.push(format!("list binary ({mantissa}, {scale}): {other:?}")),
        },
        other => problems.push(format!("list binary ({mantissa}, {scale}): {}", other.text())),
    }
    problems
}

fn assert_no_problems(name: &str, cases: usize, problems: &[String]) {
    assert!(
        problems.is_empty(),
        "{name}: {} problem(s) in {cases} case(s); first 25:\n{}",
        problems.len(),
        problems.iter().take(25).cloned().collect::<Vec<_>>().join("\n")
    );
}

/// Like `assert_no_problems` for panic sweeps: also counts the distinct panic
/// messages (the text after the last "PANIC(").
fn assert_no_panics(name: &str, cases: usize, panics: &[String]) {
    let mut by_message = std::collections::BTreeMap::<String, usize>::new();
    for p in panics {
        let msg = p.rsplit("PANIC(").next().unwrap_or(p).trim_end_matches(')').to_string();
        *by_message.entry(msg).or_default() += 1;
    }
    assert!(
        panics.is_empty(),
        "{name}: {} panicking input(s) in {cases}; by message: {by_message:#?}\nfirst 10:\n{}",
        panics.len(),
        panics.iter().take(10).cloned().collect::<Vec<_>>().join("\n")
    );
}

// ---------------------------------------------------------------------------
// decimals
// ---------------------------------------------------------------------------

/// Characterisation (passes before AND after the fix): wherever rust_decimal can
/// hold the value (|mantissa| < 2^96, scale 0..=28), scalar and list encodings are
/// byte-identical to rust_decimal's text (`Display`) and binary (`ToSql`) output.
#[test]
fn characterisation_decimal128_matches_rust_decimal_where_it_fits() {
    let max96: i128 = (1i128 << 96) - 1;
    let mut values: Vec<i128> = vec![
        0, 1, -1, 9, -9, 10, 99, 100, 1000, 9999, 10000, 10001, 12345, -12345, 99999999,
        100000000, 3950123456, 10i128.pow(27), -(10i128.pow(27)), 10i128.pow(28) - 1, 10i128.pow(28),
        max96, -max96, max96 / 100, 792281625142643375935439503,
    ];
    let mut rng = Rng(0x5eed_0001);
    for _ in 0..3000 {
        let v = (rng.i128_any() as u128 >> 32) as i128; // < 2^96
        values.push(if rng.next() & 1 == 1 { -v } else { v });
        values.push(rng.i128_digits(28));
    }
    let mut problems = Vec::new();
    let mut cases = 0;
    for (i, &m) in values.iter().enumerate() {
        // every scale for the fixed values, a few random scales for random ones
        let scales: Vec<u32> = if i < 25 { (0..=28).collect() } else { vec![(m as u64 % 29) as u32, 0, 28] };
        for s in scales {
            cases += 1;
            let d = Decimal::from_i128_with_scale(m, s);
            let arr = dec128(vec![Some(m)], 38, s as i8);
            let field = field_for(&arr);
            let want_t = Enc::Value(rd_text(&d).into_bytes());
            let want_b = Enc::Value(rd_wire(&d));
            let got_t = text_of(&arr, 0, &field);
            let got_b = binary_of(&arr, 0, &field);
            if got_t != want_t {
                problems.push(format!("text ({m},{s}): want {}, got {}", want_t.text(), got_t.text()));
            }
            if got_b != want_b {
                problems.push(format!("binary ({m},{s}): want {want_b:?}, got {got_b:?}"));
            }
            let neg = Decimal::from_i128_with_scale(-m, s);
            let list = list_of(dec128(vec![Some(m), None, Some(-m)], 38, s as i8), vec![0, 3], None);
            let lfield = field_for(&list);
            let rd_list = vec![Some(d), None, Some(neg)];
            let mut lt = BytesMut::new();
            rd_list
                .to_sql_text(&Type::NUMERIC_ARRAY, &mut lt, &FormatOptions::default())
                .unwrap();
            let mut lb = BytesMut::new();
            rd_list.to_sql(&Type::NUMERIC_ARRAY, &mut lb).unwrap();
            let got_lt = text_of(&list, 0, &lfield);
            let got_lb = binary_of(&list, 0, &lfield);
            if got_lt != Enc::Value(lt.to_vec()) {
                problems.push(format!("list text ({m},{s}): got {}", got_lt.text()));
            }
            if got_lb != Enc::Value(lb.to_vec()) {
                problems.push(format!("list binary ({m},{s}): got {got_lb:?}"));
            }
        }
    }
    assert_no_problems("rust_decimal characterisation", cases, &problems);
}

/// Values a Decimal128(38, s) holds but rust_decimal cannot: exact on the scalar
/// and the list path, in text and binary format. Before the fix the scalar path
/// returned "Numeric value conversion failed" / "Scale .. exceeds maximum
/// precision" and the list path panicked in `Decimal::from_i128_with_scale`.
#[test]
fn decimal128_beyond_rust_decimal_is_exact_on_scalar_and_list() {
    let p38 = 10i128.pow(38) - 1;
    let cases: Vec<(i128, i8, &str)> = vec![
        (10i128.pow(29), 20, "1000000000.00000000000000000000"),
        (792281626 * 10i128.pow(20), 20, "792281626.00000000000000000000"),
        (p38, 0, "99999999999999999999999999999999999999"),
        (-p38, 0, "-99999999999999999999999999999999999999"),
        (p38, 20, "999999999999999999.99999999999999999999"),
        (-p38, 20, "-999999999999999999.99999999999999999999"),
        (12345678901234567890123456789012345678, 20, "123456789012345678.90123456789012345678"),
        (1, 38, "0.00000000000000000000000000000000000001"),
        (-1, 30, "-0.000000000000000000000000000001"),
        (5, 29, "0.00000000000000000000000000005"),
        (i128::MAX, 0, "170141183460469231731687303715884105727"),
        (i128::MIN, 0, "-170141183460469231731687303715884105728"),
        (i128::MIN, 38, "-1.70141183460469231731687303715884105728"),
        (0, 38, "0.00000000000000000000000000000000000000"),
    ];
    let mut problems = Vec::new();
    for (m, s, want) in &cases {
        assert_eq!(reference_decimal_text(*m, *s), *want, "reference formatter");
        problems.extend(check_decimal128(*m, *s));
    }
    assert_no_problems("decimal128 beyond rust_decimal", cases.len(), &problems);
}

/// Arrow allows negative decimal scales (value = mantissa × 10^-scale). Before the
/// fix `*s as u32` turned -3 into 4294967293: scalar error "Scale 4294967293
/// exceeds maximum precision", list panic.
#[test]
fn decimal128_negative_scale_is_exact() {
    let cases: Vec<(i128, i8, String)> = vec![
        (12, -3, "12000".to_string()),
        (-12, -3, "-12000".to_string()),
        (0, -3, "0".to_string()),
        (1, -38, format!("1{}", "0".repeat(38))),
        (i128::MAX, -128, format!("{}{}", i128::MAX, "0".repeat(128))),
        (i128::MIN, -1, format!("{}0", i128::MIN)),
    ];
    let mut problems = Vec::new();
    for (m, s, want) in &cases {
        assert_eq!(&reference_decimal_text(*m, *s), want, "reference formatter");
        problems.extend(check_decimal128(*m, *s));
    }
    assert_no_problems("decimal128 negative scale", cases.len(), &problems);
}

/// Property test: random and boundary mantissas at EVERY valid Decimal128 scale
/// (-128..=38) encode exactly like the independent reference, scalar and list,
/// text and binary.
#[test]
fn decimal128_property_matches_reference_formatter() {
    let mut rng = Rng(0x5eed_0002);
    let mut mantissas: Vec<i128> = vec![
        0, 1, -1, 9, 10, 9999, 10000, 99999999, 100000000, i128::MAX, i128::MIN, i128::MAX - 1,
        i128::MIN + 1, 10i128.pow(38) - 1, -(10i128.pow(38) - 1), 10i128.pow(38), 1i128 << 96,
        (1i128 << 96) - 1, -(1i128 << 96),
    ];
    for k in 0..=38 {
        mantissas.push(10i128.pow(k));
        mantissas.push(10i128.pow(k) - 1);
    }
    let mut cases = 0;
    let mut problems = Vec::new();
    for &m in &mantissas {
        for s in -128i8..=38 {
            cases += 1;
            problems.extend(check_decimal128(m, s));
        }
    }
    for _ in 0..20000 {
        let m = if rng.next() & 1 == 1 { rng.i128_any() } else { rng.i128_digits(38) };
        let s = (rng.below(167) as i16 - 128) as i8;
        cases += 1;
        problems.extend(check_decimal128(m, s));
    }
    assert_no_problems("decimal128 property", cases, &problems);
}

fn i256_text_cases() -> Vec<(i256, i8, String)> {
    let max = "57896044618658097711785492504343953926634992332820282019728792003956564819967";
    let min = "-57896044618658097711785492504343953926634992332820282019728792003956564819968";
    let nines76 = "9".repeat(76);
    let p76 = i256::from_i128(10)
        .checked_pow(76)
        .unwrap()
        .checked_sub(i256::ONE)
        .unwrap();
    vec![
        (i256::MAX, 0, max.to_string()),
        (i256::MIN, 0, min.to_string()),
        (i256::MAX, 76, format!("5.{}", &max[1..])),
        (i256::MIN, 76, format!("-5.{}", &min[2..])),
        (p76, 0, nines76.clone()),
        (p76, 38, format!("{}.{}", &nines76[..38], &nines76[38..])),
        (i256::ONE, 76, format!("0.{}1", "0".repeat(75))),
        (i256::from_i128(-5), 2, "-0.05".to_string()),
        (i256::from_i128(-5), 1, "-0.5".to_string()),
        (i256::from_i128(-12345), 2, "-123.45".to_string()),
        (i256::ZERO, 10, "0.0000000000".to_string()),
        (i256::from_i128(12), -3, "12000".to_string()),
        (i256::from_i128(-7), -2, "-700".to_string()),
    ]
}

/// Decimal256 (DECIMAL(p > 38, s) in DataFusion) is mapped to NUMERIC and encoded
/// exactly. Before the fix the type mapping rejected it ("Unsupported Datatype
/// Decimal256(..)") while HTTP returned the value.
#[test]
fn decimal256_is_exact_on_scalar_and_list() {
    let mut problems = Vec::new();
    match into_pg_type(&DataType::Decimal256(76, 10)) {
        Ok(t) if t == Type::NUMERIC => {}
        other => problems.push(format!("into_pg_type(Decimal256) = {other:?}")),
    }
    let list_type = DataType::new_list(DataType::Decimal256(76, 10), true);
    match into_pg_type(&list_type) {
        Ok(t) if t == Type::NUMERIC_ARRAY => {}
        other => problems.push(format!("into_pg_type(List(Decimal256)) = {other:?}")),
    }
    let cases = i256_text_cases();
    for (v, s, want) in &cases {
        if *s < 0 {
            continue; // negative-scale lists: see decimal256_list_negative_scale_is_exact
        }
        let arr = dec256(vec![Some(*v)], 76, *s);
        let field = field_for(&arr);
        let t = text_of(&arr, 0, &field);
        if t != Enc::Value(want.clone().into_bytes()) {
            problems.push(format!("scalar text ({v}, {s}): want {want}, got {}", t.text()));
        }
        match binary_of(&arr, 0, &field) {
            Enc::Value(b) if decode_wire_numeric(&b) == Ok(binary_want(want)) => {}
            other => problems.push(format!("scalar binary ({v}, {s}): {other:?}")),
        }
        let list = list_of(dec256(vec![Some(*v), None], 76, *s), vec![0, 2], None);
        let lfield = field_for(&list);
        let lt = text_of(&list, 0, &lfield);
        if lt != Enc::Value(format!("{{{want},NULL}}").into_bytes()) {
            problems.push(format!("list text ({v}, {s}): got {}", lt.text()));
        }
    }
    assert_no_problems("decimal256", cases.len(), &problems);
}

/// The Decimal256 arm of `encode_list`, called directly with a NUMERIC[] field
/// (the type mapping used to reject Decimal256, so this arm was unreachable
/// before; it is reachable after the fix). The old arm placed the decimal point
/// in the `i256` string including its '-' sign ("0.-5" for -0.05) and sent the
/// string as binary NUMERIC.
#[test]
fn decimal256_list_arm_is_exact() {
    let mut problems = Vec::new();
    let cases = i256_text_cases();
    for (v, s, want) in &cases {
        if *s < 0 {
            continue;
        }
        for format in [FieldFormat::Text, FieldFormat::Binary] {
            let values: ArrayRef = dec256(vec![Some(*v)], 76, *s);
            let pg_field =
                FieldInfo::new("c".into(), None, None, Type::NUMERIC_ARRAY, format);
            let mut encoder = DataRowEncoder::new(Arc::new(vec![pg_field.clone()]));
            let got = match quietly(|| encode_list(&mut encoder, values, &pg_field)) {
                Ok(Ok(())) => single_field(&encoder.take_row().data),
                Ok(Err(e)) => Enc::Error(e.to_string()),
                Err(p) => Enc::Panic(p),
            };
            let ok = match (&format, &got) {
                (FieldFormat::Text, Enc::Value(b)) => *b == format!("{{{want}}}").into_bytes(),
                (FieldFormat::Binary, Enc::Value(b)) => matches!(
                    decode_wire_array(b),
                    Ok((1700, ref e)) if e.len() == 1
                        && e[0].as_deref().map(decode_wire_numeric) == Some(Ok(binary_want(want)))
                ),
                _ => false,
            };
            if !ok {
                problems.push(format!("{format:?} ({v}, {s}): want {want}, got {}", got.text()));
            }
        }
    }
    assert_no_problems("decimal256 list arm", cases.len(), &problems);
}

/// Negative-scale Decimal256 values through the server path. On the unpatched
/// crate the type mapping rejects Decimal256 before the list arm runs; that arm
/// computed `scale as u32` = 4294967293 and inserted that many '0' chars (~17 GB)
/// per element (list_encoder.rs:441-444 of 0.13.0), so this file never calls the
/// old arm directly with a negative scale.
#[test]
fn decimal256_list_negative_scale_is_exact() {
    let mut problems = Vec::new();
    for (v, s, want) in i256_text_cases() {
        if s >= 0 {
            continue;
        }
        let list = list_of(dec256(vec![Some(v), None], 76, s), vec![0, 2], None);
        let lfield = field_for(&list);
        let lt = text_of(&list, 0, &lfield);
        if lt != Enc::Value(format!("{{{want},NULL}}").into_bytes()) {
            problems.push(format!("list text ({v}, {s}): got {}", lt.text()));
        }
        let arr = dec256(vec![Some(v)], 76, s);
        let field = field_for(&arr);
        match binary_of(&arr, 0, &field) {
            Enc::Value(b) if decode_wire_numeric(&b) == Ok(binary_want(&want)) => {}
            other => problems.push(format!("scalar binary ({v}, {s}): {other:?}")),
        }
    }
    assert_no_problems("decimal256 negative scale", 2, &problems);
}

// ---------------------------------------------------------------------------
// structs
// ---------------------------------------------------------------------------

fn struct_of(name: &str, child: ArrayRef) -> ArrayRef {
    let fields = Fields::from(vec![Field::new(name, child.data_type().clone(), true)]);
    Arc::new(StructArray::try_new(fields, vec![child], None).unwrap())
}

/// A struct field that cannot be encoded is an error for that query, not a panic.
/// Before the fix `encode_struct`/`encode_structs` called `.unwrap()` on the field
/// result: any field error (Float16, FixedSizeBinary, a decimal rust_decimal could
/// not hold, an out-of-range Duration, ...) aborted the process.
#[test]
fn struct_field_error_is_an_error_not_a_panic() {
    let f16: ArrayRef = cast(&(Arc::new(Float64Array::from(vec![1.5])) as ArrayRef), &DataType::Float16).unwrap();
    let fsb: ArrayRef = Arc::new(FixedSizeBinaryArray::try_from_iter(vec![vec![1u8, 2u8]].into_iter()).unwrap());
    let dur: ArrayRef = Arc::new(DurationSecondArray::from(vec![Some(i64::MAX)]));
    let mut problems = Vec::new();
    for (label, child) in [("float16", f16), ("fixed_size_binary", fsb), ("duration_overflow", dur)] {
        let st = struct_of("a", child);
        let sfield = field_for(&st);
        let list = list_of(st.clone(), vec![0, 1], None);
        let lfield = field_for(&list);
        for (shape, arr, field) in [("struct", &st, &sfield), ("list of struct", &list, &lfield)] {
            for format in [FieldFormat::Text, FieldFormat::Binary] {
                match encode(arr, 0, field, format) {
                    Enc::Error(_) => {}
                    other => problems.push(format!("{label} {shape} {format:?}: want an error, got {}", other.text())),
                }
            }
        }
    }
    assert_no_problems("struct field errors", 12, &problems);
}

/// A struct holding a large decimal encodes exactly (text: a record literal;
/// binary: a record whose field decodes to the exact NUMERIC).
#[test]
fn struct_with_large_decimal_is_exact() {
    let st = struct_of("a", dec128(vec![Some(10i128.pow(29))], 38, 20));
    let sfield = field_for(&st);
    let want = "1000000000.00000000000000000000";
    let mut problems = Vec::new();
    let t = text_of(&st, 0, &sfield);
    if t != Enc::Value(format!("({want})").into_bytes()) {
        problems.push(format!("struct text: {}", t.text()));
    }
    match binary_of(&st, 0, &sfield) {
        Enc::Value(b) => {
            // int32 nfields, then per field: oid, int32 len, bytes
            let ok = b.len() > 12
                && i32::from_be_bytes(b[0..4].try_into().unwrap()) == 1
                && u32::from_be_bytes(b[4..8].try_into().unwrap()) == 1700
                && decode_wire_numeric(&b[12..]).as_deref() == Ok(want);
            if !ok {
                problems.push(format!("struct binary: {b:?}"));
            }
        }
        other => problems.push(format!("struct binary: {}", other.text())),
    }
    let list = list_of(st, vec![0, 1], None);
    let lfield = field_for(&list);
    let lt = text_of(&list, 0, &lfield);
    if lt != Enc::Value(format!("{{\"({want})\"}}").into_bytes()) {
        problems.push(format!("list of struct text: {}", lt.text()));
    }
    assert_no_problems("struct with large decimal", 3, &problems);
}

// ---------------------------------------------------------------------------
// list kinds
// ---------------------------------------------------------------------------

/// LargeList and FixedSizeList map to PostgreSQL arrays (`into_pg_type`) and now
/// encode exactly like the equivalent List. Before the fix `encode_value`
/// downcast every list kind to `ListArray` and unwrapped: process abort.
#[test]
fn large_list_and_fixed_size_list_encode_like_list() {
    let values: ArrayRef = Arc::new(Int64Array::from(vec![Some(1), Some(2), None, Some(4), Some(5), Some(6)]));
    let item = Arc::new(Field::new_list_field(DataType::Int64, true));
    let nulls = Some(NullBuffer::from(vec![true, false]));
    let list: ArrayRef = Arc::new(
        ListArray::try_new(item.clone(), OffsetBuffer::new(ScalarBuffer::from(vec![0i32, 3, 6])), values.clone(), nulls.clone()).unwrap(),
    );
    let large: ArrayRef = Arc::new(
        LargeListArray::try_new(item.clone(), OffsetBuffer::new(ScalarBuffer::from(vec![0i64, 3, 6])), values.clone(), nulls.clone()).unwrap(),
    );
    let fixed: ArrayRef = Arc::new(FixedSizeListArray::try_new(item, 3, values, nulls).unwrap());
    let mut problems = Vec::new();
    for row in 0..2 {
        for format in [FieldFormat::Text, FieldFormat::Binary] {
            let want = encode(&list, row, &field_for(&list), format);
            if row == 0 && format == FieldFormat::Text && want != Enc::Value(b"{1,2,NULL}".to_vec()) {
                problems.push(format!("List baseline: {}", want.text()));
            }
            if row == 1 && want != Enc::Null {
                problems.push(format!("List NULL row: {}", want.text()));
            }
            for (label, arr) in [("LargeList", &large), ("FixedSizeList", &fixed)] {
                let got = encode(arr, row, &field_for(arr), format);
                if got != want {
                    problems.push(format!("{label} row {row} {format:?}: want {}, got {}", want.text(), got.text()));
                }
            }
        }
    }
    assert_no_problems("list kinds", 8, &problems);
}

/// postgres-types' binary array encoder panics ("expected array type") when the
/// PostgreSQL type is not an array. `encode_list` now checks that precondition and
/// returns an error (a list value can only meet a non-array type when the logical
/// and physical schemas disagree).
#[test]
fn list_value_for_a_non_array_pg_type_is_an_error_not_a_panic() {
    let values: ArrayRef = Arc::new(Int64Array::from(vec![1, 2]));
    let pg_field = FieldInfo::new("c".into(), None, None, Type::INT8, FieldFormat::Binary);
    let mut encoder = DataRowEncoder::new(Arc::new(vec![pg_field.clone()]));
    let got = quietly(|| encode_list(&mut encoder, values, &pg_field).map_err(|e| e.to_string()));
    assert!(matches!(got, Ok(Err(_))), "want an error, got {got:?}");
}

// ---------------------------------------------------------------------------
// durations and intervals
// ---------------------------------------------------------------------------

/// A Duration whose microsecond count does not fit i64 is an error naming the type.
/// Before the fix `value * 1_000_000` overflowed: a panic in debug builds and a
/// silently wrapped interval in release builds (i64::MAX s → "-00:00:01").
#[test]
fn duration_beyond_interval_range_is_an_error_not_a_wrapped_value() {
    let s_max_ok = i64::MAX / 1_000_000; // 9223372036854 s
    let ms_max_ok = i64::MAX / 1_000;
    let cases: Vec<(ArrayRef, Option<&str>)> = vec![
        (Arc::new(DurationSecondArray::from(vec![i64::MAX])), None),
        (Arc::new(DurationSecondArray::from(vec![i64::MIN])), None),
        (Arc::new(DurationSecondArray::from(vec![s_max_ok + 1])), None),
        (Arc::new(DurationSecondArray::from(vec![-s_max_ok - 1])), None),
        (Arc::new(DurationSecondArray::from(vec![s_max_ok])), Some("2562047788:00:54")),
        (Arc::new(DurationSecondArray::from(vec![-s_max_ok])), Some("-2562047788:00:54")),
        (Arc::new(DurationMillisecondArray::from(vec![i64::MAX])), None),
        (Arc::new(DurationMillisecondArray::from(vec![i64::MIN])), None),
        (Arc::new(DurationMillisecondArray::from(vec![ms_max_ok])), Some("2562047788:00:54.775000")),
        (Arc::new(DurationMicrosecondArray::from(vec![i64::MAX])), Some("2562047788:00:54.775807")),
        (Arc::new(DurationNanosecondArray::from(vec![i64::MIN])), Some("-2562047:47:16.854775")),
        (Arc::new(DurationSecondArray::from(vec![90061])), Some("25:01:01")),
    ];
    let mut problems = Vec::new();
    for (arr, want) in &cases {
        let field = field_for(arr);
        let list = list_of(arr.clone(), vec![0, 1], None);
        let lfield = field_for(&list);
        let scalar = text_of(arr, 0, &field);
        let listed = text_of(&list, 0, &lfield);
        let scalar_b = binary_of(arr, 0, &field);
        match want {
            Some(w) => {
                if scalar != Enc::Value(w.as_bytes().to_vec()) {
                    problems.push(format!("{:?} {}: want {w}, got {}", arr.data_type(), arr.as_ref().len(), scalar.text()));
                }
                if listed != Enc::Value(format!("{{\"{w}\"}}").into_bytes()) && listed != Enc::Value(format!("{{{w}}}").into_bytes()) {
                    problems.push(format!("list of {:?}: want {{{w}}}, got {}", arr.data_type(), listed.text()));
                }
                if !matches!(scalar_b, Enc::Value(_)) {
                    problems.push(format!("{:?} binary: {}", arr.data_type(), scalar_b.text()));
                }
            }
            None => {
                for (label, got) in [("scalar", &scalar), ("list", &listed), ("scalar binary", &scalar_b)] {
                    if !matches!(got, Enc::Error(_)) {
                        problems.push(format!("{label} {:?}: want an error, got {}", arr.data_type(), got.text()));
                    }
                }
            }
        }
    }
    assert_no_problems("durations", cases.len(), &problems);
}

/// A NULL interval is NULL. Before the fix the three Interval arms never checked
/// the validity bitmap and sent the zero value of the NULL slot ("00:00:00").
#[test]
fn null_interval_is_encoded_as_null() {
    let cases: Vec<(ArrayRef, &str)> = vec![
        (Arc::new(IntervalYearMonthArray::from(vec![None, Some(14)])), "1 year 2 mons"),
        (
            Arc::new(IntervalDayTimeArray::from(vec![None, Some(IntervalDayTime::new(1, 500))])),
            "1 day 00:00:00.500000",
        ),
        (
            Arc::new(IntervalMonthDayNanoArray::from(vec![None, Some(IntervalMonthDayNano::new(1, 2, 3_000))])),
            "1 mon 2 days 00:00:00.000003",
        ),
    ];
    let mut problems = Vec::new();
    for (arr, want) in &cases {
        let field = field_for(arr);
        for format in [FieldFormat::Text, FieldFormat::Binary] {
            let null = encode(arr, 0, &field, format);
            if null != Enc::Null {
                problems.push(format!("{:?} {format:?} NULL row: got {}", arr.data_type(), null.text()));
            }
        }
        let v = text_of(arr, 1, &field);
        if v != Enc::Value(want.as_bytes().to_vec()) {
            problems.push(format!("{:?} value row: want {want}, got {}", arr.data_type(), v.text()));
        }
    }
    assert_no_problems("null intervals", cases.len(), &problems);
}

// ---------------------------------------------------------------------------
// bind parameters (datatypes/df.rs)
// ---------------------------------------------------------------------------

fn param(ty: Type, format: i16, value: Option<Vec<u8>>) -> Result<ScalarValue, String> {
    let bind = Bind::new(None, None, vec![format], vec![value.map(Bytes::from)], vec![]);
    let stmt = StoredStatement::new("s".to_string(), "statement", vec![Some(ty)]);
    let portal = Portal::try_new(&bind, Arc::new(stmt)).map_err(|e| format!("portal: {e}"))?;
    match quietly(|| deserialize_parameters(&portal, &[None])) {
        Ok(Ok(ParamValues::List(list))) => Ok(list[0].value().clone()),
        Ok(Ok(other)) => Err(format!("unexpected {other:?}")),
        Ok(Err(e)) => Err(format!("ERROR({e})")),
        Err(p) => Err(format!("PANIC({p})")),
    }
}

/// Binary NUMERIC (numeric_send) of a decimal digit string, built independently:
/// split the digits into base-10000 groups around the decimal point.
fn wire_numeric(text: &str) -> Vec<u8> {
    let (negative, body) = match text.strip_prefix('-') {
        Some(b) => (true, b),
        None => (false, text),
    };
    let (int_part, frac_part) = body.split_once('.').unwrap_or((body, ""));
    let dscale = frac_part.len();
    let int_part = int_part.trim_start_matches('0');
    let int_padded = format!("{}{int_part}", "0".repeat((4 - int_part.len() % 4) % 4));
    let frac_padded = format!("{frac_part}{}", "0".repeat((4 - frac_part.len() % 4) % 4));
    let mut groups: Vec<u16> = int_padded
        .as_bytes()
        .chunks(4)
        .chain(frac_padded.as_bytes().chunks(4))
        .map(|c| std::str::from_utf8(c).unwrap().parse().unwrap())
        .collect();
    let mut weight = (int_padded.len() / 4) as i16 - 1;
    while groups.first() == Some(&0) {
        groups.remove(0);
        weight -= 1;
    }
    while groups.last() == Some(&0) {
        groups.pop();
    }
    if groups.is_empty() {
        weight = 0;
    }
    let mut out = BytesMut::new();
    out.put_i16(groups.len() as i16);
    out.put_i16(weight);
    out.put_u16(if negative && !groups.is_empty() { 0x4000 } else { 0 });
    out.put_u16(dscale as u16);
    for g in groups {
        out.put_u16(g);
    }
    out.to_vec()
}

fn numeric_header(ndigits: i16, weight: i16, sign: u16, dscale: u16, digits: &[u16]) -> Vec<u8> {
    let mut out = BytesMut::new();
    out.put_i16(ndigits);
    out.put_i16(weight);
    out.put_u16(sign);
    out.put_u16(dscale);
    for d in digits {
        out.put_u16(*d);
    }
    out.to_vec()
}

/// NUMERIC bind parameters keep their exact value. Before the fix the decoder
/// used `Decimal::to_i128()`, which truncates the fraction (123.45 → 1.23), and the
/// binary path went through rust_decimal's decoder, which panics on large sparse
/// values (1e32: "Number exceeds maximum value that can be represented").
#[test]
fn numeric_parameters_are_exact() {
    let dec = |m: i128, p: u8, s: i8| Ok(ScalarValue::Decimal128(Some(m), p, s));
    let t = FORMAT_CODE_TEXT;
    let b = FORMAT_CODE_BINARY;
    // (label, parameter format code, raw value, expected decoded parameter)
    type Case<'a> = (&'a str, i16, Vec<u8>, Result<ScalarValue, String>);
    let cases: Vec<Case> = vec![
        ("text 42", t, b"42".to_vec(), dec(42, 2, 0)),
        ("text -7", t, b"-7".to_vec(), dec(-7, 1, 0)),
        ("text 123.45", t, b"123.45".to_vec(), dec(12345, 5, 2)),
        ("text -0.05", t, b"-0.05".to_vec(), dec(-5, 2, 2)),
        ("text 1.50", t, b"1.50".to_vec(), dec(150, 3, 2)),
        ("binary 123.45", b, wire_numeric("123.45"), dec(12345, 5, 2)),
        ("binary -0.05", b, wire_numeric("-0.05"), dec(-5, 2, 2)),
        ("binary 0", b, wire_numeric("0"), dec(0, 1, 0)),
        ("binary 1e32", b, numeric_header(1, 8, 0, 0, &[1]), dec(10i128.pow(32), 33, 0)),
        ("binary 10^38-1", b, wire_numeric(&"9".repeat(38)), dec(10i128.pow(38) - 1, 38, 0)),
        (
            "binary 38 digits at scale 20",
            b,
            wire_numeric("123456789012345678.90123456789012345678"),
            dec(12345678901234567890123456789012345678, 38, 20),
        ),
        ("binary 792281626 at dscale 20", b, wire_numeric("792281626.00000000000000000000"), dec(792281626 * 10i128.pow(20), 29, 20)),
    ];
    let mut problems = Vec::new();
    for (label, format, raw, want) in &cases {
        let got = param(Type::NUMERIC, *format, Some(raw.clone()));
        if &got != want {
            problems.push(format!("{label}: want {want:?}, got {got:?}"));
        }
    }
    // NULL is unchanged
    let null = param(Type::NUMERIC, b, None);
    if null != Ok(ScalarValue::Decimal128(None, 0, 0)) {
        problems.push(format!("NULL: got {null:?}"));
    }
    // out of range / not representable: an error, never a panic or a changed value
    for (label, raw) in [
        ("1e38 (39 digits)", numeric_header(1, 9, 0, 0, &[100])),
        ("1e100", numeric_header(1, 25, 0, 0, &[1])),
        ("NaN", numeric_header(0, 0, 0xC000, 0, &[])),
        ("Infinity", numeric_header(0, 0, 0xD000, 0, &[])),
        ("-Infinity", numeric_header(0, 0, 0xF000, 0, &[])),
        ("39 fraction digits", wire_numeric(&format!("0.{}1", "0".repeat(38)))),
        // 39 digits that still fit an i128 (1e37 scale 1 ≈ 1.0e38 < 1.7e38)
        ("38 integer digits and a fraction digit", wire_numeric(&format!("1{}.5", "0".repeat(37)))),
    ] {
        match param(Type::NUMERIC, b, Some(raw)) {
            Err(e) if e.starts_with("ERROR") => {}
            other => problems.push(format!("{label}: want an error, got {other:?}")),
        }
    }
    assert_no_problems("numeric parameters", cases.len() + 8, &problems);
}

/// Random exact values: independent binary encoding in, the same (mantissa,
/// scale) out.
#[test]
fn numeric_parameter_binary_round_trip_property() {
    let mut rng = Rng(0x5eed_0003);
    let mut problems = Vec::new();
    let cases = 5000;
    for _ in 0..cases {
        let scale = rng.below(39) as i8;
        let m = rng.i128_digits(38);
        let text = reference_decimal_text(m, scale);
        let digits = m.unsigned_abs().checked_ilog10().map_or(1, |l| l + 1) as u8;
        let want = Ok(ScalarValue::Decimal128(Some(m), digits.max(scale as u8).max(1), scale));
        let got = param(Type::NUMERIC, FORMAT_CODE_BINARY, Some(wire_numeric(&text)));
        if got != want {
            problems.push(format!("{text}: want {want:?}, got {got:?}"));
        }
    }
    assert_no_problems("numeric parameter round trip", cases, &problems);
}

/// Arbitrary bytes as a binary NUMERIC parameter: never a panic.
#[test]
fn numeric_parameter_decoding_never_panics() {
    let mut rng = Rng(0x5eed_0004);
    let weights = [i16::MIN, -10000, -100, -10, -1, 0, 1, 7, 8, 9, 10, 100, 10000, i16::MAX];
    let ndigits = [-1i16, 0, 1, 2, 3, 10];
    let signs = [0u16, 0x4000, 0xC000, 0xD000, 0xF000, 0x1234];
    let dscales = [0u16, 1, 2, 20, 38, 39, 100, 0x3FFF, 0x4000, u16::MAX];
    let mut inputs: Vec<Vec<u8>> = (0..12).map(|n| vec![0u8; n]).collect();
    for &w in &weights {
        for &n in &ndigits {
            for &sg in &signs {
                for &ds in &dscales {
                    let count = n.max(0) as usize;
                    let digits: Vec<u16> = (0..count)
                        .map(|_| match rng.below(4) {
                            0 => 0,
                            1 => 9999,
                            2 => 10000 + rng.below(55535) as u16,
                            _ => rng.below(10000) as u16,
                        })
                        .collect();
                    inputs.push(numeric_header(n, w, sg, ds, &digits));
                }
            }
        }
    }
    for _ in 0..5000 {
        let len = rng.below(40) as usize;
        inputs.push((0..len).map(|_| rng.next() as u8).collect());
    }
    let mut panics = Vec::new();
    for raw in &inputs {
        if let Err(p) = param(Type::NUMERIC, FORMAT_CODE_BINARY, Some(raw.clone())) {
            if p.starts_with("PANIC") {
                panics.push(format!("{raw:02x?}: {p}"));
            }
        }
    }
    assert_no_panics("numeric parameter panics", inputs.len(), &panics);
}

/// INTERVAL bind parameters: a short binary value is an error (pg_interval_2 reads
/// it with bytes::Buf::get_*, which panics), and microseconds whose nanosecond
/// count overflows i64 are an error (was `* 1_000i64`: panic in debug builds,
/// wrapped value in release builds). Valid values are unchanged.
#[test]
fn interval_parameters_are_checked() {
    let interval = |us: i64, days: i32, months: i32| {
        let mut out = BytesMut::new();
        out.put_i64(us);
        out.put_i32(days);
        out.put_i32(months);
        out.to_vec()
    };
    let array_of = |elems: &[Option<Vec<u8>>]| {
        let mut out = BytesMut::new();
        out.put_i32(1);
        out.put_i32(elems.iter().any(|e| e.is_none()) as i32);
        out.put_u32(1186);
        out.put_i32(elems.len() as i32);
        out.put_i32(1);
        for e in elems {
            match e {
                None => out.put_i32(-1),
                Some(v) => {
                    out.put_i32(v.len() as i32);
                    out.put_slice(v);
                }
            }
        }
        out.to_vec()
    };
    let mut problems = Vec::new();
    // valid values (characterisation: same before and after)
    let ok = param(Type::INTERVAL, FORMAT_CODE_BINARY, Some(interval(1_500_000, 2, 3)));
    if ok != Ok(ScalarValue::new_interval_mdn(3, 2, 1_500_000_000)) {
        problems.push(format!("binary 3 mons 2 days 1.5 s: {ok:?}"));
    }
    let text = param(Type::INTERVAL, FORMAT_CODE_TEXT, Some(b"1 day 00:00:01".to_vec()));
    if text != Ok(ScalarValue::new_interval_mdn(0, 1, 1_000_000_000)) {
        problems.push(format!("text 1 day 1 s: {text:?}"));
    }
    let edge = i64::MAX / 1_000;
    let e = param(Type::INTERVAL, FORMAT_CODE_BINARY, Some(interval(edge, 0, 0)));
    if e != Ok(ScalarValue::new_interval_mdn(0, 0, edge * 1_000)) {
        problems.push(format!("binary largest representable: {e:?}"));
    }
    // errors, never panics
    for (label, ty, raw) in [
        ("binary 15 bytes", Type::INTERVAL, vec![0u8; 15]),
        ("binary 0 bytes", Type::INTERVAL, vec![]),
        ("binary us = i64::MAX", Type::INTERVAL, interval(i64::MAX, 0, 0)),
        ("binary us = i64::MIN", Type::INTERVAL, interval(i64::MIN, 0, 0)),
        ("binary us = MAX/1000 + 1", Type::INTERVAL, interval(edge + 1, 0, 0)),
        ("array with an 8-byte element", Type::INTERVAL_ARRAY, array_of(&[Some(vec![0u8; 8])])),
        ("array with us = i64::MAX", Type::INTERVAL_ARRAY, array_of(&[Some(interval(i64::MAX, 0, 0)), None])),
    ] {
        match param(ty, FORMAT_CODE_BINARY, Some(raw)) {
            Err(e) if e.starts_with("ERROR") => {}
            other => problems.push(format!("{label}: want an error, got {other:?}")),
        }
    }
    let arr = param(Type::INTERVAL_ARRAY, FORMAT_CODE_BINARY, Some(array_of(&[Some(interval(1_000, 1, 0)), None])));
    let want_arr = ScalarValue::List(ScalarValue::new_list_nullable(
        &[ScalarValue::new_interval_mdn(0, 1, 1_000_000), ScalarValue::IntervalMonthDayNano(None)],
        &DataType::Interval(IntervalUnit::MonthDayNano),
    ));
    if arr != Ok(want_arr) {
        problems.push(format!("valid interval array: {arr:?}"));
    }
    assert_no_problems("interval parameters", 11, &problems);
}

/// Text-format parameters of every type `deserialize_parameters` decodes, fed
/// with generated malformed text: never a panic.
#[test]
fn text_parameter_decoding_never_panics() {
    let mut rng = Rng(0x5eed_0005);
    let alphabet: Vec<char> = "0123456789.,+-eE :TZ{}\"\\ NaIfnityaryouhmsdgPYMDHS@ago_ıé日😀".chars().collect();
    let seeds = [
        "1 day 02:03:04.5", "-1 year -2 mons +3 days -04:05:06", "@ 1 day ago", "P1Y2M3DT4H5M6S",
        "12.5", "-0.000001", "1e5", "NaN", "2024-11-24 11:00:00.123456+08:00", "{1,NULL,3}",
        "{\"a\",\"b\\\"c\"}", "11:00:00.123456", "\\x00ff", "true",
    ];
    let types = [
        Type::NUMERIC, Type::INTERVAL, Type::TIMESTAMP, Type::TIMESTAMPTZ, Type::DATE, Type::TIME,
        Type::BOOL, Type::INT2, Type::INT4, Type::INT8, Type::FLOAT4, Type::FLOAT8, Type::BYTEA,
        Type::TEXT, Type::INT4_ARRAY, Type::FLOAT8_ARRAY, Type::TEXT_ARRAY, Type::BOOL_ARRAY,
        Type::INTERVAL_ARRAY,
    ];
    let mut inputs: Vec<String> = seeds.iter().map(|s| s.to_string()).collect();
    for seed in seeds {
        let chars: Vec<char> = seed.chars().collect();
        for cut in 0..=chars.len() {
            inputs.push(chars[..cut].iter().collect());
            inputs.push(chars[cut..].iter().collect());
            for ins in ["ı", "日", "😀", "-", "99999999999999999999", "."] {
                let mut v: String = chars[..cut].iter().collect();
                v.push_str(ins);
                v.extend(chars[cut..].iter());
                inputs.push(v);
            }
        }
    }
    for _ in 0..3000 {
        let len = rng.below(24) as usize;
        inputs.push((0..len).map(|_| alphabet[rng.below(alphabet.len() as u64) as usize]).collect());
    }
    let mut panics = Vec::new();
    for ty in &types {
        for input in &inputs {
            if let Err(p) = param(ty.clone(), FORMAT_CODE_TEXT, Some(input.as_bytes().to_vec())) {
                if p.starts_with("PANIC") {
                    panics.push(format!("{ty} {input:?}: {p}"));
                }
            }
        }
    }
    assert_no_panics("text parameter panics", inputs.len() * types.len(), &panics);
}

// ---------------------------------------------------------------------------
// characterisation of the other encodings touched by the patch
// ---------------------------------------------------------------------------

/// Text encodings that must not change (passes before AND after the fix).
#[test]
fn characterisation_text_encodings_unchanged() {
    let ts = 1_700_000_000i64; // 2023-11-14 22:13:20 UTC
    let cases: Vec<(ArrayRef, &str)> = vec![
        (Arc::new(BooleanArray::from(vec![true])), "t"),
        (Arc::new(Int8Array::from(vec![-8])), "-8"),
        (Arc::new(UInt64Array::from(vec![u64::MAX])), "18446744073709551615"),
        (Arc::new(Float64Array::from(vec![1.5])), "1.5"),
        (Arc::new(StringArray::from(vec!["ığdır"])), "ığdır"),
        (Arc::new(BinaryArray::from(vec![&b"\x00\xff"[..]])), "\\x00ff"),
        (Arc::new(Date32Array::from(vec![19675])), "2023-11-14"),
        (Arc::new(Time64MicrosecondArray::from(vec![3_723_000_001])), "01:02:03.000001"),
        (Arc::new(TimestampSecondArray::from(vec![ts])), "2023-11-14 22:13:20.000000"),
        (Arc::new(TimestampMicrosecondArray::from(vec![ts * 1_000_000]).with_timezone("+03:00")), "2023-11-15 01:13:20.000000+03"),
        (Arc::new(TimestampNanosecondArray::from(vec![ts * 1_000_000_000]).with_timezone("Europe/Istanbul")), "2023-11-15 01:13:20.000000+03"),
        (Arc::new(IntervalMonthDayNanoArray::from(vec![IntervalMonthDayNano::new(14, 3, 3_723_000_000_000)])), "1 year 2 mons 3 days 01:02:03"),
        (Arc::new(IntervalYearMonthArray::from(vec![-25])), "-2 years -1 mons"),
        (Arc::new(DurationMillisecondArray::from(vec![-1_500])), "-00:00:01.500000"),
        (Arc::new(DurationNanosecondArray::from(vec![3_000_001_999])), "00:00:03.000001"),
        (list_of(Arc::new(Int32Array::from(vec![Some(1), None])), vec![0, 2], None), "{1,NULL}"),
        (list_of(Arc::new(StringArray::from(vec!["a b", "c"])), vec![0, 2], None), "{\"a b\",c}"),
        (list_of(Arc::new(DurationSecondArray::from(vec![60])), vec![0, 1], None), "{00:01:00}"),
        (list_of(Arc::new(IntervalYearMonthArray::from(vec![Some(1), None])), vec![0, 2], None), "{1 mon,NULL}"),
        (struct_of("a", Arc::new(Int32Array::from(vec![7]))), "(7)"),
        (struct_of("a", Arc::new(StringArray::from(vec!["x y"]))), "(\"x y\")"),
        (
            Arc::new(DictionaryArray::<Int8Type>::try_new(Int8Array::from(vec![0]), Arc::new(StringArray::from(vec!["d"]))).unwrap()),
            "d",
        ),
    ];
    let mut problems = Vec::new();
    for (arr, want) in &cases {
        let got = text_of(arr, 0, &field_for(arr));
        if got != Enc::Value(want.as_bytes().to_vec()) {
            problems.push(format!("{:?}: want {want}, got {}", arr.data_type(), got.text()));
        }
    }
    assert_no_problems("text characterisation", cases.len(), &problems);
}

// ---------------------------------------------------------------------------
// Bind format-code counts (datatypes.rs `too_few_format_codes`, datatypes/df.rs)
// ---------------------------------------------------------------------------
//
// A Bind message may carry 0, 1 or one format code per column/parameter. pgwire builds
// `Format::Individual` for every other count and `Format::format_for(idx)` indexes it
// without a bounds check, so too few codes aborted the whole process on the first
// missing index. PostgreSQL answers SQLSTATE 08P01 (protocol_violation).

fn is_protocol_violation<T: std::fmt::Debug>(r: Result<pgwire::error::PgWireResult<T>, String>) -> bool {
    matches!(r, Ok(Err(pgwire::error::PgWireError::UserError(info))) if info.code == "08P01")
}

#[test]
fn bind_with_too_few_result_format_codes_is_a_protocol_error_not_a_panic() {
    use crate::datatypes::arrow_schema_to_pg_fields;
    use pgwire::api::portal::Format;
    let schema = Schema::new(vec![
        Field::new("a", DataType::Int64, true),
        Field::new("b", DataType::Int64, true),
        Field::new("c", DataType::Int64, true),
    ]);
    let run = |format: Format| quietly(|| arrow_schema_to_pg_fields(&schema, &format, None));

    // too few codes: ERROR 08P01, never a panic
    for codes in [vec![0_i16, 0], vec![1, 0], vec![0, 1]] {
        let r = run(Format::Individual(codes.clone()));
        assert!(is_protocol_violation(r), "result format codes {codes:?} for 3 columns must be 08P01");
    }
    // exact, unified and extra codes keep working (extra codes were ignored before, and still are)
    for format in [
        Format::UnifiedText,
        Format::UnifiedBinary,
        Format::Individual(vec![0, 0, 0]),
        Format::Individual(vec![1, 1, 1]),
        Format::Individual(vec![0, 0, 0, 0]),
    ] {
        let label = format!("{format:?}");
        assert!(matches!(run(format), Ok(Ok(fields)) if fields.len() == 3), "{label} must work for 3 columns");
    }
}

#[test]
fn bind_with_too_few_parameter_format_codes_is_a_protocol_error_not_a_panic() {
    let portal_with = |codes: Vec<i16>| {
        let values = vec![Some(Bytes::from("1")), Some(Bytes::from("2")), Some(Bytes::from("3"))];
        let bind = Bind::new(None, None, codes, values, vec![]);
        let stmt = StoredStatement::new("s".to_string(), "statement", vec![Some(Type::INT4), Some(Type::INT4), Some(Type::INT4)]);
        Portal::try_new(&bind, Arc::new(stmt)).expect("portal")
    };
    // 2 parameter format codes for 3 parameters: ERROR 08P01, never a panic
    let portal = portal_with(vec![0, 0]);
    assert!(is_protocol_violation(quietly(|| deserialize_parameters(&portal, &[None, None, None]))));
    // control: no codes, one code for all, and one code per parameter still decode
    for codes in [vec![], vec![0_i16], vec![0, 0, 0]] {
        let portal = portal_with(codes.clone());
        assert!(
            matches!(quietly(|| deserialize_parameters(&portal, &[None, None, None])), Ok(Ok(_))),
            "parameter format codes {codes:?} must decode"
        );
    }
}
