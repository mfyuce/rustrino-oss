//! PostgreSQL binary `NUMERIC` → Arrow `Decimal128`, without `rust_decimal`
//! (Rustrino patch, see `RUSTRINO_PATCH.md` Patch 7).
//!
//! The old decoder went through `rust_decimal::Decimal::from_sql`, which
//! (a) panics for large sparse values such as `1e32` (`from_i128_with_scale`
//! inside `checked_from_postgres`; with `panic = "abort"` that killed the
//! whole process), and (b) can only hold 28 digits, so `rescale(20)` silently
//! kept a smaller scale while the mantissa was still labelled with the
//! column's Arrow scale: `792281626` came back as `79228162.6`, `1e19` as
//! `1e8`.
//!
//! Here the wire format (`numeric_send`) is parsed directly and converted
//! with checked `i128` arithmetic into the column's `Decimal128(precision,
//! scale)`:
//!
//! * the value is exact whenever it fits;
//! * extra fractional digits are rounded **half away from zero** (what
//!   PostgreSQL's own `numeric` rounding does), e.g. `1e-24` in a
//!   `Decimal128(38, 20)` column is `0.00000000000000000000`;
//! * a value that needs more than `precision` digits at that scale, `NaN`,
//!   `±Infinity` and malformed bytes are an **error** for the query, never a
//!   panic and never a value of a different magnitude.

use std::fmt;

use arrow::array::{Decimal128Builder, ListBuilder};
use arrow::datatypes::{DECIMAL128_MAX_PRECISION, DECIMAL128_MAX_SCALE};
use tokio_postgres::types::{FromSql, Type};

// Sign word of the binary format (PostgreSQL `numeric.c`).
const NUMERIC_POS: u16 = 0x0000;
const NUMERIC_NEG: u16 = 0x4000;
const NUMERIC_NAN: u16 = 0xC000;
const NUMERIC_PINF: u16 = 0xD000;
const NUMERIC_NINF: u16 = 0xF000;
/// `NUMERIC_DSCALE_MASK`: the largest display scale `numeric_recv` accepts.
const NUMERIC_DSCALE_MAX: u16 = 0x3FFF;
/// Digits are base 10000.
const NBASE: u16 = 10_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NumericSign {
    Positive,
    Negative,
    NaN,
    PositiveInfinity,
    NegativeInfinity,
}

/// One PostgreSQL `NUMERIC` value in binary wire form: `int16 ndigits`,
/// `int16 weight`, `uint16 sign`, `uint16 dscale`, then `ndigits` base-10000
/// digits (most significant first). The value is
/// `Σ digits[i] · 10000^(weight − i)`, truncated to `dscale` decimal places.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PgNumeric {
    sign: NumericSign,
    weight: i16,
    dscale: u16,
    digits: Vec<u16>,
}

/// Why a `NUMERIC` value could not become a `Decimal128` value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NumericError {
    /// The bytes are not a binary `numeric` value.
    Malformed(String),
    /// `NaN`, `Infinity` or `-Infinity`: `Decimal128` has no such values.
    NotFinite {
        value: &'static str,
        precision: u8,
        scale: i8,
    },
    /// At `scale` (after rounding) the value needs more than `precision` digits.
    OutOfRange {
        precision: u8,
        scale: i8,
        integer_digits: u32,
    },
    /// The requested type is not a valid Arrow `Decimal128`.
    InvalidTarget { precision: u8, scale: i8 },
}

impl fmt::Display for NumericError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Malformed(reason) => write!(f, "malformed binary NUMERIC value: {reason}"),
            Self::NotFinite {
                value,
                precision,
                scale,
            } => write!(
                f,
                "{value} cannot be represented as Decimal128({precision}, {scale})"
            ),
            Self::OutOfRange {
                precision,
                scale,
                integer_digits,
            } => {
                let room = i32::from(*precision) - i32::from(*scale);
                write!(f, "value out of range for Decimal128({precision}, {scale}): ")?;
                if i64::from(*integer_digits) > i64::from(room) {
                    write!(
                        f,
                        "it has {integer_digits} integer digit(s), at most {room} fit"
                    )
                } else {
                    write!(
                        f,
                        "rounding it to {scale} decimal place(s) needs more than {precision} digit(s)"
                    )
                }
            }
            Self::InvalidTarget { precision, scale } => write!(
                f,
                "Decimal128({precision}, {scale}) is not a valid Arrow decimal type"
            ),
        }
    }
}

impl std::error::Error for NumericError {}

/// Checks that `Decimal128(precision, scale)` is a type Arrow accepts.
pub(crate) fn validate_decimal128_target(precision: u8, scale: i8) -> Result<(), NumericError> {
    let valid = (1..=DECIMAL128_MAX_PRECISION).contains(&precision)
        && scale <= DECIMAL128_MAX_SCALE
        && (scale <= 0 || scale.unsigned_abs() <= precision);
    if valid {
        Ok(())
    } else {
        Err(NumericError::InvalidTarget { precision, scale })
    }
}

impl PgNumeric {
    /// Parses the binary wire format. Every malformed input is an error.
    pub(crate) fn from_wire(raw: &[u8]) -> Result<Self, NumericError> {
        let Some((header, payload)) = raw.split_first_chunk::<8>() else {
            return Err(NumericError::Malformed(format!(
                "{} byte(s), shorter than the 8-byte header",
                raw.len()
            )));
        };
        let [n0, n1, w0, w1, s0, s1, d0, d1] = *header;
        let ndigits = usize::from(u16::from_be_bytes([n0, n1]));
        let weight = i16::from_be_bytes([w0, w1]);
        let sign = match u16::from_be_bytes([s0, s1]) {
            NUMERIC_POS => NumericSign::Positive,
            NUMERIC_NEG => NumericSign::Negative,
            NUMERIC_NAN => NumericSign::NaN,
            NUMERIC_PINF => NumericSign::PositiveInfinity,
            NUMERIC_NINF => NumericSign::NegativeInfinity,
            other => {
                return Err(NumericError::Malformed(format!(
                    "invalid sign word 0x{other:04X}"
                )))
            }
        };
        let dscale = u16::from_be_bytes([d0, d1]);
        if dscale > NUMERIC_DSCALE_MAX {
            return Err(NumericError::Malformed(format!(
                "invalid display scale {dscale}"
            )));
        }
        if payload.len() != ndigits * 2 {
            return Err(NumericError::Malformed(format!(
                "header announces {ndigits} digit(s) but {} payload byte(s) follow",
                payload.len()
            )));
        }
        let mut digits = Vec::with_capacity(ndigits);
        for pair in payload.chunks_exact(2) {
            let bytes: [u8; 2] = pair
                .try_into()
                .map_err(|_| NumericError::Malformed("odd digit payload".to_string()))?;
            let digit = u16::from_be_bytes(bytes);
            if digit >= NBASE {
                return Err(NumericError::Malformed(format!(
                    "digit {digit} is not below {NBASE}"
                )));
            }
            digits.push(digit);
        }
        Ok(Self {
            sign,
            weight,
            dscale,
            digits,
        })
    }

    /// Number of decimal digits before the decimal point (0 for |v| < 1).
    fn integer_digits(&self) -> u32 {
        let Some((index, &first)) = self.digits.iter().enumerate().find(|(_, &d)| d != 0) else {
            return 0;
        };
        let Ok(index) = i32::try_from(index) else {
            return 0;
        };
        let Ok(group_exp) = u32::try_from(i32::from(self.weight) - index) else {
            return 0; // the first non-zero digit is after the decimal point
        };
        let in_group = match first {
            1000.. => 4,
            100.. => 3,
            10.. => 2,
            _ => 1,
        };
        group_exp * 4 + in_group
    }

    /// The value as the `i128` mantissa of a `Decimal128(precision, scale)`
    /// (value = mantissa · 10^-scale): exact when it fits, rounded half away
    /// from zero beyond `scale`, an error when it does not fit `precision`
    /// digits or is not finite.
    pub(crate) fn to_decimal128(&self, precision: u8, scale: i8) -> Result<i128, NumericError> {
        validate_decimal128_target(precision, scale)?;
        let negative = match self.sign {
            NumericSign::Positive => false,
            NumericSign::Negative => true,
            NumericSign::NaN => {
                return Err(NumericError::NotFinite {
                    value: "NaN",
                    precision,
                    scale,
                })
            }
            NumericSign::PositiveInfinity => {
                return Err(NumericError::NotFinite {
                    value: "Infinity",
                    precision,
                    scale,
                })
            }
            NumericSign::NegativeInfinity => {
                return Err(NumericError::NotFinite {
                    value: "-Infinity",
                    precision,
                    scale,
                })
            }
        };
        let out_of_range = || NumericError::OutOfRange {
            precision,
            scale,
            integer_digits: self.integer_digits(),
        };

        // Decimal exponents: `target` is the place of the last digit
        // Decimal128 keeps, `lowest` the last place that belongs to the
        // value (`numeric_recv` truncates digits past `dscale`).
        let target = -i32::from(scale);
        let lowest = -i32::from(self.dscale);
        let mut magnitude: i128 = 0;
        let mut last_kept: Option<i32> = None;
        let mut round_up = false;
        'digits: for (index, &group) in self.digits.iter().enumerate() {
            let index = i32::try_from(index).map_err(|_| out_of_range())?;
            let group_exp = i32::from(self.weight) - index;
            for (place, offset) in [(1000_u16, 3_i32), (100, 2), (10, 1), (1, 0)] {
                let exp = 4 * group_exp + offset;
                if exp < lowest {
                    break 'digits;
                }
                let digit = (group / place) % 10;
                if exp >= target {
                    magnitude = magnitude
                        .checked_mul(10)
                        .and_then(|m| m.checked_add(i128::from(digit)))
                        .ok_or_else(out_of_range)?;
                    last_kept = Some(exp);
                } else {
                    // First digit past the kept places: it decides the
                    // rounding, but only if it sits directly below the last
                    // kept place (otherwise that place is an implicit 0).
                    round_up = exp == target - 1 && digit >= 5;
                    break 'digits;
                }
            }
        }
        if let Some(exp) = last_kept {
            // The kept digits end at 10^exp; Decimal128 counts 10^target units.
            let shift = u32::try_from(exp - target).map_err(|_| out_of_range())?;
            if magnitude != 0 && shift > 0 {
                let factor = 10_i128.checked_pow(shift).ok_or_else(out_of_range)?;
                magnitude = magnitude.checked_mul(factor).ok_or_else(out_of_range)?;
            }
        }
        if round_up {
            magnitude = magnitude.checked_add(1).ok_or_else(out_of_range)?;
        }
        let limit = 10_i128
            .checked_pow(u32::from(precision))
            .ok_or_else(out_of_range)?;
        if magnitude >= limit {
            return Err(out_of_range());
        }
        Ok(if negative { -magnitude } else { magnitude })
    }
}

impl<'a> FromSql<'a> for PgNumeric {
    fn from_sql(
        _ty: &Type,
        raw: &'a [u8],
    ) -> Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        Ok(Self::from_wire(raw)?)
    }

    fn accepts(ty: &Type) -> bool {
        *ty == Type::NUMERIC
    }
}

/// Appends one `numeric` cell (`None` = SQL NULL) to a
/// `Decimal128(precision, scale)` builder.
pub(crate) fn append_numeric(
    builder: &mut Decimal128Builder,
    value: Option<&PgNumeric>,
    precision: u8,
    scale: i8,
) -> Result<(), NumericError> {
    match value {
        Some(value) => builder.append_value(value.to_decimal128(precision, scale)?),
        None => builder.append_null(),
    }
    Ok(())
}

/// Appends one `numeric[]` cell (`None` = SQL NULL array; elements may be
/// NULL). Every element is converted before anything is appended.
pub(crate) fn append_numeric_list(
    builder: &mut ListBuilder<Decimal128Builder>,
    value: Option<&[Option<PgNumeric>]>,
    precision: u8,
    scale: i8,
) -> Result<(), NumericError> {
    let Some(elements) = value else {
        builder.append_null();
        return Ok(());
    };
    let converted = elements
        .iter()
        .map(|element| {
            element
                .as_ref()
                .map(|v| v.to_decimal128(precision, scale))
                .transpose()
        })
        .collect::<Result<Vec<Option<i128>>, _>>()?;
    builder.append_value(converted);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{append_numeric, append_numeric_list, PgNumeric};
    use arrow::array::{Array, Decimal128Builder, ListBuilder};
    use arrow::datatypes::DataType;
    use rand::rngs::StdRng;
    use rand::{Rng, SeedableRng};
    use std::collections::BTreeMap;
    use tokio_postgres::types::{FromSql, Type};

    use crate::sql::arrow_sql_gen::postgres::schema::{pg_data_type_to_arrow_type, ParseContext};

    // ── adapters: the code under test ──────────────────────────────────────
    //
    // The same tests ran BEFORE the fix with these two adapters replaced by a
    // verbatim extraction of the old `Type::NUMERIC` / `NUMERIC_ARRAY` arms
    // (`Decimal::from_sql`, `rescale(u32::try_from(scale).unwrap_or_default())`,
    // `mantissa()`): see RUSTRINO_PATCH.md Patch 7. Now they go through the
    // same `FromSql` impl and append helpers that `rows_to_arrow` uses.

    fn decode(raw: &[u8], precision: u8, scale: i8) -> Result<i128, String> {
        let value = PgNumeric::from_sql(&Type::NUMERIC, raw).map_err(|e| e.to_string())?;
        let mut builder = Decimal128Builder::new();
        append_numeric(&mut builder, Some(&value), precision, scale).map_err(|e| e.to_string())?;
        let array = builder.finish();
        if array.len() == 1 && array.is_valid(0) {
            Ok(array.value(0))
        } else {
            Err(format!("expected one value, got {array:?}"))
        }
    }

    fn decode_array(raw: &[u8], precision: u8, scale: i8) -> Result<Vec<Option<i128>>, String> {
        let values =
            Vec::<Option<PgNumeric>>::from_sql(&Type::NUMERIC_ARRAY, raw).map_err(|e| e.to_string())?;
        let mut builder = ListBuilder::new(Decimal128Builder::new());
        append_numeric_list(&mut builder, Some(&values), precision, scale)
            .map_err(|e| e.to_string())?;
        let list = builder.finish();
        let items = list.value(0);
        let items = items
            .as_any()
            .downcast_ref::<arrow::array::Decimal128Array>()
            .ok_or("list items are Decimal128")?;
        Ok(items.iter().collect())
    }

    // ── wire-format helpers (PostgreSQL `numeric_send` / `array_send`) ─────

    const POS: u16 = 0x0000;
    const NEG: u16 = 0x4000;

    fn hex(s: &str) -> Vec<u8> {
        s.as_bytes()
            .chunks(2)
            .map(|pair| {
                u8::from_str_radix(std::str::from_utf8(pair).expect("ascii"), 16).expect("hex")
            })
            .collect()
    }

    fn wire(sign: u16, weight: i16, dscale: u16, digits: &[u16]) -> Vec<u8> {
        let mut out = Vec::with_capacity(8 + 2 * digits.len());
        out.extend_from_slice(&u16::try_from(digits.len()).expect("ndigits").to_be_bytes());
        out.extend_from_slice(&weight.to_be_bytes());
        out.extend_from_slice(&sign.to_be_bytes());
        out.extend_from_slice(&dscale.to_be_bytes());
        for d in digits {
            out.extend_from_slice(&d.to_be_bytes());
        }
        out
    }

    /// One-dimensional `numeric[]` in `array_send` format (element oid 1700).
    fn array_wire(elements: &[Option<Vec<u8>>]) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(&1_i32.to_be_bytes()); // ndim
        out.extend_from_slice(&i32::from(elements.iter().any(Option::is_none)).to_be_bytes());
        out.extend_from_slice(&Type::NUMERIC.oid().to_be_bytes());
        out.extend_from_slice(&i32::try_from(elements.len()).expect("len").to_be_bytes());
        out.extend_from_slice(&1_i32.to_be_bytes()); // lower bound
        for element in elements {
            match element {
                Some(bytes) => {
                    out.extend_from_slice(&i32::try_from(bytes.len()).expect("len").to_be_bytes());
                    out.extend_from_slice(bytes);
                }
                None => out.extend_from_slice(&(-1_i32).to_be_bytes()),
            }
        }
        out
    }

    /// Decimal128 mantissa + scale as text (value = mantissa * 10^-scale).
    fn fmt_dec(mantissa: i128, scale: i8) -> String {
        let digits = mantissa.unsigned_abs().to_string();
        let body = if scale <= 0 {
            if mantissa == 0 {
                "0".to_string()
            } else {
                format!("{digits}{}", "0".repeat(usize::from(scale.unsigned_abs())))
            }
        } else {
            let scale = usize::from(scale.unsigned_abs());
            let padded = format!("{digits:0>width$}", width = scale + 1);
            let (int_part, frac_part) = padded.split_at(padded.len() - scale);
            format!("{int_part}.{frac_part}")
        };
        if mantissa < 0 {
            format!("-{body}")
        } else {
            body
        }
    }

    /// Independent oracle using string arithmetic only: the PostgreSQL text
    /// form of a VALID binary NUMERIC (digits past `dscale` truncated, as
    /// `numeric_recv` does), rounded half away from zero to `scale` (>= 0)
    /// and checked against `precision`. `None` means "out of range".
    fn oracle(
        negative: bool,
        weight: i16,
        dscale: u16,
        digits: &[u16],
        precision: u8,
        scale: u8,
    ) -> Option<String> {
        let mut by_exp: BTreeMap<i32, u8> = BTreeMap::new();
        for (i, group) in digits.iter().enumerate() {
            let e = i32::from(weight) - i32::try_from(i).expect("i");
            for (j, ch) in format!("{group:04}").bytes().enumerate() {
                by_exp.insert(4 * e + 3 - i32::try_from(j).expect("j"), ch - b'0');
            }
        }
        let digit_at = |e: i32| by_exp.get(&e).copied().unwrap_or(0);
        let top = by_exp.keys().next_back().copied().unwrap_or(0).max(0);
        let int_part: Vec<u8> = (0..=top).rev().map(digit_at).collect();
        let frac_full: Vec<u8> = (1..=i32::from(dscale)).map(|k| digit_at(-k)).collect();
        let scale = usize::from(scale);
        let frac: Vec<u8> = (0..scale).map(|k| frac_full.get(k).copied().unwrap_or(0)).collect();
        let next = frac_full.get(scale).copied().unwrap_or(0);

        let mut mantissa: Vec<u8> = int_part.iter().chain(frac.iter()).copied().collect();
        if next >= 5 {
            let mut k = mantissa.len();
            loop {
                if k == 0 {
                    mantissa.insert(0, 1);
                    break;
                }
                k -= 1;
                if mantissa[k] == 9 {
                    mantissa[k] = 0;
                } else {
                    mantissa[k] += 1;
                    break;
                }
            }
        }
        let first_nonzero = mantissa.iter().position(|&d| d != 0);
        let significant = first_nonzero.map_or(0, |p| mantissa.len() - p);
        if significant > usize::from(precision) {
            return None;
        }
        let is_zero = first_nonzero.is_none();
        let split = mantissa.len() - scale;
        let int_digits: String = mantissa[..split]
            .iter()
            .map(|d| char::from(b'0' + d))
            .collect::<String>()
            .trim_start_matches('0')
            .to_string();
        let int_digits = if int_digits.is_empty() { "0".to_string() } else { int_digits };
        let frac_digits: String = mantissa[split..].iter().map(|d| char::from(b'0' + d)).collect();
        let sign = if negative && !is_zero { "-" } else { "" };
        if scale == 0 {
            Some(format!("{sign}{int_digits}"))
        } else {
            Some(format!("{sign}{int_digits}.{frac_digits}"))
        }
    }

    thread_local! {
        static QUIET: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    }

    /// `catch_unwind` that keeps the default panic message off stderr for
    /// panics on THIS thread only (other tests keep their messages), and
    /// returns the panic message as the error.
    fn catch_quietly<R>(f: impl FnOnce() -> R + std::panic::UnwindSafe) -> Result<R, String> {
        static INSTALL: std::sync::Once = std::sync::Once::new();
        INSTALL.call_once(|| {
            let previous = std::panic::take_hook();
            std::panic::set_hook(Box::new(move |info| {
                if !QUIET.with(std::cell::Cell::get) {
                    previous(info);
                }
            }));
        });
        QUIET.with(|q| q.set(true));
        let outcome = std::panic::catch_unwind(f);
        QUIET.with(|q| q.set(false));
        outcome.map_err(|panic| {
            panic
                .downcast_ref::<String>()
                .cloned()
                .or_else(|| panic.downcast_ref::<&str>().map(|s| (*s).to_string()))
                .unwrap_or_else(|| "<non-string panic>".to_string())
        })
    }

    fn run_case(raw: &[u8], precision: u8, scale: i8) -> Result<Result<String, String>, String> {
        catch_quietly(|| decode(raw, precision, scale).map(|m| fmt_dec(m, scale)))
    }

    // ── tests ──────────────────────────────────────────────────────────────

    /// Real `numeric_send` bytes captured from PostgreSQL 14.24
    /// (`SELECT encode(numeric_send(v::numeric), 'hex')`). `Some(text)` is the
    /// exact expected Decimal128 value, `None` an expected error. Every case
    /// runs even if an earlier one panics, so a failure lists all of them.
    #[test]
    fn numeric_real_postgres_wire_values_convert_exactly_or_fail_loudly() {
        #[rustfmt::skip]
        let cases: &[(&str, &str, u8, i8, Option<&str>)] = &[
            ("0",               "0000000000000000",             38, 20, Some("0.00000000000000000000")),
            ("123.45",          "0002000000000002007b1194",     38, 20, Some("123.45000000000000000000")),
            ("123.45 (10,2)",   "0002000000000002007b1194",     10, 2,  Some("123.45")),
            ("-0.5",            "0001ffff400000011388",         38, 20, Some("-0.50000000000000000000")),
            ("-123.45",         "0002000040000002007b1194",     38, 20, Some("-123.45000000000000000000")),
            ("792281626",       "00030002000000000007240c065a", 38, 20, Some("792281626.00000000000000000000")),
            ("1e19 unbounded",  "000100040000000003e8",         38, 20, None),
            ("1e19 (38,10)",    "000100040000000a03e8",         38, 10, Some("10000000000000000000.0000000000")),
            ("-1e19 (38,10)",   "000100044000000a03e8",         38, 10, Some("-10000000000000000000.0000000000")),
            ("7.9e28",          "000200070000000000072328",     38, 20, None),
            ("7.9e28 (38,0)",   "000200070000000000072328",     38, 0,  Some("79000000000000000000000000000")),
            ("1e30",            "00010007000000000064",         38, 20, None),
            ("1e32",            "00010008000000000001",         38, 20, None),
            ("1e32 (38,0)",     "00010008000000000001",         38, 0,  Some("100000000000000000000000000000000")),
            ("1e38 (38,0)",     "00010009000000000064",         38, 0,  None),
            ("38 nines (38,0)", "000a0009000000000063270f270f270f270f270f270f270f270f270f", 38, 0,
                                Some("99999999999999999999999999999999999999")),
            ("1e100",           "00010019000000000001",         38, 20, None),
            ("NaN",             "00000000c0000000",             38, 20, None),
            ("Infinity",        "00000000d0000020",             38, 20, None),
            ("-Infinity",       "00000000f0000020",             38, 20, None),
            ("1e-24 -> s20",    "0001fffa000000180001",         38, 20, Some("0.00000000000000000000")),
            ("12000 (5,0)",     "0002000100000000000107d0",     5,  0,  Some("12000")),
            ("1.50",            "000200000000000200011388",     38, 20, Some("1.50000000000000000000")),
            ("0.00 (10,2)",     "0000000000000002",             10, 2,  Some("0.00")),
            ("-0.000 (10,2)",   "0000000000000003",             10, 2,  Some("0.00")),
            ("123.4 (10,2)",    "0002000000000002007b0fa0",     10, 2,  Some("123.40")),
        ];

        let mut failures = Vec::new();
        for (label, wire_hex, precision, scale, expected) in cases {
            let outcome = run_case(&hex(wire_hex), *precision, *scale);
            let ok = match (&outcome, expected) {
                (Ok(Ok(got)), Some(want)) => got == want,
                (Ok(Err(_)), None) => true,
                _ => false,
            };
            if !ok {
                failures.push(format!(
                    "{label} as Decimal128({precision}, {scale}): expected {expected:?}, got {outcome:?}"
                ));
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[test]
    fn numeric_rounds_half_away_from_zero_when_scaling_down() {
        #[rustfmt::skip]
        let cases: &[(Vec<u8>, u8, i8, Option<&str>)] = &[
            (wire(POS, -1, 1, &[5000]),            38, 0,  Some("1")),       // 0.5
            (wire(NEG, -1, 1, &[5000]),            38, 0,  Some("-1")),      // -0.5
            (wire(POS, -1, 2, &[4900]),            38, 0,  Some("0")),       // 0.49
            (wire(POS, 0, 3, &[1, 50]),            38, 2,  Some("1.01")),    // 1.005
            (wire(NEG, 0, 3, &[1, 50]),            38, 2,  Some("-1.01")),   // -1.005
            (wire(POS, 0, 3, &[1, 40]),            38, 2,  Some("1.00")),    // 1.004
            (wire(POS, -6, 21, &[5000]),           38, 20, Some("0.00000000000000000001")), // 5e-21
            (wire(POS, -7, 25, &[5000]),           38, 20, Some("0.00000000000000000000")), // 5e-25: the digit at 1e-21 is an implicit 0
            (wire(POS, 0, 3, &[99, 9950]),         4,  2,  None),            // 99.995 rounds to 100.00: 5 digits > precision 4
            (wire(POS, 0, 3, &[99, 9940]),         4,  2,  Some("99.99")),   // 99.994
            (wire(POS, 1, 0, &[1, 2345]),          38, -3, Some("12000")),   // 12345 at scale -3 (mantissa 12)
            (wire(POS, 1, 0, &[1, 2500]),          38, -3, Some("13000")),   // 12500 -> 13 * 10^3
            (wire(POS, 0, 2, &[1, 5678]),          38, 4,  Some("1.5600")),  // digits past dscale are truncated (numeric_recv)
        ];
        let mut failures = Vec::new();
        for (raw, precision, scale, expected) in cases {
            let outcome = run_case(raw, *precision, *scale);
            let ok = match (&outcome, expected) {
                (Ok(Ok(got)), Some(want)) => got == want,
                (Ok(Err(_)), None) => true,
                _ => false,
            };
            if !ok {
                failures.push(format!(
                    "{raw:02x?} as Decimal128({precision}, {scale}): expected {expected:?}, got {outcome:?}"
                ));
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    /// The error text must say what is wrong and with which Arrow type.
    #[test]
    fn numeric_errors_name_the_problem_and_the_arrow_type() {
        let expect_err = |raw: Vec<u8>, precision: u8, scale: i8, needle: &str| {
            let err = decode(&raw, precision, scale).expect_err("must be an error");
            assert!(err.contains(needle), "error {err:?} should contain {needle:?}");
        };
        expect_err(hex("000100040000000003e8"), 38, 20, "out of range for Decimal128(38, 20)");
        expect_err(hex("00010009000000000064"), 38, 0, "out of range for Decimal128(38, 0)");
        expect_err(hex("00000000c0000000"), 38, 20, "NaN");
        expect_err(hex("00000000d0000020"), 38, 20, "Infinity");
        expect_err(hex("00000000f0000020"), 38, 20, "-Infinity");
        expect_err(vec![0, 1, 0], 38, 20, "malformed");
    }

    /// Bytes PostgreSQL never sends are rejected, not guessed at.
    #[test]
    fn numeric_malformed_wire_is_an_error() {
        let mut odd_payload = wire(POS, 0, 0, &[1]);
        odd_payload.push(7);
        let mut extra_digit = wire(POS, 0, 0, &[1]);
        extra_digit.extend_from_slice(&2_u16.to_be_bytes());
        #[rustfmt::skip]
        let cases: Vec<(&str, Vec<u8>)> = vec![
            ("empty",              Vec::new()),
            ("short header",       vec![0, 1, 0, 0, 0]),
            ("missing digit",      wire(POS, 0, 0, &[1, 2])[..10].to_vec()),
            ("odd payload",        odd_payload),
            ("undeclared digit",   extra_digit),
            ("digit 10000",        wire(POS, 0, 0, &[10_000])),
            ("digit 65535",        wire(POS, 0, 0, &[u16::MAX])),
            ("sign 0x8000",        wire(0x8000, 0, 0, &[1])),
            ("sign 0x0001",        wire(0x0001, 0, 0, &[1])),
            ("dscale 0x4000",      wire(POS, 0, 0x4000, &[1])),
        ];
        let mut failures = Vec::new();
        for (label, raw) in &cases {
            match run_case(raw, 38, 0) {
                Ok(Err(_)) => {}
                other => failures.push(format!("{label}: expected an error, got {other:?}")),
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    /// Any byte string, any target: a value or an error, never a panic
    /// (release builds use `panic = "abort"`).
    #[test]
    fn numeric_decode_never_panics_on_any_wire_bytes_or_target() {
        let targets: &[(u8, i8)] = &[
            (38, 20), (38, 10), (38, 0), (1, 0), (10, 2), (5, 5), (38, 38),
            (38, -10), (38, -128), (0, 0), (39, 0), (5, 6), (u8::MAX, i8::MAX),
        ];
        let mut inputs: Vec<Vec<u8>> = vec![Vec::new()];
        for len in 1..8 {
            inputs.push(vec![0; len]);
        }
        let weights = [i16::MIN, -100, -7, -1, 0, 1, 7, 8, 9, 10, 25, 100, i16::MAX];
        let signs = [POS, NEG, 0xC000, 0xD000, 0xF000, 0x8000, 0x1234, 0xFFFF];
        let dscales = [0_u16, 1, 20, 38, 1000, 0x3FFF, 0x4000, 0xFFFF];
        let digit_sets: &[&[u16]] = &[
            &[], &[1], &[0], &[9999], &[10_000], &[u16::MAX], &[1, 0, 0, 1],
            &[9999; 10], &[9999; 50], &[1; 300],
        ];
        for &weight in &weights {
            for &sign in &signs {
                for &dscale in &dscales {
                    for digits in digit_sets {
                        inputs.push(wire(sign, weight, dscale, digits));
                    }
                }
            }
        }
        // ndigits header that disagrees with the payload length
        let mut short = wire(POS, 0, 0, &[1, 2, 3]);
        short.truncate(short.len() - 2);
        inputs.push(short);
        let mut long = wire(POS, 0, 0, &[1]);
        long.extend_from_slice(&[0, 7]);
        inputs.push(long);
        let mut rng = StdRng::seed_from_u64(0x0BAD_5EED);
        for _ in 0..20_000 {
            let len = rng.random_range(0..48);
            inputs.push((0..len).map(|_| rng.random::<u8>()).collect());
        }

        let mut panics = Vec::new();
        for raw in &inputs {
            for &(precision, scale) in targets {
                if let Err(msg) = run_case(raw, precision, scale) {
                    panics.push(format!("{raw:02x?} -> Decimal128({precision}, {scale}): {msg}"));
                }
            }
        }
        assert!(
            panics.is_empty(),
            "{} panicking inputs, first 20: {:#?}",
            panics.len(),
            &panics[..panics.len().min(20)]
        );
    }

    /// Property: every VALID binary NUMERIC (PostgreSQL-normalised digits,
    /// any sign/weight/dscale) converts to exactly the oracle's text, or to
    /// an error exactly when the oracle says "does not fit".
    #[test]
    fn numeric_random_valid_encodings_match_an_independent_string_oracle() {
        let mut rng = StdRng::seed_from_u64(0x5EED_0007);
        let mut failures = Vec::new();
        let mut fitted = 0_usize;
        let cases = 30_000;
        for _ in 0..cases {
            let ndigits = rng.random_range(0..=10_usize);
            let weight: i16 = if ndigits == 0 {
                0
            } else if rng.random_bool(0.1) {
                rng.random_range(-40..=40)
            } else {
                rng.random_range(-8..=8)
            };
            let mut digits: Vec<u16> = (0..ndigits).map(|_| rng.random_range(0..10_000)).collect();
            // PostgreSQL strips leading and trailing zero base-10000 digits.
            if let Some(first) = digits.first_mut() {
                if *first == 0 {
                    *first = rng.random_range(1..10_000);
                }
            }
            if let Some(last) = digits.last_mut() {
                if *last == 0 {
                    *last = rng.random_range(1..10_000);
                }
            }
            let negative = ndigits > 0 && rng.random_bool(0.5);
            // Smallest dscale that keeps every non-zero digit, plus slack.
            let min_dscale = match digits.last() {
                Some(&last) => {
                    let last_exp = i32::from(weight) - i32::try_from(ndigits - 1).expect("n");
                    let trailing_zeros = (0..3).take_while(|k| last % 10_u16.pow(k + 1) == 0).count();
                    let exp_of_last_nonzero = 4 * last_exp + i32::try_from(trailing_zeros).expect("tz");
                    u16::try_from((-exp_of_last_nonzero).max(0)).expect("dscale")
                }
                None => 0,
            };
            let dscale = min_dscale + rng.random_range(0..=6);
            let scale: u8 = if rng.random_bool(0.3) {
                20
            } else {
                rng.random_range(0..=38)
            };
            let precision: u8 = rng.random_range(scale.max(1)..=38);

            let raw = wire(if negative { NEG } else { POS }, weight, dscale, &digits);
            let expected = oracle(negative, weight, dscale, &digits, precision, scale);
            let got = run_case(&raw, precision, i8::try_from(scale).expect("scale"));
            let ok = match (&got, &expected) {
                (Ok(Ok(text)), Some(want)) => text == want,
                (Ok(Err(_)), None) => true,
                _ => false,
            };
            if expected.is_some() {
                fitted += 1;
            }
            if !ok {
                failures.push(format!(
                    "neg={negative} weight={weight} dscale={dscale} digits={digits:?} -> Decimal128({precision}, {scale}): expected {expected:?}, got {got:?}"
                ));
            }
        }
        assert!(
            fitted > cases / 4 && fitted < cases,
            "the generator should produce both fitting and overflowing values: {fitted}/{cases}"
        );
        assert!(
            failures.is_empty(),
            "{} of {cases} cases differ, first 20: {:#?}",
            failures.len(),
            &failures[..failures.len().min(20)]
        );
    }

    #[test]
    fn numeric_array_elements_convert_exactly_with_nulls() {
        // `SELECT encode(array_send(ARRAY[1.5, NULL, -2.25]::numeric[]),'hex')` on PostgreSQL 14.24
        let raw = hex("0000000100000001000006a400000003000000010000000c000200000000000100011388ffffffff0000000c0002000040000002000209c4");
        assert_eq!(raw, array_wire(&[
            Some(wire(POS, 0, 1, &[1, 5000])),
            None,
            Some(wire(NEG, 0, 2, &[2, 2500])),
        ]));
        let as_text = |raw: &[u8]| {
            catch_quietly(|| decode_array(raw, 38, 20)).map(|r| {
                r.map(|v| v.into_iter().map(|m| m.map(|m| fmt_dec(m, 20))).collect::<Vec<_>>())
            })
        };
        let got = as_text(&raw);
        assert!(
            matches!(&got, Ok(Ok(v)) if v == &[
                Some("1.50000000000000000000".to_string()),
                None,
                Some("-2.25000000000000000000".to_string()),
            ]),
            "{got:?}"
        );

        // 792281626 inside an array must keep its magnitude (P01).
        let raw = array_wire(&[Some(hex("00030002000000000007240c065a"))]);
        let got = as_text(&raw);
        assert!(
            matches!(&got, Ok(Ok(v)) if v == &[Some("792281626.00000000000000000000".to_string())]),
            "{got:?}"
        );
    }

    #[test]
    fn numeric_array_out_of_range_or_nan_element_is_an_error_not_a_panic() {
        for element in [
            hex("00010008000000000001"),     // 1e32
            hex("00010019000000000001"),     // 1e100
            hex("000100040000000003e8"),     // 1e19 does not fit (38, 20)
            hex("00000000c0000000"),         // NaN
        ] {
            let raw = array_wire(&[Some(wire(POS, 0, 0, &[1])), Some(element.clone()), None]);
            let got = catch_quietly(|| decode_array(&raw, 38, 20));
            assert!(matches!(got, Ok(Err(_))), "element {element:02x?}: {got:?}");
        }
    }

    /// `numeric(2,-3)` (PostgreSQL 15+: integers rounded to thousands) must
    /// decode to the right magnitude through the schema mapping.
    #[test]
    fn numeric_negative_scale_column_keeps_magnitude() {
        let DataType::Decimal128(precision, scale) =
            pg_data_type_to_arrow_type("numeric(2,-3)", &ParseContext::new()).expect("maps")
        else {
            panic!("numeric maps to Decimal128");
        };
        // 12000 as sent by PostgreSQL: digits [1, 2000], weight 1, dscale 0.
        // Read back with the column's Arrow scale it must still be 12000.
        let got = run_case(&hex("0002000100000000000107d0"), precision, scale);
        assert_eq!(got, Ok(Ok("12000".to_string())), "Decimal128({precision}, {scale})");
    }
}
