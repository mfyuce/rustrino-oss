//! RUSTRINO PATCH (RUSTRINO_PATCH.md): exact PostgreSQL NUMERIC for Arrow decimals,
//! without rust_decimal.
//!
//! rust_decimal holds a 96-bit mantissa (28-29 significant digits) and scales
//! 0..=28, while Arrow's Decimal128(p, s) holds 38 digits at scales -128..=38
//! (Decimal256: 76 digits). Upstream 0.13.0 built rust_decimal values with the
//! panicking `Decimal::from_i128_with_scale` (list path), refused values above 2^96
//! (scalar path), and decoded binary NUMERIC bind parameters with
//! `Decimal::from_sql`, which panics on large sparse values (1e32) and was followed
//! by `to_i128()`, which drops the fraction. Under `panic = "abort"` a panic kills
//! the whole process.
//!
//! [`PgNumeric`] encodes an Arrow decimal from the decimal digits of its mantissa,
//! so every value has an exact text and binary form; `NumericParam` (datafusion
//! feature) decodes a NUMERIC bind parameter into an exact Decimal128 or returns an
//! error.

use std::error::Error;
use std::fmt;

use bytes::{BufMut, BytesMut};
use pgwire::types::format::FormatOptions;
use pgwire::types::ToSqlText;
use postgres_types::{to_sql_checked, IsNull, ToSql, Type};

#[cfg(feature = "datafusion")]
pub(crate) use param::NumericParam;

// Sign words of the binary NUMERIC format (PostgreSQL src/backend/utils/adt/numeric.c).
const NUMERIC_POS: u16 = 0x0000;
const NUMERIC_NEG: u16 = 0x4000;
/// Decimal digits per base-10000 NUMERIC digit.
const DEC_DIGITS: usize = 4;

/// Error of the conversions in this module; the message names the problem.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct NumericError(String);

impl fmt::Display for NumericError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl Error for NumericError {}

/// An exact decimal value `±digits × 10^(-scale)` that encodes as PostgreSQL
/// NUMERIC in text and binary format.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PgNumeric {
    negative: bool,
    /// ASCII decimal digits of |mantissa| without leading zeros; empty for zero.
    digits: Vec<u8>,
    /// Arrow scale. A negative scale appends zeros (Decimal128(5, -3) 12 = 12000).
    scale: i8,
}

impl PgNumeric {
    /// From an Arrow decimal mantissa (`i128` for Decimal128, `i256` for
    /// Decimal256) and the column's scale. Both integer types display as
    /// `-?[0-9]+`; anything else is an error, never a panic.
    pub(crate) fn from_mantissa(
        mantissa: impl fmt::Display,
        scale: i8,
    ) -> Result<Self, NumericError> {
        let text = mantissa.to_string();
        let (negative, magnitude) = match text.strip_prefix('-') {
            Some(magnitude) => (true, magnitude),
            None => (false, text.as_str()),
        };
        if magnitude.is_empty() || !magnitude.bytes().all(|b| b.is_ascii_digit()) {
            return Err(NumericError(format!(
                "decimal mantissa {text:?} is not an integer"
            )));
        }
        let digits: Vec<u8> = magnitude.bytes().skip_while(|b| *b == b'0').collect();
        Ok(PgNumeric {
            negative: negative && !digits.is_empty(),
            digits,
            scale,
        })
    }

    /// Text form, as PostgreSQL's numeric_out prints a value with display scale
    /// `max(scale, 0)`; identical to rust_decimal's `Display` for every value
    /// rust_decimal can hold.
    fn write_text(&self, out: &mut BytesMut) {
        if self.negative {
            out.put_u8(b'-');
        }
        if self.scale <= 0 {
            if self.digits.is_empty() {
                out.put_u8(b'0');
            } else {
                out.put_slice(&self.digits);
                out.put_bytes(b'0', usize::from(self.scale.unsigned_abs()));
            }
            return;
        }
        let scale = usize::from(self.scale.unsigned_abs());
        match self.digits.len().checked_sub(scale) {
            Some(int_len) if int_len > 0 => {
                let (int_part, frac_part) = self.digits.split_at(int_len);
                out.put_slice(int_part);
                out.put_u8(b'.');
                out.put_slice(frac_part);
            }
            _ => {
                out.put_slice(b"0.");
                out.put_bytes(b'0', scale.saturating_sub(self.digits.len()));
                out.put_slice(&self.digits);
            }
        }
    }

    /// Binary form (numeric_send layout), arranged exactly like rust_decimal's
    /// `ToSql` so every value rust_decimal can hold encodes byte-identically: zero
    /// is (ndigits 0, weight 0, dscale 0); the decimal point falls on a base-10000
    /// digit boundary; trailing zero base-10000 digits are dropped only after the
    /// decimal point. A negative Arrow scale is an integer with dscale 0.
    fn write_binary(&self, out: &mut BytesMut) -> Result<(), NumericError> {
        if self.digits.is_empty() {
            out.put_i16(0);
            out.put_i16(0);
            out.put_u16(NUMERIC_POS);
            out.put_u16(0);
            return Ok(());
        }
        let scale_abs = usize::from(self.scale.unsigned_abs());
        // Zeros appended to the digits so that the value is an integer N of
        // base-10000 digits whose last `frac_groups` digits are the fraction.
        let (appended_zeros, frac_groups) = if self.scale > 0 {
            (
                (DEC_DIGITS - scale_abs % DEC_DIGITS) % DEC_DIGITS,
                scale_abs.div_ceil(DEC_DIGITS),
            )
        } else {
            (scale_abs, 0)
        };
        let total = self.digits.len() + appended_zeros;
        let mut groups: Vec<i16> = Vec::with_capacity(total.div_ceil(DEC_DIGITS));
        let mut group: i16 = 0;
        let mut in_group = 0usize;
        let mut group_len = match total % DEC_DIGITS {
            0 => DEC_DIGITS,
            r => r,
        };
        let all_digits = self
            .digits
            .iter()
            .copied()
            .chain(std::iter::repeat_n(b'0', appended_zeros));
        for d in all_digits {
            // `d` is an ASCII digit (checked in `from_mantissa`); a group is < 10000
            group = group * 10 + i16::from(d - b'0');
            in_group += 1;
            if in_group == group_len {
                groups.push(group);
                group = 0;
                in_group = 0;
                group_len = DEC_DIGITS;
            }
        }
        let too_large = || NumericError(format!("decimal {self:?} exceeds the NUMERIC wire format"));
        let weight = i64::try_from(groups.len()).map_err(|_| too_large())?
            - i64::try_from(frac_groups).map_err(|_| too_large())?
            - 1;
        if weight >= 0 {
            let keep = usize::try_from(weight + 1).map_err(|_| too_large())?;
            while groups.len() > keep && groups.last() == Some(&0) {
                groups.pop();
            }
        }
        let ndigits = i16::try_from(groups.len()).map_err(|_| too_large())?;
        let weight = i16::try_from(weight).map_err(|_| too_large())?;
        let dscale = if self.scale > 0 {
            u16::try_from(scale_abs).map_err(|_| too_large())?
        } else {
            0
        };
        out.put_i16(ndigits);
        out.put_i16(weight);
        out.put_u16(if self.negative { NUMERIC_NEG } else { NUMERIC_POS });
        out.put_u16(dscale);
        for g in groups {
            out.put_i16(g);
        }
        Ok(())
    }
}

impl ToSql for PgNumeric {
    fn to_sql(&self, _ty: &Type, out: &mut BytesMut) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        self.write_binary(out)?;
        Ok(IsNull::No)
    }

    fn accepts(ty: &Type) -> bool {
        matches!(*ty, Type::NUMERIC)
    }

    to_sql_checked!();
}

impl ToSqlText for PgNumeric {
    fn to_sql_text(
        &self,
        ty: &Type,
        out: &mut BytesMut,
        _format_options: &FormatOptions,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        // the same type check as pgwire's `ToSqlText for rust_decimal::Decimal`
        if !matches!(*ty, Type::NUMERIC | Type::NUMERIC_ARRAY) {
            return Err(Box::new(postgres_types::WrongType::new::<PgNumeric>(
                ty.clone(),
            )));
        }
        self.write_text(out);
        Ok(IsNull::No)
    }
}

/// NUMERIC bind parameters (used by `datatypes/df.rs`, datafusion feature only).
#[cfg(feature = "datafusion")]
mod param {
    use std::error::Error;

    use pgwire::types::format::FormatOptions;
    use pgwire::types::FromSqlText;
    use postgres_types::{FromSql, Type};
    use rust_decimal::Decimal;

    use super::{NumericError, DEC_DIGITS, NUMERIC_NEG, NUMERIC_POS};

    const NUMERIC_NAN: u16 = 0xC000;
    const NUMERIC_PINF: u16 = 0xD000;
    const NUMERIC_NINF: u16 = 0xF000;
    /// Largest display scale numeric_recv accepts (NUMERIC_DSCALE_MASK).
    const NUMERIC_MAX_DSCALE: u16 = 0x3FFF;
    /// Most decimal digits (and the largest scale) of an Arrow Decimal128.
    const DECIMAL128_MAX_DIGITS: usize = 38;

    /// A NUMERIC bind parameter as an exact Arrow Decimal128 `(mantissa, scale)`.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub(crate) struct NumericParam {
        pub(crate) mantissa: i128,
        /// 0..=38
        pub(crate) scale: i8,
    }

    impl NumericParam {
        /// Decimal128 precision: the mantissa's digit count, at least the scale,
        /// at least 1 (always <= 38).
        pub(crate) fn precision(&self) -> u8 {
            let digits = self
                .mantissa
                .unsigned_abs()
                .checked_ilog10()
                .map_or(1, |l| l + 1);
            let digits = u8::try_from(digits).unwrap_or(u8::MAX);
            let scale = u8::try_from(self.scale).unwrap_or(0);
            digits.max(scale).max(1)
        }
    }

    fn invalid_binary(problem: String) -> NumericError {
        NumericError(format!("invalid binary NUMERIC parameter: {problem}"))
    }

    fn out_of_range(int_digits: usize, frac_digits: usize) -> NumericError {
        NumericError(format!(
            "NUMERIC parameter out of range for an Arrow Decimal128: {int_digits} integer \
             and {frac_digits} fraction digit(s), at most 38 digits fit"
        ))
    }

    fn ascii_digit(v: u16) -> u8 {
        // `v % 10` is a single decimal digit
        b'0' + u8::try_from(v % 10).unwrap_or(0)
    }

    /// Decodes a binary NUMERIC (numeric_send) into an exact Decimal128. Mirrors
    /// numeric_recv: digits below the display scale are truncated. Trailing
    /// fraction zeros are dropped where 38 digits would not fit otherwise (exact).
    /// Every malformed or unrepresentable input is an error.
    pub(super) fn decode_numeric_binary(raw: &[u8]) -> Result<NumericParam, NumericError> {
        let Some((header, payload)) = raw.split_first_chunk::<8>() else {
            return Err(invalid_binary(format!(
                "{} byte(s), shorter than the 8-byte header",
                raw.len()
            )));
        };
        let [n0, n1, w0, w1, s0, s1, d0, d1] = *header;
        let ndigits = i16::from_be_bytes([n0, n1]);
        let weight = i16::from_be_bytes([w0, w1]);
        let sign = u16::from_be_bytes([s0, s1]);
        let dscale = u16::from_be_bytes([d0, d1]);
        let negative = match sign {
            NUMERIC_POS => false,
            NUMERIC_NEG => true,
            NUMERIC_NAN | NUMERIC_PINF | NUMERIC_NINF => {
                let name = match sign {
                    NUMERIC_NAN => "NaN",
                    NUMERIC_PINF => "Infinity",
                    _ => "-Infinity",
                };
                return Err(NumericError(format!(
                    "NUMERIC parameter {name} cannot be represented as an Arrow Decimal128"
                )));
            }
            other => return Err(invalid_binary(format!("sign word {other:#06x}"))),
        };
        let ndigits = usize::try_from(ndigits)
            .map_err(|_| invalid_binary(format!("negative digit count {ndigits}")))?;
        if dscale > NUMERIC_MAX_DSCALE {
            return Err(invalid_binary(format!("display scale {dscale}")));
        }
        let (pairs, rest) = payload.as_chunks::<2>();
        if pairs.len() != ndigits || !rest.is_empty() {
            return Err(invalid_binary(format!(
                "{ndigits} digit(s) announced, {} byte(s) of digits",
                payload.len()
            )));
        }
        // decimal digits of all base-10000 digits; the value is digits × 10^exp
        let mut digits: Vec<u8> = Vec::with_capacity(ndigits * DEC_DIGITS);
        for pair in pairs {
            let d = u16::from_be_bytes(*pair);
            if d >= 10000 {
                return Err(invalid_binary(format!("digit {d} is not below 10000")));
            }
            for divisor in [1000u16, 100, 10, 1] {
                digits.push(ascii_digit(d / divisor));
            }
        }
        let dscale = usize::from(dscale);
        let Some(first_nonzero) = digits.iter().position(|d| *d != b'0') else {
            // zero (possibly non-canonical); exact at any scale
            return Ok(NumericParam {
                mantissa: 0,
                scale: i8::try_from(dscale.min(DECIMAL128_MAX_DIGITS)).unwrap_or(0),
            });
        };
        // exp = 4 × (weight − ndigits + 1): the power of ten of the last digit
        let ndigits_i64 = i64::try_from(ndigits).map_err(|_| invalid_binary("digit count".into()))?;
        let exp = 4 * (i64::from(weight) - ndigits_i64 + 1);
        let (int_digits, mut frac_digits): (Vec<u8>, Vec<u8>) = if exp >= 0 {
            let significant = digits.get(first_nonzero..).unwrap_or_default();
            let trailing = usize::try_from(exp).unwrap_or(usize::MAX);
            let integer_digits = significant.len().saturating_add(trailing);
            if integer_digits > DECIMAL128_MAX_DIGITS {
                return Err(out_of_range(integer_digits, 0));
            }
            let mut int_digits = significant.to_vec();
            int_digits.resize(integer_digits, b'0');
            (int_digits, Vec::new())
        } else {
            // `fraction_len` decimal digits of `digits` lie after the decimal point
            let fraction_len = usize::try_from(exp.unsigned_abs()).unwrap_or(usize::MAX);
            match digits.len().checked_sub(fraction_len) {
                Some(int_len) => {
                    let (int_part, frac_part) = digits.split_at(int_len);
                    (int_part.to_vec(), frac_part.to_vec())
                }
                None => {
                    // leading fraction zeros; anything beyond dscale is cut below
                    let lead = (fraction_len - digits.len()).min(dscale);
                    let mut frac = vec![b'0'; lead];
                    frac.extend_from_slice(&digits);
                    (Vec::new(), frac)
                }
            }
        };
        // numeric_recv truncates digits hidden below the display scale
        frac_digits.truncate(dscale);
        frac_digits.resize(dscale, b'0');
        let int_start = int_digits
            .iter()
            .position(|d| *d != b'0')
            .unwrap_or(int_digits.len());
        let int_digits = int_digits.get(int_start..).unwrap_or_default();
        // A Decimal128 holds at most 38 digits, at most 38 of them after the point.
        // Trailing fraction zeros can go without changing the value (the scale then
        // drops below the display scale); any other digit that does not fit is an
        // error.
        while (frac_digits.len() > DECIMAL128_MAX_DIGITS
            || int_digits.len() + frac_digits.len() > DECIMAL128_MAX_DIGITS)
            && frac_digits.last() == Some(&b'0')
        {
            frac_digits.pop();
        }
        if frac_digits.len() > DECIMAL128_MAX_DIGITS {
            return Err(NumericError(format!(
                "NUMERIC parameter has {dscale} fraction digit(s); an Arrow Decimal128 \
                 holds at most 38"
            )));
        }
        if int_digits.len() + frac_digits.len() > DECIMAL128_MAX_DIGITS {
            return Err(out_of_range(int_digits.len(), frac_digits.len()));
        }
        let mut mantissa: i128 = 0;
        for d in int_digits.iter().chain(frac_digits.iter()) {
            mantissa = mantissa
                .checked_mul(10)
                .and_then(|m| m.checked_add(i128::from(d - b'0')))
                .ok_or_else(|| out_of_range(int_digits.len(), frac_digits.len()))?;
        }
        if negative {
            mantissa = mantissa
                .checked_neg()
                .ok_or_else(|| out_of_range(int_digits.len(), frac_digits.len()))?;
        }
        Ok(NumericParam {
            mantissa,
            scale: i8::try_from(frac_digits.len()).unwrap_or(0),
        })
    }

    impl<'a> FromSql<'a> for NumericParam {
        fn from_sql(_ty: &Type, raw: &'a [u8]) -> Result<Self, Box<dyn Error + Sync + Send>> {
            Ok(decode_numeric_binary(raw)?)
        }

        fn accepts(ty: &Type) -> bool {
            matches!(*ty, Type::NUMERIC)
        }
    }

    impl<'a> FromSqlText<'a> for NumericParam {
        fn from_sql_text(
            ty: &Type,
            input: &'a [u8],
            format_options: &FormatOptions,
        ) -> Result<Self, Box<dyn Error + Sync + Send>> {
            // Text keeps its syntax and range (pgwire parses NUMERIC text with
            // rust_decimal's exact parser, which does not panic); only the
            // conversion to Arrow is exact now: mantissa and scale, not `to_i128()`.
            let value = <Decimal as FromSqlText>::from_sql_text(ty, input, format_options)?;
            let scale = i8::try_from(value.scale()).map_err(|_| {
                NumericError(format!("NUMERIC parameter scale {} out of range", value.scale()))
            })?;
            Ok(NumericParam {
                mantissa: value.mantissa(),
                scale,
            })
        }
    }

    #[cfg(test)]
    mod tests {
        use bytes::{BufMut, BytesMut};

        use super::*;

        fn header(ndigits: i16, weight: i16, sign: u16, dscale: u16, digits: &[u16]) -> Vec<u8> {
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

        #[test]
        fn binary_numeric_parameter_rules() {
            let ok = |m: i128, s: i8| Ok(NumericParam { mantissa: m, scale: s });
            // 1.5678 sent with dscale 2: digits below dscale are truncated (numeric_recv)
            assert_eq!(decode_numeric_binary(&header(2, 0, 0, 2, &[1, 5678])), ok(156, 2));
            // display scale above 38 or more than 38 digits in total: trailing
            // fraction zeros are dropped (exact): 0.5 lands at scale 38, 1.5 at 37
            assert_eq!(decode_numeric_binary(&header(1, -1, 0, 40, &[5000])), ok(5 * 10i128.pow(37), 38));
            assert_eq!(decode_numeric_binary(&header(2, 0, 0, 40, &[1, 5000])), ok(15 * 10i128.pow(36), 37));
            // 38 integer digits sent with dscale 2 (".00"): exact at scale 0
            let nines: Vec<u16> = std::iter::once(99).chain(std::iter::repeat_n(9999, 9)).collect();
            assert_eq!(decode_numeric_binary(&header(10, 9, 0, 2, &nines)), ok(10i128.pow(38) - 1, 0));
            assert_eq!(decode_numeric_binary(&header(10, 9, 0x4000, 0, &nines)), ok(-(10i128.pow(38) - 1), 0));
            // 1e-37 sent with dscale 39 fits (only one trailing zero has to go, so
            // the scale stays as close to the display scale as possible); 1e-39
            // (a non-zero 39th fraction digit) does not
            assert_eq!(decode_numeric_binary(&header(1, -10, 0, 39, &[1000])), ok(10, 38));
            assert!(decode_numeric_binary(&header(1, -10, 0, 39, &[10])).is_err());
            // non-canonical leading and trailing zero digits: 0·10000 + 12 + 0 + 0 = 12
            assert_eq!(decode_numeric_binary(&header(4, 1, 0, 0, &[0, 12, 0, 0])), ok(12, 0));
            // non-canonical zero with a huge weight is still zero
            assert_eq!(decode_numeric_binary(&header(2, i16::MAX, 0x4000, 3, &[0, 0])), ok(0, 3));
            // a digit far below the display scale is truncated away
            assert_eq!(decode_numeric_binary(&header(1, i16::MIN, 0, 5, &[7])), ok(0, 5));
            // 10^38 (39 digits) does not fit
            assert!(decode_numeric_binary(&header(1, 9, 0, 0, &[100])).is_err());
            // malformed
            for bad in [
                header(1, 0, 0, 0, &[10000]),
                header(2, 0, 0, 0, &[1]),
                header(-1, 0, 0, 0, &[]),
                header(0, 0, 0x1234, 0, &[]),
                header(0, 0, 0, 0x4000, &[]),
                header(0, 0, 0xC000, 0, &[]),
                vec![0, 1, 0],
            ] {
                assert!(decode_numeric_binary(&bad).is_err(), "{bad:?}");
            }
            assert_eq!(NumericParam { mantissa: 0, scale: 0 }.precision(), 1);
            assert_eq!(NumericParam { mantissa: -5, scale: 2 }.precision(), 2);
            assert_eq!(NumericParam { mantissa: 10i128.pow(37), scale: 0 }.precision(), 38);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(v: &PgNumeric) -> String {
        let mut out = BytesMut::new();
        v.write_text(&mut out);
        String::from_utf8(out.to_vec()).unwrap()
    }

    fn wire(v: &PgNumeric) -> Vec<u8> {
        let mut out = BytesMut::new();
        v.write_binary(&mut out).unwrap();
        out.to_vec()
    }

    /// Exact wire layouts, including the example in rust_decimal's own docs
    /// (3950.123456 = 00 03 00 00 00 00 00 06 0F 6E 04 D2 15 E0).
    #[test]
    fn pg_numeric_wire_layout() {
        let n = |m: i128, s: i8| PgNumeric::from_mantissa(m, s).unwrap();
        assert_eq!(
            wire(&n(3950123456, 6)),
            [0, 3, 0, 0, 0, 0, 0, 6, 0x0F, 0x6E, 0x04, 0xD2, 0x15, 0xE0]
        );
        // zero at any scale: no digits, weight 0, dscale 0 (as rust_decimal)
        assert_eq!(wire(&n(0, 20)), [0, 0, 0, 0, 0, 0, 0, 0]);
        assert_eq!(text(&n(0, 3)), "0.000");
        // 12 at scale -3 = 12000: digits [1, 2000], weight 1, dscale 0
        assert_eq!(wire(&n(12, -3)), [0, 2, 0, 1, 0, 0, 0, 0, 0, 1, 0x07, 0xD0]);
        assert_eq!(text(&n(-12, -3)), "-12000");
        // -0.05: one digit 500 at weight -1, dscale 2
        assert_eq!(wire(&n(-5, 2)), [0, 1, 0xFF, 0xFF, 0x40, 0, 0, 2, 0x01, 0xF4]);
        assert_eq!(text(&n(-5, 2)), "-0.05");
        // 10000 (scale 0): rust_decimal keeps the integer zero digit: [1, 0]
        assert_eq!(wire(&n(10000, 0)), [0, 2, 0, 1, 0, 0, 0, 0, 0, 1, 0, 0]);
        // 1.50000: the trailing zero fraction digit is dropped: [1, 5000]
        assert_eq!(wire(&n(150000, 5)), [0, 2, 0, 0, 0, 0, 0, 5, 0, 1, 0x13, 0x88]);
    }

    #[test]
    fn pg_numeric_rejects_a_non_integer_mantissa() {
        assert!(PgNumeric::from_mantissa("1.5", 0).is_err());
        assert!(PgNumeric::from_mantissa("-", 0).is_err());
        assert!(PgNumeric::from_mantissa("", 0).is_err());
        assert!(PgNumeric::from_mantissa("12a", 0).is_err());
        assert_eq!(
            PgNumeric::from_mantissa("-0", 2).unwrap(),
            PgNumeric::from_mantissa(0, 2).unwrap()
        );
    }
}
