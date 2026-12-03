//! Compare argument snapshots without converting decimal tokens to binary floats.

use serde_json::value::RawValue;
use std::collections::BTreeMap;

pub(super) fn equivalent(left: &str, right: &str) -> bool {
    left == right
        || matches!(
            (serde_json::from_str::<&RawValue>(left), serde_json::from_str::<&RawValue>(right)),
            (Ok(left), Ok(right)) if equivalent_value(left, right, 0)
        )
}

fn equivalent_value(left: &RawValue, right: &RawValue, depth: usize) -> bool {
    let (left, right) = (left.get(), right.get());
    if left == right {
        return true;
    }
    // Match serde_json's usual Value nesting bound for structural comparison.
    if depth >= 128 {
        return false;
    }
    match (left.as_bytes()[0], right.as_bytes()[0]) {
        (b'{', b'{') => {
            let (Ok(left), Ok(right)) = (
                serde_json::from_str::<BTreeMap<String, &RawValue>>(left),
                serde_json::from_str::<BTreeMap<String, &RawValue>>(right),
            ) else {
                return false;
            };
            left.len() == right.len()
                && left
                    .iter()
                    .zip(right.iter())
                    .all(|((lk, lv), (rk, rv))| lk == rk && equivalent_value(lv, rv, depth + 1))
        }
        (b'[', b'[') => {
            let (Ok(left), Ok(right)) = (
                serde_json::from_str::<Vec<&RawValue>>(left),
                serde_json::from_str::<Vec<&RawValue>>(right),
            ) else {
                return false;
            };
            left.len() == right.len()
                && left
                    .iter()
                    .zip(right)
                    .all(|(lv, rv)| equivalent_value(lv, rv, depth + 1))
        }
        (b'"', b'"') => matches!(
            (serde_json::from_str::<String>(left), serde_json::from_str::<String>(right)),
            (Ok(left), Ok(right)) if left == right
        ),
        (b'-' | b'0'..=b'9', b'-' | b'0'..=b'9') => {
            normalize_number(left) == normalize_number(right)
        }
        _ => false,
    }
}

fn normalize_number(raw: &str) -> (bool, String, String) {
    let (mantissa, exponent) = raw.split_once(['e', 'E']).unwrap_or((raw, "0"));
    let negative = mantissa.starts_with('-');
    let mantissa = mantissa.trim_start_matches('-');
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let digits = format!("{whole}{fraction}");
    let digits = digits.trim_start_matches('0');
    if digits.is_empty() {
        return (false, "0".into(), "0".into());
    }
    let significant = digits.trim_end_matches('0');
    let shift = (digits.len() - significant.len()) as i128 - fraction.len() as i128;
    (
        negative,
        significant.into(),
        adjust_exponent(exponent, shift),
    )
}

/// Add the decimal-point adjustment without expanding powers of ten or
/// narrowing an arbitrarily long exponent to a machine integer.
fn adjust_exponent(exponent: &str, shift: i128) -> String {
    let negative = exponent.starts_with('-');
    let digits = exponent
        .trim_start_matches(['-', '+'])
        .trim_start_matches('0');
    if digits.len() <= 20 {
        let magnitude = digits.parse::<i128>().unwrap_or(0);
        let signed = if negative { -magnitude } else { magnitude };
        return (signed + shift).to_string();
    }

    // An exponent this large cannot change sign from a shift bounded by the
    // byte lengths of the mantissa. Add to its magnitude a digit at a time.
    let mut carry = if negative { -shift } else { shift };
    let mut reversed = Vec::with_capacity(digits.len() + 1);
    for digit in digits.bytes().rev() {
        let sum = i128::from(digit - b'0') + carry;
        reversed.push(b'0' + sum.rem_euclid(10) as u8);
        carry = sum.div_euclid(10);
    }
    if carry > 0 {
        reversed.push(b'0' + carry as u8);
    }
    while reversed.last() == Some(&b'0') {
        reversed.pop();
    }
    if negative {
        reversed.push(b'-');
    }
    reversed.reverse();
    String::from_utf8(reversed).expect("decimal exponent")
}

#[cfg(test)]
mod tests {
    use super::equivalent;

    #[test]
    fn compares_json_structure_and_decimal_values_without_rounding() {
        for (left, right) in [
            (
                r#"{"large":18446744073709551616,"signed":-12.5,"zero":-0}"#,
                r#"{ "zero":0e400, "signed":-125e-1, "large":184467440737095516160e-1 }"#,
            ),
            ("1e999999999999999999999", "0.1e1000000000000000000000"),
            ("1e-999999999999999999999", "10e-1000000000000000000000"),
            (r#"["\u0061",true,null,2.5]"#, r#"["a",true,null,25e-1]"#),
        ] {
            assert!(equivalent(left, right), "{left} != {right}");
        }
        for (left, right) in [
            ("18446744073709551616", "18446744073709551617"),
            ("-18446744073709551616", "-18446744073709551617"),
            ("1.00000000000000001", "1.00000000000000002"),
            ("1e-999999999999999999999", "1e-999999999999999999998"),
            ("1", r#""1""#),
            ("1", "01"),
            ("[1,2]", "[2,1]"),
        ] {
            assert!(!equivalent(left, right), "{left} == {right}");
        }
    }
}
