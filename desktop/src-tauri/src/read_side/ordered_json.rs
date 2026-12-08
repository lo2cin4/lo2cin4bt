use std::collections::HashSet;
use std::fmt;

use serde::de::{MapAccess, Visitor};
use serde::Deserializer;
use serde_json::value::RawValue;

use super::{catalog::python_json, decode, exact_json_numbers};

pub(super) fn fields(raw: &str) -> Option<Vec<(String, &RawValue)>> {
    struct Object;
    impl<'de> Visitor<'de> for Object {
        type Value = Vec<(String, &'de RawValue)>;

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str("a JSON object")
        }

        fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<Self::Value, M::Error> {
            let mut entries = Vec::new();
            let mut names = HashSet::new();
            while let Some((key, value)) = map.next_entry::<String, &RawValue>()? {
                if !names.insert(key.clone()) {
                    return Err(serde::de::Error::custom("duplicate JSON property"));
                }
                entries.push((key, value));
            }
            Ok(entries)
        }
    }
    let mut parser = serde_json::Deserializer::from_str(raw);
    let result = parser.deserialize_map(Object).ok()?;
    parser.end().ok()?;
    Some(result)
}

pub(super) fn object<'a>(fields: impl IntoIterator<Item = (&'a str, String)>) -> Option<String> {
    let mut output = String::from("{");
    for (index, (key, value)) in fields.into_iter().enumerate() {
        if index != 0 {
            output.push(',');
        }
        output.push_str(&serde_json::to_string(key).ok()?);
        output.push(':');
        output.push_str(&value);
    }
    output.push('}');
    Some(output)
}

// Keep the order of saved objects while applying the worker's scalar spelling.
pub(super) fn compact(raw: &str) -> Option<String> {
    compact_with(raw, false)
}

// FastAPI's typed response models use Pydantic's serializer instead of
// JSONResponse. Their exponent padding and fixed-point thresholds differ.
pub(super) fn compact_pydantic(raw: &str) -> Option<String> {
    compact_with(raw, true)
}

fn compact_with(raw: &str, pydantic: bool) -> Option<String> {
    let raw = raw.trim();
    match raw.as_bytes().first()? {
        b'{' => object(
            fields(raw)?
                .iter()
                .map(|(key, value)| Some((key.as_str(), compact_with(value.get(), pydantic)?)))
                .collect::<Option<Vec<_>>>()?,
        ),
        b'[' => {
            let values: Vec<&RawValue> = serde_json::from_str(raw).ok()?;
            let items: Vec<_> = values
                .iter()
                .map(|value| compact_with(value.get(), pydantic))
                .collect::<Option<_>>()?;
            Some(format!("[{}]", items.join(",")))
        }
        _ => {
            exact_json_numbers(raw.as_bytes())?;
            let mut output = String::new();
            python_json(&decode(raw.as_bytes())?, &mut output)?;
            let number = matches!(raw.as_bytes().first(), Some(b'-' | b'0'..=b'9'));
            if let Some((mantissa, exponent)) =
                output.split_once('e').filter(|_| pydantic && number)
            {
                let exponent = exponent.parse::<i32>().ok()?;
                if exponent == -5 {
                    let (sign, unsigned) = mantissa
                        .strip_prefix('-')
                        .map_or(("", mantissa), |digits| ("-", digits));
                    return Some(format!("{sign}0.0000{}", unsigned.replace('.', "")));
                }
                return Some(format!("{mantissa}e{exponent:+}"));
            }
            Some(output)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn preserves_order_and_normalizes_python_numbers() {
        assert_eq!(
            compact(r#"{ "z":[1e-6,1e16,{"b":-0.0,"a":true}], "a":2 }"#).unwrap(),
            r#"{"z":[1e-06,1e+16,{"b":-0.0,"a":true}],"a":2}"#
        );
        assert!(compact(r#"{"x":0,"x":1}"#).is_none());
        assert!(compact(r#"{"x":NaN}"#).is_none());
        assert_eq!(
            compact_pydantic("[1e-8,-2.5e-5,1e16]").unwrap(),
            "[1e-8,-0.000025,1e+16]"
        );
    }
}
