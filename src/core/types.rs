use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

use crate::core::timestamp::{format_timestamp, parse_timestamp};

/// SQL data types supported by Scuttle DB.
///
/// These types define the kind of data a column can hold and how
/// it's encoded/decoded in storage.
#[derive(Debug, Clone, Copy, PartialEq, Deserialize, Serialize)]
pub enum DataType {
    /// 64-bit signed integer.
    ///
    /// Stored as 8 bytes in little-endian format.
    Int64,

    /// Variable-length text with no size limit.
    ///
    /// Stored as 4-byte length prefix + UTF-8 bytes.
    Text,

    /// Variable-length text with maximum length.
    ///
    /// Stored as 4-byte length prefix + UTF-8 bytes.
    /// The usize parameter specifies the maximum number of bytes allowed.
    VarChar(usize),

    /// Boolean true/false value.
    Bool,

    /// 64-bit floating point number.
    Float64,

    /// Date and time with no time zone.
    ///
    /// Stored as an 8-byte little-endian count of seconds since 1970-01-01 00:00:00
    /// (negative before the epoch). Text literals such as `'2026-03-01 12:00:00'` are
    /// accepted for it.
    Timestamp,

    /// `SET<TEXT>`: a set of text elements, only allowed as an `LWW` column.
    TextSet,

    /// Raw bytes. Only the database's own tables use it; SQL has no name for it.
    Bytes,
}

impl std::fmt::Display for DataType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            DataType::Int64 => write!(f, "Integer"),
            DataType::Text | DataType::VarChar(_) => write!(f, "String"),
            DataType::Bool => write!(f, "Boolean"),
            DataType::Float64 => write!(f, "Float"),
            DataType::Timestamp => write!(f, "Timestamp"),
            DataType::TextSet => write!(f, "Set<Text>"),
            DataType::Bytes => write!(f, "Bytes"),
        }
    }
}

impl DataType {
    /// If two types are able to coerced
    pub fn can_coerce(from: DataType, to: DataType) -> bool {
        if from == to {
            return true;
        }

        matches!(
            (from, to),
            // Int64 can be coerced to Float64
            (DataType::Int64, DataType::Float64)
            // Text and VarChar are interchangeable for comparison purposes
            | (DataType::Text, DataType::VarChar(_))
            | (DataType::VarChar(_), DataType::Text)
            | (DataType::VarChar(_), DataType::VarChar(_))
        )
    }
}

/// A value that can be stored in a database column.
///
/// Values are strongly typed and correspond to [`DataType`] definitions.
/// Each variant can be compared, ordered, and checked for type compatibility.
#[derive(Debug, Clone, PartialEq, PartialOrd, Deserialize, Serialize)]
pub enum Value {
    /// A 64-bit signed integer value.
    Int64(i64),

    /// A 64-bit floating point number.
    Float64(f64),

    /// A UTF-8 text string.
    Text(String),

    /// A boolean value (true/false).
    Bool(bool),

    /// A timestamp: whole seconds since 1970-01-01 00:00:00, with no time zone.
    Timestamp(i64),

    /// The elements of a `SET<TEXT>`, in order.
    TextSet(BTreeSet<String>),

    /// Raw bytes, shown as `\x` and hex as Postgres shows a `bytea`.
    Bytes(Vec<u8>),

    /// Represents a NULL value (absence of data).
    ///
    /// Only allowed in nullable columns.
    Null,
}

impl std::fmt::Display for Value {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Value::Int64(i) => write!(f, "{}", i),
            Value::Text(s) => write!(f, "{}", s),
            Value::Bool(b) => write!(f, "{}", b),
            Value::Float64(fl) => write!(f, "{}", fl),
            Value::Timestamp(seconds) => write!(f, "{}", format_timestamp(*seconds)),
            Value::TextSet(elements) => {
                write!(f, "{{")?;
                for (i, element) in elements.iter().enumerate() {
                    if i > 0 {
                        write!(f, ",")?;
                    }
                    write_set_element(f, element)?;
                }
                write!(f, "}}")
            }
            Value::Bytes(bytes) => {
                write!(f, "\\x")?;
                bytes.iter().try_for_each(|b| write!(f, "{b:02x}"))
            }
            Value::Null => write!(f, "NULL"),
        }
    }
}

/// Writes one set element as Postgres writes an array element: bare unless it is empty,
/// reads as NULL or holds a character that needs quoting, then in `"` with `"` and `\`
/// escaped.
fn write_set_element(f: &mut std::fmt::Formatter<'_>, element: &str) -> std::fmt::Result {
    let needs_quotes = element.is_empty()
        || element.eq_ignore_ascii_case("NULL")
        || element
            .chars()
            .any(|c| c.is_whitespace() || matches!(c, ',' | '{' | '}' | '"' | '\\'));
    if !needs_quotes {
        return write!(f, "{element}");
    }
    write!(f, "\"")?;
    for c in element.chars() {
        if matches!(c, '"' | '\\') {
            write!(f, "\\")?;
        }
        write!(f, "{c}")?;
    }
    write!(f, "\"")
}

/// Parses Postgres array-literal text such as `{a,"b c",""}` into a set.
///
/// Duplicates collapse. Whitespace around an unquoted element is dropped. A set holds no
/// NULLs, so an unquoted `NULL` is an error, and so are nested arrays and empty elements.
///
/// # Errors
///
/// Returns the type-mismatch message when `text` is not a flat array literal.
fn parse_text_set(text: &str) -> Result<BTreeSet<String>, String> {
    let malformed =
        |reason: &str| format!("Type mismatch: {text:?} is not a valid SET<TEXT>: {reason}");
    let mut chars = text.chars().peekable();
    let skip_whitespace = |chars: &mut std::iter::Peekable<std::str::Chars>| {
        while chars.next_if(|c| c.is_whitespace()).is_some() {}
    };

    skip_whitespace(&mut chars);
    if chars.next() != Some('{') {
        return Err(malformed("it must start with {"));
    }

    let mut elements = BTreeSet::new();
    skip_whitespace(&mut chars);
    if chars.next_if_eq(&'}').is_none() {
        loop {
            skip_whitespace(&mut chars);
            let mut element = String::new();
            if chars.next_if_eq(&'"').is_some() {
                loop {
                    match chars.next() {
                        Some('"') => break,
                        Some('\\') => {
                            element.push(chars.next().ok_or_else(|| malformed("it ends after \\"))?)
                        }
                        Some(c) => element.push(c),
                        None => return Err(malformed("a quoted element is not closed")),
                    }
                }
            } else {
                // Everything up to the last character that isn't trailing whitespace
                let mut kept = 0;
                let mut escaped = false;
                while let Some(&c) = chars.peek() {
                    match c {
                        ',' | '}' => break,
                        '{' | '"' => return Err(malformed("a bare element can't contain { or \"")),
                        '\\' => {
                            chars.next();
                            element
                                .push(chars.next().ok_or_else(|| malformed("it ends after \\"))?);
                            escaped = true;
                            kept = element.len();
                        }
                        c => {
                            chars.next();
                            element.push(c);
                            if !c.is_whitespace() {
                                kept = element.len();
                            }
                        }
                    }
                }
                element.truncate(kept);
                if element.is_empty() {
                    return Err(malformed(
                        "an element is empty; write \"\" for an empty string",
                    ));
                }
                if !escaped && element.eq_ignore_ascii_case("NULL") {
                    return Err(malformed("a set can't hold NULL"));
                }
            }
            elements.insert(element);

            skip_whitespace(&mut chars);
            match chars.next() {
                Some(',') => {}
                Some('}') => break,
                _ => return Err(malformed("expected , or } after an element")),
            }
        }
    }

    skip_whitespace(&mut chars);
    if chars.next().is_some() {
        return Err(malformed("there is text after the closing }"));
    }
    Ok(elements)
}

impl Value {
    /// Converts this value to the given column type, then checks it fits.
    ///
    /// An INT is widened to FLOAT, text is parsed as a TIMESTAMP or a `SET<TEXT>` array
    /// literal; every other value is left as it is. The result is
    /// checked with [`Value::is_compatible_with`].
    ///
    /// # Errors
    ///
    /// Returns the type-mismatch message when the value cannot be stored in `data_type`.
    pub(crate) fn coerce_to(self, data_type: &DataType) -> Result<Value, String> {
        let value = match (self, data_type) {
            (Value::Int64(n), DataType::Float64) => Value::Float64(n as f64),
            (Value::Text(text), DataType::Timestamp) => Value::Timestamp(parse_timestamp(&text)?),
            (Value::Text(text), DataType::TextSet) => Value::TextSet(parse_text_set(&text)?),
            (value, _) => value,
        };

        value.is_compatible_with(data_type)?;
        Ok(value)
    }

    /// Checks if this value can be stored in a column of the given type.
    ///
    /// Performs type checking and, for VARCHAR, length validation.
    pub fn is_compatible_with(&self, data_type: &DataType) -> Result<(), String> {
        match (self, data_type) {
            (Value::Text(s), DataType::VarChar(max_len)) => {
                if s.len() <= *max_len {
                    Ok(())
                } else {
                    Err(format!(
                        "Text length {} exceeds VARCHAR({}) limit",
                        s.len(),
                        max_len
                    ))
                }
            }
            (Value::Int64(_), DataType::Int64)
            | (Value::Bool(_), DataType::Bool)
            | (Value::Float64(_), DataType::Float64)
            | (Value::Timestamp(_), DataType::Timestamp)
            | (Value::TextSet(_), DataType::TextSet)
            | (Value::Bytes(_), DataType::Bytes)
            | (Value::Null, _)
            | (Value::Text(_), DataType::Text) => Ok(()),

            _ => Err(format!(
                "Type mismatch: {self:?} cannot be stored as {data_type:?}"
            )),
        }
    }
}

impl From<i64> for Value {
    fn from(value: i64) -> Self {
        Self::Int64(value)
    }
}

impl From<&str> for Value {
    fn from(value: &str) -> Self {
        Self::Text(value.to_string())
    }
}

impl From<f64> for Value {
    fn from(value: f64) -> Self {
        Self::Float64(value)
    }
}

impl From<bool> for Value {
    fn from(value: bool) -> Self {
        Self::Bool(value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(text: &str) -> Result<Value, String> {
        Value::Text(text.to_string()).coerce_to(&DataType::TextSet)
    }

    fn set(elements: &[&str]) -> Value {
        Value::TextSet(elements.iter().map(|e| e.to_string()).collect())
    }

    #[test]
    fn test_set_literal_parses() {
        assert_eq!(parse("{}"), Ok(set(&[])));
        assert_eq!(parse(" { } "), Ok(set(&[])));
        assert_eq!(parse("{a,b}"), Ok(set(&["a", "b"])));
        assert_eq!(parse("{b,a,b,a}"), Ok(set(&["a", "b"])));
        assert_eq!(parse("{  a b ,\tc  }"), Ok(set(&["a b", "c"])));
        assert_eq!(parse(r#"{"a,b","c d"," e ","","{","}"}"#), {
            Ok(set(&["a,b", "c d", " e ", "", "{", "}"]))
        });
        assert_eq!(parse(r#"{"say \"hi\"","back\\slash"}"#), {
            Ok(set(&["say \"hi\"", "back\\slash"]))
        });
        assert_eq!(parse(r"{a\,b,c\ }"), Ok(set(&["a,b", "c "])));
        assert_eq!(
            parse(r#"{"NULL",nullable}"#),
            Ok(set(&["NULL", "nullable"]))
        );
        assert_eq!(parse(r#"{"a" , "a"}"#), Ok(set(&["a"])));
    }

    #[test]
    fn test_malformed_set_literals_are_refused() {
        for text in [
            "", "a,b", "a", "{a", "a}", "{a}}", "{a}b", "{a,{b}}", "{{a}}", "{NULL}", "{null}",
            "{a,NULL}", "{a,}", "{,a}", "{,}", "{a,,b}", "{a b\"c}", "{\"a}", "{\"a\"b}", "{a\\",
            "{\"a\\",
        ] {
            let error = parse(text).unwrap_err();
            assert!(error.starts_with("Type mismatch"), "{text}: {error}");
        }
    }

    #[test]
    fn test_a_set_prints_as_postgres_prints_an_array() {
        assert_eq!(set(&[]).to_string(), "{}");
        assert_eq!(set(&["b", "a"]).to_string(), "{a,b}");
        assert_eq!(
            set(&[
                "", "a b", "x,y", "{", "}", "q\"", "s\\", "NULL", "null", "ok"
            ])
            .to_string(),
            r#"{"","NULL","a b","null",ok,"q\"","s\\","x,y","{","}"}"#
        );
    }

    #[test]
    fn test_a_printed_set_parses_back() {
        let elements = [
            "",
            " ",
            "a",
            "A b",
            " lead",
            "trail ",
            "x,y",
            "{",
            "}",
            "{a}",
            "\"",
            "\\",
            "\\\"",
            "NULL",
            "null",
            "Null",
            "tab\t",
            "new\nline",
            "é ü",
            "a\u{a0}b",
        ];
        for element in elements {
            let value = set(&[element]);
            assert_eq!(parse(&value.to_string()), Ok(value.clone()), "{value}");
        }
        let all = set(&elements);
        assert_eq!(parse(&all.to_string()), Ok(all));
    }

    #[test]
    fn test_only_text_is_read_as_a_set() {
        assert!(Value::Int64(1).coerce_to(&DataType::TextSet).is_err());
        assert_eq!(set(&["a"]).coerce_to(&DataType::TextSet), Ok(set(&["a"])));
        assert_eq!(Value::Null.coerce_to(&DataType::TextSet), Ok(Value::Null));
    }
}
