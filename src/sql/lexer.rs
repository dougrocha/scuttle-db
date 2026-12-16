use std::{borrow::Cow, str::FromStr};

use miette::{IntoDiagnostic, Result, miette};

use crate::sql::ast::keyword::Keyword;

/// A token in the SQL language.
#[derive(Debug, PartialEq)]
pub enum Token<'a> {
    /// SQL keyword (SELECT, FROM, WHERE, etc.)
    Keyword(Keyword),

    /// Literals
    Identifier(Cow<'a, str>),
    Integer(i64),
    Float(f64),
    String(Cow<'a, str>),

    Comma,
    SemiColon,
    Equal,
    NotEqual,
    GreaterThan,
    LessThan,
    GreaterThanEqual,
    LessThanEqual,
    LeftParen,
    RightParen,
    Asterisk,
    Plus,
    Minus,
    Slash,
}

/// SQL lexer that tokenizes a query string.
#[derive(Clone, Copy)]
pub struct Lexer<'a> {
    /// The complete original query string
    #[allow(dead_code)]
    whole: &'a str,

    /// The remaining portion to tokenize
    rest: &'a str,

    /// Current byte position
    position: usize,
}

impl<'src> Lexer<'src> {
    /// Creates a new lexer for the given SQL query string.
    pub fn new(input: &'src str) -> Self {
        Self {
            whole: input,
            rest: input,
            position: 0,
        }
    }

    /// Advances the lexer past whitespace and `--` comments, which run to the end of
    /// their line.
    fn skip_whitespace_and_comments(&mut self) {
        loop {
            let rest = self.rest.trim_start();
            self.position += self.rest.len() - rest.len();
            self.rest = rest;

            if !rest.starts_with("--") {
                return;
            }
            let end = rest.find('\n').unwrap_or(rest.len());
            self.position += end;
            self.rest = &rest[end..];
        }
    }

    /// Consumes a symbol, assumes we have peeked ahead.
    ///
    /// Only consume one symbol
    fn consume_symbol(&mut self, token: Token<'src>) -> Token<'src> {
        let char_len = self.rest.chars().next().unwrap().len_utf8();
        self.rest = &self.rest[char_len..];
        self.position += char_len;

        token
    }

    /// Consumes a word (identifier or keyword) from the input.
    fn consume_word(&mut self) -> Option<&'src str> {
        if self.rest.is_empty() {
            return None;
        }

        let word_index = self
            .rest
            .find(|c: char| {
                c.is_whitespace()
                    || matches!(
                        c,
                        ',' | ';' | '=' | '*' | '/' | '+' | '-' | '(' | ')' | '<' | '>' | '!'
                    )
            })
            .unwrap_or(self.rest.len());

        let word = &self.rest[..word_index];
        self.position += word_index;
        self.rest = &self.rest[word_index..];

        if word.is_empty() { None } else { Some(word) }
    }

    /// Consumes quoted text, starting at its opening quote.
    ///
    /// A doubled quote inside stands for one quote, so `'it''s'` reads as `it's`.
    ///
    /// # Errors
    ///
    /// Returns an error, and skips the rest of the input, when the closing quote is
    /// missing.
    fn consume_string(&mut self, quote: char) -> Result<Cow<'src, str>> {
        let start = self.position;
        let body = &self.rest[quote.len_utf8()..];
        let mut doubled = false;
        let mut searched = 0;

        while let Some(found) = body[searched..].find(quote) {
            let end = searched + found;
            let after = end + quote.len_utf8();
            if body[after..].starts_with(quote) {
                doubled = true;
                searched = after + quote.len_utf8();
                continue;
            }

            self.position += quote.len_utf8() + after;
            self.rest = &body[after..];
            let text = &body[..end];
            return Ok(if doubled {
                let quote = quote.to_string();
                Cow::from(text.replace(&quote.repeat(2), &quote))
            } else {
                Cow::from(text)
            });
        }

        self.position += self.rest.len();
        self.rest = "";
        Err(miette!(
            "Missing closing {quote} for the text that starts at position {start}"
        ))
    }

    /// Consumes a numeric literal from the input.
    ///
    /// Reads digits and optional decimal point.
    fn consume_number(&mut self) -> Result<Token<'src>> {
        let mut is_float = false;

        let number_end = self
            .rest
            .find(|c: char| {
                if c == '.' {
                    is_float = true;
                }

                !c.is_ascii_digit() && c != '.'
            })
            .unwrap_or(self.rest.len());

        let number_str = &self.rest[..number_end];
        self.position += number_end;
        self.rest = &self.rest[number_end..];

        let token = if is_float {
            let float = number_str.parse::<f64>().into_diagnostic()?;
            Token::Float(float)
        } else {
            let int = number_str.parse::<i64>().into_diagnostic()?;
            Token::Integer(int)
        };

        Ok(token)
    }
}

impl<'a> Iterator for Lexer<'a> {
    type Item = Result<Token<'a>>;

    fn next(&mut self) -> Option<Self::Item> {
        self.skip_whitespace_and_comments();

        if self.rest.is_empty() {
            return None;
        }

        let char = self.rest.chars().next()?;

        let token = match char {
            '(' => Ok(self.consume_symbol(Token::LeftParen)),
            ')' => Ok(self.consume_symbol(Token::RightParen)),
            ',' => Ok(self.consume_symbol(Token::Comma)),
            '+' => Ok(self.consume_symbol(Token::Plus)),
            '-' => Ok(self.consume_symbol(Token::Minus)),
            '*' => Ok(self.consume_symbol(Token::Asterisk)),
            '/' => Ok(self.consume_symbol(Token::Slash)),
            ';' => Ok(self.consume_symbol(Token::SemiColon)),
            '=' => Ok(self.consume_symbol(Token::Equal)),
            '<' => {
                if self.rest.len() > 1 && self.rest.chars().nth(1) == Some('=') {
                    self.rest = &self.rest[2..];
                    self.position += 2;
                    Ok(Token::LessThanEqual)
                } else {
                    Ok(self.consume_symbol(Token::LessThan))
                }
            }
            '>' => {
                if self.rest.len() > 1 && self.rest.chars().nth(1) == Some('=') {
                    self.rest = &self.rest[2..];
                    self.position += 2;
                    Ok(Token::GreaterThanEqual)
                } else {
                    Ok(self.consume_symbol(Token::GreaterThan))
                }
            }
            '!' => {
                if self.rest.len() > 1 && self.rest.chars().nth(1) == Some('=') {
                    self.rest = &self.rest[2..];
                    self.position += 2;
                    Ok(Token::NotEqual)
                } else {
                    Err(miette!(
                        "Unexpected character '{}' at position {}",
                        char,
                        self.position
                    ))
                }
            }
            '\'' => self.consume_string(char).map(Token::String),
            '"' => self.consume_string(char).map(Token::Identifier),
            _ if char.is_ascii_digit() => {
                let num_token = self.consume_number();
                match num_token {
                    Ok(num) => Ok(num),
                    Err(err) => Err(err),
                }
            }
            // As in Postgres, an identifier may start with a letter or _
            _ if char.is_alphabetic() || char == '_' => {
                let word = self.consume_word()?;

                if let Ok(kw) = Keyword::from_str(word) {
                    return Some(Ok(Token::Keyword(kw)));
                }

                let token = Token::Identifier(Cow::from(word));

                Ok(token)
            }
            _ => Err(miette!(
                "Unexpected character '{}' at position {}",
                char,
                self.position
            )),
        };

        Some(token)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn assert_token_eq(actual: Option<Result<Token>>, expected: Token) {
        match actual {
            Some(Ok(token)) => assert_eq!(token, expected),
            _ => panic!("Expected token {expected:?}, got {actual:?}"),
        }
    }

    #[test]
    fn test_lexer() {
        let mut lexer = Lexer::new("SELECT * FROM users");

        assert_token_eq(lexer.next(), Token::Keyword(Keyword::Select));
        assert_token_eq(lexer.next(), Token::Asterisk);
        assert_token_eq(lexer.next(), Token::Keyword(Keyword::From));
        assert_token_eq(lexer.next(), Token::Identifier(Cow::from("users")));
        assert!(lexer.next().is_none());
    }

    #[test]
    fn test_lexer_with_spaces() {
        let mut lexer = Lexer::new("  SELECT   *  FROM    users  ");

        assert_token_eq(lexer.next(), Token::Keyword(Keyword::Select));
        assert_token_eq(lexer.next(), Token::Asterisk);
        assert_token_eq(lexer.next(), Token::Keyword(Keyword::From));
        assert_token_eq(lexer.next(), Token::Identifier(Cow::from("users")));
        assert!(lexer.next().is_none());
    }

    #[test]
    fn test_lexer_with_columns() {
        let mut lexer = Lexer::new("SELECT id, name, email FROM users");

        assert_token_eq(lexer.next(), Token::Keyword(Keyword::Select));
        assert_token_eq(lexer.next(), Token::Identifier(Cow::from("id")));
        assert_token_eq(lexer.next(), Token::Comma);
        assert_token_eq(lexer.next(), Token::Identifier(Cow::from("name")));
        assert_token_eq(lexer.next(), Token::Comma);
        assert_token_eq(lexer.next(), Token::Identifier(Cow::from("email")));
        assert_token_eq(lexer.next(), Token::Keyword(Keyword::From));
        assert_token_eq(lexer.next(), Token::Identifier(Cow::from("users")));
        assert!(lexer.next().is_none());
    }

    #[test]
    fn test_lexer_with_where() {
        let mut lexer = Lexer::new("SELECT id FROM users WHERE name = 'Alice'");

        assert_token_eq(lexer.next(), Token::Keyword(Keyword::Select));
        assert_token_eq(lexer.next(), Token::Identifier(Cow::from("id")));
        assert_token_eq(lexer.next(), Token::Keyword(Keyword::From));
        assert_token_eq(lexer.next(), Token::Identifier(Cow::from("users")));
        assert_token_eq(lexer.next(), Token::Keyword(Keyword::Where));
        assert_token_eq(lexer.next(), Token::Identifier(Cow::from("name")));
        assert_token_eq(lexer.next(), Token::Equal);
        assert_token_eq(lexer.next(), Token::String(Cow::from("Alice")));
        assert!(lexer.next().is_none());
    }

    #[test]
    fn test_lexer_with_as() {
        let mut lexer = Lexer::new(
            "SELECT id as \"userID\", name AS firstName FROM users WHERE name = 'Alice'",
        );

        assert_token_eq(lexer.next(), Token::Keyword(Keyword::Select));
        assert_token_eq(lexer.next(), Token::Identifier(Cow::from("id")));
        assert_token_eq(lexer.next(), Token::Keyword(Keyword::As));
        assert_token_eq(lexer.next(), Token::Identifier(Cow::from("userID")));
        assert_token_eq(lexer.next(), Token::Comma);
        assert_token_eq(lexer.next(), Token::Identifier(Cow::from("name")));
        assert_token_eq(lexer.next(), Token::Keyword(Keyword::As));
        assert_token_eq(lexer.next(), Token::Identifier(Cow::from("firstName")));
        assert_token_eq(lexer.next(), Token::Keyword(Keyword::From));
        assert_token_eq(lexer.next(), Token::Identifier(Cow::from("users")));
        assert_token_eq(lexer.next(), Token::Keyword(Keyword::Where));
        assert_token_eq(lexer.next(), Token::Identifier(Cow::from("name")));
        assert_token_eq(lexer.next(), Token::Equal);
        assert_token_eq(lexer.next(), Token::String(Cow::from("Alice")));
        assert!(lexer.next().is_none());
    }

    #[test]
    fn test_lexer_with_is() {
        let mut lexer = Lexer::new("SELECT email IS NULL FROM users");

        assert_token_eq(lexer.next(), Token::Keyword(Keyword::Select));
        assert_token_eq(lexer.next(), Token::Identifier(Cow::from("email")));
        assert_token_eq(lexer.next(), Token::Keyword(Keyword::Is));
        assert_token_eq(lexer.next(), Token::Keyword(Keyword::Null));
        assert_token_eq(lexer.next(), Token::Keyword(Keyword::From));
        assert_token_eq(lexer.next(), Token::Identifier(Cow::from("users")));
        assert!(lexer.next().is_none());
    }

    #[test]
    fn test_number() {
        let mut lexer = Lexer::new("5.0 5");

        let mut peek = lexer.peekable();
        println!("Peek: {:?}", peek.peek());

        assert_token_eq(lexer.next(), Token::Float(5.0));
        assert_token_eq(lexer.next(), Token::Integer(5));

        assert!(lexer.next().is_none());
    }

    #[test]
    fn test_doubled_quotes_are_one_quote() {
        let mut lexer = Lexer::new(r#"'it''s' '' '''' "a""b" 'x'"#);

        assert_token_eq(lexer.next(), Token::String(Cow::from("it's")));
        assert_token_eq(lexer.next(), Token::String(Cow::from("")));
        assert_token_eq(lexer.next(), Token::String(Cow::from("'")));
        assert_token_eq(lexer.next(), Token::Identifier(Cow::from("a\"b")));
        assert_token_eq(lexer.next(), Token::String(Cow::from("x")));
        assert!(lexer.next().is_none());
    }

    #[test]
    fn test_unterminated_quotes_are_an_error() {
        for input in ["'bad", "'", "'it''", "\"bad", "'café"] {
            let mut lexer = Lexer::new(input);

            let error = lexer.next().unwrap().unwrap_err().to_string();
            assert!(error.contains("at position 0"), "{input}: {error}");
            assert!(lexer.next().is_none(), "{input}");
        }
    }

    #[test]
    fn test_non_ascii_strings() {
        let mut lexer = Lexer::new("'café 🦀' 'b'");

        assert_token_eq(lexer.next(), Token::String(Cow::from("café 🦀")));
        assert_token_eq(lexer.next(), Token::String(Cow::from("b")));
        assert!(lexer.next().is_none());
    }

    #[test]
    fn test_comments_run_to_the_end_of_the_line() {
        let mut lexer = Lexer::new("-- first; it's\n  -- second\nid--end\n, '--text' - 1 --");

        assert_token_eq(lexer.next(), Token::Identifier(Cow::from("id")));
        assert_token_eq(lexer.next(), Token::Comma);
        assert_token_eq(lexer.next(), Token::String(Cow::from("--text")));
        assert_token_eq(lexer.next(), Token::Minus);
        assert_token_eq(lexer.next(), Token::Integer(1));
        assert!(lexer.next().is_none());
    }
}
