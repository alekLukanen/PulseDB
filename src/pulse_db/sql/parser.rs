//! Statement splitting and the small hand-written parser for statements sqlparser does not
//! handle (see `docs/ARCHITECTURE.md` §10.1).

use sqlparser::ast::{Expr, Ident, Query};
use sqlparser::dialect::GenericDialect;
use sqlparser::keywords::Keyword;
use sqlparser::parser::{Parser, ParserError};
use sqlparser::tokenizer::Token;
use thiserror::Error;

#[derive(Debug, Error, PartialEq)]
pub enum ParseError {
    #[error("unterminated quoted string or identifier")]
    UnterminatedQuote,
    #[error("unterminated block comment")]
    UnterminatedComment,
    #[error("unsupported statement: {0}")]
    Unsupported(String),
    #[error("syntax error: {0}")]
    Syntax(String),
    #[error("name {0} is reserved (names starting with __ are reserved)")]
    ReservedName(String),
}

impl From<ParserError> for ParseError {
    fn from(err: ParserError) -> Self {
        let message = match err {
            ParserError::TokenizerError(m) | ParserError::ParserError(m) => m,
            ParserError::RecursionLimitExceeded => "recursion limit exceeded".to_string(),
        };
        ParseError::Syntax(message)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Statement {
    /// `show deployments`
    ShowDeployments,
    /// `show tasks`
    ShowTasks,
    /// `deploy <function>(<args>) as <name>`. The args are unchecked expressions; the
    /// executor requires them to be literals matching the function's signature.
    Deploy {
        function: String,
        args: Vec<Expr>,
        name: String,
    },
    /// `drop deploy <name>`
    DropDeploy { name: String },
    /// `select ...`, parsed by sqlparser; the planner checks it against the v1 subset.
    Select(Box<Query>),
}

/// Splits `sql` into its `;`-separated statements, trimmed. Semicolons inside quoted strings,
/// quoted identifiers and comments do not split. Statements that are empty or hold only
/// comments are dropped.
pub fn split_statements(sql: &str) -> Result<Vec<String>, ParseError> {
    let mut statements = Vec::new();
    let mut current = String::new();
    // Whether `current` holds anything but whitespace and comments.
    let mut has_code = false;
    let mut chars = sql.chars().peekable();

    while let Some(c) = chars.next() {
        match c {
            ';' => {
                if has_code {
                    statements.push(current.trim().to_string());
                }
                current.clear();
                has_code = false;
            }
            '\'' | '"' | '`' => {
                has_code = true;
                current.push(c);
                loop {
                    let Some(q) = chars.next() else {
                        return Err(ParseError::UnterminatedQuote);
                    };
                    current.push(q);
                    if q == c {
                        // A doubled quote is an escaped quote.
                        if chars.peek() == Some(&c) {
                            current.push(chars.next().unwrap_or(c));
                            continue;
                        }
                        break;
                    }
                }
            }
            '-' if chars.peek() == Some(&'-') => {
                // Line comment: dropped up to (not including) the newline.
                for n in chars.by_ref() {
                    if n == '\n' {
                        current.push('\n');
                        break;
                    }
                }
            }
            '/' if chars.peek() == Some(&'*') => {
                chars.next();
                let mut prev = '\0';
                let mut closed = false;
                for n in chars.by_ref() {
                    if prev == '*' && n == '/' {
                        closed = true;
                        break;
                    }
                    prev = n;
                }
                if !closed {
                    return Err(ParseError::UnterminatedComment);
                }
                current.push(' ');
            }
            c => {
                if !c.is_whitespace() {
                    has_code = true;
                }
                current.push(c);
            }
        }
    }
    if has_code {
        statements.push(current.trim().to_string());
    }
    Ok(statements)
}

/// Parses one statement (without its trailing `;`). Keywords are case-insensitive.
pub fn parse_statement(sql: &str) -> Result<Statement, ParseError> {
    let words: Vec<String> = sql.split_whitespace().map(str::to_lowercase).collect();
    let words: Vec<&str> = words.iter().map(String::as_str).collect();
    match words.as_slice() {
        ["deploy", ..] => parse_deploy(sql),
        ["drop", "deploy", ..] => parse_drop_deploy(sql),
        ["show", "deployments"] => Ok(Statement::ShowDeployments),
        ["show", "tasks"] => Ok(Statement::ShowTasks),
        [first, ..] if first.starts_with("select") => parse_select(sql),
        _ => Err(ParseError::Unsupported(sql.to_string())),
    }
}

/// `deploy <function>(<expr>, ...) as <name>`; the args are parsed by sqlparser.
fn parse_deploy(sql: &str) -> Result<Statement, ParseError> {
    let dialect = GenericDialect {};
    let mut parser = Parser::new(&dialect).try_with_sql(sql)?;
    expect_word(&mut parser, "deploy")?;
    let function = name(parser.parse_identifier()?)?;
    parser.expect_token(&Token::LParen)?;
    let args = if parser.consume_token(&Token::RParen) {
        Vec::new()
    } else {
        let args = parser.parse_comma_separated(Parser::parse_expr)?;
        parser.expect_token(&Token::RParen)?;
        args
    };
    parser.expect_keyword_is(Keyword::AS)?;
    let name = name(parser.parse_identifier()?)?;
    expect_end(&mut parser)?;
    Ok(Statement::Deploy {
        function,
        args,
        name,
    })
}

/// `select ...`: one sqlparser query.
fn parse_select(sql: &str) -> Result<Statement, ParseError> {
    let dialect = GenericDialect {};
    let mut statements = Parser::parse_sql(&dialect, sql)?;
    match (statements.pop(), statements.is_empty()) {
        (Some(sqlparser::ast::Statement::Query(query)), true) => Ok(Statement::Select(query)),
        _ => Err(ParseError::Unsupported(sql.to_string())),
    }
}

/// `drop deploy <name>`
fn parse_drop_deploy(sql: &str) -> Result<Statement, ParseError> {
    let dialect = GenericDialect {};
    let mut parser = Parser::new(&dialect).try_with_sql(sql)?;
    expect_word(&mut parser, "drop")?;
    expect_word(&mut parser, "deploy")?;
    let name = name(parser.parse_identifier()?)?;
    expect_end(&mut parser)?;
    Ok(Statement::DropDeploy { name })
}

/// Consumes the unquoted word `word` (case-insensitive).
fn expect_word(parser: &mut Parser, word: &str) -> Result<(), ParseError> {
    let token = parser.next_token();
    match &token.token {
        Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case(word) => Ok(()),
        other => Err(ParseError::Syntax(format!(
            "expected {}, found: {}",
            word.to_uppercase(),
            other
        ))),
    }
}

fn expect_end(parser: &mut Parser) -> Result<(), ParseError> {
    match parser.next_token().token {
        Token::EOF => Ok(()),
        other => Err(ParseError::Syntax(format!(
            "expected end of statement, found: {other}"
        ))),
    }
}

/// An identifier as a name: unquoted identifiers are lowercased; names starting with `__` are
/// reserved. String literals are not names.
fn name(ident: Ident) -> Result<String, ParseError> {
    let name = match ident.quote_style {
        None => ident.value.to_lowercase(),
        Some('\'') => {
            return Err(ParseError::Syntax(format!(
                "expected a name, found: {ident}"
            )))
        }
        Some(_) => ident.value,
    };
    if name.starts_with("__") {
        return Err(ParseError::ReservedName(name));
    }
    Ok(name)
}
