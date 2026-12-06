//! Statement splitting and the small hand-written parser for statements sqlparser does not
//! handle (see `docs/ARCHITECTURE.md` §10.1).

use thiserror::Error;

#[derive(Debug, Error, PartialEq)]
pub enum ParseError {
    #[error("unterminated quoted string or identifier")]
    UnterminatedQuote,
    #[error("unterminated block comment")]
    UnterminatedComment,
    #[error("unsupported statement: {0}")]
    Unsupported(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Statement {
    /// `show deployments`
    ShowDeployments,
    /// `show tasks`
    ShowTasks,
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
        ["show", "deployments"] => Ok(Statement::ShowDeployments),
        ["show", "tasks"] => Ok(Statement::ShowTasks),
        _ => Err(ParseError::Unsupported(sql.to_string())),
    }
}
