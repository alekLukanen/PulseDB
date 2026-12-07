//! Statement splitting and the small hand-written parser for statements sqlparser does not
//! handle (see `docs/ARCHITECTURE.md` §10.1).

use sqlparser::ast::{
    Expr, FunctionArg, FunctionArgExpr, FunctionArguments, Ident, ObjectNamePart, Query,
    SelectItem, SetExpr, Value,
};
use sqlparser::dialect::GenericDialect;
use sqlparser::keywords::Keyword;
use sqlparser::parser::{Parser, ParserError};
use sqlparser::tokenizer::{Token, TokenWithSpan, Tokenizer};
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
    #[error("insert target must be deploy.<name>, got {0}")]
    InsertTarget(String),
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
    /// `show tables`
    ShowTables,
    /// `show queries`
    ShowQueries,
    /// `deploy <function>(<args>) as <name>`. The args are unchecked expressions; the
    /// executor requires them to be literals matching the function's signature.
    Deploy {
        function: String,
        args: Vec<Expr>,
        name: String,
    },
    /// `drop deploy <name>`
    DropDeploy { name: String },
    /// `drop table <name>`
    DropTable { name: String },
    /// `drop query <id>` (an id shown by `show queries`)
    DropQuery { id: String },
    /// `select ...`, parsed by sqlparser; the planner checks it against the v1 subset.
    Select(Box<Query>),
    /// `select deploy(<function>(<args>), '<name>') from <source> [where] [limit n]`: one
    /// deployment with one task per selected row. `query` is the statement's query with the
    /// projection replaced by the function's args (aliased `arg1`, `arg2`, ...), so planning it
    /// yields one column per arg; the planner checks it against the v1 subset.
    SelectDeploy {
        function: String,
        name: String,
        query: Box<Query>,
    },
    /// `insert into deploy.<deployment> [(columns)] values (...), ...`. The values are
    /// unchecked expressions; the executor requires literals matching the input schema.
    Insert {
        deployment: String,
        /// The column list; `None` when omitted (values are then positional).
        columns: Option<Vec<String>>,
        rows: Vec<Vec<Expr>>,
    },
    /// `insert into deploy.<deployment> [(columns)] [(]select ...[)]`: a streaming
    /// `StreamingInsert` query. `sql` is the statement text, recorded in the catalog.
    InsertSelect {
        deployment: String,
        /// The column list; `None` when omitted (output columns are then matched by name).
        columns: Option<Vec<String>>,
        query: Box<Query>,
        sql: String,
    },
    /// `create table <name> as [(]select ...[)]`: a streaming `CreateTableAs` query. `sql` is
    /// the statement text, recorded in the catalog.
    CreateTableAs {
        name: String,
        query: Box<Query>,
        sql: String,
    },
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
        ["drop", "table", ..] => parse_drop_table(sql),
        ["drop", "query", ..] => parse_drop_query(sql),
        ["insert", ..] => parse_insert(sql),
        ["show", "deployments"] => Ok(Statement::ShowDeployments),
        ["show", "tasks"] => Ok(Statement::ShowTasks),
        ["show", "tables"] => Ok(Statement::ShowTables),
        ["show", "queries"] => Ok(Statement::ShowQueries),
        ["create", "table", ..] => parse_create_table_as(sql),
        [first, ..] if first.starts_with("select") => parse_select(sql),
        _ => Err(ParseError::Unsupported(sql.to_string())),
    }
}

/// Parses `sql` with sqlparser's generic dialect, also accepting underscores between the
/// digits of a number (`10_000`), which the generic dialect does not. Underscores are kept in
/// the number's text.
pub fn parse_sql(sql: &str) -> Result<Vec<sqlparser::ast::Statement>, ParseError> {
    let dialect = GenericDialect {};
    Ok(parser_for(&dialect, sql)?.parse_statements()?)
}

/// A sqlparser parser over `sql` that accepts `10_000`-style numbers (see [`parse_sql`]).
fn parser_for<'a>(dialect: &'a GenericDialect, sql: &str) -> Result<Parser<'a>, ParseError> {
    let tokens = Tokenizer::new(dialect, sql)
        .tokenize_with_location()
        .map_err(ParserError::from)?;
    Ok(Parser::new(dialect).with_tokens_with_locations(merge_number_underscores(tokens)))
}

/// The generic dialect tokenizes `10_000` as the number `10` followed by the word `_000`;
/// joins such pairs back into one number.
fn merge_number_underscores(tokens: Vec<TokenWithSpan>) -> Vec<TokenWithSpan> {
    let mut merged: Vec<TokenWithSpan> = Vec::with_capacity(tokens.len());
    for token in tokens {
        if let (Some(prev), Token::Word(word)) = (merged.last_mut(), &token.token) {
            if let Token::Number(text, long) = &prev.token {
                if !*long
                    && word.quote_style.is_none()
                    && text.ends_with(|c: char| c.is_ascii_digit())
                    && is_digit_groups(&word.value)
                {
                    prev.token = Token::Number(format!("{text}{}", word.value), false);
                    prev.span = prev.span.union(&token.span);
                    continue;
                }
            }
        }
        merged.push(token);
    }
    merged
}

/// Whether `s` is one or more `_<digits>` groups, as in `_000_000`.
fn is_digit_groups(s: &str) -> bool {
    s.starts_with('_')
        && s.split('_')
            .skip(1)
            .all(|group| !group.is_empty() && group.bytes().all(|b| b.is_ascii_digit()))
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
        (Some(sqlparser::ast::Statement::Query(query)), true) => select_deploy(query),
        _ => Err(ParseError::Unsupported(sql.to_string())),
    }
}

/// Turns `select deploy(f(args), 'name') from ...` into [`Statement::SelectDeploy`]; other
/// queries are [`Statement::Select`]. `deploy(...)` anywhere but as the only select item is an
/// error.
fn select_deploy(mut query: Box<Query>) -> Result<Statement, ParseError> {
    let SetExpr::Select(select) = query.body.as_mut() else {
        return Ok(Statement::Select(query));
    };
    let deploy_calls = select
        .projection
        .iter()
        .filter(|item| select_item_expr(item).is_some_and(is_deploy_call))
        .count();
    if deploy_calls == 0 {
        return Ok(Statement::Select(query));
    }
    let [item] = select.projection.as_slice() else {
        return Err(ParseError::Syntax(
            "deploy(...) must be the only select item".to_string(),
        ));
    };
    let Some(Expr::Function(deploy)) = select_item_expr(item) else {
        return Err(ParseError::Syntax(
            "deploy(...) must be the only select item".to_string(),
        ));
    };
    let usage = || {
        ParseError::Syntax(format!(
            "expected deploy(<function>(<args>), '<name>'), found: {deploy}"
        ))
    };
    let args = match &deploy.args {
        FunctionArguments::List(list)
            if list.duplicate_treatment.is_none() && list.clauses.is_empty() =>
        {
            unnamed_args(&list.args).ok_or_else(usage)?
        }
        _ => return Err(usage()),
    };
    if deploy.filter.is_some() || deploy.over.is_some() || !deploy.within_group.is_empty() {
        return Err(usage());
    }
    let [Expr::Function(call), name_expr] = args.as_slice() else {
        return Err(usage());
    };
    let name = match name_expr {
        Expr::Value(v) => match &v.value {
            Value::SingleQuotedString(name) => name.clone(),
            _ => return Err(usage()),
        },
        _ => return Err(usage()),
    };
    if name.is_empty() {
        return Err(ParseError::Syntax("deployment name is empty".to_string()));
    }
    if name.starts_with("__") {
        return Err(ParseError::ReservedName(name));
    }
    let function = match call.name.0.as_slice() {
        [ObjectNamePart::Identifier(ident)] => self::name(ident.clone())?,
        _ => return Err(usage()),
    };
    let call_args = match &call.args {
        FunctionArguments::None => Vec::new(),
        FunctionArguments::List(list)
            if list.duplicate_treatment.is_none() && list.clauses.is_empty() =>
        {
            unnamed_args(&list.args).ok_or_else(usage)?
        }
        _ => return Err(usage()),
    };
    if call.filter.is_some() || call.over.is_some() || !call.within_group.is_empty() {
        return Err(usage());
    }
    select.projection = call_args
        .into_iter()
        .enumerate()
        .map(|(i, expr)| SelectItem::ExprWithAlias {
            expr,
            alias: Ident::new(format!("arg{}", i + 1)),
        })
        .collect();
    Ok(Statement::SelectDeploy {
        function,
        name,
        query,
    })
}

fn select_item_expr(item: &SelectItem) -> Option<&Expr> {
    match item {
        SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. } => Some(expr),
        _ => None,
    }
}

/// Whether `expr` is a call of the scalar function `deploy`.
fn is_deploy_call(expr: &Expr) -> bool {
    match expr {
        Expr::Function(f) => matches!(
            f.name.0.as_slice(),
            [ObjectNamePart::Identifier(ident)]
                if ident.quote_style.is_none() && ident.value.eq_ignore_ascii_case("deploy")
        ),
        _ => false,
    }
}

/// The args as expressions, if they are all unnamed expressions.
fn unnamed_args(args: &[FunctionArg]) -> Option<Vec<Expr>> {
    args.iter()
        .map(|arg| match arg {
            FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => Some(expr.clone()),
            _ => None,
        })
        .collect()
}

/// `insert into deploy.<name> [(col, ...)] values (expr, ...), ...`, or
/// `insert into deploy.<name> [(col, ...)] [(]select ...[)]` (a streaming insert). Numbers in
/// the query may contain `_` (`batch(deploy.c, 10_000, '5 seconds')`).
fn parse_insert(sql: &str) -> Result<Statement, ParseError> {
    let dialect = GenericDialect {};
    let mut parser = parser_for(&dialect, sql)?;
    expect_word(&mut parser, "insert")?;
    expect_word(&mut parser, "into")?;
    let target = parser.parse_object_name(false)?;
    let deployment = match target.0.as_slice() {
        [schema, table] => match (schema.as_ident(), table.as_ident()) {
            (Some(schema), Some(table))
                if schema.quote_style.is_none() && schema.value.eq_ignore_ascii_case("deploy") =>
            {
                name(table.clone())?
            }
            _ => return Err(ParseError::InsertTarget(target.to_string())),
        },
        _ => return Err(ParseError::InsertTarget(target.to_string())),
    };
    // `(` starts a column list unless it opens a parenthesized query, as in `insert into t (select ...)`.
    let columns = if parser.peek_token().token == Token::LParen
        && !matches!(
            &parser.peek_nth_token(1).token,
            Token::Word(w) if w.keyword == Keyword::SELECT || w.keyword == Keyword::WITH
        ) {
        parser.expect_token(&Token::LParen)?;
        let idents = parser.parse_comma_separated(|p| p.parse_identifier())?;
        parser.expect_token(&Token::RParen)?;
        Some(
            idents
                .into_iter()
                .map(name)
                .collect::<Result<Vec<_>, _>>()?,
        )
    } else {
        None
    };
    if !parser.parse_keyword(Keyword::VALUES) {
        let query = select_query(parser.parse_query()?, "insert ... select")?;
        expect_end(&mut parser)?;
        return Ok(Statement::InsertSelect {
            deployment,
            columns,
            query,
            sql: sql.to_string(),
        });
    }
    let rows = parser.parse_comma_separated(|p| {
        p.expect_token(&Token::LParen)?;
        let row = p.parse_comma_separated(Parser::parse_expr)?;
        p.expect_token(&Token::RParen)?;
        Ok(row)
    })?;
    expect_end(&mut parser)?;
    Ok(Statement::Insert {
        deployment,
        columns,
        rows,
    })
}

/// `query` with redundant parentheses removed: `(select ...)` parses as a query whose body is
/// the parenthesised query, which is unwrapped when the outer query adds nothing (no
/// `order by`, `limit`, ...). Errors unless the result is a plain `select`; `what` names the
/// statement in the error.
fn select_query(mut query: Box<Query>, what: &str) -> Result<Box<Query>, ParseError> {
    while let SetExpr::Query(inner) = query.body.as_ref() {
        if query.to_string() != format!("({inner})") {
            break;
        }
        query = inner.clone();
    }
    if !matches!(query.body.as_ref(), SetExpr::Select(_)) {
        return Err(ParseError::Unsupported(format!(
            "{what} requires a select query, got: {query}"
        )));
    }
    Ok(query)
}

/// `create table <name> as (select ...)`; the parentheses around the query are optional.
/// Numbers in the query may contain `_` (`batch(deploy.x, 10_000, '5 seconds')`).
fn parse_create_table_as(sql: &str) -> Result<Statement, ParseError> {
    let dialect = GenericDialect {};
    let mut parser = parser_for(&dialect, sql)?;
    expect_word(&mut parser, "create")?;
    expect_word(&mut parser, "table")?;
    let table = name(parser.parse_identifier()?)?;
    parser.expect_keyword_is(Keyword::AS)?;
    let query = parser.parse_query()?;
    expect_end(&mut parser)?;
    let query = select_query(query, "create table ... as")?;
    Ok(Statement::CreateTableAs {
        name: table,
        query,
        sql: sql.to_string(),
    })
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

/// `drop table <name>`
fn parse_drop_table(sql: &str) -> Result<Statement, ParseError> {
    let dialect = GenericDialect {};
    let mut parser = Parser::new(&dialect).try_with_sql(sql)?;
    expect_word(&mut parser, "drop")?;
    expect_word(&mut parser, "table")?;
    let name = name(parser.parse_identifier()?)?;
    expect_end(&mut parser)?;
    Ok(Statement::DropTable { name })
}

/// `drop query <id>`. Query ids are short hex strings that may start with a digit, so the id
/// is one word (or a quoted string or identifier), taken as written apart from case.
fn parse_drop_query(sql: &str) -> Result<Statement, ParseError> {
    let mut words = sql.split_whitespace().skip(2);
    let id = match (words.next(), words.next()) {
        (Some(id), None) => id,
        (None, _) => {
            return Err(ParseError::Syntax(
                "expected a query id after DROP QUERY".to_string(),
            ))
        }
        (Some(_), Some(extra)) => {
            return Err(ParseError::Syntax(format!(
                "expected end of statement, found: {extra}"
            )))
        }
    };
    let unquoted = ['\'', '"', '`']
        .into_iter()
        .find_map(|q| {
            id.strip_prefix(q)
                .and_then(|rest| rest.strip_suffix(q))
                .map(str::to_string)
        })
        .unwrap_or_else(|| id.to_lowercase());
    if unquoted.is_empty()
        || !unquoted
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
    {
        return Err(ParseError::Syntax(format!("invalid query id: {id}")));
    }
    Ok(Statement::DropQuery { id: unquoted })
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
pub(crate) fn name(ident: Ident) -> Result<String, ParseError> {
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
