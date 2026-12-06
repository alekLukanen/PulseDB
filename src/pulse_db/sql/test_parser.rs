use super::parser::*;

#[test]
fn splits_statements_and_drops_empty_ones() {
    let sql = "show deployments;\n  show tasks ;; -- trailing comment\n";
    assert_eq!(
        split_statements(sql).unwrap(),
        vec!["show deployments".to_string(), "show tasks".to_string()]
    );
}

#[test]
fn last_statement_needs_no_semicolon() {
    assert_eq!(
        split_statements("show tasks").unwrap(),
        vec!["show tasks".to_string()]
    );
    assert!(
        split_statements("  -- only a comment\n /* and another; */ ")
            .unwrap()
            .is_empty()
    );
}

#[test]
fn semicolons_in_quotes_and_comments_do_not_split() {
    let sql = "select 'a;b''c' from \"x;y\"; /* c; */ show tasks -- x;y\n;";
    assert_eq!(
        split_statements(sql).unwrap(),
        vec![
            "select 'a;b''c' from \"x;y\"".to_string(),
            "show tasks".to_string()
        ]
    );
}

#[test]
fn unterminated_quote_or_comment_is_an_error() {
    assert_eq!(
        split_statements("select 'abc; show tasks;"),
        Err(ParseError::UnterminatedQuote)
    );
    assert_eq!(
        split_statements("show tasks; /* open"),
        Err(ParseError::UnterminatedComment)
    );
}

#[test]
fn parses_show_statements_case_insensitively() {
    assert_eq!(
        parse_statement("SHOW   Deployments").unwrap(),
        Statement::ShowDeployments
    );
    assert_eq!(
        parse_statement("show\ntasks").unwrap(),
        Statement::ShowTasks
    );
}

#[test]
fn other_statements_are_unsupported() {
    for sql in ["select 1", "show", "show tables", "show tasks extra"] {
        assert_eq!(
            parse_statement(sql),
            Err(ParseError::Unsupported(sql.to_string()))
        );
    }
    assert_eq!(
        ParseError::Unsupported("select 1".into()).to_string(),
        "unsupported statement: select 1"
    );
}
