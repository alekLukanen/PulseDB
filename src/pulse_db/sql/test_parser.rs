use sqlparser::ast::Expr;
use sqlparser::dialect::GenericDialect;
use sqlparser::parser::Parser;

use super::parser::*;

fn expr(sql: &str) -> Expr {
    Parser::new(&GenericDialect {})
        .try_with_sql(sql)
        .unwrap()
        .parse_expr()
        .unwrap()
}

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
    for sql in [
        "show",
        "show tables",
        "show tasks extra",
        "drop table t",
        "deployx f() as d",
    ] {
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

#[test]
fn parses_select_with_sqlparser() {
    let Statement::Select(query) =
        parse_statement("SELECT n FROM deploy.c WHERE n > 1 LIMIT 5").unwrap()
    else {
        panic!("expected a select");
    };
    assert_eq!(
        query.to_string(),
        "SELECT n FROM deploy.c WHERE n > 1 LIMIT 5"
    );
    assert!(matches!(
        parse_statement("select * from"),
        Err(ParseError::Syntax(_))
    ));
}

#[test]
fn parses_deploy_case_insensitively() {
    assert_eq!(
        parse_statement("DEPLOY Read_API(1000, '1 minute', interval '5' second) As Special_Stream")
            .unwrap(),
        Statement::Deploy {
            function: "read_api".into(),
            args: vec![
                expr("1000"),
                expr("'1 minute'"),
                expr("interval '5' second")
            ],
            name: "special_stream".into(),
        }
    );
    assert_eq!(
        parse_statement("deploy\n  counter( )\n as \"MyName\"").unwrap(),
        Statement::Deploy {
            function: "counter".into(),
            args: vec![],
            name: "MyName".into(),
        }
    );
}

#[test]
fn parses_drop_deploy_case_insensitively() {
    assert_eq!(
        parse_statement("Drop DEPLOY Special_Stream").unwrap(),
        Statement::DropDeploy {
            name: "special_stream".into()
        }
    );
}

#[test]
fn malformed_deploy_statements_are_syntax_errors() {
    for sql in [
        "deploy",
        "deploy f",
        "deploy f(1)",
        "deploy f(1) as",
        "deploy f(1 as d",
        "deploy f(1,) as d",
        "deploy f(1) d",
        "deploy f(1) as d extra",
        "deploy a.f(1) as d",
        "drop deploy",
        "drop deploy a b",
        "drop deploy 'a'",
    ] {
        let err = parse_statement(sql).unwrap_err();
        assert!(matches!(err, ParseError::Syntax(_)), "{sql}: {err:?}");
        assert!(err.to_string().starts_with("syntax error: "), "{err}");
    }
}

#[test]
fn reserved_names_are_rejected() {
    assert_eq!(
        parse_statement("deploy f() as __internal"),
        Err(ParseError::ReservedName("__internal".into()))
    );
    assert_eq!(
        parse_statement("drop deploy __x"),
        Err(ParseError::ReservedName("__x".into()))
    );
}
