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
    assert_eq!(
        parse_statement("SHOW Tables").unwrap(),
        Statement::ShowTables
    );
    assert_eq!(
        parse_statement("show queries").unwrap(),
        Statement::ShowQueries
    );
}

#[test]
fn other_statements_are_unsupported() {
    for sql in [
        "show",
        "show tables extra",
        "show tasks extra",
        "drop tables t",
        "drop queries q",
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
fn parses_drop_table_and_drop_query() {
    assert_eq!(
        parse_statement("DROP Table Evens").unwrap(),
        Statement::DropTable {
            name: "evens".into()
        }
    );
    assert_eq!(
        parse_statement("drop table \"Mixed\"").unwrap(),
        Statement::DropTable {
            name: "Mixed".into()
        }
    );
    assert_eq!(
        parse_statement("Drop QUERY 0a1B2c3d").unwrap(),
        Statement::DropQuery {
            id: "0a1b2c3d".into()
        }
    );
    assert_eq!(
        parse_statement("drop query 'abc123'").unwrap(),
        Statement::DropQuery {
            id: "abc123".into()
        }
    );
    assert_eq!(
        parse_statement("drop table __x"),
        Err(ParseError::ReservedName("__x".into()))
    );
}

#[test]
fn malformed_drop_table_and_drop_query_are_syntax_errors() {
    for sql in [
        "drop table",
        "drop table a b",
        "drop table 'a'",
        "drop query",
        "drop query a b",
        "drop query a;b",
        "drop query ''",
    ] {
        let err = parse_statement(sql).unwrap_err();
        assert!(matches!(err, ParseError::Syntax(_)), "{sql}: {err:?}");
    }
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

#[test]
fn parses_insert_values() {
    assert_eq!(
        parse_statement("INSERT INTO Deploy.Echo (ID, \"Msg\") VALUES (1, 'a'), (2, null)"),
        Ok(Statement::Insert {
            deployment: "echo".into(),
            columns: Some(vec!["id".into(), "Msg".into()]),
            rows: vec![vec![expr("1"), expr("'a'")], vec![expr("2"), expr("null")]],
        })
    );
    assert_eq!(
        parse_statement("insert into deploy.e values (-1)"),
        Ok(Statement::Insert {
            deployment: "e".into(),
            columns: None,
            rows: vec![vec![expr("-1")]],
        })
    );
}

#[test]
fn insert_target_must_be_a_deployment() {
    for sql in [
        "insert into t values (1)",
        "insert into other.t values (1)",
        "insert into a.deploy.t values (1)",
    ] {
        assert!(
            matches!(parse_statement(sql), Err(ParseError::InsertTarget(_))),
            "{sql}"
        );
    }
}

fn create_table_as(sql: &str) -> (String, String) {
    match parse_statement(sql).unwrap() {
        Statement::CreateTableAs {
            name,
            query,
            sql: text,
        } => {
            assert_eq!(text, sql);
            (name, query.to_string())
        }
        other => panic!("expected create table as, got {other:?}"),
    }
}

fn insert_select(sql: &str) -> (String, Option<Vec<String>>, String) {
    match parse_statement(sql).unwrap() {
        Statement::InsertSelect {
            deployment,
            columns,
            query,
            sql: text,
        } => {
            assert_eq!(text, sql);
            (deployment, columns, query.to_string())
        }
        other => panic!("expected insert ... select, got {other:?}"),
    }
}

#[test]
fn parses_streaming_inserts() {
    assert_eq!(
        insert_select(
            "INSERT INTO Deploy.Echo (ID, \"Msg\") select n, 'x' from deploy.c where n > 1"
        ),
        (
            "echo".to_string(),
            Some(vec!["id".to_string(), "Msg".to_string()]),
            "SELECT n, 'x' FROM deploy.c WHERE n > 1".to_string()
        )
    );
    assert_eq!(
        insert_select(
            "insert into deploy.e select n as id from batch(deploy.c, 10_000, '1 second')"
        ),
        (
            "e".to_string(),
            None,
            "SELECT n AS id FROM batch(deploy.c, 10_000, '1 second')".to_string()
        )
    );
    // Parentheses around the query are optional.
    assert_eq!(
        insert_select("insert into deploy.x (select * from deploy.y)"),
        ("x".to_string(), None, "SELECT * FROM deploy.y".to_string())
    );
    assert_eq!(
        insert_select("insert into deploy.x (id) (select n from deploy.y)").1,
        Some(vec!["id".to_string()])
    );
}

#[test]
fn streaming_inserts_require_a_plain_select() {
    let err =
        parse_statement("insert into deploy.x select n from deploy.a union select n from deploy.b")
            .unwrap_err();
    assert!(
        matches!(&err, ParseError::Unsupported(s) if s.contains("insert ... select requires a select query")),
        "{err}"
    );
    assert!(matches!(
        parse_statement("insert into deploy.x select n from deploy.y extra junk"),
        Err(ParseError::Syntax(_))
    ));
}

#[test]
fn malformed_inserts_are_syntax_errors() {
    for sql in [
        "insert deploy.x values (1)",
        "insert into deploy.x values",
        "insert into deploy.x values (1) extra",
        "insert into deploy.x (a values (1)",
    ] {
        assert!(
            matches!(parse_statement(sql), Err(ParseError::Syntax(_))),
            "{sql}: {:?}",
            parse_statement(sql)
        );
    }
}

#[test]
fn parses_create_table_as_with_or_without_parentheses() {
    let (name, query) = create_table_as(
        "CREATE TABLE Filtered AS (select n from batch(deploy.c, 10_000, '5 seconds') where n > 1)",
    );
    assert_eq!(name, "filtered");
    assert_eq!(
        query,
        "SELECT n FROM batch(deploy.c, 10_000, '5 seconds') WHERE n > 1"
    );

    let (name, query) = create_table_as("create table t as ((select * from deploy.c))");
    assert_eq!(name, "t");
    assert_eq!(query, "SELECT * FROM deploy.c");

    let (_, query) = create_table_as("create table t as select * from deploy.c limit 3");
    assert_eq!(query, "SELECT * FROM deploy.c LIMIT 3");
}

#[test]
fn malformed_create_table_as_is_rejected() {
    for sql in [
        "create table t",
        "create table t (n int)",
        "create table t as",
        "create table t as (select 1) extra",
        "create table __t as select * from deploy.c",
    ] {
        assert!(parse_statement(sql).is_err(), "{sql} should not parse");
    }
    for sql in [
        "create table t as select 1 union select 2",
        // A limit outside the parentheses would make the parenthesised query a subquery.
        "create table t as (select * from deploy.c) limit 3",
    ] {
        assert!(
            matches!(parse_statement(sql), Err(ParseError::Unsupported(_))),
            "{sql} should be unsupported"
        );
    }
}

#[test]
fn parses_select_deploy_into_an_args_query() {
    let statement = parse_statement(
        "SELECT Deploy(Read_From_Api(config.url, 1000, '5 minutes'), 'read_from_api') \
         FROM read_files('config/api.json') AS config WHERE config.enabled = true LIMIT 100",
    )
    .unwrap();
    let Statement::SelectDeploy {
        function,
        name,
        query,
    } = statement
    else {
        panic!("expected select deploy, got {statement:?}");
    };
    assert_eq!(function, "read_from_api");
    assert_eq!(name, "read_from_api");
    assert_eq!(
        query.to_string(),
        "SELECT config.url AS arg1, 1000 AS arg2, '5 minutes' AS arg3 \
         FROM read_files('config/api.json') AS config WHERE config.enabled = true LIMIT 100"
    );

    let Statement::SelectDeploy { query, .. } =
        parse_statement("select deploy(idle(), 'x') from t").unwrap()
    else {
        panic!("expected select deploy");
    };
    assert_eq!(query.to_string(), "SELECT FROM t");
}

#[test]
fn malformed_select_deploy_is_rejected() {
    for sql in [
        "select n, deploy(f(n), 'x') from t",
        "select deploy(f(n), 'x'), n from t",
        "select deploy(f(n)) from t",
        "select deploy(f(n), x) from t",
        "select deploy(f(n), 'x', 'y') from t",
        "select deploy(1, 'x') from t",
        "select deploy(f(n), '') from t",
    ] {
        assert!(
            matches!(parse_statement(sql), Err(ParseError::Syntax(_))),
            "{sql}: {:?}",
            parse_statement(sql)
        );
    }
    assert_eq!(
        parse_statement("select deploy(f(n), '__x') from t"),
        Err(ParseError::ReservedName("__x".into()))
    );
    // `deploy` as a column name is an ordinary select.
    assert!(matches!(
        parse_statement("select deploy from t"),
        Ok(Statement::Select(_))
    ));
}
