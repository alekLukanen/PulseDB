use std::collections::BTreeMap;

use uuid::Uuid;

use super::model::*;
use crate::pkg::test_utils::*;

#[test]
fn function_with_schemas_round_trips_through_json() {
    let function = Function {
        name: "gen".to_string(),
        arg_types: vec![ArgType::Int64, ArgType::Interval],
        input_schema: Some(test_schema()),
        output_schema: None,
    };
    let json = serde_json::to_string(&function).unwrap();
    let decoded: Function = serde_json::from_str(&json).unwrap();
    assert_eq!(decoded, function);
}

#[test]
fn table_schema_is_stored_as_hex_ipc() {
    let table = Table::new("t", test_schema(), true);
    let value = serde_json::to_value(&table).unwrap();
    let hex = value["schema"].as_str().unwrap();
    assert!(!hex.is_empty());
    assert!(hex.chars().all(|c| c.is_ascii_hexdigit()));
    let decoded: Table = serde_json::from_value(value).unwrap();
    assert_eq!(decoded.schema, test_schema());
}

#[test]
fn invalid_schema_hex_is_rejected() {
    let mut value = serde_json::to_value(Table::new("t", test_schema(), true)).unwrap();
    value["schema"] = serde_json::Value::String("abc".to_string());
    assert!(serde_json::from_value::<Table>(value.clone()).is_err());
    value["schema"] = serde_json::Value::String("zz".to_string());
    assert!(serde_json::from_value::<Table>(value.clone()).is_err());
    value["schema"] = serde_json::Value::String("00ff".to_string());
    assert!(serde_json::from_value::<Table>(value).is_err());
}

#[test]
fn deployment_and_query_round_trip_through_json() {
    let deployment = Deployment {
        name: "d".to_string(),
        function: "gen".to_string(),
        tasks: vec![Task {
            task_id: Uuid::new_v4(),
            args: vec![
                ScalarValue::Int64(-1),
                ScalarValue::Float64(1.5),
                ScalarValue::Utf8("x".to_string()),
                ScalarValue::Bool(true),
                ScalarValue::Timestamp(1_000),
                ScalarValue::Interval {
                    months: 1,
                    days: 2,
                    nanos: 3,
                },
            ],
            state: TaskState::Failed,
            worker: Some("w-1".to_string()),
        }],
    };
    let json = serde_json::to_string(&deployment).unwrap();
    assert_eq!(
        serde_json::from_str::<Deployment>(&json).unwrap(),
        deployment
    );

    let query = StreamingQuery {
        id: "q1".to_string(),
        sql: "create table t as (select 1)".to_string(),
        kind: QueryKind::CreateTableAs,
        query_start_ts: 42,
        sources: vec![
            QueryEndpoint::Deployment("d".to_string()),
            QueryEndpoint::Table("s".to_string()),
        ],
        target: QueryEndpoint::Table("t".to_string()),
        cursors: BTreeMap::from([("s".to_string(), 7)]),
    };
    let json = serde_json::to_string(&query).unwrap();
    assert_eq!(
        serde_json::from_str::<StreamingQuery>(&json).unwrap(),
        query
    );
}
