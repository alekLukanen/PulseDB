use std::sync::Arc;

use arrow::array::Int64Array;
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use tokio_util::sync::CancellationToken;

use super::*;
use crate::pkg::test_utils::{int64_batch, test_batch, test_schema};

fn value_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new(
        "value",
        DataType::Int64,
        false,
    )]))
}

/// Emits `count` single-row batches with values 0..count.
struct Counter;

#[tonic::async_trait]
impl TaskFunction for Counter {
    fn name(&self) -> &str {
        "counter"
    }

    fn arg_types(&self) -> Vec<ArgType> {
        vec![ArgType::Int64]
    }

    fn output_schema(&self) -> Option<SchemaRef> {
        Some(value_schema())
    }

    fn input_schema(&self) -> Option<SchemaRef> {
        None
    }

    async fn run(
        &self,
        ctx: TaskContext,
        args: Vec<ScalarValue>,
        ct: CancellationToken,
    ) -> Result<(), TaskError> {
        let count = match args.as_slice() {
            [ScalarValue::Int64(n)] => *n,
            _ => return Err(TaskError::InvalidArgs(format!("{args:?}"))),
        };
        for i in 0..count {
            if ct.is_cancelled() {
                break;
            }
            ctx.emit(int64_batch("value", &[i])).await?;
        }
        Ok(())
    }
}

/// Echoes every inserted batch to its output until the input closes.
struct Echo;

#[tonic::async_trait]
impl TaskFunction for Echo {
    fn name(&self) -> &str {
        "echo"
    }

    fn arg_types(&self) -> Vec<ArgType> {
        vec![]
    }

    fn output_schema(&self) -> Option<SchemaRef> {
        Some(test_schema())
    }

    fn input_schema(&self) -> Option<SchemaRef> {
        Some(test_schema())
    }

    async fn run(
        &self,
        mut ctx: TaskContext,
        _args: Vec<ScalarValue>,
        _ct: CancellationToken,
    ) -> Result<(), TaskError> {
        while let Some(batch) = ctx.recv_input().await {
            ctx.emit(batch).await?;
        }
        Ok(())
    }
}

fn context_for(f: &dyn TaskFunction) -> (TaskContext, TaskChannels) {
    TaskContext::new(
        uuid::Uuid::new_v4(),
        "dep",
        f.output_schema(),
        f.input_schema(),
        DEFAULT_CHANNEL_CAPACITY,
    )
}

#[tokio::test]
async fn run_counter_emits_expected_batches() {
    let (ctx, mut channels) = context_for(&Counter);
    Counter
        .run(ctx, vec![ScalarValue::Int64(3)], CancellationToken::new())
        .await
        .unwrap();

    let mut values = Vec::new();
    while let Some(batch) = channels.output_rx.recv().await {
        assert_eq!(batch.schema(), value_schema());
        let col = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        values.extend(col.values().iter().copied());
    }
    assert_eq!(values, vec![0, 1, 2]);
}

#[tokio::test]
async fn run_counter_rejects_bad_args() {
    let (ctx, _channels) = context_for(&Counter);
    let err = Counter
        .run(ctx, vec![ScalarValue::Bool(true)], CancellationToken::new())
        .await
        .unwrap_err();
    assert!(matches!(err, TaskError::InvalidArgs(_)));
}

#[tokio::test]
async fn emit_rejects_mismatched_schema() {
    let (ctx, mut channels) = context_for(&Counter);
    let err = ctx.emit(int64_batch("other", &[1])).await.unwrap_err();
    assert!(matches!(err, TaskError::SchemaMismatch { .. }));
    let err = ctx.emit(test_batch()).await.unwrap_err();
    assert!(matches!(err, TaskError::SchemaMismatch { .. }));
    drop(ctx);
    assert!(channels.output_rx.recv().await.is_none());
}

#[tokio::test]
async fn emit_without_output_schema_fails() {
    let (ctx, _channels) = TaskContext::new(uuid::Uuid::new_v4(), "dep", None, None, 1);
    let err = ctx.emit(int64_batch("value", &[1])).await.unwrap_err();
    assert!(matches!(err, TaskError::NoOutputSchema));
}

#[tokio::test]
async fn emit_after_output_closed_fails() {
    let (ctx, channels) = context_for(&Counter);
    drop(channels);
    let err = ctx.emit(int64_batch("value", &[1])).await.unwrap_err();
    assert!(matches!(err, TaskError::OutputClosed));
}

#[tokio::test]
async fn recv_input_returns_none_once_input_closed() {
    let (mut ctx, channels) = context_for(&Echo);
    let input_tx = channels.input_tx.expect("echo has an input schema");
    input_tx.send(test_batch()).await.unwrap();
    drop(input_tx);
    assert_eq!(ctx.recv_input().await, Some(test_batch()));
    assert_eq!(ctx.recv_input().await, None);
}

#[tokio::test]
async fn recv_input_without_input_schema_returns_none() {
    let (mut ctx, channels) = context_for(&Counter);
    assert!(channels.input_tx.is_none());
    assert_eq!(ctx.recv_input().await, None);
}

#[tokio::test]
async fn echo_forwards_inserted_batches() {
    let (ctx, mut channels) = context_for(&Echo);
    let input_tx = channels.input_tx.take().unwrap();
    let handle = tokio::spawn(async move { Echo.run(ctx, vec![], CancellationToken::new()).await });

    input_tx.send(test_batch()).await.unwrap();
    input_tx.send(test_batch()).await.unwrap();
    drop(input_tx);

    let mut out: Vec<RecordBatch> = Vec::new();
    while let Some(batch) = channels.output_rx.recv().await {
        out.push(batch);
    }
    handle.await.unwrap().unwrap();
    assert_eq!(out, vec![test_batch(), test_batch()]);
}

#[tokio::test]
async fn context_exposes_task_id_and_deployment_name() {
    let id = uuid::Uuid::new_v4();
    let (ctx, _channels) = TaskContext::new(id, "my_stream", None, None, 0);
    assert_eq!(ctx.task_id(), id);
    assert_eq!(ctx.deployment_name(), "my_stream");
}

#[test]
fn signature_reflects_function() {
    let sig = Counter.signature();
    assert_eq!(
        sig,
        FunctionSignature {
            name: "counter".to_string(),
            arg_types: vec![ArgType::Int64],
            output_schema: Some(value_schema()),
            input_schema: None,
        }
    );
}

#[test]
fn scalar_value_arg_type() {
    use arrow::datatypes::IntervalMonthDayNano;
    let cases = [
        (ScalarValue::Int64(1), ArgType::Int64),
        (ScalarValue::Float64(1.0), ArgType::Float64),
        (ScalarValue::Utf8("a".into()), ArgType::Utf8),
        (ScalarValue::Bool(true), ArgType::Bool),
        (ScalarValue::Timestamp(0), ArgType::Timestamp),
        (
            ScalarValue::Interval(IntervalMonthDayNano::new(0, 0, 60_000_000_000)),
            ArgType::Interval,
        ),
    ];
    for (value, ty) in cases {
        assert_eq!(value.arg_type(), ty);
    }
}
