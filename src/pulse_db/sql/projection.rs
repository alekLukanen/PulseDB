//! Filter and projection helpers built on the expression evaluator (see `docs/ARCHITECTURE.md`
//! §10.4).

use std::sync::Arc;

use arrow::array::{Array, AsArray, BooleanArray};
use arrow::compute::filter_record_batch;
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::record_batch::{RecordBatch, RecordBatchOptions};
use sqlparser::ast::{Expr, Ident, SelectItem, WildcardAdditionalOptions};

use super::expr::{evaluate, resolve_column, EvalContext, ExprError};
use crate::pulse_db::storage::hidden::{is_hidden, HIDDEN_METADATA_KEY};

/// Evaluates `predicate` to a boolean mask with one value per row of `batch`. A null mask value
/// means the predicate is unknown for that row.
pub fn filter_mask(
    predicate: &Expr,
    batch: &RecordBatch,
    ctx: &EvalContext,
) -> Result<BooleanArray, ExprError> {
    let mask = evaluate(predicate, batch, ctx)?;
    match mask.data_type() {
        DataType::Boolean => Ok(mask.as_boolean().clone()),
        DataType::Null => Ok(BooleanArray::new_null(mask.len())),
        t => Err(ExprError::Type(format!(
            "where clause must be a boolean, got {t}"
        ))),
    }
}

/// Keeps the rows of `batch` for which `predicate` is true. Rows where it is false or null are
/// dropped.
pub fn filter_batch(
    predicate: &Expr,
    batch: &RecordBatch,
    ctx: &EvalContext,
) -> Result<RecordBatch, ExprError> {
    let mask = filter_mask(predicate, batch, ctx)?;
    Ok(filter_record_batch(batch, &mask)?)
}

/// A projection (`*`, expressions and aliases) bound to an input schema, with its derived output
/// schema.
#[derive(Debug, Clone)]
pub struct Projection {
    exprs: Vec<Expr>,
    schema: SchemaRef,
}

impl Projection {
    /// Binds `items` to `input_schema`. `*` and `q.*` expand to every input column except the
    /// hidden ones (`__commit_seq`, `__commit_ts`; the qualifier is checked by the planner).
    /// Hidden columns can still be selected by name; in the output they are ordinary columns. Output names are the alias if given, else the column name for
    /// a column reference, else the expression's SQL text. Column references keep the input
    /// field (type, nullability, metadata); computed columns are nullable.
    pub fn new(items: &[SelectItem], input_schema: &SchemaRef) -> Result<Self, ExprError> {
        // Evaluating on an empty batch gives each expression's output type without any row
        // data, so the derived types always match what `project` produces.
        let empty = RecordBatch::new_empty(input_schema.clone());
        let ctx = EvalContext::new(0);
        let mut exprs = Vec::new();
        let mut fields = Vec::new();

        let mut add = |expr: Expr, alias: Option<&Ident>| -> Result<(), ExprError> {
            let column = match &expr {
                Expr::Identifier(ident) => {
                    Some(resolve_column(std::slice::from_ref(ident), input_schema)?)
                }
                Expr::CompoundIdentifier(parts) => Some(resolve_column(parts, input_schema)?),
                _ => None,
            };
            let field = match column {
                Some(index) => unhidden(input_schema.field(index)),
                None => {
                    let data_type = evaluate(&expr, &empty, &ctx)?.data_type().clone();
                    Field::new(expr.to_string(), data_type, true)
                }
            };
            let field = match alias {
                Some(alias) => field.with_name(normalize_ident(alias)),
                None => field,
            };
            exprs.push(expr);
            fields.push(field);
            Ok(())
        };

        for item in items {
            match item {
                SelectItem::UnnamedExpr(expr) => add(expr.clone(), None)?,
                SelectItem::ExprWithAlias { expr, alias } => add(expr.clone(), Some(alias))?,
                SelectItem::Wildcard(options) | SelectItem::QualifiedWildcard(_, options) => {
                    check_wildcard_options(item, options)?;
                    for field in input_schema.fields().iter().filter(|f| !is_hidden(f)) {
                        let ident = Ident::with_quote('"', field.name());
                        add(Expr::Identifier(ident), None)?;
                    }
                }
                other => return Err(ExprError::Unsupported(format!("select item {other}"))),
            }
        }

        Ok(Self {
            exprs,
            schema: Arc::new(Schema::new(fields)),
        })
    }

    /// The output schema.
    pub fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    /// Projects `batch` (which must match the input schema) into the output schema.
    pub fn project(
        &self,
        batch: &RecordBatch,
        ctx: &EvalContext,
    ) -> Result<RecordBatch, ExprError> {
        let columns = self
            .exprs
            .iter()
            .map(|expr| evaluate(expr, batch, ctx))
            .collect::<Result<Vec<_>, _>>()?;
        let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
        Ok(RecordBatch::try_new_with_options(
            self.schema.clone(),
            columns,
            &options,
        )?)
    }
}

/// `field` without the hidden-column marker.
fn unhidden(field: &Field) -> Field {
    if !is_hidden(field) {
        return field.clone();
    }
    let mut metadata = field.metadata().clone();
    metadata.remove(HIDDEN_METADATA_KEY);
    field.clone().with_metadata(metadata)
}

/// Unquoted identifiers are case-insensitive and normalised to lowercase.
fn normalize_ident(ident: &Ident) -> String {
    match ident.quote_style {
        Some(_) => ident.value.clone(),
        None => ident.value.to_lowercase(),
    }
}

fn check_wildcard_options(
    item: &SelectItem,
    options: &WildcardAdditionalOptions,
) -> Result<(), ExprError> {
    if options.opt_ilike.is_some()
        || options.opt_exclude.is_some()
        || options.opt_except.is_some()
        || options.opt_replace.is_some()
        || options.opt_rename.is_some()
        || options.opt_alias.is_some()
    {
        return Err(ExprError::Unsupported(format!("select item {item}")));
    }
    Ok(())
}
