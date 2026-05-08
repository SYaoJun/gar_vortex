//! Label filtering and property filtering for GraphAr
use crate::error::{GraphArError, Result};
use arrow::compute::filter as arrow_filter;
use arrow::compute::kernels::cmp::{eq, gt, gt_eq, lt, lt_eq, neq};
use arrow_array::{Array, ArrayRef, BooleanArray, RecordBatch, StringArray};

/// Filter predicate for label and property filtering
#[derive(Debug, Clone)]
pub enum FilterPredicate {
    /// Property equals a value
    Eq(String, FilterValue),
    /// Property not equals a value
    Ne(String, FilterValue),
    /// Property greater than a value
    Gt(String, FilterValue),
    /// Property greater than or equal to a value
    Gte(String, FilterValue),
    /// Property less than a value
    Lt(String, FilterValue),
    /// Property less than or equal to a value
    Lte(String, FilterValue),
    /// Property is in a list of values
    In(String, Vec<FilterValue>),
    /// Property contains a string (for string properties)
    Contains(String, String),
    /// Property starts with a string prefix
    StartsWith(String, String),
    /// Combine multiple predicates with AND
    And(Vec<FilterPredicate>),
    /// Combine multiple predicates with OR
    Or(Vec<FilterPredicate>),
    /// Negate a predicate
    Not(Box<FilterPredicate>),
    /// Always true
    True,
    /// Always false
    False,
}

/// Filter value types
#[derive(Debug, Clone)]
pub enum FilterValue {
    Bool(bool),
    I32(i32),
    I64(i64),
    F32(f32),
    F64(f64),
    String(String),
    Null,
}

/// Label filter for filtering vertices or edges
pub struct LabelFilter {
    predicates: Vec<FilterPredicate>,
}

impl LabelFilter {
    pub fn new() -> Self {
        Self {
            predicates: Vec::new(),
        }
    }

    pub fn add_predicate(mut self, predicate: FilterPredicate) -> Self {
        self.predicates.push(predicate);
        self
    }

    /// Apply filter to a RecordBatch
    pub fn apply(&self, batch: &RecordBatch) -> Result<RecordBatch> {
        if self.predicates.is_empty() {
            return Ok(batch.clone());
        }

        // Combine all predicates with AND
        let combined = if self.predicates.len() == 1 {
            self.predicates[0].clone()
        } else {
            FilterPredicate::And(self.predicates.clone())
        };

        let mask = evaluate_predicate(&combined, batch)?;
        
        if mask.true_count() == 0 {
            // Return empty batch with same schema
            return Ok(RecordBatch::new_empty(batch.schema()));
        }

        let filtered_columns: Vec<ArrayRef> = batch
            .columns()
            .iter()
            .map(|col| {
                arrow_filter(col, &mask).map_err(|e| GraphArError::Arrow(e))
            })
            .collect::<Result<Vec<_>>>()?;

        RecordBatch::try_new(batch.schema(), filtered_columns)
            .map_err(|e| GraphArError::Arrow(e))
    }

    /// Check if a vertex matches the filter
    pub fn matches_vertex(&self, batch: &RecordBatch, row_idx: usize) -> Result<bool> {
        if self.predicates.is_empty() {
            return Ok(true);
        }

        // Create a single-row batch for evaluation
        let single_row_columns: Vec<ArrayRef> = batch
            .columns()
            .iter()
            .map(|col| col.slice(row_idx, 1))
            .collect();

        let single_row_batch = RecordBatch::try_new(batch.schema(), single_row_columns)
            .map_err(|e| GraphArError::Arrow(e))?;

        let mask = evaluate_predicate(&FilterPredicate::And(self.predicates.clone()), &single_row_batch)?;
        
        Ok(mask.value(0))
    }

    /// Check if an edge matches the filter
    pub fn matches_edge(&self, batch: &RecordBatch, row_idx: usize) -> Result<bool> {
        self.matches_vertex(batch, row_idx)
    }
}

impl Default for LabelFilter {
    fn default() -> Self {
        Self::new()
    }
}

/// Filter builder for constructing complex filters
pub struct FilterBuilder;

impl FilterBuilder {
    /// Create a property equals filter
    pub fn property_eq(property: impl Into<String>, value: impl Into<FilterValue>) -> FilterPredicate {
        FilterPredicate::Eq(property.into(), value.into())
    }

    /// Create a property not equals filter
    pub fn property_ne(property: impl Into<String>, value: impl Into<FilterValue>) -> FilterPredicate {
        FilterPredicate::Ne(property.into(), value.into())
    }

    /// Create a property greater than filter
    pub fn property_gt(property: impl Into<String>, value: impl Into<FilterValue>) -> FilterPredicate {
        FilterPredicate::Gt(property.into(), value.into())
    }

    /// Create a property greater than or equal filter
    pub fn property_gte(property: impl Into<String>, value: impl Into<FilterValue>) -> FilterPredicate {
        FilterPredicate::Gte(property.into(), value.into())
    }

    /// Create a property less than filter
    pub fn property_lt(property: impl Into<String>, value: impl Into<FilterValue>) -> FilterPredicate {
        FilterPredicate::Lt(property.into(), value.into())
    }

    /// Create a property less than or equal filter
    pub fn property_lte(property: impl Into<String>, value: impl Into<FilterValue>) -> FilterPredicate {
        FilterPredicate::Lte(property.into(), value.into())
    }

    /// Create a property in list filter
    pub fn property_in(property: impl Into<String>, values: Vec<impl Into<FilterValue>>) -> FilterPredicate {
        FilterPredicate::In(
            property.into(),
            values.into_iter().map(|v| v.into()).collect(),
        )
    }

    /// Create a property contains filter (for strings)
    pub fn property_contains(property: impl Into<String>, substring: impl Into<String>) -> FilterPredicate {
        FilterPredicate::Contains(property.into(), substring.into())
    }

    /// Create a property starts with filter (for strings)
    pub fn property_starts_with(property: impl Into<String>, prefix: impl Into<String>) -> FilterPredicate {
        FilterPredicate::StartsWith(property.into(), prefix.into())
    }

    /// Combine multiple predicates with AND
    pub fn and(predicates: Vec<FilterPredicate>) -> FilterPredicate {
        FilterPredicate::And(predicates)
    }

    /// Combine multiple predicates with OR
    pub fn or(predicates: Vec<FilterPredicate>) -> FilterPredicate {
        FilterPredicate::Or(predicates)
    }

    /// Negate a predicate
    pub fn not(predicate: FilterPredicate) -> FilterPredicate {
        FilterPredicate::Not(Box::new(predicate))
    }
}

/// Evaluate a predicate against a RecordBatch
fn evaluate_predicate(
    predicate: &FilterPredicate,
    batch: &RecordBatch,
) -> Result<BooleanArray> {
    match predicate {
        FilterPredicate::Eq(prop, value) => {
            let col = get_column(batch, prop)?;
            compare_column(col, value, ComparisonOp::Eq)
        }
        FilterPredicate::Ne(prop, value) => {
            let col = get_column(batch, prop)?;
            compare_column(col, value, ComparisonOp::Ne)
        }
        FilterPredicate::Gt(prop, value) => {
            let col = get_column(batch, prop)?;
            compare_column(col, value, ComparisonOp::Gt)
        }
        FilterPredicate::Gte(prop, value) => {
            let col = get_column(batch, prop)?;
            compare_column(col, value, ComparisonOp::Gte)
        }
        FilterPredicate::Lt(prop, value) => {
            let col = get_column(batch, prop)?;
            compare_column(col, value, ComparisonOp::Lt)
        }
        FilterPredicate::Lte(prop, value) => {
            let col = get_column(batch, prop)?;
            compare_column(col, value, ComparisonOp::Lte)
        }
        FilterPredicate::In(prop, values) => {
            let col = get_column(batch, prop)?;
            let mut result = BooleanArray::from(vec![false; batch.num_rows()]);
            for value in values {
                let mask = compare_column(col, value, ComparisonOp::Eq)?;
                result = arrow::compute::or(&result, &mask).map_err(|e| GraphArError::Arrow(e))?;
            }
            Ok(result)
        }
        FilterPredicate::Contains(prop, substring) => {
            let col = get_column(batch, prop)?;
            string_contains(col, substring)
        }
        FilterPredicate::StartsWith(prop, prefix) => {
            let col = get_column(batch, prop)?;
            string_starts_with(col, prefix)
        }
        FilterPredicate::And(predicates) => {
            let mut result = BooleanArray::from(vec![true; batch.num_rows()]);
            for pred in predicates {
                let mask = evaluate_predicate(pred, batch)?;
                result = arrow::compute::and(&result, &mask).map_err(|e| GraphArError::Arrow(e))?;
            }
            Ok(result)
        }
        FilterPredicate::Or(predicates) => {
            let mut result = BooleanArray::from(vec![false; batch.num_rows()]);
            for pred in predicates {
                let mask = evaluate_predicate(pred, batch)?;
                result = arrow::compute::or(&result, &mask).map_err(|e| GraphArError::Arrow(e))?;
            }
            Ok(result)
        }
        FilterPredicate::Not(pred) => {
            let mask = evaluate_predicate(pred, batch)?;
            arrow::compute::not(&mask).map_err(|e| GraphArError::Arrow(e))
        }
        FilterPredicate::True => {
            Ok(BooleanArray::from(vec![true; batch.num_rows()]))
        }
        FilterPredicate::False => {
            Ok(BooleanArray::from(vec![false; batch.num_rows()]))
        }
    }
}

#[derive(Clone, Copy)]
enum ComparisonOp {
    Eq,
    Ne,
    Gt,
    Gte,
    Lt,
    Lte,
}

fn compare_column(
    col: &dyn arrow::array::Array,
    value: &FilterValue,
    op: ComparisonOp,
) -> Result<BooleanArray> {
    use arrow::array::{Float32Array, Float64Array, Int32Array, Int64Array};
    
    match value {
        FilterValue::I64(v) => {
            let arr = col.as_any().downcast_ref::<Int64Array>()
                .ok_or_else(|| GraphArError::InvalidDataType(
                    "Expected Int64 array".to_string()
                ))?;
            let val_arr = Int64Array::new_scalar(*v);
            match op {
                ComparisonOp::Eq => eq(arr, &val_arr),
                ComparisonOp::Ne => neq(arr, &val_arr),
                ComparisonOp::Gt => gt(arr, &val_arr),
                ComparisonOp::Gte => gt_eq(arr, &val_arr),
                ComparisonOp::Lt => lt(arr, &val_arr),
                ComparisonOp::Lte => lt_eq(arr, &val_arr),
            }.map_err(|e| GraphArError::Arrow(e))
        }
        FilterValue::I32(v) => {
            let arr = col.as_any().downcast_ref::<Int32Array>()
                .ok_or_else(|| GraphArError::InvalidDataType(
                    "Expected Int32 array".to_string()
                ))?;
            let val_arr = Int32Array::new_scalar(*v);
            match op {
                ComparisonOp::Eq => eq(arr, &val_arr),
                ComparisonOp::Ne => neq(arr, &val_arr),
                ComparisonOp::Gt => gt(arr, &val_arr),
                ComparisonOp::Gte => gt_eq(arr, &val_arr),
                ComparisonOp::Lt => lt(arr, &val_arr),
                ComparisonOp::Lte => lt_eq(arr, &val_arr),
            }.map_err(|e| GraphArError::Arrow(e))
        }
        FilterValue::F64(v) => {
            let arr = col.as_any().downcast_ref::<Float64Array>()
                .ok_or_else(|| GraphArError::InvalidDataType(
                    "Expected Float64 array".to_string()
                ))?;
            let val_arr = Float64Array::new_scalar(*v);
            match op {
                ComparisonOp::Eq => eq(arr, &val_arr),
                ComparisonOp::Ne => neq(arr, &val_arr),
                ComparisonOp::Gt => gt(arr, &val_arr),
                ComparisonOp::Gte => gt_eq(arr, &val_arr),
                ComparisonOp::Lt => lt(arr, &val_arr),
                ComparisonOp::Lte => lt_eq(arr, &val_arr),
            }.map_err(|e| GraphArError::Arrow(e))
        }
        FilterValue::F32(v) => {
            let arr = col.as_any().downcast_ref::<Float32Array>()
                .ok_or_else(|| GraphArError::InvalidDataType(
                    "Expected Float32 array".to_string()
                ))?;
            let val_arr = Float32Array::new_scalar(*v);
            match op {
                ComparisonOp::Eq => eq(arr, &val_arr),
                ComparisonOp::Ne => neq(arr, &val_arr),
                ComparisonOp::Gt => gt(arr, &val_arr),
                ComparisonOp::Gte => gt_eq(arr, &val_arr),
                ComparisonOp::Lt => lt(arr, &val_arr),
                ComparisonOp::Lte => lt_eq(arr, &val_arr),
            }.map_err(|e| GraphArError::Arrow(e))
        }
        FilterValue::String(v) => {
            let arr = col.as_any().downcast_ref::<StringArray>()
                .ok_or_else(|| GraphArError::InvalidDataType(
                    "Expected String array".to_string()
                ))?;
            
            let bools: Vec<bool> = (0..arr.len())
                .map(|i| {
                    if arr.is_null(i) {
                        false
                    } else {
                        let val = arr.value(i);
                        match op {
                            ComparisonOp::Eq => val == v,
                            ComparisonOp::Ne => val != v,
                            ComparisonOp::Gt => val > v.as_str(),
                            ComparisonOp::Gte => val >= v.as_str(),
                            ComparisonOp::Lt => val < v.as_str(),
                            ComparisonOp::Lte => val <= v.as_str(),
                        }
                    }
                })
                .collect();
            Ok(BooleanArray::from(bools))
        }
        FilterValue::Bool(v) => {
            let arr = col.as_any().downcast_ref::<arrow::array::BooleanArray>()
                .ok_or_else(|| GraphArError::InvalidDataType(
                    "Expected Boolean array".to_string()
                ))?;
            
            let val_arr = arrow::array::BooleanArray::new_scalar(*v);
            match op {
                ComparisonOp::Eq => eq(arr, &val_arr),
                ComparisonOp::Ne => neq(arr, &val_arr),
                _ => Err(arrow::error::ArrowError::ComputeError(
                    "Invalid comparison for boolean".to_string()
                )),
            }.map_err(|e| GraphArError::Arrow(e))
        }
        FilterValue::Null => {
            let null_count = col.null_count();
            let bools: Vec<bool> = (0..col.len())
                .map(|i| {
                    let is_null = col.is_null(i);
                    match op {
                        ComparisonOp::Eq => is_null,
                        ComparisonOp::Ne => !is_null,
                        _ => false,
                    }
                })
                .collect();
            Ok(BooleanArray::from(bools))
        }
    }
}

fn string_contains(col: &dyn arrow::array::Array, substring: &str) -> Result<BooleanArray> {
    let arr = col.as_any().downcast_ref::<StringArray>()
        .ok_or_else(|| GraphArError::InvalidDataType(
            "Expected String array for contains operation".to_string()
        ))?;
    
    let bools: Vec<bool> = (0..arr.len())
        .map(|i| {
            if arr.is_null(i) {
                false
            } else {
                arr.value(i).contains(substring)
            }
        })
        .collect();
    
    Ok(BooleanArray::from(bools))
}

fn string_starts_with(col: &dyn arrow::array::Array, prefix: &str) -> Result<BooleanArray> {
    let arr = col.as_any().downcast_ref::<StringArray>()
        .ok_or_else(|| GraphArError::InvalidDataType(
            "Expected String array for starts_with operation".to_string()
        ))?;
    
    let bools: Vec<bool> = (0..arr.len())
        .map(|i| {
            if arr.is_null(i) {
                false
            } else {
                arr.value(i).starts_with(prefix)
            }
        })
        .collect();
    
    Ok(BooleanArray::from(bools))
}

fn get_column<'a>(
    batch: &'a RecordBatch,
    name: &str,
) -> Result<&'a dyn arrow::array::Array> {
    let col = batch.column_by_name(name)
        .ok_or_else(|| GraphArError::PropertyNotFound(name.to_string()))?;
    Ok(col.as_ref())
}

// Convert types to FilterValue
impl From<i32> for FilterValue {
    fn from(v: i32) -> Self {
        FilterValue::I32(v)
    }
}

impl From<i64> for FilterValue {
    fn from(v: i64) -> Self {
        FilterValue::I64(v)
    }
}

impl From<f32> for FilterValue {
    fn from(v: f32) -> Self {
        FilterValue::F32(v)
    }
}

impl From<f64> for FilterValue {
    fn from(v: f64) -> Self {
        FilterValue::F64(v)
    }
}

impl From<String> for FilterValue {
    fn from(v: String) -> Self {
        FilterValue::String(v)
    }
}

impl From<&str> for FilterValue {
    fn from(v: &str) -> Self {
        FilterValue::String(v.to_string())
    }
}

impl From<bool> for FilterValue {
    fn from(v: bool) -> Self {
        FilterValue::Bool(v)
    }
}
