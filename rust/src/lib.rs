use std::sync::Arc;

use datafusion::arrow::array::{Array, BooleanArray, Float64Array, Int64Array, StringArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::record_batch::{RecordBatch, RecordBatchOptions};
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::{Constraints, DataFusionError, Result as DFResult, Statistics};
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown, TableType};
use datafusion::physical_plan::ExecutionPlan;
use arrow_pyarrow::FromPyArrow;
use datafusion::execution::TaskContext;
use datafusion::physical_plan::SendableRecordBatchStream;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};
use pyo3::types::PyIterator;
use datafusion_ffi::table_provider::FFI_TableProvider;
use datafusion_python_util::ffi_logical_codec_from_pycapsule;
use pyo3::exceptions::{PyNotImplementedError, PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyCapsule, PyDict, PyList, PyTuple};

/// Python base class for a DataFusion table provider.
///
/// Subclasses should implement `schema()` and either `rows()` or `scan()` to
/// supply table metadata and record data to DataFusion.
#[pyclass(subclass, module = "datafusion_py_reader")]
pub struct PythonTableProvider;

#[pymethods]
impl PythonTableProvider {
    /// Construct a PythonTableProvider subclass instance.
    ///
    /// This constructor accepts arbitrary positional or keyword arguments so that
    /// Python subclasses can initialize state in `__init__` without the Rust
    /// extension needing a fixed signature.
    #[new]
    #[pyo3(signature = (*args, **kwargs))]
    fn new(
        _py: Python<'_>,
        args: &Bound<'_, PyTuple>,
        kwargs: Option<&Bound<'_, PyDict>>,
    ) -> Self {
        let _ = (args, kwargs);
        Self
    }

    /// Export this Python instance to the registering DataFusion session.
    fn __datafusion_table_provider__<'py>(
        slf: &Bound<'py, Self>,
        session: Bound<'py, PyAny>,
    ) -> PyResult<Bound<'py, PyCapsule>> {
        let codec = ffi_logical_codec_from_pycapsule(session, None)?;
        let adapter = PythonTableProviderAdapter::from_reader(slf.as_any())?;
        // Let the adapter decide pushdown support separately for every filter.
        let ffi = FFI_TableProvider::new_with_ffi_codec(Arc::new(adapter), true, None, codec);
        PyCapsule::new_with_value(slf.py(), ffi, c"datafusion_table_provider")
    }

    /// Return the table schema as a Python list of field dicts, a tuple of
    /// `(name, type)` entries, or a pyarrow schema object.
    #[pyo3(name = "schema")]
    fn schema_py(&self, _py: Python<'_>) -> PyResult<Py<PyAny>> {
        Err(PyNotImplementedError::new_err(
            "schema() must be implemented in a Python subclass of PythonTableProvider",
        ))
    }

    /// Return rows for the table as a Python list of dicts or tuples.
    ///
    /// This is the simplest fallback path when a custom `scan()` callback is not
    /// implemented.
    #[pyo3(name = "rows")]
    fn rows_py(&self, _py: Python<'_>) -> PyResult<Py<PyAny>> {
        Err(PyNotImplementedError::new_err(
            "rows() must be implemented in a Python subclass of PythonTableProvider",
        ))
    }

    /// Optional Python proxy for DataFusion's `constraints()` hook.
    ///
    /// This is metadata-only and is not used to perform index lookup. DataFusion
    /// decides whether to push filters into `scan()` via `supports_filters_pushdown()`.
    #[pyo3(name = "constraints")]
    fn constraints_py(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        Ok(py.None())
    }

    /// Optional Python proxy for DataFusion's `table_type()` metadata hook.
    #[pyo3(name = "table_type")]
    fn table_type_py(&self, _py: Python<'_>) -> PyResult<String> {
        Ok(TableType::Base.to_string())
    }

    /// Optional Python proxy for DataFusion's `get_table_definition()` hook.
    #[pyo3(name = "get_table_definition")]
    fn get_table_definition_py(&self, _py: Python<'_>) -> PyResult<Option<String>> {
        Ok(None)
    }

    /// Optional Python proxy for DataFusion's `statistics()` hook.
    #[pyo3(name = "statistics")]
    fn statistics_py(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        Ok(py.None())
    }

    /// Return full rows, or a fresh iterator yielding full-schema Arrow RecordBatches.
    /// Projection contains requested column indices and filters are expression strings.
    /// Subclasses may override this to use filters and limit during reads.
    #[pyo3(name = "scan", signature = (projection=None, filters=None, limit=None))]
    fn scan_py(
        slf: &Bound<'_, Self>,
        projection: Option<Vec<usize>>,
        filters: Option<Vec<String>>,
        limit: Option<usize>,
    ) -> PyResult<Py<PyAny>> {
        let _ = (projection, filters, limit);
        Ok(slf.call_method0("rows")?.unbind())
    }

    /// Report how each pushed-down filter should be handled.
    ///
    /// Return a list with one item per filter. Supported values are `Exact`,
    /// `Inexact`, and `Unsupported`.
    #[pyo3(name = "supports_filters_pushdown")]
    fn supports_filters_pushdown_py(&self, filters: Vec<String>) -> PyResult<Vec<String>> {
        Ok(vec!["Unsupported".to_owned(); filters.len()])
    }

    /// Optional key-based lookup callback for Python-side index access.
    ///
    /// This is not a native DataFusion trait method, but it gives Python
    /// subclasses a hook to implement their own keyed access strategy and then
    /// use it from `scan()` when a filter is recognized as an index hit.
    #[pyo3(name = "index_lookup")]
    fn index_lookup_py(&self, _keys: Vec<Py<PyAny>>) -> PyResult<Py<PyAny>> {
        Err(PyNotImplementedError::new_err(
            "index_lookup() must be implemented in a Python subclass of PythonTableProvider",
        ))
    }

    /// Optional range-scan callback for Python-side indexed access.
    ///
    /// DataFusion's `TableProvider` trait does not define a native range-scan
    /// method. This hook exists so Python code can implement an index-aware
    /// `scan()` that calls `index_range_scan(start, end, column)` when it sees
    /// range predicates such as `id >= 2 AND id <= 5`.
    #[pyo3(name = "index_range_scan")]
    fn index_range_scan_py(
        &self,
        _start: Option<Py<PyAny>>,
        _end: Option<Py<PyAny>>,
        _column: Option<String>,
    ) -> PyResult<Py<PyAny>> {
        Err(PyNotImplementedError::new_err(
            "index_range_scan() must be implemented in a Python subclass of PythonTableProvider",
        ))
    }
}

#[derive(Debug)]
struct PythonTableProviderAdapter {
    provider: Py<PyAny>,
    schema: SchemaRef,
    constraints: Option<Constraints>,
    table_type: TableType,
    table_definition: Option<String>,
    statistics: Option<Statistics>,
}

impl PythonTableProviderAdapter {
    fn from_reader(reader: &Bound<'_, PyAny>) -> PyResult<Self> {
        // TableProvider::schema cannot return an error. Validate while Python
        // can still report a registration failure and keep the schema stable.
        let declared = reader.call_method0("schema")?;
        let schema = Arc::new(if declared.hasattr("__arrow_c_schema__")? {
            Schema::from_pyarrow_bound(&declared)?
        } else {
            Schema::new(parse_schema_fields(&declared)?)
        });
        let kind = reader.call_method0("table_type")
            .and_then(|value| value.extract::<String>())
            .unwrap_or_default();
        let table_type = match kind.trim().to_ascii_lowercase().as_str() {
            "view" => TableType::View,
            "temporary" => TableType::Temporary,
            _ => TableType::Base,
        };
        // Preserve the original adapter's conservative metadata conversion.
        let constraints = reader.call_method0("constraints").ok()
            .filter(|value| !value.is_none())
            .map(|_| Constraints::default());
        let statistics = reader.call_method0("statistics").ok()
            .filter(|value| !value.is_none())
            .map(|_| Statistics::new_unknown(schema.as_ref()));
        Ok(Self {
            provider: reader.clone().unbind(),
            schema,
            constraints,
            table_type,
            table_definition: reader.call_method0("get_table_definition").ok()
                .and_then(|value| value.extract::<String>().ok()),
            statistics,
        })
    }

    fn python_supports_filters_pushdown(
        &self,
        py: Python<'_>,
        filters: &[&Expr],
    ) -> PyResult<Vec<TableProviderFilterPushDown>> {
        let provider = self.provider.bind(py);
        let filter_strings: Vec<_> = filters.iter().map(ToString::to_string).collect();
        let results = provider.call_method1("supports_filters_pushdown", (filter_strings,))?;
        let values = results.extract::<Vec<String>>()?;

        if values.len() != filters.len() {
            return Err(PyValueError::new_err(
                "supports_filters_pushdown() must return a list matching the filter count",
            ));
        }

        Ok(values
            .into_iter()
            .map(|value| match value.trim().to_ascii_lowercase().as_str() {
                "exact" => TableProviderFilterPushDown::Exact,
                "inexact" => TableProviderFilterPushDown::Inexact,
                _ => TableProviderFilterPushDown::Unsupported,
            })
            .collect())
    }
}

fn extract_rows(value: Bound<'_, PyAny>) -> PyResult<Vec<Py<PyAny>>> {
    if value.is_none() {
        return Ok(Vec::new());
    }
    if value.is_instance_of::<PyDict>() {
        return Ok(vec![value.unbind()]);
    }
    if value.is_instance_of::<PyList>() || value.is_instance_of::<PyTuple>() {
        return value.extract::<Vec<Py<PyAny>>>();
    }
    if value.hasattr("to_pylist")? {
        let rows = value.call_method0("to_pylist")?;
        return extract_rows(rows);
    }
    if value.hasattr("tolist")? {
        let rows = value.call_method0("tolist")?;
        return extract_rows(rows);
    }
    Err(PyTypeError::new_err(
        "scan() / rows() must return a list of rows, a dict, a pyarrow table, or a numpy array with tolist()",
    ))
}

#[async_trait::async_trait]
impl TableProvider for PythonTableProviderAdapter {
    fn constraints(&self) -> Option<&Constraints> {
        self.constraints.as_ref()
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        self.table_type
    }

    fn get_table_definition(&self) -> Option<&str> {
        self.table_definition.as_deref()
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DFResult<Vec<TableProviderFilterPushDown>> {
        Python::attach(|py| {
            self.python_supports_filters_pushdown(py, filters)
                .map_err(|err| DataFusionError::External(Box::new(err)))
        })
    }

    fn statistics(&self) -> Option<Statistics> {
        self.statistics.clone()
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let partition = PythonScan {
            provider: Python::attach(|py| self.provider.clone_ref(py)),
            schema: self.schema(),
            projection: projection.cloned().unwrap_or_default(),
            filters: filters.iter().map(ToString::to_string).collect(),
            limit,
        };
        Ok(Arc::new(StreamingTableExec::try_new(
            self.schema(), vec![Arc::new(partition)], projection, [], false, limit,
        )?))
    }
}

#[derive(Debug)]
struct PythonScan {
    provider: Py<PyAny>,
    schema: SchemaRef,
    projection: Vec<usize>,
    filters: Vec<String>,
    limit: Option<usize>,
}

impl PartitionStream for PythonScan {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        // One callback invocation and iterator per execution (including self-joins).
        let provider = Python::attach(|py| self.provider.clone_ref(py));
        let mut args = Some((self.projection.clone(), self.filters.clone(), self.limit));
        let schema = self.schema.clone();
        let mut iterator: Option<Py<PyIterator>> = None;
        let mut finished = false;
        let batches = std::iter::from_fn(move || {
            if finished {
                return None;
            }
            let next = Python::attach(|py| -> PyResult<Option<RecordBatch>> {
                if let Some(args) = args.take() {
                    let result = provider.bind(py).call_method1("scan", args)?;
                    if let Ok(iter) = result.cast::<PyIterator>() {
                        iterator = Some(iter.clone().unbind());
                    } else {
                        finished = true;
                        return rows_to_record_batch(py, &schema, extract_rows(result)?).map(Some);
                    }
                }
                let iter = iterator.as_ref().expect("scan returned an iterator");
                let Some(item) = iter.bind(py).clone().next().transpose()? else {
                    return Ok(None);
                };
                let batch = RecordBatch::from_pyarrow_bound(&item)?;
                let actual = batch.schema();
                if actual.fields().len() != schema.fields().len()
                    || actual.fields().iter().zip(schema.fields()).any(|(a, b)| {
                        a.name() != b.name() || a.data_type() != b.data_type()
                    })
                {
                    return Err(PyValueError::new_err(format!(
                        "scan batch schema mismatch: expected {schema:?}, got {actual:?}"
                    )));
                }
                // Preserve registered field metadata and row counts for zero-column batches.
                let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
                RecordBatch::try_new_with_options(schema.clone(), batch.columns().to_vec(), &options)
                    .map(Some)
                    .map_err(|err| PyValueError::new_err(err.to_string()))
            });
            match next {
                Ok(Some(batch)) => Some(Ok(batch)),
                Ok(None) => { finished = true; None }
                Err(err) => {
                    finished = true;
                    Some(Err(DataFusionError::External(Box::new(err))))
                }
            }
        });
        Box::pin(RecordBatchStreamAdapter::new(self.schema.clone(), futures::stream::iter(batches)))
    }
}

fn parse_schema_fields(schema_obj: &Bound<'_, PyAny>) -> PyResult<Vec<Field>> {
    if schema_obj.is_instance_of::<PyList>() {
        let list = schema_obj.cast::<PyList>()?;
        let mut fields = Vec::new();
        for item in list.iter() {
            if let Ok(dict) = item.cast::<PyDict>() {
                let name = dict
                    .get_item("name")?
                    .ok_or_else(|| PyTypeError::new_err("schema entry missing 'name'"))?;
                let dtype = dict
                    .get_item("type")?
                    .ok_or_else(|| PyTypeError::new_err("schema entry missing 'type'"))?;
                fields.push(Field::new(
                    name.extract::<String>()?,
                    parse_dtype(&dtype.extract::<String>()?),
                    true,
                ));
            } else if let Ok((name, dtype)) = item.extract::<(String, String)>() {
                fields.push(Field::new(name, parse_dtype(&dtype), true));
            } else {
                return Err(PyTypeError::new_err(
                    "schema() entries must be dicts or (name, type) tuples",
                ));
            }
        }
        return Ok(fields);
    }

    if schema_obj.is_instance_of::<PyTuple>() {
        let tuple = schema_obj.cast::<PyTuple>()?;
        let mut fields = Vec::new();
        for item in tuple.iter() {
            if let Ok((name, dtype)) = item.extract::<(String, String)>() {
                fields.push(Field::new(name, parse_dtype(&dtype), true));
            } else {
                return Err(PyTypeError::new_err(
                    "schema() tuple entries must be (name, type) tuples",
                ));
            }
        }
        return Ok(fields);
    }

    if schema_obj.is_instance_of::<PyDict>() {
        let dict = schema_obj.cast::<PyDict>()?;
        let mut fields = Vec::new();
        for (key, value) in dict.iter() {
            let name = key.extract::<String>()?;
            let dtype = value.extract::<String>()?;
            fields.push(Field::new(name, parse_dtype(&dtype), true));
        }
        return Ok(fields);
    }

    if schema_obj.hasattr("names")? && schema_obj.hasattr("types")? {
        let names = schema_obj.getattr("names")?.extract::<Vec<String>>()?;
        let types = schema_obj.getattr("types")?.extract::<Vec<Py<PyAny>>>()?;
        let mut fields = Vec::with_capacity(names.len());
        for (name, dtype_obj) in names.into_iter().zip(types.into_iter()) {
            let dtype_name = dtype_obj.bind(schema_obj.py()).str()?.to_string();
            fields.push(Field::new(name, parse_dtype(&dtype_name), true));
        }
        return Ok(fields);
    }

    Err(PyTypeError::new_err(
        "schema() must return a list of field dicts, a pyarrow schema, or a dict of name->type",
    ))
}

fn parse_dtype(value: &str) -> DataType {
    match value.trim().to_ascii_lowercase().as_str() {
        "int64" | "int" | "long" => DataType::Int64,
        "int32" => DataType::Int32,
        "float64" | "double" => DataType::Float64,
        "float32" => DataType::Float32,
        "string" | "str" | "utf8" => DataType::Utf8,
        "bool" | "boolean" => DataType::Boolean,
        _ => DataType::Utf8,
    }
}

#[derive(Clone)]
enum Scalar {
    Int64(i64),
    Float64(f64),
    Bool(bool),
    String(String),
}

fn rows_to_record_batch(
    py: Python<'_>,
    schema: &SchemaRef,
    rows: Vec<Py<PyAny>>,
) -> PyResult<RecordBatch> {
    let options = RecordBatchOptions::new().with_row_count(Some(rows.len()));
    let field_count = schema.fields().len();
    let mut columns: Vec<Vec<Option<Scalar>>> = vec![Vec::new(); field_count];

    for row in rows {
        let row_obj = row.bind(py);
        for (field_idx, column) in columns.iter_mut().enumerate() {
            let field = schema.field(field_idx);
            column.push(extract_value_from_row(row_obj, field_idx, field.name())?);
        }
    }

    let arrow_columns: Vec<_> = (0..field_count)
        .map(|field_idx| build_column_array(schema.field(field_idx).data_type(), &columns[field_idx]))
        .collect::<PyResult<Vec<_>>>()?;

    RecordBatch::try_new_with_options(schema.clone(), arrow_columns, &options)
        .map_err(|err| PyValueError::new_err(err.to_string()))
}

fn extract_value_from_row(
    row: &Bound<'_, PyAny>,
    field_index: usize,
    field_name: &str,
) -> PyResult<Option<Scalar>> {
    if row.is_instance_of::<PyTuple>() {
        let tuple = row.cast::<PyTuple>()?;
        let value = tuple.get_item(field_index)?;
        return value_to_scalar(value, field_name);
    }
    if row.is_instance_of::<PyList>() {
        let list = row.cast::<PyList>()?;
        let value = list.get_item(field_index)?;
        return value_to_scalar(value, field_name);
    }
    if row.is_instance_of::<PyDict>() {
        let dict = row.cast::<PyDict>()?;
        let item = dict.get_item(field_name)?;
        return match item {
            Some(item) => value_to_scalar(item, field_name),
            None => Ok(None),
        };
    }
    Err(PyTypeError::new_err(
        "Rows must be tuples, lists, or dicts keyed by field name",
    ))
}

fn value_to_scalar(value: Bound<'_, PyAny>, field_name: &str) -> PyResult<Option<Scalar>> {
    if value.is_none() {
        return Ok(None);
    }
    if value.is_instance_of::<PyBool>() {
        return Ok(Some(Scalar::Bool(value.extract::<bool>()?)));
    }
    if let Ok(v) = value.extract::<i64>() {
        return Ok(Some(Scalar::Int64(v)));
    }
    if let Ok(v) = value.extract::<f64>() {
        return Ok(Some(Scalar::Float64(v)));
    }
    if let Ok(v) = value.extract::<String>() {
        return Ok(Some(Scalar::String(v)));
    }
    let value_as_str = value.str()?.to_string();
    if value_as_str == field_name {
        return Ok(None);
    }
    Ok(Some(Scalar::String(value_as_str)))
}

fn build_column_array(data_type: &DataType, values: &[Option<Scalar>]) -> PyResult<Arc<dyn Array>> {
    match data_type {
        DataType::Int32 | DataType::Float32 => {
            let wide_type = if *data_type == DataType::Int32 {
                DataType::Int64
            } else {
                DataType::Float64
            };
            let wide = build_column_array(&wide_type, values)?;
            cast(wide.as_ref(), data_type).map_err(|err| PyValueError::new_err(err.to_string()))
        }
        DataType::Int64 => {
            let data = values
                .iter()
                .map(|value| match value {
                    Some(Scalar::Int64(v)) => Some(*v),
                    Some(Scalar::Float64(v)) => Some(*v as i64),
                    Some(Scalar::String(v)) => v.parse::<i64>().ok(),
                    _ => None,
                })
                .collect::<Vec<_>>();
            Ok(Arc::new(Int64Array::from(data)) as Arc<dyn Array>)
        }
        DataType::Float64 => {
            let data = values
                .iter()
                .map(|value| match value {
                    Some(Scalar::Float64(v)) => Some(*v),
                    Some(Scalar::Int64(v)) => Some(*v as f64),
                    Some(Scalar::String(v)) => v.parse::<f64>().ok(),
                    _ => None,
                })
                .collect::<Vec<_>>();
            Ok(Arc::new(Float64Array::from(data)) as Arc<dyn Array>)
        }
        DataType::Boolean => {
            let data = values
                .iter()
                .map(|value| match value {
                    Some(Scalar::Bool(v)) => Some(*v),
                    Some(Scalar::String(v)) => v.parse::<bool>().ok(),
                    _ => None,
                })
                .collect::<Vec<_>>();
            Ok(Arc::new(BooleanArray::from(data)) as Arc<dyn Array>)
        }
        DataType::Utf8 => {
            let data = values
                .iter()
                .map(|value| match value {
                    Some(Scalar::String(v)) => Some(v.clone()),
                    Some(Scalar::Int64(v)) => Some(v.to_string()),
                    Some(Scalar::Float64(v)) => Some(v.to_string()),
                    Some(Scalar::Bool(v)) => Some(v.to_string()),
                    _ => None,
                })
                .collect::<Vec<_>>();
            Ok(Arc::new(StringArray::from(data)) as Arc<dyn Array>)
        }
        other => Err(PyTypeError::new_err(format!("Unsupported row type: {other}"))),
    }
}

#[pymodule]
fn datafusion_py_reader(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<PythonTableProvider>()
}