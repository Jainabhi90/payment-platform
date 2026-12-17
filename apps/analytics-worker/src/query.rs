use std::{
    collections::{BTreeMap, BTreeSet, HashSet},
    future::poll_fn,
    io::{self, Write},
    ops::ControlFlow,
    sync::Arc,
    time::Duration,
};

use arrow::{
    array::StringArray, datatypes::DataType, ipc::writer::StreamWriter, record_batch::RecordBatch,
};
use bytes::Bytes;
use datafusion::{
    catalog::TableProvider,
    common::{
        DataFusionError,
        tree_node::{TreeNode, TreeNodeRecursion},
    },
    datasource::{MemTable, source_as_provider},
    execution::{
        disk_manager::{DiskManagerBuilder, DiskManagerMode},
        memory_pool::{GreedyMemoryPool, MemoryConsumer, MemoryPool, MemoryReservation},
        runtime_env::RuntimeEnvBuilder,
    },
    logical_expr::{Expr as PlanExpr, LogicalPlan},
    physical_plan::SendableRecordBatchStream,
    prelude::{SessionConfig, SessionContext},
    sql::{
        parser::Statement as Parsed,
        sqlparser::{
            ast::{
                BinaryOperator, Expr, ObjectName, ObjectNamePart, Query, SetExpr, Statement,
                TableFactor, Visit, Visitor,
            },
            dialect::GenericDialect,
            tokenizer::{Token, Tokenizer},
        },
    },
};
use domain::{TenantContext, Uuid};
use tokio::time::{Instant, timeout_at};

use crate::{
    AnalyticsError as E,
    parquet::{BATCH_ROWS, PartManifest, decode_part},
    schema::{Dataset, SCHEMA_VERSION, schema},
};

const MAX_SQL_BYTES: usize = 8192;
const MAX_TOKENS: usize = 256;
const MAX_NESTING: usize = 16;
const MAX_PARTS: usize = 256;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Completeness {
    Complete,
    Partial,
}

#[derive(Debug, Clone)]
pub struct DatasetManifest {
    pub dataset: Dataset,
    pub schema_version: u32,
    pub parts: Vec<PartManifest>,
}

/// Provide the already authorized, atomically published manifest from the export adapter.
/// as_of is the UTC export watermark in microseconds since the Unix epoch.
#[derive(Debug, Clone)]
pub struct SnapshotManifest {
    pub scope: TenantContext,
    pub snapshot_id: Uuid,
    pub as_of: i64,
    pub completeness: Completeness,
    pub definition_version: u32,
    pub datasets: Vec<DatasetManifest>,
}

#[derive(Debug, Clone, Copy)]
pub struct Limits {
    pub timeout: Duration,
    pub memory_bytes: usize,
    pub input_bytes: usize,
    pub input_rows: usize,
    pub result_rows: usize,
    /// Maximum serialized Arrow IPC stream size, including metadata.
    pub result_bytes: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            timeout: Duration::from_secs(5),
            memory_bytes: 64 * 1024 * 1024,
            input_bytes: 16 * 1024 * 1024,
            input_rows: 100_000,
            result_rows: 10_000,
            result_bytes: 4 * 1024 * 1024,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QueryMetadata {
    pub query_id: Uuid,
    pub snapshot_id: Uuid,
    pub as_of: i64,
    pub completeness: Completeness,
    pub definition_version: u32,
}

#[derive(Debug)]
pub struct QueryResult {
    pub metadata: QueryMetadata,
    pub row_count: usize,
    pub arrow_ipc: Bytes,
}

/// SQL has access only to validated MemTables built from the authorized manifest bytes.
/// The adapter resolves storage before calling this function. SQL never supplies a location.
pub async fn query(
    scope: TenantContext,
    query_id: Uuid,
    sql: &str,
    manifest: &SnapshotManifest,
    parts: &BTreeMap<[u8; 32], Bytes>,
    limits: Limits,
) -> Result<QueryResult, E> {
    if limits.timeout.is_zero() {
        return Err(E::Timeout);
    }
    let deadline = Instant::now()
        .checked_add(limits.timeout)
        .ok_or(E::Timeout)?;
    timeout_at(
        deadline,
        run(scope, query_id, sql, manifest, parts, limits, deadline),
    )
    .await
    .map_err(|_| E::Timeout)?
}

async fn run(
    scope: TenantContext,
    query_id: Uuid,
    sql: &str,
    manifest: &SnapshotManifest,
    parts: &BTreeMap<[u8; 32], Bytes>,
    limits: Limits,
    deadline: Instant,
) -> Result<QueryResult, E> {
    if scope != manifest.scope {
        return Err(E::Scope);
    }
    if query_id.is_nil()
        || manifest.snapshot_id.is_nil()
        || manifest.as_of <= 0
        || manifest.definition_version == 0
    {
        return Err(E::Manifest);
    }
    let (names, input_size) = check_manifest(manifest, parts, limits)?;
    let parsed = parse(sql, &names)?;
    let manifest_parts = manifest.datasets.clone();
    let parts = parts.clone();
    let (tables, resident) = tokio::task::spawn_blocking(move || {
        load(scope, &manifest_parts, &parts, input_size, limits, deadline)
    })
    .await
    .map_err(|_| E::QueryFailed)??;
    let available = limits
        .memory_bytes
        .checked_sub(resident)
        .filter(|n| *n > 0)
        .ok_or(E::MemoryLimit)?;
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(available));
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::clone(&pool))
        .with_disk_manager_builder(
            DiskManagerBuilder::default().with_mode(DiskManagerMode::Disabled),
        )
        .build_arc()
        .map_err(execution_error)?;
    let config = SessionConfig::new()
        .with_information_schema(false)
        .with_target_partitions(1)
        .with_batch_size(BATCH_ROWS)
        .set_bool("datafusion.sql_parser.parse_float_as_decimal", true);
    let context = SessionContext::new_with_config_rt(config, runtime);

    let mut authorized: BTreeMap<&str, Arc<dyn TableProvider>> = BTreeMap::new();
    for (dataset, batches) in tables {
        let table =
            Arc::new(MemTable::try_new(schema(dataset), vec![batches]).map_err(execution_error)?);
        context
            .register_table(dataset.name(), table.clone())
            .map_err(execution_error)?;
        authorized.insert(dataset.name(), table);
    }

    // Planning/optimization include synchronous work. Keep them off the caller's async
    // executor so the enclosing deadline can expire even while the planner is working.
    let runtime = tokio::runtime::Handle::current();
    let stream = tokio::task::spawn_blocking(move || {
        runtime.block_on(async {
            if Instant::now() >= deadline {
                return Err(E::Timeout);
            }
            let state = context.state();
            let plan = state
                .statement_to_plan(parsed)
                .await
                .map_err(|_| E::QueryRejected)?;
            validate_plan(&plan, &authorized, true)?;
            let plan = state.optimize(&plan).map_err(execution_error)?;
            validate_plan(&plan, &authorized, false)?;
            if Instant::now() >= deadline {
                return Err(E::Timeout);
            }
            context
                .execute_logical_plan(plan)
                .await
                .map_err(execution_error)?
                .execute_stream()
                .await
                .map_err(execution_error)
        })
    })
    .await
    .map_err(|_| E::QueryFailed)??;
    let mut output = Output {
        bytes: Vec::new(),
        maximum: limits.result_bytes,
        charge: MemoryConsumer::new("analytics result IPC").register(&pool),
        error: None,
    };
    let result = write_results(stream, &mut output, limits.result_rows, deadline).await;
    if let Some(err) = output.error {
        return Err(err);
    }
    let row_count = result?;
    Ok(QueryResult {
        metadata: QueryMetadata {
            query_id,
            snapshot_id: manifest.snapshot_id,
            as_of: manifest.as_of,
            completeness: manifest.completeness,
            definition_version: manifest.definition_version,
        },
        row_count,
        arrow_ipc: Bytes::from(output.bytes),
    })
}

fn check_manifest(
    manifest: &SnapshotManifest,
    bytes: &BTreeMap<[u8; 32], Bytes>,
    limits: Limits,
) -> Result<(BTreeSet<&'static str>, usize), E> {
    if manifest.datasets.is_empty() || manifest.datasets.len() > 9 || bytes.len() > MAX_PARTS {
        return Err(E::Manifest);
    }
    let mut names = BTreeSet::new();
    let mut seen = BTreeSet::new();
    let mut rows = 0usize;
    let mut size = 0usize;
    for table in &manifest.datasets {
        if table.schema_version != SCHEMA_VERSION || !names.insert(table.dataset.name()) {
            return Err(E::Manifest);
        }
        for part in &table.parts {
            if !seen.insert(part.sha256) || seen.len() > MAX_PARTS {
                return Err(E::Manifest);
            }
            let buffer = bytes.get(&part.sha256).ok_or(E::Manifest)?;
            size = size.checked_add(buffer.len()).ok_or(E::InputLimit)?;
            rows = rows.checked_add(part.row_count).ok_or(E::InputLimit)?;
            if size > limits.input_bytes || rows > limits.input_rows {
                return Err(E::InputLimit);
            }
        }
    }
    if seen.len() != bytes.len() {
        return Err(E::Manifest);
    }
    if size >= limits.memory_bytes {
        return Err(E::MemoryLimit);
    }
    Ok((names, size))
}

type Loaded = Vec<(Dataset, Vec<RecordBatch>)>;

fn load(
    scope: TenantContext,
    tables: &[DatasetManifest],
    parts: &BTreeMap<[u8; 32], Bytes>,
    input_size: usize,
    limits: Limits,
    deadline: Instant,
) -> Result<(Loaded, usize), E> {
    let mut resident = 0usize;
    let mut loaded = Vec::with_capacity(tables.len());
    for table in tables {
        let mut batches = Vec::new();
        let mut identities = HashSet::new();
        for part in &table.parts {
            if Instant::now() >= deadline {
                return Err(E::Timeout);
            }
            let bytes = parts.get(&part.sha256).ok_or(E::Manifest)?;
            decode_part(scope, table.dataset, part, bytes.clone(), |batch| {
                if Instant::now() >= deadline {
                    return Err(E::Timeout);
                }
                resident = resident
                    .checked_add(batch.get_array_memory_size())
                    .ok_or(E::MemoryLimit)?;
                if let Some(key) = table.dataset.identity() {
                    let projected = identities
                        .len()
                        .checked_add(batch.num_rows())
                        .and_then(|n| n.checked_mul(64))
                        .ok_or(E::MemoryLimit)?;
                    if resident.checked_add(projected).ok_or(E::MemoryLimit)?
                        > limits.memory_bytes - input_size
                    {
                        return Err(E::MemoryLimit);
                    }
                    let ids = batch
                        .column_by_name(key)
                        .and_then(|column| column.as_any().downcast_ref::<StringArray>())
                        .ok_or(E::Schema)?;
                    for value in ids.iter().flatten() {
                        if !identities.insert(value.parse::<Uuid>().map_err(|_| E::Data)?) {
                            // A published snapshot cannot count two revisions of one entity as two facts.
                            return Err(E::Manifest);
                        }
                    }
                } else if resident > limits.memory_bytes - input_size {
                    return Err(E::MemoryLimit);
                }
                batches.push(batch);
                Ok(())
            })?;
        }
        loaded.push((table.dataset, batches));
    }
    Ok((loaded, resident))
}

fn parse(sql: &str, names: &BTreeSet<&'static str>) -> Result<Parsed, E> {
    if sql.len() > MAX_SQL_BYTES {
        return Err(E::QueryRejected);
    }
    let dialect = GenericDialect {};
    let tokens = Tokenizer::new(&dialect, sql)
        .tokenize()
        .map_err(|_| E::QueryRejected)?;
    let mut depth = 0usize;
    let mut count = 0usize;
    for token in tokens {
        if matches!(token, Token::Whitespace(_)) {
            continue;
        }
        count += 1;
        match token {
            Token::LParen => depth += 1,
            Token::RParen => depth = depth.checked_sub(1).ok_or(E::QueryRejected)?,
            _ => {}
        }
        if depth > MAX_NESTING || count > MAX_TOKENS {
            return Err(E::QueryRejected);
        }
    }
    let mut statements = datafusion::sql::parser::DFParser::parse_sql_with_dialect(sql, &dialect)
        .map_err(|_| E::QueryRejected)?;
    let parsed = statements
        .pop_front()
        .filter(|_| statements.is_empty())
        .ok_or(E::QueryRejected)?;
    let Parsed::Statement(statement) = &parsed else {
        return Err(E::QueryRejected);
    };
    if !matches!(statement.as_ref(), Statement::Query(_))
        || statement.visit(&mut SqlGuard { names }).is_break()
    {
        return Err(E::QueryRejected);
    }
    Ok(parsed)
}

struct SqlGuard<'a> {
    names: &'a BTreeSet<&'static str>,
}

fn bare_name(name: &ObjectName) -> Option<String> {
    let [ObjectNamePart::Identifier(name)] = name.0.as_slice() else {
        return None;
    };
    Some(if name.quote_style.is_none() {
        name.value.to_ascii_lowercase()
    } else {
        name.value.clone()
    })
}

impl Visitor for SqlGuard<'_> {
    type Break = ();

    fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<()> {
        if query.with.is_some()
            || !query.locks.is_empty()
            || !matches!(query.body.as_ref(), SetExpr::Select(select) if select.into.is_none())
        {
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_table_factor(&mut self, factor: &TableFactor) -> ControlFlow<()> {
        match factor {
            TableFactor::Table {
                name,
                args: None,
                version: None,
                sample: None,
                json_path: None,
                with_ordinality: false,
                with_hints,
                partitions,
                index_hints,
                ..
            } if with_hints.is_empty()
                && partitions.is_empty()
                && index_hints.is_empty()
                && bare_name(name).is_some_and(|name| self.names.contains(name.as_str())) =>
            {
                ControlFlow::Continue(())
            }
            _ => ControlFlow::Break(()),
        }
    }

    fn pre_visit_statement(&mut self, statement: &Statement) -> ControlFlow<()> {
        if matches!(statement, Statement::Query(_)) {
            ControlFlow::Continue(())
        } else {
            ControlFlow::Break(())
        }
    }

    fn pre_visit_expr(&mut self, expression: &Expr) -> ControlFlow<()> {
        match expression {
            Expr::Function(function)
                if function.over.is_none()
                    && bare_name(&function.name).is_some_and(|name| {
                        matches!(name.as_str(), "sum" | "count" | "min" | "max")
                    }) => {}
            Expr::Function(_)
            | Expr::Cast { .. }
            | Expr::Subquery(_)
            | Expr::Exists { .. }
            | Expr::InSubquery { .. } => return ControlFlow::Break(()),
            Expr::BinaryOp { op, .. }
                if !matches!(
                    op,
                    BinaryOperator::Plus
                        | BinaryOperator::Minus
                        | BinaryOperator::Eq
                        | BinaryOperator::NotEq
                        | BinaryOperator::Lt
                        | BinaryOperator::LtEq
                        | BinaryOperator::Gt
                        | BinaryOperator::GtEq
                        | BinaryOperator::And
                        | BinaryOperator::Or
                ) =>
            {
                return ControlFlow::Break(());
            }
            _ => {}
        }
        ControlFlow::Continue(())
    }
}

fn validate_plan(
    plan: &LogicalPlan,
    tables: &BTreeMap<&str, Arc<dyn TableProvider>>,
    require_scan: bool,
) -> Result<(), E> {
    let mut scans = 0usize;
    plan.apply(|node| {
        if !matches!(
            node,
            LogicalPlan::Projection(_)
                | LogicalPlan::Filter(_)
                | LogicalPlan::Aggregate(_)
                | LogicalPlan::Sort(_)
                | LogicalPlan::Join(_)
                | LogicalPlan::Limit(_)
                | LogicalPlan::SubqueryAlias(_)
                | LogicalPlan::EmptyRelation(_)
                | LogicalPlan::Distinct(_)
                | LogicalPlan::TableScan(_)
        ) || node.schema().fields().iter().any(|f| {
            matches!(
                f.data_type(),
                DataType::Float16 | DataType::Float32 | DataType::Float64
            )
        }) {
            return Err(DataFusionError::Plan("restricted analytics plan".into()));
        }
        // Initial SQL joins can still carry their equijoin predicate as a filter. Once optimized,
        // reject joins without resolved equality keys rather than allow an unbounded nested loop.
        if let LogicalPlan::Join(join) = node
            && join.on.is_empty()
            && (!require_scan || join.filter.is_none())
        {
            return Err(DataFusionError::Plan(
                "analytics join requires equality keys".into(),
            ));
        }
        for expression in node.expressions() {
            expression.apply(|expression| {
                let datatype = match expression {
                    PlanExpr::Literal(value, _) => Some(value.data_type()),
                    PlanExpr::Cast(cast) => Some(cast.field.data_type().clone()),
                    PlanExpr::TryCast(cast) => Some(cast.field.data_type().clone()),
                    _ => None,
                };
                if matches!(
                    datatype,
                    Some(DataType::Float16 | DataType::Float32 | DataType::Float64)
                ) {
                    return Err(DataFusionError::Plan("inexact analytics expression".into()));
                }
                Ok(TreeNodeRecursion::Continue)
            })?;
        }
        if let LogicalPlan::TableScan(scan) = node {
            let source = source_as_provider(&scan.source)?;
            if !tables.values().any(|allowed| Arc::ptr_eq(allowed, &source)) {
                return Err(DataFusionError::Plan(
                    "unrecognized analytics source".into(),
                ));
            }
            scans += 1;
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .map_err(|_| E::QueryRejected)?;
    if require_scan && scans == 0 {
        return Err(E::QueryRejected);
    }
    Ok(())
}

struct Output {
    bytes: Vec<u8>,
    maximum: usize,
    charge: MemoryReservation,
    error: Option<E>,
}

impl Write for Output {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > self.maximum.saturating_sub(self.bytes.len()) {
            self.error = Some(E::ByteLimit);
        } else if self.charge.try_grow(bytes.len()).is_err()
            || self.bytes.try_reserve_exact(bytes.len()).is_err()
        {
            self.error = Some(E::MemoryLimit);
        }
        if self.error.is_some() {
            return Err(io::Error::other("analytics output budget"));
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

async fn write_results(
    mut stream: SendableRecordBatchStream,
    output: &mut Output,
    max_rows: usize,
    deadline: Instant,
) -> Result<usize, E> {
    let mut writer = StreamWriter::try_new(output, &stream.schema()).map_err(|_| E::QueryFailed)?;
    let mut rows = 0usize;
    while let Some(batch) = poll_fn(|cx| stream.as_mut().poll_next(cx)).await {
        if Instant::now() >= deadline {
            return Err(E::Timeout);
        }
        let batch = batch.map_err(execution_error)?;
        rows = rows.checked_add(batch.num_rows()).ok_or(E::RowLimit)?;
        if rows > max_rows {
            return Err(E::RowLimit);
        }
        writer.write(&batch).map_err(|_| E::QueryFailed)?;
    }
    writer.finish().map_err(|_| E::QueryFailed)?;
    if Instant::now() >= deadline {
        return Err(E::Timeout);
    }
    Ok(rows)
}

fn execution_error(error: DataFusionError) -> E {
    if matches!(error.find_root(), DataFusionError::ResourcesExhausted(_)) {
        E::MemoryLimit
    } else {
        E::QueryFailed
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retained_ipc_bytes_share_the_execution_memory_pool() {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(12));
        let operator = MemoryConsumer::new("operator").register(&pool);
        operator.try_grow(7).unwrap();
        let mut output = Output {
            bytes: Vec::new(),
            maximum: 20,
            charge: MemoryConsumer::new("result").register(&pool),
            error: None,
        };
        output.write_all(&[0; 5]).unwrap();
        assert_eq!(pool.reserved(), 12);
        assert!(output.write_all(&[0]).is_err());
        assert_eq!(output.error, Some(E::MemoryLimit));
        assert_eq!(output.bytes.len(), 5);
    }
}
