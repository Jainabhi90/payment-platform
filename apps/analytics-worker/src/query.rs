use std::{
    collections::{BTreeMap, BTreeSet, HashSet},
    future::poll_fn,
    io::{self, Write},
    ops::ControlFlow,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use arrow::{
    array::{StringArray, TimestampMicrosecondArray},
    datatypes::DataType,
    ipc::writer::StreamWriter,
    record_batch::RecordBatch,
};
use bytes::Bytes;
use datafusion::{
    catalog::TableProvider,
    common::{
        DataFusionError, ExprSchema,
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
                BinaryOperator, Expr, GroupByExpr, ObjectName, ObjectNamePart, Query, SetExpr,
                Statement, TableFactor, Visit, Visitor,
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
    schema::{Dataset, MONEY, SCHEMA_VERSION, empty_totals, schema},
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

#[derive(Clone)]
struct QueryBudget {
    deadline: Instant,
    cancelled: Arc<AtomicBool>,
}

impl QueryBudget {
    fn check(&self) -> Result<(), E> {
        if self.cancelled.load(Ordering::Relaxed) || Instant::now() >= self.deadline {
            return Err(E::Timeout);
        }
        Ok(())
    }
}

struct CancelOnDrop(QueryBudget);

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.cancelled.store(true, Ordering::Relaxed);
    }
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
    let guard = query_budget(limits.timeout)?;
    timeout_at(guard.0.deadline, async {
        let Prepared { stream, pool } =
            prepare(scope, query_id, sql, manifest, parts, limits, &guard.0).await?;
        let mut output = Output {
            bytes: Vec::new(),
            maximum: limits.result_bytes,
            charge: MemoryConsumer::new("analytics result IPC").register(&pool),
            error: None,
        };
        let result = write_results(stream, &mut output, limits.result_rows, &guard.0).await;
        if let Some(err) = output.error {
            return Err(err);
        }
        Ok(QueryResult {
            metadata: QueryMetadata {
                query_id,
                snapshot_id: manifest.snapshot_id,
                as_of: manifest.as_of,
                completeness: manifest.completeness,
                definition_version: manifest.definition_version,
            },
            row_count: result?,
            arrow_ipc: Bytes::from(output.bytes),
        })
    })
    .await
    .map_err(|_| E::Timeout)?
}

fn query_budget(timeout: Duration) -> Result<CancelOnDrop, E> {
    if timeout.is_zero() {
        return Err(E::Timeout);
    }
    Ok(CancelOnDrop(QueryBudget {
        deadline: Instant::now().checked_add(timeout).ok_or(E::Timeout)?,
        cancelled: Arc::new(AtomicBool::new(false)),
    }))
}

struct Prepared {
    stream: SendableRecordBatchStream,
    pool: Arc<dyn MemoryPool>,
}

/// Internal projection consumer. It shares plan validation and execution limits with public SQL.
/// The byte cap covers decoded buffers rather than IPC, since these batches stay in-process.
pub(crate) async fn visit_query(
    scope: TenantContext,
    query_id: Uuid,
    sql: &'static str,
    manifest: &SnapshotManifest,
    parts: &BTreeMap<[u8; 32], Bytes>,
    limits: Limits,
    mut visit: impl FnMut(&RecordBatch) -> Result<(), E>,
) -> Result<(usize, usize), E> {
    let guard = query_budget(limits.timeout)?;
    timeout_at(guard.0.deadline, async {
        let Prepared { mut stream, pool } =
            prepare(scope, query_id, sql, manifest, parts, limits, &guard.0).await?;
        let charge = MemoryConsumer::new("FI projected facts").register(&pool);
        let mut rows = 0usize;
        let mut bytes = 0usize;
        while let Some(batch) = poll_fn(|cx| stream.as_mut().poll_next(cx)).await {
            guard.0.check()?;
            let batch = batch.map_err(execution_error)?;
            rows = rows
                .checked_add(batch.num_rows())
                .filter(|rows| *rows <= limits.result_rows)
                .ok_or(E::RowLimit)?;
            let size = batch.get_array_memory_size();
            bytes = bytes
                .checked_add(size)
                .filter(|bytes| *bytes <= limits.result_bytes)
                .ok_or(E::ByteLimit)?;
            // The caller reserves fixed row storage before planning. Charge projected buffers
            // as a conservative upper bound on additional retained values.
            charge.try_grow(size).map_err(execution_error)?;
            visit(&batch)?;
            tokio::task::yield_now().await;
        }
        guard.0.check()?;
        Ok((rows, bytes))
    })
    .await
    .map_err(|_| E::Timeout)?
}

async fn prepare(
    scope: TenantContext,
    query_id: Uuid,
    sql: &str,
    manifest: &SnapshotManifest,
    parts: &BTreeMap<[u8; 32], Bytes>,
    limits: Limits,
    budget: &QueryBudget,
) -> Result<Prepared, E> {
    validate_identity(scope, query_id, manifest)?;
    let (names, input_size) = check_manifest(manifest, parts, limits)?;
    let parsed = parse(sql, &names)?;
    budget.check()?;
    let manifest_parts = manifest.datasets.clone();
    let as_of = manifest.as_of;
    let parts = parts.clone();
    let load_budget = budget.clone();
    let (tables, resident) = tokio::task::spawn_blocking(move || {
        load(
            scope,
            as_of,
            &manifest_parts,
            &parts,
            input_size,
            limits,
            &load_budget,
        )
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
        .set_bool("datafusion.execution.enforce_batch_size_in_joins", true)
        .set_bool("datafusion.sql_parser.parse_float_as_decimal", true);
    let context = SessionContext::new_with_config_rt(config, runtime);

    let mut authorized = AuthorizedTables::new();
    for (dataset, batches) in tables {
        let rows = batches.iter().map(RecordBatch::num_rows).sum();
        let table =
            Arc::new(MemTable::try_new(schema(dataset), vec![batches]).map_err(execution_error)?);
        context
            .register_table(dataset.name(), table.clone())
            .map_err(execution_error)?;
        authorized.insert(dataset.name(), (table, rows));
    }

    // Planning/optimization include synchronous work. Keep them off the caller's async
    // executor so the enclosing deadline can expire even while the planner is working.
    let runtime = tokio::runtime::Handle::current();
    let plan_budget = budget.clone();
    let stream = tokio::task::spawn_blocking(move || {
        runtime.block_on(async {
            plan_budget.check()?;
            let state = context.state();
            let plan = state
                .statement_to_plan(parsed)
                .await
                .map_err(|_| E::QueryRejected)?;
            plan_budget.check()?;
            validate_plan(&plan, &authorized, true)?;
            let plan = state.optimize(&plan).map_err(execution_error)?;
            plan_budget.check()?;
            validate_plan(&plan, &authorized, false)?;
            let stream = context
                .execute_logical_plan(plan)
                .await
                .map_err(execution_error)?
                .execute_stream()
                .await
                .map_err(execution_error)?;
            plan_budget.check()?;
            Ok::<_, E>(stream)
        })
    })
    .await
    .map_err(|_| E::QueryFailed)??;
    Ok(Prepared { stream, pool })
}

pub(crate) fn validate_identity(
    scope: TenantContext,
    query_id: Uuid,
    manifest: &SnapshotManifest,
) -> Result<(), E> {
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
    Ok(())
}

pub(crate) fn check_manifest(
    manifest: &SnapshotManifest,
    bytes: &BTreeMap<[u8; 32], Bytes>,
    limits: Limits,
) -> Result<(BTreeSet<&'static str>, usize), E> {
    if manifest.datasets.is_empty() || bytes.len() > MAX_PARTS {
        return Err(E::Manifest);
    }
    let mut names = BTreeSet::new();
    let mut seen = BTreeSet::new();
    let mut rows = 0usize;
    let mut size = 0usize;
    for table in &manifest.datasets {
        if table.dataset.synthetic_only() && !manifest.scope.is_test() {
            return Err(E::Scope);
        }
        if table.schema_version != SCHEMA_VERSION || !names.insert(table.dataset.name()) {
            return Err(E::Manifest);
        }
        let expected_totals = empty_totals(table.dataset);
        for part in &table.parts {
            if part.totals.keys().ne(expected_totals.keys())
                || !seen.insert(part.sha256)
                || seen.len() > MAX_PARTS
            {
                return Err(E::Manifest);
            }
            let buffer = bytes.get(&part.sha256).ok_or(E::Manifest)?;
            part.check_size(buffer.len())?;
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
    as_of: i64,
    tables: &[DatasetManifest],
    parts: &BTreeMap<[u8; 32], Bytes>,
    input_size: usize,
    limits: Limits,
    budget: &QueryBudget,
) -> Result<(Loaded, usize), E> {
    let mut resident = 0usize;
    let mut loaded = Vec::with_capacity(tables.len());
    for table in tables {
        budget.check()?;
        let mut batches = Vec::new();
        let mut identities = HashSet::new();
        for part in &table.parts {
            let bytes = parts.get(&part.sha256).ok_or(E::Manifest)?;
            decode_part(
                scope,
                table.dataset,
                part,
                bytes.clone(),
                || budget.check(),
                |batch| {
                    let timestamps = batch
                        .column_by_name(table.dataset.watermark_column())
                        .and_then(|column| {
                            column.as_any().downcast_ref::<TimestampMicrosecondArray>()
                        })
                        .ok_or(E::Schema)?;
                    if timestamps
                        .values()
                        .iter()
                        .any(|timestamp| *timestamp > as_of)
                    {
                        return Err(E::Manifest);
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
                        identities
                            .try_reserve(batch.num_rows())
                            .map_err(|_| E::MemoryLimit)?;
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
                },
            )?;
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
        || statement
            .visit(&mut SqlGuard {
                names,
                visited_query: false,
            })
            .is_break()
    {
        return Err(E::QueryRejected);
    }
    Ok(parsed)
}

struct SqlGuard<'a> {
    names: &'a BTreeSet<&'static str>,
    visited_query: bool,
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
        let SetExpr::Select(select) = query.body.as_ref() else {
            return ControlFlow::Break(());
        };
        let modifiers = match &select.group_by {
            GroupByExpr::All(modifiers) | GroupByExpr::Expressions(_, modifiers) => modifiers,
        };
        if self.visited_query
            || query.with.is_some()
            || !query.locks.is_empty()
            || select.into.is_some()
            || !modifiers.is_empty()
        {
            return ControlFlow::Break(());
        }
        self.visited_query = true;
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
            | Expr::InSubquery { .. }
            | Expr::GroupingSets(_)
            | Expr::Cube(_)
            | Expr::Rollup(_) => return ControlFlow::Break(()),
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

type AuthorizedTables<'a> = BTreeMap<&'a str, (Arc<dyn TableProvider>, usize)>;

fn validate_plan(
    plan: &LogicalPlan,
    tables: &AuthorizedTables<'_>,
    require_scan: bool,
) -> Result<(), E> {
    let mut scans = 0usize;
    let mut aggregate = false;
    let mut cardinality = Some(1_i64);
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
                if let PlanExpr::AggregateFunction(function) = expression {
                    aggregate = true;
                    if function.func.name() == "sum"
                        && !matches!((node, function.params.args.as_slice()),
                            (LogicalPlan::Aggregate(plan), [PlanExpr::Column(column)])
                            if plan.input.schema().field_from_column(column).is_ok_and(|field|
                                field.data_type() == &MONEY))
                    {
                        return Err(DataFusionError::Plan(
                            "analytics SUM requires a monetary column".into(),
                        ));
                    }
                }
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
            let Some((_, rows)) = tables
                .get(scan.table_name.table())
                .filter(|(allowed, _)| Arc::ptr_eq(allowed, &source))
            else {
                return Err(DataFusionError::Plan(
                    "unrecognized analytics source".into(),
                ));
            };
            // Each factor includes an unmatched-row allowance for outer joins.
            cardinality = cardinality
                .and_then(|bound| bound.checked_mul(i64::try_from(*rows).ok()?.checked_add(1)?));
            scans += 1;
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .map_err(|_| E::QueryRejected)?;
    // COUNT has an i64 result. Under that row cap the sum of bounded minor units
    // also fits its Decimal128(38, 0) result, including any signed intermediate sum.
    if (require_scan && scans == 0) || (aggregate && cardinality.is_none()) {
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
    budget: &QueryBudget,
) -> Result<usize, E> {
    budget.check()?;
    let mut writer = StreamWriter::try_new(output, &stream.schema()).map_err(|_| E::QueryFailed)?;
    let mut rows = 0usize;
    while let Some(batch) = poll_fn(|cx| stream.as_mut().poll_next(cx)).await {
        budget.check()?;
        let batch = batch.map_err(execution_error)?;
        rows = rows.checked_add(batch.num_rows()).ok_or(E::RowLimit)?;
        if rows > max_rows {
            return Err(E::RowLimit);
        }
        writer.write(&batch).map_err(|_| E::QueryFailed)?;
        tokio::task::yield_now().await;
    }
    writer.finish().map_err(|_| E::QueryFailed)?;
    budget.check()?;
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

    #[tokio::test]
    async fn dropping_request_stops_blocking_work_at_its_next_checkpoint() {
        let (entered, ready) = tokio::sync::oneshot::channel();
        let (resume, paused) = std::sync::mpsc::channel();
        let guard = CancelOnDrop(QueryBudget {
            deadline: Instant::now() + Duration::from_secs(60),
            cancelled: Arc::new(AtomicBool::new(false)),
        });
        let budget = guard.0.clone();
        let worker = tokio::task::spawn_blocking(move || {
            budget.check()?;
            entered.send(()).unwrap();
            paused.recv().unwrap();
            budget.check()
        });
        ready.await.unwrap();
        drop(guard);
        resume.send(()).unwrap();
        assert_eq!(worker.await.unwrap(), Err(E::Timeout));
    }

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
