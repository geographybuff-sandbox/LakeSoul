// Test-fork probe, not part of any pull request.
use std::sync::Arc;
use std::time::Instant;

use arrow::compute::cast;
use arrow::util::pretty::pretty_format_batches;
use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use datafusion::prelude::SessionContext;
use lakesoul_ivm::{
    IVM_EPOCH_COLUMN, IVM_ROW_KINDS_COLUMN, IvmRuntime, IvmSqlExecutor, IvmTable,
    IvmTableOptions,
};

type Row = (i64, &'static str, &'static str, &'static str);
type Steps = &'static [&'static [Row]];

fn schema(value_type: &DataType) -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("g", DataType::Utf8, false),
        Field::new("v", value_type.clone(), true),
        Field::new("op", DataType::Utf8, false),
    ]))
}

fn root() -> String {
    std::env::var("PROBE_DIR").unwrap()
}

async fn make_source(runtime: &IvmRuntime, tag: &str, keyed: bool, t: &DataType) -> IvmTable {
    let name = format!("probe_src_{tag}");
    let mut options =
        IvmTableOptions::new(name.clone(), format!("file://{}/{name}", root()), schema(t))
            .with_cdc_column("op");
    if keyed {
        options = options.with_primary_keys(vec!["k".to_string()]);
    }
    runtime.create_table(options).await.unwrap()
}

async fn make_target(
    runtime: &IvmRuntime,
    tag: &str,
    fields: &[(&str, DataType)],
    keyed: bool,
) -> IvmTable {
    let name = format!("probe_mv_{tag}");
    let mut all = fields
        .iter()
        .map(|(name, t)| {
            let required = *name == "g" && keyed || *name == "id"
                || matches!(*name, "count_v" | "__ivm_nonnull_count");
            Field::new(*name, t.clone(), !required)
        })
        .collect::<Vec<_>>();
    all.push(Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false));
    all.push(Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false));
    let rollup = fields[0].0 == "__ivm_grouping";
    if rollup {
        all[0] = Field::new("__ivm_grouping", DataType::Int64, false);
    }
    let mut options = IvmTableOptions::new(
        name.clone(),
        format!("file://{}/{name}", root()),
        Arc::new(Schema::new(all)),
    );
    if rollup {
        options = options.with_primary_keys(vec!["__ivm_grouping".to_string(), "g".to_string()]);
    } else if fields[0].0 == "id" {
        options = options.with_primary_keys(vec!["id".to_string()]);
    } else if keyed {
        options = options.with_primary_keys(vec!["g".to_string()]);
    }
    runtime.create_table(options).await.unwrap()
}

async fn append(runtime: &IvmRuntime, source: &IvmTable, t: &DataType, rows: &[Row]) {
    let values: ArrayRef =
        Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.2)));
    let batch = RecordBatch::try_new(
        schema(t),
        vec![
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.1))),
            cast(&values, t).unwrap(),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.3))),
        ],
    )
    .unwrap();
    source.append_batch(runtime.client(), batch).await.unwrap();
}

/// Run the statement and compare the target with a fresh SELECT.
async fn check(
    label: &str,
    executor: &IvmSqlExecutor,
    source: &IvmTable,
    target: &IvmTable,
    select: &str,
) {
    let runtime = executor.runtime();
    let query = select.replace("SRC", &source.table_name);
    let statement = format!("INSERT INTO {} {query}", target.table_name);
    let action = match executor.execute(&statement).await {
        Ok(execution) => execution.action.label().to_string(),
        Err(error) => {
            let text = format!("{error} | {error:?}").replace('\n', " ");
            println!("PROBE {label}: ERROR {}", text.chars().take(700).collect::<String>());
            return;
        }
    };
    let context = SessionContext::new();
    for table in [source, target] {
        context
            .register_table(table.table_name.as_str(), Arc::new(runtime.table_provider(table)))
            .unwrap();
    }
    let show = async |sql: String| {
        let batches = context.sql(&sql).await.unwrap().collect().await.unwrap();
        pretty_format_batches(&batches)
            .unwrap()
            .to_string()
            .lines()
            .skip(3)
            .filter(|line| !line.starts_with('+'))
            .map(|line| line.split_whitespace().collect::<Vec<_>>().join(" "))
            .collect::<Vec<_>>()
            .join(" ")
    };
    let columns = target
        .schema
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .filter(|name| name != IVM_ROW_KINDS_COLUMN && !name.starts_with("__ivm"))
        .collect::<Vec<_>>()
        .join(", ");
    let mv = show(format!("select {columns} from {} order by 1, 2", target.table_name)).await;
    let sql = show(format!("select * from ({query}) order by 1, 2")).await;
    let verdict = if mv == sql { "same" } else { "DIFFERENT" };
    println!("PROBE {label} [{action}] {verdict}: mv {mv} / select {sql}");
}

const THIRDS: Steps = &[
    &[(1, "x", "1.00", "insert"), (2, "x", "1.00", "insert")],
    &[(3, "x", "2.00", "insert")],
    &[(1, "x", "1.00", "delete")],
];
const INTS: Steps = &[
    &[(1, "x", "1", "insert"), (2, "x", "1", "insert")],
    &[(3, "x", "2", "insert")],
    &[(1, "x", "1", "delete")],
];
const ISSUE1: Steps = &[
    &[(1, "x", "4611686018427387904", "insert")],
    &[(2, "x", "4611686018427387904", "insert")],
    &[(1, "x", "4611686018427387904", "delete")],
];
const ISSUE2: Steps = &[
    &[(1, "x", "9007199254740993", "insert"), (2, "x", "-9007199254740992", "insert")],
    &[(3, "x", "2", "insert")],
    &[(2, "x", "-9007199254740992", "delete")],
];
const F2: Steps = &[
    &[(1, "x", "100000000000000000000", "insert"), (2, "x", "1", "insert")],
    &[(1, "x", "100000000000000000000", "delete")],
    &[(3, "x", "7", "insert")],
];

#[test_log::test(tokio::test)]
async fn probe_steps() {
    use DataType::*;
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let executor = Arc::new(IvmSqlExecutor::new(runtime));
    let dec = Decimal128(10, 2);
    let wide = Decimal128(30, 2);
    let f = Float64;
    let g = ("g", Utf8);
    let cases: Vec<(&str, bool, DataType, Vec<(&str, DataType)>, bool, &str, Steps)> = vec![
        ("dec SUM(cast),AVG(cast)", true, dec.clone(), vec![g.clone(), ("s", f.clone()), ("a", f.clone())], true,
            "SELECT g, SUM(CAST(v AS DOUBLE)) AS s, AVG(CAST(v AS DOUBLE)) AS a FROM SRC GROUP BY g", THIRDS),
        ("dec SUM(v),AVG(cast)", true, dec.clone(), vec![g.clone(), ("s", Decimal128(20, 2)), ("a", f.clone())], true,
            "SELECT g, SUM(v) AS s, AVG(CAST(v AS DOUBLE)) AS a FROM SRC GROUP BY g", THIRDS),
        ("dec AVG(cast),COUNT(v)", true, dec.clone(), vec![g.clone(), ("a", f.clone()), ("c", Int64)], true,
            "SELECT g, AVG(CAST(v AS DOUBLE)) AS a, COUNT(v) AS c FROM SRC GROUP BY g", THIRDS),
        ("dec AVG(cast),COUNT(*)", true, dec.clone(), vec![g.clone(), ("a", f.clone()), ("c", Int64)], true,
            "SELECT g, AVG(CAST(v AS DOUBLE)) AS a, COUNT(*) AS c FROM SRC GROUP BY g", THIRDS),
        ("dec ROLLUP SUM(cast),AVG(cast)", true, dec.clone(), vec![("__ivm_grouping", Int64), ("g", Utf8), ("s", f.clone()), ("a", f.clone())], false,
            "SELECT g, SUM(CAST(v AS DOUBLE)) AS s, AVG(CAST(v AS DOUBLE)) AS a FROM SRC GROUP BY ROLLUP(g)", THIRDS),
        ("dec ROLLUP AVG(cast)", true, dec.clone(), vec![("__ivm_grouping", Int64), ("g", Utf8), ("a", f.clone())], false,
            "SELECT g, AVG(CAST(v AS DOUBLE)) AS a FROM SRC GROUP BY ROLLUP(g)", THIRDS),
        ("dec AVG(cast)", true, dec.clone(), vec![g.clone(), ("a", f.clone())], true,
            "SELECT g, AVG(CAST(v AS DOUBLE)) AS a FROM SRC GROUP BY g", THIRDS),
        ("dec AVG(cast) large delete", true, wide.clone(), vec![g.clone(), ("a", f.clone())], true,
            "SELECT g, AVG(CAST(v AS DOUBLE)) AS a FROM SRC GROUP BY g", F2),
        ("dec SUM(cast),AVG(cast) large delete", true, wide.clone(), vec![g.clone(), ("s", f.clone()), ("a", f.clone())], true,
            "SELECT g, SUM(CAST(v AS DOUBLE)) AS s, AVG(CAST(v AS DOUBLE)) AS a FROM SRC GROUP BY g", F2),
        ("dec AVG(cast) HAVING", true, dec.clone(), vec![g.clone(), ("a", f.clone())], true,
            "SELECT g, AVG(CAST(v AS DOUBLE)) AS a FROM SRC GROUP BY g HAVING AVG(CAST(v AS DOUBLE)) > 1", THIRDS),
        ("dec SUM(v) HAVING AVG(cast)", true, dec.clone(), vec![g.clone(), ("s", Decimal128(20, 2))], true,
            "SELECT g, SUM(v) AS s FROM SRC GROUP BY g HAVING AVG(CAST(v AS DOUBLE)) > 1", THIRDS),
        ("dec AVG(cast) FILTER", true, dec.clone(), vec![g.clone(), ("a", f.clone())], true,
            "SELECT g, AVG(CAST(v AS DOUBLE)) FILTER (WHERE k > 0) AS a FROM SRC GROUP BY g", THIRDS),
        ("dec SUM,AVG(cast) FILTER", true, dec.clone(), vec![g.clone(), ("s", f.clone()), ("a", f.clone())], true,
            "SELECT g, SUM(CAST(v AS DOUBLE)) FILTER (WHERE k > 0) AS s, AVG(CAST(v AS DOUBLE)) FILTER (WHERE k > 0) AS a FROM SRC GROUP BY g", THIRDS),
        ("dec global AVG(cast)", true, dec.clone(), vec![("id", Int64), ("a", f.clone())], false,
            "SELECT 1 AS id, AVG(CAST(v AS DOUBLE)) AS a FROM SRC", THIRDS),
        ("dec global SUM(cast),AVG(cast)", true, dec.clone(), vec![("s", f.clone()), ("a", f.clone())], false,
            "SELECT SUM(CAST(v AS DOUBLE)) AS s, AVG(CAST(v AS DOUBLE)) AS a FROM SRC", THIRDS),
        ("dec AVG(cast) AS v", true, dec.clone(), vec![g.clone(), ("v", f.clone())], true,
            "SELECT g, AVG(CAST(v AS DOUBLE)) AS v FROM SRC GROUP BY g", THIRDS),
        ("dec AVG(cast) AS v HAVING", true, dec.clone(), vec![g.clone(), ("v", f.clone())], true,
            "SELECT g, AVG(CAST(v AS DOUBLE)) AS v FROM SRC GROUP BY g HAVING AVG(CAST(v AS DOUBLE)) > 1", THIRDS),
        ("bigint MIN AS s,MAX AS m", true, Int64, vec![g.clone(), ("s", Int64), ("m", Int64)], true,
            "SELECT g, MIN(v) AS s, MAX(v) AS m FROM SRC GROUP BY g", INTS),
        ("dec AVG(expr cast)", true, dec.clone(), vec![g.clone(), ("a", f.clone())], true,
            "SELECT g, AVG(CAST(v * 2 AS DOUBLE)) AS a FROM SRC GROUP BY g", THIRDS),
        ("dec AVG(cast) WHERE", true, dec.clone(), vec![g.clone(), ("a", f.clone())], true,
            "SELECT g, AVG(CAST(v AS DOUBLE)) AS a FROM SRC WHERE k > 0 GROUP BY g", THIRDS),
        ("dec AVG(cast) derived", true, dec.clone(), vec![g.clone(), ("a", f.clone())], true,
            "SELECT g, a FROM (SELECT g, AVG(CAST(v AS DOUBLE)) AS a FROM SRC GROUP BY g) t WHERE a > 0", THIRDS),
        ("dec AVG plain", true, dec.clone(), vec![g.clone(), ("a", Decimal128(14, 6))], true,
            "SELECT g, AVG(v) AS a FROM SRC GROUP BY g", THIRDS),
        ("dec SUM,AVG plain", true, dec.clone(), vec![g.clone(), ("s", Decimal128(20, 2)), ("a", Decimal128(14, 6))], true,
            "SELECT g, SUM(v) AS s, AVG(v) AS a FROM SRC GROUP BY g", THIRDS),
        ("varchar AVG(cast)", true, Utf8, vec![g.clone(), ("a", f.clone())], true,
            "SELECT g, AVG(CAST(v AS DOUBLE)) AS a FROM SRC GROUP BY g", THIRDS),
        ("bigint issue-1", true, Int64, vec![g.clone(), ("a", f.clone())], true,
            "SELECT g, AVG(v) AS a FROM SRC GROUP BY g", ISSUE1),
        ("bigint issue-2", true, Int64, vec![g.clone(), ("a", f.clone())], true,
            "SELECT g, AVG(CAST(v AS DOUBLE)) AS a FROM SRC GROUP BY g", ISSUE2),
        ("bigint AVG(v),COUNT(*)", true, Int64, vec![g.clone(), ("a", f.clone()), ("c", Int64)], true,
            "SELECT g, AVG(v) AS a, COUNT(*) AS c FROM SRC GROUP BY g", ISSUE1),
        ("bigint SUM(v),AVG(v) cast rows", true, Int64, vec![g.clone(), ("s", Int64), ("a", f.clone())], true,
            "SELECT g, SUM(v) AS s, AVG(v) AS a FROM SRC GROUP BY g", ISSUE2),
        ("bigint SUM(cast),AVG(cast)", true, Int64, vec![g.clone(), ("s", f.clone()), ("a", f.clone())], true,
            "SELECT g, SUM(CAST(v AS DOUBLE)) AS s, AVG(CAST(v AS DOUBLE)) AS a FROM SRC GROUP BY g", INTS),
        ("double AVG large delete", true, f.clone(), vec![g.clone(), ("a", f.clone())], true,
            "SELECT g, AVG(v) AS a FROM SRC GROUP BY g", F2),
        ("double AVG HAVING large delete", true, f.clone(), vec![g.clone(), ("a", f.clone())], true,
            "SELECT g, AVG(v) AS a FROM SRC GROUP BY g HAVING AVG(v) > 0", F2),
        ("double global AVG large delete", true, f.clone(), vec![("id", Int64), ("a", f.clone())], false,
            "SELECT 1 AS id, AVG(v) AS a FROM SRC", F2),
        ("dec ROLLUP own columns", true, dec.clone(), vec![("__ivm_grouping", Int64), ("g", Utf8), ("sum_v", Decimal128(38, 2)), ("count_v", Int64), ("__ivm_nonnull_count", Int64), ("avg_v", Decimal128(14, 6))], false,
            "SELECT g, AVG(CAST(v AS DOUBLE)) FROM SRC GROUP BY ROLLUP(g)", THIRDS),
        ("double ROLLUP AVG large delete", true, f.clone(), vec![("__ivm_grouping", Int64), ("g", Utf8), ("sum_v", f.clone()), ("count_v", Int64), ("__ivm_nonnull_count", Int64), ("avg_v", f.clone())], false,
            "SELECT g, AVG(v) FROM SRC GROUP BY ROLLUP(g)", F2),
        ("double AVG,COUNT,COUNT large delete", true, f.clone(), vec![g.clone(), ("a", f.clone()), ("c", Int64), ("d", Int64)], true,
            "SELECT g, AVG(v) AS a, COUNT(*) AS c, COUNT(v) AS d FROM SRC GROUP BY g", F2),
        ("double SUM large delete", true, f.clone(), vec![g.clone(), ("a", f.clone())], true,
            "SELECT g, SUM(v) AS a FROM SRC GROUP BY g", F2),
        ("real AVG large delete", true, Float32, vec![g.clone(), ("a", f.clone())], true,
            "SELECT g, AVG(v) AS a FROM SRC GROUP BY g", F2),
        ("keyless bigint", false, Int64, vec![g.clone(), ("a", f.clone())], true,
            "SELECT g, AVG(v) AS a FROM SRC GROUP BY g", ISSUE1),
        ("keyless dec cast", false, dec.clone(), vec![g.clone(), ("a", f.clone())], true,
            "SELECT g, AVG(CAST(v AS DOUBLE)) AS a FROM SRC GROUP BY g", THIRDS),
    ];
    for (index, (label, keyed, t, fields, target_keyed, select, steps)) in
        cases.into_iter().enumerate()
    {
        let executor = executor.clone();
        let result = tokio::spawn(async move {
            let runtime = executor.runtime();
            let tag = format!("{index}_{}", uuid::Uuid::new_v4().simple());
            let source = make_source(runtime, &tag, keyed, &t).await;
            let target = make_target(runtime, &tag, &fields, target_keyed).await;
            for (step, rows) in steps.iter().enumerate() {
                append(runtime, &source, &t, rows).await;
                check(&format!("{label} step {step}"), &executor, &source, &target, select).await;
            }
        })
        .await;
        if let Err(error) = result {
            println!("PROBE {label}: PANIC {error}");
        }
    }
}

/// PROBE_PHASE=create loads the tables (with the code of main), PROBE_PHASE=run
/// adds rows and executes the same statements with the other code.
#[test_log::test(tokio::test)]
async fn probe_upgrade() {
    use DataType::*;
    let Ok(phase) = std::env::var("PROBE_PHASE") else { return };
    let set = std::env::var("PROBE_SET").unwrap();
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let executor = Arc::new(IvmSqlExecutor::new(runtime));
    let own = |sum: DataType, avg: DataType| {
        vec![("g", Utf8), ("sum_v", sum), ("count_v", Int64), ("__ivm_nonnull_count", Int64), ("avg_v", avg)]
    };
    let cast_avg = "SELECT g, AVG(CAST(v AS DOUBLE)) AS a FROM SRC GROUP BY g";
    let plain_avg = "SELECT g, AVG(v) AS a FROM SRC GROUP BY g";
    let both = "SELECT g, SUM(CAST(v AS DOUBLE)) AS s, AVG(CAST(v AS DOUBLE)) AS a FROM SRC GROUP BY g";
    let dec = Decimal128(10, 2);
    let cases: Vec<(&str, DataType, Vec<(&str, DataType)>, &str, &[Row], &[Row])> = vec![
        ("dec cast, SELECT columns", dec.clone(), vec![("g", Utf8), ("a", Float64)], cast_avg, THIRDS[0], THIRDS[1]),
        ("dec SUM+AVG cast, SELECT columns", dec.clone(), vec![("g", Utf8), ("s", Float64), ("a", Float64)], both, THIRDS[0], THIRDS[1]),
        ("dec cast, own columns", dec.clone(), own(Decimal128(38, 2), Decimal128(14, 6)), cast_avg, THIRDS[0], THIRDS[1]),
        ("dec cast, own columns 20", dec.clone(), own(Decimal128(20, 2), Decimal128(14, 6)), cast_avg, THIRDS[0], THIRDS[1]),
        ("dec plain, own columns", dec.clone(), own(Decimal128(38, 2), Decimal128(14, 6)), plain_avg, THIRDS[0], THIRDS[1]),
        ("bigint, SELECT columns", Int64, vec![("g", Utf8), ("a", Float64)], plain_avg, ISSUE1[0], ISSUE1[1]),
        ("bigint, own columns", Int64, own(Int64, Float64), plain_avg, ISSUE1[0], ISSUE1[1]),
        ("double, own columns", Float64, own(Float64, Float64), plain_avg, THIRDS[0], THIRDS[1]),
    ];
    for (index, (label, t, fields, select, first, second)) in cases.into_iter().enumerate() {
        let executor = executor.clone();
        let phase = phase.clone();
        let tag = format!("up_{set}_{index}");
        let result = tokio::spawn(async move {
            let runtime = executor.runtime();
            if phase == "create" {
                let source = make_source(runtime, &tag, true, &t).await;
                let target = make_target(runtime, &tag, &fields, true).await;
                append(runtime, &source, &t, first).await;
                check(&format!("UPGRADE create {label}"), &executor, &source, &target, select).await;
            } else {
                let source = runtime.open_table(&format!("probe_src_{tag}"), "default").await.unwrap();
                let target = runtime.open_table(&format!("probe_mv_{tag}"), "default").await.unwrap();
                check(&format!("UPGRADE run-unchanged {label}"), &executor, &source, &target, select).await;
                append(runtime, &source, &t, second).await;
                check(&format!("UPGRADE run-changed {label}"), &executor, &source, &target, select).await;
            }
        })
        .await;
        if let Err(error) = result {
            println!("PROBE UPGRADE {label}: PANIC {error}");
        }
    }
}

/// What one refresh reads when one row of one group changes.
#[test_log::test(tokio::test)]
async fn probe_cost() {
    use DataType::*;
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let queries: Vec<(&str, Vec<(&str, DataType)>, &str)> = vec![
        ("AVG(v)", vec![("g", Utf8), ("a", Float64)], "SELECT g, AVG(v) AS a FROM SRC GROUP BY g"),
        ("SUM(v)", vec![("g", Utf8), ("a", Int64)], "SELECT g, SUM(v) AS a FROM SRC GROUP BY g"),
        ("AVG(v) HAVING", vec![("g", Utf8), ("a", Float64)], "SELECT g, AVG(v) AS a FROM SRC GROUP BY g HAVING AVG(v) > 0"),
        ("AVG(v),COUNT(*),COUNT(v)", vec![("g", Utf8), ("a", Float64), ("c", Int64), ("d", Int64)],
            "SELECT g, AVG(v) AS a, COUNT(*) AS c, COUNT(v) AS d FROM SRC GROUP BY g"),
    ];
    for rows in [100_000i64, 1_000_000] {
        for (index, (label, fields, select)) in queries.iter().enumerate() {
            let tag = format!("cost_{index}_{}", uuid::Uuid::new_v4().simple());
            let source = make_source(runtime, &tag, true, &Int64).await;
            let target = make_target(runtime, &tag, fields, true).await;
            let batch = |ids: Vec<i64>| {
                RecordBatch::try_new(
                    schema(&Int64),
                    vec![
                        Arc::new(Int64Array::from(ids.clone())),
                        Arc::new(StringArray::from_iter_values(ids.iter().map(|id| format!("g{}", id % 10_000)))),
                        Arc::new(Int64Array::from(ids.clone())),
                        Arc::new(StringArray::from_iter_values(ids.iter().map(|_| "insert"))),
                    ],
                )
                .unwrap()
            };
            source.append_batch(runtime.client(), batch((1..=rows).collect())).await.unwrap();
            let statement = format!("INSERT INTO {} {}", target.table_name, select.replace("SRC", &source.table_name));
            executor.execute(&statement).await.unwrap();
            for step in 1..=5 {
                source.append_batch(runtime.client(), batch(vec![rows + step])).await.unwrap();
                println!("COST start {label} rows={rows} step={step}");
                let started = Instant::now();
                let action = executor.execute(&statement).await.unwrap().action;
                println!("COST end {label} rows={rows} step={step} [{}] {} ms", action.label(), started.elapsed().as_millis());
            }
        }
    }
}
