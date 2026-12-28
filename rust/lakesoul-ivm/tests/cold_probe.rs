// Test-fork probe, not part of any pull request.
use std::sync::Arc;

use arrow::compute::cast;
use arrow::util::pretty::pretty_format_batches;
use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use datafusion::prelude::SessionContext;
use lakesoul_ivm::{
    IVM_EPOCH_COLUMN, IVM_ROW_KINDS_COLUMN, IvmRuntime, IvmSqlExecutor, IvmTable,
    IvmTableOptions,
};

type Row = (i64, &'static str, &'static str, &'static str, &'static str);

fn schema(key: &str, t: &DataType) -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new(key, DataType::Utf8, false),
        Field::new("h", DataType::Utf8, false),
        Field::new("v", t.clone(), true),
        Field::new("op", DataType::Utf8, false),
    ]))
}

fn root() -> String {
    std::env::var("PROBE_DIR").unwrap()
}

async fn source(rt: &IvmRuntime, tag: &str, key: &str, t: &DataType) -> IvmTable {
    let name = format!("cold_src_{tag}");
    rt.create_table(
        IvmTableOptions::new(name.clone(), format!("file://{}/{name}", root()), schema(key, t))
            .with_cdc_column("op")
            .with_primary_keys(vec!["k".to_string()]),
    )
    .await
    .unwrap()
}

async fn append(rt: &IvmRuntime, src: &IvmTable, key: &str, t: &DataType, rows: &[Row]) {
    let text = |f: fn(&Row) -> &'static str| -> ArrayRef {
        Arc::new(StringArray::from_iter_values(rows.iter().map(f)))
    };
    let batch = RecordBatch::try_new(
        schema(key, t),
        vec![
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0))),
            text(|r| r.1),
            text(|r| r.2),
            cast(&text(|r| r.3), t).unwrap(),
            text(|r| r.4),
        ],
    )
    .unwrap();
    src.append_batch(rt.client(), batch).await.unwrap();
}

async fn show(ctx: &SessionContext, sql: String) -> String {
    let frame = match ctx.sql(&sql).await {
        Ok(frame) => frame,
        Err(error) => return format!("SQL ERROR {error}").replace('\n', " "),
    };
    let batches = match frame.collect().await {
        Ok(batches) => batches,
        Err(error) => return format!("SQL ERROR {error}").replace('\n', " "),
    };
    pretty_format_batches(&batches)
        .unwrap()
        .to_string()
        .lines()
        .skip(3)
        .filter(|line| !line.starts_with('+'))
        .map(|line| line.split_whitespace().collect::<Vec<_>>().join(" "))
        .collect::<Vec<_>>()
        .join(" ")
}

async fn context(rt: &IvmRuntime, tables: &[&IvmTable]) -> SessionContext {
    let ctx = SessionContext::new();
    for table in tables {
        ctx.register_table(table.table_name.as_str(), Arc::new(rt.table_provider(table))).unwrap();
    }
    ctx
}

const LARGE: [&[Row]; 5] = [
    &[(1, "x", "m", "4611686018427387904", "insert"), (2, "y", "m", "3", "insert"), (3, "y", "n", "5", "insert")],
    &[(4, "x", "m", "4611686018427387904", "insert"), (5, "x", "n", "9007199254740993", "insert")],
    &[(2, "x", "m", "7", "insert")],
    &[(1, "x", "m", "4611686018427387904", "delete"), (3, "y", "n", "5", "delete")],
    &[(6, "z", "n", "NULL", "insert"), (7, "x", "m", "-9223372036854775808", "insert")],
];
const SMALL: [&[Row]; 5] = [
    &[(1, "x", "m", "1", "insert"), (2, "y", "m", "3", "insert"), (3, "y", "n", "5", "insert")],
    &[(4, "x", "m", "1", "insert"), (5, "x", "n", "2", "insert")],
    &[(2, "x", "m", "7", "insert")],
    &[(1, "x", "m", "1", "delete"), (3, "y", "n", "5", "delete")],
    &[(6, "z", "n", "NULL", "insert"), (7, "x", "m", "4", "insert")],
];

/// keys: number of leading select columns that form the target key.
async fn case(ex: &IvmSqlExecutor, tag: &str, label: &str, key: &str, t: &DataType, select: &str, keys: usize, steps: std::ops::Range<usize>) {
    let rt = ex.runtime();
    let data = if matches!(t, DataType::Int64) { LARGE } else { SMALL };
    let (src, src2, target);
    if steps.start == 0 {
        src = source(rt, tag, key, t).await;
        src2 = source(rt, &format!("{tag}_two"), key, t).await;
        let query = select.replace("SRC2", &src2.table_name).replace("SRC", &src.table_name);
        let ctx = context(rt, &[&src, &src2]).await;
        let selected = match ctx.sql(&query).await {
            Ok(frame) => frame.schema().as_arrow().clone(),
            Err(error) => { println!("COLD {label}: PLAN ERROR {}", format!("{error}").replace('\n', " ")); return; }
        };
        let mut fields = selected.fields().iter().enumerate()
            .map(|(i, f)| Field::new(f.name(), f.data_type().clone(), i >= keys))
            .collect::<Vec<_>>();
        let pk = fields.iter().take(keys).map(|f| f.name().clone()).collect::<Vec<_>>();
        fields.push(Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false));
        fields.push(Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false));
        let name = format!("cold_mv_{tag}");
        target = rt.create_table(
            IvmTableOptions::new(name.clone(), format!("file://{}/{name}", root()), Arc::new(Schema::new(fields)))
                .with_primary_keys(pk),
        ).await.unwrap();
    } else {
        src = rt.open_table(&format!("cold_src_{tag}"), "default").await.unwrap();
        src2 = rt.open_table(&format!("cold_src_{tag}_two"), "default").await.unwrap();
        target = rt.open_table(&format!("cold_mv_{tag}"), "default").await.unwrap();
    }
    let query = select.replace("SRC2", &src2.table_name).replace("SRC", &src.table_name);
    let columns = target.schema.fields().iter().map(|f| f.name().clone())
        .filter(|n| n != IVM_ROW_KINDS_COLUMN && n != IVM_EPOCH_COLUMN)
        .map(|n| format!("\"{n}\"")).collect::<Vec<_>>().join(", ");
    for step in steps {
        append(rt, &src, key, t, data[step]).await;
        append(rt, &src2, key, t, data[step]).await;
        println!("STEP {label} step {step}");
        match ex.execute(&format!("INSERT INTO {} {query}", target.table_name)).await {
            Err(error) => {
                let text = format!("{error} | {error:?}").replace('\n', " ");
                println!("COLD {label} step {step}: ERROR {}", text.chars().take(500).collect::<String>());
            }
            Ok(done) => {
                let ctx = context(rt, &[&src, &src2, &target]).await;
                let mv = show(&ctx, format!("select {columns} from {} order by 1, 2", target.table_name)).await;
                let sql = show(&ctx, format!("select {columns} from ({query}) order by 1, 2")).await;
                let verdict = if mv == sql { "same" } else { "DIFFERENT" };
                println!("COLD {label} step {step} [{}] {verdict}: mv {mv} / select {sql}", done.action.label());
            }
        }
    }
}

#[test_log::test(tokio::test)]
async fn cold_keys() {
    let rt = IvmRuntime::from_env().await.unwrap();
    rt.init_schema().await.unwrap();
    let ex = IvmSqlExecutor::new(rt);
    let run = std::env::var("PROBE_SET").unwrap();
    let int = DataType::Int64;
    let dec = DataType::Decimal128(10, 2);
    let mut n = 0;
    for (name, t, value) in [("bigint AVG(v)", &int, "AVG(v)"), ("dec AVG(cast)", &dec, "AVG(CAST(v AS DOUBLE))"), ("bigint MIN", &int, "MIN(v) AS lo, MAX(v)")] {
        for key in ["g", "s", "p", "a", "r", "src", "o", "n", "mv", "delta"] {
            n += 1;
            let q = format!("SELECT {key}, {value} AS x FROM SRC GROUP BY {key}");
            case(&ex, &format!("{run}k{n}"), &format!("{name} KEY {key}"), key, t, &q, 1, 0..5).await;
        }
        for alias in ["s", "p", "a", "src", "r"] {
            n += 1;
            let q = format!("SELECT g, {value} AS {alias} FROM SRC GROUP BY g");
            case(&ex, &format!("{run}k{n}"), &format!("{name} ALIAS {alias}"), "g", t, &q, 1, 0..5).await;
        }
        n += 1;
        let q = format!("SELECT h, s, {value} AS x FROM SRC GROUP BY h, s");
        case(&ex, &format!("{run}k{n}"), &format!("{name} KEYS h,s"), "s", t, &q, 2, 0..5).await;
    }
}

#[test_log::test(tokio::test)]
async fn cold_shapes() {
    let rt = IvmRuntime::from_env().await.unwrap();
    rt.init_schema().await.unwrap();
    let ex = IvmSqlExecutor::new(rt);
    let run = std::env::var("PROBE_SET").unwrap();
    let int = DataType::Int64;
    let small = DataType::Int32;
    let dec = DataType::Decimal128(10, 2);
    let cases: Vec<(&str, DataType, &str, usize)> = vec![
        ("avg of count(*)", int.clone(), "SELECT h, AVG(c) AS x FROM (SELECT h, g, COUNT(*) AS c FROM SRC GROUP BY h, g) t GROUP BY h", 1),
        ("avg of sum", int.clone(), "SELECT h, AVG(c) AS x FROM (SELECT h, g, MAX(v) AS c FROM SRC GROUP BY h, g) t GROUP BY h", 1),
        ("avg of count, HAVING", int.clone(), "SELECT h, AVG(c) AS x FROM (SELECT h, g, COUNT(*) AS c FROM SRC GROUP BY h, g) t GROUP BY h HAVING AVG(c) > 1", 1),
        ("avg cast of dec sum", dec.clone(), "SELECT h, AVG(CAST(c AS DOUBLE)) AS x FROM (SELECT h, g, SUM(v) AS c FROM SRC GROUP BY h, g) t GROUP BY h", 1),
        ("join bigint", int.clone(), "SELECT x.g, AVG(y.v) AS q FROM SRC x JOIN SRC2 y ON x.k = y.k GROUP BY x.g", 1),
        ("join dec cast", dec.clone(), "SELECT x.g, AVG(CAST(y.v AS DOUBLE)) AS q FROM SRC x JOIN SRC2 y ON x.k = y.k GROUP BY x.g", 1),
        ("bigint FILTER", int.clone(), "SELECT g, AVG(v) FILTER (WHERE k > 4) AS x FROM SRC GROUP BY g", 1),
        ("bigint WHERE", int.clone(), "SELECT g, AVG(v) AS x FROM SRC WHERE k > 1 GROUP BY g", 1),
        ("bigint expr", int.clone(), "SELECT g, AVG(v / 2) AS x FROM SRC GROUP BY g", 1),
        ("int expr", small.clone(), "SELECT g, AVG(v * 2) AS x FROM SRC GROUP BY g", 1),
        ("int plain", small.clone(), "SELECT g, AVG(v) AS x FROM SRC GROUP BY g", 1),
        ("bigint computed key", int.clone(), "SELECT upper(g) AS u, AVG(v) AS x FROM SRC GROUP BY upper(g)", 1),
        ("dec cast computed key", dec.clone(), "SELECT upper(g) AS u, AVG(CAST(v AS DOUBLE)) AS x FROM SRC GROUP BY upper(g)", 1),
        ("bigint HAVING", int.clone(), "SELECT g, AVG(v) AS x FROM SRC GROUP BY g HAVING AVG(v) > 3", 1),
        ("bigint SUM HAVING AVG", int.clone(), "SELECT g, COUNT(v) AS x FROM SRC GROUP BY g HAVING AVG(v) > 3", 1),
        ("dec AVG(cast),COUNT FILTER", dec.clone(), "SELECT g, AVG(CAST(v AS DOUBLE)) AS x, COUNT(v) FILTER (WHERE k > 1) AS c FROM SRC GROUP BY g", 1),
        ("dec AVG(cast),COUNT(k)", dec.clone(), "SELECT g, AVG(CAST(v AS DOUBLE)) AS x, COUNT(k) AS c FROM SRC GROUP BY g", 1),
        ("bigint AVG,COUNT(k)", int.clone(), "SELECT g, AVG(v) AS x, COUNT(k) AS c FROM SRC GROUP BY g", 1),
        ("dec AVG(cast float)", dec.clone(), "SELECT g, AVG(CAST(v AS REAL)) AS x FROM SRC GROUP BY g", 1),
        ("dec AVG(cast bigint)", dec.clone(), "SELECT g, AVG(CAST(v AS BIGINT)) AS x FROM SRC GROUP BY g", 1),
        ("bigint AVG(cast dec)", small.clone(), "SELECT g, AVG(CAST(v AS DECIMAL(18,2))) AS x FROM SRC GROUP BY g", 1),
        ("uint64", DataType::UInt64, "SELECT g, AVG(v) AS x FROM SRC GROUP BY g", 1),
        ("boolean cast int", DataType::Boolean, "SELECT g, AVG(CAST(v AS INT)) AS x FROM SRC GROUP BY g", 1),
        ("varchar cast", DataType::Utf8, "SELECT g, AVG(CAST(v AS DOUBLE)) AS x FROM SRC GROUP BY g", 1),
        ("date part", int.clone(), "SELECT g, AVG(CAST(v AS DOUBLE) * 0.5) AS x FROM SRC GROUP BY g", 1),
    ];
    for (n, (label, t, q, keys)) in cases.iter().enumerate() {
        case(&ex, &format!("{run}c{n}"), label, "g", t, q, *keys, 0..5).await;
    }
}

#[test_log::test(tokio::test)]
async fn cold_upgrade() {
    let rt = IvmRuntime::from_env().await.unwrap();
    rt.init_schema().await.unwrap();
    let ex = IvmSqlExecutor::new(rt);
    let steps = if std::env::var("PROBE_PHASE").unwrap() == "create" { 0..2 } else { 2..5 };
    let int = DataType::Int64;
    let dec = DataType::Decimal128(10, 2);
    for (n, (label, t, q)) in [
        ("UPGRADE bigint HAVING", &int, "SELECT g, AVG(v) AS x FROM SRC GROUP BY g HAVING AVG(v) > 3"),
        ("UPGRADE bigint", &int, "SELECT g, AVG(v) AS x FROM SRC GROUP BY g"),
        ("UPGRADE dec HAVING", &dec, "SELECT g, AVG(CAST(v AS DOUBLE)) AS x FROM SRC GROUP BY g HAVING AVG(CAST(v AS DOUBLE)) > 1"),
        ("UPGRADE avg of count", &int, "SELECT h, AVG(c) AS x FROM (SELECT h, g, COUNT(*) AS c FROM SRC GROUP BY h, g) t GROUP BY h"),
        ("UPGRADE avg cast of dec sum", &dec, "SELECT h, AVG(CAST(c AS DOUBLE)) AS x FROM (SELECT h, g, SUM(v) AS c FROM SRC GROUP BY h, g) t GROUP BY h"),
    ].into_iter().enumerate() {
        case(&ex, &format!("up{n}"), label, "g", t, q, 1, steps.clone()).await;
    }
}
