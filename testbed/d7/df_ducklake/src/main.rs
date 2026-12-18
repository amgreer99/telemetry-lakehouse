//! Demo D7 (SYNTHETIC DATA ONLY): DataFusion over our DuckLake catalog through datafusion-ducklake, as a small
//! query server for the testbed harness (testbed/d7/d7_adapters.py:DataFusionDuckLake).
//!
//! d7-df-ducklake <pg-url> <s3-endpoint> <bucket> <key> <secret>
//!
//! Reads one JSON request per stdin line: {"sql": "...", "out": "/path/result.parquet", "refresh": bool}
//! and answers one JSON line: {"rows", "plan_s", "exec_s", "snapshot"} or {"error"}.
//! The catalog is read with the PostgreSQL metadata provider; no writer feature is compiled in. Each request binds
//! the catalog's current snapshot when "refresh" is true (a new commit becomes visible), otherwise keeps the last one.
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::physical_plan::collect;
use datafusion::prelude::*;
use datafusion_ducklake::{DuckLakeCatalog, MetadataProvider, PostgresMetadataProvider};
use object_store::aws::AmazonS3Builder;
use std::io::{BufRead, Write};
use std::sync::Arc;
use std::time::Instant;
use url::Url;

async fn session(provider: Arc<PostgresMetadataProvider>, runtime: Arc<RuntimeEnv>, threads: usize)
    -> Result<(SessionContext, i64), Box<dyn std::error::Error>> {
    let snap = provider.get_current_snapshot()?;
    let cat = DuckLakeCatalog::with_snapshot(provider.clone(), snap)?;
    let mut cfg = SessionConfig::new();   // views live in datafusion.public; the lake is catalog "lake"
    if threads > 0 { cfg = cfg.with_target_partitions(threads); }
    let ctx = SessionContext::new_with_config_rt(cfg, runtime);
    DuckLakeCatalog::register(&ctx, "lake", cat);
    ctx.sql("CREATE VIEW telemetry AS SELECT channel_id, scet, ert, dn, eu FROM lake.tlm.telemetry").await?;
    ctx.sql("CREATE VIEW dictionary AS SELECT * FROM lake.ref.channels WHERE dict_version = 1").await?;
    ctx.sql("CREATE VIEW contact_plan AS SELECT * FROM lake.ref.passes").await?;
    Ok((ctx, snap))
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let a: Vec<String> = std::env::args().collect();
    let (pg, endpoint, bucket, key, secret) = (&a[1], &a[2], &a[3], &a[4], &a[5]);
    let threads: usize = a.get(6).map(|s| s.parse().unwrap_or(0)).unwrap_or(0);
    let t = Instant::now();
    let provider = Arc::new(PostgresMetadataProvider::new(pg).await?);
    let runtime = Arc::new(RuntimeEnv::default());
    let s3 = AmazonS3Builder::new()
        .with_endpoint(endpoint.as_str()).with_bucket_name(bucket.as_str())
        .with_access_key_id(key.as_str()).with_secret_access_key(secret.as_str())
        .with_region("us-east-1").with_allow_http(true).with_virtual_hosted_style_request(false)
        .build()?;
    runtime.register_object_store(&Url::parse(&format!("s3://{bucket}/"))?, Arc::new(s3));
    let (mut ctx, mut snap) = session(provider.clone(), runtime.clone(), threads).await?;
    let mut out = std::io::stdout();
    writeln!(out, "{}", serde_json::json!({"event": "ready", "snapshot": snap, "s": t.elapsed().as_secs_f64()}))?;
    out.flush()?;

    for line in std::io::stdin().lock().lines() {
        let line = line?;
        if line.trim().is_empty() { continue; }
        let req: serde_json::Value = serde_json::from_str(&line)?;
        let sql = req["sql"].as_str().unwrap_or("").to_string();
        let path = req["out"].as_str().unwrap_or("").to_string();
        let t0 = Instant::now();
        if req["refresh"].as_bool().unwrap_or(false) {
            let s = session(provider.clone(), runtime.clone(), threads).await?;
            ctx = s.0; snap = s.1;
        }
        let res = async {
            let df = ctx.sql(&sql).await?;
            let schema = Arc::new(df.schema().as_arrow().clone());
            let plan = df.create_physical_plan().await?;
            let plan_s = t0.elapsed().as_secs_f64();
            let batches = collect(plan, ctx.task_ctx()).await?;
            let exec_s = t0.elapsed().as_secs_f64() - plan_s;
            Ok::<_, datafusion::error::DataFusionError>((plan_s, exec_s, schema, batches))
        }.await;
        let reply = match res {
            Ok((plan_s, exec_s, schema, batches)) => {
                let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
                let schema = batches.first().map(|b| b.schema()).unwrap_or(schema);
                let mut w = ArrowWriter::try_new(std::fs::File::create(&path)?, schema, None)?;
                for b in &batches { w.write(b)?; }
                w.close()?;
                serde_json::json!({"rows": rows, "plan_s": plan_s, "exec_s": exec_s, "snapshot": snap})
            }
            Err(e) => serde_json::json!({"error": e.to_string()}),
        };
        writeln!(out, "{}", reply)?;
        out.flush()?;
    }
    Ok(())
}
