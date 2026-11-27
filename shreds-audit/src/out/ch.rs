use std::{
    fmt::Write as _,
    thread::JoinHandle,
    time::{Duration, Instant},
};

use anyhow::{bail, Context, Result};
use crossbeam_channel::{Receiver, Sender};

use crate::{agg::SetRow, config::ClickhouseCfg, registry::Registry, verify::VerifiedShred};

const QUEUE_DEPTH: usize = 32;
const MAX_BUF_BYTES: usize = 8 << 20;
const HTTP_TIMEOUT: Duration = Duration::from_secs(30);

pub struct ChSink {
    providers: Vec<String>,
    host: String,
    shreds: bool,
    sets_buf: String,
    shreds_buf: String,
    sets_rows: u64,
    shreds_rows: u64,
    last_flush: Instant,
    flush_every: Duration,
    tx: Sender<Insert>,
    writer: JoinHandle<()>,
    dropped: u64,
}

struct Insert {
    table: &'static str,
    body: String,
}

#[derive(Clone)]
struct Conn {
    url: String,
    database: String,
    user: String,
    password: String,
}

impl Conn {
    fn post(&self, query: &str, body: &str) -> Result<()> {
        let mut req = ureq::post(&self.url)
            .timeout(HTTP_TIMEOUT)
            .query("query", query)
            .set("X-ClickHouse-User", &self.user);
        if !self.password.is_empty() {
            req = req.set("X-ClickHouse-Key", &self.password);
        }
        match req.send_string(body) {
            Ok(_) => Ok(()),
            Err(ureq::Error::Status(code, resp)) => {
                let text = resp.into_string().unwrap_or_default();
                bail!("clickhouse HTTP {code}: {}", text.trim())
            }
            Err(e) => Err(e).context("clickhouse request"),
        }
    }

    fn exec(&self, sql: &str) -> Result<()> {
        self.post(sql, "")
    }
}

impl ChSink {
    pub fn open(cfg: &ClickhouseCfg, registry: &Registry) -> Result<Self> {
        let conn = Conn {
            url: std::env::var("CLICKHOUSE_URL")
                .ok()
                .filter(|u| !u.trim().is_empty())
                .unwrap_or_else(|| cfg.url.clone()),
            database: cfg.database.clone(),
            user: cfg.user.clone(),
            password: std::env::var("CLICKHOUSE_PASSWORD")
                .ok()
                .unwrap_or_else(|| cfg.password.clone()),
        };
        if cfg.flush_secs == 0 {
            bail!("config: `export.clickhouse.flush_secs` is 0; set the seconds between inserts");
        }

        match apply_schema(&conn, cfg) {
            Ok(()) => eprintln!(
                "clickhouse export: connected to {} (db `{}`), schema applied",
                conn.url, conn.database
            ),
            Err(e) => eprintln!(
                "clickhouse export: schema setup failed ({e:#}); capturing anyway, the writer \
                 retries it"
            ),
        }

        let (tx, rx) = crossbeam_channel::bounded(QUEUE_DEPTH);
        let schema_cfg = cfg.clone();
        let writer = std::thread::Builder::new()
            .name("ch-writer".into())
            .spawn(move || writer_loop(conn, schema_cfg, rx))
            .context("spawning the clickhouse writer thread")?;

        Ok(Self {
            providers: registry.names().iter().map(|n| json_str(n)).collect(),
            host: json_str(&super::hostname()),
            shreds: cfg.shreds,
            sets_buf: String::new(),
            shreds_buf: String::new(),
            sets_rows: 0,
            shreds_rows: 0,
            last_flush: Instant::now(),
            flush_every: Duration::from_secs(cfg.flush_secs),
            tx,
            writer,
            dropped: 0,
        })
    }

    pub fn write_sets(&mut self, rows: &[SetRow]) {
        for r in rows {
            let b = &mut self.sets_buf;
            let _ = write!(
                b,
                "{{\"host\":{},\"provider\":{},\"slot\":{},\"fec_set_index\":{},\"leader\":\"{}\",\
                 \"first_ns\":{},\"decode_ns\":{},\"last_ns\":{},\"n_data\":{},\"n_code\":{},\
                 \"expected_total\":{},\"missed\":{},\"invalid\":{},\"invalid_sig\":{},\
                 \"invalid_data\":{},\"invalid_unknown\":{},\"duplicated\":{},\
                 \"sig_unverifiable\":{},\"is_valid\":{},\"last_in_slot\":{}}}\n",
                self.host,
                self.providers[r.provider as usize],
                r.slot,
                r.fec_set_index,
                r.leader.map(|l| l.to_string()).unwrap_or_default(),
                r.first_ns,
                opt(r.decode_ns),
                r.last_ns,
                r.n_data,
                r.n_code,
                opt(r.expected_total),
                r.missed,
                r.invalid,
                r.invalid_sig,
                r.invalid_data,
                r.invalid_unknown,
                r.duplicated,
                r.sig_unverifiable,
                r.is_valid,
                r.last_in_slot,
            );
        }
        self.sets_rows += rows.len() as u64;
        self.tick();
    }

    pub fn write_shreds(&mut self, rows: &[VerifiedShred]) {
        if !self.shreds {
            return;
        }
        for r in rows {
            let b = &mut self.shreds_buf;
            let _ = write!(
                b,
                "{{\"host\":{},\"provider\":{},\"slot\":{},\"fec_set_index\":{},\
                 \"shred_index\":{},\"is_code\":{},\"rx_ns\":{},\"sig_ok\":{},\"merkle_ok\":{},\
                 \"proof_stripped\":{}}}\n",
                self.host,
                self.providers[r.provider as usize],
                r.slot,
                r.fec_set_index,
                r.shred_index,
                r.is_code,
                r.rx_unix_ns,
                opt(r.sig_ok),
                r.merkle_ok,
                r.proof_stripped,
            );
        }
        self.shreds_rows += rows.len() as u64;
        self.tick();
    }

    pub fn tick(&mut self) {
        let big = self.sets_buf.len() + self.shreds_buf.len() >= MAX_BUF_BYTES;
        if big || self.last_flush.elapsed() >= self.flush_every {
            self.flush();
        }
    }

    fn flush(&mut self) {
        self.last_flush = Instant::now();
        for (table, buf) in [("fec_sets", &mut self.sets_buf), ("shreds", &mut self.shreds_buf)] {
            if buf.is_empty() {
                continue;
            }
            let body = std::mem::take(buf);
            if self.tx.try_send(Insert { table, body }).is_err() {
                self.dropped += 1;
            }
        }
    }

    pub fn close(mut self) {
        self.flush();
        drop(self.tx);
        let _ = self.writer.join();
        eprintln!(
            "clickhouse export: {} set row(s), {} shred row(s) queued",
            self.sets_rows, self.shreds_rows
        );
        if self.dropped > 0 {
            eprintln!(
                "clickhouse export: {} insert batch(es) were dropped because the writer could \
                 not keep up — those are missing rows, not missing shreds",
                self.dropped
            );
        }
    }
}

fn writer_loop(conn: Conn, cfg: ClickhouseCfg, rx: Receiver<Insert>) {
    let mut schema_ok = false;
    let mut degraded = false;
    for ins in rx {
        if !schema_ok {
            match apply_schema(&conn, &cfg) {
                Ok(()) => schema_ok = true,
                Err(e) => {
                    if !degraded {
                        eprintln!("clickhouse export: {e:#} — retrying on the next batch");
                        degraded = true;
                    }
                    continue;
                }
            }
        }
        let query = format!(
            "INSERT INTO {}.{} SETTINGS input_format_skip_unknown_fields = 1 FORMAT JSONEachRow",
            conn.database, ins.table
        );
        match conn.post(&query, &ins.body) {
            Ok(()) => {
                if degraded {
                    eprintln!("clickhouse export: recovered");
                    degraded = false;
                }
            }
            Err(e) => {
                if !degraded {
                    eprintln!("clickhouse export: insert into {} failed ({e:#})", ins.table);
                    degraded = true;
                }
                schema_ok = false;
            }
        }
    }
}

fn apply_schema(conn: &Conn, cfg: &ClickhouseCfg) -> Result<()> {
    let db = &conn.database;
    conn.exec(&format!("CREATE DATABASE IF NOT EXISTS {db}"))?;
    for stmt in include_str!("ch_schema.sql").split(';') {
        let stmt = stmt.trim();
        if stmt.is_empty() {
            continue;
        }
        conn.exec(&stmt.replace("{db}", db))
            .with_context(|| format!("applying `{}`", first_line(stmt)))?;
    }
    for (table, days) in [
        ("fec_sets", cfg.sets_retention_days),
        ("shreds", cfg.shreds_retention_days),
    ] {
        let ttl = if days == 0 {
            format!("ALTER TABLE {db}.{table} REMOVE TTL")
        } else {
            format!("ALTER TABLE {db}.{table} MODIFY TTL toDateTime(ts) + INTERVAL {days} DAY")
        };
        if let Err(e) = conn.exec(&ttl) {
            if days != 0 {
                return Err(e).with_context(|| format!("setting the {table} TTL"));
            }
        }
    }
    Ok(())
}

fn first_line(s: &str) -> &str {
    s.lines().next().unwrap_or(s)
}

fn json_str(s: &str) -> String {
    serde_json::to_string(s).expect("a str always serializes")
}

fn opt<T: std::fmt::Display>(v: Option<T>) -> String {
    v.map_or_else(|| "null".to_string(), |v| v.to_string())
}
