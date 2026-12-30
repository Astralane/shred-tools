use std::{
    fmt::Write as _,
    sync::atomic::{AtomicU64, Ordering},
    thread::JoinHandle,
    time::{Duration, Instant},
};

use anyhow::{bail, Context, Result};
use crossbeam_channel::{Receiver, Sender};

use crate::{
    agg::SetRow,
    config::ClickhouseCfg,
    registry::Registry,
    sigreg::{SourceKind, TxnRow},
    telemetry::TelemetryBatch,
    verify::VerifiedShred,
};

const QUEUE_DEPTH: usize = 32;
const MAX_BUF_BYTES: usize = 8 << 20;
const HTTP_TIMEOUT: Duration = Duration::from_secs(30);
const INSERT_ATTEMPTS: u32 = 3;

/// Insert batches never written: queue full, or every retry failed. Each one is a hole in the
/// ClickHouse tables that is not a provider's fault; exported with the counters.
pub static BATCHES_DROPPED: AtomicU64 = AtomicU64::new(0);
pub static BATCHES_FAILED: AtomicU64 = AtomicU64::new(0);
pub static ROWS_LOST: AtomicU64 = AtomicU64::new(0);

const TABLES: [&str; 8] = ["fec_sets", "shreds", "data_sets", "txns", "pings", "echo", "clock", "counters"];

pub struct ChSink {
    providers: Vec<String>,
    /// `"host":..,"client_id":..` prefix shared by every row.
    ident: String,
    shreds: bool,
    bufs: [String; 8],
    rows: [u64; 8],
    sets_rows: u64,
    shreds_rows: u64,
    last_flush: Instant,
    flush_every: Duration,
    tx: Sender<Insert>,
    writer: JoinHandle<()>,
}

struct Insert {
    table: &'static str,
    body: String,
    rows: u64,
}

const SETS: usize = 0;
const SHREDS: usize = 1;
const DATA_SETS: usize = 2;
const TXNS: usize = 3;
const PINGS: usize = 4;
const ECHO: usize = 5;
const CLOCK: usize = 6;
const COUNTERS: usize = 7;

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
    pub fn open(cfg: &ClickhouseCfg, registry: &Registry, client_id: Option<&str>) -> Result<Self> {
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
            ident: format!(
                "\"host\":{},\"client_id\":{}",
                json_str(&super::hostname()),
                json_str(client_id.unwrap_or(""))
            ),
            shreds: cfg.shreds,
            bufs: Default::default(),
            rows: [0; 8],
            sets_rows: 0,
            shreds_rows: 0,
            last_flush: Instant::now(),
            flush_every: Duration::from_secs(cfg.flush_secs),
            tx,
            writer,
        })
    }

    pub fn write_sets(&mut self, rows: &[SetRow]) {
        let b = &mut self.bufs[SETS];
        for r in rows {
            let _ = writeln!(
                b,
                "{{{},\"provider\":{},\"slot\":{},\"fec_set_index\":{},\"leader\":\"{}\",\
                 \"first_ns\":{},\"decode_ns\":{},\"data_complete_ns\":{},\"last_ns\":{},\
                 \"num_data\":{},\"num_coding\":{},\"n_data\":{},\"n_code\":{},\
                 \"expected_total\":{},\"missed\":{},\"invalid\":{},\"invalid_sig\":{},\
                 \"invalid_data\":{},\"invalid_unknown\":{},\"duplicated\":{},\
                 \"sig_unverifiable\":{},\"is_valid\":{},\"last_in_slot\":{}}}",
                self.ident,
                self.providers[r.provider as usize],
                r.slot,
                r.fec_set_index,
                r.leader.map(|l| l.to_string()).unwrap_or_default(),
                r.first_ns,
                opt(r.decode_ns),
                opt(r.data_complete_ns),
                r.last_ns,
                opt(r.num_data),
                opt(r.num_coding),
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
        self.rows[SETS] += rows.len() as u64;
        self.sets_rows += rows.len() as u64;
        self.tick();
    }

    pub fn write_shreds(&mut self, rows: &[VerifiedShred]) {
        if !self.shreds {
            return;
        }
        let b = &mut self.bufs[SHREDS];
        for r in rows {
            let _ = writeln!(
                b,
                "{{{},\"provider\":{},\"slot\":{},\"fec_set_index\":{},\"shred_index\":{},\
                 \"is_code\":{},\"position\":{},\"num_data\":{},\"num_coding\":{},\
                 \"data_complete\":{},\"last_in_slot\":{},\"rx_ns\":{},\"src_ip\":\"{}\",\
                 \"src_port\":{},\"dst_ip\":\"{}\",\"dst_port\":{},\"payload_tag\":{},\
                 \"sig_ok\":{},\"merkle_ok\":{},\"proof_stripped\":{}}}",
                self.ident,
                self.providers[r.provider as usize],
                r.slot,
                r.fec_set_index,
                r.shred_index,
                r.is_code,
                r.position,
                opt(r.num_data),
                opt(r.num_coding),
                r.data_complete,
                r.last_in_slot,
                r.rx_unix_ns,
                r.src.ip(),
                r.src.port(),
                r.dst.ip(),
                r.dst.port(),
                super::archive::payload_tag_of(r.payload_hash),
                opt(r.sig_ok),
                r.merkle_ok,
                r.proof_stripped,
            );
        }
        self.rows[SHREDS] += rows.len() as u64;
        self.shreds_rows += rows.len() as u64;
        self.tick();
    }

    pub fn write_txns(&mut self, labels: &[(String, SourceKind)], rows: &[TxnRow]) {
        let b = &mut self.bufs[TXNS];
        for r in rows {
            let (name, kind) = &labels[r.sid as usize];
            let _ = writeln!(
                b,
                "{{{},\"sig_prefix\":{},\"slot\":{},\"source\":{},\"source_mode\":\"{}\",\
                 \"first_rx_ns\":{},\"server_created_at_ns\":{},\"data_set_start\":{},\
                 \"duplicate_count\":{},\"is_vote\":{},\"message_size\":{},\"connection_id\":{}}}",
                self.ident,
                u64::from_le_bytes(r.sig[..8].try_into().unwrap()),
                r.slot,
                json_str(name),
                kind.label(),
                r.first_rx_unix_ns,
                opt(r.meta.server_created_at_ns),
                opt(r.meta.data_set_start),
                r.duplicate_count,
                opt(r.meta.is_vote),
                opt(r.meta.message_size),
                opt(r.meta.connection_id),
            );
        }
        self.rows[TXNS] += rows.len() as u64;
        self.tick();
    }

    pub fn write_telemetry(&mut self, t: &TelemetryBatch) {
        for r in &t.data_sets {
            let _ = writeln!(
                self.bufs[DATA_SETS],
                "{{{},\"provider\":{},\"slot\":{},\"start_index\":{},\"end_index\":{},\
                 \"n_txs\":{},\"n_votes\":{},\"complete_rx_ns\":{},\"decoded_ns\":{},\
                 \"decode_cpu_ns\":{},\"recovered\":{}}}",
                self.ident,
                self.providers[r.provider as usize],
                r.slot,
                r.start_index,
                r.end_index,
                r.n_txs,
                r.n_votes,
                r.complete_rx_ns,
                r.decoded_ns,
                r.decode_cpu_ns,
                r.recovered,
            );
        }
        for r in &t.pings {
            let _ = writeln!(
                self.bufs[PINGS],
                "{{{},\"reason\":\"{}\",\"providers\":{},\"ip\":\"{}\",\"sent\":{},\"received\":{},\
                 \"rtt_min_ms\":{},\"rtt_avg_ms\":{},\"rtt_max_ms\":{},\"ts\":{}}}",
                self.ident,
                r.reason,
                serde_json::to_string(&r.providers).unwrap_or_else(|_| "[]".into()),
                r.ip,
                r.sent,
                r.received,
                opt(r.rtt_min_ms),
                opt(r.rtt_avg_ms),
                opt(r.rtt_max_ms),
                ts_secs(r.ts_ns),
            );
        }
        for r in &t.echo {
            let _ = writeln!(
                self.bufs[ECHO],
                "{{{},\"provider\":{},\"target_ip\":\"{}\",\"target_port\":{},\"seq\":{},\
                 \"client_tx_ns\":{},\"client_rx_ns\":{},\"hub_rx_ns\":{},\"hub_tx_ns\":{},\
                 \"rtt_ns\":{},\"offset_ns\":{}}}",
                self.ident,
                json_str(&r.provider),
                r.target.ip(),
                r.target.port(),
                r.seq,
                r.client_tx_ns,
                opt(r.client_rx_ns),
                opt(r.hub_rx_ns),
                opt(r.hub_tx_ns),
                opt(r.rtt_ns),
                opt(r.offset_ns),
            );
        }
        for r in &t.clock {
            let _ = writeln!(
                self.bufs[CLOCK],
                "{{{},\"synced\":{},\"offset_ns\":{},\"esterror_us\":{},\"maxerror_us\":{},\
                 \"status\":{},\"ts\":{}}}",
                self.ident, r.synced, r.offset_ns, r.esterror_us, r.maxerror_us, r.status, ts_secs(r.ts_ns),
            );
        }
        self.rows[DATA_SETS] += t.data_sets.len() as u64;
        self.rows[PINGS] += t.pings.len() as u64;
        self.rows[ECHO] += t.echo.len() as u64;
        self.rows[CLOCK] += t.clock.len() as u64;
        self.tick();
    }

    /// Interval deltas of the run's counters, so gaps in the other tables can be explained.
    pub fn write_counters(&mut self, ts_ns: i64, counters: &[(String, i64)]) {
        for (name, value) in counters {
            let _ = writeln!(
                self.bufs[COUNTERS],
                "{{{},\"name\":{},\"value\":{},\"ts\":{}}}",
                self.ident,
                json_str(name),
                value,
                ts_secs(ts_ns),
            );
        }
        self.rows[COUNTERS] += counters.len() as u64;
    }

    pub fn tick(&mut self) {
        let big = self.bufs.iter().map(String::len).sum::<usize>() >= MAX_BUF_BYTES;
        if big || self.last_flush.elapsed() >= self.flush_every {
            self.flush();
        }
    }

    fn flush(&mut self) {
        self.last_flush = Instant::now();
        for (i, buf) in self.bufs.iter_mut().enumerate() {
            if buf.is_empty() {
                continue;
            }
            let body = std::mem::take(buf);
            let rows = std::mem::take(&mut self.rows[i]);
            if self.tx.try_send(Insert { table: TABLES[i], body, rows }).is_err() {
                BATCHES_DROPPED.fetch_add(1, Ordering::Relaxed);
                ROWS_LOST.fetch_add(rows, Ordering::Relaxed);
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
        let (dropped, failed) = (BATCHES_DROPPED.load(Ordering::Relaxed), BATCHES_FAILED.load(Ordering::Relaxed));
        if dropped + failed > 0 {
            eprintln!(
                "clickhouse export: {dropped} insert batch(es) dropped (writer behind) and {failed} \
                 failed after {INSERT_ATTEMPTS} attempts — {} row(s) missing from ClickHouse. \
                 These are missing rows, not missing shreds; `ch_*` counters record when",
                ROWS_LOST.load(Ordering::Relaxed)
            );
        }
    }
}

fn writer_loop(conn: Conn, cfg: ClickhouseCfg, rx: Receiver<Insert>) {
    let mut schema_ok = false;
    let mut degraded = false;
    for ins in rx {
        let query = format!(
            "INSERT INTO {}.{} SETTINGS input_format_skip_unknown_fields = 1 FORMAT JSONEachRow",
            conn.database, ins.table
        );
        let mut last_err = None;
        for attempt in 0..INSERT_ATTEMPTS {
            if attempt > 0 {
                std::thread::sleep(Duration::from_secs(1 << attempt));
            }
            if !schema_ok {
                if let Err(e) = apply_schema(&conn, &cfg) {
                    last_err = Some(e);
                    continue;
                }
                schema_ok = true;
            }
            match conn.post(&query, &ins.body) {
                Ok(()) => {
                    last_err = None;
                    break;
                }
                Err(e) => {
                    schema_ok = false;
                    last_err = Some(e);
                }
            }
        }
        match last_err {
            None if degraded => {
                eprintln!("clickhouse export: recovered");
                degraded = false;
            }
            None => {}
            Some(e) => {
                BATCHES_FAILED.fetch_add(1, Ordering::Relaxed);
                ROWS_LOST.fetch_add(ins.rows, Ordering::Relaxed);
                if !degraded {
                    eprintln!(
                        "clickhouse export: insert into {} failed {INSERT_ATTEMPTS} times ({e:#}); \
                         its rows are lost and counted in `ch_rows_lost`",
                        ins.table
                    );
                    degraded = true;
                }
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
        ("data_sets", cfg.sets_retention_days),
        ("txns", cfg.shreds_retention_days),
        ("pings", cfg.sets_retention_days),
        ("echo", cfg.sets_retention_days),
        ("clock", cfg.sets_retention_days),
        ("counters", cfg.sets_retention_days),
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

fn ts_secs(ns: i64) -> String {
    format!("\"{}.{:09}\"", ns.div_euclid(1_000_000_000), ns.rem_euclid(1_000_000_000))
}

fn opt<T: std::fmt::Display>(v: Option<T>) -> String {
    v.map_or_else(|| "null".to_string(), |v| v.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        sigreg::TxnMeta,
        telemetry::{ClockRow, DataSetRow, EchoRow, PingRow},
    };

    /// Writes one row to every table through the real sink, then reads the counts back.
    /// `CLICKHOUSE_TEST_URL=http://127.0.0.1:28123 cargo test ch_e2e -- --ignored`
    #[test]
    #[ignore]
    fn ch_e2e_every_table_accepts_what_the_sink_writes() {
        let Ok(url) = std::env::var("CLICKHOUSE_TEST_URL") else {
            return;
        };
        let cfg = ClickhouseCfg {
            enabled: true,
            url: url.clone(),
            database: "sa_e2e".into(),
            user: "audit".into(),
            password: "audit".into(),
            flush_secs: 1,
            shreds: true,
            sets_retention_days: 1,
            shreds_retention_days: 1,
        };
        let conn = Conn { url, database: "sa_e2e".into(), user: "audit".into(), password: "audit".into() };
        conn.exec("DROP DATABASE IF EXISTS sa_e2e").unwrap();

        let mut c: crate::config::Config = serde_yaml::from_str(
            "rpc_url: http://x\nproviders:\n  - name: alpha\n    port: 1\n",
        )
        .unwrap();
        c.validate().unwrap();
        c.client_id = Some("key-1".into());
        let registry = Registry::build(&c);
        let mut sink = ChSink::open(&cfg, &registry, c.client_id.as_deref()).unwrap();

        let any = std::net::SocketAddrV4::new(std::net::Ipv4Addr::new(10, 0, 0, 1), 20000);
        let now = crate::out::now_unix_ns();
        sink.write_sets(&[SetRow {
            provider: 0,
            slot: 1,
            fec_set_index: 0,
            leader: None,
            first_ns: now,
            decode_ns: Some(now + 1),
            data_complete_ns: Some(now + 2),
            last_ns: now + 3,
            num_data: Some(32),
            num_coding: Some(32),
            n_data: 32,
            n_code: 32,
            expected_total: Some(64),
            missed: 0,
            invalid: 0,
            invalid_sig: 0,
            invalid_data: 0,
            invalid_unknown: 0,
            duplicated: 0,
            sig_unverifiable: 0,
            is_valid: true,
            last_in_slot: false,
        }]);
        sink.write_shreds(&[VerifiedShred {
            packet_index: 0,
            provider: 0,
            rx_unix_ns: now,
            src: any,
            dst: any,
            slot: 1,
            fec_set_index: 0,
            shred_index: 3,
            is_code: true,
            position: 3,
            last_in_slot: false,
            data_complete: false,
            num_data: Some(32),
            num_coding: Some(32),
            leader: None,
            sig_ok: Some(true),
            merkle_ok: true,
            proof_stripped: false,
            payload_hash: u64::MAX,
            data_hash: None,
        }]);
        sink.write_txns(
            &[("alpha".into(), crate::sigreg::SourceKind::Shred)],
            &[TxnRow {
                sig: [9; 64],
                slot: 1,
                sid: 0,
                first_rx_unix_ns: now,
                duplicate_count: 0,
                meta: TxnMeta { data_set_start: Some(0), ..TxnMeta::default() },
            }],
        );
        sink.write_telemetry(&TelemetryBatch {
            data_sets: vec![DataSetRow {
                provider: 0,
                slot: 1,
                start_index: 0,
                end_index: 31,
                n_txs: 10,
                n_votes: 4,
                complete_rx_ns: now,
                decoded_ns: now + 50_000,
                decode_cpu_ns: 40_000,
                recovered: true,
            }],
            pings: vec![PingRow {
                kind: "ping",
                ts_ns: now,
                reason: "echo_unanswered",
                providers: vec!["alpha".into()],
                ip: *any.ip(),
                sent: 3,
                received: 2,
                rtt_min_ms: Some(0.1),
                rtt_avg_ms: Some(0.2),
                rtt_max_ms: None,
            }],
            echo: vec![EchoRow {
                kind: "echo",
                provider: "alpha".into(),
                target: any,
                seq: 1,
                client_tx_ns: now,
                client_rx_ns: None,
                hub_rx_ns: None,
                hub_tx_ns: None,
                rtt_ns: None,
                offset_ns: None,
            }],
            clock: vec![ClockRow {
                kind: "clock",
                ts_ns: now,
                synced: true,
                offset_ns: -5,
                esterror_us: 3,
                maxerror_us: 9,
                status: 0,
            }],
        });
        sink.write_counters(now, &[("udp_received".into(), 7)]);
        sink.close();

        assert_eq!(ROWS_LOST.load(Ordering::Relaxed), 0, "every batch was accepted");
        for table in TABLES {
            let r = ureq::post(&conn.url)
                .query("query", &format!("SELECT count() FROM sa_e2e.{table} WHERE client_id = 'key-1'"))
                .set("X-ClickHouse-User", "audit")
                .set("X-ClickHouse-Key", "audit")
                .send_string("")
                .unwrap()
                .into_string()
                .unwrap();
            assert_eq!(r.trim(), "1", "{table}");
        }
    }
}
