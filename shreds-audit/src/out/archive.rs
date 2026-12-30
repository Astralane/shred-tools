use std::{
    fs::{self, File},
    io::{self, BufWriter},
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use anyhow::{Context, Result};
use arrow_array::{
    builder::{
        BooleanBuilder, Int64Builder, StringBuilder, UInt16Builder, UInt32Builder, UInt64Builder,
    },
    ArrayRef, RecordBatch,
};
use arrow_schema::{DataType, Field, Schema};
use parquet::{
    arrow::ArrowWriter,
    basic::{Compression, ZstdLevel},
    file::properties::WriterProperties,
};

use crate::{
    agg::SetRow,
    config::Config,
    registry::Registry,
    sigreg::{SourceKind, TxnRow},
    telemetry::{DataSetRow, TelemetryBatch},
    verify::VerifiedShred,
};

use super::{now_unix_ns, Manifest};

fn sets_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("provider", DataType::Utf8, false),
        Field::new("slot", DataType::UInt64, false),
        Field::new("fec_set_index", DataType::UInt32, false),
        Field::new("leader", DataType::Utf8, true),
        Field::new("first_ns", DataType::Int64, false),
        Field::new("decode_ns", DataType::Int64, true),
        Field::new("last_ns", DataType::Int64, false),
        Field::new("n_data", DataType::UInt32, false),
        Field::new("n_code", DataType::UInt32, false),
        Field::new("expected_total", DataType::UInt32, true),
        Field::new("missed", DataType::UInt32, false),
        Field::new("invalid", DataType::UInt32, false),
        Field::new("invalid_sig", DataType::UInt32, false),
        Field::new("invalid_data", DataType::UInt32, false),
        Field::new("invalid_unknown", DataType::UInt32, false),
        Field::new("duplicated", DataType::UInt32, false),
        Field::new("sig_unverifiable", DataType::UInt32, false),
        Field::new("is_valid", DataType::Boolean, false),
        Field::new("last_in_slot", DataType::Boolean, false),
        Field::new("data_complete_ns", DataType::Int64, true),
        Field::new("num_data", DataType::UInt16, true),
        Field::new("num_coding", DataType::UInt16, true),
    ]))
}

fn data_sets_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("provider", DataType::Utf8, false),
        Field::new("slot", DataType::UInt64, false),
        Field::new("start_index", DataType::UInt32, false),
        Field::new("end_index", DataType::UInt32, false),
        Field::new("n_txs", DataType::UInt32, false),
        Field::new("n_votes", DataType::UInt32, false),
        Field::new("complete_rx_ns", DataType::Int64, false),
        Field::new("decoded_ns", DataType::Int64, false),
        Field::new("decode_cpu_ns", DataType::Int64, false),
        Field::new("recovered", DataType::Boolean, false),
    ]))
}

fn shreds_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("provider", DataType::Utf8, false),
        Field::new("slot", DataType::UInt64, false),
        Field::new("fec_set_index", DataType::UInt32, false),
        Field::new("shred_index", DataType::UInt32, false),
        Field::new("is_code", DataType::Boolean, false),
        Field::new("rx_unix_ns", DataType::Int64, false),
        Field::new("sig_ok", DataType::Boolean, true),
        Field::new("merkle_ok", DataType::Boolean, false),
        Field::new("leader", DataType::Utf8, true),
        Field::new("data_hash", DataType::Utf8, true),
        Field::new("position", DataType::UInt16, false),
        Field::new("num_data", DataType::UInt16, true),
        Field::new("num_coding", DataType::UInt16, true),
        Field::new("data_complete", DataType::Boolean, false),
        Field::new("last_in_slot", DataType::Boolean, false),
        Field::new("src_ip", DataType::Utf8, false),
        Field::new("src_port", DataType::UInt16, false),
        Field::new("dst_ip", DataType::Utf8, false),
        Field::new("dst_port", DataType::UInt16, false),
        Field::new("payload_tag", DataType::UInt16, false),
        Field::new("proof_stripped", DataType::Boolean, false),
    ]))
}

fn txns_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("signature", DataType::Utf8, false),
        Field::new("slot", DataType::UInt64, false),
        Field::new("source", DataType::Utf8, false),
        Field::new("source_mode", DataType::Utf8, false),
        Field::new("first_rx_unix_ns", DataType::Int64, false),
        Field::new("server_created_at_ns", DataType::Int64, true),
        Field::new("duplicate_count", DataType::UInt32, false),
        Field::new("is_vote", DataType::Boolean, true),
        Field::new("message_size", DataType::UInt32, true),
        Field::new("connection_id", DataType::UInt32, true),
        Field::new("data_set_start", DataType::UInt32, true),
    ]))
}

fn hex32(h: &[u8; 32]) -> String {
    let mut s = String::with_capacity(64);
    for b in h {
        use std::fmt::Write;
        let _ = write!(s, "{b:02x}");
    }
    s
}

pub(crate) fn payload_tag_of(payload_hash: u64) -> u16 {
    (payload_hash >> 48) as u16
}

fn parquet_writer(path: &Path, schema: Arc<Schema>) -> Result<ArrowWriter<File>> {
    let props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::try_new(3).unwrap()))
        .build();
    Ok(ArrowWriter::try_new(File::create(path)?, schema, Some(props))?)
}

pub struct ZipSink {
    out_dir: PathBuf,
    dump_shreds: bool,
    dump_txns: bool,
    rotate_secs: u64,
    archive: Archive,
    parts_dir: PathBuf,
    parts: Vec<PathBuf>,
}

impl ZipSink {
    pub fn open(cfg: &Config, dump_shreds: bool, dump_txns: bool) -> Result<Self> {
        let out_dir = PathBuf::from(&cfg.output_dir);
        fs::create_dir_all(&out_dir).with_context(|| format!("creating {}", out_dir.display()))?;
        recover_parts(&out_dir);
        let archive = Archive::create(&work_dir(&out_dir), dump_shreds, dump_txns)?;
        let parts_dir = out_dir.join(format!(".parts-{}", now_unix_ns()));
        Ok(Self {
            out_dir,
            dump_shreds,
            dump_txns,
            rotate_secs: cfg.rotate_secs,
            archive,
            parts_dir,
            parts: Vec::new(),
        })
    }

    pub fn rotate_interval(&self) -> Option<Duration> {
        (self.rotate_secs > 0).then(|| Duration::from_secs(self.rotate_secs))
    }

    pub fn write_sets(&mut self, reg: &Registry, rows: &[SetRow]) -> Result<u64> {
        self.archive.write_sets(reg, rows)
    }

    pub fn write_shreds(&mut self, reg: &Registry, rows: &[VerifiedShred]) -> Result<u64> {
        self.archive.write_shreds(reg, rows)
    }

    pub fn write_txns(&mut self, labels: &[(String, SourceKind)], rows: &[TxnRow]) -> Result<u64> {
        self.archive.write_txns(labels, rows)
    }

    pub fn write_telemetry(&mut self, reg: &Registry, t: &TelemetryBatch) -> Result<()> {
        self.archive.write_telemetry(reg, t)
    }

    /// Seals the current window as a part on disk. Parts are bundled into the one run file at
    /// `close`, and a run that dies before that has its parts bundled on the next start.
    pub fn rotate(&mut self, manifest: Manifest) -> Result<PathBuf> {
        let next = Archive::create(&work_dir(&self.out_dir), self.dump_shreds, self.dump_txns)?;
        let done = std::mem::replace(&mut self.archive, next);
        seal_part(&self.parts_dir, &mut self.parts, done, manifest)
    }

    pub fn write_live(&self, reg: &Registry, rows: &[SetRow], mut manifest: Manifest) -> Result<()> {
        let mut a = Archive::create(&self.out_dir.join(".live-work"), false, false)?;
        a.write_sets(reg, rows)?;
        manifest.notes.insert(
            0,
            "LIVE snapshot — an in-progress capture window, refreshed periodically. It is replaced \
             atomically each refresh; the full run lands in the rotated timestamped archives."
                .to_string(),
        );
        let tmp = self.out_dir.join(".live.zip.tmp");
        a.finish(&tmp, manifest)?;
        fs::rename(&tmp, self.out_dir.join("live.zip"))?;
        Ok(())
    }

    /// Seals the last window and bundles every part of the run into one file.
    pub fn close(mut self, manifest: Manifest) -> Result<PathBuf> {
        seal_part(&self.parts_dir, &mut self.parts, self.archive, manifest)?;
        bundle_parts(&self.out_dir, &self.parts_dir)
    }
}

fn seal_part(
    parts_dir: &Path,
    parts: &mut Vec<PathBuf>,
    archive: Archive,
    manifest: Manifest,
) -> Result<PathBuf> {
    fs::create_dir_all(parts_dir)?;
    if parts.is_empty() {
        fs::write(parts_dir.join(RUN_NAME_FILE), archive_name(&manifest))?;
    }
    let path = parts_dir.join(format!("part-{:03}.zip", parts.len()));
    archive.finish(&path, manifest)?;
    parts.push(path.clone());
    Ok(path)
}

const RUN_NAME_FILE: &str = "run-name";

fn part_files(parts_dir: &Path) -> Vec<PathBuf> {
    let mut parts: Vec<PathBuf> = fs::read_dir(parts_dir)
        .map(|rd| {
            rd.filter_map(|e| e.ok().map(|e| e.path()))
                .filter(|p| {
                    p.file_name()
                        .and_then(|n| n.to_str())
                        .is_some_and(|n| n.starts_with("part-") && n.ends_with(".zip"))
                })
                .collect()
        })
        .unwrap_or_default();
    parts.sort();
    parts
}

/// Copies every part's members, compressed bytes as they are, into one zip under `part-NNN/`,
/// with `run.json` at the top listing the parts. Removes the parts once the bundle is written.
fn bundle_parts(out_dir: &Path, parts_dir: &Path) -> Result<PathBuf> {
    let parts = part_files(parts_dir);
    let name = fs::read_to_string(parts_dir.join(RUN_NAME_FILE))
        .unwrap_or_else(|_| format!("shred-audit-{}.zip", now_unix_ns()));
    let out = out_dir.join(name.trim());
    let tmp = out.with_extension("zip.tmp");
    let mut zip = zip::ZipWriter::new(BufWriter::new(
        File::create(&tmp).with_context(|| format!("creating {}", tmp.display()))?,
    ));
    let mut listed = Vec::with_capacity(parts.len());
    for (i, part) in parts.iter().enumerate() {
        let dir = format!("part-{i:03}");
        let mut src = zip::ZipArchive::new(File::open(part)?)
            .with_context(|| format!("reading {}", part.display()))?;
        let mut members = Vec::with_capacity(src.len());
        for j in 0..src.len() {
            let f = src.by_index_raw(j)?;
            let member = f.name().to_string();
            zip.raw_copy_file_rename(f, format!("{dir}/{member}"))?;
            members.push(member);
        }
        listed.push(serde_json::json!({ "dir": dir, "members": members }));
    }
    let opts: zip::write::FileOptions<()> = zip::write::FileOptions::default()
        .compression_method(zip::CompressionMethod::Deflated);
    zip.start_file("run.json", opts)?;
    io::Write::write_all(
        &mut zip,
        &serde_json::to_vec_pretty(&serde_json::json!({
            "parts": listed,
            "layout": "each part-NNN/ is one capture window with its own manifest.json; \
                       read a table across the run with a glob such as part-*/fec_sets.parquet",
        }))?,
    )?;
    zip.finish()?;
    fs::rename(&tmp, &out)?;
    for p in &parts {
        let _ = fs::remove_file(p);
    }
    let _ = fs::remove_file(parts_dir.join(RUN_NAME_FILE));
    let _ = fs::remove_dir(parts_dir);
    Ok(out)
}

/// Bundles the parts a run left behind when it died before `close`, and drops its half-written files.
fn recover_parts(out_dir: &Path) {
    let Ok(rd) = fs::read_dir(out_dir) else {
        return;
    };
    for e in rd.flatten() {
        let p = e.path();
        let name = e.file_name();
        let name = name.to_string_lossy();
        if !p.is_dir() {
            continue;
        }
        if name.starts_with(".work-") {
            let _ = fs::remove_dir_all(&p);
            continue;
        }
        if !name.starts_with(".parts-") {
            continue;
        }
        if part_files(&p).is_empty() {
            let _ = fs::remove_dir_all(&p);
            continue;
        }
        match bundle_parts(out_dir, &p) {
            Ok(out) => eprintln!("bundled the parts of an interrupted run into {}", out.display()),
            Err(e) => eprintln!("could not bundle the interrupted run in {}: {e:#}", p.display()),
        }
    }
}

fn archive_name(manifest: &Manifest) -> String {
    format!(
        "shred-audit-{}.zip",
        chrono::DateTime::from_timestamp_nanos(manifest.started_at_unix_ns)
            .format("%Y%m%dT%H%M%SZ")
    )
}

fn work_dir(out_dir: &Path) -> PathBuf {
    out_dir.join(format!(".work-{}", now_unix_ns()))
}

const SETS_FILE: &str = "fec_sets.parquet";
const SHREDS_FILE: &str = "shreds.parquet";
const TXNS_FILE: &str = "transactions.parquet";
const DATA_SETS_FILE: &str = "data_sets.parquet";
const PROBES_FILE: &str = "probes.jsonl";

struct Archive {
    dir: PathBuf,
    sets: ArrowWriter<File>,
    shreds: Option<ArrowWriter<File>>,
    txns: Option<ArrowWriter<File>>,
    data_sets: Option<ArrowWriter<File>>,
    probes: Option<BufWriter<File>>,
}

impl Archive {
    fn create(dir: &Path, dump_shreds: bool, dump_txns: bool) -> Result<Self> {
        fs::create_dir_all(dir)?;
        let sets = parquet_writer(&dir.join(SETS_FILE), sets_schema())?;
        let shreds = dump_shreds
            .then(|| parquet_writer(&dir.join(SHREDS_FILE), shreds_schema()))
            .transpose()?;
        let txns = dump_txns
            .then(|| parquet_writer(&dir.join(TXNS_FILE), txns_schema()))
            .transpose()?;
        Ok(Self {
            dir: dir.to_path_buf(),
            sets,
            shreds,
            txns,
            data_sets: None,
            probes: None,
        })
    }

    fn write_telemetry(&mut self, reg: &Registry, t: &TelemetryBatch) -> Result<()> {
        if !t.data_sets.is_empty() {
            if self.data_sets.is_none() {
                self.data_sets = Some(parquet_writer(&self.dir.join(DATA_SETS_FILE), data_sets_schema())?);
            }
            self.write_data_sets(reg, &t.data_sets)?;
        }
        if t.pings.is_empty() && t.echo.is_empty() && t.clock.is_empty() {
            return Ok(());
        }
        if self.probes.is_none() {
            self.probes = Some(BufWriter::new(File::create(self.dir.join(PROBES_FILE))?));
        }
        let w = self.probes.as_mut().unwrap();
        for r in &t.pings {
            serde_json::to_writer(&mut *w, r)?;
            io::Write::write_all(w, b"\n")?;
        }
        for r in &t.echo {
            serde_json::to_writer(&mut *w, r)?;
            io::Write::write_all(w, b"\n")?;
        }
        for r in &t.clock {
            serde_json::to_writer(&mut *w, r)?;
            io::Write::write_all(w, b"\n")?;
        }
        Ok(())
    }

    fn write_data_sets(&mut self, reg: &Registry, rows: &[DataSetRow]) -> Result<()> {
        let w = self.data_sets.as_mut().expect("opened by the caller");
        let mut provider = StringBuilder::new();
        let mut slot = UInt64Builder::new();
        let mut start = UInt32Builder::new();
        let mut end = UInt32Builder::new();
        let mut n_txs = UInt32Builder::new();
        let mut n_votes = UInt32Builder::new();
        let mut complete = Int64Builder::new();
        let mut decoded = Int64Builder::new();
        let mut cpu = Int64Builder::new();
        let mut recovered = BooleanBuilder::new();
        for r in rows {
            provider.append_value(reg.name(r.provider));
            slot.append_value(r.slot);
            start.append_value(r.start_index);
            end.append_value(r.end_index);
            n_txs.append_value(r.n_txs);
            n_votes.append_value(r.n_votes);
            complete.append_value(r.complete_rx_ns);
            decoded.append_value(r.decoded_ns);
            cpu.append_value(r.decode_cpu_ns);
            recovered.append_value(r.recovered);
        }
        let cols: Vec<ArrayRef> = vec![
            Arc::new(provider.finish()),
            Arc::new(slot.finish()),
            Arc::new(start.finish()),
            Arc::new(end.finish()),
            Arc::new(n_txs.finish()),
            Arc::new(n_votes.finish()),
            Arc::new(complete.finish()),
            Arc::new(decoded.finish()),
            Arc::new(cpu.finish()),
            Arc::new(recovered.finish()),
        ];
        w.write(&RecordBatch::try_new(data_sets_schema(), cols)?)?;
        Ok(())
    }

    fn write_sets(&mut self, reg: &Registry, rows: &[SetRow]) -> Result<u64> {
        if rows.is_empty() {
            return Ok(0);
        }
        let mut provider = StringBuilder::new();
        let mut slot = UInt64Builder::new();
        let mut fec = UInt32Builder::new();
        let mut leader = StringBuilder::new();
        let mut first = Int64Builder::new();
        let mut decode = Int64Builder::new();
        let mut last = Int64Builder::new();
        let mut n_data = UInt32Builder::new();
        let mut n_code = UInt32Builder::new();
        let mut expected = UInt32Builder::new();
        let mut missed = UInt32Builder::new();
        let mut invalid = UInt32Builder::new();
        let mut inv_sig = UInt32Builder::new();
        let mut inv_data = UInt32Builder::new();
        let mut inv_unknown = UInt32Builder::new();
        let mut dup = UInt32Builder::new();
        let mut unver = UInt32Builder::new();
        let mut valid = BooleanBuilder::new();
        let mut lis = BooleanBuilder::new();
        let mut data_complete = Int64Builder::new();
        let mut num_data = UInt16Builder::new();
        let mut num_coding = UInt16Builder::new();

        for r in rows {
            provider.append_value(reg.name(r.provider));
            slot.append_value(r.slot);
            fec.append_value(r.fec_set_index);
            leader.append_option(r.leader.map(|pk| pk.to_string()));
            first.append_value(r.first_ns);
            decode.append_option(r.decode_ns);
            last.append_value(r.last_ns);
            n_data.append_value(r.n_data);
            n_code.append_value(r.n_code);
            expected.append_option(r.expected_total);
            missed.append_value(r.missed);
            invalid.append_value(r.invalid);
            inv_sig.append_value(r.invalid_sig);
            inv_data.append_value(r.invalid_data);
            inv_unknown.append_value(r.invalid_unknown);
            dup.append_value(r.duplicated);
            unver.append_value(r.sig_unverifiable);
            valid.append_value(r.is_valid);
            lis.append_value(r.last_in_slot);
            data_complete.append_option(r.data_complete_ns);
            num_data.append_option(r.num_data);
            num_coding.append_option(r.num_coding);
        }

        let cols: Vec<ArrayRef> = vec![
            Arc::new(provider.finish()),
            Arc::new(slot.finish()),
            Arc::new(fec.finish()),
            Arc::new(leader.finish()),
            Arc::new(first.finish()),
            Arc::new(decode.finish()),
            Arc::new(last.finish()),
            Arc::new(n_data.finish()),
            Arc::new(n_code.finish()),
            Arc::new(expected.finish()),
            Arc::new(missed.finish()),
            Arc::new(invalid.finish()),
            Arc::new(inv_sig.finish()),
            Arc::new(inv_data.finish()),
            Arc::new(inv_unknown.finish()),
            Arc::new(dup.finish()),
            Arc::new(unver.finish()),
            Arc::new(valid.finish()),
            Arc::new(lis.finish()),
            Arc::new(data_complete.finish()),
            Arc::new(num_data.finish()),
            Arc::new(num_coding.finish()),
        ];
        self.sets.write(&RecordBatch::try_new(sets_schema(), cols)?)?;
        Ok(rows.len() as u64)
    }

    fn write_shreds(&mut self, reg: &Registry, rows: &[VerifiedShred]) -> Result<u64> {
        let Some(w) = self.shreds.as_mut() else {
            return Ok(0);
        };
        if rows.is_empty() {
            return Ok(0);
        }
        let mut provider = StringBuilder::new();
        let mut slot = UInt64Builder::new();
        let mut fec = UInt32Builder::new();
        let mut idx = UInt32Builder::new();
        let mut is_code = BooleanBuilder::new();
        let mut rx = Int64Builder::new();
        let mut sig_ok = BooleanBuilder::new();
        let mut merkle_ok = BooleanBuilder::new();
        let mut leader = StringBuilder::new();
        let mut leaf = StringBuilder::new();
        let mut position = UInt16Builder::new();
        let mut num_data = UInt16Builder::new();
        let mut num_coding = UInt16Builder::new();
        let mut data_complete = BooleanBuilder::new();
        let mut last_in_slot = BooleanBuilder::new();
        let mut src_ip = StringBuilder::new();
        let mut src_port = UInt16Builder::new();
        let mut dst_ip = StringBuilder::new();
        let mut dst_port = UInt16Builder::new();
        let mut payload_tag = UInt16Builder::new();
        let mut stripped = BooleanBuilder::new();

        for r in rows {
            provider.append_value(reg.name(r.provider));
            slot.append_value(r.slot);
            fec.append_value(r.fec_set_index);
            idx.append_value(r.shred_index);
            is_code.append_value(r.is_code);
            rx.append_value(r.rx_unix_ns);
            sig_ok.append_option(r.sig_ok);
            merkle_ok.append_value(r.merkle_ok);
            leader.append_option(r.leader.map(|pk| pk.to_string()));
            leaf.append_option(r.data_hash.as_ref().filter(|_| !r.is_authentic()).map(hex32));
            position.append_value(r.position as u16);
            num_data.append_option(r.num_data);
            num_coding.append_option(r.num_coding);
            data_complete.append_value(r.data_complete);
            last_in_slot.append_value(r.last_in_slot);
            src_ip.append_value(r.src.ip().to_string());
            src_port.append_value(r.src.port());
            dst_ip.append_value(r.dst.ip().to_string());
            dst_port.append_value(r.dst.port());
            payload_tag.append_value(payload_tag_of(r.payload_hash));
            stripped.append_value(r.proof_stripped);
        }

        let cols: Vec<ArrayRef> = vec![
            Arc::new(provider.finish()),
            Arc::new(slot.finish()),
            Arc::new(fec.finish()),
            Arc::new(idx.finish()),
            Arc::new(is_code.finish()),
            Arc::new(rx.finish()),
            Arc::new(sig_ok.finish()),
            Arc::new(merkle_ok.finish()),
            Arc::new(leader.finish()),
            Arc::new(leaf.finish()),
            Arc::new(position.finish()),
            Arc::new(num_data.finish()),
            Arc::new(num_coding.finish()),
            Arc::new(data_complete.finish()),
            Arc::new(last_in_slot.finish()),
            Arc::new(src_ip.finish()),
            Arc::new(src_port.finish()),
            Arc::new(dst_ip.finish()),
            Arc::new(dst_port.finish()),
            Arc::new(payload_tag.finish()),
            Arc::new(stripped.finish()),
        ];
        w.write(&RecordBatch::try_new(shreds_schema(), cols)?)?;
        Ok(rows.len() as u64)
    }

    fn write_txns(&mut self, labels: &[(String, SourceKind)], rows: &[TxnRow]) -> Result<u64> {
        let Some(w) = self.txns.as_mut() else {
            return Ok(0);
        };
        if rows.is_empty() {
            return Ok(0);
        }
        let mut sig = StringBuilder::new();
        let mut slot = UInt64Builder::new();
        let mut source = StringBuilder::new();
        let mut mode = StringBuilder::new();
        let mut first_rx = Int64Builder::new();
        let mut created = Int64Builder::new();
        let mut dup = UInt32Builder::new();
        let mut is_vote = BooleanBuilder::new();
        let mut msg_size = UInt32Builder::new();
        let mut conn = UInt32Builder::new();
        let mut data_set_start = UInt32Builder::new();

        for r in rows {
            sig.append_value(bs58::encode(&r.sig[..]).into_string());
            slot.append_value(r.slot);
            let (name, kind) = &labels[r.sid as usize];
            source.append_value(name);
            mode.append_value(kind.label());
            first_rx.append_value(r.first_rx_unix_ns);
            created.append_option(r.meta.server_created_at_ns);
            dup.append_value(r.duplicate_count);
            is_vote.append_option(r.meta.is_vote);
            msg_size.append_option(r.meta.message_size);
            conn.append_option(r.meta.connection_id);
            data_set_start.append_option(r.meta.data_set_start);
        }

        let cols: Vec<ArrayRef> = vec![
            Arc::new(sig.finish()),
            Arc::new(slot.finish()),
            Arc::new(source.finish()),
            Arc::new(mode.finish()),
            Arc::new(first_rx.finish()),
            Arc::new(created.finish()),
            Arc::new(dup.finish()),
            Arc::new(is_vote.finish()),
            Arc::new(msg_size.finish()),
            Arc::new(conn.finish()),
            Arc::new(data_set_start.finish()),
        ];
        w.write(&RecordBatch::try_new(txns_schema(), cols)?)?;
        Ok(rows.len() as u64)
    }

    fn finish(self, out_zip: &Path, manifest: Manifest) -> Result<PathBuf> {
        let mut members = vec!["manifest.json", SETS_FILE];
        self.sets.close().context("closing fec_sets.parquet")?;
        if let Some(w) = self.shreds {
            w.close().context("closing shreds.parquet")?;
            members.push(SHREDS_FILE);
        }
        if let Some(w) = self.txns {
            w.close().context("closing transactions.parquet")?;
            members.push(TXNS_FILE);
        }
        if let Some(w) = self.data_sets {
            w.close().context("closing data_sets.parquet")?;
            members.push(DATA_SETS_FILE);
        }
        if let Some(mut w) = self.probes {
            io::Write::flush(&mut w).context("flushing probes.jsonl")?;
            members.push(PROBES_FILE);
        }
        fs::write(self.dir.join("manifest.json"), serde_json::to_vec_pretty(&manifest)?)?;

        let file =
            File::create(out_zip).with_context(|| format!("creating {}", out_zip.display()))?;
        let mut zip = zip::ZipWriter::new(BufWriter::new(file));
        for name in &members {
            let method = if name.ends_with(".parquet") {
                zip::CompressionMethod::Stored
            } else {
                zip::CompressionMethod::Deflated
            };
            let opts: zip::write::FileOptions<()> =
                zip::write::FileOptions::default().compression_method(method).large_file(true);
            zip.start_file(*name, opts)?;
            io::copy(&mut File::open(self.dir.join(name))?, &mut zip)?;
        }
        zip.finish()?;

        for name in &members {
            let _ = fs::remove_file(self.dir.join(name));
        }
        let _ = fs::remove_dir(&self.dir);
        Ok(out_zip.to_path_buf())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sigreg::TxnMeta;
    use arrow_array::{Array, BooleanArray, Int64Array, StringArray, UInt32Array, UInt64Array};
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

    #[test]
    fn written_transactions_read_back_column_for_column() {
        let dir = std::env::temp_dir().join(format!("shreds-audit-txns-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);

        let labels = vec![
            ("alpha".to_string(), SourceKind::Grpc),
            ("beta".to_string(), SourceKind::Shred),
        ];
        let rows = vec![
            TxnRow {
                sig: [7u8; 64],
                slot: 1_000,
                sid: 0,
                first_rx_unix_ns: 111,
                duplicate_count: 2,
                meta: TxnMeta {
                    version: None,
                    server_created_at_ns: Some(99),
                    is_vote: Some(true),
                    message_size: Some(300),
                    connection_id: Some(4),
                    data_set_start: Some(64),
                },
            },
            TxnRow {
                sig: [8u8; 64],
                slot: 1_001,
                sid: 1,
                first_rx_unix_ns: 222,
                duplicate_count: 0,
                meta: TxnMeta::default(),
            },
        ];

        let mut a = Archive::create(&dir, false, true).unwrap();
        assert_eq!(a.write_txns(&labels, &rows).unwrap(), 2);
        let path = dir.join(TXNS_FILE);
        a.txns.take().unwrap().close().unwrap();

        let b = ParquetRecordBatchReaderBuilder::try_new(File::open(&path).unwrap())
            .unwrap()
            .build()
            .unwrap()
            .next()
            .expect("one batch")
            .unwrap();
        let _ = fs::remove_dir_all(&dir);

        assert_eq!(b.num_rows(), 2);
        let text = |n: &str, i: usize| {
            b.column_by_name(n)
                .unwrap_or_else(|| panic!("no column {n}"))
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(i)
                .to_string()
        };
        let int = |n: &str, i: usize| {
            let c = b.column_by_name(n).unwrap();
            let a = c.as_any().downcast_ref::<Int64Array>().unwrap();
            a.is_valid(i).then(|| a.value(i))
        };
        let uint = |n: &str, i: usize| {
            let c = b.column_by_name(n).unwrap();
            let a = c.as_any().downcast_ref::<UInt32Array>().unwrap();
            a.is_valid(i).then(|| a.value(i))
        };
        let flag = |n: &str, i: usize| {
            let c = b.column_by_name(n).unwrap();
            let a = c.as_any().downcast_ref::<BooleanArray>().unwrap();
            a.is_valid(i).then(|| a.value(i))
        };
        let slot = |i: usize| {
            b.column_by_name("slot")
                .unwrap()
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap()
                .value(i)
        };

        assert_eq!(text("signature", 0), bs58::encode(&rows[0].sig[..]).into_string());
        assert_eq!(text("source", 0), "alpha");
        assert_eq!(text("source_mode", 0), "grpc");
        assert_eq!(slot(0), 1_000);
        assert_eq!(int("first_rx_unix_ns", 0), Some(111));
        assert_eq!(int("server_created_at_ns", 0), Some(99));
        assert_eq!(uint("duplicate_count", 0), Some(2));
        assert_eq!(flag("is_vote", 0), Some(true));
        assert_eq!(uint("message_size", 0), Some(300));
        assert_eq!(uint("connection_id", 0), Some(4));
        assert_eq!(uint("data_set_start", 0), Some(64));

        assert_eq!(text("signature", 1), bs58::encode(&rows[1].sig[..]).into_string());
        assert_eq!(text("source", 1), "beta");
        assert_eq!(text("source_mode", 1), "shreds");
        assert_eq!(slot(1), 1_001);
        assert_eq!(int("first_rx_unix_ns", 1), Some(222));
        assert_eq!(uint("duplicate_count", 1), Some(0));
        assert_eq!(int("server_created_at_ns", 1), None);
        assert_eq!(flag("is_vote", 1), None);
        assert_eq!(uint("message_size", 1), None);
        assert_eq!(uint("connection_id", 1), None);
        assert_eq!(uint("data_set_start", 1), None);
    }

    #[test]
    fn write_txns_without_the_flag_writes_nothing() {
        let dir = std::env::temp_dir().join(format!("shreds-audit-notxns-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let mut a = Archive::create(&dir, false, false).unwrap();
        let written = a
            .write_txns(
                &[("alpha".to_string(), SourceKind::Grpc)],
                &[TxnRow {
                    sig: [1u8; 64],
                    slot: 1,
                    sid: 0,
                    first_rx_unix_ns: 1,
                    duplicate_count: 0,
                    meta: TxnMeta::default(),
                }],
            )
            .unwrap();
        assert_eq!(written, 0, "no writer must report no rows landed");
        assert!(a.txns.is_none());
        assert!(!dir.join("transactions.parquet").exists());
        let _ = fs::remove_dir_all(&dir);
    }

    fn fake_part(path: &Path, body: &str) {
        let mut z = zip::ZipWriter::new(File::create(path).unwrap());
        let o: zip::write::FileOptions<()> = zip::write::FileOptions::default();
        z.start_file("manifest.json", o).unwrap();
        io::Write::write_all(&mut z, body.as_bytes()).unwrap();
        z.start_file(SETS_FILE, o).unwrap();
        io::Write::write_all(&mut z, b"PAR1").unwrap();
        z.finish().unwrap();
    }

    fn members(zip_path: &Path) -> Vec<String> {
        let mut z = zip::ZipArchive::new(File::open(zip_path).unwrap()).unwrap();
        let mut v: Vec<String> = (0..z.len()).map(|i| z.by_index(i).unwrap().name().to_string()).collect();
        v.sort();
        v
    }

    #[test]
    fn parts_of_a_run_land_in_one_file() {
        let out = std::env::temp_dir().join(format!("sa-bundle-{}", std::process::id()));
        let _ = fs::remove_dir_all(&out);
        let parts = out.join(".parts-1");
        fs::create_dir_all(&parts).unwrap();
        fs::write(parts.join(RUN_NAME_FILE), "shred-audit-run.zip").unwrap();
        fake_part(&parts.join("part-000.zip"), "{\"w\":0}");
        fake_part(&parts.join("part-001.zip"), "{\"w\":1}");

        let bundle = bundle_parts(&out, &parts).unwrap();
        assert_eq!(bundle, out.join("shred-audit-run.zip"));
        assert!(!parts.exists());
        assert_eq!(
            members(&bundle),
            [
                "part-000/fec_sets.parquet",
                "part-000/manifest.json",
                "part-001/fec_sets.parquet",
                "part-001/manifest.json",
                "run.json",
            ]
        );
        let mut z = zip::ZipArchive::new(File::open(&bundle).unwrap()).unwrap();
        let mut body = String::new();
        io::Read::read_to_string(&mut z.by_name("part-001/manifest.json").unwrap(), &mut body).unwrap();
        assert_eq!(body, "{\"w\":1}");
        let _ = fs::remove_dir_all(&out);
    }

    #[test]
    fn an_interrupted_run_is_bundled_on_the_next_start() {
        let out = std::env::temp_dir().join(format!("sa-recover-{}", std::process::id()));
        let _ = fs::remove_dir_all(&out);
        let parts = out.join(".parts-7");
        fs::create_dir_all(&parts).unwrap();
        fs::write(parts.join(RUN_NAME_FILE), "shred-audit-old.zip").unwrap();
        fake_part(&parts.join("part-000.zip"), "{}");
        fs::create_dir_all(out.join(".parts-8")).unwrap();

        recover_parts(&out);
        assert!(out.join("shred-audit-old.zip").exists());
        assert!(!parts.exists());
        assert!(!out.join(".parts-8").exists());
        let _ = fs::remove_dir_all(&out);
    }
}
