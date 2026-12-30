mod archive;
mod ch;
mod manifest;
mod pg;

use std::{path::PathBuf, thread::JoinHandle, time::Duration};

use anyhow::Result;

use crate::{
    agg::SetRow,
    config::{Config, ExportMode},
    registry::Registry,
    sigreg::{SourceKind, TxnRow},
    telemetry::TelemetryBatch,
    verify::VerifiedShred,
};

pub use archive::ZipSink;
pub use ch::ChSink;
pub use manifest::{
    build_manifest, Counters, Manifest, ProviderPing, TxnCompareSummary, TxnSource, VERSION,
};
pub use pg::{connection_url, PgSink};
pub(crate) use pg::counter_deltas;

pub struct Sink {
    zip: Option<ZipSink>,
    pg: Option<PgSink>,
    closing: Option<JoinHandle<Result<PathBuf>>>,
}

impl Sink {
    pub fn open(
        cfg: &Config,
        mode: ExportMode,
        registry: &Registry,
        dump_shreds: bool,
        dump_txns: bool,
    ) -> Result<Self> {
        Ok(Self {
            zip: mode.zip().then(|| ZipSink::open(cfg, dump_shreds, dump_txns)).transpose()?,
            pg: mode.postgres().then(|| PgSink::open(cfg, registry)).transpose()?,
            closing: None,
        })
    }

    pub fn rotate_interval(&self) -> Option<Duration> {
        self.zip.as_ref().and_then(ZipSink::rotate_interval)
    }

    pub fn flush_interval(&self) -> Option<Duration> {
        self.pg.as_ref().map(PgSink::flush_interval)
    }

    pub fn write_sets(&mut self, reg: &Registry, rows: &[SetRow]) -> Result<u64> {
        if let Some(p) = &mut self.pg {
            p.write_sets(rows);
        }
        self.zip.as_mut().map_or(Ok(0), |z| z.write_sets(reg, rows))
    }

    pub fn write_shreds(&mut self, reg: &Registry, rows: &[VerifiedShred]) -> Result<u64> {
        self.zip.as_mut().map_or(Ok(0), |z| z.write_shreds(reg, rows))
    }

    pub fn write_txns(&mut self, labels: &[(String, SourceKind)], rows: &[TxnRow]) -> Result<u64> {
        self.zip.as_mut().map_or(Ok(0), |z| z.write_txns(labels, rows))
    }

    pub fn write_telemetry(&mut self, reg: &Registry, t: &TelemetryBatch) -> Result<()> {
        self.zip.as_mut().map_or(Ok(()), |z| z.write_telemetry(reg, t))
    }

    pub fn rotate(&mut self, manifest: Manifest) -> Result<Option<PathBuf>> {
        self.zip.as_mut().map(|z| z.rotate(manifest)).transpose()
    }

    /// Ends the zip while the Postgres export goes on. Writes the file on its own thread, so the
    /// capture never waits for the disk.
    pub fn finish_zip(&mut self, manifest: Manifest) {
        let Some(z) = self.zip.take() else {
            return;
        };
        self.closing = Some(std::thread::spawn(move || {
            let done = z.close(manifest);
            match &done {
                Ok(path) => eprintln!("zip ready: {}", path.display()),
                Err(e) => eprintln!("could not write the zip: {e:#}"),
            }
            done
        }));
    }

    pub fn flush(&mut self, manifest: &Manifest) -> Result<()> {
        if let Some(p) = &mut self.pg {
            p.flush(manifest);
        }
        Ok(())
    }

    pub fn write_live(
        &mut self,
        reg: &Registry,
        rows: &[SetRow],
        manifest: Manifest,
    ) -> Result<()> {
        self.zip.as_ref().map_or(Ok(()), |z| z.write_live(reg, rows, manifest))
    }

    pub fn close(self, manifest: Manifest) -> Result<Option<PathBuf>> {
        if let Some(p) = self.pg {
            p.close();
        }
        match (self.zip, self.closing) {
            (Some(z), _) => z.close(manifest).map(Some),
            (None, Some(h)) => h.join().expect("zip thread panicked").map(Some),
            (None, None) => Ok(None),
        }
    }
}

#[derive(Clone)]
pub struct WindowStats {
    pub rows_sets: u64,
    pub rows_shreds: u64,
    pub rows_txns: u64,
    pub min_slot: u64,
    pub max_slot: u64,
    pub invalid_sig: u64,
    pub invalid_data: u64,
    pub invalid_unknown: u64,
    pub providers: Vec<ProviderSets>,
}

#[derive(Clone, Copy, Default)]
pub struct ProviderSets {
    pub invalid_sig: u64,
    pub invalid_data: u64,
    pub invalid_unknown: u64,
    pub sets: u64,
    /// Sets that reached `num_data` distinct valid shreds.
    pub decodable: u64,
    pub received: u64,
    pub missed: u64,
    pub duplicated: u64,
}

impl ProviderSets {
    /// Missed shreds as a share of every shred the provider owed in the sets it was seen in.
    pub fn missed_pct(&self) -> Option<f64> {
        let owed = self.received + self.missed;
        (owed > 0).then(|| 100.0 * self.missed as f64 / owed as f64)
    }
}

impl Default for WindowStats {
    fn default() -> Self {
        Self {
            rows_sets: 0,
            rows_shreds: 0,
            rows_txns: 0,
            min_slot: u64::MAX,
            max_slot: 0,
            invalid_sig: 0,
            invalid_data: 0,
            invalid_unknown: 0,
            providers: Vec::new(),
        }
    }
}

impl WindowStats {
    pub fn observe_sets(&mut self, rows: &[SetRow]) {
        for r in rows {
            self.min_slot = self.min_slot.min(r.slot);
            self.max_slot = self.max_slot.max(r.slot);
            self.invalid_sig += r.invalid_sig as u64;
            self.invalid_data += r.invalid_data as u64;
            self.invalid_unknown += r.invalid_unknown as u64;
            let index = r.provider as usize;
            if index >= self.providers.len() {
                self.providers.resize(index + 1, ProviderSets::default());
            }
            let provider = &mut self.providers[index];
            provider.invalid_sig += r.invalid_sig as u64;
            provider.invalid_data += r.invalid_data as u64;
            provider.invalid_unknown += r.invalid_unknown as u64;
            provider.sets += 1;
            provider.decodable += r.decode_ns.is_some() as u64;
            provider.received += (r.n_data + r.n_code) as u64;
            provider.missed += r.missed as u64;
            provider.duplicated += r.duplicated as u64;
        }
    }

    pub fn from_sets(rows: &[SetRow]) -> Self {
        let mut s = Self::default();
        s.observe_sets(rows);
        s.rows_sets = rows.len() as u64;
        s
    }

    pub fn min_slot_or_zero(&self) -> u64 {
        if self.min_slot == u64::MAX {
            0
        } else {
            self.min_slot
        }
    }
}

pub fn hostname() -> String {
    std::fs::read_to_string("/proc/sys/kernel/hostname")
        .map(|s| s.trim().to_string())
        .unwrap_or_else(|_| "unknown".into())
}

pub fn now_unix_ns() -> i64 {
    let d = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    d.as_secs() as i64 * 1_000_000_000 + d.subsec_nanos() as i64
}

#[cfg(test)]
mod tests {
    use super::*;

    fn set_row(slot: u64, invalid_sig: u32, invalid_data: u32, invalid_unknown: u32) -> SetRow {
        SetRow {
            provider: 0,
            slot,
            fec_set_index: 0,
            leader: None,
            first_ns: 0,
            decode_ns: None,
            data_complete_ns: None,
            num_data: None,
            num_coding: None,
            last_ns: 0,
            n_data: 0,
            n_code: 0,
            expected_total: None,
            missed: 0,
            invalid: invalid_sig + invalid_data + invalid_unknown,
            invalid_sig,
            invalid_data,
            invalid_unknown,
            duplicated: 0,
            sig_unverifiable: 0,
            is_valid: true,
            last_in_slot: false,
        }
    }

    #[test]
    fn window_stats_fold_min_max_and_the_invalid_split() {
        let mut s = WindowStats::default();
        assert_eq!(s.min_slot_or_zero(), 0, "an untouched window reports slot 0");

        s.observe_sets(&[set_row(1_010, 1, 0, 0), set_row(1_005, 0, 2, 0)]);
        s.observe_sets(&[set_row(1_020, 0, 0, 3)]);

        assert_eq!(s.min_slot, 1_005);
        assert_eq!(s.min_slot_or_zero(), 1_005);
        assert_eq!(s.max_slot, 1_020);
        assert_eq!(s.invalid_sig, 1);
        assert_eq!(s.invalid_data, 2);
        assert_eq!(s.invalid_unknown, 3);
        assert_eq!(s.rows_sets, 0, "row counts come back from the sink, not the fold");
    }

    #[test]
    fn window_stats_split_the_invalid_counts_by_provider() {
        let mut other = set_row(1_000, 0, 4, 0);
        other.provider = 2;
        let mut s = WindowStats::default();
        s.observe_sets(&[set_row(1_000, 1, 0, 0), other]);

        let counts = |p: &ProviderSets| (p.invalid_sig, p.invalid_data, p.invalid_unknown);
        assert_eq!(s.providers.iter().map(counts).collect::<Vec<_>>(), [(1, 0, 0), (0, 0, 0), (0, 4, 0)]);
    }

    #[test]
    fn window_stats_count_delivery_per_provider() {
        let mut a = set_row(1, 0, 0, 0);
        (a.n_data, a.n_code, a.missed, a.duplicated, a.decode_ns) = (30, 30, 4, 2, Some(5));
        let mut b = set_row(2, 0, 0, 0);
        (b.n_data, b.n_code, b.missed) = (10, 0, 54);
        let mut s = WindowStats::default();
        s.observe_sets(&[a, b]);

        let p = s.providers[0];
        assert_eq!((p.sets, p.decodable, p.received, p.missed, p.duplicated), (2, 1, 70, 58, 2));
        assert!((p.missed_pct().unwrap() - 100.0 * 58.0 / 128.0).abs() < 1e-9);
        assert_eq!(ProviderSets::default().missed_pct(), None);
    }

    #[test]
    fn window_stats_from_sets_counts_only_sets() {
        let s = WindowStats::from_sets(&[set_row(7, 0, 0, 0), set_row(9, 0, 0, 0)]);
        assert_eq!(s.rows_sets, 2);
        assert_eq!(s.rows_shreds, 0);
        assert_eq!(s.rows_txns, 0);
        assert_eq!(s.min_slot, 7);
        assert_eq!(s.max_slot, 9);
    }

    #[test]
    fn a_finished_zip_is_kept_and_takes_no_more_rows() {
        let dir = std::env::temp_dir().join(format!("shreds-audit-finish-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let mut cfg: Config =
            serde_yaml::from_str("providers:\n  - name: a\n    port: 20001\n").unwrap();
        cfg.validate().unwrap();
        cfg.output_dir = dir.display().to_string();
        let reg = Registry::build(&cfg);
        let mut sink = Sink::open(&cfg, ExportMode::Zip, &reg, false, false).unwrap();
        let rows = [set_row(1, 0, 0, 0)];

        assert_eq!(sink.write_sets(&reg, &rows).unwrap(), 1);
        sink.finish_zip(Manifest::default());
        assert_eq!(sink.write_sets(&reg, &rows).unwrap(), 0);

        let path = sink.close(Manifest::default()).unwrap().unwrap();
        assert!(path.is_file());
        let left = std::fs::read_dir(&dir).unwrap().count();
        let _ = std::fs::remove_dir_all(&dir);
        assert_eq!(left, 1, "only the zip stays behind");
    }
}
