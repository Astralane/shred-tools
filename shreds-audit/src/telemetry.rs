//! Side measurements that are not shreds: decoded data sets, pings, UDP echo probes and the
//! host clock's discipline state. Producer threads push rows here; the main loop drains them
//! into the sinks.

use std::{
    net::{Ipv4Addr, SocketAddrV4},
    sync::Mutex,
};

use serde::Serialize;

use crate::registry::ProviderId;

/// One data set (a run of entries ending in DATA_COMPLETE) rebuilt from one provider's shreds.
#[derive(Clone, Copy)]
pub struct DataSetRow {
    pub provider: ProviderId,
    pub slot: u64,
    pub start_index: u32,
    pub end_index: u32,
    pub n_txs: u32,
    pub n_votes: u32,
    /// Kernel rx time of the shred whose arrival completed the set.
    pub complete_rx_ns: i64,
    /// CLOCK_REALTIME once the set was deserialized into entries.
    pub decoded_ns: i64,
    /// CPU time of the insert that completed the set: parse, any Reed-Solomon recovery, deshred
    /// and entry deserialization.
    pub decode_cpu_ns: i64,
    /// The insert that completed the set ran a Reed-Solomon recovery.
    pub recovered: bool,
}

#[derive(Clone, Serialize)]
pub struct PingRow {
    pub kind: &'static str,
    pub ts_ns: i64,
    /// Why ICMP was used: `echo_unanswered` (no reply on the echo port this round) or
    /// `echo_off` (`echo_port: 0`).
    pub reason: &'static str,
    pub providers: Vec<String>,
    pub ip: Ipv4Addr,
    pub sent: u32,
    pub received: u32,
    pub rtt_min_ms: Option<f64>,
    pub rtt_avg_ms: Option<f64>,
    pub rtt_max_ms: Option<f64>,
}

/// One UDP echo probe to a shreds-hub `probe_echo` responder. With the hub's timestamps the
/// pair gives an NTP-style clock offset, so hub and client timestamps can be compared.
#[derive(Clone, Serialize)]
pub struct EchoRow {
    pub kind: &'static str,
    pub provider: String,
    pub target: SocketAddrV4,
    pub seq: u64,
    pub client_tx_ns: i64,
    /// Kernel rx stamp of the reply; `None` = lost (no reply within the timeout).
    pub client_rx_ns: Option<i64>,
    pub hub_rx_ns: Option<i64>,
    pub hub_tx_ns: Option<i64>,
    /// Network round trip with the hub's own turnaround removed.
    pub rtt_ns: Option<i64>,
    /// Hub clock minus this host's clock, assuming a symmetric path.
    pub offset_ns: Option<i64>,
}

impl EchoRow {
    pub fn derive(&mut self) {
        let (Some(rx), Some(hrx), Some(htx)) = (self.client_rx_ns, self.hub_rx_ns, self.hub_tx_ns) else {
            return;
        };
        self.rtt_ns = Some((rx - self.client_tx_ns) - (htx - hrx));
        self.offset_ns = Some(((hrx - self.client_tx_ns) + (htx - rx)) / 2);
    }
}

#[derive(Clone, Copy, Serialize)]
pub struct ClockRow {
    pub kind: &'static str,
    pub ts_ns: i64,
    /// The kernel considers the clock disciplined (STA_UNSYNC clear).
    pub synced: bool,
    pub offset_ns: i64,
    pub esterror_us: i64,
    pub maxerror_us: i64,
    pub status: i32,
}

#[derive(Default)]
pub struct Telemetry {
    data_sets: Mutex<Vec<DataSetRow>>,
    pings: Mutex<Vec<PingRow>>,
    echo: Mutex<Vec<EchoRow>>,
    clock: Mutex<Vec<ClockRow>>,
    latest_clock: Mutex<Option<ClockRow>>,
}

#[derive(Default)]
pub struct TelemetryBatch {
    pub data_sets: Vec<DataSetRow>,
    pub pings: Vec<PingRow>,
    pub echo: Vec<EchoRow>,
    pub clock: Vec<ClockRow>,
}

impl TelemetryBatch {
    pub fn is_empty(&self) -> bool {
        self.data_sets.is_empty() && self.pings.is_empty() && self.echo.is_empty() && self.clock.is_empty()
    }
}

impl Telemetry {
    pub fn push_data_sets(&self, rows: impl IntoIterator<Item = DataSetRow>) {
        self.data_sets.lock().unwrap().extend(rows);
    }

    pub fn push_ping(&self, row: PingRow) {
        self.pings.lock().unwrap().push(row);
    }

    pub fn push_echo(&self, row: EchoRow) {
        self.echo.lock().unwrap().push(row);
    }

    pub fn push_clock(&self, row: ClockRow) {
        *self.latest_clock.lock().unwrap() = Some(row);
        self.clock.lock().unwrap().push(row);
    }

    pub fn latest_clock(&self) -> Option<ClockRow> {
        *self.latest_clock.lock().unwrap()
    }

    pub fn drain(&self) -> TelemetryBatch {
        TelemetryBatch {
            data_sets: std::mem::take(&mut *self.data_sets.lock().unwrap()),
            pings: std::mem::take(&mut *self.pings.lock().unwrap()),
            echo: std::mem::take(&mut *self.echo.lock().unwrap()),
            clock: std::mem::take(&mut *self.clock.lock().unwrap()),
        }
    }
}

/// Reads the kernel's clock-discipline state (what chrony / ntpd / ptp4l steer) without
/// changing it.
pub fn sample_clock(ts_ns: i64) -> Option<ClockRow> {
    let mut tx: libc::timex = unsafe { std::mem::zeroed() };
    let state = unsafe { libc::adjtimex(&mut tx) };
    if state < 0 {
        return None;
    }
    let nano = tx.status & libc::STA_NANO != 0;
    Some(ClockRow {
        kind: "clock",
        ts_ns,
        synced: tx.status & libc::STA_UNSYNC == 0 && state != libc::TIME_ERROR,
        offset_ns: if nano { tx.offset } else { tx.offset * 1_000 },
        esterror_us: tx.esterror,
        maxerror_us: tx.maxerror,
        status: tx.status,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn echo_derives_rtt_without_hub_turnaround_and_symmetric_offset() {
        let mut r = EchoRow {
            kind: "echo",
            provider: "hub".into(),
            target: "10.0.0.1:20010".parse().unwrap(),
            seq: 1,
            client_tx_ns: 1_000,
            client_rx_ns: Some(1_300),
            hub_rx_ns: Some(10_100),
            hub_tx_ns: Some(10_200),
            rtt_ns: None,
            offset_ns: None,
        };
        r.derive();
        assert_eq!(r.rtt_ns, Some(200), "300 total minus 100 spent inside the hub");
        assert_eq!(r.offset_ns, Some(9_000), "the hub clock runs 9 µs ahead");
    }

    #[test]
    fn a_lost_probe_derives_nothing() {
        let mut r = EchoRow {
            kind: "echo",
            provider: "hub".into(),
            target: "10.0.0.1:20010".parse().unwrap(),
            seq: 1,
            client_tx_ns: 1_000,
            client_rx_ns: None,
            hub_rx_ns: None,
            hub_tx_ns: None,
            rtt_ns: None,
            offset_ns: None,
        };
        r.derive();
        assert_eq!((r.rtt_ns, r.offset_ns), (None, None));
    }

    #[test]
    fn the_clock_can_be_read_unprivileged() {
        assert!(sample_clock(1).is_some());
    }
}
