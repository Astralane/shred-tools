use std::sync::atomic::Ordering;

use serde::Serialize;

use crate::{
    config::Config,
    deshred::ProviderDeshredStats,
    leader::LeaderSchedule,
    pinger::NetMon,
    registry::Registry,
    rx::RxStats,
    sigreg::{SourceKind, TxVersionCounts},
    telemetry::{ClockRow, Telemetry},
    verify::{ProviderVerifyStats, VerifyStats},
};

use super::{hostname, now_unix_ns, WindowStats};

pub const VERSION: &str = env!("CARGO_PKG_VERSION");
pub const GIT_COMMIT: &str = env!("GIT_COMMIT");
pub const SCHEMA_VERSION: u32 = 5;

#[derive(Serialize, Clone)]
pub struct Manifest {
    pub tool: &'static str,
    pub tool_version: &'static str,
    pub git_commit: &'static str,
    pub schema_version: u32,
    pub hostname: String,
    /// The operator's id for whoever ran this capture (`client_id` in the config).
    pub client_id: Option<String>,
    /// Latest kernel clock-discipline sample. Matching these timestamps against another
    /// host's is only as good as both clocks.
    pub clock: Option<ClockRow>,
    pub started_at_unix_ns: i64,
    pub ended_at_unix_ns: i64,
    pub clock_source: &'static str,
    pub timestamp_semantics: &'static str,
    pub providers: Vec<String>,
    pub rpc_url: String,
    pub leader_schedule_epoch: Option<u64>,
    pub min_slot: u64,
    pub max_slot: u64,
    pub rows_fec_sets: u64,
    pub rows_shreds: u64,
    pub rows_txns: u64,
    pub counters: Counters,
    pub provider_shreds: Vec<ProviderShreds>,
    pub provider_pings: Vec<ProviderPing>,
    /// Since start: the `(sender ip, local port)` pairs sending the most datagrams that matched
    /// no provider. A sender here is usually a provider IP missing from that provider's `ips`.
    pub unmatched_senders: Vec<crate::rx::UnmatchedSender>,
    pub leader_names: std::collections::HashMap<String, String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub txn_compare: Option<TxnCompareSummary>,
    pub notes: Vec<String>,
}

#[derive(Serialize, Clone, Default)]
pub struct TxnCompareSummary {
    pub distinct_signatures: u64,
    pub tx_versions: TxVersionCounts,
    pub contested: u64,
    pub sources: Vec<TxnSource>,
    pub onchain_slots_checked: u64,
    pub onchain_slots_unavailable: u64,
    pub onchain_rpc_errors: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub onchain_last_error: Option<String>,
    /// Indexed by provider id; reported under `provider_shreds` and `counters`.
    #[serde(skip)]
    pub deshred: Vec<ProviderDeshredStats>,
}

#[derive(Serialize, Clone)]
pub struct TxnSource {
    pub name: String,
    pub kind: SourceKind,
    pub seen: u64,
    /// Live-only: a point-in-time value, not a property of the capture.
    #[serde(skip)]
    pub latest_slot: Option<u64>,
    pub contested: u64,
    pub winrate: Option<f64>,
    pub behind_mean_us: Option<f64>,
    pub behind_p50_us: Option<f64>,
    pub behind_p90_us: Option<f64>,
    pub behind_p99_us: Option<f64>,

    pub onchain_slots_checked: u64,
    pub onchain_slots_absent: u64,
    pub onchain_txns: u64,
    pub onchain_missed: u64,
    pub onchain_corrupted: u64,
    pub onchain_duplicated: u64,
    pub onchain_bad: u64,
    pub onchain_bad_pct: Option<f64>,
}

#[derive(Serialize, Clone)]
pub struct ProviderShreds {
    pub provider: String,
    #[serde(flatten)]
    pub verify: ProviderVerifyStats,
    pub invalid_sig: u64,
    pub invalid_data: u64,
    pub invalid_unknown: u64,
    /// FEC sets this provider sent at least one shred of in the window.
    pub fec_sets: u64,
    /// Of those, sets that reached `num_data` distinct valid shreds.
    pub fec_sets_decodable: u64,
    pub shreds_missed: u64,
    pub shreds_duplicated: u64,
    /// Missed shreds as a share of every shred owed in those sets. Includes this host's own
    /// drops (`udp_channel_full`, `udp_kernel_dropped`): read it together with them.
    pub missed_pct: Option<f64>,
    /// Absent when no reconstruction ran (no `grpc_sources`).
    #[serde(flatten, skip_serializing_if = "Option::is_none")]
    pub deshred: Option<ProviderDeshredStats>,
}

#[derive(Serialize, Clone)]
pub struct ProviderPing {
    pub provider: String,
    pub ip: String,
    pub kind: SourceKind,
    pub source: &'static str,
    /// How the latest round measured this IP: `echo` (UDP echo, RTT and clock offset),
    /// `icmp` (echo unanswered, ping only: RTT, no offset) or `none` (neither answered).
    /// `null` before the first round.
    pub method: Option<&'static str>,
    pub echo_target: Option<String>,
    pub rtt_ms: Option<f64>,
    /// Remote clock minus this host's, from the lowest-RTT echo probe of the round.
    pub offset_ns: Option<i64>,
    pub checked_at_unix_ns: Option<i64>,
}

#[derive(Serialize, Clone, Default)]
pub struct Counters {
    pub udp_received: u64,
    pub udp_unmatched: u64,
    pub udp_no_timestamp: u64,
    pub udp_channel_full: u64,
    pub udp_kernel_dropped: u64,
    pub udp_truncated: u64,
    pub shreds_parsed: u64,
    pub shreds_malformed: u64,
    pub shreds_unsupported_variant: u64,
    pub non_shred_pings: u64,
    pub shreds_wrong_version: u64,
    pub shreds_no_merkle_root: u64,
    pub shreds_no_leader: u64,
    pub shreds_sig_bad: u64,
    pub shreds_proof_stripped: u64,
    pub invalid_sig: u64,
    pub invalid_data: u64,
    pub invalid_unknown: u64,
    pub ed25519_verifies: u64,
    pub sig_cache_hits: u64,
    pub batch_fallbacks: u64,
    pub shreds_after_window: u64,
    pub txs_vote: u64,
    pub txs_legacy: u64,
    pub txs_v0: u64,
    pub txs_v1: u64,
    pub deshred_fed: u64,
    pub deshred_dropped: u64,
    pub deshred_parse_errors: u64,
    pub deshred_recovery_errors: u64,
    pub deshred_decode_errors: u64,
    pub deshred_data_sets: u64,
    pub ch_batches_dropped: u64,
    pub ch_batches_failed: u64,
    pub ch_rows_lost: u64,
}

impl Counters {
    pub fn snapshot(
        rx: &RxStats,
        v: &VerifyStats,
        stats: &WindowStats,
        shreds_after_window: u64,
        txn: Option<&TxnCompareSummary>,
    ) -> Self {
        let versions = txn.map(|t| t.tx_versions).unwrap_or_default();
        let deshred = deshred_total(txn);
        Self {
            udp_received: rx.received.load(Ordering::Relaxed),
            udp_unmatched: rx.unmatched.load(Ordering::Relaxed),
            udp_no_timestamp: rx.no_timestamp.load(Ordering::Relaxed),
            udp_channel_full: rx.channel_full.load(Ordering::Relaxed),
            udp_kernel_dropped: rx.kernel_dropped.load(Ordering::Relaxed),
            udp_truncated: rx.truncated.load(Ordering::Relaxed),
            shreds_parsed: v.parsed,
            shreds_malformed: v.malformed,
            shreds_unsupported_variant: v.unsupported_variant,
            non_shred_pings: v.non_shred_ping,
            shreds_wrong_version: v.wrong_version,
            shreds_no_merkle_root: v.no_merkle_root,
            shreds_no_leader: v.no_leader,
            shreds_sig_bad: v.sig_bad,
            shreds_proof_stripped: v.proof_stripped,
            invalid_sig: stats.invalid_sig,
            invalid_data: stats.invalid_data,
            invalid_unknown: stats.invalid_unknown,
            ed25519_verifies: v.ed25519_verifies,
            sig_cache_hits: v.sig_cache_hits,
            batch_fallbacks: v.batch_fallbacks,
            shreds_after_window,
            txs_vote: versions.vote,
            txs_legacy: versions.legacy,
            txs_v0: versions.v0,
            txs_v1: versions.v1,
            deshred_fed: deshred.deshred_fed,
            deshred_dropped: deshred.deshred_dropped,
            deshred_parse_errors: deshred.deshred_parse_errors,
            deshred_recovery_errors: deshred.deshred_recovery_errors,
            deshred_decode_errors: deshred.deshred_decode_errors,
            deshred_data_sets: deshred.deshred_data_sets,
            ch_batches_dropped: super::ch::BATCHES_DROPPED.load(Ordering::Relaxed),
            ch_batches_failed: super::ch::BATCHES_FAILED.load(Ordering::Relaxed),
            ch_rows_lost: super::ch::ROWS_LOST.load(Ordering::Relaxed),
        }
    }
}

fn deshred_total(txn: Option<&TxnCompareSummary>) -> ProviderDeshredStats {
    let mut total = ProviderDeshredStats::default();
    for d in txn.map(|t| t.deshred.as_slice()).unwrap_or_default() {
        total.deshred_fed += d.deshred_fed;
        total.deshred_dropped += d.deshred_dropped;
        total.deshred_parse_errors += d.deshred_parse_errors;
        total.deshred_recovery_errors += d.deshred_recovery_errors;
        total.deshred_decode_errors += d.deshred_decode_errors;
        total.deshred_data_sets += d.deshred_data_sets;
    }
    total
}

/// Shred-provider IPs whose latest round had no echo reply, so no clock offset for them.
fn latency_notes(pings: &[ProviderPing]) -> Vec<String> {
    let mut icmp = Vec::new();
    let mut none = Vec::new();
    for p in pings.iter().filter(|p| p.kind == SourceKind::Shred) {
        let who = format!("{} ({})", p.provider, p.ip);
        match p.method {
            Some("icmp") => icmp.push(who),
            Some("none") => none.push(who),
            _ => {}
        }
    }
    let mut notes = Vec::new();
    if !icmp.is_empty() {
        notes.push(format!(
            "no UDP echo reply from {}; their latency is ICMP ping RTT only, with no clock offset, \
             so their timestamps cannot be lined up against the provider's own records",
            icmp.join(", ")
        ));
    }
    if !none.is_empty() {
        notes.push(format!(
            "neither UDP echo nor ICMP ping answered from {}; no latency or clock offset for them",
            none.join(", ")
        ));
    }
    notes
}

#[allow(clippy::too_many_arguments)]
pub fn build_manifest(
    stats: &WindowStats,
    cfg: &Config,
    registry: &Registry,
    netmon: &NetMon,
    schedule: &LeaderSchedule,
    rx_stats: &RxStats,
    vstats: &VerifyStats,
    txn: Option<&TxnCompareSummary>,
    shreds_after_window: u64,
    started_at: i64,
    telemetry: &Telemetry,
) -> Manifest {
    let counters = Counters::snapshot(rx_stats, vstats, stats, shreds_after_window, txn);
    let mut notes = Vec::new();
    let no_ts = counters.udp_no_timestamp;
    if no_ts > 0 {
        notes.push(format!(
            "{no_ts} datagrams arrived with no SCM_TIMESTAMPNS control message and were discarded; \
             timings in this archive are from the remainder only"
        ));
    }
    let full = counters.udp_channel_full;
    if full > 0 {
        notes.push(format!(
            "{full} packets were dropped because the verify queue was full; \
             this machine could not keep up and coverage is incomplete"
        ));
    }
    let kernel_dropped = counters.udp_kernel_dropped;
    if kernel_dropped > 0 {
        notes.push(format!(
            "{kernel_dropped} datagrams were dropped by the KERNEL from this host's socket queue \
             (SO_RXQ_OVFL) — they never reached the tool. This is OUR loss, not a provider's: the \
             shreds in them are absent from the data and inflate `missed` for whichever provider \
             sent them. Do not read that as provider packet loss. Raise net.core.rmem_max and/or \
             reduce load on this host, then re-capture"
        ));
    }
    let truncated = counters.udp_truncated;
    if truncated > 0 {
        notes.push(format!(
            "{truncated} datagrams were larger than any Solana shred and were truncated by the \
             kernel; they were discarded rather than parsed. A provider sending these is probably \
             not sending one raw shred per datagram (batching, or an encapsulating header), and \
             none of its traffic of that shape is represented here"
        ));
    }
    if vstats.unsupported_variant > 0 {
        notes.push(format!(
            "{} shreds used a shred variant this build cannot parse (legacy, or newer than this \
             binary). They are counted here and excluded from every verdict — they are NOT counted \
             as invalid. If this number is large, this tool is out of date, not your provider",
            vstats.unsupported_variant
        ));
    }
    let unmatched = counters.udp_unmatched;
    if unmatched > 0 {
        notes.push(format!(
            "{unmatched} datagrams matched no provider rule and were ignored. Top senders since \
             start (sender -> local port: packets): {}. Add a sender to the matching provider's \
             `ips` if it is theirs; full list in `unmatched_senders`",
            rx_stats
                .top_unmatched(5)
                .iter()
                .map(|u| format!("{} -> {}: {}", u.src_ip, u.dst_port, u.packets))
                .collect::<Vec<_>>()
                .join(", ")
        ));
    }
    notes.extend(netmon.mixed_senders(cfg, registry));
    if shreds_after_window > 0 {
        notes.push(format!(
            "{shreds_after_window} shreds arrived for FEC sets that had already been finalized \
             (their slot was past the {}-slot window) and were dropped — they could not be added \
             to a set already written out. A large count means the window is too short for a slow \
             or reordering provider, or that a provider is lagging; its late deliveries are absent \
             here and inflate its `missed`. Do not read that as the provider sending nothing",
            cfg.fec_max_wait_slots
        ));
    }
    if stats.invalid_data > 0 {
        notes.push(format!(
            "{} shreds carried block data that differs from the leader-signed copy of the same \
             shred. This is NOT a broken merkle proof over genuine data — the content itself is \
             not what the leader signed. Treat it as a substitution until proven otherwise",
            stats.invalid_data
        ));
    }
    if stats.invalid_sig > 0 {
        notes.push(format!(
            "{} shreds failed verification but carry the leader's genuine block data — their \
             merkle proof does not reconstruct the signed root. The data is authentic; the proof \
             of it is not, so the shred cannot be authenticated and agave will reject it",
            stats.invalid_sig
        ));
    }
    if stats.invalid_unknown > 0 {
        notes.push(format!(
            "{} shreds failed verification and no provider delivered a leader-authenticated copy \
             of the same shred, so they could not be classified as bad-signature or bad-data. \
             They are counted only under `invalid_unknown`, never folded into either",
            stats.invalid_unknown
        ));
    }
    if vstats.no_leader > 0 {
        notes.push(format!(
            "{} shreds had no known leader (schedule gap) and were counted as unverifiable, \
             not as invalid",
            vstats.no_leader
        ));
    }
    if let Some(t) = txn {
        notes.extend(deshred_notes(registry, t));
        notes.extend(onchain_notes(cfg, t));
    }
    notes.extend(latency_notes(&netmon.provider_pings(cfg, registry)));
    let ch_lost = counters.ch_rows_lost;
    if ch_lost > 0 {
        notes.push(format!(
            "{ch_lost} rows never reached ClickHouse ({} insert batches dropped because the writer \
             fell behind, {} failed after retries). Those holes are in the ClickHouse tables only \
             — the shreds did arrive; the `counters` table says when",
            counters.ch_batches_dropped, counters.ch_batches_failed
        ));
    }
    let clock = telemetry.latest_clock();
    match clock {
        Some(c) if !c.synced => notes.push(
            "the kernel reports this host's clock as NOT synchronized (STA_UNSYNC). Differences \
             between providers on this host are still exact, but these timestamps cannot be \
             compared with any other machine's. Run chrony (or ptp4l + phc2sys) and re-capture"
                .to_string(),
        ),
        Some(c) if c.esterror_us > 1_000 => notes.push(format!(
            "the kernel estimates this host's clock error at {} µs; comparisons with another \
             machine's timestamps are no better than that",
            c.esterror_us
        )),
        _ => {}
    }
    if stats.rows_txns > 0 {
        notes.push(
            "transactions.parquet carries `server_created_at_ns`, the only timestamp in this \
             archive taken off another machine's clock. Everything else here is one host's \
             CLOCK_REALTIME, where a difference is an exact subtraction; a difference against \
             this column also contains the sending server's clock offset, which no part of this \
             tool measures or corrects. Treat it as the source's own claim about when it had the \
             transaction, not as a measured network latency"
                .to_string(),
        );
    }

    Manifest {
        tool: "shred-audit",
        tool_version: VERSION,
        git_commit: GIT_COMMIT,
        schema_version: SCHEMA_VERSION,
        hostname: hostname(),
        client_id: cfg.client_id.clone(),
        clock,
        started_at_unix_ns: started_at,
        ended_at_unix_ns: now_unix_ns(),
        clock_source: "SO_TIMESTAMPNS (kernel, CLOCK_REALTIME, stamped at driver handoff)",
        timestamp_semantics: "absolute unix nanoseconds; provider deltas are exact subtractions \
                              on a single host clock, no baseline provider involved",
        providers: registry.names().to_vec(),
        rpc_url: cfg.rpc_endpoint().map(|r| r.label()).unwrap_or_default(),
        leader_schedule_epoch: schedule.epoch(),
        min_slot: stats.min_slot_or_zero(),
        max_slot: stats.max_slot,
        rows_fec_sets: stats.rows_sets,
        rows_shreds: stats.rows_shreds,
        rows_txns: stats.rows_txns,
        provider_shreds: provider_shreds(registry, vstats, stats, txn),
        provider_pings: netmon.provider_pings(cfg, registry),
        unmatched_senders: rx_stats.top_unmatched(20),
        leader_names: schedule.leader_names(),
        txn_compare: txn.cloned(),
        counters,
        notes,
    }
}

fn provider_shreds(
    registry: &Registry,
    vstats: &VerifyStats,
    stats: &WindowStats,
    txn: Option<&TxnCompareSummary>,
) -> Vec<ProviderShreds> {
    registry
        .names()
        .iter()
        .enumerate()
        .map(|(id, name)| {
            let invalid = stats.providers.get(id).copied().unwrap_or_default();
            ProviderShreds {
                provider: name.clone(),
                verify: vstats.providers.get(id).copied().unwrap_or_default(),
                invalid_sig: invalid.invalid_sig,
                invalid_data: invalid.invalid_data,
                invalid_unknown: invalid.invalid_unknown,
                fec_sets: invalid.sets,
                fec_sets_decodable: invalid.decodable,
                shreds_missed: invalid.missed,
                shreds_duplicated: invalid.duplicated,
                missed_pct: invalid.missed_pct(),
                deshred: txn.map(|t| t.deshred.get(id).copied().unwrap_or_default()),
            }
        })
        .collect()
}

fn deshred_notes(registry: &Registry, txn: &TxnCompareSummary) -> Vec<String> {
    let mut notes = Vec::new();
    let dropped: u64 = txn.deshred.iter().map(|d| d.deshred_dropped).sum();
    if dropped > 0 {
        notes.push(format!(
            "{dropped} authenticated shreds were dropped before reconstruction because the deshred \
             queue was full (`deshred_dropped`). This is OUR loss, not a provider's: the \
             transactions in them are missing from the shred sources' `seen`, winrate and onchain \
             `onchain_missed`. This host could not keep up with reconstruction"
        ));
    }
    for (name, d) in registry.names().iter().zip(&txn.deshred) {
        if d.errors() == 0 {
            continue;
        }
        notes.push(format!(
            "provider `{name}`: {} shreds that passed signature verification failed real \
             reconstruction — {} would not parse, {} Reed-Solomon recoveries failed, {} complete \
             data sets would not decode into entries (out of {} fed, {} data sets decoded). Every one \
             carried a valid leader signature, so this is not tampering in transit: the usual \
             cause is a leader that signed two versions of a slot (a duplicate block) and the \
             provider relaying shreds from both, then a malformed block, then this build's agave \
             version lagging the cluster",
            d.errors(),
            d.deshred_parse_errors,
            d.deshred_recovery_errors,
            d.deshred_decode_errors,
            d.deshred_fed,
            d.deshred_data_sets,
        ));
    }
    notes
}

fn onchain_notes(cfg: &Config, txn: &TxnCompareSummary) -> Vec<String> {
    let mut notes = Vec::new();
    if !cfg.onchain_verify {
        notes.push(
            "the onchain transaction audit was disabled (`onchain_verify: false`), so nothing here \
             checks that the transactions each source delivered are the ones the cluster actually \
             produced. Every `onchain_*` field is zero because the check did not run — not because \
             the sources were clean"
                .to_string(),
        );
        return notes;
    }
    if cfg.onchain_rpc_endpoint().is_ok_and(|rpc| rpc.omits_votes()) {
        notes.push(
            "the onchain audit's RPC leaves vote transactions out of getBlock, so votes are \
             excluded on both sides: every `onchain_*` count covers non-vote transactions only"
                .to_string(),
        );
    }
    if txn.onchain_slots_checked == 0 {
        notes.push(format!(
            "the onchain transaction audit ran but compared no slot ({} rpc errors, {} slots the \
             cluster produced no block for). Every `onchain_*` field is zero because nothing was \
             checked. Last error: {}",
            txn.onchain_rpc_errors,
            txn.onchain_slots_unavailable,
            txn.onchain_last_error.as_deref().unwrap_or("none"),
        ));
        return notes;
    }
    notes.push(format!(
        "the onchain transaction audit compared {} sampled slots (one every {}s, taken {} slots \
         behind the tip) against getBlock on {}. `onchain_missed` / `onchain_corrupted` / \
         `onchain_duplicated` are counts over those slots only — compare sources on \
         `onchain_bad_pct`, not on the raw counts",
        txn.onchain_slots_checked,
        cfg.onchain_sample_secs,
        cfg.onchain_lag_slots,
        cfg.onchain_rpc_endpoint()
            .map(|r| r.label())
            .unwrap_or_default(),
    ));
    if txn.onchain_rpc_errors > 0 {
        notes.push(format!(
            "{} getBlock calls failed during the audit, so fewer slots were sampled than the \
             capture length suggests. The rates are still over the slots that did land, but a \
             rate-limited endpoint biases WHICH slots those were — give `onchain_rpc_url` its own \
             node if this is large. Last error: {}",
            txn.onchain_rpc_errors,
            txn.onchain_last_error.as_deref().unwrap_or("unknown"),
        ));
    }
    for s in &txn.sources {
        if s.onchain_slots_absent > 0 && s.onchain_slots_checked == 0 {
            notes.push(format!(
                "source `{}` delivered nothing for any of the {} sampled slots and was never \
                 scored against the chain. A feed subscribed at a commitment that lags past the \
                 {}-slot sampling window looks exactly like this — it is not a finding about the \
                 source's data",
                s.name, s.onchain_slots_absent, cfg.onchain_lag_slots,
            ));
        }
    }
    if let Some(worst) = txn
        .sources
        .iter()
        .filter(|s| s.onchain_corrupted > 0)
        .max_by_key(|s| s.onchain_corrupted)
    {
        let why = match worst.kind {
            SourceKind::GrpcDeshred => {
                "this is a pre-execution deshred feed: it reports transactions before execution, \
                 so one that never landed is expected here and is not fabrication"
            }
            SourceKind::Shred => {
                "this is the local shred reconstruction, which is also pre-execution — a \
                 transaction from a fork that lost looks exactly like this"
            }
            SourceKind::Grpc => {
                "this is a post-execution subscription, where the benign explanation is a \
                 `processed` commitment delivering from a fork that lost; at `confirmed` or \
                 `finalized` it deserves a closer look"
            }
        };
        notes.push(format!(
            "source `{}` (kind `{}`) delivered {} of {} transactions the sampled blocks do not \
             contain — {}. Read it next to `onchain_missed` before treating it as fabrication",
            worst.name,
            worst.kind.label(),
            worst.onchain_corrupted,
            worst.onchain_txns,
            why,
        ));
    }
    notes
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ping(provider: &str, kind: SourceKind, method: Option<&'static str>) -> ProviderPing {
        ProviderPing {
            provider: provider.into(),
            ip: "10.0.0.1".into(),
            kind,
            source: "configured",
            method,
            echo_target: None,
            rtt_ms: None,
            offset_ns: None,
            checked_at_unix_ns: None,
        }
    }

    #[test]
    fn shred_providers_without_echo_are_called_out() {
        let notes = latency_notes(&[
            ping("hub", SourceKind::Shred, Some("echo")),
            ping("other", SourceKind::Shred, Some("icmp")),
            ping("dark", SourceKind::Shred, Some("none")),
            ping("feed", SourceKind::Grpc, Some("icmp")),
            ping("new", SourceKind::Shred, None),
        ]);
        assert_eq!(notes.len(), 2);
        assert!(notes[0].contains("other (10.0.0.1)") && notes[0].contains("ICMP"), "{}", notes[0]);
        assert!(!notes[0].contains("feed") && !notes[0].contains("hub"));
        assert!(notes[1].contains("dark (10.0.0.1)"), "{}", notes[1]);
    }
}
