//! Measures the path to every provider IP: UDP echo against shreds-hub's responder, ICMP ping
//! when echo goes unanswered. The only place this otherwise passive tool transmits.

use std::net::{IpAddr, Ipv4Addr, SocketAddrV4, ToSocketAddrs};
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ahash::{AHashMap, AHashSet};

use crate::config::Config;
use crate::out::{now_unix_ns, ProviderPing};
use crate::registry::{ProviderId, Registry};
use crate::sigreg::SourceKind;
use crate::telemetry::{sample_clock, PingRow, Telemetry};

#[derive(Clone, Copy)]
struct PingSample {
    method: &'static str,
    echo_target: Option<SocketAddrV4>,
    rtt_ms: Option<f64>,
    offset_ns: Option<i64>,
    checked_at_ns: i64,
}

/// Source IPs seen per provider (written by rx threads) and the latest RTT per IP.
#[derive(Default)]
pub struct NetMon {
    observed: Mutex<AHashMap<ProviderId, AHashSet<Ipv4Addr>>>,
    pings: Mutex<AHashMap<Ipv4Addr, PingSample>>,
}

impl NetMon {
    pub fn observe(&self, provider: ProviderId, ip: Ipv4Addr) {
        self.observed
            .lock()
            .unwrap()
            .entry(provider)
            .or_default()
            .insert(ip);
    }

    pub fn provider_pings(&self, cfg: &Config, registry: &Registry) -> Vec<ProviderPing> {
        let observed = self.observed.lock().unwrap().clone();
        let pings = self.pings.lock().unwrap();
        let row = |provider: String, ip: String, kind, source, pinged: Ipv4Addr| {
            let sample = pings.get(&pinged);
            ProviderPing {
                provider,
                ip,
                kind,
                source,
                method: sample.map(|s| s.method),
                echo_target: sample.and_then(|s| s.echo_target).map(|t| t.to_string()),
                rtt_ms: sample.and_then(|s| s.rtt_ms),
                offset_ns: sample.and_then(|s| s.offset_ns),
                checked_at_unix_ns: sample.map(|s| s.checked_at_ns),
            }
        };

        let mut out = Vec::new();
        // ProviderId is the index into cfg.providers.
        for (id, p) in cfg.providers.iter().enumerate() {
            let id = id as ProviderId;
            let mut ips: AHashMap<Ipv4Addr, &'static str> =
                p.ips.iter().map(|ip| (*ip, "configured")).collect();
            for ip in observed.get(&id).into_iter().flatten() {
                ips.entry(*ip).or_insert("observed");
            }
            let mut ips: Vec<_> = ips.into_iter().collect();
            ips.sort_by_key(|(ip, _)| u32::from(*ip));
            for (ip, source) in ips {
                let name = registry.name(id).to_string();
                out.push(row(name, ip.to_string(), SourceKind::Shred, source, ip));
            }
        }
        for g in &cfg.grpc_sources {
            if let Some((host, ip)) = grpc_target(&g.url) {
                out.push(row(g.name.clone(), host, SourceKind::from(g.mode), "configured", ip));
            }
        }
        out
    }

    pub fn mixed_senders(&self, cfg: &Config, registry: &Registry) -> Vec<String> {
        let observed = self.observed.lock().unwrap();
        let mut out = Vec::new();
        for (id, p) in cfg.providers.iter().enumerate() {
            let Some(ips) = observed.get(&(id as ProviderId)) else { continue };
            if !p.ips.is_empty() || ips.len() < 2 {
                continue;
            }
            let mut ips: Vec<_> = ips.iter().copied().collect();
            ips.sort_by_key(|ip| u32::from(*ip));
            let ips: Vec<String> = ips.iter().map(Ipv4Addr::to_string).collect();
            out.push(format!(
                "provider `{}` (port {}) receives shreds from {} source IPs ({}); its numbers mix all of \
                 them and it wins whenever any of them is first. Add `ips:` to the provider to \
                 keep only its own sender, and list the others as providers of their own",
                registry.name(id as ProviderId),
                p.port,
                ips.len(),
                ips.join(", ")
            ));
        }
        out
    }

    fn targets(&self, cfg: &Config) -> AHashSet<Ipv4Addr> {
        let mut targets: AHashSet<Ipv4Addr> =
            cfg.providers.iter().flat_map(|p| p.ips.iter().copied()).collect();
        targets.extend(cfg.providers.iter().filter_map(|p| p.echo.map(|e| *e.ip())));
        targets.extend(self.observed.lock().unwrap().values().flatten().copied());
        for g in &cfg.grpc_sources {
            targets.extend(grpc_target(&g.url).map(|(_, ip)| ip));
        }
        targets
    }
}

/// Returns the url's host (for display) and the IPv4 it resolves to.
fn grpc_target(url: &str) -> Option<(String, Ipv4Addr)> {
    let rest = url.split("://").last().unwrap_or(url);
    let authority = rest.split(['/', '?']).next().unwrap_or(rest);
    let host = match authority.rsplit_once(':') {
        Some((h, port)) if !h.is_empty() && port.chars().all(|c| c.is_ascii_digit()) => h,
        _ => authority,
    }
    .trim();
    if host.is_empty() {
        return None;
    }
    if let Ok(ip) = host.parse::<Ipv4Addr>() {
        return Some((host.to_string(), ip));
    }
    let ip = (host, 0u16).to_socket_addrs().ok()?.find_map(|sa| match sa.ip() {
        IpAddr::V4(v4) => Some(v4),
        IpAddr::V6(_) => None,
    })?;
    Some((host.to_string(), ip))
}

#[derive(Clone, Copy, Debug, PartialEq)]
struct PingStats {
    sent: u32,
    received: u32,
    min: Option<f64>,
    avg: Option<f64>,
    max: Option<f64>,
}

const PING_COUNT: u32 = 3;

/// Shells out to the system `ping` so no raw-socket privileges are needed.
fn ping_once(ip: Ipv4Addr) -> PingStats {
    let out = Command::new("ping")
        .args(["-n", "-c", &PING_COUNT.to_string(), "-W", "1", &ip.to_string()])
        .output();
    match out {
        Ok(out) => parse_ping(&String::from_utf8_lossy(&out.stdout)),
        Err(_) => PingStats { sent: 0, received: 0, min: None, avg: None, max: None },
    }
}

/// Parses `N packets transmitted, M received` and `rtt min/avg/max/mdev = a/b/c/d ms`
/// (iputils) or `round-trip min/avg/max = ...` (busybox / BSD).
fn parse_ping(text: &str) -> PingStats {
    let mut stats = PingStats { sent: 0, received: 0, min: None, avg: None, max: None };
    for line in text.lines() {
        if line.contains("transmitted") {
            let nums: Vec<u32> = line
                .split(',')
                .filter_map(|part| part.split_whitespace().next()?.parse().ok())
                .collect();
            if let [sent, received, ..] = nums[..] {
                stats.sent = sent;
                stats.received = received;
            }
        }
        if line.contains("min/avg/max") {
            let Some(group) = line.split('=').nth(1).and_then(|g| g.split_whitespace().next()) else {
                continue;
            };
            let v: Vec<f64> = group.split('/').filter_map(|x| x.parse().ok()).collect();
            if v.len() >= 3 {
                (stats.min, stats.avg, stats.max) = (Some(v[0]), Some(v[1]), Some(v[2]));
            }
        }
    }
    stats
}

#[cfg(test)]
fn parse_avg_rtt(text: &str) -> Option<f64> {
    parse_ping(text).avg
}

/// Names of every provider an IP belongs to: configured, observed, or a gRPC host.
fn names_for(ip: Ipv4Addr, cfg: &Config, netmon: &NetMon) -> Vec<String> {
    let observed = netmon.observed.lock().unwrap();
    let mut names: Vec<String> = cfg
        .providers
        .iter()
        .enumerate()
        .filter(|(id, p)| {
            p.ips.contains(&ip)
                || observed.get(&(*id as ProviderId)).is_some_and(|s| s.contains(&ip))
        })
        .map(|(_, p)| p.name.clone())
        .collect();
    for g in &cfg.grpc_sources {
        if grpc_target(&g.url).is_some_and(|(_, t)| t == ip) {
            names.push(g.name.clone());
        }
    }
    names
}

/// Where to send echo probes for `ip`: a provider's explicit `echo` when the IP is one of its
/// senders (or the echo host itself), else `ip:echo_port`. `None` when echo is off.
fn echo_target(ip: Ipv4Addr, cfg: &Config, netmon: &NetMon) -> Option<SocketAddrV4> {
    let observed = netmon.observed.lock().unwrap();
    let explicit = cfg.providers.iter().enumerate().find_map(|(id, p)| {
        let e = p.echo?;
        let owns = *e.ip() == ip
            || p.ips.contains(&ip)
            || observed.get(&(id as ProviderId)).is_some_and(|s| s.contains(&ip));
        owns.then_some(e)
    });
    explicit.or_else(|| (cfg.echo_port != 0).then(|| SocketAddrV4::new(ip, cfg.echo_port)))
}

/// Consecutive unanswered probes after which a target is treated as having no echo responder
/// for this round.
const ECHO_GIVE_UP: u32 = 3;

/// Echo probes against one target, giving up early when the first few go unanswered.
fn echo_round(
    prober: &mut echo::Prober,
    label: &str,
    target: SocketAddrV4,
    probes: u32,
    telemetry: &Telemetry,
    exit: &AtomicBool,
) -> Option<(f64, i64)> {
    let mut best: Option<(i64, i64)> = None;
    let mut lost_in_a_row = 0;
    for _ in 0..probes {
        if exit.load(Ordering::Relaxed) {
            break;
        }
        let row = prober.probe(label, target);
        match (row.rtt_ns, row.offset_ns) {
            (Some(rtt), Some(off)) => {
                lost_in_a_row = 0;
                if best.is_none_or(|(b, _)| rtt < b) {
                    best = Some((rtt, off));
                }
            }
            _ => lost_in_a_row += 1,
        }
        telemetry.push_echo(row);
        if best.is_none() && lost_in_a_row >= ECHO_GIVE_UP {
            break;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    best.map(|(rtt, off)| (rtt as f64 / 1e6, off))
}

pub fn spawn(netmon: Arc<NetMon>, cfg: Config, telemetry: Arc<Telemetry>, exit: Arc<AtomicBool>) {
    let period = Duration::from_secs(if cfg.ping_secs == 0 { 30 } else { cfg.ping_secs });
    {
        let (netmon, cfg, telemetry, exit) = (netmon.clone(), cfg.clone(), telemetry.clone(), exit.clone());
        let probes = cfg.echo_probes.max(1);
        std::thread::Builder::new()
            .name("latency".into())
            .spawn(move || {
                let mut prober = match echo::Prober::open() {
                    Ok(p) => Some(p),
                    Err(e) => {
                        eprintln!("echo probes disabled, ICMP only: {e:#}");
                        None
                    }
                };
                // Give the rx threads time to observe source IPs before the first round.
                let mut wait = Duration::from_secs(2);
                while !sleep_interruptible(wait, &exit) {
                    for ip in netmon.targets(&cfg) {
                        if exit.load(Ordering::Relaxed) {
                            return;
                        }
                        let names = names_for(ip, &cfg, &netmon);
                        let target = prober.as_ref().and(echo_target(ip, &cfg, &netmon));
                        let echoed = match (prober.as_mut(), target) {
                            (Some(p), Some(t)) => {
                                echo_round(p, &names.join(","), t, probes, &telemetry, &exit)
                            }
                            _ => None,
                        };
                        let checked_at_ns = now_unix_ns();
                        let sample = match echoed {
                            Some((rtt_ms, offset_ns)) => PingSample {
                                method: "echo",
                                echo_target: target,
                                rtt_ms: Some(rtt_ms),
                                offset_ns: Some(offset_ns),
                                checked_at_ns,
                            },
                            None => {
                                let stats = ping_once(ip);
                                telemetry.push_ping(PingRow {
                                    kind: "ping",
                                    ts_ns: checked_at_ns,
                                    reason: if target.is_some() { "echo_unanswered" } else { "echo_off" },
                                    providers: names,
                                    ip,
                                    sent: stats.sent,
                                    received: stats.received,
                                    rtt_min_ms: stats.min,
                                    rtt_avg_ms: stats.avg,
                                    rtt_max_ms: stats.max,
                                });
                                PingSample {
                                    method: if stats.avg.is_some() { "icmp" } else { "none" },
                                    echo_target: target,
                                    rtt_ms: stats.avg,
                                    offset_ns: None,
                                    checked_at_ns,
                                }
                            }
                        };
                        netmon.pings.lock().unwrap().insert(ip, sample);
                    }
                    wait = period;
                }
            })
            .expect("spawn latency thread");
    }

    let clock_every = Duration::from_secs(if cfg.clock_secs == 0 { 10 } else { cfg.clock_secs });
    std::thread::Builder::new()
        .name("clock".into())
        .spawn(move || {
            let mut wait = Duration::ZERO;
            while !sleep_interruptible(wait, &exit) {
                if let Some(row) = sample_clock(now_unix_ns()) {
                    telemetry.push_clock(row);
                }
                wait = clock_every;
            }
        })
        .expect("spawn clock thread");
}

mod echo {
    use std::{
        io, mem,
        net::{Ipv4Addr, SocketAddrV4, UdpSocket},
        os::fd::AsRawFd,
        time::{Duration, Instant},
    };

    use anyhow::{Context, Result};

    use crate::{out::now_unix_ns, telemetry::EchoRow};

    pub const MAGIC: &[u8; 8] = b"SAECHO1\0";
    const REQ_LEN: usize = 24;
    const RESP_LEN: usize = REQ_LEN + 16;
    const TIMEOUT: Duration = Duration::from_secs(1);

    pub struct Prober {
        sock: UdpSocket,
        seq: u64,
    }

    pub fn request(seq: u64, client_tx_ns: i64) -> [u8; REQ_LEN] {
        let mut b = [0u8; REQ_LEN];
        b[..8].copy_from_slice(MAGIC);
        b[8..16].copy_from_slice(&seq.to_le_bytes());
        b[16..24].copy_from_slice(&client_tx_ns.to_le_bytes());
        b
    }

    /// `(seq, hub_rx_ns, hub_tx_ns)` of a well-formed v2 reply.
    pub fn parse_reply(b: &[u8]) -> Option<(u64, i64, i64)> {
        if b.len() != RESP_LEN || &b[..8] != MAGIC {
            return None;
        }
        let seq = u64::from_le_bytes(b[8..16].try_into().ok()?);
        let hub_rx = i64::from_le_bytes(b[24..32].try_into().ok()?);
        let hub_tx = i64::from_le_bytes(b[32..40].try_into().ok()?);
        Some((seq, hub_rx, hub_tx))
    }

    impl Prober {
        pub fn open() -> Result<Self> {
            let sock = UdpSocket::bind(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 0)).context("binding the echo socket")?;
            let one: libc::c_int = 1;
            let r = unsafe {
                libc::setsockopt(
                    sock.as_raw_fd(),
                    libc::SOL_SOCKET,
                    libc::SO_TIMESTAMPNS,
                    &one as *const _ as *const libc::c_void,
                    mem::size_of::<libc::c_int>() as libc::socklen_t,
                )
            };
            if r < 0 {
                return Err(io::Error::last_os_error()).context("setsockopt(SO_TIMESTAMPNS) on the echo socket");
            }
            Ok(Self { sock, seq: 0 })
        }

        pub fn probe(&mut self, provider: &str, target: SocketAddrV4) -> EchoRow {
            self.seq += 1;
            let seq = self.seq;
            let client_tx_ns = now_unix_ns();
            let mut row = EchoRow {
                kind: "echo",
                provider: provider.to_string(),
                target,
                seq,
                client_tx_ns,
                client_rx_ns: None,
                hub_rx_ns: None,
                hub_tx_ns: None,
                rtt_ns: None,
                offset_ns: None,
            };
            if self.sock.send_to(&request(seq, client_tx_ns), target).is_err() {
                return row;
            }
            let deadline = Instant::now() + TIMEOUT;
            while let Some(left) = deadline.checked_duration_since(Instant::now()) {
                let _ = self.sock.set_read_timeout(Some(left.max(Duration::from_millis(1))));
                let Some((buf, len, rx_ns)) = self.recv() else {
                    break;
                };
                if let Some((got, hub_rx, hub_tx)) = parse_reply(&buf[..len]) {
                    if got == seq {
                        row.client_rx_ns = Some(rx_ns);
                        row.hub_rx_ns = Some(hub_rx);
                        row.hub_tx_ns = Some(hub_tx);
                        row.derive();
                        break;
                    }
                }
            }
            row
        }

        fn recv(&self) -> Option<([u8; 64], usize, i64)> {
            let mut buf = [0u8; 64];
            let mut ctrl = [0u8; 64];
            let mut iov = libc::iovec { iov_base: buf.as_mut_ptr() as *mut libc::c_void, iov_len: buf.len() };
            let mut hdr: libc::msghdr = unsafe { mem::zeroed() };
            hdr.msg_iov = &mut iov;
            hdr.msg_iovlen = 1;
            hdr.msg_control = ctrl.as_mut_ptr() as *mut libc::c_void;
            hdr.msg_controllen = ctrl.len() as _;
            let n = unsafe { libc::recvmsg(self.sock.as_raw_fd(), &mut hdr, 0) };
            if n < 0 {
                return None;
            }
            let mut rx_ns = None;
            unsafe {
                let mut c = libc::CMSG_FIRSTHDR(&hdr);
                while !c.is_null() {
                    if (*c).cmsg_level == libc::SOL_SOCKET && (*c).cmsg_type == libc::SO_TIMESTAMPNS {
                        let ts = std::ptr::read_unaligned(libc::CMSG_DATA(c) as *const libc::timespec);
                        rx_ns = Some(ts.tv_sec * 1_000_000_000 + ts.tv_nsec);
                    }
                    c = libc::CMSG_NXTHDR(&hdr, c);
                }
            }
            Some((buf, n as usize, rx_ns.unwrap_or_else(now_unix_ns)))
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn a_reply_round_trips_through_the_framing() {
            let mut reply = request(42, 7).to_vec();
            reply.extend_from_slice(&100i64.to_le_bytes());
            reply.extend_from_slice(&200i64.to_le_bytes());
            assert_eq!(parse_reply(&reply), Some((42, 100, 200)));
        }

        #[test]
        fn a_plain_echo_is_not_a_v2_reply() {
            assert_eq!(parse_reply(&request(1, 2)), None, "a v1 responder echoes the request verbatim");
        }

        #[test]
        fn a_probe_against_a_local_v2_responder_measures_rtt_and_offset() {
            let hub = UdpSocket::bind("127.0.0.1:0").unwrap();
            let addr = match hub.local_addr().unwrap() {
                std::net::SocketAddr::V4(a) => a,
                _ => unreachable!(),
            };
            let responder = std::thread::spawn(move || {
                let mut b = [0u8; 64];
                let (n, src) = hub.recv_from(&mut b).unwrap();
                let rx = now_unix_ns();
                let mut out = b[..n].to_vec();
                out.extend_from_slice(&rx.to_le_bytes());
                out.extend_from_slice(&now_unix_ns().to_le_bytes());
                hub.send_to(&out, src).unwrap();
            });
            let mut p = Prober::open().unwrap();
            let row = p.probe("hub", addr);
            responder.join().unwrap();
            assert!(row.client_rx_ns.is_some(), "the reply was received");
            let rtt = row.rtt_ns.unwrap();
            assert!((0..50_000_000).contains(&rtt), "loopback rtt {rtt}");
            assert!(row.offset_ns.unwrap().abs() < 50_000_000, "same host, same clock");
        }
    }
}

/// Returns true if `exit` fired.
fn sleep_interruptible(dur: Duration, exit: &AtomicBool) -> bool {
    let step = Duration::from_millis(200);
    let mut waited = Duration::ZERO;
    while waited < dur {
        if exit.load(Ordering::Relaxed) {
            return true;
        }
        std::thread::sleep(step);
        waited += step;
    }
    exit.load(Ordering::Relaxed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_iputils_summary() {
        let s = "rtt min/avg/max/mdev = 0.045/1.234/2.567/0.123 ms";
        assert_eq!(parse_avg_rtt(s), Some(1.234));
    }

    #[test]
    fn parses_roundtrip_summary() {
        let s = "round-trip min/avg/max = 10.1/20.2/30.3 ms";
        assert_eq!(parse_avg_rtt(s), Some(20.2));
    }

    #[test]
    fn grpc_target_parses_ip_host_and_port() {
        let (host, ip) = grpc_target("http://64.130.40.37:10000").unwrap();
        assert_eq!(host, "64.130.40.37");
        assert_eq!(ip, "64.130.40.37".parse::<Ipv4Addr>().unwrap());
        assert_eq!(grpc_target("10.0.0.5").unwrap().0, "10.0.0.5");
        assert_eq!(grpc_target("https://1.2.3.4:443/foo").unwrap().0, "1.2.3.4");
    }

    #[test]
    fn parses_loss_and_the_whole_rtt_triple() {
        let s = "3 packets transmitted, 2 received, 33.3333% packet loss, time 2003ms\n\
                 rtt min/avg/max/mdev = 0.045/1.234/2.567/0.123 ms";
        let p = parse_ping(s);
        assert_eq!((p.sent, p.received), (3, 2));
        assert_eq!((p.min, p.avg, p.max), (Some(0.045), Some(1.234), Some(2.567)));
    }

    #[test]
    fn total_loss_has_counts_but_no_rtt() {
        let p = parse_ping("3 packets transmitted, 0 received, 100% packet loss, time 2040ms\n");
        assert_eq!((p.sent, p.received, p.avg), (3, 0, None));
    }

    #[test]
    fn no_summary_line_is_none() {
        assert_eq!(parse_avg_rtt("100% packet loss\n"), None);
    }

    fn ping_cfg() -> Config {
        use crate::config::{GrpcMode, GrpcSourceCfg, ProviderCfg};
        let grpc = |name: &str, url: &str, mode: GrpcMode| GrpcSourceCfg {
            name: name.into(),
            url: url.into(),
            x_token: None,
            mode,
            commitment: None,
            rotate: true,
        };
        Config {
            rpc_url: Some("http://x".into()),
            rpc: None,
            onchain_rpc: None,
            filter_rotation: Default::default(),
            bind_ip: Ipv4Addr::UNSPECIFIED,
            feeds: vec![],
            providers: vec![ProviderCfg {
                name: "shreds-a".into(),
                port: 20001,
                ips: vec!["10.0.0.1".parse().unwrap()],
                echo: None,
            }],
            output_dir: "./out".into(),
            export: Default::default(),
            rotate_secs: 600,
            verify_threads: 1,
            fec_max_wait_slots: 10,
            shred_version: None,
            live_secs: 10,
            ping_secs: 30,
            grpc_sources: vec![
                grpc("geyser", "http://10.0.0.2:10000", GrpcMode::Transactions),
                grpc("early", "http://10.0.0.3:10000", GrpcMode::Deshred),
            ],
            onchain_verify: false,
            onchain_sample_secs: 5,
            onchain_rpc_url: None,
            onchain_lag_slots: 32,
            client_id: None,
            local_deshred: false,
            echo_probes: 10,
            echo_port: 20010,
            clock_secs: 10,
        }
    }

    #[test]
    fn ping_rows_separate_feed_kind_from_address_provenance() {
        let cfg = ping_cfg();
        let registry = Registry::build(&cfg);
        let netmon = NetMon::default();
        netmon.observe(0, "10.9.9.9".parse().unwrap());

        let rows = netmon.provider_pings(&cfg, &registry);
        let find = |name: &str| -> Vec<&ProviderPing> {
            rows.iter().filter(|r| r.provider == name).collect()
        };

        let shreds = find("shreds-a");
        assert_eq!(shreds.len(), 2, "one configured ip + one observed");
        assert!(shreds.iter().all(|r| r.kind == SourceKind::Shred));
        let mut provenance: Vec<&str> = shreds.iter().map(|r| r.source).collect();
        provenance.sort_unstable();
        assert_eq!(provenance, ["configured", "observed"]);

        let geyser = find("geyser");
        assert_eq!(geyser.len(), 1);
        assert_eq!(geyser[0].kind, SourceKind::Grpc);
        assert_eq!(geyser[0].source, "configured");

        let early = find("early");
        assert_eq!(early.len(), 1);
        assert_eq!(early[0].kind, SourceKind::GrpcDeshred);
        assert_eq!(early[0].source, "configured");

        assert!(rows.iter().all(|r| r.source == "configured" || r.source == "observed"));
    }

    #[test]
    fn deshred_endpoints_are_ping_targets() {
        let cfg = ping_cfg();
        let targets = NetMon::default().targets(&cfg);
        assert!(targets.contains(&"10.0.0.3".parse().unwrap()));
        assert_eq!(targets.len(), 3, "configured provider ip + two grpc hosts");
    }

    #[test]
    fn only_a_port_matched_provider_with_several_senders_is_flagged() {
        let mut cfg = ping_cfg();
        cfg.providers.push(crate::config::ProviderCfg {
            name: "shreds-b".into(),
            port: 20001,
            ips: vec![],
            echo: None,
        });
        let registry = Registry::build(&cfg);
        let netmon = NetMon::default();
        for ip in ["10.0.0.1", "10.0.0.9"] {
            netmon.observe(0, ip.parse().unwrap());
        }
        netmon.observe(1, "10.0.0.7".parse().unwrap());
        assert!(netmon.mixed_senders(&cfg, &registry).is_empty());

        netmon.observe(1, "10.0.0.8".parse().unwrap());
        let warnings = netmon.mixed_senders(&cfg, &registry);
        assert_eq!(warnings.len(), 1);
        assert!(warnings[0].contains("`shreds-b` (port 20001)"), "{}", warnings[0]);
        assert!(warnings[0].contains("10.0.0.7, 10.0.0.8"), "{}", warnings[0]);
    }

    #[test]
    fn echo_goes_to_port_20010_on_the_sender_unless_a_provider_names_one() {
        let mut cfg = ping_cfg();
        let netmon = NetMon::default();
        let a: Ipv4Addr = "10.0.0.1".parse().unwrap();
        assert_eq!(echo_target(a, &cfg, &netmon), Some("10.0.0.1:20010".parse().unwrap()));

        netmon.observe(0, "10.9.9.9".parse().unwrap());
        cfg.providers[0].echo = Some("10.5.5.5:7000".parse().unwrap());
        assert_eq!(echo_target(a, &cfg, &netmon), Some("10.5.5.5:7000".parse().unwrap()));
        assert_eq!(
            echo_target("10.9.9.9".parse().unwrap(), &cfg, &netmon),
            Some("10.5.5.5:7000".parse().unwrap())
        );
        assert!(netmon.targets(&cfg).contains(&"10.5.5.5".parse().unwrap()));

        cfg.providers[0].echo = None;
        cfg.echo_port = 0;
        assert_eq!(echo_target(a, &cfg, &netmon), None);
    }

    #[test]
    fn an_unanswered_echo_gives_up_early_and_records_the_losses() {
        let silent = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        let target = match silent.local_addr().unwrap() {
            std::net::SocketAddr::V4(a) => a,
            _ => unreachable!(),
        };
        let telemetry = Telemetry::default();
        let mut p = echo::Prober::open().unwrap();
        let got = echo_round(&mut p, "x", target, 10, &telemetry, &AtomicBool::new(false));
        assert_eq!(got, None);
        let echo = telemetry.drain().echo;
        assert_eq!(echo.len(), ECHO_GIVE_UP as usize);
        assert!(echo.iter().all(|r| r.rtt_ns.is_none()));
    }
}
