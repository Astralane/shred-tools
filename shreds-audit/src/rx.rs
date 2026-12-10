//! UDP receive path: one `recvmmsg` thread per port. Packets are stamped by the
//! kernel (`SO_TIMESTAMPNS`) before queueing, so our own scheduling delay never
//! leaks into the measurement.

use std::{
    io, mem,
    net::{Ipv4Addr, SocketAddrV4},
    os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd},
    ptr,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, Mutex,
    },
    time::{Duration, Instant},
};

use ahash::{AHashMap, AHashSet};
use anyhow::{anyhow, Context, Result};
use crossbeam_channel::Sender;

use crate::pinger::NetMon;
use crate::registry::{ProviderId, Registry};

const BATCH: usize = 64;
/// Solana shreds are 1203/1228 bytes.
const MAX_SHRED: usize = 1500;
const CTRL_LEN: usize = 128;

// Not exposed by `libc` on every target; identical on every Linux ABI.
const SO_TIMESTAMPNS: libc::c_int = 35;
const SCM_TIMESTAMPNS: libc::c_int = SO_TIMESTAMPNS;
const SO_RXQ_OVFL: libc::c_int = 40;

pub struct Packet {
    pub provider: ProviderId,
    /// Kernel CLOCK_REALTIME stamp, ns since the unix epoch.
    pub rx_unix_ns: i64,
    pub src: SocketAddrV4,
    /// Local address the datagram was sent to (`IP_PKTINFO`); unspecified if the kernel gave none.
    pub dst: SocketAddrV4,
    pub data: Vec<u8>,
}

#[derive(Default)]
pub struct RxStats {
    pub received: AtomicU64,
    pub unmatched: AtomicU64,
    pub no_timestamp: AtomicU64,
    /// Packets (not batches) dropped because the verify queue was full.
    pub channel_full: AtomicU64,
    /// Kernel drops from a full socket queue (`SO_RXQ_OVFL`): our loss, not the provider's.
    pub kernel_dropped: AtomicU64,
    /// Oversized datagrams cut by the kernel; never parsed, or they'd look like provider defects.
    pub truncated: AtomicU64,
    /// Unmatched datagrams by `(sender ip, local port)` since start, merged from the rx threads
    /// about once a second.
    pub unmatched_by: Mutex<AHashMap<(Ipv4Addr, u16), u64>>,
}

/// One `(sender, port)` pair whose traffic matched no provider.
#[derive(Clone, serde::Serialize)]
pub struct UnmatchedSender {
    pub src_ip: Ipv4Addr,
    pub dst_port: u16,
    pub packets: u64,
}

impl RxStats {
    /// The `n` pairs with the most unmatched datagrams, largest first.
    pub fn top_unmatched(&self, n: usize) -> Vec<UnmatchedSender> {
        let mut v: Vec<UnmatchedSender> = self
            .unmatched_by
            .lock()
            .unwrap()
            .iter()
            .map(|(&(src_ip, dst_port), &packets)| UnmatchedSender { src_ip, dst_port, packets })
            .collect();
        v.sort_by(|a, b| b.packets.cmp(&a.packets).then(a.src_ip.cmp(&b.src_ip)));
        v.truncate(n);
        v
    }

    fn merge_unmatched(&self, local: &mut AHashMap<Ipv4Addr, u64>, port: u16) {
        if local.is_empty() {
            return;
        }
        let mut all = self.unmatched_by.lock().unwrap();
        for (ip, n) in local.drain() {
            *all.entry((ip, port)).or_default() += n;
        }
    }
}

const UNMATCHED_MERGE_EVERY: Duration = Duration::from_secs(1);

pub fn spawn_receivers(
    bind_ip: Ipv4Addr,
    ports: &[u16],
    registry: Arc<Registry>,
    netmon: Arc<NetMon>,
    tx: Sender<Vec<Packet>>,
    stats: Arc<RxStats>,
    exit: Arc<AtomicBool>,
) -> Result<Vec<std::thread::JoinHandle<()>>> {
    let mut handles = Vec::with_capacity(ports.len());
    for &port in ports {
        let sock = bind_socket(bind_ip, port)
            .with_context(|| format!("binding {bind_ip}:{port}"))?;
        let registry = registry.clone();
        let netmon = netmon.clone();
        let tx = tx.clone();
        let stats = stats.clone();
        let exit = exit.clone();
        handles.push(
            std::thread::Builder::new()
                .name(format!("rx-{port}"))
                .spawn(move || rx_loop(sock, port, registry, netmon, tx, stats, exit))?,
        );
    }
    Ok(handles)
}

fn set_opt(fd: RawFd, opt: libc::c_int, val: libc::c_int) -> io::Result<()> {
    let r = unsafe {
        libc::setsockopt(
            fd,
            libc::SOL_SOCKET,
            opt,
            &val as *const _ as *const libc::c_void,
            mem::size_of::<libc::c_int>() as libc::socklen_t,
        )
    };
    if r < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

fn bind_socket(ip: Ipv4Addr, port: u16) -> Result<OwnedFd> {
    let fd = unsafe { libc::socket(libc::AF_INET, libc::SOCK_DGRAM, 0) };
    if fd < 0 {
        return Err(io::Error::last_os_error().into());
    }
    let sock = unsafe { OwnedFd::from_raw_fd(fd) };

    set_opt(fd, SO_TIMESTAMPNS, 1)
        .map_err(|e| anyhow!("setsockopt(SO_TIMESTAMPNS) failed: {e}"))?;

    // recvmmsg checks its own timeout only after a datagram arrives, so a port with no traffic
    // would block forever and never see `exit`. SO_RCVTIMEO bounds the wait itself.
    let tv = libc::timeval { tv_sec: 0, tv_usec: 100_000 };
    let r = unsafe {
        libc::setsockopt(
            fd,
            libc::SOL_SOCKET,
            libc::SO_RCVTIMEO,
            &tv as *const _ as *const libc::c_void,
            mem::size_of::<libc::timeval>() as libc::socklen_t,
        )
    };
    if r < 0 {
        return Err(anyhow!("setsockopt(SO_RCVTIMEO) failed: {}", io::Error::last_os_error()));
    }

    let one: libc::c_int = 1;
    let r = unsafe {
        libc::setsockopt(
            fd,
            libc::IPPROTO_IP,
            libc::IP_PKTINFO,
            &one as *const _ as *const libc::c_void,
            mem::size_of::<libc::c_int>() as libc::socklen_t,
        )
    };
    if r < 0 {
        eprintln!(
            "warning: setsockopt(IP_PKTINFO) failed on port {port}: {} — the local address \
             shreds arrive on will not be recorded",
            io::Error::last_os_error()
        );
    }

    if let Err(e) = set_opt(fd, SO_RXQ_OVFL, 1) {
        eprintln!(
            "warning: setsockopt(SO_RXQ_OVFL) failed on port {port}: {e} — kernel receive \
             drops cannot be counted on this socket, and will be indistinguishable from \
             shreds a provider never sent"
        );
    }

    // The kernel silently clamps SO_RCVBUF to net.core.rmem_max, so read it back.
    let want: libc::c_int = 64 * 1024 * 1024;
    if let Err(e) = set_opt(fd, libc::SO_RCVBUF, want) {
        eprintln!("warning: setsockopt(SO_RCVBUF) failed on port {port}: {e}");
    }
    let mut got: libc::c_int = 0;
    let mut len = mem::size_of::<libc::c_int>() as libc::socklen_t;
    let r = unsafe {
        libc::getsockopt(
            fd,
            libc::SOL_SOCKET,
            libc::SO_RCVBUF,
            &mut got as *mut _ as *mut libc::c_void,
            &mut len,
        )
    };
    // Linux reports double what it allotted.
    if r == 0 && (got as i64) < 2 * want as i64 {
        eprintln!(
            "warning: asked for a {} MiB receive buffer on port {port} but the kernel \
             granted {} KiB (clamped by net.core.rmem_max). Bursts will overflow the \
             socket queue; those datagrams are counted as `kernel_drop`, NOT as provider \
             loss, but coverage will be incomplete. Raise it with: \
             sudo sysctl -w net.core.rmem_max={want}",
            want / 1024 / 1024,
            got / 2 / 1024,
        );
    }

    let addr = libc::sockaddr_in {
        sin_family: libc::AF_INET as libc::sa_family_t,
        sin_port: port.to_be(),
        sin_addr: libc::in_addr {
            s_addr: u32::from_ne_bytes(ip.octets()),
        },
        sin_zero: [0; 8],
    };
    let r = unsafe {
        libc::bind(
            fd,
            &addr as *const _ as *const libc::sockaddr,
            mem::size_of::<libc::sockaddr_in>() as libc::socklen_t,
        )
    };
    if r < 0 {
        return Err(io::Error::last_os_error().into());
    }
    Ok(sock)
}

/// Scratch buffers for `recvmmsg`, allocated once per thread. The headers point
/// into the Vecs' heap buffers, which never move.
struct RecvArena {
    bufs: Vec<[u8; MAX_SHRED]>,
    iovecs: Vec<libc::iovec>,
    msgs: Vec<libc::mmsghdr>,
    addrs: Vec<libc::sockaddr_in>,
    ctrls: Vec<[u8; CTRL_LEN]>,
}

impl RecvArena {
    fn new() -> Self {
        let mut a = RecvArena {
            bufs: vec![[0u8; MAX_SHRED]; BATCH],
            iovecs: vec![unsafe { mem::zeroed() }; BATCH],
            msgs: vec![unsafe { mem::zeroed() }; BATCH],
            addrs: vec![unsafe { mem::zeroed() }; BATCH],
            ctrls: vec![[0u8; CTRL_LEN]; BATCH],
        };
        for i in 0..BATCH {
            a.iovecs[i] = libc::iovec {
                iov_base: a.bufs[i].as_mut_ptr() as *mut libc::c_void,
                iov_len: MAX_SHRED,
            };
            let hdr = &mut a.msgs[i].msg_hdr;
            hdr.msg_name = &mut a.addrs[i] as *mut _ as *mut libc::c_void;
            hdr.msg_iov = &mut a.iovecs[i] as *mut libc::iovec;
            hdr.msg_iovlen = 1;
            hdr.msg_control = a.ctrls[i].as_mut_ptr() as *mut libc::c_void;
        }
        a.reset();
        a
    }

    /// `recvmmsg` overwrites these with actual sizes; stale values would make the
    /// kernel think the control buffer is too short.
    fn reset(&mut self) {
        for m in &mut self.msgs {
            m.msg_hdr.msg_namelen = mem::size_of::<libc::sockaddr_in>() as libc::socklen_t;
            m.msg_hdr.msg_controllen = CTRL_LEN as _;
            m.msg_hdr.msg_flags = 0;
        }
    }
}

fn rx_loop(
    sock: OwnedFd,
    port: u16,
    registry: Arc<Registry>,
    netmon: Arc<NetMon>,
    tx: Sender<Vec<Packet>>,
    stats: Arc<RxStats>,
    exit: Arc<AtomicBool>,
) {
    let fd = sock.as_raw_fd();
    let mut arena = RecvArena::new();
    // Keeps the NetMon lock cold: only the first sighting of each source is reported.
    let mut reported_ips: AHashSet<(ProviderId, Ipv4Addr)> = AHashSet::new();
    let mut last_ovfl: u32 = 0;
    // Unmatched senders on this port, merged into `stats` periodically to keep its lock cold.
    let mut unmatched: AHashMap<Ipv4Addr, u64> = AHashMap::new();
    let mut last_merge = Instant::now();

    while !exit.load(Ordering::Relaxed) {
        if last_merge.elapsed() >= UNMATCHED_MERGE_EVERY {
            stats.merge_unmatched(&mut unmatched, port);
            last_merge = Instant::now();
        }
        arena.reset();
        // Bounds a batch once the first datagram is in; SO_RCVTIMEO bounds the wait for it.
        // Recreated since the kernel may decrement it. MSG_WAITFORONE returns without waiting
        // for a full batch.
        let mut timeout = libc::timespec {
            tv_sec: 0,
            tv_nsec: 100_000_000,
        };
        let n = unsafe {
            libc::recvmmsg(
                fd,
                arena.msgs.as_mut_ptr(),
                BATCH as libc::c_uint,
                libc::MSG_WAITFORONE,
                &mut timeout,
            )
        };
        if n <= 0 {
            let err = io::Error::last_os_error();
            if n < 0 && err.kind() != io::ErrorKind::Interrupted && err.raw_os_error() != Some(libc::EAGAIN) {
                eprintln!("rx-{port}: recvmmsg: {err}");
            }
            continue;
        }

        let mut batch: Vec<Packet> = Vec::with_capacity(n as usize);
        for i in 0..n as usize {
            let msg = &arena.msgs[i];
            let len = msg.msg_len as usize;
            let (ts_ns, rxq_ovfl, dst_ip) = parse_cmsgs(&msg.msg_hdr);

            // Cumulative per-socket counter; account the delta.
            if let Some(ovfl) = rxq_ovfl {
                let delta = ovfl.wrapping_sub(last_ovfl);
                if delta > 0 {
                    stats.kernel_dropped.fetch_add(delta as u64, Ordering::Relaxed);
                    last_ovfl = ovfl;
                }
            }

            if msg.msg_hdr.msg_flags & libc::MSG_TRUNC != 0 {
                stats.truncated.fetch_add(1, Ordering::Relaxed);
                continue;
            }
            if len == 0 {
                continue;
            }
            // Never substitute a userspace clock read for a missing kernel stamp.
            let Some(rx_unix_ns) = ts_ns else {
                stats.no_timestamp.fetch_add(1, Ordering::Relaxed);
                continue;
            };

            stats.received.fetch_add(1, Ordering::Relaxed);
            let src_ip = Ipv4Addr::from(u32::from_be(arena.addrs[i].sin_addr.s_addr));
            let src_port = u16::from_be(arena.addrs[i].sin_port);
            let Some(provider) = registry.resolve(src_ip, port) else {
                stats.unmatched.fetch_add(1, Ordering::Relaxed);
                *unmatched.entry(src_ip).or_default() += 1;
                continue;
            };
            if reported_ips.insert((provider, src_ip)) {
                netmon.observe(provider, src_ip);
            }

            batch.push(Packet {
                provider,
                rx_unix_ns,
                src: SocketAddrV4::new(src_ip, src_port),
                dst: SocketAddrV4::new(dst_ip.unwrap_or(Ipv4Addr::UNSPECIFIED), port),
                data: arena.bufs[i][..len].to_vec(),
            });
        }

        if !batch.is_empty() {
            if let Err(e) = tx.try_send(batch) {
                stats
                    .channel_full
                    .fetch_add(e.into_inner().len() as u64, Ordering::Relaxed);
            }
        }
    }
    stats.merge_unmatched(&mut unmatched, port);
}

/// Returns `(SCM_TIMESTAMPNS in ns, SO_RXQ_OVFL drop count, IP_PKTINFO local address)`.
fn parse_cmsgs(hdr: &libc::msghdr) -> (Option<i64>, Option<u32>, Option<Ipv4Addr>) {
    let (mut ts_ns, mut rxq_ovfl, mut dst) = (None, None, None);
    unsafe {
        let mut cmsg = libc::CMSG_FIRSTHDR(hdr);
        while !cmsg.is_null() {
            if (*cmsg).cmsg_level == libc::SOL_SOCKET {
                match (*cmsg).cmsg_type {
                    SCM_TIMESTAMPNS => {
                        if let Some(ts) = cmsg_value::<libc::timespec>(cmsg) {
                            ts_ns = Some(ts.tv_sec * 1_000_000_000 + ts.tv_nsec);
                        }
                    }
                    SO_RXQ_OVFL => {
                        if let Some(v) = cmsg_value::<u32>(cmsg) {
                            rxq_ovfl = Some(v);
                        }
                    }
                    _ => {}
                }
            } else if (*cmsg).cmsg_level == libc::IPPROTO_IP && (*cmsg).cmsg_type == libc::IP_PKTINFO {
                if let Some(info) = cmsg_value::<libc::in_pktinfo>(cmsg) {
                    dst = Some(Ipv4Addr::from(u32::from_be(info.ipi_addr.s_addr)));
                }
            }
            cmsg = libc::CMSG_NXTHDR(hdr, cmsg);
        }
    }
    (ts_ns, rxq_ovfl, dst)
}

/// Reads the payload only if the kernel delivered at least `size_of::<T>()` bytes.
unsafe fn cmsg_value<T>(cmsg: *const libc::cmsghdr) -> Option<T> {
    if (*cmsg).cmsg_len < libc::CMSG_LEN(mem::size_of::<T>() as u32) as usize {
        return None;
    }
    Some(ptr::read_unaligned(libc::CMSG_DATA(cmsg) as *const T))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unmatched_senders_merge_per_port_and_rank_by_volume() {
        let stats = RxStats::default();
        let a: Ipv4Addr = "10.0.0.1".parse().unwrap();
        let b: Ipv4Addr = "10.0.0.2".parse().unwrap();
        let mut local = AHashMap::from([(a, 3u64), (b, 10)]);
        stats.merge_unmatched(&mut local, 20011);
        assert!(local.is_empty());
        let mut local = AHashMap::from([(a, 4u64)]);
        stats.merge_unmatched(&mut local, 20011);
        let mut local = AHashMap::from([(a, 1u64)]);
        stats.merge_unmatched(&mut local, 20012);

        let top = stats.top_unmatched(2);
        let got: Vec<_> = top.iter().map(|u| (u.src_ip, u.dst_port, u.packets)).collect();
        assert_eq!(got, [(b, 20011, 10), (a, 20011, 7)]);
    }
}

