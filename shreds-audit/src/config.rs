use std::collections::HashSet;
use std::net::{Ipv4Addr, SocketAddrV4};

use anyhow::{bail, Result};
use serde::{Deserialize, Serialize};

use crate::filters::bundles::{self, BundleCfg};
use crate::rpc::{RpcCfg, RpcEndpoint};

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct Config {
    #[serde(default)]
    pub rpc_url: Option<String>,

    #[serde(default)]
    pub rpc: Option<RpcCfg>,

    #[serde(default = "default_bind_ip")]
    pub bind_ip: Ipv4Addr,

    /// Every feed as written in the file; `validate` sorts it into `providers` and `grpc_sources`.
    #[serde(default, rename = "providers")]
    pub feeds: Vec<FeedCfg>,

    #[serde(skip)]
    pub providers: Vec<ProviderCfg>,

    #[serde(default = "default_out_dir")]
    pub output_dir: String,

    #[serde(default)]
    pub export: ExportCfg,

    #[serde(default = "default_rotate_secs")]
    pub rotate_secs: u64,

    /// 0 = number of cores minus one.
    #[serde(default)]
    pub verify_threads: usize,

    #[serde(default = "default_max_wait_slots")]
    pub fec_max_wait_slots: u64,

    #[serde(default)]
    pub shred_version: Option<u16>,

    /// 0 falls back to 10.
    #[serde(default = "default_live_secs")]
    pub live_secs: u64,

    /// 0 falls back to 30.
    #[serde(default = "default_ping_secs")]
    pub ping_secs: u64,

    #[serde(default)]
    pub grpc_sources: Vec<GrpcSourceCfg>,

    #[serde(default = "default_true")]
    pub onchain_verify: bool,

    #[serde(default = "default_onchain_sample_secs")]
    pub onchain_sample_secs: u64,

    #[serde(default)]
    pub onchain_rpc_url: Option<String>,

    #[serde(default)]
    pub onchain_rpc: Option<RpcCfg>,

    #[serde(default)]
    pub filter_rotation: FilterRotationCfg,

    #[serde(default = "default_onchain_lag_slots")]
    pub onchain_lag_slots: u64,

    /// Who runs this capture (e.g. the shreds-hub API key id). Stored on every exported
    /// row so the operator can join it with their own records.
    #[serde(default)]
    pub client_id: Option<String>,

    /// Rebuild transactions from the shred feeds even with no `grpc_sources`, so data-set
    /// decode timings are recorded.
    #[serde(default = "default_true")]
    pub local_deshred: bool,

    /// UDP echo probes sent to each provider sender IP per round.
    #[serde(default = "default_echo_probes")]
    pub echo_probes: u32,

    /// shreds-hub echo port, probed on every provider sender IP. A sender that does not answer
    /// is pinged over ICMP instead. 0 = ICMP only.
    #[serde(default = "default_echo_port")]
    pub echo_port: u16,

    /// Seconds between clock-discipline samples (adjtimex). 0 falls back to 10.
    #[serde(default = "default_clock_secs")]
    pub clock_secs: u64,
}

#[derive(Debug, Clone, Default, Deserialize, Serialize)]
pub struct ExportCfg {
    #[serde(default)]
    pub mode: ExportMode,
    #[serde(default)]
    pub postgres: PostgresCfg,
    #[serde(default)]
    pub clickhouse: ClickhouseCfg,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ClickhouseCfg {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_ch_url")]
    pub url: String,
    #[serde(default = "default_ch_database")]
    pub database: String,
    #[serde(default = "default_ch_user")]
    pub user: String,
    #[serde(default)]
    pub password: String,
    #[serde(default = "default_ch_flush_secs")]
    pub flush_secs: u64,
    #[serde(default = "default_true")]
    pub shreds: bool,
    #[serde(default = "default_retention_days")]
    pub sets_retention_days: u64,
    #[serde(default = "default_ch_shreds_retention_days")]
    pub shreds_retention_days: u64,
}

impl Default for ClickhouseCfg {
    fn default() -> Self {
        Self {
            enabled: false,
            url: default_ch_url(),
            database: default_ch_database(),
            user: default_ch_user(),
            password: String::new(),
            flush_secs: default_ch_flush_secs(),
            shreds: true,
            sets_retention_days: default_retention_days(),
            shreds_retention_days: default_ch_shreds_retention_days(),
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct PostgresCfg {
    #[serde(default)]
    pub url: String,

    #[serde(default = "default_flush_secs")]
    pub flush_secs: u64,

    #[serde(default = "default_retention_days")]
    pub retention_days: u64,
}

impl Default for PostgresCfg {
    fn default() -> Self {
        Self {
            url: String::new(),
            flush_secs: default_flush_secs(),
            retention_days: default_retention_days(),
        }
    }
}

#[derive(
    Debug, Clone, Copy, Default, Deserialize, Serialize, PartialEq, Eq, clap::ValueEnum,
)]
#[serde(rename_all = "snake_case")]
pub enum ExportMode {
    #[default]
    Zip,
    Postgres,
    /// Postgres all the time, plus one zip of the first `rotate_secs`.
    Both,
    Off,
}

impl ExportMode {
    pub fn label(self) -> &'static str {
        match self {
            Self::Zip => "zip",
            Self::Postgres => "postgres",
            Self::Both => "both",
            Self::Off => "off",
        }
    }

    pub fn zip(self) -> bool {
        matches!(self, Self::Zip | Self::Both)
    }

    pub fn postgres(self) -> bool {
        matches!(self, Self::Postgres | Self::Both)
    }
}

#[derive(Debug, Clone, Copy, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum FeedType {
    #[default]
    Shred,
    Deshred,
    Geyser,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct FeedCfg {
    pub name: String,
    #[serde(default, rename = "type")]
    pub kind: FeedType,
    #[serde(default)]
    pub port: Option<u16>,
    #[serde(default)]
    pub ips: Vec<Ipv4Addr>,
    #[serde(default)]
    pub echo: Option<SocketAddrV4>,
    #[serde(default)]
    pub url: Option<String>,
    #[serde(default)]
    pub x_token: Option<String>,
    #[serde(default)]
    pub commitment: Option<String>,
    #[serde(default)]
    pub rotate: bool,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct GrpcSourceCfg {
    pub name: String,
    pub url: String,
    #[serde(default)]
    pub x_token: Option<String>,
    #[serde(default)]
    pub mode: GrpcMode,
    /// Transactions mode only; omitted means processed.
    #[serde(default)]
    pub commitment: Option<String>,
    #[serde(default)]
    pub rotate: bool,
}

impl GrpcSourceCfg {
    pub fn effective_commitment(&self) -> &str {
        self.commitment.as_deref().unwrap_or("processed")
    }
}

#[derive(Debug, Clone, Copy, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum GrpcMode {
    #[default]
    Transactions,
    Deshred,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct FilterRotationCfg {
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "default_rotation_min_secs")]
    pub min_secs: u64,
    #[serde(default = "default_rotation_max_secs")]
    pub max_secs: u64,
    #[serde(default = "default_sample_every_slots")]
    pub sample_every_slots: u64,
    #[serde(default)]
    pub bundles: Option<Vec<BundleCfg>>,
}

impl Default for FilterRotationCfg {
    fn default() -> Self {
        Self {
            enabled: true,
            min_secs: default_rotation_min_secs(),
            max_secs: default_rotation_max_secs(),
            sample_every_slots: default_sample_every_slots(),
            bundles: None,
        }
    }
}

impl FilterRotationCfg {
    pub fn effective_bundles(&self) -> Vec<BundleCfg> {
        self.bundles.clone().unwrap_or_else(bundles::defaults)
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ProviderCfg {
    pub name: String,
    pub port: u16,
    #[serde(default)]
    pub ips: Vec<Ipv4Addr>,
    /// The provider's UDP echo responder (shreds-hub `probe_echo`, port 20010).
    #[serde(default)]
    pub echo: Option<SocketAddrV4>,
}

const DEFAULT_RPC_URL: &str = "https://api.mainnet-beta.solana.com";

fn default_bind_ip() -> Ipv4Addr {
    Ipv4Addr::UNSPECIFIED
}
fn default_out_dir() -> String {
    "./out".to_string()
}
fn default_rotate_secs() -> u64 {
    600
}
fn default_max_wait_slots() -> u64 {
    10
}
fn default_live_secs() -> u64 {
    10
}
fn default_echo_probes() -> u32 {
    10
}
fn default_echo_port() -> u16 {
    20010
}
fn default_clock_secs() -> u64 {
    10
}
fn default_ping_secs() -> u64 {
    30
}
fn default_true() -> bool {
    true
}
fn default_onchain_sample_secs() -> u64 {
    5
}
fn default_onchain_lag_slots() -> u64 {
    32
}
fn default_flush_secs() -> u64 {
    15
}
fn default_retention_days() -> u64 {
    30
}
fn default_ch_url() -> String {
    "http://127.0.0.1:28123".into()
}
fn default_ch_database() -> String {
    "shred_audit".into()
}
fn default_ch_user() -> String {
    "default".into()
}
fn default_ch_flush_secs() -> u64 {
    5
}
fn default_ch_shreds_retention_days() -> u64 {
    3
}
fn default_rotation_min_secs() -> u64 {
    30
}
fn default_rotation_max_secs() -> u64 {
    60
}
fn default_sample_every_slots() -> u64 {
    10
}

/// `key` and `key_url` are alternative spellings of one endpoint; at most one may be set.
fn endpoint(rpc: &Option<RpcCfg>, url: &Option<String>, key: &str) -> Result<Option<RpcEndpoint>> {
    match (rpc, url) {
        (Some(_), Some(_)) => bail!("config: set `{key}` or `{key}_url`, not both"),
        (Some(r), None) => r.resolve().map(Some),
        (None, Some(u)) => RpcCfg::generic(u).resolve().map(Some),
        (None, None) => Ok(None),
    }
}

impl Config {
    /// Every UDP port a provider sends to, sorted, each once.
    pub fn listen_ports(&self) -> Vec<u16> {
        let mut ports: Vec<u16> = self.providers.iter().map(|p| p.port).collect();
        ports.sort_unstable();
        ports.dedup();
        ports
    }

    pub fn load(path: &str) -> Result<Self> {
        let raw = std::fs::read_to_string(path)?;
        let mut cfg: Config = serde_yaml::from_str(&raw)?;
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn rpc_endpoint(&self) -> Result<RpcEndpoint> {
        match endpoint(&self.rpc, &self.rpc_url, "rpc")? {
            Some(e) => Ok(e),
            None => RpcCfg::generic(DEFAULT_RPC_URL).resolve(),
        }
    }

    /// Endpoint the onchain audit samples blocks from; defaults to the main one.
    pub fn onchain_rpc_endpoint(&self) -> Result<RpcEndpoint> {
        match endpoint(&self.onchain_rpc, &self.onchain_rpc_url, "onchain_rpc")? {
            Some(e) => Ok(e),
            None => self.rpc_endpoint(),
        }
    }

    pub fn rotating(&self, g: &GrpcSourceCfg) -> bool {
        self.filter_rotation.enabled && g.rotate
    }

    pub fn verify_thread_count(&self) -> usize {
        if self.verify_threads > 0 {
            return self.verify_threads;
        }
        std::thread::available_parallelism()
            .map(|n| n.get().saturating_sub(1).max(1))
            .unwrap_or(1)
    }

    fn split_feeds(&mut self) -> Result<()> {
        for f in std::mem::take(&mut self.feeds) {
            let mode = match f.kind {
                FeedType::Shred => {
                    let Some(port) = f.port else {
                        bail!(
                            "provider `{}`: `type: shred` needs the UDP `port` it sends to; for a \
                             feed with a `url`, set `type: deshred` or `type: geyser`",
                            f.name
                        );
                    };
                    self.providers.push(ProviderCfg {
                        name: f.name,
                        port,
                        ips: f.ips,
                        echo: f.echo,
                    });
                    continue;
                }
                FeedType::Deshred => GrpcMode::Deshred,
                FeedType::Geyser => GrpcMode::Transactions,
            };
            let Some(url) = f.url else {
                bail!("provider `{}`: `type: deshred` and `type: geyser` need a `url`", f.name);
            };
            self.grpc_sources.push(GrpcSourceCfg {
                name: f.name,
                url,
                x_token: f.x_token,
                mode,
                commitment: f.commitment,
                rotate: f.rotate,
            });
        }
        Ok(())
    }

    pub fn validate(&mut self) -> Result<()> {
        self.split_feeds()?;
        self.rpc_endpoint()?;
        if self.onchain_rpc_url.as_ref().is_some_and(|u| u.trim().is_empty()) {
            bail!("config: `onchain_rpc_url` is set but empty");
        }
        self.onchain_rpc_endpoint()?;

        if self.providers.is_empty() && self.grpc_sources.is_empty() {
            bail!("config: `providers` is empty");
        }

        for p in &self.providers {
            if p.port == 0 {
                bail!("provider `{}`: `port` must be the UDP port its shreds arrive on", p.name);
            }
        }
        let mut seen = HashSet::new();
        for p in &self.providers {
            if p.ips.is_empty() {
                if let Some(other) = self.providers.iter().find(|o| o.port == p.port && o.name != p.name && o.ips.is_empty()) {
                    bail!(
                        "providers `{}` and `{}` share port {} with no `ips` to tell them apart",
                        p.name, other.name, p.port
                    );
                }
            }
            for ip in &p.ips {
                if !seen.insert((*ip, p.port)) {
                    bail!("provider `{}`: {ip}:{} is claimed by another provider", p.name, p.port);
                }
            }
        }
        let mut names = HashSet::new();
        let feed_names = self.providers.iter().map(|p| &p.name);
        for name in feed_names.chain(self.grpc_sources.iter().map(|g| &g.name)) {
            if !names.insert(name) {
                bail!("config: two providers are named `{name}`; give each its own name");
            }
        }

        for g in &self.grpc_sources {
            if g.url.trim().is_empty() {
                bail!("grpc source `{}` has an empty url", g.name);
            }
            match g.mode {
                GrpcMode::Transactions => match g.effective_commitment().to_lowercase().as_str() {
                    "processed" | "confirmed" | "finalized" => {}
                    other => bail!("grpc source `{}`: invalid commitment `{other}`", g.name),
                },
                GrpcMode::Deshred if g.commitment.is_some() => {
                    bail!(
                        "grpc source `{}`: `commitment` is not supported in deshred mode",
                        g.name
                    )
                }
                GrpcMode::Deshred => {}
            }
        }

        let fr = &self.filter_rotation;
        if fr.enabled && self.grpc_sources.iter().any(|g| g.rotate) {
            if fr.min_secs < 10 || fr.max_secs < fr.min_secs {
                bail!(
                    "config: `filter_rotation` needs 10 <= min_secs <= max_secs (got {}..{}) — a \
                     window shorter than that leaves too few slots to audit",
                    fr.min_secs,
                    fr.max_secs
                );
            }
            if fr.sample_every_slots == 0 {
                bail!("config: `filter_rotation.sample_every_slots` must be at least 1");
            }
            let rotating_mode =
                |mode| self.grpc_sources.iter().any(|g| g.rotate && g.mode == mode);
            bundles::validate(
                &fr.effective_bundles(),
                rotating_mode(GrpcMode::Deshred),
                rotating_mode(GrpcMode::Transactions),
            )?;
        }

        if self.onchain_verify {
            if self.onchain_sample_secs == 0 {
                bail!(
                    "config: `onchain_sample_secs` is 0 — that samples getBlock in a tight loop; \
                     set the seconds between sampled slots (default 5), or `onchain_verify: false`"
                );
            }
            if self.onchain_lag_slots < 8 {
                bail!(
                    "config: `onchain_lag_slots` is {} — sampling that close to the tip audits \
                     slots before every source has delivered them and reports the shortfall as \
                     missed transactions; use 8 or more (default 32)",
                    self.onchain_lag_slots
                );
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(grpc_source: &str) -> Result<Config> {
        let yaml = format!(
            r#"
rpc_url: http://localhost:8899
providers:
  - name: shreds
    port: 20001
grpc_sources:
{grpc_source}
"#
        );
        let mut cfg: Config = serde_yaml::from_str(&yaml)?;
        cfg.validate()?;
        Ok(cfg)
    }

    #[test]
    fn legacy_grpc_source_defaults_to_transactions_at_processed() {
        let cfg = parse(
            r#"  - name: legacy
    url: http://localhost:10000"#,
        )
        .unwrap();
        let source = &cfg.grpc_sources[0];
        assert_eq!(source.mode, GrpcMode::Transactions);
        assert_eq!(source.commitment, None);
        assert_eq!(source.effective_commitment(), "processed");
    }

    #[test]
    fn deshred_source_accepts_no_commitment() {
        let cfg = parse(
            r#"  - name: early
    url: http://localhost:10000
    mode: deshred"#,
        )
        .unwrap();
        assert_eq!(cfg.grpc_sources[0].mode, GrpcMode::Deshred);
    }

    #[test]
    fn deshred_source_rejects_commitment() {
        let err = parse(
            r#"  - name: early
    url: http://localhost:10000
    mode: deshred
    commitment: processed"#,
        )
        .unwrap_err();
        assert!(err.to_string().contains("not supported in deshred mode"));
    }

    #[test]
    fn onchain_audit_is_on_by_default_and_falls_back_to_rpc_url() {
        let cfg = parse(
            r#"  - name: early
    url: http://localhost:10000
    mode: deshred"#,
        )
        .unwrap();
        assert!(cfg.onchain_verify);
        assert_eq!(cfg.onchain_lag_slots, 32);
        assert_eq!(cfg.onchain_sample_secs, 5);
        assert_eq!(
            cfg.onchain_rpc_endpoint().unwrap().url(),
            "http://localhost:8899"
        );
    }

    #[test]
    fn a_sampling_interval_can_be_set() {
        let yaml = r#"
rpc_url: http://localhost:8899
providers:
  - name: shreds
    port: 20001
onchain_sample_secs: 30
"#;
        let mut cfg: Config = serde_yaml::from_str(yaml).unwrap();
        cfg.validate().unwrap();
        assert_eq!(cfg.onchain_sample_secs, 30);
    }

    #[test]
    fn a_zero_sampling_interval_is_rejected() {
        let yaml = r#"
rpc_url: http://localhost:8899
providers:
  - name: shreds
    port: 20001
onchain_sample_secs: 0
"#;
        let mut cfg: Config = serde_yaml::from_str(yaml).unwrap();
        let err = cfg.validate().unwrap_err();
        assert!(err.to_string().contains("onchain_sample_secs"));
    }

    #[test]
    fn sampling_too_close_to_the_tip_is_rejected() {
        let yaml = r#"
rpc_url: http://localhost:8899
providers:
  - name: shreds
    port: 20001
onchain_lag_slots: 2
"#;
        let mut cfg: Config = serde_yaml::from_str(yaml).unwrap();
        let err = cfg.validate().unwrap_err();
        assert!(err.to_string().contains("onchain_lag_slots"));
    }

    #[test]
    fn a_disabled_audit_does_not_police_its_own_settings() {
        let yaml = r#"
rpc_url: http://localhost:8899
providers:
  - name: shreds
    port: 20001
onchain_verify: false
onchain_lag_slots: 2
onchain_sample_secs: 0
"#;
        let mut cfg: Config = serde_yaml::from_str(yaml).unwrap();
        cfg.validate().unwrap();
    }

    #[test]
    fn a_dedicated_onchain_endpoint_overrides_rpc_url() {
        let yaml = r#"
rpc_url: http://localhost:8899
providers:
  - name: shreds
    port: 20001
onchain_rpc_url: http://my-node:8899
"#;
        let mut cfg: Config = serde_yaml::from_str(yaml).unwrap();
        cfg.validate().unwrap();
        assert_eq!(
            cfg.onchain_rpc_endpoint().unwrap().url(),
            "http://my-node:8899"
        );
    }

    #[test]
    fn unknown_grpc_mode_is_rejected() {
        let err = parse(
            r#"  - name: broken
    url: http://localhost:10000
    mode: unknown"#,
        )
        .unwrap_err();
        assert!(err.to_string().contains("unknown variant"));
    }

    #[test]
    fn grpc_only_runs_no_shred_providers_is_allowed() {
        let yaml = r#"
            rpc_url: http://localhost:8899
            grpc_sources:
              - name: my-grpc
                url: http://localhost:10000
        "#;
        let mut cfg: Config = serde_yaml::from_str(yaml).unwrap();
        cfg.validate().unwrap();
        assert!(cfg.providers.is_empty());
        assert!(cfg.listen_ports().is_empty());
    }

    #[test]
    fn empty_providers_and_empty_grpc_sources_is_rejected() {
        let yaml = r#"
            rpc_url: http://localhost:8899
        "#;
        let mut cfg: Config = serde_yaml::from_str(yaml).unwrap();
        let err = cfg.validate().unwrap_err();
        assert!(err.to_string().contains("is empty"));
    }

    #[test]
    fn listen_ports_come_from_provider_ports() {
        let yaml = r#"
            rpc_url: http://localhost:8899
            providers:
              - name: shreds1
                port: 20001
                ips: [10.0.0.1]
              - name: shreds2
                port: 20002
              - name: shreds3
                port: 20001
                ips: [10.0.0.3]
        "#;
        let mut cfg: Config = serde_yaml::from_str(yaml).unwrap();
        cfg.validate().unwrap();
        assert_eq!(cfg.listen_ports(), vec![20001, 20002]);
    }

    #[test]
    fn a_provider_without_port_is_rejected() {
        let yaml = r#"
            rpc_url: http://localhost:8899
            providers:
              - name: shreds
                ips: [127.0.0.1]
        "#;
        let mut cfg: Config = serde_yaml::from_str(yaml).unwrap();
        let err = cfg.validate().unwrap_err();
        assert!(err.to_string().contains("port"), "{err}");
    }

    #[test]
    fn two_ipless_providers_on_one_port_are_rejected() {
        let yaml = r#"
            rpc_url: http://localhost:8899
            providers:
              - name: a
                port: 20001
              - name: b
                port: 20001
        "#;
        let mut cfg: Config = serde_yaml::from_str(yaml).unwrap();
        assert!(cfg.validate().unwrap_err().to_string().contains("share port 20001"));
    }

    fn parse_full(yaml: &str) -> Result<Config> {
        let mut cfg: Config = serde_yaml::from_str(yaml)?;
        cfg.validate()?;
        Ok(cfg)
    }

    const DESHRED_SOURCE: &str = r#"
grpc_sources:
  - name: hub
    url: http://hub:10000
    mode: deshred
"#;

    #[test]
    fn switching_rpc_provider_keeps_the_same_fields() {
        std::env::set_var("SHRED_AUDIT_TEST_SHYFT", "k");
        let cfg = parse_full(&format!(
            "rpc:\n  provider: shyft\n  token: env:SHRED_AUDIT_TEST_SHYFT\n{DESHRED_SOURCE}"
        ))
        .unwrap();
        assert_eq!(
            cfg.rpc_endpoint().unwrap().url(),
            "https://rpc.shyft.to?api_key=k"
        );
        assert_eq!(
            cfg.onchain_rpc_endpoint().unwrap().url(),
            "https://rpc.shyft.to?api_key=k",
            "the audits default to the main endpoint"
        );
        let cfg = parse_full(&format!(
            "rpc:\n  provider: helius\n  token: env:SHRED_AUDIT_TEST_SHYFT\n{DESHRED_SOURCE}"
        ))
        .unwrap();
        assert_eq!(
            cfg.rpc_endpoint().unwrap().url(),
            "https://mainnet.helius-rpc.com?api-key=k"
        );
    }

    #[test]
    fn rpc_and_rpc_url_are_mutually_exclusive() {
        let err = parse_full(&format!(
            "rpc_url: http://a:8899\nrpc:\n  url: http://b:8899\n{DESHRED_SOURCE}"
        ))
        .unwrap_err();
        assert!(err.to_string().contains("not both"));
    }

    #[test]
    fn one_provider_list_holds_every_feed_type() {
        let cfg = parse_full(
            r#"
providers:
  - {name: raw, type: shred, port: 20001}
  - {name: untyped, port: 20002}
  - {name: decoded, type: deshred, url: "http://a:1", x_token: K}
  - {name: geyser, type: geyser, url: "http://b:1", commitment: confirmed}
"#,
        )
        .unwrap();
        assert_eq!(cfg.listen_ports(), [20001, 20002]);
        let grpc: Vec<_> = cfg.grpc_sources.iter().map(|g| (g.name.as_str(), g.mode)).collect();
        assert_eq!(grpc, [("decoded", GrpcMode::Deshred), ("geyser", GrpcMode::Transactions)]);
        assert_eq!(cfg.grpc_sources[0].x_token.as_deref(), Some("K"));
        assert_eq!(cfg.grpc_sources[1].effective_commitment(), "confirmed");
    }

    #[test]
    fn a_feed_with_the_wrong_fields_or_a_reused_name_is_rejected() {
        for (feeds, expected) in [
            ("[{name: a, url: 'http://a:1'}]", "type: deshred"),
            ("[{name: a, type: geyser, port: 1}]", "need a `url`"),
            ("[{name: a, port: 1}, {name: a, type: deshred, url: 'http://a:1'}]", "named `a`"),
        ] {
            let err = parse_full(&format!("providers: {feeds}\n")).unwrap_err();
            assert!(err.to_string().contains(expected), "{err}");
        }
    }

    #[test]
    fn a_feed_list_alone_is_a_complete_config() {
        let cfg = parse_full(DESHRED_SOURCE).unwrap();
        assert_eq!(cfg.rpc_endpoint().unwrap().url(), DEFAULT_RPC_URL);
        assert!(cfg.local_deshred);
        assert!(!cfg.rotating(&cfg.grpc_sources[0]));
    }

    #[test]
    fn a_missing_provider_token_fails_at_startup() {
        let err = parse_full(&format!("rpc:\n  provider: shyft\n{DESHRED_SOURCE}")).unwrap_err();
        assert!(err.to_string().contains("token"));
    }

    #[test]
    fn rotation_is_opted_into_per_source() {
        let cfg = parse_full(&format!(
            "rpc_url: http://a:8899\n{DESHRED_SOURCE}  - name: filters\n    url: http://b:1\n    mode: deshred\n    rotate: true\n"
        ))
        .unwrap();
        assert!(cfg.filter_rotation.enabled);
        assert_eq!(cfg.filter_rotation.sample_every_slots, 10);
        assert!(!cfg.rotating(&cfg.grpc_sources[0]));
        assert!(cfg.rotating(&cfg.grpc_sources[1]));
    }

    #[test]
    fn rotation_windows_must_be_long_enough_to_audit() {
        let err = parse_full(&format!(
            "rpc_url: http://a:8899\nfilter_rotation:\n  min_secs: 5\n  max_secs: 6\n{DESHRED_SOURCE}    rotate: true\n"
        ))
        .unwrap_err();
        assert!(err.to_string().contains("min_secs"));
    }

    #[test]
    fn custom_bundles_are_validated_against_the_source_modes() {
        let err = parse_full(&format!(
            "rpc_url: http://a:8899\nfilter_rotation:\n  bundles:\n    - name: f\n      filters:\n        \
             failed_only: {{failed: true}}\n{DESHRED_SOURCE}    rotate: true\n"
        ))
        .unwrap_err();
        assert!(err.to_string().contains("deshred"));
        let ok = parse_full(&format!(
            "rpc_url: http://a:8899\nfilter_rotation:\n  bundles:\n    - name: mine\n      filters:\n        \
             jup: {{vote: false, account_include: [JUP6LkbZbjS1jKKwapdHNy74zcZ3tLUZoi5QNyVTaV4]}}\n{DESHRED_SOURCE}    rotate: true\n"
        ))
        .unwrap();
        assert_eq!(ok.filter_rotation.effective_bundles()[0].name, "mine");
    }

    #[test]
    fn the_example_config_is_valid() {
        let cfg = Config::load(concat!(env!("CARGO_MANIFEST_DIR"), "/config.example.yaml")).unwrap();
        assert_eq!(cfg.providers.len(), 3);
        assert_eq!(cfg.grpc_sources.len(), 3);
    }
}
