use std::net::Ipv4Addr;

use ahash::AHashMap;

use crate::config::Config;

pub type ProviderId = u16;

/// Resolves `(src_ip, dst_port)` to a provider: `(ip, port)`, then `port`, then `ip`.
pub struct Registry {
    names: Vec<String>,
    by_ip_port: AHashMap<(Ipv4Addr, u16), ProviderId>,
    by_port: AHashMap<u16, ProviderId>,
}

impl Registry {
    pub fn build(cfg: &Config) -> Self {
        let mut names = Vec::with_capacity(cfg.providers.len());
        let mut by_ip_port = AHashMap::new();
        let mut by_port = AHashMap::new();

        for (idx, p) in cfg.providers.iter().enumerate() {
            let id = idx as ProviderId;
            names.push(p.name.clone());
            if p.ips.is_empty() {
                by_port.insert(p.port, id);
            }
            for ip in &p.ips {
                by_ip_port.insert((*ip, p.port), id);
            }
        }

        Self {
            names,
            by_ip_port,
            by_port,
        }
    }

    #[inline]
    pub fn resolve(&self, src_ip: Ipv4Addr, dst_port: u16) -> Option<ProviderId> {
        self.by_ip_port
            .get(&(src_ip, dst_port))
            .or_else(|| self.by_port.get(&dst_port))
            .copied()
    }

    pub fn name(&self, id: ProviderId) -> &str {
        &self.names[id as usize]
    }

    pub fn len(&self) -> usize {
        self.names.len()
    }

    pub fn names(&self) -> &[String] {
        &self.names
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::ProviderCfg;

    fn cfg(providers: Vec<ProviderCfg>) -> Config {
        Config {
            rpc_url: Some("http://x".into()),
            rpc: None,
            onchain_rpc: None,
            filter_rotation: Default::default(),
            bind_ip: Ipv4Addr::UNSPECIFIED,
            feeds: vec![],
            providers,
            output_dir: "./out".into(),
            export: Default::default(),
            rotate_secs: 600,
            verify_threads: 1,
            fec_max_wait_slots: 10,
            shred_version: None,
            live_secs: 10,
            ping_secs: 30,
            grpc_sources: vec![],
            onchain_verify: true,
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
    fn ip_port_beats_port() {
        let a: Ipv4Addr = "10.0.0.1".parse().unwrap();
        let r = Registry::build(&cfg(vec![
            ProviderCfg { name: "both".into(), port: 1, ips: vec![a], echo: None },
            ProviderCfg { name: "port".into(), port: 1, ips: vec![], echo: None },
        ]));
        assert_eq!(r.name(r.resolve(a, 1).unwrap()), "both");
        assert_eq!(r.name(r.resolve("10.0.0.9".parse().unwrap(), 1).unwrap()), "port");
        assert!(r.resolve(a, 2).is_none());
    }

    #[test]
    fn listen_ports_are_every_provider_port_once() {
        let a: Ipv4Addr = "10.0.0.1".parse().unwrap();
        let b: Ipv4Addr = "10.0.0.2".parse().unwrap();
        let c = cfg(vec![
            ProviderCfg { name: "x".into(), port: 20012, ips: vec![a], echo: None },
            ProviderCfg { name: "y".into(), port: 20011, ips: vec![b], echo: None },
            ProviderCfg { name: "z".into(), port: 20012, ips: vec![b], echo: None },
        ]);
        assert_eq!(c.listen_ports(), vec![20011, 20012]);
    }
}
