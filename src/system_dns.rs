//! Names of relays looked up by the operating system itself.
//!
//! iroh reads the nameservers from `/etc/resolv.conf`. On macOS that file cannot
//! name a port, so with a VPN whose nameserver listens on another port (for
//! example 127.0.0.1:28153) it points at a dead address, no relay is ever found,
//! and two machines behind NAT never meet. `getaddrinfo` asks the real resolver.
use iroh::dns::{BoxIter, DnsError, DnsResolver, Resolver, TxtRecordData};
use std::{
    future::Future,
    net::{IpAddr, Ipv4Addr, Ipv6Addr},
    pin::Pin,
};

type Lookup<T> = Pin<Box<dyn Future<Output = Result<BoxIter<T>, DnsError>> + Send>>;

pub fn resolver() -> DnsResolver {
    DnsResolver::custom(SystemDns)
}

#[derive(Debug, Clone, Copy)]
struct SystemDns;

fn ipv4(found: Vec<IpAddr>) -> Vec<Ipv4Addr> {
    found
        .into_iter()
        .filter_map(|ip| match ip {
            IpAddr::V4(ip) => Some(ip),
            IpAddr::V6(_) => None,
        })
        .collect()
}

fn ipv6(found: Vec<IpAddr>) -> Vec<Ipv6Addr> {
    found
        .into_iter()
        .filter_map(|ip| match ip {
            IpAddr::V6(ip) => Some(ip),
            IpAddr::V4(_) => None,
        })
        .collect()
}

fn answer<T: Send + 'static>(found: Vec<T>) -> Result<BoxIter<T>, DnsError> {
    if found.is_empty() {
        return Err(DnsError::NoResponse {
            meta: Default::default(),
        });
    }
    Ok(Box::new(found.into_iter()))
}

async fn ask(host: String) -> Vec<IpAddr> {
    tokio::net::lookup_host((host.trim_end_matches('.'), 0))
        .await
        .map(|found| found.map(|addr| addr.ip()).collect())
        .unwrap_or_default()
}

impl Resolver for SystemDns {
    fn lookup_ipv4(&self, host: String) -> Lookup<Ipv4Addr> {
        Box::pin(async { answer(ipv4(ask(host).await)) })
    }
    fn lookup_ipv6(&self, host: String) -> Lookup<Ipv6Addr> {
        Box::pin(async { answer(ipv6(ask(host).await)) })
    }
    /// The operating system has no call for TXT; only public iroh discovery needs them.
    fn lookup_txt(&self, _host: String) -> Lookup<TxtRecordData> {
        Box::pin(async { answer(Vec::new()) })
    }
    fn clear_cache(&self) {}
    fn reset(&self) -> Box<dyn Resolver> {
        Box::new(*self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_family_keeps_only_its_own_addresses_in_order() {
        let found: Vec<IpAddr> = ["10.0.0.2", "::1", "10.0.0.1"]
            .iter()
            .map(|ip| ip.parse().unwrap())
            .collect();
        assert_eq!(
            ipv4(found.clone()),
            [Ipv4Addr::new(10, 0, 0, 2), Ipv4Addr::new(10, 0, 0, 1)]
        );
        assert_eq!(ipv6(found), [Ipv6Addr::LOCALHOST]);
    }

    #[test]
    fn nothing_found_is_an_error() {
        assert!(answer::<Ipv4Addr>(vec![]).is_err());
        assert_eq!(answer(vec![1, 2]).unwrap().collect::<Vec<_>>(), [1, 2]);
    }

    #[tokio::test]
    async fn the_resolver_iroh_gets_finds_what_the_system_knows() {
        let found = resolver()
            .lookup_ipv4("localhost", std::time::Duration::from_secs(5))
            .await
            .unwrap();
        assert!(found.into_iter().any(|ip| ip.is_loopback()));
    }
}
