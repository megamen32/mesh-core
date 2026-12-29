//! Names of relays looked up by the operating system itself.
//!
//! On macOS iroh takes the nameserver addresses from SystemConfiguration, but not
//! their port, and asks port 53. With a VPN whose nameserver listens on another
//! port (for example 127.0.0.1:28153) nobody answers, no relay is found, and two
//! machines behind NAT never meet. `getaddrinfo` asks the real resolver.
use iroh::dns::{BoxIter, DnsError, DnsResolver, Resolver, TxtRecordData};
use std::{
    future::Future,
    net::{IpAddr, Ipv4Addr, Ipv6Addr},
    pin::Pin,
    time::Duration,
};

const TXT_TIMEOUT: Duration = Duration::from_secs(5);

type Lookup<T> = Pin<Box<dyn Future<Output = Result<BoxIter<T>, DnsError>> + Send>>;

pub fn resolver() -> DnsResolver {
    DnsResolver::custom(SystemDns {
        txt: DnsResolver::new(),
    })
}

/// The operating system has no call for TXT, so those records, which hold a
/// peer's public home relay, still go through iroh's own resolver.
#[derive(Debug)]
struct SystemDns {
    txt: DnsResolver,
}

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

async fn ask(host: String) -> Result<Vec<IpAddr>, DnsError> {
    tokio::net::lookup_host((host.trim_end_matches('.'), 0))
        .await
        .map(|found| found.map(|addr| addr.ip()).collect())
        .map_err(|error| DnsError::Resolve {
            source: error.into(),
            meta: Default::default(),
        })
}

impl Resolver for SystemDns {
    fn lookup_ipv4(&self, host: String) -> Lookup<Ipv4Addr> {
        Box::pin(async { answer(ipv4(ask(host).await?)) })
    }
    fn lookup_ipv6(&self, host: String) -> Lookup<Ipv6Addr> {
        Box::pin(async { answer(ipv6(ask(host).await?)) })
    }
    fn lookup_txt(&self, host: String) -> Lookup<TxtRecordData> {
        let txt = self.txt.clone();
        Box::pin(async move { answer(txt.lookup_txt(host, TXT_TIMEOUT).await?.collect()) })
    }
    fn clear_cache(&self) {
        self.txt.clear_cache();
    }
    fn reset(&self) -> Box<dyn Resolver> {
        Box::new(SystemDns {
            txt: DnsResolver::new(),
        })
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
            .lookup_ipv4("localhost", Duration::from_secs(5))
            .await
            .unwrap();
        assert!(found.into_iter().any(|ip| ip.is_loopback()));
    }

    #[tokio::test]
    async fn a_failed_lookup_keeps_its_cause() {
        let failed = ask("a host name with spaces".into()).await;
        assert!(matches!(failed, Err(DnsError::Resolve { .. })));
    }

    #[tokio::test]
    async fn txt_records_are_asked_of_the_resolver_that_can_find_them() {
        let server = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let ours = DnsResolver::custom(SystemDns {
            txt: DnsResolver::with_nameserver(server.local_addr().unwrap()),
        });
        let asked = tokio::spawn(async move {
            let mut query = [0; 512];
            server.recv_from(&mut query).await.unwrap().0
        });
        let lookup = ours.lookup_txt("_iroh.example.org", Duration::from_secs(5));
        tokio::select! {
            length = asked => assert!(length.unwrap() > 0),
            _ = lookup => panic!("answered without asking the nameserver"),
        }
    }
}
