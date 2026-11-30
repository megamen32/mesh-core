//! Process-local counters for the relay paths of authenticated QUIC connections.
use iroh::{
    endpoint::{AfterHandshakeOutcome, Connection, EndpointHooks, PathStats},
    RelayUrl, TransportAddr,
};
use serde::Serialize;
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

#[derive(Default, Debug, Clone, Serialize)]
pub struct RelayUsage {
    pub bytes_in: u64,
    pub bytes_out: u64,
    pub seconds: f64,
}

#[derive(Default, Debug, Clone)]
pub struct RelayUsageSink(Arc<Mutex<BTreeMap<RelayUrl, RelayUsage>>>);

impl RelayUsageSink {
    pub fn record(&self, relay_id: &RelayUrl, delta: RelayUsage) {
        let mut totals = self.0.lock().unwrap();
        let total = totals.entry(relay_id.clone()).or_default();
        total.bytes_in = total.bytes_in.saturating_add(delta.bytes_in);
        total.bytes_out = total.bytes_out.saturating_add(delta.bytes_out);
        total.seconds += delta.seconds;
    }

    pub fn snapshot(&self) -> BTreeMap<RelayUrl, RelayUsage> {
        self.0.lock().unwrap().clone()
    }
}

struct ObservedPath {
    relay: RelayUrl,
    received: u64,
    sent: u64,
    since: Instant,
}

impl ObservedPath {
    fn sample(&mut self, sink: &RelayUsageSink, stats: PathStats, now: Instant) {
        sink.record(
            &self.relay,
            RelayUsage {
                bytes_in: stats.udp_rx.bytes.saturating_sub(self.received),
                bytes_out: stats.udp_tx.bytes.saturating_sub(self.sent),
                seconds: now.duration_since(self.since).as_secs_f64(),
            },
        );
        self.received = stats.udp_rx.bytes;
        self.sent = stats.udp_tx.bytes;
        self.since = now;
    }
}

impl EndpointHooks for RelayUsageSink {
    async fn after_handshake(&self, conn: &Connection) -> AfterHandshakeOutcome {
        let sink = self.clone();
        let weak = conn.weak_handle();
        let closed = weak.closed();
        let mut events = conn.path_events();
        let mut seen = BTreeMap::new();
        let sample =
            |sink: &RelayUsageSink, conn: &Connection, seen: &mut BTreeMap<_, ObservedPath>| {
                let now = Instant::now();
                for path in conn.paths().iter() {
                    if let TransportAddr::Relay(relay) = path.remote_addr() {
                        seen.entry(path.id())
                            .or_insert_with(|| ObservedPath {
                                relay: relay.clone(),
                                received: 0,
                                sent: 0,
                                since: now,
                            })
                            .sample(sink, path.stats(), now);
                    }
                }
            };
        sample(&sink, conn, &mut seen);
        tokio::spawn(async move {
            use futures::StreamExt;
            use iroh::endpoint::PathEvent;
            tokio::pin!(closed);
            let mut events_open = true;
            loop {
                tokio::select! {
                    event = events.next(), if events_open => match event {
                        Some(PathEvent::Closed { id, remote_addr: TransportAddr::Relay(relay), last_stats, .. }) => {
                            let now = Instant::now();
                            seen.remove(&id).unwrap_or(ObservedPath { relay, received: 0, sent: 0, since: now })
                                .sample(&sink, *last_stats, now);
                        }
                        Some(PathEvent::Opened { id, remote_addr: TransportAddr::Relay(relay), .. }) => {
                            seen.entry(id).or_insert(ObservedPath { relay, received: 0, sent: 0, since: Instant::now() });
                        }
                        None => events_open = false,
                        _ => {}
                    },
                    result = &mut closed => {
                        if let Some(result) = result {
                            for (id, stats) in result.path_stats {
                                if let Some(path) = seen.get_mut(&id) {
                                    path.sample(&sink, stats, Instant::now());
                                }
                            }
                        }
                        break;
                    }
                    _ = tokio::time::sleep(Duration::from_secs(1)) => {
                        if let Some(conn) = weak.upgrade() {
                            sample(&sink, &conn, &mut seen);
                        }
                    }
                }
            }
        });
        AfterHandshakeOutcome::Accept
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn totals_count_deltas_across_connections() {
        let sink = RelayUsageSink::default();
        let relay = "https://example.org".parse().unwrap();
        for _ in 0..2 {
            sink.record(
                &relay,
                RelayUsage {
                    bytes_in: 3,
                    bytes_out: 7,
                    seconds: 0.25,
                },
            );
        }
        let total = &sink.snapshot()[&relay];
        assert_eq!(
            (total.bytes_in, total.bytes_out, total.seconds),
            (6, 14, 0.5)
        );
    }
}
