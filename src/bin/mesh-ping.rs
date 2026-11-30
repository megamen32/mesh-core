use anyhow::{bail, Context, Result};
use iroh::{EndpointId, TransportAddr};
use mesh_core::iroh_transport::{Config, MeshTransport};
use tokio::io::{AsyncBufReadExt, BufReader};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let mut args = std::env::args().skip(1).peekable();
    let config = if args.peek().is_some_and(|arg| arg == "--config") {
        args.next();
        Config::from_file(std::path::Path::new(
            &args.next().context("missing config path")?,
        ))?
    } else {
        Config::load()?
    };
    match args.next().as_deref() {
        Some("serve") if args.next().is_none() => {
            let transport = MeshTransport::start(config).await?;
            println!("node_id={}", transport.node_id());
            for addr in transport.bound_sockets() {
                println!("listen={addr}");
            }
            tokio::signal::ctrl_c().await?;
            transport.close().await;
        }
        Some("session") if args.next().is_none() => {
            let transport = MeshTransport::start(config).await?;
            println!("node_id={}", transport.node_id());
            let mut lines = BufReader::new(tokio::io::stdin()).lines();
            while let Some(line) = lines.next_line().await? {
                let result = match line.trim().parse() {
                    Ok(id) => print_ping(&transport, id, &[], 1).await,
                    Err(error) => Err(error.into()),
                };
                if let Err(error) = result {
                    println!("error={error:#}");
                }
            }
            transport.close().await;
        }
        Some("ping") => {
            let id = args.next().context("missing node_id")?.parse()?;
            let mut hints = Vec::new();
            let mut count: usize = 1;
            while let Some(flag) = args.next() {
                match flag.as_str() {
                    "--addr" => hints.extend(
                        tokio::net::lookup_host(args.next().context("missing host:port")?).await?,
                    ),
                    "--count" => count = args.next().context("missing count")?.parse()?,
                    _ => bail!("unknown option {flag}"),
                }
            }
            let transport = MeshTransport::start(config).await?;
            for seq in 1..=count {
                print_ping(&transport, id, &hints, seq).await?;
            }
            transport.close().await;
        }
        _ => bail!(
            "usage: mesh-ping serve | session | ping <node_id> [--addr host:port] [--count N]"
        ),
    }
    Ok(())
}

async fn print_ping(
    transport: &MeshTransport,
    id: EndpointId,
    hints: &[std::net::SocketAddr],
    seq: usize,
) -> Result<()> {
    let (rtt, path) = transport.ping(id, hints).await?;
    let path = match path {
        Some(TransportAddr::Ip(ip)) => format!("direct {ip}"),
        Some(TransportAddr::Relay(url)) => format!("relay {url}"),
        _ => "unknown".into(),
    };
    println!(
        "seq={seq} rtt={:.3}ms path={path}",
        rtt.as_secs_f64() * 1000.
    );
    Ok(())
}
