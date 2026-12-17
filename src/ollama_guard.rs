#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn active_generation_rejects_hold_and_release_allows_it() {
        let gate = Arc::new(Gate::default());
        let active = gate.enter().await;
        assert!(gate.try_hold().is_none());
        drop(active);
        assert!(gate.try_hold().is_some());
    }

    #[tokio::test]
    async fn hold_blocks_arrivals_until_last_holder_releases() {
        let gate = Arc::new(Gate::default());
        let first = gate.try_hold().unwrap();
        let second = gate.try_hold().unwrap();
        let task = tokio::spawn({
            let gate = gate.clone();
            async move { gate.enter().await }
        });
        tokio::task::yield_now().await;
        assert!(!task.is_finished());
        drop(first);
        tokio::task::yield_now().await;
        assert!(!task.is_finished());
        drop(second);
        assert!(tokio::time::timeout(Duration::from_secs(1), task)
            .await
            .is_ok());
    }

    #[tokio::test]
    async fn disconnect_during_unload_keeps_gate_until_unload_finishes() {
        let gate = Arc::new(Gate::default());
        let ticket = gate.try_hold().unwrap();
        let (client, server) = tokio::io::duplex(128);
        let (started, ready) = tokio::sync::oneshot::channel();
        let (finish, release) = tokio::sync::oneshot::channel();
        let control = tokio::spawn(finish_hold(
            server,
            ticket,
            async move {
                let _ = started.send(());
                let _ = release.await;
                Ok(100)
            },
            1,
        ));
        ready.await.unwrap();
        drop(client);
        let generation = tokio::spawn({
            let gate = gate.clone();
            async move { gate.enter().await }
        });
        tokio::task::yield_now().await;
        assert!(!generation.is_finished());
        finish.send(()).unwrap();
        let _ = control.await;
        assert!(timeout(Duration::from_secs(1), generation).await.is_ok());
    }
}
use super::*;
use std::sync::Mutex;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, BufReader};

#[derive(Default)]
struct State {
    active: usize,
    holders: usize,
}

#[derive(Default)]
pub(super) struct Gate {
    state: Mutex<State>,
    changed: tokio::sync::Notify,
    serial: tokio::sync::Mutex<()>,
}

pub(super) struct Ticket {
    gate: Arc<Gate>,
    hold: bool,
    previous_holders: usize,
}

impl Drop for Ticket {
    fn drop(&mut self) {
        let mut state = self.gate.state.lock().unwrap();
        if self.hold {
            state.holders -= 1;
        } else {
            state.active -= 1;
        }
        drop(state);
        self.gate.changed.notify_waiters();
    }
}

impl Gate {
    pub(super) async fn enter(self: &Arc<Self>) -> Ticket {
        loop {
            let notified = self.changed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let mut state = self.state.lock().unwrap();
                if state.holders == 0 {
                    state.active += 1;
                    return Ticket {
                        gate: self.clone(),
                        hold: false,
                        previous_holders: 0,
                    };
                }
            }
            notified.await;
        }
    }

    fn try_hold(self: &Arc<Self>) -> Option<Ticket> {
        let mut state = self.state.lock().unwrap();
        if state.active != 0 {
            return None;
        }
        let previous_holders = state.holders;
        state.holders += 1;
        Some(Ticket {
            gate: self.clone(),
            hold: true,
            previous_holders,
        })
    }

    fn idle(&self) -> bool {
        self.state.lock().unwrap().active == 0
    }
}

async fn gpu(budget: Duration) -> Result<(String, u64)> {
    let mut command = tokio::process::Command::new("nvidia-smi");
    command
        .args([
            "--query-gpu=uuid,memory.free",
            "--format=csv,noheader,nounits",
        ])
        .kill_on_drop(true);
    let output = timeout(budget, command.output()).await??;
    ensure!(output.status.success(), "nvidia-smi failed");
    let text = std::str::from_utf8(&output.stdout)?;
    let mut lines = text.lines();
    let line = lines.next().context("missing GPU")?;
    ensure!(lines.next().is_none(), "expected one GPU");
    let (uuid, free) = line.split_once(',').context("invalid GPU output")?;
    let uuid = uuid.trim();
    ensure!(!uuid.is_empty(), "missing GPU UUID");
    Ok((uuid.to_owned(), free.trim().parse()?))
}

async fn residents(rt: &Runtime) -> Result<Vec<(String, u64)>> {
    let data = rt.get(rt.cfg.upstream, "/api/ps").await?;
    let models = data["models"]
        .as_array()
        .context("invalid Ollama process list")?;
    models
        .iter()
        .map(|m| {
            Ok((
                m["name"].as_str().context("missing model name")?.to_owned(),
                m["size_vram"].as_u64().context("missing model VRAM")? / (1024 * 1024),
            ))
        })
        .collect()
}

async fn finish_hold<S, F>(mut io: S, ticket: Ticket, operation: F, need: u64) -> Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
    F: std::future::Future<Output = Result<u64>>,
{
    let _ticket = ticket;
    let free = operation.await?;
    let ok = free >= need;
    io.write_all(format!("{}\n", json!({"ok":ok,"free_mb":free})).as_bytes())
        .await?;
    if ok {
        let mut byte = [0; 1];
        ensure!(io.read(&mut byte).await? == 0, "unexpected control data");
    }
    Ok(())
}

async fn control(rt: Arc<Runtime>, socket: TcpStream) -> Result<()> {
    let budget = Duration::from_secs(rt.cfg.timeout_s);
    let mut reader = BufReader::new(socket);
    let mut line = Vec::new();
    let n = timeout(
        budget,
        (&mut reader).take(4097).read_until(b'\n', &mut line),
    )
    .await??;
    ensure!(
        n > 0 && n <= 4096 && line.last() == Some(&b'\n'),
        "invalid control request"
    );
    let request: Value = serde_json::from_slice(&line)?;
    match request["op"].as_str() {
        Some("probe") => {
            let (uuid, free_mb) = gpu(budget).await?;
            let models = residents(&rt).await?;
            let reply = json!({"idle":rt.gate.idle(),"reclaimable_mb":models.iter().map(|m| m.1).sum::<u64>(),"free_mb":free_mb,"uuid":uuid});
            reader
                .get_mut()
                .write_all(format!("{reply}\n").as_bytes())
                .await?;
        }
        Some("hold") => {
            let need = request["need_mb"].as_u64().context("invalid need_mb")?;
            let reclaim = request["reclaim"].as_bool().context("invalid reclaim")?;
            ensure!(reader.buffer().is_empty(), "unexpected control data");
            let Some(ticket) = rt.gate.try_hold() else {
                reader
                    .get_mut()
                    .write_all(b"{\"ok\":false,\"free_mb\":0}\n")
                    .await?;
                return Ok(());
            };
            let first_holder = ticket.previous_holders == 0;
            let operation = async {
                let _serial = rt.gate.serial.lock().await;
                let (_, before) = gpu(budget).await?;
                let mut free = before;
                if free < need
                    && reclaim
                    && first_holder
                    && rt.gate.state.lock().unwrap().holders == 1
                {
                    let models = residents(&rt).await?;
                    for (name, _) in &models {
                        let result = rt
                            .post(
                                rt.cfg.upstream,
                                "/api/generate",
                                json!({"model":name,"keep_alive":0,"stream":false}),
                            )
                            .await?;
                        ensure!(
                            result["done"] == true && result["done_reason"] == "unload",
                            "unload did not finish"
                        );
                    }
                    free = timeout(budget, async {
                        loop {
                            let remaining = residents(&rt).await?;
                            let free = gpu(budget).await?.1;
                            if free >= need
                                && models
                                    .iter()
                                    .all(|(name, _)| !remaining.iter().any(|(n, _)| n == name))
                            {
                                break Ok::<_, anyhow::Error>(free);
                            }
                            sleep(Duration::from_millis(100)).await;
                        }
                    })
                    .await??;
                    eprintln!("Ollama reclaim GPU free_mb before={before} after={free}");
                }
                Ok::<_, anyhow::Error>(free)
            };
            finish_hold(reader, ticket, operation, need).await?;
        }
        _ => anyhow::bail!("invalid control operation"),
    }
    Ok(())
}

pub(super) async fn serve(rt: Arc<Runtime>, listener: TcpListener) -> Result<()> {
    loop {
        let (socket, peer) = listener.accept().await?;
        if !peer.ip().is_loopback() {
            continue;
        }
        let rt = rt.clone();
        tokio::spawn(async move {
            if let Err(e) = control(rt, socket).await {
                eprintln!("STT guard: {e:#}");
            }
        });
    }
}
