//! Offline, single-writer SQLite checkpoints on trusted, non-rollback storage.
use crate::workload_snapshot::{self, Identity};
use anyhow::{ensure, Context, Result};
use ed25519_dalek::{Signature, Signer, SigningKey, VerifyingKey};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{fs::{self, File, OpenOptions}, io::Write, os::unix::{fs::{MetadataExt,OpenOptionsExt},io::AsRawFd}, path::{Path,PathBuf}, process::Command};

const MAX: usize = 16 << 20;

#[derive(Serialize,Deserialize)]
#[serde(deny_unknown_fields)]
struct Transfer {
    protocol: String,
    instance: String,
    source: [u8;32],
    target: [u8;32],
    epoch: u64,
    nonce: [u8;16],
    digest: [u8;32],
}
#[derive(Serialize,Deserialize)]
#[serde(deny_unknown_fields)]
struct Packet { transfer:Transfer, signature:Vec<u8>, snapshot:String }

#[derive(Serialize,Deserialize)]
enum Phase { Idle, Writer(String), Checkpointed { name:String, id:String }, Revoked(Transfer) }
#[derive(Serialize,Deserialize)]
#[serde(deny_unknown_fields)]
struct Record {
    node:[u8;32], instance:String, epoch:u64, phase:Phase,
    receipt:Option<[u8;32]>, snapshot:String,
}

pub struct Store {
    id:Identity, instance:String, node:[u8;32], root:PathBuf, _lock:File,
}

fn validate_db(data:&[u8])->Result<()> {
    ensure!(data.starts_with(b"SQLite format 3\0") && data.len()<=MAX,"invalid database");
    let mut file=tempfile::NamedTempFile::new()?;
    file.write_all(data)?;
    let check=Command::new("sqlite3").args(["-readonly","-init","/dev/null"]).arg(file.path()).arg("PRAGMA quick_check(1);").output()?;
    ensure!(check.status.success() && check.stdout==b"ok\n","database validation failed");Ok(())
}

impl Store {
    pub fn open(root:&Path,id:Identity,instance:&str,node:VerifyingKey)->Result<Self>{
        ensure!(id.format=="sqlite" && id.version==1,"unsupported durable state");
        let meta=fs::symlink_metadata(root)?;
        ensure!(root.is_absolute() && meta.is_dir() && meta.mode() & 0o077==0,"private state root required");
        let name=workload_snapshot::managed_volume_name(&id,instance)?;
        let root=root.canonicalize()?.join(name);
        match fs::DirBuilder::new().create(&root) {
            Ok(())=>{File::open(root.parent().unwrap())?.sync_all()?;},
            Err(e) if e.kind()==std::io::ErrorKind::AlreadyExists=>(),
            Err(e)=>return Err(e.into()),
        }
        ensure!(fs::symlink_metadata(&root)?.is_dir(),"invalid instance directory");
        let lock=OpenOptions::new().create(true).write(true).truncate(false).mode(0o600).custom_flags(libc::O_NOFOLLOW|libc::O_CLOEXEC).open(root.join("lock"))?;
        ensure!(unsafe {libc::flock(lock.as_raw_fd(),libc::LOCK_EX|libc::LOCK_NB)}==0,"instance already owned");
        Ok(Self{id,instance:instance.into(),node:node.to_bytes(),root,_lock:lock})
    }
    fn load(&self)->Result<Option<Record>>{
        let path=self.root.join("state.json");
        let meta=match fs::symlink_metadata(&path){Ok(m)=>m,Err(e) if e.kind()==std::io::ErrorKind::NotFound=>return Ok(None),Err(e)=>return Err(e.into())};
        ensure!(meta.is_file() && meta.len()<=2*MAX as u64,"invalid state record");
        let record:Record=serde_json::from_slice(&fs::read(path)?)?;
        ensure!(record.node==self.node && record.instance==self.instance && record.epoch>0,"wrong state owner");
        workload_snapshot::verify(&self.id,record.snapshot.as_bytes(),MAX)?;
        Ok(Some(record))
    }
    fn save(&self,r:&Record)->Result<()> {
        let mut f=tempfile::NamedTempFile::new_in(&self.root)?;
        serde_json::to_writer(&mut f,r)?;f.as_file().sync_all()?;
        f.persist(self.root.join("state.json"))?;File::open(&self.root)?.sync_all()?;Ok(())
    }
    pub fn initialize(&mut self,db:&[u8])->Result<()> {
        ensure!(self.load()?.is_none(),"state already exists");
        validate_db(db)?;
        self.save(&Record{node:self.node,instance:self.instance.clone(),epoch:1,phase:Phase::Idle,receipt:None,snapshot:String::from_utf8(workload_snapshot::seal(&self.id,db,MAX)?)?})
    }
    pub fn read(&self)->Result<Vec<u8>> {
        let r=self.load()?.context("missing durable state")?;
        ensure!(matches!(r.phase,Phase::Idle),"writer active or authority revoked");
        workload_snapshot::verify(&self.id,r.snapshot.as_bytes(),MAX)
    }
    pub fn writer(&self)->Result<Option<String>> {
        let r=self.load()?.context("missing state")?;
        Ok(match r.phase {Phase::Writer(name)|Phase::Checkpointed{name,..}=>Some(name),_=>None})
    }
    #[cfg(feature = "transport-iroh")]
    pub async fn start(&mut self,manifest:&[u8],policy:&crate::workload_runtime::Policy)->Result<crate::workload_runtime::Container>{
        let m=crate::workload::parse_manifest(manifest,&crate::workload::Policy{trusted_images:policy.trusted_images.clone()})?;
        let state=m.state.and_then(|s|s.durable).context("durable declaration required")?;
        ensure!(m.class==self.id.class && m.revision==self.id.revision && state.format==self.id.format && state.version==self.id.version,"incompatible state");
        crate::workload_runtime::validate_policy(policy)?;
        ensure!(self.root.metadata()?.uid()!=0 && self.root.to_str().is_some_and(|p|!p.contains([',','"'])),"invalid writer storage");
        let mut r=self.load()?.context("missing state")?;
        ensure!(matches!(r.phase,Phase::Idle),"writer unresolved or revoked");
        let data=workload_snapshot::verify(&self.id,r.snapshot.as_bytes(),MAX)?;
        validate_db(&data)?;
        let mut random=[0;16];getrandom::fill(&mut random)?;
        let name=format!("mesh-writer-{}",data_encoding::HEXLOWER.encode(&random));
        let dir=self.root.join(&name);
        fs::create_dir(&dir)?;
        let mut file=File::create_new(dir.join("state.db"))?;
        file.write_all(&data)?;file.sync_all()?;File::open(&dir)?.sync_all()?;
        r.phase=Phase::Writer(name.clone());self.save(&r)?;
        crate::workload_runtime::launch(manifest,policy,Some((&name,&dir))).await
    }
    /// Only call after admission has drained. An unknown stop retains the claim.
    #[cfg(feature = "transport-iroh")]
    pub async fn checkpoint_stop(&mut self,effect:&crate::sticky::Action)->Result<()> {
        let mut r=self.load()?.context("missing state")?;
        let Phase::Writer(name)=&r.phase else {anyhow::bail!("no writer")};
        ensure!(matches!(effect,crate::sticky::Action::Stop{instance} if instance==name),"wrong stop effect");
        ensure!(name.strip_prefix("mesh-writer-").is_some_and(|s|s.len()==32 && s.bytes().all(|b|b.is_ascii_hexdigit())),"invalid writer name");
        let dir=self.root.join(name);
        let info=docker(&["inspect","--format","{{.Id}} {{range .Mounts}}{{if eq .Destination \"/data\"}}{{.Source}}{{end}}{{end}}",name]).await?;
        let (id,source)=info.split_once(' ').context("unknown mount")?;
        ensure!(id.len()==64 && id.bytes().all(|b|b.is_ascii_hexdigit()) && Path::new(source)==dir,"writer identity mismatch");
        docker(&["stop","--time","15",id]).await?;
        ensure!(docker(&["inspect","--format","{{.State.Status}} {{.State.ExitCode}} {{.State.OOMKilled}}",id]).await?=="exited 0 false","unclean writer shutdown");
        let path=dir.join("state.db");
        let meta=fs::symlink_metadata(&path)?;
        ensure!(meta.is_file() && meta.nlink()==1 && meta.len()<=MAX as u64 && fs::read_dir(&dir)?.count()==1,"expected a single checkpointed database");
        let data=fs::read(path)?;validate_db(&data)?;
        r.snapshot=String::from_utf8(workload_snapshot::seal(&self.id,&data,MAX)?)?;
        r.phase=Phase::Checkpointed{name:name.clone(),id:id.into()};
        self.save(&r)
    }
    /// Resume removal only after the clean exit and sealed bytes are durable.
    #[cfg(feature = "transport-iroh")]
    pub async fn stop(&mut self,effect:&crate::sticky::Action)->Result<()> {
        let mut r=self.load()?.context("missing state")?;
        if matches!(r.phase,Phase::Writer(_)) {
            self.checkpoint_stop(effect).await?;
            r=self.load()?.context("missing checkpoint")?;
        }
        let Phase::Checkpointed{name,id}=&r.phase else {anyhow::bail!("no checkpointed writer")};
        ensure!(matches!(effect,crate::sticky::Action::Stop{instance} if instance==name),"wrong stop effect");
        ensure!(name.strip_prefix("mesh-writer-").is_some_and(|s|s.len()==32 && s.bytes().all(|b|b.is_ascii_hexdigit())) && id.len()==64 && id.bytes().all(|b|b.is_ascii_hexdigit()),"invalid checkpoint identity");
        File::open(&self.root)?.sync_all()?;
        let found=docker(&["ps","-aq","--no-trunc","--filter",&format!("id={id}")]).await?;
        if !found.is_empty(){
            ensure!(&found==id,"ambiguous writer");
            docker(&["rm",id]).await?;
        }
        let dir=self.root.join(name);
        if dir.try_exists()? {fs::remove_dir_all(dir)?;}
        r.phase=Phase::Idle;self.save(&r)
    }
    pub fn export(&mut self,key:&SigningKey,target:VerifyingKey)->Result<Vec<u8>> {
        ensure!(key.verifying_key().to_bytes()==self.node && target.to_bytes()!=self.node,"invalid transfer peers");
        let mut r=self.load()?.context("missing source")?;
        if matches!(r.phase,Phase::Idle) {
            let mut nonce=[0;16];getrandom::fill(&mut nonce)?;
            r.phase=Phase::Revoked(Transfer{protocol:"mesh-core/offline-sqlite/1".into(),instance:self.instance.clone(),source:self.node,target:target.to_bytes(),epoch:r.epoch.checked_add(1).context("epoch exhausted")?,nonce,digest:Sha256::digest(r.snapshot.as_bytes()).into()});
            self.save(&r)?;
        }
        let Phase::Revoked(transfer)=r.phase else {anyhow::bail!("writer not stopped")};
        ensure!(transfer.target==target.to_bytes() && transfer.source==self.node && transfer.instance==self.instance && transfer.epoch.checked_sub(1)==Some(r.epoch) && transfer.digest==<[u8;32]>::from(Sha256::digest(r.snapshot.as_bytes())),"conflicting export");
        File::open(&self.root)?.sync_all()?;
        let signature=key.sign(&serde_json::to_vec(&transfer)?).to_bytes().to_vec();
        Ok(serde_json::to_vec(&Packet{transfer,signature,snapshot:r.snapshot})?)
    }
    pub fn consume(&mut self,bytes:&[u8],source:VerifyingKey,expected_epoch:u64)->Result<bool>{
        ensure!(bytes.len()<=2*MAX,"oversized transfer");
        let packet:Packet=serde_json::from_slice(bytes)?;
        let t=packet.transfer;
        let signed=serde_json::to_vec(&t)?;
        source.verify_strict(&signed,&Signature::from_slice(&packet.signature)?)?;
        ensure!(t.protocol=="mesh-core/offline-sqlite/1" && t.source==source.to_bytes() && t.source!=self.node && t.target==self.node && t.instance==self.instance && t.epoch==expected_epoch && t.epoch>1,"wrong transfer");
        ensure!(t.digest==<[u8;32]>::from(Sha256::digest(packet.snapshot.as_bytes())),"snapshot digest mismatch");
        let receipt=Some(Sha256::digest(&signed).into());
        if let Some(old)=self.load()? {
            if old.receipt==receipt && !matches!(old.phase,Phase::Revoked(_)) {File::open(&self.root)?.sync_all()?;return Ok(false);}
            ensure!(matches!(old.phase,Phase::Revoked(ref previous) if previous.epoch<t.epoch),"stale transfer or existing authority");
        }
        validate_db(&workload_snapshot::verify(&self.id,packet.snapshot.as_bytes(),MAX)?)?;
        self.save(&Record{node:self.node,instance:self.instance.clone(),epoch:t.epoch,phase:Phase::Idle,receipt,snapshot:packet.snapshot})?;
        Ok(true)
    }
}

#[cfg(feature = "transport-iroh")]
async fn docker(args:&[&str])->Result<String>{
    let out=tokio::time::timeout(std::time::Duration::from_secs(30),tokio::process::Command::new("docker").args(args).kill_on_drop(true).output()).await??;
    ensure!(out.status.success(),"writer operation uncertain; retain claim");
    Ok(String::from_utf8(out.stdout)?.trim().to_owned())
}
