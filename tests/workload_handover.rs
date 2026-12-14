#![cfg(all(unix,feature="transport-iroh"))]
use mesh_core::{workload_snapshot::Identity,workload_handover::Store};
use ed25519_dalek::SigningKey;

fn root()->tempfile::TempDir {
    use std::os::unix::fs::PermissionsExt;
    let d=tempfile::tempdir().unwrap();
    std::fs::set_permissions(d.path(),std::fs::Permissions::from_mode(0o700)).unwrap();d
}
fn db(dir:&std::path::Path)->Vec<u8>{
    let path=dir.join("seed.db");
    assert!(std::process::Command::new("sqlite3").arg(&path).arg("create table item(v text);insert into item values('initial');").status().unwrap().success());
    std::fs::read(path).unwrap()
}
fn identity()->Identity {Identity{tenant:"qa".into(),class:"fixture:db".into(),revision:"v1".into(),format:"sqlite".into(),version:1}}

#[tokio::test]
async fn real_writer_blocks_transfer_until_verified_stop()->anyhow::Result<()> {
    let Ok(image)=std::env::var("MESH_SQLITE_FIXTURE_IMAGE") else {return Ok(())};
    use mesh_core::workload_runtime::Policy;
    let manifest=serde_json::to_vec(&serde_json::json!({"version":1,"class":"fixture:db","revision":"v1","image":image,"state":{"durable":{"format":"sqlite","version":1}},"api":{"profile":"generic-http","port":8080,"readiness_path":"/readyz","bindings":[{"method":"GET","path":"/value"}]},"lifecycle":{"idle_ttl_ms":5000,"cache_ttl_ms":5000}}))?;
    let policy=Policy{trusted_images:[image].into(),environment:Default::default(),memory_mb:256,cpus:1,pids:32,tmpfs_mb:16};
    let a=root();let key=SigningKey::from_bytes(&[1;32]);let dest=SigningKey::from_bytes(&[2;32]);
    let b=tempfile::Builder::new().permissions(std::os::unix::fs::PermissionsExt::from_mode(0o700)).tempdir_in("/dev/shm")?;
    use std::os::unix::fs::MetadataExt;
    assert_ne!(a.path().metadata()?.dev(),b.path().metadata()?.dev());
    let mut source=Store::open(a.path(),identity(),"db",key.verifying_key())?;
    source.initialize(&db(a.path()))?;
    let invalid=Policy{trusted_images:policy.trusted_images.clone(),environment:Default::default(),memory_mb:1,cpus:1,pids:32,tmpfs_mb:16};
    assert!(source.start(&manifest,&invalid).await.is_err());
    assert!(source.writer()?.is_none(),"local validation cannot leave a phantom writer");
    use mesh_core::sticky::{transition,Action,Event,Scheduler,Task};
    let task=Task{id:"write".into(),class:"fixture:db".into(),revision:"v1".into(),payload:vec![],deadline_ms:30000};
    let scheduler=Scheduler::new([("fixture:db".into(),5000)].into());
    let (scheduler,start)=transition(scheduler,Event::Submit{task,node:"source".into(),now:0});
    assert!(matches!(start.as_slice(),[Action::Start{..}]));
    let writer=source.start(&manifest,&policy).await?;
    let instance=writer.id().to_owned();
    let (scheduler,dispatch)=transition(scheduler,Event::Ready{class:"fixture:db".into(),revision:"v1".into(),node:"source".into(),instance:instance.clone(),capacity:1,now:1});
    assert!(matches!(dispatch.as_slice(),[Action::Dispatch{..}]));
    let (scheduler,busy)=transition(scheduler,Event::Tick{now:6000});
    assert!(busy.is_empty());
    let client=reqwest::Client::builder().no_proxy().timeout(std::time::Duration::from_secs(3)).build()?;
    assert_eq!(client.post(format!("{}/write",writer.endpoint())).send().await?.text().await?,"updated");
    drop(source);drop(writer);
    let mut source=Store::open(a.path(),identity(),"db",key.verifying_key())?;
    assert!(source.export(&key,dest.verifying_key()).is_err());
    assert!(source.start(&manifest,&policy).await.is_err());
    let name=source.writer()?.unwrap();
    let (scheduler,_)=transition(scheduler,Event::Completed{instance,task_id:"write".into(),now:6001});
    let (_,actions)=transition(scheduler,Event::Tick{now:11001});
    let [stop]:[Action;1]=actions.try_into().expect("one drained writer");
    assert_eq!(stop,Action::Stop{instance:name.clone()});
    source.checkpoint_stop(&stop).await?;
    assert!(source.export(&key,dest.verifying_key()).is_err());
    assert!(std::process::Command::new("docker").args(["rm",&name]).status()?.success());
    drop(source);
    let mut source=Store::open(a.path(),identity(),"db",key.verifying_key())?;
    source.stop(&stop).await?;
    let packet=source.export(&key,dest.verifying_key())?;
    assert!(source.start(&manifest,&policy).await.is_err());
    let mut target=Store::open(b.path(),identity(),"db",dest.verifying_key())?;
    assert!(target.consume(&packet,key.verifying_key(),2)?);
    drop(target);
    let mut target=Store::open(b.path(),identity(),"db",dest.verifying_key())?;
    assert!(!target.consume(&packet,key.verifying_key(),2)?);
    let next=target.start(&manifest,&policy).await?;
    assert_eq!(client.get(format!("{}/value",next.endpoint())).send().await?.text().await?,"updated");
    let name=target.writer()?.unwrap();
    target.stop(&mesh_core::sticky::Action::Stop{instance:name}).await?;
    assert!(!target.consume(&packet,key.verifying_key(),2)?);
    let reverse=target.export(&dest,key.verifying_key())?;
    assert!(source.consume(&reverse,dest.verifying_key(),3)?);
    let returned=source.start(&manifest,&policy).await?;
    assert_eq!(client.get(format!("{}/value",returned.endpoint())).send().await?.text().await?,"updated");
    source.stop(&Action::Stop{instance:source.writer()?.unwrap()}).await?;
    Ok(())
}

#[test]
fn revoked_source_and_consumed_destination_survive_restart()->anyhow::Result<()> {
    let a=root();let b=root();let key=SigningKey::from_bytes(&[1;32]);let dest=SigningKey::from_bytes(&[2;32]);
    let open=|dir:&std::path::Path,k:&SigningKey| Store::open(dir,identity(),"one",k.verifying_key());
    let mut source=open(a.path(),&key)?;
    assert!(source.read().is_err());
    assert!(source.initialize(b"corrupt").is_err());
    let data=db(a.path());source.initialize(&data)?;
    assert!(open(a.path(),&key).is_err());
    let packet=source.export(&key,dest.verifying_key())?;
    drop(source);
    let mut source=open(a.path(),&key)?;
    assert!(source.read().is_err());assert!(source.initialize(&data).is_err());
    assert_eq!(source.export(&key,dest.verifying_key())?,packet);
    assert!(source.export(&key,SigningKey::from_bytes(&[3;32]).verifying_key()).is_err());
    let mut target=open(b.path(),&dest)?;
    assert!(target.consume(&packet,key.verifying_key(),3).is_err());
    assert!(target.consume(&packet,dest.verifying_key(),2).is_err());
    let mut bad=packet.clone();bad[10]^=1;
    assert!(target.consume(&bad,key.verifying_key(),2).is_err());
    assert!(target.consume(&packet,key.verifying_key(),2)?);
    drop(target);
    let mut target=open(b.path(),&dest)?;
    assert!(!target.consume(&packet,key.verifying_key(),2)?);
    assert_eq!(target.read()?,data);
    let reverse=target.export(&dest,key.verifying_key())?;
    assert!(target.consume(&packet,key.verifying_key(),2).is_err());
    assert!(source.consume(&reverse,dest.verifying_key(),3)?);
    assert_eq!(source.read()?,data);
    Ok(())
}
