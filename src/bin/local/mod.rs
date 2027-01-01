//! The control socket of one host: a Unix socket in a private directory, or a
//! named pipe where Windows has no file for it.

#[cfg(unix)]
pub type Stream = tokio::net::UnixStream;
#[cfg(windows)]
pub type Stream = tokio::net::windows::named_pipe::NamedPipeServer;

/// Who is on the other end of a connection.
pub struct Peer {
    /// The account the daemon answers to: its own, or root on Unix.
    pub owner: u32,
    /// The process that opened the connection, where the kernel names it.
    pub pid: Option<i32>,
}

#[cfg(unix)]
pub use unix::{peer, stopped, Listener};

#[cfg(unix)]
mod unix {
    use super::Peer;
    use anyhow::{anyhow, Context, Result};
    use std::{
        os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt},
        path::{Path, PathBuf},
    };
    use tokio::net::{UnixListener, UnixStream};

    /// The generation that is ours: no other socket file is ever removed.
    pub struct Generation { path: PathBuf, dev: u64, inode: u64, uid: u32 }

    impl Drop for Generation {
        fn drop(&mut self) {
            if let Ok(metadata) = std::fs::symlink_metadata(&self.path) {
                if metadata.file_type().is_socket() && metadata.dev() == self.dev && metadata.ino() == self.inode && metadata.uid() == self.uid {
                    let _ = std::fs::remove_file(&self.path);
                }
            }
        }
    }

    pub struct Listener { inner: UnixListener, owner: u32 }

    impl Listener {
        /// Refuses a path that is not a new socket in a canonical directory of mode 0700.
        pub fn check(socket: &Path) -> Result<()> {
            if !socket.is_absolute() { return Err(anyhow!("exact absolute socket required")); }
            directory(socket)?;
            // Refuse any existing socket/file; never adopt or unlink another generation.
            if std::fs::symlink_metadata(socket).is_ok() { return Err(anyhow!("socket already exists")); }
            Ok(())
        }

        pub fn bind(socket: &Path) -> Result<(Self, Generation)> {
            let directory = directory(socket)?;
            let inner = UnixListener::bind(socket).context("bind private core socket")?;
            let owned = std::fs::symlink_metadata(socket)?;
            // From here on a failed check removes the socket again.
            let generation = Generation { path: socket.to_path_buf(), dev: owned.dev(), inode: owned.ino(), uid: owned.uid() };
            std::fs::set_permissions(socket, std::fs::Permissions::from_mode(0o600))?;
            if owned.uid() != directory.uid() { return Err(anyhow!("private directory owner mismatch")); }
            Ok((Self { inner, owner: owned.uid() }, generation))
        }

        pub fn owner(&self) -> u32 { self.owner }

        pub async fn accept(&mut self) -> std::io::Result<UnixStream> { Ok(self.inner.accept().await?.0) }
    }

    fn directory(socket: &Path) -> Result<std::fs::Metadata> {
        let parent = socket.parent().ok_or_else(|| anyhow!("private parent required"))?;
        let metadata = std::fs::symlink_metadata(parent)?;
        if !metadata.is_dir() || metadata.permissions().mode() & 0o777 != 0o700 || parent.canonicalize()? != parent {
            return Err(anyhow!("canonical private directory required"));
        }
        Ok(metadata)
    }

    pub fn peer(stream: &UnixStream) -> Result<Peer> {
        let cred = stream.peer_cred()?;
        Ok(Peer { owner: cred.uid(), pid: cred.pid() })
    }

    /// SIGTERM or SIGINT.
    pub async fn stopped() -> Result<()> {
        let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
        let mut interrupt = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())?;
        tokio::select! { _ = terminate.recv() => {}, _ = interrupt.recv() => {} }
        Ok(())
    }
}

#[cfg(windows)]
pub use windows::{peer, stopped, Listener};

#[cfg(windows)]
mod windows {
    use super::Peer;
    use anyhow::{anyhow, Context, Result};
    use std::{ffi::{c_void, OsStr, OsString}, os::windows::io::AsRawHandle, path::Path};
    use tokio::net::windows::named_pipe::{NamedPipeServer, ServerOptions};

    #[link(name = "kernel32")]
    extern "system" {
        fn GetNamedPipeClientProcessId(pipe: *mut c_void, id: *mut u32) -> i32;
        fn LocalFree(memory: *mut c_void) -> *mut c_void;
    }

    #[link(name = "advapi32")]
    extern "system" {
        fn ConvertStringSecurityDescriptorToSecurityDescriptorW(sddl: *const u16, revision: u32, descriptor: *mut *mut c_void, size: *mut u32) -> i32;
    }

    /// SECURITY_ATTRIBUTES
    #[repr(C)]
    struct SecurityAttributes { length: u32, descriptor: *mut c_void, inherit: i32 }

    /// A pipe lives in the pipe namespace, not in a directory.
    const PIPE: &str = r"\\.\pipe\";
    /// Full control for the creating account, SYSTEM and administrators, as the mode 0700
    /// directory admits the owner and root. The default DACL of a pipe would also grant
    /// read access to Everyone and the anonymous account.
    const DACL: &str = "D:P(A;;GA;;;SY)(A;;GA;;;BA)(A;;GA;;;CO)";

    /// A pipe leaves nothing behind when its listener is dropped.
    pub struct Generation;

    pub struct Listener { name: OsString, next: NamedPipeServer }

    impl Listener {
        pub fn check(socket: &Path) -> Result<()> {
            if !socket.to_string_lossy().starts_with(PIPE) { return Err(anyhow!("named pipe path required")); }
            Ok(())
        }

        pub fn bind(socket: &Path) -> Result<(Self, Generation)> {
            Self::check(socket)?;
            // The first instance fails when the name is taken: never adopt another generation.
            let next = instance(true, socket.as_os_str()).context("bind private core pipe")?;
            Ok((Self { name: socket.as_os_str().to_owned(), next }, Generation))
        }

        pub fn owner(&self) -> u32 { 0 }

        pub async fn accept(&mut self) -> std::io::Result<NamedPipeServer> {
            self.next.connect().await?;
            // A spare instance exists before the caller is served, so one that connects meanwhile is not turned away.
            let spare = instance(false, &self.name)?;
            Ok(std::mem::replace(&mut self.next, spare))
        }
    }

    /// Creates one instance of the pipe, private and closed to remote clients.
    fn instance(first: bool, name: &OsStr) -> std::io::Result<NamedPipeServer> {
        let dacl: Vec<u16> = DACL.encode_utf16().chain([0]).collect();
        let mut descriptor: *mut c_void = std::ptr::null_mut();
        // SAFETY: the kernel copies the descriptor during the call, which finishes before the memory is freed.
        unsafe {
            if ConvertStringSecurityDescriptorToSecurityDescriptorW(dacl.as_ptr(), 1, &mut descriptor, std::ptr::null_mut()) == 0 {
                return Err(std::io::Error::last_os_error());
            }
            let mut attributes = SecurityAttributes { length: std::mem::size_of::<SecurityAttributes>() as u32, descriptor, inherit: 0 };
            let mut options = ServerOptions::new();
            let created = options
                .first_pipe_instance(first)
                .reject_remote_clients(true)
                .create_with_security_attributes_raw(name, (&mut attributes as *mut SecurityAttributes).cast());
            LocalFree(descriptor);
            created
        }
    }

    pub fn peer(stream: &NamedPipeServer) -> Result<Peer> {
        let mut pid = 0;
        // SAFETY: the kernel writes one process id into `pid`.
        let answered = unsafe { GetNamedPipeClientProcessId(stream.as_raw_handle(), &mut pid) };
        if answered == 0 { return Err(std::io::Error::last_os_error().into()); }
        Ok(Peer { owner: 0, pid: Some(pid as i32) })
    }

    /// Ctrl+C or Ctrl+Break.
    pub async fn stopped() -> Result<()> {
        let mut interrupt = tokio::signal::windows::ctrl_c()?;
        let mut terminate = tokio::signal::windows::ctrl_break()?;
        tokio::select! { _ = interrupt.recv() => {}, _ = terminate.recv() => {} }
        Ok(())
    }
}
