//! One outstanding WAL operation per client, addressed to one service incarnation.

use std::{
    collections::hash_map::DefaultHasher,
    fmt::Display,
    fs,
    hash::{Hash, Hasher},
    io::{self, ErrorKind},
    os::unix::{ffi::OsStrExt, fs::MetadataExt},
    path::Path,
};

use iceoryx2::{
    config::Config,
    node::NodeBuilder,
    prelude::{FileName, SemanticString, SignalHandlingMode, ZeroCopySend, ipc},
    service::{port_factory::request_response::PortFactory, service_name::ServiceName},
};

mod client;
pub mod external;
mod process;
mod server;
mod stage;
pub use client::Client;
pub use process::ProcessWatch;
pub use server::{Operation, Server};
pub use stage::{Binding, Grant, Stage, StageMode, Start, load_record, publish_record};

pub const MAX_PAYLOAD: usize = 64 * 1024;
// Allow the default PG19 backend and auxiliary process slots on one service.
pub const MAX_CLIENTS: usize = 192;
const MAX_ERROR: usize = 1024;
const VERSION: u32 = 2;
const NAMESPACE: &str = "pg_wspd/wal/v2";

// Only plain integer fields cross the shared-memory boundary. In particular,
// untrusted operation and result tags are not Rust enum discriminants.
#[derive(
    Clone, Copy, Debug, Default, Eq, PartialEq, ZeroCopySend, serde::Serialize, serde::Deserialize,
)]
#[repr(C)]
pub struct Identity {
    pub store_id: u128,
    pub system_id: u64,
    pub generation: u64,
    pub timeline: u32,
    pub segment_size: u32,
    pub block_size: u32,
}

impl Identity {
    fn valid_primary(&self) -> bool {
        self.system_id != 0
            && self.timeline == 1
            && self.segment_size.is_power_of_two()
            && (1 << 20..=1 << 30).contains(&self.segment_size)
            && self.block_size.is_power_of_two()
            && (1024..=65536).contains(&self.block_size)
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, ZeroCopySend)]
#[repr(C)]
pub struct Progress {
    pub start_lsn: u64,
    pub written_end: u64,
    pub durable_end: u64,
}

const ATTACH: u32 = 1;
const STATUS: u32 = 2;
const WRITE: u32 = 3;
const FLUSH: u32 = 4;
const READ: u32 = 5;
const STAGE: u32 = 6;
const CONFIRM: u32 = 7;
const PREPARE_RESUME: u32 = 8;
const RESUME: u32 = 9;

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, ZeroCopySend)]
#[repr(C)]
struct Request {
    server: u128,
    client: u128,
    identity: Identity,
    id: u64,
    lsn: u64,
    version: u32,
    operation: u32,
    len: u32,
}

#[derive(Clone, Copy, Debug, Default, ZeroCopySend)]
#[repr(C)]
struct Reply {
    request: Request,
    progress: Progress,
    grant: Grant,
    error: u32,
}

const INVALID: u32 = 1;
const PAST_END: u32 = 2;
const FULL: u32 = 3;
const CORRUPT: u32 = 4;
const STALE: u32 = 5;
const IO: u32 = 6;

type Factory<Q, R> = PortFactory<ipc::Service, [u8], Q, [u8], R>;
trait Wire: ZeroCopySend + std::fmt::Debug + Default + Copy {}
impl<T: ZeroCopySend + std::fmt::Debug + Default + Copy> Wire for T {}

fn ipc_error(e: impl Display) -> io::Error {
    io::Error::other(format!("WAL IPC: {e}"))
}

/// Resolve the iceoryx2 domain for a private, same-user IPC directory.
pub fn endpoint_config(root: &Path) -> io::Result<Config> {
    let meta = fs::symlink_metadata(root)?;
    if !root.is_absolute()
        || !meta.is_dir()
        || meta.mode() & 0o077 != 0
        || meta.uid() != unsafe { libc::geteuid() }
    {
        return Err(io::Error::new(
            ErrorKind::PermissionDenied,
            "IPC directory must be absolute, private and owned by this user",
        ));
    }
    let root = root.canonicalize()?;
    let mut hash = DefaultHasher::new();
    (root.as_path(), meta.dev(), meta.ino()).hash(&mut hash);
    let mut config = Config::default();
    config.global.set_root_path(
        &iceoryx2::prelude::Path::new(root.as_os_str().as_bytes()).map_err(ipc_error)?,
    );
    config.global.prefix =
        FileName::new(format!("wspd_{:016x}_", hash.finish()).as_bytes()).map_err(ipc_error)?;
    Ok(config)
}

fn factory<Q: Wire, R: Wire>(root: &Path, create: bool, name: &str) -> io::Result<Factory<Q, R>> {
    let config = endpoint_config(root)?;
    let node = NodeBuilder::new()
        .config(&config)
        .signal_handling_mode(SignalHandlingMode::Disabled)
        .create::<ipc::Service>()
        .map_err(ipc_error)?;
    let name: ServiceName = name.try_into().map_err(ipc_error)?;
    let builder = node
        .service_builder(&name)
        .request_response::<[u8], [u8]>()
        .request_user_header::<Q>()
        .response_user_header::<R>()
        .enable_safe_overflow_for_requests(false)
        .enable_safe_overflow_for_responses(false)
        .enable_fire_and_forget_requests(false)
        .max_servers(1)
        .max_clients(MAX_CLIENTS)
        .max_nodes(MAX_CLIENTS + 2)
        .max_active_requests_per_client(1)
        .max_loaned_requests(1)
        .max_response_buffer_size(1)
        .max_borrowed_responses_per_pending_response(1);
    if create {
        builder.open_or_create().map_err(ipc_error)
    } else {
        builder
            .open()
            .map_err(|e| io::Error::new(ErrorKind::ConnectionRefused, e.to_string()))
    }
}
