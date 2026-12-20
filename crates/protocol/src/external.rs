//! Segment protocol. This namespace never opens a v2 staging or append service.

use std::time::Duration;

use iceoryx2::prelude::PayloadHeader;
use serde::{Deserialize, Serialize};

use super::{client::Channel, *};

mod requester;
mod reservation;
pub(crate) mod wake;
pub use requester::{Client, Handoff};
pub use reservation::{Conversion, Inventory, NativeSegment, Pending};
pub use wake::{RECHECK, wait};

const NAME: &str = "pg_wspd/segments/v3";
const VERSION: u32 = 3;
const START: u32 = 10;
const PIN: u32 = 11;
const CHECKPOINTER: u32 = 12;
const REMOVE: u32 = 13;
const CHECK_EMPTY: u32 = 14;
const CONFIRM_RESERVATION: u32 = 15;
const VERIFY_IMPORT: u32 = 16;
const ACTIVATE: u32 = 17;
const UNALLOCATED: u32 = 7;
const MAX_REPLY: usize = MAX_PAYLOAD + MAX_PAYLOAD / 8;
const ORDINARY: Duration = Duration::from_secs(30);
const RECOVERY: Duration = Duration::from_secs(300);

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Binding {
    pub identity: Identity,
    pub device: u64,
    pub inode: u64,
    pub conversion_id: u128,
    pub start_lsn: u64,
    pub transition: u128,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending: Option<Pending>,
}

impl Binding {
    pub const FILE: &str = "external.binding";

    pub fn validate(&self) -> io::Result<()> {
        let id = self.identity;
        let fresh = id.generation == 0;
        if !id.valid_primary()
            || self.conversion_id == 0
            || (id.store_id == 0) != fresh
            || (self.transition == 0) != fresh
            || self.start_lsn == 0
            || !self.start_lsn.is_multiple_of(id.segment_size.into())
        {
            return Err(invalid("invalid external WAL binding"));
        }
        if let Some(source) = self.pending
            && (source.checkpoint < self.start_lsn
                || source.checkpoint - self.start_lsn >= u64::from(id.segment_size)
                || source.end <= source.checkpoint
                || source
                    .end
                    .checked_next_multiple_of(id.segment_size.into())
                    .is_none()
                || source.end - source.checkpoint > u64::from(id.block_size))
        {
            return Err(invalid("invalid pending WAL checkpoint range"));
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Start {
    pub binding: Binding,
    pub pid: u32,
    pub reset: bool,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, ZeroCopySend, Serialize, Deserialize)]
#[repr(C)]
pub struct Snapshot {
    pub id: u64,
    pub first_segno: u64,
    pub next_segno: u64,
    /// Zero only for the initial empty image.
    pub through: u64,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, ZeroCopySend)]
#[repr(C)]
struct Header {
    base: Request,
    snapshot: u64,
    token: u128,
    offset: u32,
    zero_suffix: u32,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, ZeroCopySend)]
#[repr(C)]
pub struct Completion {
    pub snapshot: Snapshot,
    pub grant: Grant,
    pub ticket: u128,
    pub checkpointer_ticket: u128,
    pub deferred: u32,
}

#[derive(Clone, Copy, Debug, Default, ZeroCopySend)]
#[repr(C)]
struct Response {
    request: Header,
    result: Completion,
    error: u32,
}

pub struct Context {
    pub client: u128,
    pub identity: Identity,
    pub snapshot: u64,
}

pub enum Operation<'a> {
    CheckEmpty {
        required: u64,
    },
    Start(Start),
    Confirm {
        transition: u128,
        reservation: bool,
    },
    VerifyImport {
        conversion_id: u128,
        end: u64,
        checksum: u32,
    },
    Activate {
        conversion_id: u128,
    },
    Attach,
    Checkpointer {
        ticket: u128,
    },
    Pin {
        ticket: u128,
    },
    Status,
    Resume {
        ticket: u128,
        protect_before: u64,
    },
    Write {
        segno: u64,
        offset: u32,
        bytes: &'a [u8],
        zero_suffix: u32,
    },
    Flush {
        through: u64,
    },
    Remove {
        segno: u64,
    },
    Read {
        segno: u64,
        offset: u32,
        out: &'a mut [u8],
        coverage: &'a mut [u8],
    },
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(ErrorKind::InvalidInput, message)
}

impl Header {
    fn check_range(&self) -> io::Result<()> {
        if matches!(self.base.operation, READ | WRITE) {
            let id = self.base.identity;
            let end = u64::from(self.offset) + u64::from(self.base.len);
            if !id.valid_primary()
                || self.base.lsn.checked_mul(id.segment_size.into()).is_none()
                || end > u64::from(id.segment_size)
                || (self.zero_suffix != 0
                    && end + u64::from(self.zero_suffix)
                        != end.next_multiple_of(id.block_size.into()))
            {
                return Err(invalid("invalid external WAL segment range"));
            }
        }
        Ok(())
    }

    fn decode<'a>(&self, bytes: &'a [u8], buffer: &'a mut [u8]) -> io::Result<Operation<'a>> {
        let Request {
            operation,
            identity,
            lsn,
            len,
            id,
            version,
            ..
        } = self.base;
        let len = len as usize;
        let offset = self.offset;
        let token = self.token;
        if id == 0
            || version != VERSION
            || len > MAX_PAYLOAD
            || (!matches!(operation, START | CHECK_EMPTY)
                && (identity.generation == 0 || identity.store_id == 0))
            || (operation != WRITE && self.zero_suffix != 0)
            || (!matches!(operation, READ | WRITE) && offset != 0)
            || (matches!(
                operation,
                PIN | RESUME
                    | CONFIRM
                    | CONFIRM_RESERVATION
                    | CHECKPOINTER
                    | VERIFY_IMPORT
                    | ACTIVATE
            ) != (token != 0))
            || (!matches!(operation, READ | PIN | RESUME | VERIFY_IMPORT | ACTIVATE)
                && self.snapshot != 0)
            || (matches!(operation, PIN | RESUME | VERIFY_IMPORT | ACTIVATE) && self.snapshot == 0)
        {
            return Err(invalid("invalid external WAL header"));
        }
        self.check_range()?;
        match (operation, len, bytes.len()) {
            (CHECK_EMPTY, 0, 0)
                if lsn != 0
                    && identity.valid_primary()
                    && lsn.is_multiple_of(identity.segment_size.into())
                    && identity.generation == 0
                    && identity.store_id == 0 =>
            {
                Ok(Operation::CheckEmpty { required: lsn })
            }
            (START, 1..=1024, n) if n == len && lsn == 0 => {
                let start: Start =
                    serde_json::from_slice(bytes).map_err(|_| invalid("invalid WAL start"))?;
                start.binding.validate()?;
                if identity != start.binding.identity || start.pid == 0 {
                    return Err(invalid("invalid external WAL claim"));
                }
                Ok(Operation::Start(start))
            }
            (CONFIRM | CONFIRM_RESERVATION, 0, 0) if lsn == 0 => Ok(Operation::Confirm {
                transition: token,
                reservation: operation == CONFIRM_RESERVATION,
            }),
            (VERIFY_IMPORT, 4, 4) => Ok(Operation::VerifyImport {
                conversion_id: token,
                end: lsn,
                checksum: u32::from_le_bytes(bytes.try_into().unwrap()),
            }),
            (ACTIVATE, 0, 0) if lsn == 0 => Ok(Operation::Activate {
                conversion_id: token,
            }),
            (ATTACH, 0, 0) if lsn == 0 => Ok(Operation::Attach),
            (CHECKPOINTER, 0, 0) if lsn == 0 => Ok(Operation::Checkpointer { ticket: token }),
            (STATUS, 0, 0) if lsn == 0 => Ok(Operation::Status),
            (PIN, 0, 0) if lsn == 0 => Ok(Operation::Pin { ticket: token }),
            (RESUME, 0, 0) => Ok(Operation::Resume {
                ticket: token,
                protect_before: lsn,
            }),
            (FLUSH, 0, 0) => Ok(Operation::Flush { through: lsn }),
            (REMOVE, 0, 0) if lsn != 0 => Ok(Operation::Remove { segno: lsn }),
            (WRITE, 1.., n) if n == len => Ok(Operation::Write {
                segno: lsn,
                offset,
                bytes,
                zero_suffix: self.zero_suffix,
            }),
            (READ, 1.., 0) => {
                let (out, rest) = buffer.split_at_mut(len);
                let coverage = &mut rest[..len.div_ceil(8)];
                coverage.fill(0);
                Ok(Operation::Read {
                    segno: lsn,
                    offset,
                    out,
                    coverage,
                })
            }
            _ => Err(invalid("invalid external WAL operation or payload")),
        }
    }
}

pub struct Server {
    port: server::ServerPort<Header, Response>,
    listener: wake::Listener,
    config: Config,
    buffer: Vec<u8>,
}

impl Server {
    pub fn bind(root: &Path) -> io::Result<Self> {
        Ok(Self {
            config: endpoint_config(root)?,
            listener: wake::Listener::bind(root)?,
            port: server::port(root, NAME, MAX_REPLY)?,
            buffer: vec![0; MAX_REPLY],
        })
    }

    pub fn wait(&self) -> io::Result<()> {
        self.listener.wait()
    }

    pub fn serve_one(
        &mut self,
        handle: impl FnOnce(Context, Operation<'_>) -> io::Result<Completion>,
    ) -> io::Result<bool> {
        let Some(active) = self.port.receive().map_err(ipc_error)? else {
            return Ok(false);
        };
        if !active.is_connected() {
            eprintln!("external WAL requester disconnected before dispatch");
            return Ok(true);
        }
        let request = *active.user_header();
        let base = request.base;
        let result = (|| {
            if base.server != self.port.id().value() || base.client != active.origin().value() {
                return Err(io::Error::new(
                    ErrorKind::NotConnected,
                    "wrong external WAL port",
                ));
            }
            let op = request.decode(active.payload(), &mut self.buffer)?;
            if let Operation::Start(start) = &op
                && server::node_pid(&self.config, active.header().node_id())? != Some(start.pid)
            {
                return Err(io::Error::new(
                    ErrorKind::NotConnected,
                    "external WAL claimant PID mismatch",
                ));
            }
            handle(
                Context {
                    client: base.client,
                    identity: base.identity,
                    snapshot: request.snapshot,
                },
                op,
            )
        })();
        let mut reply = Response {
            request,
            ..Default::default()
        };
        let len = match result {
            Ok(result) => {
                reply.result = result;
                if base.operation == READ {
                    let n = base.len as usize;
                    n + n.div_ceil(8)
                } else {
                    0
                }
            }
            Err(e) if base.operation == READ && e.kind() == ErrorKind::NotFound => {
                reply.error = UNALLOCATED;
                0
            }
            Err(e) => {
                let (code, len) = server::encode_error(e, &mut self.buffer);
                reply.error = code;
                len
            }
        };
        // A lost mutation reply is not a cancellation. Stop serving this
        // generation rather than admitting unrelated writes after ambiguity.
        if !active.is_connected() {
            if reply.error != 0 || matches!(base.operation, ATTACH | STATUS | READ | CHECK_EMPTY) {
                eprintln!("external WAL requester disconnected before reply");
                return Ok(true);
            }
            return Err(io::Error::new(
                ErrorKind::NotConnected,
                "lost external WAL requester after dispatch",
            ));
        }
        let mut response = active.loan_slice(len).map_err(ipc_error)?;
        *response.user_header_mut() = reply;
        response.payload_mut().copy_from_slice(&self.buffer[..len]);
        response.send().map_err(ipc_error)?;
        self.listener.notify(active.origin().value())?;
        Ok(true)
    }
}
