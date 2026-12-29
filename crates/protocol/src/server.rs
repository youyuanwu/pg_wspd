use iceoryx2::{
    node::{Node, NodeState, NodeView},
    port::{BackpressureAction, server::Server as Port},
    prelude::{AllocationStrategy, CallbackProgression, PayloadHeader},
};

use super::*;

pub(super) type ServerPort<Q, R> = Port<ipc::Service, [u8], Q, [u8], R>;

pub(super) fn port<Q: Wire, R: Wire>(
    root: &Path,
    name: &str,
    max_reply: usize,
) -> io::Result<ServerPort<Q, R>> {
    factory(root, true, name)?
        .server_builder()
        .initial_max_slice_len(max_reply)
        .allocation_strategy(AllocationStrategy::Static)
        .max_loaned_responses_per_request(1)
        .override_response_preallocation(|required| required.min(MAX_CLIENTS + 1))
        .set_backpressure_handler(|_| BackpressureAction::DiscardDataAndFail)
        .create()
        .map_err(ipc_error)
}

pub(super) fn node_pid(
    config: &Config,
    id: iceoryx2::identifiers::UniqueNodeId,
) -> io::Result<Option<u32>> {
    let mut pid = None;
    Node::<ipc::Service>::list(config, |node| {
        if let NodeState::Alive(node) = node
            && *node.id() == id
            && node.details().is_some()
        {
            pid = Some(id.pid::<ipc::Service>().map(|pid| pid.value() as u32));
            return CallbackProgression::Stop;
        }
        CallbackProgression::Continue
    })
    .map_err(ipc_error)?;
    pid.transpose().map_err(ipc_error)
}

pub(super) fn encode_error(error: io::Error, buffer: &mut [u8]) -> (u32, usize) {
    let code = match error.kind() {
        ErrorKind::InvalidInput => INVALID,
        ErrorKind::UnexpectedEof => PAST_END,
        ErrorKind::StorageFull => FULL,
        ErrorKind::InvalidData => CORRUPT,
        ErrorKind::NotConnected => STALE,
        _ => IO,
    };
    let text = error.to_string();
    let len = text.floor_char_boundary(MAX_ERROR);
    buffer[..len].copy_from_slice(&text.as_bytes()[..len]);
    (code, len)
}

pub enum Operation<'a> {
    Stage { start: Start, grant: &'a mut Grant },
    Confirm { transition: u128 },
    PrepareResume { end: u64, ticket: u128 },
    Resume { end: u64, ticket: u128 },
    Attach,
    Status,
    Write { lsn: u64, bytes: &'a [u8] },
    Flush { through: u64 },
    Read { lsn: u64, out: &'a mut [u8] },
}

pub struct Server {
    port: ServerPort<Request, Reply>,
    identity: Identity,
    staging: Option<Config>,
    pending: bool,
    uploader: Option<u128>,
    buffer: Vec<u8>,
}

impl Server {
    pub fn bind(root: impl AsRef<Path>, identity: Identity) -> io::Result<Self> {
        if identity.generation == 0 {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "generation must be nonzero",
            ));
        }
        Self::open(root, identity)
    }

    pub fn bind_stage(root: impl AsRef<Path>) -> io::Result<Self> {
        Self::open(root, Identity::default())
    }

    fn open(root: impl AsRef<Path>, identity: Identity) -> io::Result<Self> {
        let port = port(root.as_ref(), NAMESPACE, MAX_PAYLOAD)?;
        Ok(Self {
            port,
            staging: (identity.generation == 0)
                .then(|| endpoint_config(root.as_ref()))
                .transpose()?,
            pending: false,
            identity,
            uploader: None,
            buffer: vec![0; MAX_PAYLOAD],
        })
    }

    /// Dispatch at most one request synchronously, without retaining a loan.
    pub fn serve_one(
        &mut self,
        handle: impl FnOnce(Operation<'_>) -> io::Result<Progress>,
    ) -> io::Result<bool> {
        let Some(active) = self.port.receive().map_err(ipc_error)? else {
            return Ok(false);
        };
        let request = *active.user_header();
        if !active.is_connected() {
            eprintln!(
                "WAL IPC requester disconnected before dispatch {}",
                request.id
            );
            return Ok(true);
        }
        let expected = if self.staging.is_some() && request.operation == STAGE {
            // Only the service can validate the durable previous generation.
            request.identity
        } else {
            self.identity
        };
        let mut grant = Grant::default();
        let result = request
            .decode(
                expected,
                self.port.id().value(),
                active.origin().value(),
                active.payload(),
                &mut self.buffer,
                &mut grant,
            )
            .and_then(|op| {
                let admitted = match &op {
                    Operation::Stage { start, .. } => {
                        if let Some(config) = &self.staging {
                            node_pid(config, active.header().node_id())? == Some(start.pid)
                        } else {
                            false
                        }
                    }
                    Operation::Confirm { .. } => {
                        self.pending && self.uploader == Some(request.client)
                    }
                    Operation::Write { .. }
                    | Operation::Flush { .. }
                    | Operation::PrepareResume { .. }
                        if self.staging.is_some() =>
                    {
                        !self.pending && self.uploader == Some(request.client)
                    }
                    Operation::Resume { .. } => {
                        self.staging.is_some()
                            && !self.pending
                            && self.uploader != Some(request.client)
                    }
                    _ => !self.pending,
                };
                if !admitted {
                    return Err(io::Error::new(
                        ErrorKind::NotConnected,
                        "WAL client not admitted for this generation",
                    ));
                }
                handle(op)
            });
        let mut reply = Reply {
            request,
            ..Default::default()
        };
        let len = match result {
            Ok(progress) => {
                if request.operation == STAGE {
                    self.identity = Identity {
                        store_id: grant.store_id,
                        generation: grant.generation,
                        ..expected
                    };
                    self.pending = true;
                    self.uploader = Some(request.client);
                    reply.grant = grant;
                } else if request.operation == CONFIRM {
                    self.pending = false;
                }
                reply.progress = progress;
                if request.operation == READ {
                    request.len as usize
                } else {
                    0
                }
            }
            Err(error) => {
                let (code, len) = encode_error(error, &mut self.buffer);
                reply.error = code;
                len
            }
        };
        if !active.is_connected() {
            eprintln!("WAL IPC requester disconnected before reply {}", request.id);
            return Ok(true);
        }
        let mut response = active.loan_slice(len).map_err(ipc_error)?;
        *response.user_header_mut() = reply;
        response.payload_mut().copy_from_slice(&self.buffer[..len]);
        if let Err(error) = response.send() {
            if active.is_connected() {
                return Err(ipc_error(error));
            }
            eprintln!(
                "WAL IPC lost reply {} after disconnect: {error}",
                request.id
            );
        }
        Ok(true)
    }
}

impl Request {
    fn decode<'a>(
        &self,
        identity: Identity,
        server: u128,
        client: u128,
        bytes: &'a [u8],
        buffer: &'a mut [u8],
        grant: &'a mut Grant,
    ) -> io::Result<Operation<'a>> {
        if self.server != server || self.client != client || self.identity != identity {
            return Err(io::Error::new(
                ErrorKind::NotConnected,
                "wrong WAL owner, generation or store identity",
            ));
        }
        let len = self.len as usize;
        if self.version != VERSION
            || self.id == 0
            || len > MAX_PAYLOAD
            || self.lsn.checked_add(len as u64).is_none()
        {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "invalid WAL request header",
            ));
        }
        let lsn = self.lsn;
        match (self.operation, len, bytes.len()) {
            (STAGE, 1..=1024, n) if n == len && lsn == 0 => {
                let start = Start::decode(bytes)?;
                if start.binding.stage.identity != identity {
                    return Err(io::Error::new(
                        ErrorKind::InvalidData,
                        "wrong staging identity",
                    ));
                }
                Ok(Operation::Stage { start, grant })
            }
            (CONFIRM, 16, 16) if lsn == 0 => Ok(Operation::Confirm {
                transition: u128::from_le_bytes(bytes.try_into().unwrap()),
            }),
            (PREPARE_RESUME | RESUME, 16, 16) if lsn != 0 && bytes != [0; 16] => {
                let ticket = u128::from_le_bytes(bytes.try_into().unwrap());
                if self.operation == PREPARE_RESUME {
                    Ok(Operation::PrepareResume { end: lsn, ticket })
                } else {
                    Ok(Operation::Resume { end: lsn, ticket })
                }
            }
            (ATTACH, 0, 0) if lsn == 0 => Ok(Operation::Attach),
            (STATUS, 0, 0) if lsn == 0 => Ok(Operation::Status),
            (FLUSH, 0, 0) => Ok(Operation::Flush { through: lsn }),
            (WRITE, 1.., n) if n == len => Ok(Operation::Write { lsn, bytes }),
            (READ, 1.., 0) => Ok(Operation::Read {
                lsn,
                out: &mut buffer[..len],
            }),
            _ => Err(io::Error::new(
                ErrorKind::InvalidInput,
                "invalid WAL operation or payload",
            )),
        }
    }
}

#[test]
fn reject_stale_or_malformed_requests_before_dispatch() {
    let mut buffer = [0; 4];
    let valid = Request {
        version: VERSION,
        id: 1,
        server: 12,
        client: 13,
        operation: WRITE,
        len: 1,
        ..Default::default()
    };
    for request in [
        Request {
            server: 11,
            ..valid
        },
        Request {
            client: 14,
            ..valid
        },
        Request {
            version: VERSION + 1,
            ..valid
        },
        Request {
            lsn: u64::MAX,
            ..valid
        },
        Request { len: 2, ..valid },
        Request {
            operation: FLUSH,
            ..valid
        },
        Request {
            operation: 99,
            ..valid
        },
    ] {
        assert!(
            request
                .decode(
                    valid.identity,
                    12,
                    13,
                    b"x",
                    &mut buffer,
                    &mut Grant::default()
                )
                .is_err()
        );
    }
}
