use iceoryx2::{
    port::{BackpressureAction, server::Server as Port},
    prelude::AllocationStrategy,
};

use super::*;

pub enum Operation<'a> {
    Stage { stage: Stage, mode: StageMode },
    Attach,
    Status,
    Write { lsn: u64, bytes: &'a [u8] },
    Flush { through: u64 },
    Read { lsn: u64, out: &'a mut [u8] },
}

pub struct Server {
    port: Port<ipc::Service, [u8], Request, [u8], Reply>,
    identity: Identity,
    uploader: Option<u128>,
    buffer: Vec<u8>,
}

impl Server {
    pub fn server_id(&self) -> u128 {
        self.port.id().value()
    }

    pub fn bind(root: impl AsRef<Path>, identity: Identity) -> io::Result<Self> {
        if identity.generation == 0 {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "generation must be nonzero",
            ));
        }
        Self::open(root, identity)
    }

    pub fn bind_stage(root: impl AsRef<Path>, store_id: u64) -> io::Result<Self> {
        if store_id == 0 {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "invalid staging store ID",
            ));
        }
        Self::open(
            root,
            Identity {
                store_id,
                ..Default::default()
            },
        )
    }

    fn open(root: impl AsRef<Path>, identity: Identity) -> io::Result<Self> {
        let port = factory(root.as_ref(), true)?
            .server_builder()
            .initial_max_slice_len(MAX_PAYLOAD)
            .allocation_strategy(AllocationStrategy::Static)
            .max_loaned_responses_per_request(1)
            .override_response_preallocation(|required| required.min(MAX_CLIENTS + 1))
            .set_backpressure_handler(|_| BackpressureAction::DiscardDataAndFail)
            .create()
            .map_err(ipc_error)?;
        Ok(Self {
            port,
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
        let mut expected = self.identity;
        if expected.generation == 0 && expected.system_id == 0 && request.operation == STAGE {
            expected = Identity {
                store_id: expected.store_id,
                generation: 0,
                ..request.identity
            };
        }
        let result = request
            .decode(
                expected,
                self.port.id().value(),
                active.origin().value(),
                active.payload(),
                &mut self.buffer,
            )
            .and_then(|op| {
                if expected.generation == 0
                    && matches!(op, Operation::Write { .. } | Operation::Flush { .. })
                    && self.uploader != Some(request.client)
                {
                    return Err(io::Error::new(
                        ErrorKind::NotConnected,
                        "not the staging client",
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
                    self.identity = expected;
                    self.uploader = Some(request.client);
                }
                reply.progress = progress;
                if request.operation == READ {
                    request.len as usize
                } else {
                    0
                }
            }
            Err(error) => {
                reply.error = match error.kind() {
                    ErrorKind::InvalidInput => INVALID,
                    ErrorKind::UnexpectedEof => PAST_END,
                    ErrorKind::StorageFull => FULL,
                    ErrorKind::InvalidData => CORRUPT,
                    ErrorKind::NotConnected => STALE,
                    _ => IO,
                };
                let text = error.to_string();
                let len = text.floor_char_boundary(MAX_ERROR);
                self.buffer[..len].copy_from_slice(&text.as_bytes()[..len]);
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
            (STAGE, 1..=1024, n) if n == len && identity.generation == 0 => {
                let stage = Stage::decode(bytes)?;
                if stage.identity != identity {
                    return Err(io::Error::new(
                        ErrorKind::InvalidData,
                        "wrong staging identity",
                    ));
                }
                let mode = match lsn {
                    0 => StageMode::Create,
                    1 => StageMode::Continue,
                    2 => StageMode::Verify,
                    _ => {
                        return Err(io::Error::new(
                            ErrorKind::InvalidInput,
                            "invalid staging mode",
                        ));
                    }
                };
                Ok(Operation::Stage { stage, mode })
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
                .decode(valid.identity, 12, 13, b"x", &mut buffer)
                .is_err()
        );
    }
}
