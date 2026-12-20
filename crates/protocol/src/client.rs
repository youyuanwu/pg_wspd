use std::{
    os::{
        fd::{AsFd, BorrowedFd},
        unix::net::UnixDatagram,
    },
    thread,
    time::{Duration, Instant},
};

use iceoryx2::{
    port::{BackpressureAction, client::Client as Port},
    prelude::{AllocationStrategy, CallbackProgression, PortFactory as _},
    service::port_factory::client::ClientCreateError,
};

use super::*;

/// A synchronous, process-local client. Never reconnect or replay on timeout.
pub struct Client {
    channel: Channel<Request, Reply>,
    wait: fn(Duration) -> io::Result<()>,
    identity: Identity,
    timeout: Duration,
}

pub(super) enum Wait<'a> {
    Poll(fn(Duration) -> io::Result<()>),
    Notify(
        &'a UnixDatagram,
        fn(BorrowedFd<'_>, Duration) -> io::Result<()>,
    ),
}

pub(super) struct Channel<Q: Wire, R: Wire> {
    port: Port<ipc::Service, [u8], Q, [u8], R>,
    service: Factory<Q, R>,
    pub server: u128,
    watch: Option<ProcessWatch>,
    sequence: u64,
    fenced: bool,
}

fn owner<Q: Wire, R: Wire>(service: &Factory<Q, R>) -> io::Result<u128> {
    let mut id = None;
    service.dynamic_config().list_servers(|details| {
        id = Some(details.server_id.value());
        CallbackProgression::Stop
    });
    id.ok_or_else(|| io::Error::new(ErrorKind::NotConnected, "no WAL storage owner"))
}

fn remaining(deadline: Instant) -> io::Result<Duration> {
    deadline
        .checked_duration_since(Instant::now())
        .filter(|time| !time.is_zero())
        .ok_or_else(|| io::Error::new(ErrorKind::TimedOut, "WAL IPC response timed out"))
}

impl Client {
    pub fn connect(
        root: impl AsRef<Path>,
        identity: Identity,
        timeout: Duration,
    ) -> io::Result<Self> {
        Self::connect_with_wait(root, identity, timeout, None, |remaining| {
            thread::sleep(remaining.min(Duration::from_micros(100)));
            Ok(())
        })
    }

    /// Pin an optional server incarnation before sending even the attach.
    /// The wait function must return periodically to poll for a response.
    pub fn connect_with_wait(
        root: impl AsRef<Path>,
        identity: Identity,
        timeout: Duration,
        expected_server: Option<u128>,
        wait: fn(Duration) -> io::Result<()>,
    ) -> io::Result<Self> {
        let mut client = Self::open(root, identity, timeout, expected_server, wait)?;
        client.exchange(ATTACH, 0, &[], &mut [])?;
        Ok(client)
    }

    /// Publish the grant locally before confirming it on this same port.
    pub fn stage(
        root: impl AsRef<Path>,
        start: Start,
        timeout: Duration,
        expected_server: Option<u128>,
        wait: fn(Duration) -> io::Result<()>,
        persist: impl FnOnce(Binding) -> io::Result<()>,
    ) -> io::Result<(Self, Progress, Binding)> {
        start.binding.validate(start.mode == StageMode::Create)?;
        let stage = start.binding.stage;
        let mut client = Self::open(root, stage.identity, timeout, expected_server, wait)?;
        let (progress, grant) = client.exchange(STAGE, 0, &serde_json::to_vec(&start)?, &mut [])?;
        if grant.store_id == 0
            || grant.transition == 0
            || grant.transition == start.binding.transition
            || (stage.identity.store_id != 0 && stage.identity.store_id != grant.store_id)
            || stage.identity.generation.checked_add(1) != Some(grant.generation)
            || progress.start_lsn != stage.start()
            || progress.written_end > stage.end
            || (start.mode == StageMode::Create && progress.written_end != stage.start())
            || (start.mode == StageMode::Verify && progress.durable_end != stage.end)
        {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                "wrong staged WAL range",
            ));
        }
        client.identity.store_id = grant.store_id;
        client.identity.generation = grant.generation;
        let binding = Binding {
            stage: Stage {
                identity: client.identity,
                ..stage
            },
            transition: grant.transition,
        };
        persist(binding)?;
        let (confirmed, _) =
            client.exchange(CONFIRM, 0, &grant.transition.to_le_bytes(), &mut [])?;
        if confirmed != progress {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                "WAL changed during ownership transfer",
            ));
        }
        Ok((client, progress, binding))
    }

    pub fn identity(&self) -> Identity {
        self.identity
    }

    fn open(
        root: impl AsRef<Path>,
        identity: Identity,
        timeout: Duration,
        expected_server: Option<u128>,
        wait: fn(Duration) -> io::Result<()>,
    ) -> io::Result<Self> {
        if timeout.is_zero() || Instant::now().checked_add(timeout).is_none() {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "invalid WAL IPC timeout",
            ));
        }
        Ok(Self {
            channel: Channel::open(root.as_ref(), NAMESPACE, expected_server)?,
            wait,
            identity,
            timeout,
        })
    }

    pub fn server_id(&self) -> u128 {
        self.channel.server
    }

    pub fn status(&mut self) -> io::Result<Progress> {
        Ok(self.exchange(STATUS, 0, &[], &mut [])?.0)
    }

    pub fn write(&mut self, lsn: u64, bytes: &[u8]) -> io::Result<()> {
        self.exchange(WRITE, lsn, bytes, &mut []).map(|_| ())
    }

    pub fn flush(&mut self, through: u64) -> io::Result<u64> {
        Ok(self.exchange(FLUSH, through, &[], &mut [])?.0.durable_end)
    }

    pub fn read(&mut self, lsn: u64, out: &mut [u8]) -> io::Result<()> {
        self.exchange(READ, lsn, &[], out).map(|_| ())
    }

    /// The uploader hands off a one-use ticket to the startup process.
    pub fn prepare_resume(&mut self, stage: &Stage, ticket: u128) -> io::Result<()> {
        self.checkpoint_exchange(PREPARE_RESUME, stage, ticket)
    }

    /// Staging supports only a complete checkpoint at the exact snapshot end.
    pub fn resume_checkpoint(&mut self, stage: &Stage, ticket: u128) -> io::Result<()> {
        self.checkpoint_exchange(RESUME, stage, ticket)
    }

    fn checkpoint_exchange(&mut self, op: u32, stage: &Stage, ticket: u128) -> io::Result<()> {
        if self.identity != stage.identity || stage.identity.segment_size == 0 || ticket == 0 {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "invalid checkpoint handoff",
            ));
        }
        let (progress, _) = self.exchange(op, stage.end, &ticket.to_le_bytes(), &mut [])?;
        self.check_snapshot(stage, progress)
    }

    /// Unlike live reads, a completed staging snapshot must not move.
    pub fn read_staged(&mut self, stage: &Stage, lsn: u64, out: &mut [u8]) -> io::Result<()> {
        if self.identity != stage.identity
            || stage.identity.segment_size == 0
            || lsn < stage.start()
            || out.len() as u64 > stage.end.saturating_sub(lsn)
        {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "read outside bound WAL snapshot",
            ));
        }
        let (progress, _) = self.exchange(READ, lsn, &[], out)?;
        self.check_snapshot(stage, progress)
    }

    fn check_snapshot(&mut self, stage: &Stage, progress: Progress) -> io::Result<()> {
        if progress.start_lsn != stage.start()
            || progress.written_end != stage.end
            || progress.durable_end != stage.end
        {
            self.channel.fenced = true;
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                "staged WAL range changed during recovery",
            ));
        }
        Ok(())
    }

    fn exchange(
        &mut self,
        operation: u32,
        lsn: u64,
        bytes: &[u8],
        out: &mut [u8],
    ) -> io::Result<(Progress, Grant)> {
        let len = bytes.len().max(out.len());
        if len > MAX_PAYLOAD
            || (matches!(operation, WRITE | READ) && len == 0)
            || lsn.checked_add(len as u64).is_none()
        {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "invalid WAL IPC range",
            ));
        }

        let header = self
            .channel
            .header(VERSION, self.identity, operation, lsn, len)?;
        let wake = Wait::Poll(self.wait);
        self.channel
            .exchange(header, bytes, self.timeout, wake, |reply, payload| {
                if reply.request != header {
                    return Err(io::Error::new(
                        ErrorKind::InvalidData,
                        "mismatched WAL IPC reply",
                    ));
                }
                let p = reply.progress;
                if reply.error != 0 {
                    if p != Progress::default() {
                        return Err(io::Error::new(
                            ErrorKind::InvalidData,
                            "invalid WAL IPC error",
                        ));
                    }
                    return Err(remote_error(reply.error, payload));
                }
                if payload.len() != out.len()
                    || p.start_lsn > p.durable_end
                    || p.durable_end > p.written_end
                    || (operation == WRITE && p.written_end != lsn + len as u64)
                    || (operation == FLUSH && p.durable_end < lsn)
                    || (operation == READ
                        && (lsn < p.start_lsn || lsn + len as u64 > p.written_end))
                {
                    return Err(io::Error::new(
                        ErrorKind::InvalidData,
                        "invalid WAL IPC completion",
                    ));
                }
                out.copy_from_slice(payload);
                Ok((p, reply.grant))
            })
    }
}

pub(super) fn remote_error(code: u32, payload: &[u8]) -> io::Error {
    if payload.is_empty() || payload.len() > MAX_ERROR {
        return io::Error::new(ErrorKind::InvalidData, "invalid WAL IPC error");
    }
    let Ok(message) = std::str::from_utf8(payload) else {
        return io::Error::new(ErrorKind::InvalidData, "invalid WAL IPC error text");
    };
    let kind = match code {
        INVALID => ErrorKind::InvalidInput,
        PAST_END => ErrorKind::UnexpectedEof,
        FULL => ErrorKind::StorageFull,
        CORRUPT => ErrorKind::InvalidData,
        STALE => ErrorKind::NotConnected,
        IO => ErrorKind::Other,
        _ => return io::Error::new(ErrorKind::InvalidData, "unknown WAL IPC error"),
    };
    io::Error::new(kind, message.to_owned())
}

impl<Q: Wire, R: Wire> Channel<Q, R> {
    pub fn id(&self) -> u128 {
        self.port.id().value()
    }

    pub fn open(root: &Path, name: &str, expected_server: Option<u128>) -> io::Result<Self> {
        let service = factory(root, false, name)?;
        let server = owner(&service)?;
        if expected_server.is_some_and(|expected| expected != server) {
            return Err(io::Error::new(
                ErrorKind::NotConnected,
                "WAL storage owner changed",
            ));
        }
        let port = service
            .client_builder()
            .initial_max_slice_len(MAX_PAYLOAD)
            .allocation_strategy(AllocationStrategy::Static)
            .max_active_requests(1)
            .set_backpressure_handler(|_| BackpressureAction::DiscardDataAndFail)
            .create()
            .map_err(|e| match e {
                ClientCreateError::ExceedsMaxSupportedClients => {
                    io::Error::new(ErrorKind::WouldBlock, "WAL IPC client limit reached")
                }
                other => ipc_error(other),
            })?;
        Ok(Self {
            port,
            service,
            server,
            watch: None,
            sequence: 0,
            fenced: false,
        })
    }

    pub fn watch_server(&mut self, root: &Path) -> io::Result<()> {
        let mut node = None;
        self.service.dynamic_config().list_servers(|details| {
            if details.server_id.value() == self.server {
                node = Some(details.node_id);
            }
            CallbackProgression::Stop
        });
        let missing = || io::Error::new(ErrorKind::NotConnected, "external WAL server disappeared");
        let pid = server::node_pid(&endpoint_config(root)?, node.ok_or_else(missing)?)?
            .ok_or_else(missing)?;
        self.watch = Some(ProcessWatch::open(pid)?);
        Ok(())
    }

    pub fn header(
        &mut self,
        version: u32,
        identity: Identity,
        operation: u32,
        lsn: u64,
        len: usize,
    ) -> io::Result<Request> {
        if self.fenced {
            return Err(io::Error::new(
                ErrorKind::NotConnected,
                "WAL IPC client is fenced",
            ));
        }
        self.sequence = self
            .sequence
            .checked_add(1)
            .ok_or_else(|| io::Error::other("WAL request ID exhausted"))?;
        Ok(Request {
            version,
            identity,
            operation,
            lsn,
            len: len as u32,
            server: self.server,
            client: self.id(),
            id: self.sequence,
        })
    }

    pub fn exchange<T>(
        &mut self,
        header: Q,
        bytes: &[u8],
        timeout: Duration,
        wake: Wait<'_>,
        complete: impl FnOnce(&R, &[u8]) -> io::Result<T>,
    ) -> io::Result<T> {
        // A send or wait failure is ambiguous. Never reuse this port after one.
        self.fenced = true;
        let deadline = Instant::now()
            .checked_add(timeout)
            .ok_or_else(|| io::Error::new(ErrorKind::InvalidInput, "WAL deadline overflow"))?;
        // list_servers allocates a fresh snapshot. External clients already
        // pin the service process at attach; both endpoints check the port
        // ID on every exchange, including a replacement racing this check.
        let present = match &self.watch {
            Some(watch) => watch.alive()? && self.service.dynamic_config().number_of_servers() == 1,
            None => owner(&self.service)? == self.server,
        };
        if !present {
            return Err(io::Error::new(
                ErrorKind::NotConnected,
                "WAL storage owner changed",
            ));
        }
        let mut loan = self.port.loan_slice(bytes.len()).map_err(ipc_error)?;
        *loan.user_header_mut() = header;
        loan.payload_mut().copy_from_slice(bytes);
        remaining(deadline)?;
        let pending = loan.send().map_err(ipc_error)?;
        if pending.number_of_server_connections() != 1 {
            return Err(io::Error::new(
                ErrorKind::NotConnected,
                "WAL request has no unique owner",
            ));
        }
        if let Wait::Notify(socket, _) = wake {
            external::wake::notify(socket)?;
        }
        loop {
            remaining(deadline)?;
            // Consume an old hint before checking the queue, never between
            // an empty receive and sleep: a concurrent reply must wake us.
            if let Wait::Notify(socket, _) = wake {
                external::wake::receive(socket)?;
            }
            // A disconnected server can still have a final reply queued.
            let connected = pending.is_connected();
            if let Some(response) = pending.receive().map_err(ipc_error)? {
                remaining(deadline)?;
                if response.origin().value() != self.server {
                    return Err(io::Error::new(
                        ErrorKind::InvalidData,
                        "mismatched WAL IPC reply",
                    ));
                }
                let result = complete(response.user_header(), response.payload());
                self.fenced = result.as_ref().is_err_and(|e| {
                    !matches!(
                        e.kind(),
                        ErrorKind::InvalidInput
                            | ErrorKind::UnexpectedEof
                            | ErrorKind::StorageFull
                            | ErrorKind::NotFound
                    )
                });
                return result;
            }
            if !connected || !self.watch.as_ref().map_or(Ok(true), ProcessWatch::alive)? {
                return Err(io::Error::new(
                    ErrorKind::NotConnected,
                    "WAL service disconnected",
                ));
            }
            let left = remaining(deadline)?;
            match wake {
                Wait::Poll(wait) => wait(left)?,
                Wait::Notify(socket, wait) => wait(socket.as_fd(), left)?,
            }
        }
    }
}
