use std::{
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
    port: Port<ipc::Service, [u8], Request, [u8], Reply>,
    service: Factory,
    identity: Identity,
    server: u128,
    timeout: Duration,
    wait: fn(Duration) -> io::Result<()>,
    sequence: u64,
    fenced: bool,
}

fn owner(service: &Factory) -> io::Result<u128> {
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

    pub fn stage(
        root: impl AsRef<Path>,
        stage: Stage,
        mode: StageMode,
        timeout: Duration,
        expected_server: Option<u128>,
        wait: fn(Duration) -> io::Result<()>,
    ) -> io::Result<(Self, Progress)> {
        let mut client = Self::open(root, stage.identity, timeout, expected_server, wait)?;
        let progress =
            client.exchange(STAGE, mode as u64, &serde_json::to_vec(&stage)?, &mut [])?;
        if progress.start_lsn != stage.start()
            || progress.written_end > stage.end
            || (mode == StageMode::Create && progress.written_end != stage.start())
            || (mode == StageMode::Verify && progress.durable_end != stage.end)
        {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                "wrong staged WAL range",
            ));
        }
        Ok((client, progress))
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
        let service = factory(root.as_ref(), false)?;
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
            identity,
            server,
            timeout,
            wait,
            sequence: 0,
            fenced: false,
        })
    }

    pub fn server_id(&self) -> u128 {
        self.server
    }

    pub fn status(&mut self) -> io::Result<Progress> {
        self.exchange(STATUS, 0, &[], &mut [])
    }

    pub fn write(&mut self, lsn: u64, bytes: &[u8]) -> io::Result<()> {
        self.exchange(WRITE, lsn, bytes, &mut []).map(|_| ())
    }

    pub fn flush(&mut self, through: u64) -> io::Result<u64> {
        Ok(self.exchange(FLUSH, through, &[], &mut [])?.durable_end)
    }

    pub fn read(&mut self, lsn: u64, out: &mut [u8]) -> io::Result<()> {
        self.exchange(READ, lsn, &[], out).map(|_| ())
    }

    fn exchange(
        &mut self,
        operation: u32,
        lsn: u64,
        bytes: &[u8],
        out: &mut [u8],
    ) -> io::Result<Progress> {
        if self.fenced {
            return Err(io::Error::new(
                ErrorKind::NotConnected,
                "WAL IPC client is fenced",
            ));
        }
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

        // Only a fully validated completion can make this client reusable.
        self.fenced = true;
        let deadline = Instant::now()
            .checked_add(self.timeout)
            .ok_or_else(|| io::Error::new(ErrorKind::InvalidInput, "WAL deadline overflow"))?;
        if owner(&self.service)? != self.server {
            return Err(io::Error::new(
                ErrorKind::NotConnected,
                "WAL storage owner changed",
            ));
        }
        self.sequence = self
            .sequence
            .checked_add(1)
            .ok_or_else(|| io::Error::other("WAL request ID exhausted"))?;
        let header = Request {
            version: VERSION,
            identity: self.identity,
            operation,
            lsn,
            len: len as u32,
            server: self.server,
            client: self.port.id().value(),
            id: self.sequence,
        };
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
        loop {
            let wait = remaining(deadline)?;
            // A disconnected server can still have a final reply queued.
            let connected = pending.is_connected();
            if let Some(response) = pending.receive().map_err(ipc_error)? {
                remaining(deadline)?;
                let reply = response.user_header();
                if response.origin().value() != self.server || reply.request != header {
                    return Err(io::Error::new(
                        ErrorKind::InvalidData,
                        "mismatched WAL IPC reply",
                    ));
                }
                let payload = response.payload();
                if reply.error != 0 {
                    if payload.is_empty()
                        || payload.len() > MAX_ERROR
                        || reply.progress != Progress::default()
                    {
                        return Err(io::Error::new(
                            ErrorKind::InvalidData,
                            "invalid WAL IPC error",
                        ));
                    }
                    let message = std::str::from_utf8(payload).map_err(ipc_error)?;
                    let kind = match reply.error {
                        INVALID => ErrorKind::InvalidInput,
                        PAST_END => ErrorKind::UnexpectedEof,
                        FULL => ErrorKind::StorageFull,
                        CORRUPT => ErrorKind::InvalidData,
                        STALE => ErrorKind::NotConnected,
                        IO => ErrorKind::Other,
                        _ => {
                            return Err(io::Error::new(
                                ErrorKind::InvalidData,
                                "unknown WAL IPC error",
                            ));
                        }
                    };
                    self.fenced = !matches!(reply.error, INVALID | PAST_END | FULL);
                    return Err(io::Error::new(kind, message.to_owned()));
                }
                let p = reply.progress;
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
                self.fenced = false;
                return Ok(p);
            }
            if !connected {
                return Err(io::Error::new(
                    ErrorKind::NotConnected,
                    "WAL service disconnected",
                ));
            }
            (self.wait)(wait)?;
        }
    }
}
