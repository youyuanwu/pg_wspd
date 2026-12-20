use super::*;

type Wait = fn(Duration) -> io::Result<()>;

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct Handoff {
    pub binding: Binding,
    pub server: u128,
    pub snapshot: Snapshot,
    pub ticket: u128,
    pub checkpointer_ticket: u128,
}

pub struct Client {
    channel: Channel<Header, Response>,
    identity: Identity,
    recovery: Option<Handoff>,
}

fn corrupt(message: &'static str) -> io::Error {
    io::Error::new(ErrorKind::InvalidData, message)
}

impl Client {
    fn open(root: &Path, identity: Identity, server: Option<u128>, wait: Wait) -> io::Result<Self> {
        let mut channel = Channel::open(root, NAME, server, wait)?;
        channel.watch_server(root)?;
        Ok(Self {
            channel,
            identity,
            recovery: None,
        })
    }

    /// Reserve a generation, publish the binding locally, then confirm it
    /// on the same port. Only the confirmation returns a startup ticket.
    pub fn start(
        root: &Path,
        start: Start,
        server: Option<u128>,
        wait: Wait,
        persist: impl FnOnce(Binding) -> io::Result<()>,
    ) -> io::Result<Handoff> {
        if start.binding.pending.is_some() {
            return Err(invalid(
                "pending WAL ownership cannot issue a startup handoff",
            ));
        }
        let (server, binding, confirmed) = Self::claim(root, start, server, wait, persist)?;
        Ok(Handoff {
            binding,
            server,
            snapshot: confirmed.snapshot,
            ticket: confirmed.ticket,
            checkpointer_ticket: confirmed.checkpointer_ticket,
        })
    }

    /// Caller holds the PGDATA lock and has validated the native source.
    /// No connection or startup capability survives the reservation.
    pub fn reserve(root: &Path, binding: Binding, wait: Wait) -> io::Result<Binding> {
        if binding.pending.is_none() {
            return Err(invalid("expected pending external WAL ownership"));
        }
        let start = Start {
            binding,
            pid: std::process::id(),
            reset: false,
        };
        let (_, binding, _) = Self::claim(root, start, None, wait, |next| {
            publish_record(Path::new(Binding::LOCAL), &next)
        })?;
        Ok(binding)
    }

    fn claim(
        root: &Path,
        start: Start,
        server: Option<u128>,
        wait: Wait,
        persist: impl FnOnce(Binding) -> io::Result<()>,
    ) -> io::Result<(u128, Binding, Completion)> {
        let mut binding = start.binding;
        binding.validate()?;
        if start.reset && server.is_none() {
            return Err(invalid("cannot surrender without a pinned WAL server"));
        }
        let mut client = Self::open(root, binding.identity, server, wait)?;
        let reservation = binding.pending.is_some();
        if reservation {
            match Binding::load_pending(Path::new("."))? {
                None if binding.identity.generation == 0 => {
                    // Do not guard a fresh cluster for an unavailable or
                    // occupied target. Start repeats the check under the lock.
                    let header = client.header(CHECK_EMPTY, 0, 0)?;
                    client.send(header, &[], &mut [], &mut [])?;
                    binding.publish_intent()?;
                }
                Some(saved) if saved == binding => (),
                _ => return Err(invalid("external WAL reservation changed")),
            }
        }
        let bytes = serde_json::to_vec(&start)?;
        let header = client.header(START, 0, bytes.len())?;
        let reserved = client.send(header, &bytes, &mut [], &mut [])?;
        let grant = reserved.grant;
        let imported = binding.start_lsn / u64::from(binding.identity.segment_size);
        if grant.store_id == 0
            || grant.transition == 0
            || grant.transition == binding.transition
            || (binding.identity.store_id != 0 && grant.store_id != binding.identity.store_id)
            || binding.identity.generation.checked_add(1) != Some(grant.generation)
            || reserved.snapshot.first_segno < imported
            || (reserved.snapshot.through == 0 && reserved.snapshot.first_segno != imported)
            || ((reservation || binding.identity.generation == 0) && reserved.snapshot.through != 0)
        {
            return Err(corrupt("invalid external WAL ownership proposal"));
        }
        binding.identity.store_id = grant.store_id;
        binding.identity.generation = grant.generation;
        binding.transition = grant.transition;
        persist(binding)?;
        client.identity = binding.identity;
        let op = if reservation {
            CONFIRM_RESERVATION
        } else {
            CONFIRM
        };
        let mut header = client.header(op, 0, 0)?;
        header.token = grant.transition;
        let confirmed = client.send(header, &[], &mut [], &mut [])?;
        if confirmed.snapshot != reserved.snapshot {
            return Err(corrupt("external WAL changed during confirmation"));
        }
        Ok((client.channel.server, binding, confirmed))
    }

    /// Claim the one startup port before reading any recovery pages.
    pub fn startup(root: &Path, handoff: Handoff, wait: Wait) -> io::Result<Self> {
        handoff.binding.validate()?;
        let mut client = Self::open(root, handoff.binding.identity, Some(handoff.server), wait)?;
        client.recovery = Some(handoff);
        let mut header = client.header(PIN, 0, 0)?;
        header.token = handoff.ticket;
        client.send(header, &[], &mut [], &mut [])?;
        Ok(client)
    }

    pub fn connect(root: &Path, identity: Identity, server: u128, wait: Wait) -> io::Result<Self> {
        let mut client = Self::open(root, identity, Some(server), wait)?;
        let header = client.header(ATTACH, 0, 0)?;
        client.send(header, &[], &mut [], &mut [])?;
        Ok(client)
    }

    pub fn checkpointer(root: &Path, handoff: Handoff, wait: Wait) -> io::Result<Self> {
        let mut client = Self::open(root, handoff.binding.identity, Some(handoff.server), wait)?;
        let mut header = client.header(CHECKPOINTER, 0, 0)?;
        header.token = handoff.checkpointer_ticket;
        client.send(header, &[], &mut [], &mut [])?;
        Ok(client)
    }

    pub fn status(&mut self) -> io::Result<Snapshot> {
        let header = self.header(STATUS, 0, 0)?;
        Ok(self.send(header, &[], &mut [], &mut [])?.snapshot)
    }

    pub fn resume(&mut self, protect_before: u64) -> io::Result<()> {
        let handoff = self
            .recovery
            .ok_or_else(|| invalid("not a WAL startup port"))?;
        let mut header = self.header(RESUME, protect_before, 0)?;
        header.token = handoff.ticket;
        self.send(header, &[], &mut [], &mut [])?;
        self.recovery = None;
        Ok(())
    }

    /// Bit i (least significant first) means byte i came from a WAL write.
    /// Unset bits are initialized space, not a short read.
    pub fn read(
        &mut self,
        segno: u64,
        offset: u32,
        out: &mut [u8],
        coverage: &mut [u8],
    ) -> io::Result<()> {
        if coverage.len() != out.len().div_ceil(8) {
            return Err(invalid("wrong WAL coverage bitmap length"));
        }
        let mut header = self.header(READ, segno, out.len())?;
        header.offset = offset;
        self.send(header, &[], out, coverage)?;
        Ok(())
    }

    pub fn write(
        &mut self,
        segno: u64,
        offset: u32,
        bytes: &[u8],
        zero_suffix: u32,
    ) -> io::Result<()> {
        let mut header = self.header(WRITE, segno, bytes.len())?;
        header.offset = offset;
        header.zero_suffix = zero_suffix;
        self.send(header, bytes, &mut [], &mut [])?;
        Ok(())
    }

    pub fn flush(&mut self, through: u64) -> io::Result<Snapshot> {
        let header = self.header(FLUSH, through, 0)?;
        Ok(self.send(header, &[], &mut [], &mut [])?.snapshot)
    }

    /// Return the confirmed new lower bound, unchanged only on deferral.
    pub fn remove(&mut self, segno: u64) -> io::Result<u64> {
        let header = self.header(REMOVE, segno, 0)?;
        Ok(self
            .send(header, &[], &mut [], &mut [])?
            .snapshot
            .first_segno)
    }

    fn header(&mut self, op: u32, position: u64, len: usize) -> io::Result<Header> {
        if len > MAX_PAYLOAD || (matches!(op, WRITE | READ) && len == 0) {
            return Err(invalid("invalid external WAL payload size"));
        }
        let mut header = Header {
            base: self
                .channel
                .header(VERSION, self.identity, op, position, len)?,
            ..Default::default()
        };
        if let Some(pin) = self.recovery {
            match op {
                PIN | READ | RESUME => header.snapshot = pin.snapshot.id,
                STATUS => (),
                _ => return Err(invalid("read-only WAL recovery port")),
            }
        }
        Ok(header)
    }

    fn send(
        &mut self,
        header: Header,
        bytes: &[u8],
        out: &mut [u8],
        coverage: &mut [u8],
    ) -> io::Result<Completion> {
        header.check_range()?;
        let op = header.base.operation;
        let pin = self.recovery;
        let timeout =
            if pin.is_some() || matches!(op, START | CONFIRM | CONFIRM_RESERVATION | CHECK_EMPTY) {
                RECOVERY
            } else {
                ORDINARY
            };
        self.channel
            .exchange(header, bytes, timeout, |reply, payload| {
                if reply.request != header {
                    return Err(corrupt("mismatched external WAL reply"));
                }
                let result = reply.result;
                if reply.error != 0 {
                    if result != Completion::default() {
                        return Err(corrupt("external WAL error includes completion"));
                    }
                    if reply.error == UNALLOCATED
                        && op == READ
                        && payload.is_empty()
                        && pin.is_none_or(|p| p.snapshot.next_segno == header.base.lsn)
                    {
                        return Err(io::Error::new(
                            ErrorKind::NotFound,
                            "unallocated WAL segment",
                        ));
                    }
                    return Err(client::remote_error(reply.error, payload));
                }
                if op == CHECK_EMPTY {
                    if result != Completion::default() || !payload.is_empty() {
                        return Err(corrupt("invalid WAL target preflight reply"));
                    }
                    return Ok(result);
                }
                let snap = result.snapshot;
                let size = u64::from(header.base.identity.segment_size);
                if snap.id == 0
                    || snap.first_segno == 0
                    || snap.next_segno < snap.first_segno
                    || snap.next_segno.checked_mul(size).is_none()
                    || (snap.through == 0) != (snap.first_segno == snap.next_segno)
                    || (snap.through != 0
                        && !(snap.first_segno * size..=snap.next_segno * size)
                            .contains(&snap.through))
                    || pin.is_some_and(|p| p.snapshot != snap)
                    || (pin.is_some()
                        && op == READ
                        && !(snap.first_segno..snap.next_segno).contains(&header.base.lsn))
                    || (op == FLUSH && snap.through != header.base.lsn)
                    || result.deferred > u32::from(op == REMOVE)
                    || (op == REMOVE
                        && (snap.first_segno >= snap.next_segno
                            || header.base.lsn.checked_add(u64::from(result.deferred == 0))
                                != Some(snap.first_segno)))
                    || (op == CONFIRM) != (result.ticket != 0)
                    || (op == CONFIRM) != (result.checkpointer_ticket != 0)
                    || (op == CONFIRM && result.ticket == result.checkpointer_ticket)
                    || (op != START && result.grant != Grant::default())
                    || payload.len() != out.len() + coverage.len()
                {
                    return Err(corrupt("invalid external WAL completion"));
                }
                let (data, bits) = payload.split_at(out.len());
                if !bits.is_empty()
                    && (!out.len().is_multiple_of(8)
                        && bits[bits.len() - 1] >> (out.len() % 8) != 0
                        || data
                            .iter()
                            .enumerate()
                            .any(|(i, &byte)| byte != 0 && bits[i / 8] & (1 << (i % 8)) == 0))
                {
                    return Err(corrupt("inconsistent external WAL coverage"));
                }
                out.copy_from_slice(data);
                coverage.copy_from_slice(bits);
                Ok(result)
            })
    }
}
