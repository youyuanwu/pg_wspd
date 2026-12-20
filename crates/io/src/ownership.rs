use std::{
    fs,
    io::{self, ErrorKind},
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
};

use pg_wspd_protocol::{Binding, Identity, ProcessWatch, load_record, publish_record};
use serde::{Deserialize, Serialize, de::DeserializeOwned};

fn reject(message: &'static str) -> io::Error {
    io::Error::new(ErrorKind::NotConnected, message)
}

pub(super) fn random_id() -> io::Result<u128> {
    let mut bytes = [0; 16];
    getrandom::fill(&mut bytes).map_err(io::Error::other)?;
    let id = u128::from_le_bytes(bytes);
    if id == 0 {
        return Err(io::Error::other("zero WAL identity"));
    }
    Ok(id)
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
struct Process {
    pid: u32,
    boot: String,
    ticks: u64,
}

impl Process {
    fn read(pid: u32) -> io::Result<Self> {
        // After the final ')' of comm, field 3 is state and field 22 is starttime.
        let stat = fs::read_to_string(format!("/proc/{pid}/stat"))?;
        let ticks = stat
            .rsplit_once(')')
            .and_then(|(_, fields)| fields.split_whitespace().nth(19))
            .and_then(|v| v.parse().ok())
            .ok_or_else(|| reject("invalid postmaster start time"))?;
        Ok(Self {
            pid,
            ticks,
            boot: fs::read_to_string("/proc/sys/kernel/random/boot_id")?,
        })
    }

    fn still_alive(&self) -> io::Result<bool> {
        let fd = match ProcessWatch::open(self.pid) {
            Err(e) if e.raw_os_error() == Some(libc::ESRCH) => return Ok(false),
            other => other?,
        };
        Ok(fd.alive()? && *self == Self::read(self.pid)?)
    }
}

pub(super) trait LocalBinding: Copy + Eq + Serialize + DeserializeOwned {
    const RECORD: &'static str;
    const RETRY_RESERVATION: bool = false;
    fn directory(&self) -> (u64, u64);
    fn fields(&mut self) -> (&mut Identity, &mut u128);
    fn verify(&self, data: &Path) -> io::Result<()>;
}

impl LocalBinding for Binding {
    const RECORD: &'static str = "owner";

    fn directory(&self) -> (u64, u64) {
        (self.stage.device, self.stage.inode)
    }

    fn fields(&mut self) -> (&mut Identity, &mut u128) {
        (&mut self.stage.identity, &mut self.transition)
    }

    fn verify(&self, data: &Path) -> io::Result<()> {
        let pending = Binding::load(&data.join(Binding::PENDING))?;
        let completed = Binding::load(&data.join(Binding::COMPLETED))?;
        if pending.is_some() == completed.is_some() || pending.or(completed) != Some(*self) {
            return Err(reject("postmaster has not published the WAL binding"));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
struct Record<B> {
    binding: B,
    previous: Option<B>,
    pending: bool,
    process: Process,
    device: u64,
    inode: u64,
}

pub(super) struct Owner<B> {
    record: Record<B>,
    fd: ProcessWatch,
}

impl<B: LocalBinding> Owner<B> {
    pub fn binding(&self) -> B {
        self.record.binding
    }

    pub fn data_path(&self) -> PathBuf {
        PathBuf::from(format!("/proc/{}/cwd", self.record.process.pid))
    }

    pub fn check(&self) -> io::Result<()> {
        if self.record.pending || !self.fd.alive()? {
            return Err(reject("WAL generation not owned by a live postmaster"));
        }
        Ok(())
    }

    pub fn prepare(
        target: &Path,
        current: Option<&Self>,
        previous: B,
        pid: u32,
        create: bool,
        reset: bool,
    ) -> io::Result<Self> {
        let dir = fs::metadata(target)?;
        let old: Option<Record<B>> = load_record(&target.join(B::RECORD))?;
        if let Some(current) = current
            && old.as_ref() != Some(&current.record)
        {
            return Err(reject("WAL ownership record changed"));
        }
        let mut binding = previous;
        let fd = ProcessWatch::open(pid)?;
        let process = Process::read(pid)?;
        let cwd = format!("/proc/{pid}/cwd");
        let data = fs::metadata(&cwd)?;
        if binding.directory() != (data.dev(), data.ino())
            || fs::read_to_string(Path::new(&cwd).join("postmaster.pid"))?
                .lines()
                .next()
                .and_then(|p| p.parse().ok())
                != Some(pid)
            || !fd.alive()?
        {
            return Err(reject("postmaster or physical data directory mismatch"));
        }

        let mut retry = None;
        match old {
            None if create && !reset => {
                if fs::read_dir(target)?.next().transpose()?.is_some() {
                    return Err(reject("bootstrap target is not empty"));
                }
                binding.fields().0.store_id = random_id()?;
            }
            None => return Err(reject("missing or mismatched bootstrap claim")),
            Some(old) => {
                if (create && !B::RETRY_RESERVATION)
                    || dir.dev() != old.device
                    || dir.ino() != old.inode
                    || (old.binding != binding && !(old.pending && old.previous == Some(binding)))
                {
                    return Err(reject("stale or mismatched WAL binding"));
                }
                // A reset is an explicit surrender by the same postmaster
                // after its children exit, not permission to rebind a new server.
                if reset {
                    if old.pending || old.process != process {
                        return Err(reject("invalid WAL ownership surrender"));
                    }
                    current
                        .ok_or_else(|| reject("cannot surrender to a replacement service"))?
                        .check()?;
                } else if old.process.still_alive()? {
                    return Err(reject("WAL store already has a live postmaster"));
                }
                // If the postmaster died before publishing the proposed
                // generation, finish that exact transition, not a new one.
                if old.pending && old.previous == Some(binding) {
                    retry = Some(old.binding);
                }
            }
        }
        if let Some(proposed) = retry {
            binding = proposed;
        } else {
            let (identity, transition) = binding.fields();
            identity.generation = identity
                .generation
                .checked_add(1)
                .ok_or_else(|| reject("WAL generation exhausted"))?;
            *transition = random_id()?;
        }
        Ok(Self {
            record: Record {
                binding,
                previous: (!create || B::RETRY_RESERVATION).then_some(previous),
                pending: true,
                process,
                device: dir.dev(),
                inode: dir.ino(),
            },
            fd,
        })
    }

    pub fn publish(&self, target: &Path) -> io::Result<()> {
        publish_record(&target.join(B::RECORD), &self.record)
    }

    pub fn confirm(&mut self, target: &Path, transition: u128) -> io::Result<()> {
        if !self.record.pending
            || *self.record.binding.fields().1 != transition
            || !self.fd.alive()?
        {
            return Err(reject("invalid WAL generation confirmation"));
        }
        self.record.binding.verify(&self.data_path())?;
        if !self.fd.alive()? {
            return Err(reject("postmaster has not published the WAL binding"));
        }
        let committed = Record {
            pending: false,
            previous: None,
            ..self.record.clone()
        };
        publish_record(&target.join(B::RECORD), &committed)?;
        self.record = committed;
        Ok(())
    }
}
