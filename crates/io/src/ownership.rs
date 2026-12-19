use std::{
    fs,
    io::{self, ErrorKind},
    os::{
        fd::{AsRawFd, FromRawFd, OwnedFd},
        unix::fs::MetadataExt,
    },
    path::Path,
};

use pg_wspd_protocol::{Binding, StageMode, Start, load_record, publish_record};
use serde::{Deserialize, Serialize};

fn reject(message: &'static str) -> io::Error {
    io::Error::new(ErrorKind::NotConnected, message)
}

fn random_id() -> io::Result<u128> {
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

fn pidfd(pid: u32) -> io::Result<OwnedFd> {
    let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, pid as libc::pid_t, 0u32) };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(unsafe { OwnedFd::from_raw_fd(fd as i32) })
}

fn alive(fd: &OwnedFd) -> io::Result<bool> {
    let mut event = libc::pollfd {
        fd: fd.as_raw_fd(),
        events: libc::POLLIN,
        revents: 0,
    };
    match unsafe { libc::poll(&mut event, 1, 0) } {
        0 => Ok(true),
        1 if event.revents & (libc::POLLIN | libc::POLLHUP) != 0 => Ok(false),
        -1 => Err(io::Error::last_os_error()),
        _ => Err(reject("cannot verify postmaster liveness")),
    }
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
        let fd = match pidfd(self.pid) {
            Err(e) if e.raw_os_error() == Some(libc::ESRCH) => return Ok(false),
            other => other?,
        };
        Ok(alive(&fd)? && *self == Self::read(self.pid)?)
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
struct Record {
    binding: Binding,
    previous: Option<Binding>,
    pending: bool,
    process: Process,
    device: u64,
    inode: u64,
}

pub(super) struct Owner {
    record: Record,
    fd: OwnedFd,
}

impl Owner {
    pub fn binding(&self) -> Binding {
        self.record.binding
    }

    pub fn check(&self) -> io::Result<()> {
        if self.record.pending || !alive(&self.fd)? {
            return Err(reject("WAL generation not owned by a live postmaster"));
        }
        Ok(())
    }

    pub fn prepare(target: &Path, current: Option<&Self>, start: Start) -> io::Result<Self> {
        let dir = fs::metadata(target)?;
        let old: Option<Record> = load_record(&target.join("owner"))?;
        if let Some(current) = current
            && old.as_ref() != Some(&current.record)
        {
            return Err(reject("WAL ownership record changed"));
        }
        let mut binding = start.binding;
        let fd = pidfd(start.pid)?;
        let process = Process::read(start.pid)?;
        let cwd = format!("/proc/{}/cwd", start.pid);
        let data = fs::metadata(&cwd)?;
        if binding.stage.device != data.dev()
            || binding.stage.inode != data.ino()
            || fs::read_to_string(Path::new(&cwd).join("postmaster.pid"))?
                .lines()
                .next()
                .and_then(|p| p.parse().ok())
                != Some(start.pid)
            || !alive(&fd)?
        {
            return Err(reject("postmaster or physical data directory mismatch"));
        }

        let mut retry = None;
        match old {
            None if start.mode == StageMode::Create && !start.reset => {
                if fs::read_dir(target)?.next().transpose()?.is_some() {
                    return Err(reject("bootstrap target is not empty"));
                }
                binding.stage.identity.store_id = random_id()?;
            }
            None => return Err(reject("missing or mismatched bootstrap claim")),
            Some(old) => {
                if start.mode == StageMode::Create
                    || dir.dev() != old.device
                    || dir.ino() != old.inode
                    || (old.binding != binding && !(old.pending && old.previous == Some(binding)))
                {
                    return Err(reject("stale or mismatched WAL binding"));
                }
                // A reset is an explicit surrender by the same postmaster
                // after its children exit, not permission to rebind a new server.
                if start.reset {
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
            binding.stage.identity.generation = binding
                .stage
                .identity
                .generation
                .checked_add(1)
                .ok_or_else(|| reject("WAL generation exhausted"))?;
            binding.transition = random_id()?;
        }
        Ok(Self {
            record: Record {
                binding,
                previous: (start.mode != StageMode::Create).then_some(start.binding),
                pending: true,
                process,
                device: dir.dev(),
                inode: dir.ino(),
            },
            fd,
        })
    }

    pub fn publish(&self, target: &Path) -> io::Result<()> {
        publish_record(&target.join("owner"), &self.record)
    }

    pub fn confirm(&mut self, target: &Path, transition: u128) -> io::Result<()> {
        if !self.record.pending || self.record.binding.transition != transition || !alive(&self.fd)?
        {
            return Err(reject("invalid WAL generation confirmation"));
        }
        let data = format!("/proc/{}/cwd", self.record.process.pid);
        let pending = Binding::load(&Path::new(&data).join(Binding::PENDING))?;
        let completed = Binding::load(&Path::new(&data).join(Binding::COMPLETED))?;
        if pending.is_some() == completed.is_some()
            || pending.or(completed) != Some(self.record.binding)
            || !alive(&self.fd)?
        {
            return Err(reject("postmaster has not published the WAL binding"));
        }
        let committed = Record {
            pending: false,
            previous: None,
            ..self.record.clone()
        };
        publish_record(&target.join("owner"), &committed)?;
        self.record = committed;
        Ok(())
    }
}
