use std::{
    io,
    os::fd::{AsRawFd, FromRawFd, OwnedFd},
};

/// Pin a local peer across PID reuse. A dead iceoryx2 process may leave
/// connected shared-memory ports behind until another node cleans them up.
pub struct ProcessWatch(OwnedFd);

impl ProcessWatch {
    pub fn open(pid: u32) -> io::Result<Self> {
        let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, pid as libc::pid_t, 0u32) };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(Self(unsafe { OwnedFd::from_raw_fd(fd as i32) }))
    }

    pub fn alive(&self) -> io::Result<bool> {
        let mut event = libc::pollfd {
            fd: self.0.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        match unsafe { libc::poll(&mut event, 1, 0) } {
            0 => Ok(true),
            1 if event.revents & (libc::POLLIN | libc::POLLHUP) != 0 => Ok(false),
            -1 => Err(io::Error::last_os_error()),
            _ => Err(io::Error::other("cannot verify WAL peer liveness")),
        }
    }
}
