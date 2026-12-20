//! Datagrams are readiness hints only. The iceoryx2 queues own all data.

use std::{
    fs::{self, File},
    io::{self, ErrorKind},
    os::{
        fd::{AsFd, AsRawFd, BorrowedFd},
        linux::net::SocketAddrExt,
        unix::{
            fs::FileTypeExt,
            net::{SocketAddr, UnixDatagram},
        },
    },
    path::{Path, PathBuf},
    time::Duration,
};

pub const RECHECK: Duration = Duration::from_millis(10);

pub fn wait(fd: BorrowedFd<'_>, remaining: Duration) -> io::Result<()> {
    let mut event = libc::pollfd {
        fd: fd.as_raw_fd(),
        events: libc::POLLIN,
        revents: 0,
    };
    let ms = remaining.min(RECHECK).as_millis() as i32;
    if unsafe { libc::poll(&mut event, 1, ms) } < 0 {
        let error = io::Error::last_os_error();
        if error.kind() != ErrorKind::Interrupted {
            return Err(error);
        }
    }
    if event.revents & libc::POLLNVAL != 0 {
        return Err(io::ErrorKind::BrokenPipe.into());
    }
    Ok(())
}

fn path(dir: &File) -> PathBuf {
    // Keep the socket address short even for deeply nested IPC directories.
    format!("/proc/self/fd/{}/segments.wake", dir.as_raw_fd()).into()
}

fn address(id: u128) -> io::Result<SocketAddr> {
    let mut name = [0; 24];
    name[..8].copy_from_slice(b"pg_wspd-");
    name[8..].copy_from_slice(&id.to_le_bytes());
    SocketAddr::from_abstract_name(name)
}

pub(crate) fn connect(root: &Path, id: u128) -> io::Result<UnixDatagram> {
    let socket = UnixDatagram::bind_addr(&address(id)?)?;
    let dir = File::open(root)?;
    // A connected datagram socket accepts hints only from this service.
    socket.connect(path(&dir))?;
    socket.set_nonblocking(true)?;
    Ok(socket)
}

pub(crate) fn receive(socket: &UnixDatagram) -> io::Result<()> {
    hint(socket.recv(&mut [0]))
}

pub(crate) fn notify(socket: &UnixDatagram) -> io::Result<()> {
    hint(socket.send(&[1]))
}

fn hint(result: io::Result<usize>) -> io::Result<()> {
    match result {
        Ok(_) => Ok(()),
        // A full queue is already readable. An interrupted hint is covered
        // by the bounded recheck, never by resubmitting the request.
        Err(e) if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::Interrupted) => Ok(()),
        Err(e) => Err(e),
    }
}

pub(super) struct Listener {
    socket: UnixDatagram,
    dir: File,
}

impl Listener {
    pub fn bind(root: &Path) -> io::Result<Self> {
        let dir = File::open(root)?;
        dir.try_lock()?;
        let name = path(&dir);
        match fs::symlink_metadata(&name) {
            Ok(meta) if meta.file_type().is_socket() => fs::remove_file(&name)?,
            Ok(_) => return Err(io::Error::other("unexpected WAL notification file")),
            Err(e) if e.kind() == ErrorKind::NotFound => (),
            Err(e) => return Err(e),
        }
        let socket = UnixDatagram::bind(name)?;
        socket.set_nonblocking(true)?;
        Ok(Self { socket, dir })
    }

    pub fn wait(&self) -> io::Result<()> {
        wait(self.socket.as_fd(), RECHECK)?;
        receive(&self.socket)
    }

    pub fn notify(&self, id: u128) -> io::Result<()> {
        match hint(self.socket.send_to_addr(&[1], &address(id)?)) {
            // A client may consume its reply and close before the hint.
            Err(e) if e.kind() == ErrorKind::ConnectionRefused => Ok(()),
            result => result,
        }
    }
}

impl Drop for Listener {
    fn drop(&mut self) {
        if let Err(e) = fs::remove_file(path(&self.dir)) {
            eprintln!("cannot remove WAL notification socket: {e}");
        }
    }
}

#[test]
fn wake_only_the_requester_and_tolerate_close_after_reply() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path().join("long".repeat(32));
    fs::create_dir(&dir).unwrap();
    let server = Listener::bind(&dir).unwrap();
    assert!(Listener::bind(&dir).is_err());
    let id = u128::from(std::process::id()) << 64;
    let a = connect(&dir, id).unwrap();
    let b = connect(&dir, id + 1).unwrap();
    notify(&a).unwrap();
    assert_eq!(server.socket.recv(&mut [0]).unwrap(), 1);
    server.notify(id).unwrap();
    assert_eq!(a.recv(&mut [0]).unwrap(), 1);
    assert_eq!(b.recv(&mut [0]).unwrap_err().kind(), ErrorKind::WouldBlock);
    drop(a);
    server.notify(id).unwrap();
    server.notify(id + 1).unwrap();
    assert_eq!(b.recv(&mut [0]).unwrap(), 1);
}
