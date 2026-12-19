//! The postmaster owns waitpid and signalling; only the extension knows the service.

use std::{
    cell::Cell,
    io::{self, Read},
    os::{
        fd::OwnedFd,
        unix::{net::UnixStream, process::CommandExt},
    },
    path::Path,
    process::{Command, Stdio},
    time::Duration,
};

use pgrx::{pg_sys::PostmasterChildExitAction, prelude::*};

thread_local! {
    // Unlike shared memory, this survives an unrelated backend crash reset.
    static CHILD: Cell<libc::pid_t> = const { Cell::new(0) };
}

pub(super) fn register() {
    unsafe { pg_sys::RegisterPostmasterChildHooks(Some(exited), Some(child_pid)) };
}

#[pg_guard]
unsafe extern "C-unwind" fn child_pid(_stopping: bool) -> libc::pid_t {
    CHILD.get()
}

#[pg_guard]
unsafe extern "C-unwind" fn exited(
    pid: libc::pid_t,
    status: i32,
    stop_requested: bool,
) -> PostmasterChildExitAction::Type {
    if CHILD.get() != pid {
        return PostmasterChildExitAction::PM_CHILD_UNCLAIMED;
    }
    CHILD.set(0);
    if stop_requested && status == 0 {
        PostmasterChildExitAction::PM_CHILD_HANDLED
    } else {
        // The startup failure cleanup callback can run after shmem_exit.
        if !unsafe { pg_sys::proc_exit_inprogress }
            && let Some(probe) = &super::shared().probe
        {
            probe.fence();
        }
        PostmasterChildExitAction::PM_CHILD_TERMINATE
    }
}

pub(super) fn launch(
    target: &Path,
    ipc: &Path,
    store_id: u64,
    capacity: u64,
    timeout: Duration,
) -> io::Result<u128> {
    if !target.is_absolute() || !ipc.is_absolute() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "managed service directories must be absolute",
        ));
    }
    let executable = std::env::current_exe()?.with_file_name("pg_wspd_io");
    let (mut ready, sender) = UnixStream::pair()?;
    ready.set_read_timeout(Some(timeout))?;
    let parent = std::process::id() as libc::pid_t;
    let mut command = Command::new(executable);
    command
        .arg("stage")
        .arg(target)
        .arg("--managed")
        .arg("--ipc-dir")
        .arg(ipc)
        .arg("--store-id")
        .arg(store_id.to_string())
        .arg("--capacity-bytes")
        .arg(capacity.to_string())
        .stdin(Stdio::from(OwnedFd::from(sender)))
        .process_group(0);

    // Only async-signal-safe operations between fork and exec. Preserve
    // Rust's exec-error pipe until exec, but no postmaster FDs across exec.
    unsafe {
        command.pre_exec(move || {
            if libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL) != 0
                || libc::syscall(
                    libc::SYS_close_range,
                    3u32,
                    u32::MAX,
                    libc::CLOSE_RANGE_CLOEXEC,
                ) != 0
            {
                return Err(io::Error::last_os_error());
            }
            if libc::getppid() != parent {
                return Err(io::Error::from_raw_os_error(libc::ESRCH));
            }
            Ok(())
        });
    }
    let child = command.spawn()?;
    CHILD.set(child.id() as libc::pid_t);
    drop(command);
    log!(
        "pg_wspd started managed storage service (PID {})",
        child.id()
    );
    let mut port = [0; 16];
    ready.read_exact(&mut port)?;
    Ok(u128::from_le_bytes(port))
}
