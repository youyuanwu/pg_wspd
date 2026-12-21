use std::{
    fs::{self, File},
    io,
    os::unix::process::CommandExt,
    path::Path,
    process::{Child, Command, ExitStatus, Stdio},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

use signal_hook::consts::{SIGINT, SIGQUIT, SIGTERM};

use crate::Result;

pub const COMMAND_TIMEOUT: Duration = Duration::from_secs(300);

pub struct Processes {
    interrupted: Arc<AtomicBool>,
}

impl Processes {
    pub fn new() -> Result<Self> {
        let interrupted = Arc::new(AtomicBool::new(false));
        for signal in [SIGINT, SIGTERM] {
            signal_hook::flag::register(signal, interrupted.clone())?;
        }
        Ok(Self { interrupted })
    }

    pub fn check(&self) -> Result<()> {
        if self.interrupted.load(Ordering::Relaxed) {
            return Err("benchmark interrupted".into());
        }
        Ok(())
    }

    pub fn start(&self, cmd: &mut Command, log: &Path, postgres: bool) -> Result<Running> {
        self.check()?;
        let file = File::options().append(true).create(true).open(log)?;
        let child = cmd
            .process_group(0)
            .stdin(Stdio::null())
            .stdout(file.try_clone()?)
            .stderr(file.try_clone()?)
            .spawn()?;
        Ok(Running {
            child,
            file,
            postgres,
        })
    }

    pub fn run(&self, cmd: &mut Command, out: &Path) -> Result<String> {
        self.run_with_timeout(cmd, out, COMMAND_TIMEOUT)
    }

    pub fn run_with_timeout(
        &self,
        cmd: &mut Command,
        out: &Path,
        timeout: Duration,
    ) -> Result<String> {
        self.check()?;
        let file = File::create(out)?;
        let child = cmd
            .process_group(0)
            .stdin(Stdio::null())
            .stdout(file.try_clone()?)
            .stderr(
                File::options()
                    .append(true)
                    .create(true)
                    .open(out.with_extension("err"))?,
            )
            .spawn()?;
        let run = Running {
            child,
            file,
            postgres: false,
        };
        self.wait(run, cmd, &out.with_extension("err"), timeout)?;
        Ok(fs::read_to_string(out)?.trim().to_owned())
    }

    pub fn wait(
        &self,
        mut run: Running,
        cmd: impl std::fmt::Debug,
        log: &Path,
        timeout: Duration,
    ) -> Result<()> {
        let start = Instant::now();
        let status = loop {
            self.check()?;
            if let Some(status) = run.poll()? {
                break status;
            }
            if start.elapsed() > timeout {
                return Err(format!("{cmd:?} timed out").into());
            }
            thread::sleep(Duration::from_millis(2));
        };
        if !status.success() {
            return Err(format!("{cmd:?}: {status}; see {}", log.display()).into());
        }
        Ok(())
    }
}

pub struct Running {
    child: Child,
    file: File,
    postgres: bool,
}

impl Running {
    pub fn pid(&self) -> u32 {
        self.child.id()
    }

    fn poll(&mut self) -> Result<Option<ExitStatus>> {
        if self.file.metadata()?.len() > 16 << 20 {
            return Err("benchmark log exceeded 16 MiB".into());
        }
        Ok(self.child.try_wait()?)
    }

    pub fn ready(
        &mut self,
        processes: &Processes,
        mut ready: impl FnMut() -> Result<bool>,
    ) -> Result<()> {
        let start = Instant::now();
        loop {
            processes.check()?;
            if let Some(status) = self.poll()? {
                return Err(format!("child {} exited during startup: {status}", self.pid()).into());
            }
            if ready()? {
                return Ok(());
            }
            if start.elapsed() > Duration::from_secs(60) {
                return Err(format!("child {} did not become ready", self.pid()).into());
            }
            thread::sleep(Duration::from_millis(10));
        }
    }

    fn terminate(&mut self, signal: i32) -> io::Result<ExitStatus> {
        if let Some(status) = self.child.try_wait()? {
            return Ok(status);
        }
        // The direct child cannot have its PID reused before we reap it.
        if unsafe { libc::kill(self.pid() as i32, signal) } != 0 {
            return Err(io::Error::last_os_error());
        }
        let start = Instant::now();
        while start.elapsed() < Duration::from_secs(30) {
            if let Some(status) = self.child.try_wait()? {
                return Ok(status);
            }
            thread::sleep(Duration::from_millis(10));
        }
        self.child.kill()?;
        self.child.wait()
    }

    pub fn stop(mut self) -> Result<()> {
        if let Some(status) = self.poll()? {
            return Err(format!("child {} exited prematurely: {status}", self.pid()).into());
        }
        let status = self.terminate(if self.postgres { SIGINT } else { SIGTERM })?;
        if !status.success() {
            return Err(format!("child {} failed shutdown: {status}", self.pid()).into());
        }
        Ok(())
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        if let Err(e) = self.terminate(if self.postgres { SIGQUIT } else { SIGTERM }) {
            eprintln!("failed to stop child {}: {e}", self.pid());
        }
    }
}
