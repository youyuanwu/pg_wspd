use std::{
    io,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::Duration,
};

use clap::{Args, Parser};
use pg_wspd_protocol::{Identity, Operation, Progress, Server};
use pg_wspd_storage::{StoreConfig, WalStore};
use signal_hook::consts::{SIGINT, SIGTERM};

#[derive(Parser)]
#[command(about = "Single-writer WAL storage service")]
enum Command {
    /// Create a new store; never overwrite or open an existing one.
    Init(Options),
    /// Recover the store and serve clients in a private IPC directory.
    Serve {
        #[command(flatten)]
        options: Options,
        #[arg(long)]
        ipc_dir: PathBuf,
        #[arg(long)]
        generation: u64,
    },
}

#[derive(Args)]
struct Options {
    store: PathBuf,
    #[arg(long)]
    store_id: u64,
    #[arg(long)]
    system_id: u64,
    #[arg(long, default_value_t = 1)]
    timeline: u32,
    #[arg(long, default_value_t = 16 * 1024 * 1024)]
    segment_size: u32,
    #[arg(long, default_value_t = 8192)]
    block_size: u32,
    #[arg(long)]
    start_lsn: u64,
    #[arg(long)]
    capacity_bytes: u64,
}

impl Options {
    fn config(&self) -> StoreConfig {
        StoreConfig {
            store_id: self.store_id,
            system_id: self.system_id,
            timeline: self.timeline,
            segment_size: self.segment_size,
            block_size: self.block_size,
            start_lsn: self.start_lsn,
            capacity_bytes: self.capacity_bytes,
        }
    }
}

fn main() -> io::Result<()> {
    let (options, root, generation) = match Command::parse() {
        Command::Init(options) => {
            return WalStore::create(&options.store, options.config()).map(drop);
        }
        Command::Serve {
            options,
            ipc_dir,
            generation,
        } => (options, ipc_dir, generation),
    };
    let stop = Arc::new(AtomicBool::new(false));
    for signal in [SIGINT, SIGTERM] {
        signal_hook::flag::register(signal, Arc::clone(&stop))?;
    }
    let config = options.config();
    let mut store = WalStore::open(&options.store, config)?;
    let mut server = Server::bind(
        root,
        Identity {
            store_id: config.store_id,
            system_id: config.system_id,
            timeline: config.timeline,
            segment_size: config.segment_size,
            block_size: config.block_size,
            generation,
        },
    )?;
    while !stop.load(Ordering::Relaxed) {
        let handled = server.serve_one(|request| {
            store.check_live()?;
            let result = match request {
                Operation::Attach | Operation::Status => Ok(()),
                Operation::Write { lsn, bytes } => store.write(lsn, bytes),
                Operation::Flush { through } => store.flush(through).map(|_| ()),
                Operation::Read { lsn, out } => store.read(lsn, out),
            };
            if let Err(error) = result {
                // Physical ENOSPC may have mutated the store, unlike a
                // preflight rejection of the logical byte budget.
                store
                    .check_live()
                    .map_err(|fence| io::Error::other(format!("{fence}: {error}")))?;
                return Err(error);
            }
            Ok(Progress {
                start_lsn: config.start_lsn,
                written_end: store.written_end(),
                durable_end: store.durable_end(),
            })
        })?;
        if !handled {
            thread::sleep(Duration::from_micros(100));
        }
    }
    Ok(())
}
