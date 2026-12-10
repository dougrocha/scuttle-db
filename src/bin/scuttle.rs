use std::io::{ErrorKind, IsTerminal, stderr, stdin, stdout};
use std::process::ExitCode;

use miette::{IntoDiagnostic, Result};
use scuttle_db::{DEFAULT_CACHE_PAGES, DEFAULT_SORT_MEM, Database, run_repl};

const USAGE: &str = "\
Usage: scuttle-db [--data <dir> [--cache-pages <n>] [--sort-mem <mb>] [--no-sync] | --in-memory]

Options:
  -d, --data <dir>         Store tables in <dir> (default: ./db)
      --cache-pages <n>    Keep at most <n> 8 KB pages in memory (default: 16384, 128 MB)
      --sort-mem <mb>      Let a sort hold <mb> MB of rows before writing them to disk (default: 64)
      --no-sync            Don't wait for the disk at each commit; a power cut can lose the last commits
      --in-memory          Keep all data in memory; nothing is written to disk
  -h, --help               Print this help
";

/// Where the database keeps its tables, as chosen on the command line.
enum Storage {
    Dir {
        dir: String,
        cache_pages: usize,
        sort_mem: usize,
        synchronous: bool,
    },
    InMemory,
}

/// Parses the arguments after the program name. `Ok(None)` means `--help` was asked for.
fn parse_args(mut args: impl Iterator<Item = String>) -> Result<Option<Storage>, String> {
    let mut data = None;
    let mut in_memory = false;
    let mut cache_pages = None;
    let mut sort_mem = None;
    let mut synchronous = true;
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "-h" | "--help" => return Ok(None),
            "-d" | "--data" => {
                data = Some(
                    args.next()
                        .ok_or_else(|| format!("{arg} needs a directory"))?,
                );
            }
            "--cache-pages" => {
                let n = args.next().ok_or_else(|| format!("{arg} needs a number"))?;
                match n.parse() {
                    Ok(n) if n > 0 => cache_pages = Some(n),
                    _ => return Err(format!("{arg} needs a positive number, got {n}")),
                }
            }
            "--sort-mem" => {
                let mb = args.next().ok_or_else(|| format!("{arg} needs a number"))?;
                match mb.parse::<usize>() {
                    Ok(mb) if mb > 0 => sort_mem = Some(mb * 1024 * 1024),
                    _ => return Err(format!("{arg} needs a positive number, got {mb}")),
                }
            }
            "--no-sync" => synchronous = false,
            "--in-memory" => in_memory = true,
            _ => return Err(format!("unknown argument: {arg}")),
        }
    }
    match (data, in_memory) {
        (Some(_), true) => Err("--data and --in-memory cannot be combined".to_string()),
        (None, true) if cache_pages.is_some() => {
            Err("--cache-pages has no effect with --in-memory, which caches every page".to_string())
        }
        (None, true) if sort_mem.is_some() => Err(
            "--sort-mem has no effect with --in-memory, which always sorts in memory".to_string(),
        ),
        (None, true) if !synchronous => {
            Err("--no-sync has no effect with --in-memory, which never writes to disk".to_string())
        }
        (None, true) => Ok(Some(Storage::InMemory)),
        (data, false) => Ok(Some(Storage::Dir {
            dir: data.unwrap_or_else(|| "./db".to_string()),
            cache_pages: cache_pages.unwrap_or(DEFAULT_CACHE_PAGES),
            sort_mem: sort_mem.unwrap_or(DEFAULT_SORT_MEM),
            synchronous,
        })),
    }
}

fn main() -> Result<ExitCode> {
    let storage = match parse_args(std::env::args().skip(1)) {
        Ok(Some(storage)) => storage,
        Ok(None) => {
            print!("{USAGE}");
            return Ok(ExitCode::SUCCESS);
        }
        Err(err) => {
            eprint!("error: {err}\n\n{USAGE}");
            return Ok(ExitCode::from(2));
        }
    };

    miette::set_hook(Box::new(|_| {
        Box::new(
            miette::MietteHandlerOpts::new()
                .terminal_links(true)
                .unicode(false)
                .context_lines(3)
                .tab_width(4)
                .break_words(true)
                .build(),
        )
    }))
    .into_diagnostic()?;
    miette::set_panic_hook();

    let mut db = match storage {
        Storage::Dir {
            dir,
            cache_pages,
            sort_mem,
            synchronous,
        } => {
            let mut db = Database::open_with_cache_pages(dir, cache_pages)?;
            db.set_sort_mem(sort_mem);
            db.set_synchronous(synchronous);
            db
        }
        Storage::InMemory => Database::in_memory(),
    };

    let stdin = stdin();
    let interactive = stdin.is_terminal();
    let failed = match run_repl(
        &mut db,
        stdin.lock(),
        stdout().lock(),
        stderr().lock(),
        interactive,
    ) {
        Ok(failed) => failed,
        // Whatever read the output stopped early, as `| head` does. Exit quietly, like psql.
        Err(error) if error.kind() == ErrorKind::BrokenPipe => return Ok(ExitCode::SUCCESS),
        Err(error) => return Err(error).into_diagnostic(),
    };
    // A script that fails a statement should fail the run. A person at a terminal has already
    // seen the error, so the exit code stays 0 there.
    Ok(if failed > 0 && !interactive {
        ExitCode::FAILURE
    } else {
        ExitCode::SUCCESS
    })
}
