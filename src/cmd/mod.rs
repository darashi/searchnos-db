use indicatif::{ProgressState, ProgressStyle};
use searchnos_db::SearchnosDB;
use std::fmt::Write;

pub mod compact;
pub mod dump;
pub mod import;
pub mod load;
pub mod query;
pub mod reindex;
pub mod stat;

#[derive(Debug)]
pub enum CliError {
    Io(std::io::Error),
    Database(searchnos_db::SearchnosDBError),
    Ndb(ndb::Error),
    Import {
        path: String,
        line: usize,
        source: Box<CliError>,
    },
}

impl std::fmt::Display for CliError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io(err) => std::fmt::Display::fmt(err, f),
            Self::Database(err) => std::fmt::Display::fmt(err, f),
            Self::Ndb(err) => write!(f, "failed to encode or decode ndb note: {err}"),
            Self::Import { path, line, source } => {
                write!(f, "import failed in {path} at line {line}: {source}")
            }
        }
    }
}

impl std::error::Error for CliError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(err) => err.source(),
            Self::Database(err) => err.source(),
            Self::Ndb(err) => Some(err),
            Self::Import { source, .. } => Some(source),
        }
    }
}

impl From<std::io::Error> for CliError {
    fn from(err: std::io::Error) -> Self {
        Self::Io(err)
    }
}

impl From<searchnos_db::SearchnosDBError> for CliError {
    fn from(err: searchnos_db::SearchnosDBError) -> Self {
        Self::Database(err)
    }
}

impl From<ndb::Error> for CliError {
    fn from(err: ndb::Error) -> Self {
        Self::Ndb(err)
    }
}

pub(crate) fn open_database(db_path: &str) -> Result<SearchnosDB, CliError> {
    Ok(SearchnosDB::open(db_path)?)
}

pub(crate) fn default_progress_style() -> ProgressStyle {
    ProgressStyle::with_template(
        "{percent:>3}%|{bar:40}| {pos}/{len} [{elapsed_precise}<{eta_precise}, {per_sec_ev}]",
    )
    .expect("progress style")
    .with_key("per_sec_ev", |state: &ProgressState, w: &mut dyn Write| {
        let _ = write!(w, "{:.2} ev/s", state.per_sec());
    })
}

pub(crate) fn event_stream_progress_style() -> ProgressStyle {
    ProgressStyle::with_template("{spinner} {pos} events [{elapsed_precise}, {per_sec_ev}]")
        .expect("progress style")
        .with_key("per_sec_ev", |state: &ProgressState, w: &mut dyn Write| {
            let _ = write!(w, "{:.2} ev/s", state.per_sec());
        })
}

pub(crate) fn byte_progress_style() -> ProgressStyle {
    ProgressStyle::with_template(
        "{percent:>3}%|{bar:40}| {bytes}/{total_bytes} [{elapsed_precise}<{eta_precise}, {bytes_per_sec}]",
    )
    .expect("progress style")
}
