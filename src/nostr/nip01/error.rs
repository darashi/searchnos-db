use thiserror::Error;

#[derive(Debug, Error)]
pub enum EventError {
    #[error("invalid event json: {0}")]
    InvalidJson(String),
    #[error("invalid event id")]
    InvalidId,
    #[error("invalid signature")]
    InvalidSignature,
}

#[derive(Debug, Error)]
pub enum FilterError {
    #[error(transparent)]
    Parse(#[from] nostrwire::ParseError),
    #[error("unknown filter field '{0}'")]
    UnknownField(String),
}
