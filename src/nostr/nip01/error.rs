use std::error::Error;
use std::fmt;

#[derive(Debug)]
pub enum EventError {
    InvalidJson(String),
    InvalidId,
    InvalidSignature,
}

impl fmt::Display for EventError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidJson(message) => write!(f, "invalid event json: {message}"),
            Self::InvalidId => f.write_str("invalid event id"),
            Self::InvalidSignature => f.write_str("invalid signature"),
        }
    }
}

impl Error for EventError {}

#[derive(Debug)]
pub enum FilterError {
    Parse(nostrwire::ParseError),
    UnknownField(String),
}

impl fmt::Display for FilterError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Parse(err) => fmt::Display::fmt(err, f),
            Self::UnknownField(field) => write!(f, "unknown filter field '{field}'"),
        }
    }
}

impl Error for FilterError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Parse(err) => err.source(),
            Self::UnknownField(_) => None,
        }
    }
}

impl From<nostrwire::ParseError> for FilterError {
    fn from(err: nostrwire::ParseError) -> Self {
        Self::Parse(err)
    }
}
