use std::fmt;
use std::io;

/// Enum representing errors when handling the users file
#[derive(Debug)]
pub enum FileError {
    Io(io::Error),
    InvalidLine(String),
    InvalidId(String),
}

impl fmt::Display for FileError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            FileError::Io(err) => write!(f, "I/O error while accessing the file: {}", err),
            FileError::InvalidLine(line) => {
                write!(f, "Invalid line format in users file: {}", line)
            }
            FileError::InvalidId(line) => write!(f, "Invalid user ID in line: {}", line),
        }
    }
}

impl std::error::Error for FileError {}

impl From<io::Error> for FileError {
    fn from(err: io::Error) -> Self {
        FileError::Io(err)
    }
}
