pub mod logger;

pub use logger::{
    flush_logger, init_logger, init_logger_default, shutdown_logger, LogLevel, Logger,
    SimpleLogger,
};
