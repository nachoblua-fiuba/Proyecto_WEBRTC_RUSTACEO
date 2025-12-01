pub mod logger;

pub use logger::{
    flush_logger, init_logger, init_logger_default, init_logger_with_config, shutdown_logger,
    LoggerConfig, LogLevel, Logger, SimpleLogger,
};
