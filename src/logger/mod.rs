pub mod logger;

pub use logger::{
    LogLevel, Logger, LoggerConfig, SimpleLogger, flush_logger, init_logger, init_logger_default,
    init_logger_with_config, shutdown_logger,
};
