use crate::user_storage::errors::FileError;
use std::fs::File;
use std::io::{BufRead, BufReader};

pub struct Config {
    path_file: String,
}

impl Config {
    pub fn load() -> Result<Self, FileError> {
        let file = File::open("src/user_storage/user_storage.conf").map_err(FileError::Io)?;
        let reader = BufReader::new(file);

        for line_res in reader.lines() {
            let line = line_res.map_err(FileError::Io)?;
            let line = line.trim();

            if line.starts_with("path_file=") {
                let path = line["path_file=".len()..].to_string();
                return Ok(Config { path_file: path });
            }
        }

        Err(FileError::InvalidLine(
            "path_file not found in config".to_string(),
        ))
    }

    pub fn get_path_file(&self) -> &String {
        &self.path_file
    }
}
