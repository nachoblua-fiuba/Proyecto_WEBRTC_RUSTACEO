use std::collections::HashMap;
use crate::user_storage::errors::FileError;

#[derive(Debug)]
pub struct AppConfig {
    sections: std::collections::HashMap<String, std::collections::HashMap<String, String>>,
}

impl AppConfig {
    pub fn load(path: &str) -> Result<Self, FileError> {
        use std::fs::File;
        use std::io::{BufRead, BufReader};

        let file = File::open(path).map_err(FileError::Io)?;
        let reader = BufReader::new(file);

        let mut current_section = None;
        let mut sections = HashMap::<String, HashMap<String, String>>::new();

        for line_res in reader.lines() {
            let line = line_res.map_err(FileError::Io)?;
            let line = line.trim();

            if line.is_empty() || line.starts_with('#') {
                continue;
            }

            // Nueva sección
            if line.starts_with('[') && line.ends_with(']') {
                let section = line[1..line.len() - 1].to_string();
                sections.entry(section.clone()).or_default();
                current_section = Some(section);
                continue;
            }

            // key=value
            if let Some((k, v)) = line.split_once('=') {
                let section_name =
                    current_section.clone().ok_or_else(|| {
                        FileError::InvalidLine("key outside a section".into())
                    })?;

                let sec = sections
                    .get_mut(&section_name)
                    .expect("Section just created but missing");

                sec.insert(k.trim().to_string(), v.trim().to_string());
            } else {
                return Err(FileError::InvalidLine(format!("Invalid line: {line}")));
            }
        }

        Ok(AppConfig { sections })
    }

    /// Devuelve una sección entera como HashMap
    pub fn get_section(&self, name: &str) -> Option<&HashMap<String, String>> {
        self.sections.get(name)
    }

    /// Obtener key dentro de una sección
    pub fn get(&self, section: &str, key: &str) -> Option<&str> {
        self.sections.get(section)?.get(key).map(|s| s.as_str())
    }

}

