use std::collections::HashMap;
use std::fs::File;
use std::io::{self, BufWriter, Write};
use std::path::PathBuf;
use std::time::Instant;
use crate::config::utils::{
    load_int_or_default,
    load_usize_or_default,
};

pub enum WriterInternalCommand {
    AcceptTransfer { stream_id: u16, path: PathBuf },
    RejectTransfer { stream_id: u16 },
}
pub struct SctpBufferConfig {
    pub small_file_max: u64,
    pub medium_file_max: u64,

    pub buffer_small: usize,
    pub buffer_medium: usize,
    pub buffer_large: usize,
}

impl SctpBufferConfig {
    pub fn load() -> Self {
        Self {
            small_file_max: load_int_or_default(
                "sctp",
                "small_file_max_bytes",
                1_000_000,
            ),
            medium_file_max: load_int_or_default(
                "sctp",
                "medium_file_max_bytes",
                100_000_000,
            ),

            buffer_small: load_usize_or_default(
                "sctp",
                "buffer_small",
                8 * 1024,
            ),
            buffer_medium: load_usize_or_default(
                "sctp",
                "buffer_medium",
                64 * 1024,
            ),
            buffer_large: load_usize_or_default(
                "sctp",
                "buffer_large",
                1024 * 1024,
            ),
        }
    }
}
pub struct PendingTransfer {
    filename: String,
    total_size: u64,
    received_at: Instant,
}

impl PendingTransfer {
    pub fn filename(&self) -> &str {
        &self.filename
    }

    pub fn received_at(&self) -> Instant {
        self.received_at
    }
}

pub struct IncomingFile {
    file: BufWriter<File>,
    filepath: PathBuf,
    total_size: u64,
    received_size: u64,
    last_chunk_time: Instant,
}

impl IncomingFile {
    pub fn total_size(&self) -> u64 {
        self.total_size
    }

    pub fn received_size(&self) -> u64 {
        self.received_size
    }

    pub fn path(&self) -> &PathBuf {
        &self.filepath
    }
}

pub struct FileWriter {
    active_files: HashMap<u16, IncomingFile>,
    pending_metadata: HashMap<u16, PendingTransfer>,
}

impl FileWriter {
    pub fn new() -> Self {
        Self {
            active_files: HashMap::new(),
            pending_metadata: HashMap::new(),
        }
    }

    /// Guarda la metadata temporalmente hasta que la UI decida
    pub fn receive_metadata(
        &mut self,
        stream_id: u16,
        filename: String,
        total_size: u64,
    ) {
        let pending = PendingTransfer {
            filename,
            total_size,
            received_at: Instant::now(),
        };
        
        self.pending_metadata.insert(stream_id, pending);
    }

    /// La UI llama esto cuando el usuario acepta y elige la ruta
    pub fn accept_transfer(
        &mut self,
        stream_id: u16,
        save_path: PathBuf,
    ) -> io::Result<()> {
        let pending = self.pending_metadata.remove(&stream_id)
            .ok_or_else(|| io::Error::new(
                io::ErrorKind::NotFound,
                "No hay metadata pendiente para este stream"
            ))?;

        // ← Resolver conflicto de nombre
        let save_path = FileWriter::resolve_unique_path(save_path);

        // Crear el archivo en la ruta elegida
        let file = File::create(&save_path)?;

        // Buffer adaptativo según tamaño
        let cfg = SctpBufferConfig::load();

        let buffer_size = if pending.total_size < cfg.small_file_max {
            cfg.buffer_small
        } else if pending.total_size < cfg.medium_file_max {
            cfg.buffer_medium
        } else {
            cfg.buffer_large
        };

        let file = BufWriter::with_capacity(buffer_size, file);

        let incoming = IncomingFile {
            file,
            filepath: save_path,
            total_size: pending.total_size,
            received_size: 0,
            last_chunk_time: Instant::now(),
        };

        self.active_files.insert(stream_id, incoming);
        Ok(())
    }


    /// La UI llama esto cuando el usuario rechaza
    pub fn reject_transfer(&mut self, stream_id: u16) -> bool {
        self.pending_metadata.remove(&stream_id).is_some()
    }

    pub fn handle_chunk(
        &mut self,
        stream_id: u16,
        _sequence: u64,
        data: Vec<u8>,
    ) -> io::Result<bool> {
        if let Some(incoming) = self.active_files.get_mut(&stream_id) {
            incoming.file.write_all(&data)?;
            incoming.received_size += data.len() as u64;
            incoming.last_chunk_time = Instant::now();

            let is_complete = incoming.received_size >= incoming.total_size;

            if is_complete {
                incoming.file.flush()?;
                // NO removemos el archivo aquí - se hará después de enviar el evento
            }

            Ok(is_complete)
        } else {
            Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!("Stream {} no está activo (quizás no fue aceptado)", stream_id),
            ))
        }
    }

    pub fn cancel_transfer(&mut self, stream_id: u16) -> io::Result<Option<PathBuf>> {
        if let Some(incoming) = self.active_files.remove(&stream_id) {
            let filepath = incoming.filepath.clone();
            drop(incoming.file);
            std::fs::remove_file(&filepath)?;
            Ok(Some(filepath))
        } else {
            Ok(None)
        }
    }

    pub fn is_transfer_accepted(&self, stream_id: u16) -> bool {
        self.active_files.contains_key(&stream_id)
    }

    pub fn is_transfer_pending(&self, stream_id: u16) -> bool {
        self.pending_metadata.contains_key(&stream_id)
    }

    pub fn get_incoming(&self, stream_id: u16) -> Option<&IncomingFile> {
        self.active_files.get(&stream_id)
    }

    pub fn get_incoming_mut(&mut self, stream_id: u16) -> Option<&mut IncomingFile> {
        self.active_files.get_mut(&stream_id)
    }

    /// Limpia un archivo completado del HashMap
    /// Se debe llamar DESPUÉS de enviar UiEvent::TransferCompleted
    pub fn cleanup_completed(&mut self, stream_id: u16) {
        self.active_files.remove(&stream_id);
    }

    pub fn resolve_unique_path(path: PathBuf) -> PathBuf {
        if !path.exists() {
            return path;
        }

        let stem = path
            .file_stem()
            .and_then(|s| s.to_str())
            .unwrap_or("file")
            .to_string();

        let ext = path
            .extension()
            .and_then(|e| e.to_str())
            .map(|e| format!(".{}", e))
            .unwrap_or_default();

        let parent = path.parent().unwrap_or(std::path::Path::new("."));

        let mut counter = 1u32;
        loop {
            let candidate = parent.join(format!("{} ({}){}", stem, counter, ext));
            if !candidate.exists() {
                return candidate;
            }
            counter += 1;
        }
    }

}

impl Default for FileWriter {
    fn default() -> Self {
        Self::new()
    }
}