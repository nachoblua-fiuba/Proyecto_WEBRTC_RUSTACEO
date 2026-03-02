use crate::config::utils::{load_int_or_default, load_usize_or_default};
use std::collections::HashMap;
use std::fs::File;
use std::io::{self, BufWriter, Write};
use std::path::PathBuf;
use std::time::Instant;

/// Se usan para comunicar la decisión de la UI sobre una transferencia entrante
pub enum WriterInternalCommand {
    AcceptTransfer { stream_id: u16, path: PathBuf },
    RejectTransfer { stream_id: u16 },
}

/// Configuración de tamaños de buffer para escritura de archivos entrantes.
pub struct SctpBufferConfig {
    pub small_file_max: u64,
    pub medium_file_max: u64,

    pub buffer_small: usize,
    pub buffer_medium: usize,
    pub buffer_large: usize,
}

impl SctpBufferConfig {
    /// Carga la configuración de buffers desde la sección `[sctp]`.
    pub fn load() -> Self {
        Self {
            small_file_max: load_int_or_default("sctp", "small_file_max_bytes", 1_000_000),
            medium_file_max: load_int_or_default("sctp", "medium_file_max_bytes", 100_000_000),

            buffer_small: load_usize_or_default("sctp", "buffer_small", 8 * 1024),
            buffer_medium: load_usize_or_default("sctp", "buffer_medium", 64 * 1024),
            buffer_large: load_usize_or_default("sctp", "buffer_large", 1024 * 1024),
        }
    }
}

/// Transferencia entrante pendiente de decisión por parte de la UI.
pub struct PendingTransfer {
    filename: String,
    total_size: u64,
    received_at: Instant,
}

impl PendingTransfer {
    /// Devuelve el nombre del archivo ofrecido.
    pub fn filename(&self) -> &str {
        &self.filename
    }

    /// Devuelve el instante en que se recibió la metadata.
    pub fn received_at(&self) -> Instant {
        self.received_at
    }
}

/// Archivo entrante aceptado y en proceso de recepción.
pub struct IncomingFile {
    file: BufWriter<File>,
    filepath: PathBuf,
    total_size: u64,
    received_size: u64,
    last_chunk_time: Instant,
}

impl IncomingFile {
    /// Devuelve el tamaño total esperado del archivo en bytes.
    pub fn total_size(&self) -> u64 {
        self.total_size
    }

    /// Devuelve los bytes recibidos hasta el momento.
    pub fn received_size(&self) -> u64 {
        self.received_size
    }

    /// Devuelve la ruta donde se está escribiendo el archivo.
    pub fn path(&self) -> &PathBuf {
        &self.filepath
    }
}

/// Gestiona las transferencias de archivos entrantes.
pub struct FileWriter {
    active_files: HashMap<u16, IncomingFile>,
    pending_metadata: HashMap<u16, PendingTransfer>,
}

impl FileWriter {
    /// Crea un `FileWriter` sin transferencias activas ni pendientes.
    pub fn new() -> Self {
        Self {
            active_files: HashMap::new(),
            pending_metadata: HashMap::new(),
        }
    }

    /// Guarda la metadata temporalmente hasta que la UI decida
    pub fn receive_metadata(&mut self, stream_id: u16, filename: String, total_size: u64) {
        let pending = PendingTransfer {
            filename,
            total_size,
            received_at: Instant::now(),
        };
        self.pending_metadata.insert(stream_id, pending);
    }

    /// Acepta una transferencia pendiente y abre el archivo de destino en disco.
    pub fn accept_transfer(&mut self, stream_id: u16, save_path: PathBuf) -> io::Result<()> {
        let pending = self.pending_metadata.remove(&stream_id).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::NotFound,
                "No hay metadata pendiente para este stream",
            )
        })?;
        let save_path = FileWriter::resolve_unique_path(save_path);
        let file = File::create(&save_path)?;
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

    /// Rechaza una transferencia pendiente y elimina su metadata.
    pub fn reject_transfer(&mut self, stream_id: u16) -> bool {
        self.pending_metadata.remove(&stream_id).is_some()
    }

    /// Escribe un chunk de datos en el archivo activo del stream.
    ///
    /// Devuelve `Ok(true)` si la transferencia está completa (bytes recibidos
    /// >= tamaño total), `Ok(false)` si aún faltan chunks.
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
            }

            Ok(is_complete)
        } else {
            Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!(
                    "Stream {} no está activo (quizás no fue aceptado)",
                    stream_id
                ),
            ))
        }
    }

    /// Cancela una transferencia activa, elimina el archivo parcial del disco
    /// y devuelve su ruta si existía.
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

    /// Devuelve `true` si la transferencia fue aceptada y hay un archivo activo.
    pub fn is_transfer_accepted(&self, stream_id: u16) -> bool {
        self.active_files.contains_key(&stream_id)
    }

    /// Devuelve `true` si la transferencia está pendiente de decisión por la UI.
    pub fn is_transfer_pending(&self, stream_id: u16) -> bool {
        self.pending_metadata.contains_key(&stream_id)
    }

    // Devuelve una referencia al archivo activo del stream, si existe.
    pub fn get_incoming(&self, stream_id: u16) -> Option<&IncomingFile> {
        self.active_files.get(&stream_id)
    }

    /// Devuelve una referencia mutable al archivo activo del stream, si existe.
    pub fn get_incoming_mut(&mut self, stream_id: u16) -> Option<&mut IncomingFile> {
        self.active_files.get_mut(&stream_id)
    }

    /// Elimina un archivo completado del mapa de activos.
    pub fn cleanup_completed(&mut self, stream_id: u16) {
        self.active_files.remove(&stream_id);
    }

    /// Devuelve una ruta única para el archivo, añadiendo un contador
    /// si ya existe un archivo con ese nombre.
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
