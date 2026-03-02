/// trait para generar frames rgb8 desde una fuente de video
pub trait GenerateFrameRgb8 {
    type Error;

    fn next_frame(&mut self) -> Result<FrameRgb8, Self::Error>;
}

/// errores especificos de frames
#[derive(Debug)]
pub enum FrameError {
    IncompatibleSizes { expected: usize, got: usize },
}

/// errores durante la captura de frames
#[derive(Debug)]
pub enum CaptureError<E> {
    FrameError(FrameError),
    GenerationError(E),
}

impl<E> From<FrameError> for CaptureError<E> {
    fn from(err: FrameError) -> Self {
        CaptureError::FrameError(err)
    }
}

/// representa un frame de video en formato rgb8 (3 bytes por pixel)
#[derive(Clone)]
pub struct FrameRgb8 {
    data: Vec<u8>,
    width: usize,
    height: usize,
}

impl FrameRgb8 {
    /// crea un nuevo frame rgb8 validando que los datos coincidan con las dimensiones
    pub fn new(data: Vec<u8>, width: usize, height: usize) -> Result<Self, FrameError> {
        let expected = width * height * 3;
        if data.len() == expected {
            Ok(Self {
                data,
                width,
                height,
            })
        } else {
            Err(FrameError::IncompatibleSizes {
                expected,
                got: data.len(),
            })
        }
    }

    /// retorna una referencia a los datos del frame
    pub fn data(&self) -> &[u8] {
        &self.data
    }

    /// retorna las dimensiones (ancho, alto) del frame
    pub fn dimensions(&self) -> (usize, usize) {
        (self.width, self.height)
    }

    /// retorna el ancho del frame
    pub fn width(&self) -> usize {
        self.width
    }
    /// retorna el alto del frame
    pub fn height(&self) -> usize {
        self.height
    }
    /// retorna la cantidad de bytes del frame
    pub fn len(&self) -> usize {
        self.data.len()
    }
    /// verifica si el frame esta vacio
    pub fn is_empty(&self) -> bool {
        self.data.len() == 0
    }

    /// consume el frame y retorna los datos
    pub fn into_data(self) -> Vec<u8> {
        self.data
    }

    /// muestra el frame usando opencv (para demos)
    pub fn display_opencv(&self, window_name: &str) -> opencv::Result<()> {
        use opencv::{core, highgui, imgproc, prelude::*};
        let (w, h) = self.dimensions();

        // crear Mat con datos RGB
        let mut mat_rgb = core::Mat::new_rows_cols_with_default(
            h as i32,
            w as i32,
            core::CV_8UC3,
            core::Scalar::default(),
        )?;
        mat_rgb.data_bytes_mut()?.copy_from_slice(self.data());

        let mut mat_bgr = core::Mat::default();
        imgproc::cvt_color_def(&mat_rgb, &mut mat_bgr, imgproc::COLOR_RGB2BGR)?;
        highgui::imshow(window_name, &mat_bgr)?;
        Ok(())
    }

    /// convierte el frame a formato colorimage de egui
    pub fn render_egui(&self) -> eframe::egui::ColorImage {
        let pixels: Vec<eframe::egui::Color32> = self
            .data
            .chunks_exact(3)
            .map(|rgb| eframe::egui::Color32::from_rgb(rgb[0], rgb[1], rgb[2]))
            .collect();

        eframe::egui::ColorImage {
            size: [self.width, self.height],
            pixels,
        }
    }
}
