pub trait GenerateFrameRgb8 {
    type Error;

    fn next_frame(&mut self) -> Result<FrameRgb8, Self::Error>;
}

// frame-specific errors
#[derive(Debug)]
pub enum FrameError {
    IncompatibleSizes { expected: usize, got: usize },
}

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

#[derive(Clone)]
pub struct FrameRgb8 {
    //fijarse mas adelante el tema de los sealed trait pattern para hacer que solamente sea generic sobre un conjunto de tipos....
    data: Vec<u8>,
    width: usize,
    height: usize,
}

impl FrameRgb8 {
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

    pub fn data(&self) -> &[u8] {
        &self.data
    }

    pub fn dimensions(&self) -> (usize, usize) {
        (self.width, self.height)
    }

    pub fn width(&self) -> usize {
        self.width
    }
    pub fn height(&self) -> usize {
        self.height
    }
    pub fn len(&self) -> usize {
        self.data.len()
    }
    pub fn is_empty(&self) -> bool {
        self.data.len() == 0
    }

    pub fn into_data(self) -> Vec<u8> {
        self.data
    }

    // funcion temporal para facilitar demos sin involucrar la UI egui todavia
    pub fn display_opencv(&self, window_name: &str) -> opencv::Result<()> {
        use opencv::{core, highgui, imgproc, prelude::*};
        let (w, h) = self.dimensions();

        // Create Mat with RGB data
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
