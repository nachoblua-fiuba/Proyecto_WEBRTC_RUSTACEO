use std::error::Error;
use opencv::{core::{Mat, MatTrait, CV_8UC3}, highgui, imgcodecs, imgproc};

#[derive(Debug, Clone)]
pub enum PixelFormat {
    RGB8,
    YUV420,
}

#[derive(Debug)]
pub struct DecodedFrame {
    data: Vec<u8>,
    width: u32,
    height: u32,
    format: PixelFormat,
}

impl DecodedFrame {
    pub fn new(data: Vec<u8>, width: u32, height: u32, format: PixelFormat) -> Self {
        Self {
            data,
            width,
            height,
            format,
        }
    }
    
    pub fn dimensions(&self) -> (u32, u32) {
        (self.width, self.height)
    }
    
    pub fn width(&self) -> u32 {
        self.width
    }
    
    pub fn height(&self) -> u32 {
        self.height
    }
    
    pub fn format(&self) -> &PixelFormat {
        &self.format
    }
    
    pub fn data(&self) -> &[u8] {
        &self.data
    }
    
    pub fn to_rgb8(&self) -> Result<Vec<u8>, Box<dyn Error>> {
        match self.format {
            PixelFormat::RGB8 => Ok(self.data.clone()),
            PixelFormat::YUV420 => {
                // For now, assume data is already converted
                // In a real implementation, you'd do YUV->RGB conversion here
                Ok(self.data.clone())
            }
        }
    }
    
    pub fn save_as_png(&self, path: &str) -> Result<(), Box<dyn Error>> {
        // Convert RGB data to BGR for OpenCV
        let rgb_data = self.to_rgb8()?;
        let mut bgr_data = Vec::with_capacity(rgb_data.len());
        for chunk in rgb_data.chunks(3) {
            if chunk.len() == 3 {
                bgr_data.push(chunk[2]); // B
                bgr_data.push(chunk[1]); // G  
                bgr_data.push(chunk[0]); // R
            }
        }
        
        // Create OpenCV Mat using safe method
        let mat = Mat::from_slice_2d(&bgr_data.chunks(self.width as usize * 3)
            .map(|row| row.to_vec())
            .collect::<Vec<Vec<u8>>>())?;
        
        // Save using OpenCV
        imgcodecs::imwrite(path, &mat, &opencv::core::Vector::new())?;
        Ok(())
    }
    
    pub fn len(&self) -> usize {
        self.data.len()
    }
    
    pub fn is_empty(&self) -> bool {
        self.data.is_empty()
    }
    
    pub fn display_opencv(&self, window_name: &str) -> Result<(), Box<dyn Error>> {
        match self.format {
            PixelFormat::YUV420 => {
                println!("YUV420 display not implemented yet");
            }
            PixelFormat::RGB8 => {
                // Create RGB Mat using safe from_bytes method
                let rgb_mat_ref = Mat::from_bytes::<u8>(&self.data)?;
                let mut rgb_mat = rgb_mat_ref.clone_pointee();
                
                // Reshape to proper RGB dimensions (height x width x 3)
                let mut rgb_reshaped = rgb_mat.reshape_mut(3, self.height as i32)?;
                let mut rgb_reshaped_mat = rgb_reshaped.clone_pointee();

                // Convert RGB to BGR for display
                let mut bgr_mat = Mat::default();
                imgproc::cvt_color(&rgb_reshaped, &mut bgr_mat, imgproc::COLOR_RGB2BGR, 0)?;
                
                // Display
                highgui::imshow(window_name, &bgr_mat)?;
            }
        }
        
        Ok(())
    }
}