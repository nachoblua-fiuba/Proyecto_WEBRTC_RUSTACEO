use std::io::{BufReader, Read};
use std::net::TcpStream;

/// Lee desde el stream hasta encontrar el delimitador de mensaje
pub fn read_until_delimiter(
    reader: &mut BufReader<TcpStream>,
    delimiter: &str,
) -> Result<Option<String>, std::io::Error> {
    let mut buffer = Vec::new();
    let mut temp = [0u8; 1];
    let delim_bytes = delimiter.as_bytes();
    let mut window = Vec::with_capacity(delim_bytes.len());
    loop {
        match reader.read(&mut temp) {
            Ok(0) => return Ok(None),
            Ok(_) => {
                buffer.push(temp[0]);
                window.push(temp[0]);
                if window.len() > delim_bytes.len() {
                    window.remove(0);
                }
                if window == delim_bytes {
                    let len = buffer.len() - delim_bytes.len();
                    let message = String::from_utf8_lossy(&buffer[..len]).to_string();
                    return Ok(Some(message));
                }
            }
            Err(e) => return Err(e),
        }
    }
}
