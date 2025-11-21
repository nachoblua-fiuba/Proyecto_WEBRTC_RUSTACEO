use crate::signaling_server::server_entities::User;
use crate::user_storage::errors::FileError;

/// Escapa los caracteres especiales en un campo
pub fn escape_field(field: &str) -> String {
    field
        .replace('\\', "\\\\")
        .replace(',', "\\,")
        .replace('\n', "\\n")
}

/// Deshace el escape
fn unescape_field(field: &str) -> String {
    let mut result = String::new();
    let mut chars = field.chars();
    while let Some(c) = chars.next() {
        if c == '\\' {
            if let Some(next) = chars.next() {
                match next {
                    '\\' => result.push('\\'),
                    ',' => result.push(','),
                    'n' => result.push('\n'),
                    other => {
                        result.push('\\');
                        result.push(other);
                    }
                }
            } else {
                result.push('\\');
            }
        } else {
            result.push(c);
        }
    }
    result
}

/// Parsea una línea en id, username, password con escape
pub fn parse_line(line: &str) -> Result<(u64, String, String), FileError> {
    let mut parts = Vec::new();
    let mut current = String::new();
    let mut chars = line.chars();
    while let Some(c) = chars.next() {
        if c == ',' {
            if current.ends_with('\\') {
                current.pop();
                current.push(',');
            } else {
                parts.push(current);
                current = String::new();
            }
        } else {
            current.push(c);
        }
    }
    parts.push(current);

    if parts.len() != 3 {
        return Err(FileError::InvalidLine(line.to_string()));
    }

    let id: u64 = parts[0]
        .parse()
        .map_err(|_| FileError::InvalidId(line.to_string()))?;

    let username = unescape_field(&parts[1]);
    let password = unescape_field(&parts[2]);

    Ok((id, username, password))
}

pub fn parser_user(id: u64, credentials: (String, String)) -> User {
    let (username, password) = credentials;
    User::new(id, username, password)
}

#[cfg(test)]
mod parse_tests {
    use super::*;

    #[test]
    fn test_escape_and_unescape() {
        let original = r"my,user\nname\with\slashes";
        let escaped = escape_field(original);
        let unescaped = crate::user_storage::parse::unescape_field(&escaped);
        assert_eq!(original, unescaped);
    }

    #[test]
    fn test_parse_line_normal() {
        let line = "1,alice,password";
        let (id, username, password) = parse_line(line).unwrap();
        assert_eq!(id, 1);
        assert_eq!(username, "alice");
        assert_eq!(password, "password");
    }

    #[test]
    fn test_parse_line_with_escaped_chars() {
        let line = "2,bob\\,the\\,builder,p\\,ass\\nword";
        let (id, username, password) = parse_line(line).unwrap();
        assert_eq!(id, 2);
        assert_eq!(username, "bob,the,builder");
        assert_eq!(password, "p,ass\nword");
    }

    #[test]
    fn test_parser_user() {
        let user = parser_user(10, ("alice".to_string(), "secret".to_string()));
        assert_eq!(user.get_id(), 10);
        assert_eq!(user.get_username(), "alice");
        assert_eq!(user.get_password(), "secret");
        assert!(matches!(
            user.get_state(),
            crate::signaling_server::server_entities::UserState::Disconnected
        ));
    }

    #[test]
    fn test_invalid_line_error() {
        let line = "1,alice"; // solo dos campos
        let result = parse_line(line);
        assert!(matches!(
            result,
            Err(crate::user_storage::errors::FileError::InvalidLine(_))
        ));
    }

    #[test]
    fn test_invalid_id_error() {
        let line = "abc,alice,password"; // ID no numérico
        let result = parse_line(line);
        assert!(matches!(
            result,
            Err(crate::user_storage::errors::FileError::InvalidId(_))
        ));
    }
}
