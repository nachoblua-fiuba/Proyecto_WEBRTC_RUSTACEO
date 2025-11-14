use std::collections::HashMap;
use std::fs::{OpenOptions};
use std::io::{BufReader};
use crate::signaling_server::server_entities::User;
use crate::user_storage::errors::FileError;
use crate::user_storage::config::Config;
use crate::user_storage::parse::{escape_field, parse_line, parser_user};

pub fn load_users_from_reader<R: std::io::BufRead>(reader: R) -> Result<HashMap<u64, User>, FileError> {
    let mut users_map = HashMap::new();
    for line_res in reader.lines() {
        let line = line_res.map_err(FileError::Io)?;
        if line.trim().is_empty() {
            continue;
        }
        let (id, username, password) = parse_line(&line)?;
        let user = parser_user(id, (username, password));
        users_map.insert(id, user);
    }
    Ok(users_map)
}

pub fn load_users() -> Result<HashMap<u64, User>, FileError> {
    let config = Config::load()?; // cargar config
    let file_path = config.get_path_file();

    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .open(file_path)?;
    
    let reader = BufReader::new(file);
    load_users_from_reader(reader)
}

pub fn save_user(user: &User) -> Result<(), FileError> {
    let config = match Config::load() {
        Ok(c) => c,
        Err(e) => {
            println!("Failed to load config: {:?}", e);
            return Err(e);
        }
    };
    let file_path = config.get_path_file();

    let mut file = OpenOptions::new()
        .append(true)
        .create(true)
        .open(file_path)
        .map_err(FileError::Io)?;

    save_user_to_writer(&mut file, user)
}

pub fn save_user_to_writer<W: std::io::Write>(mut writer: W, user: &User) -> Result<(), FileError> {
    let id = user.get_id();
    let username = escape_field(user.get_username());
    let password = escape_field(user.get_password());
    let line = format!("{},{},{}\n", id, username, password);
    writer.write_all(line.as_bytes()).map_err(FileError::Io)?;
    Ok(())
}

#[cfg(test)]
mod file_tests {
    use super::*;
    use std::io::Cursor;
    use crate::signaling_server::server_entities::User;

    fn make_test_user(id: u64, username: &str, password: &str) -> User {
        User::new(id, username.to_string(), password.to_string())
    }

    #[test]
    fn test_save_and_load_single_user() {
        let user = make_test_user(1, "alice", "p,ass\\word\nnew");
        let mut buffer = Cursor::new(Vec::new());

        save_user_to_writer(&mut buffer, &user).unwrap();
        buffer.set_position(0);

        let users_map = load_users_from_reader(buffer).unwrap();
        let loaded_user = users_map.get(&1).unwrap();

        assert_eq!(loaded_user.get_id(), 1);
        assert_eq!(loaded_user.get_username(), "alice");
        assert_eq!(loaded_user.get_password(), "p,ass\\word\nnew");
    }

    #[test]
    fn test_load_multiple_users() {
        let users = vec![
            make_test_user(1, "alice", "123"),
            make_test_user(2, "bob", "p,ass"),
            make_test_user(3, "carol", "line\nbreak"),
        ];

        let mut buffer = Cursor::new(Vec::new());
        for user in &users {
            save_user_to_writer(&mut buffer, user).unwrap();
        }

        buffer.set_position(0);
        let loaded_map = load_users_from_reader(buffer).unwrap();

        for user in users {
            let loaded = loaded_map.get(&user.get_id()).unwrap();
            assert_eq!(loaded.get_username(), user.get_username());
            assert_eq!(loaded.get_password(), user.get_password());
        }
    }
}
