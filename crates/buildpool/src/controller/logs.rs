use serde::{Deserialize, Serialize};

#[derive(Debug, Serialize, Deserialize)]
pub struct LogEntry {
    pub cursor: i64,
    pub attempt: u16,
    pub stream: String,
    pub text: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct LogPage {
    pub entries: Vec<LogEntry>,
    pub status: String,
    pub complete: bool,
}
