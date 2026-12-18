//! Live output of a pull job, kept in the submitter's private spool. The
//! controller never receives it: it sees only the opaque ticket.
use crate::controller::{LogEntry, LogPage};
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use std::{
    fs::{File, OpenOptions},
    io::{self, BufRead, BufReader, Read, Seek, SeekFrom, Write},
    os::unix::fs::OpenOptionsExt,
    path::Path,
};

/// Matches the controller's page size, so callers can share a reader.
const PAGE: usize = 64;
/// The executor stops capturing at 2 MiB; JSON escaping may expand it.
const MAX_LINE: u64 = 16 * 1024 * 1024;

#[derive(Serialize)]
struct Row<'a> {
    attempt: u16,
    stream: &'a str,
    text: &'a str,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Stored {
    attempt: u16,
    stream: String,
    text: String,
}

/// Append one batch with a single write, so a reader sees whole lines only.
pub(crate) fn append_log(path: &Path, attempt: u16, rows: &[(&str, String)]) -> Result<()> {
    if rows.is_empty() {
        return Ok(());
    }
    let mut batch = Vec::new();
    for (stream, text) in rows {
        serde_json::to_writer(
            &mut batch,
            &Row {
                attempt,
                stream,
                text,
            },
        )?;
        batch.push(b'\n');
    }
    OpenOptions::new()
        .append(true)
        .create(true)
        .mode(0o600)
        .open(path)?
        .write_all(&batch)?;
    Ok(())
}

/// A cursor is the byte offset just past an entry. The status is read by the
/// caller before the file, so a terminal page holds every line written.
pub(super) fn page(path: &Path, after: i64, status: String, terminal: bool) -> Result<LogPage> {
    let offset = u64::try_from(after).map_err(|_| anyhow::anyhow!("invalid log cursor"))?;
    let mut file = match File::open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound && offset == 0 => {
            return Ok(LogPage {
                entries: Vec::new(),
                status,
                complete: terminal,
            });
        }
        Err(error) => return Err(error.into()),
    };
    ensure!(offset <= file.metadata()?.len(), "invalid log cursor");
    if offset > 0 {
        let mut previous = [0_u8];
        file.seek(SeekFrom::Start(offset - 1))?;
        file.read_exact(&mut previous)?;
        ensure!(previous == *b"\n", "invalid log cursor");
    }
    file.seek(SeekFrom::Start(offset))?;
    let mut reader = BufReader::new(file);
    let mut cursor = offset;
    let mut entries = Vec::new();
    let mut line = Vec::new();
    while entries.len() <= PAGE {
        line.clear();
        let read = (&mut reader).take(MAX_LINE).read_until(b'\n', &mut line)?;
        // A line without its newline is still being written.
        if read == 0 || line.last() != Some(&b'\n') {
            ensure!(read < MAX_LINE as usize, "oversized log entry");
            break;
        }
        cursor += read as u64;
        let stored: Stored = serde_json::from_slice(&line)?;
        entries.push(LogEntry {
            cursor: i64::try_from(cursor)?,
            attempt: stored.attempt,
            stream: stored.stream,
            text: stored.text,
        });
    }
    let complete = entries.len() <= PAGE;
    entries.truncate(PAGE);
    Ok(LogPage {
        entries,
        status,
        complete: complete && terminal,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pages_resume_after_a_cursor_and_skip_partial_lines() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let path = tmp.path().join("logs");
        let empty = page(&path, 0, "queued".into(), false)?;
        assert!(empty.entries.is_empty() && !empty.complete);
        assert!(page(&path, 3, "queued".into(), false).is_err());
        let rows: Vec<_> = (0..70).map(|n| ("stdout", format!("line {n}\n"))).collect();
        append_log(&path, 1, &rows)?;
        append_log(&path, 1, &[("stderr", "done\n".into())])?;
        let first = page(&path, 0, "running".into(), false)?;
        assert_eq!(first.entries.len(), PAGE);
        assert_eq!(first.entries[0].text, "line 0\n");
        let cursor = first.entries[PAGE - 1].cursor;
        assert!(page(&path, cursor - 1, "running".into(), false).is_err());
        OpenOptions::new()
            .append(true)
            .open(&path)?
            .write_all(b"{\"attempt\":1")?;
        let rest = page(&path, cursor, "succeeded".into(), true)?;
        let texts: Vec<_> = rest.entries.iter().map(|e| e.text.as_str()).collect();
        assert_eq!(
            texts,
            [
                "line 64\n",
                "line 65\n",
                "line 66\n",
                "line 67\n",
                "line 68\n",
                "line 69\n",
                "done\n"
            ]
        );
        assert_eq!(rest.entries[6].stream, "stderr");
        assert!(rest.complete);
        let unfinished = page(&path, 0, "succeeded".into(), true)?;
        assert!(!unfinished.complete);
        Ok(())
    }
}
