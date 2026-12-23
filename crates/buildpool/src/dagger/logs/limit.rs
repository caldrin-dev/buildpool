//! What a log keeps of an output that is longer than its limit.
use super::STREAMS;

/// The most bytes of output that one attempt's log keeps.
pub(super) const LIMIT: usize = 2 * 1024 * 1024;
/// The most records of output that one attempt's log keeps.
pub(super) const RECORDS: usize = 8192;
/// The part of [`LIMIT`] that live output leaves for the end of the output,
/// where a failed command usually says why. It holds the 40 lines that
/// `logs --failed` prints.
pub(super) const END: usize = 64 * 1024;
/// The part of [`RECORDS`] that live output leaves: [`finished_rows`] returns
/// at most a start and an end for each stream.
pub(super) const END_RECORDS: usize = 4;
/// A cut moves by at most this much to fall between two lines, so a longer
/// line is cut in two rather than left out.
const LINE: usize = 4 * 1024;

/// The start of `text`, within `room` bytes.
pub(super) fn start(text: &str, room: usize) -> &str {
    if text.len() <= room {
        return text;
    }
    let cut = text.floor_char_boundary(room);
    let near = cut.saturating_sub(LINE);
    let line = text.as_bytes()[near..cut].iter().rposition(|b| *b == b'\n');
    &text[..line.map_or(cut, |at| near + at + 1)]
}

/// The end of `text`, within `room` bytes.
fn end(text: &str, room: usize) -> &str {
    if text.len() <= room {
        return text;
    }
    let cut = text.ceil_char_boundary(text.len() - room);
    // The line end just before the cut counts. The one that ends the text does
    // not, because nothing follows it.
    let near = (cut + LINE).min(text.len() - 1);
    let line = text.as_bytes()[cut - 1..near]
        .iter()
        .position(|b| *b == b'\n');
    &text[line.map_or(cut, |at| cut + at)..]
}

/// The rows for the output of a finished command, or for what is left of it,
/// within `limit` bytes in all. Stderr gets up to half of the limit however
/// long stdout is, and either stream may use what the other leaves. A stream
/// that does not fit keeps its start and its end, with a notice between them.
/// With little room it keeps only its end.
pub(super) fn finished_rows(
    stdout: &str,
    stderr: &str,
    limit: usize,
) -> Vec<(&'static str, String)> {
    let out = stdout.len().min(limit - stderr.len().min(limit / 2));
    let mut rows = Vec::new();
    for (stream, text, room) in [(STREAMS[0], stdout, out), (STREAMS[1], stderr, limit - out)] {
        if text.len() <= room {
            rows.push((stream, text.to_owned()));
            continue;
        }
        let last = if room < END + LINE { room } else { END };
        let first = start(text, room - last);
        let last = end(text, last);
        let missing = text.len() - first.len() - last.len();
        rows.push((stream, first.to_owned()));
        rows.push((
            "notice",
            format!(
                "Log limit reached. {missing} bytes of {stream} are missing here. \
                 Use the finished job result for full output.\n"
            ),
        ));
        rows.push((stream, last.to_owned()));
    }
    rows.retain(|(_, text)| !text.is_empty());
    rows
}

#[cfg(test)]
mod tests {
    use super::{END, LIMIT, LINE, end, finished_rows, start};

    fn notice(stream: &str, missing: usize) -> (&'static str, String) {
        let text = format!(
            "Log limit reached. {missing} bytes of {stream} are missing here. \
             Use the finished job result for full output.\n"
        );
        ("notice", text)
    }

    #[test]
    fn a_cut_falls_between_lines_that_are_near() {
        assert_eq!(start("one\ntwo\n", 8), "one\ntwo\n");
        for room in 4..8 {
            assert_eq!(start("one\ntwo\n", room), "one\n", "{room}");
            assert_eq!(end("one\ntwo\n", room), "two\n", "{room}");
        }
        assert_eq!(end("one\ntwo\n", 8), "one\ntwo\n");
        assert_eq!((start("one\n", 0), end("one\n", 0)), ("", ""));
    }

    #[test]
    fn a_long_line_is_cut_and_not_left_out() {
        let long = "x".repeat(LINE * 3);
        assert_eq!(start(&long, LINE * 2).len(), LINE * 2);
        assert_eq!(end(&long, LINE * 2).len(), LINE * 2);
        let text = format!("one\n{long}\ntwo");
        assert_eq!(start(&text, LINE * 2).len(), LINE * 2);
        assert_eq!(end(&text, LINE * 2).len(), LINE * 2);
        // The line end that closes the text begins no line.
        assert_eq!(end("long line\n", 5), "line\n");
    }

    #[test]
    fn a_cut_never_splits_a_character() {
        for (room, first, last) in [
            (0, "", ""),
            (1, "", ""),
            (2, "é", ""),
            (3, "é", "€"),
            (4, "é", "€"),
        ] {
            assert_eq!(start("é€", room), first, "{room}");
            assert_eq!(end("é€", room), last, "{room}");
        }
    }

    #[test]
    fn output_within_the_limit_is_kept_whole() {
        assert_eq!(finished_rows("", "", 10), []);
        assert_eq!(finished_rows("out\n", "", 10), [("stdout", "out\n".into())]);
        assert_eq!(
            finished_rows("out\n", "error\n", 10),
            [("stdout", "out\n".into()), ("stderr", "error\n".into())]
        );
    }

    #[test]
    fn both_streams_get_their_share_of_a_small_room() {
        let long = "o".repeat(30);
        assert_eq!(
            finished_rows(&long, "err\n", 10),
            [
                notice("stdout", 24),
                ("stdout", "o".repeat(6)),
                ("stderr", "err\n".into()),
            ],
            "oversized stdout is cut, not dropped, and leaves room for stderr"
        );
        assert_eq!(
            finished_rows(&long, &"e".repeat(30), 10),
            [
                notice("stdout", 25),
                ("stdout", "o".repeat(5)),
                notice("stderr", 25),
                ("stderr", "e".repeat(5)),
            ]
        );
        assert_eq!(
            finished_rows("o\n", &"e".repeat(30), 10),
            [
                ("stdout", "o\n".into()),
                notice("stderr", 22),
                ("stderr", "e".repeat(8)),
            ],
            "stderr uses what stdout leaves"
        );
    }

    #[test]
    fn oversized_output_keeps_its_start_and_its_end() {
        let lines: String = (0..400_000).map(|n| format!("{n:07}\n")).collect();
        let rows = finished_rows(&lines, "error\n", LIMIT);
        let [(_, first), gap, (_, last), error] = &rows[..] else {
            panic!("{} rows", rows.len());
        };
        assert!(lines.starts_with(first.as_str()) && first.ends_with('\n'));
        assert!(lines.ends_with(last.as_str()) && last.len() % 8 == 0);
        assert!(last.len() <= END && last.len() > END - 8);
        let kept = first.len() + last.len();
        assert!(kept + 6 <= LIMIT && kept + 6 > LIMIT - 16, "{kept}");
        assert_eq!(*gap, notice("stdout", lines.len() - kept));
        assert_eq!(*error, ("stderr", "error\n".into()));
    }
}
