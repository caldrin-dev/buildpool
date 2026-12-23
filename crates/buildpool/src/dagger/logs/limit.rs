//! What a log keeps of an output that is longer than its limit.
use super::STREAMS;

/// The most bytes of output that one attempt's log keeps.
pub(super) const LIMIT: usize = 2 * 1024 * 1024;
/// The most records of output that one attempt's log keeps.
pub(super) const RECORDS: usize = 8192;
/// The part of [`LIMIT`] that live output leaves for the end of the output,
/// where a failed command usually says why. The 40 lines that `logs --failed`
/// prints fit unless they are very long.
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

/// What the log still needs of one stream when the command has finished.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum Rest<'a> {
    /// All that follows the live output.
    Next(&'a str),
    /// The end of a result that does not continue the live output, or nothing
    /// if the live output ends the same way.
    Differs(&'a str),
}

impl<'a> Rest<'a> {
    /// Compares the live output that the log holds with the `full` output of
    /// the result. They differ if the engine lost a live record, as it does
    /// with one that holds only a part of a character, or if it shortened the
    /// output of a failed command.
    ///
    /// What a gap swallowed cannot be placed any more. The log is right up to
    /// the first difference, so the result is repeated only from that line on,
    /// and at most its last [`END`] bytes. Some lines may then appear twice,
    /// but none of the end is missing.
    pub(super) fn after(recorded: &str, full: &'a str) -> Self {
        if let Some(next) = full.strip_prefix(recorded) {
            return Self::Next(next);
        }
        // Dagger trims the output of some failed commands.
        if recorded.starts_with(full) {
            return Self::Next("");
        }
        let pairs = recorded.bytes().zip(full.bytes());
        let same = pairs.take_while(|(live, result)| live == result).count();
        let last = end(&full[start(full, same).len()..], END);
        if recorded.trim_end().ends_with(last.trim_end()) {
            return Self::Differs("");
        }
        Self::Differs(last)
    }

    fn text(self) -> &'a str {
        match self {
            Self::Next(text) | Self::Differs(text) => text,
        }
    }
}

/// The rows for the output of a finished command, or for what is left of it,
/// within `limit` bytes in all. Stderr gets up to half of the limit however
/// long stdout is, and either stream may use what the other leaves. A stream
/// that does not fit keeps its start and its end, with a notice between them.
/// With little room it keeps only its end. A stream that differs from its live
/// output also keeps only its end, after a notice that says so.
pub(super) fn finished_rows(
    stdout: Rest<'_>,
    stderr: Rest<'_>,
    limit: usize,
) -> Vec<(&'static str, String)> {
    let share = stderr.text().len().min(limit / 2);
    let out = stdout.text().len().min(limit - share);
    let mut rows = Vec::new();
    for (stream, rest, room) in [(STREAMS[0], stdout, out), (STREAMS[1], stderr, limit - out)] {
        let text = rest.text();
        if matches!(rest, Rest::Differs(_)) {
            let next = if text.is_empty() {
                "Use the finished job result for full output."
            } else {
                "The end of the result follows and may repeat lines."
            };
            rows.push((
                "notice",
                format!(
                    "The live {stream} differs from the job result, so some of it may be missing. \
                     {next}\n"
                ),
            ));
            rows.push((stream, end(text, room).to_owned()));
            continue;
        }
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
    use super::{END, LIMIT, LINE, Rest, end, start};

    fn finished_rows(stdout: &str, stderr: &str, limit: usize) -> Vec<(&'static str, String)> {
        super::finished_rows(Rest::Next(stdout), Rest::Next(stderr), limit)
    }

    #[test]
    fn the_rest_starts_where_the_log_and_the_result_differ() {
        for (recorded, full, rest) in [
            ("", "one\n", Rest::Next("one\n")),
            ("one\n", "one\ntwo\n", Rest::Next("two\n")),
            // The result lost its last line end.
            ("one\ntwo\n", "one\ntwo", Rest::Next("")),
            // Records in the middle, at the end of a line and at the start are lost.
            (
                "one\nthree\n",
                "one\ntwo\nthree\nfour\n",
                Rest::Differs("two\nthree\nfour\n"),
            ),
            (
                "one\ncaf\nend\n",
                "one\ncafé\nend\n",
                Rest::Differs("café\nend\n"),
            ),
            ("two\n", "one\ntwo\n", Rest::Differs("one\ntwo\n")),
            // The first bytes of both characters are the same.
            ("è\n", "é\n", Rest::Differs("é\n")),
            // The live output is whole, and the result is shortened.
            (
                "one\ntwo\n",
                "[omitting]\ntwo",
                Rest::Differs("[omitting]\ntwo"),
            ),
            ("\n one\n", "one", Rest::Differs("")),
        ] {
            assert_eq!(Rest::after(recorded, full), rest, "{recorded:?} {full:?}");
        }
    }

    #[test]
    fn a_shortened_result_adds_nothing_to_a_live_output_with_the_same_end() {
        let lines: String = (0..20_000).map(|n| format!("{n:07}\n")).collect();
        let short = format!("[omitting 57600 bytes]...{}", &lines[57_625..]);
        assert_eq!(Rest::after(&lines, short.trim_end()), Rest::Differs(""));
        let Rest::Differs(last) = Rest::after(&lines[..80_000], &short) else {
            panic!("the result does not continue the live output");
        };
        assert!(last.len() <= END && last.len() > END - 8);
        assert!(lines.ends_with(last));
    }

    #[test]
    fn two_streams_that_differ_share_the_room() {
        let long = "x".repeat(30);
        let rows = super::finished_rows(Rest::Differs(&long), Rest::Differs("error\n"), 10);
        let [out, (stdout, kept), err, error] = &rows[..] else {
            panic!("{rows:?}");
        };
        assert!(out.0 == "notice" && out.1.contains("live stdout differs"));
        assert_eq!((*stdout, kept.len()), ("stdout", 5));
        assert!(err.0 == "notice" && err.1.contains("may repeat lines"));
        assert_eq!(*error, ("stderr", "rror\n".into()));
        let rows = super::finished_rows(Rest::Differs(""), Rest::Next(""), 10);
        assert!(rows.len() == 1 && rows[0].1.contains("Use the finished job result"));
    }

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
