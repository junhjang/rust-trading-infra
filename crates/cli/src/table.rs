//! How tables, numbers and times look on the terminal.

use tp_schema::{TsNs, time};

/// Prints rows of cells in columns. The first line has the names. `left` tells which columns have words in them;
/// numbers are aligned at the right.
pub fn print<const N: usize>(rows: &[[String; N]], left: [bool; N]) {
    let width = |n: usize| rows.iter().map(|row| row[n].chars().count()).max().unwrap_or(0);
    let widths: [usize; N] = std::array::from_fn(width);
    for row in rows {
        let cell = |n: usize| {
            let (text, width) = (&row[n], widths[n]);
            if left[n] { format!("{text:<width$}") } else { format!("{text:>width$}") }
        };
        say!("{}", std::array::from_fn::<_, N, _>(cell).join("  ").trim_end());
    }
}

/// Such as `84,603`.
pub fn count(n: u64) -> String {
    let digits = n.to_string();
    let mut text = String::new();
    for (i, digit) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i).is_multiple_of(3) {
            text.push(',');
        }
        text.push(digit);
    }
    text
}

/// Such as `0.4s`, `41s`, `4m 07s` or `23h 59m`. Cuts off the rest, but only nothing is `0s`.
pub fn span(ns: i64) -> String {
    let s = ns / time::NS_PER_S;
    match s {
        _ if ns == 0 => "0s".into(),
        0..10 => format!("{:.1}s", (ns / (100 * time::NS_PER_MS)).max(1) as f64 / 10.0),
        10..60 => format!("{s}s"),
        60..3_600 => format!("{}m {:02}s", s / 60, s % 60),
        _ => format!("{}h {:02}m", s / 3_600, s / 60 % 60),
    }
}

/// Such as `850 ns`, `41.2 us`, `7.05 ms` or `1.20 s`.
pub fn delay(ns: u64) -> String {
    let (unit, name) = match ns {
        0..1_000 => return format!("{ns} ns"),
        1_000..1_000_000 => (1e3, "us"),
        1_000_000..1_000_000_000 => (1e6, "ms"),
        _ => (1e9, "s"),
    };
    let n = ns as f64 / unit;
    let digits = if n < 10.0 { 2 } else { usize::from(n < 100.0) };
    format!("{n:.digits$} {name}")
}

/// The time of the day, such as `03:10:00`.
pub fn clock(ts: TsNs) -> String {
    let (h, m, s) = ts.hms();
    format!("{h:02}:{m:02}:{s:02}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn numbers_and_times_are_short_and_never_hide_that_there_is_something() {
        assert_eq!([0, 999, 1_000, 1_234_567].map(count), ["0", "999", "1,000", "1,234,567"]);
        let ms = |ms| span(ms * time::NS_PER_MS);
        assert_eq!([0, 3, 449, 9_999, 10_000].map(ms), ["0s", "0.1s", "0.4s", "9.9s", "10s"]);
        let s = |s| span(s * time::NS_PER_S);
        assert_eq!([247, 3_599, 86_399, 86_400].map(s), ["4m 07s", "59m 59s", "23h 59m", "24h 00m"]);
        let ns = [850, 41_249, 7_050_000, 171_200_000, 1_200_000_000].map(delay);
        assert_eq!(ns, ["850 ns", "41.2 us", "7.05 ms", "171 ms", "1.20 s"]);
    }
}
