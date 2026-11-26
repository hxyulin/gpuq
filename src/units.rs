//! Parsing durations such as `1h30m` and memory sizes such as `24G`.

/// A duration or size that could not be parsed.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("invalid {what} {input:?}: {hint}")]
pub struct ParseUnitError {
    what: &'static str,
    input: String,
    hint: &'static str,
}

/// Parses a duration such as `90s`, `30m`, `2h` or `1h30m` into seconds.
/// A bare number means seconds.
///
/// # Errors
///
/// Returns an error for an empty string, an unknown unit or a zero duration.
pub fn parse_duration(input: &str) -> Result<u64, ParseUnitError> {
    let err = || ParseUnitError {
        what: "duration",
        input: input.to_owned(),
        hint: "use a number with s, m, h or d, such as 90s, 30m or 1h30m",
    };
    let s = input.trim();
    if s.is_empty() {
        return Err(err());
    }
    if let Ok(secs) = s.parse::<u64>() {
        return if secs > 0 { Ok(secs) } else { Err(err()) };
    }
    let mut total: u64 = 0;
    let mut digits = String::new();
    for c in s.chars() {
        if c.is_ascii_digit() {
            digits.push(c);
            continue;
        }
        let unit = match c {
            's' => 1,
            'm' => 60,
            'h' => 3600,
            'd' => 86_400,
            _ => return Err(err()),
        };
        let n: u64 = digits.parse().map_err(|_| err())?;
        total = n
            .checked_mul(unit)
            .and_then(|v| total.checked_add(v))
            .ok_or_else(err)?;
        digits.clear();
    }
    if !digits.is_empty() || total == 0 {
        return Err(err());
    }
    Ok(total)
}

/// Formats seconds compactly: `45s`, `12m`, `1h05m`, `2d3h`.
#[must_use]
pub fn format_duration(secs: u64) -> String {
    match secs {
        0..60 => format!("{secs}s"),
        60..3600 => format!("{}m", secs / 60),
        3600..86_400 => format!("{}h{:02}m", secs / 3600, secs % 3600 / 60),
        _ => format!("{}d{}h", secs / 86_400, secs % 86_400 / 3600),
    }
}

/// Parses a memory size into MiB. `24G`, `24GiB` and a bare `24` mean GiB;
/// `500M` means MiB.
///
/// # Errors
///
/// Returns an error for a malformed number or an unknown unit.
pub fn parse_mem(input: &str) -> Result<u64, ParseUnitError> {
    let err = || ParseUnitError {
        what: "memory size",
        input: input.to_owned(),
        hint: "use GiB or MiB, such as 24G or 500M",
    };
    let s = input.trim();
    let split = s
        .find(|c: char| !c.is_ascii_digit() && c != '.')
        .unwrap_or(s.len());
    let (number, unit) = s.split_at(split);
    let value: f64 = number.parse().map_err(|_| err())?;
    let factor = match unit.trim().to_ascii_lowercase().as_str() {
        "" | "g" | "gb" | "gib" => 1024.0,
        "m" | "mb" | "mib" => 1.0,
        _ => return Err(err()),
    };
    let mib = (value * factor).ceil();
    if !mib.is_finite() || mib < 0.0 || mib > 1e15 {
        return Err(err());
    }
    #[expect(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        reason = "range checked above"
    )]
    Ok(mib as u64)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn durations() {
        assert_eq!(parse_duration("90"), Ok(90));
        assert_eq!(parse_duration("90s"), Ok(90));
        assert_eq!(parse_duration("30m"), Ok(1800));
        assert_eq!(parse_duration("1h30m"), Ok(5400));
        assert_eq!(parse_duration("2d"), Ok(172_800));
        for bad in ["", "0", "0m", "5x", "m", "1h30", "-5m"] {
            assert!(parse_duration(bad).is_err(), "{bad:?} should fail");
        }
    }

    #[test]
    fn formats_durations() {
        assert_eq!(format_duration(45), "45s");
        assert_eq!(format_duration(720), "12m");
        assert_eq!(format_duration(3900), "1h05m");
        assert_eq!(format_duration(183_600), "2d3h");
    }

    #[test]
    fn memory_sizes() {
        assert_eq!(parse_mem("24"), Ok(24 * 1024));
        assert_eq!(parse_mem("24G"), Ok(24 * 1024));
        assert_eq!(parse_mem("24GiB"), Ok(24 * 1024));
        assert_eq!(parse_mem("1.5g"), Ok(1536));
        assert_eq!(parse_mem("500M"), Ok(500));
        assert!(parse_mem("lots").is_err());
        assert!(parse_mem("5T").is_err());
    }
}
