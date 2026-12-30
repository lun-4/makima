//! How much something is, for people.

const UNITS: [&str; 5] = ["B", "KiB", "MiB", "GiB", "TiB"];
const UNIT: f64 = 1024.0;

#[must_use]
pub fn format_size(bytes: u64) -> String {
    let mut value = bytes as f64;
    let mut unit = 0;
    while value >= UNIT && unit + 1 < UNITS.len() {
        value /= UNIT;
        unit += 1;
    }
    match unit {
        0 => format!("{bytes} {}", UNITS[0]),
        _ => format!("{value:.1} {}", UNITS[unit]),
    }
}

#[cfg(test)]
mod tests {
    use test_case::test_case;

    use super::*;

    #[test_case(0 => "0 B")]
    #[test_case(1023 => "1023 B")]
    #[test_case(1536 => "1.5 KiB")]
    #[test_case(3 << 30 => "3.0 GiB")]
    #[test_case(5 << 30 => "5.0 GiB")]
    fn sizes_are_short(bytes: u64) -> String {
        format_size(bytes)
    }
}
