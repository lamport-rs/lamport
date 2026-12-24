//! Wall-clock helpers.

/// Milliseconds in one day.
const MILLIS_PER_DAY: i64 = 86_400_000;

/// Formats milliseconds since the epoch as an ISO-8601 UTC instant.
///
/// The fraction of a second is written with three digits, and left out when it is zero.
pub(crate) fn iso_instant(millis: i64) -> String {
    let days = millis.div_euclid(MILLIS_PER_DAY);
    let in_day = millis.rem_euclid(MILLIS_PER_DAY);
    let (year, month, day) = civil_from_days(days);
    let (hour, minute, second, milli) = (
        in_day / 3_600_000,
        in_day / 60_000 % 60,
        in_day / 1000 % 60,
        in_day % 1000,
    );
    let fraction = if milli == 0 {
        String::new()
    } else {
        format!(".{milli:03}")
    };
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}{fraction}Z")
}

/// Converts days since 1970-01-01 to a proleptic Gregorian `(year, month, day)`.
///
/// This is the standard era-based conversion: shifting the epoch to 0000-03-01 makes every
/// 400-year era the same length (146 097 days) and puts the leap day at the end of the year.
fn civil_from_days(days: i64) -> (i64, i64, i64) {
    let shifted = days + 719_468;
    let era = shifted.div_euclid(146_097);
    let day_of_era = shifted.rem_euclid(146_097);
    let year_of_era = (day_of_era - day_of_era / 1460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_index = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * month_index + 2) / 5 + 1;
    let month = if month_index < 10 {
        month_index + 3
    } else {
        month_index - 9
    };
    let year = year_of_era + era * 400 + i64::from(month <= 2);
    (year, month, day)
}

#[cfg(test)]
mod tests {
    use super::iso_instant;

    #[test]
    fn formats_instants_as_utc_with_optional_milliseconds() {
        assert_eq!(iso_instant(0), "1970-01-01T00:00:00Z");
        assert_eq!(iso_instant(1_700_000_000_200), "2023-11-14T22:13:20.200Z");
        assert_eq!(iso_instant(951_782_400_000), "2000-02-29T00:00:00Z");
        assert_eq!(iso_instant(-1), "1969-12-31T23:59:59.999Z");
    }
}
