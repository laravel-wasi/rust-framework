use jiff::Timestamp;
#[cfg(any(feature = "database-postgres", feature = "database-mysql"))]
use jiff::civil::{Date, DateTime, Time};

#[cfg(any(feature = "database-postgres", feature = "database-mysql"))]
pub(super) fn date(value: Date) -> time::Date {
    let month = time::Month::try_from(value.month() as u8).expect("Jiff's months are valid");
    time::Date::from_calendar_date(value.year().into(), month, value.day() as u8)
        .expect("Jiff's dates fit the time crate's range")
}

#[cfg(any(feature = "database-postgres", feature = "database-mysql"))]
/// `value` truncated to the connection's `precision`, the fractional digits of seconds it keeps.
pub(super) fn time(value: Time, precision: u8) -> time::Time {
    time::Time::from_hms_nano(
        value.hour() as u8,
        value.minute() as u8,
        value.second() as u8,
        truncated(value.subsec_nanosecond() as u32, precision),
    )
    .expect("Jiff's times are valid")
}

#[cfg(any(feature = "database-postgres", feature = "database-mysql"))]
pub(super) fn datetime(value: DateTime, precision: u8) -> time::PrimitiveDateTime {
    time::PrimitiveDateTime::new(date(value.date()), time(value.time(), precision))
}

#[cfg(any(feature = "database-postgres", feature = "database-mysql"))]
pub(super) fn timestamp(value: Timestamp, precision: u8) -> time::OffsetDateTime {
    time::OffsetDateTime::from_unix_timestamp_nanos(truncate_timestamp(value, precision).as_nanosecond())
        .expect("Jiff's timestamps fit the time crate's range")
}

/// `value` truncated to `precision`, as a bind of it on a connection with that precision stores it.
/// A model sets the timestamps it writes to this, so it holds what the database stores.
pub(crate) fn truncate_timestamp(value: Timestamp, precision: u8) -> Timestamp {
    let step = i128::from(step(precision));
    let nanos = value.as_nanosecond();

    Timestamp::from_nanosecond(nanos - nanos.rem_euclid(step)).expect("truncating a timestamp stays in range")
}

/// Nanoseconds of a second, truncated to `precision` digits. The databases round a fraction to
/// a column's precision, so a bind with more digits could be stored later than it is.
const fn truncated(nanos: u32, precision: u8) -> u32 {
    nanos - nanos % step(precision)
}

const fn step(precision: u8) -> u32 {
    10_u32.pow(9 - if precision > 9 { 9 } else { precision as u32 })
}

#[cfg(any(feature = "database-postgres", feature = "database-mysql"))]
pub(super) fn from_date(value: time::Date) -> Result<Date, sqlx::error::BoxDynError> {
    Ok(Date::new(
        value.year().try_into()?,
        u8::from(value.month()) as i8,
        value.day() as i8,
    )?)
}

#[cfg(any(feature = "database-postgres", feature = "database-mysql"))]
pub(super) fn from_time(value: time::Time) -> Result<Time, jiff::Error> {
    Time::new(
        value.hour() as i8,
        value.minute() as i8,
        value.second() as i8,
        value.nanosecond() as i32,
    )
}

#[cfg(any(feature = "database-postgres", feature = "database-mysql"))]
pub(super) fn from_datetime(value: time::PrimitiveDateTime) -> Result<DateTime, sqlx::error::BoxDynError> {
    Ok(from_date(value.date())?.to_datetime(from_time(value.time())?))
}

#[cfg(any(feature = "database-postgres", feature = "database-mysql"))]
pub(super) fn from_timestamp(value: time::OffsetDateTime) -> Result<Timestamp, jiff::Error> {
    Timestamp::from_nanosecond(value.unix_timestamp_nanos())
}

#[cfg(feature = "database-mysql")]
pub(super) fn mysql_time(row: &sqlx::mysql::MySqlRow, index: usize) -> sqlx::Result<time::Time> {
    use sqlx::Row as _;

    let value: sqlx::mysql::types::MySqlTime = row.try_get(index)?;
    if !value.is_valid_time_of_day() {
        return Err(sqlx::Error::ColumnDecode {
            index: index.to_string(),
            source: "database TIME isn't a valid time of day".into(),
        });
    }

    value.try_into().map_err(|error| sqlx::Error::ColumnDecode {
        index: index.to_string(),
        source: error,
    })
}

#[cfg(feature = "database-postgres")]
pub(super) fn guard_postgres(row: &sqlx::postgres::PgRow, index: usize) -> sqlx::Result<()> {
    use sqlx::{Row as _, TypeInfo as _, ValueRef as _};

    let value = row.try_get_raw(index)?;
    if value.format() != sqlx::postgres::PgValueFormat::Binary {
        return Ok(());
    }

    // Native time decoding panics when a date overflows and wraps TIME, so reject those values first...
    let epoch = time::Date::from_calendar_date(2000, time::Month::January, 1).expect("valid PostgreSQL epoch");
    let valid = match value.type_info().name() {
        "DATE" => {
            let days =
                <i32 as sqlx::Decode<sqlx::Postgres>>::decode(value).map_err(|error| decode_error(index, error))?;
            epoch.checked_add(time::Duration::days(days.into())).is_some()
        }
        "TIMESTAMP" | "TIMESTAMPTZ" => {
            let micros =
                <i64 as sqlx::Decode<sqlx::Postgres>>::decode(value).map_err(|error| decode_error(index, error))?;
            epoch
                .midnight()
                .checked_add(time::Duration::microseconds(micros))
                .is_some()
        }
        "TIME" => {
            let micros =
                <i64 as sqlx::Decode<sqlx::Postgres>>::decode(value).map_err(|error| decode_error(index, error))?;
            (0..86_400_000_000).contains(&micros)
        }
        _ => true,
    };
    if !valid {
        return Err(decode_error(
            index,
            "database temporal value is outside the supported finite range",
        ));
    }

    Ok(())
}

#[cfg(feature = "database-postgres")]
fn decode_error(index: usize, error: impl Into<sqlx::error::BoxDynError>) -> sqlx::Error {
    sqlx::Error::ColumnDecode {
        index: index.to_string(),
        source: error.into(),
    }
}

/// SQLite stores dates and times as text, so Laravel writes and reads that text itself: `2024-02-29`,
/// `23:17:41.123456`, `1999-12-31 23:17:41.5`, and `2024-02-29T17:47:41+00:00`, with 0, 3, 6, or 9
/// fractional digits. Reads also accept a `T` or space between the date and time, minutes without
/// seconds, and a `Z` or `+hh:mm` offset, which a timestamp applies and the others ignore.
#[cfg(any(feature = "database-sqlite", feature = "database-wasi"))]
pub(super) mod sqlite {
    use std::fmt::Write as _;

    use jiff::civil::{Date, DateTime, Time};
    use jiff::tz::Offset;
    use jiff::{Span, Timestamp};
    use sqlx::{ColumnIndex, Decode, Row, TypeInfo as _, ValueRef as _};

    use crate::Result;
    use crate::error::fail;

    use super::super::row::native;

    pub(in super::super) fn date(value: Date) -> String {
        let mut text = String::new();
        write_date(&mut text, value);
        text
    }

    pub(in super::super) fn time(value: Time, precision: u8) -> String {
        let mut text = String::new();
        write_time(&mut text, value, precision);
        text
    }

    pub(in super::super) fn datetime(value: DateTime, precision: u8) -> String {
        let mut text = String::new();
        write_date(&mut text, value.date());
        text.push(' ');
        write_time(&mut text, value.time(), precision);
        text
    }

    pub(in super::super) fn timestamp(value: Timestamp, precision: u8) -> String {
        let value = Offset::UTC.to_datetime(super::truncate_timestamp(value, precision));
        let mut text = String::new();
        write_date(&mut text, value.date());
        text.push('T');
        write_time(&mut text, value.time(), 9);
        text.push_str("+00:00");
        text
    }

    fn write_date(text: &mut String, value: Date) {
        let year = value.year();
        let sign = if year < 0 { "-" } else { "" };
        write!(
            text,
            "{sign}{:04}-{:02}-{:02}",
            year.unsigned_abs(),
            value.month(),
            value.day()
        )
        .expect("writing to a string succeeds");
    }

    fn write_time(text: &mut String, value: Time, precision: u8) {
        write!(text, "{:02}:{:02}:{:02}", value.hour(), value.minute(), value.second())
            .expect("writing to a string succeeds");
        let nanos = super::truncated(value.subsec_nanosecond() as u32, precision);
        let written = if nanos == 0 {
            Ok(())
        } else if nanos.is_multiple_of(1_000_000) {
            write!(text, ".{:03}", nanos / 1_000_000)
        } else if nanos.is_multiple_of(1_000) {
            write!(text, ".{:06}", nanos / 1_000)
        } else {
            write!(text, ".{nanos:09}")
        };
        written.expect("writing to a string succeeds");
    }

    pub(in super::super) fn decode_date<R>(row: &R, index: usize) -> Result<Date>
    where
        R: Row,
        usize: ColumnIndex<R>,
        for<'r> &'r str: Decode<'r, R::Database>,
    {
        let text = text(row, index)?;
        let mut parser = Parser(text.as_bytes());
        parser
            .date()
            .filter(|_| parser.0.is_empty())
            .ok_or_else(|| invalid("date", text))
    }

    pub(in super::super) fn decode_time<R>(row: &R, index: usize) -> Result<Time>
    where
        R: Row,
        usize: ColumnIndex<R>,
        for<'r> &'r str: Decode<'r, R::Database>,
    {
        let text = text(row, index)?;
        let mut parser = Parser(text.as_bytes());
        parser
            .time()
            .filter(|_| parser.offset().is_some())
            .ok_or_else(|| invalid("time", text))
    }

    /// A date and time in the zone it was written in, ignoring any offset.
    pub(in super::super) fn decode_datetime<R>(row: &R, index: usize) -> Result<DateTime>
    where
        R: Row,
        usize: ColumnIndex<R>,
        for<'r> &'r str: Decode<'r, R::Database>,
        for<'r> i64: Decode<'r, R::Database>,
        for<'r> f64: Decode<'r, R::Database>,
    {
        match number(row, index)? {
            // Civil dates reach further than timestamps, so convert without a `Timestamp`...
            Some((seconds, nanos)) => {
                let days = Span::new().try_days(seconds.div_euclid(86_400))?;
                let seconds = seconds.rem_euclid(86_400);
                let time = Time::new(
                    (seconds / 3_600) as i8,
                    (seconds / 60 % 60) as i8,
                    (seconds % 60) as i8,
                    nanos as i32,
                )?;
                Ok(Date::constant(1970, 1, 1).checked_add(days)?.to_datetime(time))
            }
            None => {
                let text = text(row, index)?;
                parse(text)
                    .map(|(datetime, _)| datetime)
                    .ok_or_else(|| invalid("datetime", text))
            }
        }
    }

    /// An instant, where a date and time without an offset is in UTC.
    pub(in super::super) fn decode_timestamp<R>(row: &R, index: usize) -> Result<Timestamp>
    where
        R: Row,
        usize: ColumnIndex<R>,
        for<'r> &'r str: Decode<'r, R::Database>,
        for<'r> i64: Decode<'r, R::Database>,
        for<'r> f64: Decode<'r, R::Database>,
    {
        match number(row, index)? {
            Some((seconds, nanos)) => Ok(Timestamp::new(seconds, nanos as i32)?),
            None => {
                let text = text(row, index)?;
                let (datetime, offset) = parse(text).ok_or_else(|| invalid("timestamp", text))?;
                Ok(offset.unwrap_or(Offset::UTC).to_timestamp(datetime)?)
            }
        }
    }

    fn text<R>(row: &R, index: usize) -> Result<&str>
    where
        R: Row,
        usize: ColumnIndex<R>,
        for<'r> &'r str: Decode<'r, R::Database>,
    {
        if row.try_get_raw(index)?.is_null() {
            return Err(native(sqlx::Error::ColumnDecode {
                index: index.to_string(),
                source: sqlx::error::UnexpectedNullError.into(),
            }));
        }

        row.try_get_unchecked(index).map_err(native)
    }

    /// Unix seconds and nanoseconds from an INTEGER of seconds, or from a REAL Julian day number,
    /// which SQLite's own date and time functions return.
    fn number<R>(row: &R, index: usize) -> Result<Option<(i64, u32)>>
    where
        R: Row,
        usize: ColumnIndex<R>,
        for<'r> i64: Decode<'r, R::Database>,
        for<'r> f64: Decode<'r, R::Database>,
    {
        match row.try_get_raw(index)?.type_info().name() {
            "INTEGER" => Ok(Some((row.try_get_unchecked(index)?, 0))),
            "REAL" => julian(row.try_get_unchecked(index)?).map(Some),
            _ => Ok(None),
        }
    }

    fn julian(day: f64) -> Result<(i64, u32)> {
        let timestamp = (day - 2_440_587.5) * 86_400.0;
        let seconds = timestamp.floor();
        let out_of_range = || fail("database Julian day is outside the supported finite range");
        if !timestamp.is_finite() || !(i64::MIN as f64..-(i64::MIN as f64)).contains(&seconds) {
            return Err(out_of_range());
        }

        let nanos = ((timestamp - seconds) * 1_000_000_000.0) as u32;
        let seconds = (seconds as i64)
            .checked_add(i64::from(nanos / 1_000_000_000))
            .ok_or_else(out_of_range)?;
        Ok((seconds, nanos % 1_000_000_000))
    }

    fn parse(text: &str) -> Option<(DateTime, Option<Offset>)> {
        let mut parser = Parser(text.as_bytes());
        let date = parser.date()?;
        parser.byte(b"T ")?;
        let time = parser.time()?;
        Some((date.to_datetime(time), parser.offset()?))
    }

    fn invalid(kind: &str, text: &str) -> crate::Error {
        fail(format!("invalid {kind}: {text}"))
    }

    struct Parser<'a>(&'a [u8]);

    impl Parser<'_> {
        /// `[-]yyyy-mm-dd`, where each number may have fewer digits.
        fn date(&mut self) -> Option<Date> {
            let negative = self.byte(b"-+") == Some(b'-');
            let year = i16::try_from(self.number(1, 5)?).ok()?;
            self.byte(b"-")?;
            let month = self.number(1, 2)? as i8;
            self.byte(b"-")?;
            let day = self.number(1, 2)? as i8;

            Date::new(if negative { -year } else { year }, month, day).ok()
        }

        /// `hh:mm[:ss[.fraction]]`, where each number may have one digit, keeping nanoseconds.
        fn time(&mut self) -> Option<Time> {
            let hour = self.number(1, 2)? as i8;
            self.byte(b":")?;
            let minute = self.number(1, 2)? as i8;
            let (mut second, mut nanos) = (0, 0);
            if self.byte(b":").is_some() {
                second = self.number(1, 2)? as i8;
                if self.byte(b".").is_some() {
                    let fraction = self.0.iter().take_while(|byte| byte.is_ascii_digit()).count();
                    if fraction == 0 {
                        return None;
                    }
                    let kept = fraction.min(9);
                    nanos = self.digits(kept)? * 10_u32.pow(9 - kept as u32);
                    self.0 = &self.0[fraction - kept..];
                }
            }

            Time::new(hour, minute, second, nanos as i32).ok()
        }

        /// The rest of the text: nothing, `Z`, or `+hh:mm` with an optional colon.
        fn offset(&mut self) -> Option<Option<Offset>> {
            let offset = match self.byte(b"Zz+-") {
                None => None,
                Some(b'Z' | b'z') => Some(Offset::UTC),
                Some(sign) => {
                    let hours = self.digits(2).filter(|hours| *hours < 24)? as i32;
                    self.byte(b":");
                    let minutes = self.digits(2).filter(|minutes| *minutes < 60)? as i32;
                    let seconds = hours * 3_600 + minutes * 60;
                    Some(Offset::from_seconds(if sign == b'-' { -seconds } else { seconds }).ok()?)
                }
            };

            self.0.is_empty().then_some(offset)
        }

        fn byte(&mut self, allowed: &[u8]) -> Option<u8> {
            let (&byte, rest) = self.0.split_first()?;
            allowed.contains(&byte).then(|| {
                self.0 = rest;
                byte
            })
        }

        /// A number of `min` to `max` digits, taking as many as there are.
        fn number(&mut self, min: usize, max: usize) -> Option<u32> {
            let count = self.0.iter().take(max).take_while(|byte| byte.is_ascii_digit()).count();
            if count < min {
                return None;
            }

            self.digits(count)
        }

        fn digits(&mut self, count: usize) -> Option<u32> {
            let digits = self.0.get(..count)?;
            if !digits.iter().all(u8::is_ascii_digit) {
                return None;
            }
            self.0 = &self.0[count..];

            Some(
                digits
                    .iter()
                    .fold(0, |value, digit| value * 10 + u32::from(digit - b'0')),
            )
        }
    }
}
