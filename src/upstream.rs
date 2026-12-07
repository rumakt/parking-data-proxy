//! Client for the gd.zaparkuj.pl spots API:
//! `{"groups":[{"name":"Green Day","free":158,"updated":"2026-12-07 18:12:01"}]}`
//! where `updated` is Europe/Warsaw local time without an offset.

use std::time::Duration;

use chrono::{DateTime, FixedOffset, NaiveDateTime, TimeDelta, TimeZone, Utc};
use chrono_tz::Europe::Warsaw;
use serde::{Deserialize, Deserializer, Serialize, de::Error};

#[derive(Debug, Deserialize)]
struct Spots {
    groups: Vec<Lot>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct Lot {
    pub name: String,
    pub free: i64,
    /// Serialized as RFC 3339 with offset, e.g. `2026-12-07T18:12:01+01:00`.
    #[serde(deserialize_with = "warsaw_time")]
    pub updated: DateTime<FixedOffset>,
}

impl Lot {
    /// "Kampus Grunwaldzki Uniwersytetu" -> "kampus-grunwaldzki-uniwersytetu".
    /// Folds Polish letters by hand: the `slug` crate's full Unicode
    /// transliteration table would add ~0.4 MB to the binary.
    pub fn slug(&self) -> String {
        let folded: String = (self.name.to_lowercase().chars())
            .map(|c| match c {
                'ą' => 'a',
                'ć' => 'c',
                'ę' => 'e',
                'ł' => 'l',
                'ń' => 'n',
                'ó' => 'o',
                'ś' => 's',
                'ź' | 'ż' => 'z',
                c => c,
            })
            .collect();
        let words: Vec<_> = (folded.split(|c: char| !c.is_ascii_alphanumeric()))
            .filter(|w| !w.is_empty())
            .collect();
        words.join("-")
    }

    pub fn age(&self, now: DateTime<Utc>) -> TimeDelta {
        now - self.updated.to_utc()
    }

    /// True when the operator hasn't updated this lot within `after`.
    pub fn is_stale(&self, now: DateTime<Utc>, after: Duration) -> bool {
        self.age(now).to_std().is_ok_and(|age| age > after)
    }
}

pub async fn fetch(client: &reqwest::Client, url: &str) -> anyhow::Result<Vec<Lot>> {
    let spots: Spots = client
        .get(url)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    Ok(spots.groups)
}

fn warsaw_time<'de, D: Deserializer<'de>>(d: D) -> Result<DateTime<FixedOffset>, D::Error> {
    let s = String::deserialize(d)?;
    let naive = NaiveDateTime::parse_from_str(&s, "%Y-%m-%d %H:%M:%S").map_err(Error::custom)?;
    // `earliest` resolves the repeated hour when DST ends; a time inside the
    // hour skipped when DST starts can't be real.
    Warsaw
        .from_local_datetime(&naive)
        .earliest()
        .map(|t| t.fixed_offset())
        .ok_or_else(|| Error::custom(format!("nonexistent local time {s:?}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(json: &str) -> serde_json::Result<Vec<Lot>> {
        serde_json::from_str::<Spots>(json).map(|s| s.groups)
    }

    fn lot(updated: &str) -> serde_json::Result<Lot> {
        Ok(parse(&format!(
            r#"{{"groups":[{{"name":"x","free":1,"updated":"{updated}"}}]}}"#
        ))?
        .remove(0))
    }

    #[test]
    fn parses_sample() {
        let lots = parse(
            r#"{"groups":[{"name":"Green Day","free":158,"updated":"2026-12-07 18:12:01"},{"name":"Kampus Grunwaldzki Uniwersytetu","free":36,"updated":"2026-07-25 21:23:35"}]}"#,
        )
        .unwrap();
        assert_eq!(lots[0].slug(), "green-day");
        assert_eq!(lots[0].free, 158);
        assert_eq!(lots[0].updated.to_rfc3339(), "2026-12-07T18:12:01+01:00");
        assert_eq!(lots[1].slug(), "kampus-grunwaldzki-uniwersytetu");
        assert_eq!(lots[1].updated.to_rfc3339(), "2026-07-25T21:23:35+02:00");
    }

    #[test]
    fn rejects_garbage() {
        assert!(parse("<html>").is_err());
        assert!(lot("yesterday").is_err());
    }

    #[test]
    fn dst_transitions() {
        let t = lot("2026-10-25 02:30:00").unwrap().updated;
        assert_eq!(t.to_rfc3339(), "2026-10-25T02:30:00+02:00");
        assert!(lot("2026-03-29 02:30:00").is_err());
    }

    #[test]
    fn polish_slugs() {
        let mut l = lot("2026-01-01 00:00:00").unwrap();
        l.name = "  Żółta Łąka -- P1 ".into();
        assert_eq!(l.slug(), "zolta-laka-p1");
    }
}
