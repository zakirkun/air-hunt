//! Composite 0-100 score.
//!
//! Terminal version weights five components (momentum, volume, liquidity,
//! safety, social). Until those exist, the score is driven by event kind and
//! the numeric strength parsed from the event detail - one place to change
//! when the full model lands.

use crate::model::EventKind;

/// Score in 0-100 for an event kind given its detail text.
pub fn score_for(kind: EventKind, detail: &str) -> u8 {
    let base = match kind {
        EventKind::HoneypotRisk => 100,
        EventKind::LiquidityDrop => 95,
        EventKind::StablecoinDepeg => 90,
        EventKind::HolderShift => 80,
        EventKind::PriceBreakout => 75,
        EventKind::VolumeSpike => 70,
        EventKind::AirdropFound => 65,
        EventKind::WhaleSell => 65,
        EventKind::NewCoin => 60,
        EventKind::WhaleBuy => 55,
    };
    // ponytail: crude strength bump from the first number in the detail;
    // replace with the weighted component model (docs/README.md) once
    // momentum/liquidity/safety components are computed.
    let bump = first_number(detail).map(|x| (x.abs().min(10.0) * 2.0) as i32).unwrap_or(0);
    (base + bump).min(100).max(0) as u8
}

fn first_number(s: &str) -> Option<f64> {
    let start = s.find(|c: char| c.is_ascii_digit() || c == '-')?;
    let rest = &s[start..];
    let end = rest
        .find(|c: char| !(c.is_ascii_digit() || c == '-' || c == '.'))
        .unwrap_or(rest.len());
    rest[..end].parse().ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn crit_kinds_score_high() {
        assert_eq!(score_for(EventKind::HoneypotRisk, "x"), 100);
        assert!(score_for(EventKind::LiquidityDrop, "liquidity -25.0%") >= 90);
        assert!(score_for(EventKind::VolumeSpike, "volume z=4.0") < 100);
    }

    #[test]
    fn parses_negative_numbers() {
        assert_eq!(first_number("liquidity -25.0%"), Some(-25.0));
        assert_eq!(first_number("no digits"), None);
    }
}
