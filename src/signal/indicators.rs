//! Rolling-window statistics used by the signal engine.
//!
//! Float math is fine here - these are detector statistics, not money.

/// Population mean.
pub fn mean(xs: &[f64]) -> f64 {
    if xs.is_empty() {
        return 0.0;
    }
    xs.iter().sum::<f64>() / xs.len() as f64
}

/// Population standard deviation.
pub fn stddev(xs: &[f64]) -> f64 {
    let m = mean(xs);
    let var = xs.iter().map(|x| (x - m) * (x - m)).sum::<f64>() / xs.len() as f64;
    var.sqrt()
}

/// Medium of a slice (allocates a sorted copy; windows are small).
pub fn median(xs: &[f64]) -> f64 {
    if xs.is_empty() {
        return 0.0;
    }
    let mut v = xs.to_vec();
    v.sort_by(|a, b| a.total_cmp(b));
    let mid = v.len() / 2;
    if v.len() % 2 == 0 {
        (v[mid - 1] + v[mid]) / 2.0
    } else {
        v[mid]
    }
}

/// Median absolute deviation.
pub fn mad(xs: &[f64]) -> f64 {
    let m = median(xs);
    let dev: Vec<f64> = xs.iter().map(|x| (x - m).abs()).collect();
    median(&dev)
}

/// Robust z-score: `0.6745 * (x - median) / MAD`.
///
/// More resistant to outliers in the window than the plain z-score. When MAD
/// is zero (constant window) the score is 0 for an equal value and `f64::MAX`
/// for a deviation - any change from a flat baseline is infinitely anomalous.
pub fn robust_z(x: f64, window: &[f64]) -> f64 {
    if window.is_empty() {
        return 0.0;
    }
    let m = median(window);
    let d = mad(window);
    if d <= f64::EPSILON {
        return if (x - m).abs() <= f64::EPSILON { 0.0 } else { f64::MAX };
    }
    0.6745 * (x - m) / d
}

/// Exponential moving average, `alpha = 2 / (n + 1)`.
pub fn ema(xs: &[f64], n: usize) -> f64 {
    if xs.is_empty() || n == 0 {
        return 0.0;
    }
    let alpha = 2.0 / (n as f64 + 1.0);
    xs.iter().fold(xs[0], |prev, x| prev + alpha * (x - prev))
}

/// Volume-weighted average price of (typical price, volume) pairs.
pub fn vwap(px_vol: &[(f64, f64)]) -> f64 {
    let (num, den) = px_vol
        .iter()
        .fold((0.0, 0.0), |(n, d), (p, v)| (n + p * v, d + v));
    if den <= f64::EPSILON { 0.0 } else { num / den }
}

/// Rate of change in percent over the whole slice.
pub fn roc_pct(xs: &[f64]) -> f64 {
    match (xs.first(), xs.last()) {
        (Some(&first), Some(&last)) if first > 0.0 => (last / first - 1.0) * 100.0,
        _ => 0.0,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn constant_series_has_zero_z() {
        assert_eq!(robust_z(5.0, &[5.0; 10]), 0.0);
    }

    #[test]
    fn z_is_scale_invariant() {
        let w = [1.0, 2.0, 3.0, 4.0, 5.0];
        let z1 = robust_z(10.0, &w);
        let scaled: Vec<f64> = w.iter().map(|x| x * 7.0).collect();
        let z2 = robust_z(70.0, &scaled);
        assert!((z1 - z2).abs() < 1e-9, "{z1} vs {z2}");
    }

    proptest! {
        /// EMA of any series stays within the input min/max.
        #[test]
        fn ema_within_bounds(xs in prop::collection::vec(-1e6f64..1e6, 1..50), n in 1usize..20) {
            let lo = xs.iter().copied().fold(f64::INFINITY, f64::min);
            let hi = xs.iter().copied().fold(f64::NEG_INFINITY, f64::max);
            let e = ema(&xs, n);
            prop_assert!(e >= lo - 1e-6 && e <= hi + 1e-6);
        }

        /// z-score is antisymmetric in the deviation.
        #[test]
        fn z_antisymmetric(w in prop::collection::vec(-100f64..100.0, 3..20), x in -100f64..100.0) {
            let a = robust_z(x, &w);
            let b = robust_z(2.0 * median(&w) - x, &w);
            prop_assert!((a + b).abs() < 1e-6 || a == f64::MAX || b == f64::MAX);
        }
    }
}
