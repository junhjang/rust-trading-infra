use crate::EquityCurve;
use serde::{Deserialize, Serialize};
use tp_schema::*;

const DAYS_PER_YEAR: f64 = 365.0;

/// The P&L of one day after fees. The day starts at 0.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DailyPnl {
    pub pnl: Money,
    pub high: Money,
    pub low: Money,
    pub max_drawdown: Money,
}

impl DailyPnl {
    pub fn of(curve: &EquityCurve) -> DailyPnl {
        let values = || curve.points().iter().map(|(_, equity)| *equity).chain([Money::ZERO]);
        DailyPnl {
            pnl: curve.last(),
            high: values().max().unwrap_or_default(),
            low: values().min().unwrap_or_default(),
            max_drawdown: curve.max_drawdown(),
        }
    }
}

/// Several days in a row.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Performance {
    pub days: usize,
    pub pnl: Money,
    pub max_drawdown: Money,
    /// Mean daily P&L divided by its standard deviation, times √365. `None` for fewer than two days or if every
    /// day had the same result.
    pub sharpe: Option<f64>,
}

impl Performance {
    pub fn of(days: &[DailyPnl]) -> Performance {
        let (mut total, mut peak, mut worst) = (Money::ZERO, Money::ZERO, Money::ZERO);
        for day in days {
            // Either the whole drop happened within the day, or it started at an earlier peak.
            worst = worst.max(day.max_drawdown).max(peak - (total + day.low));
            peak = peak.max(total + day.high);
            total += day.pnl;
        }
        Performance { days: days.len(), pnl: total, max_drawdown: worst, sharpe: sharpe(days) }
    }
}

fn sharpe(days: &[DailyPnl]) -> Option<f64> {
    // Compared as integers: the variance of equal days is not exactly 0 in floating point.
    if days.iter().all(|day| day.pnl == days[0].pnl) {
        return None;
    }
    let daily = || days.iter().map(|d| d.pnl.as_f64());
    let mean = daily().sum::<f64>() / days.len() as f64;
    let variance = daily().map(|pnl| (pnl - mean).powi(2)).sum::<f64>() / (days.len() - 1) as f64;
    Some(mean / variance.sqrt() * DAYS_PER_YEAR.sqrt())
}

#[cfg(test)]
mod tests {
    use super::*;

    const ONE: i128 = 100_000_000_000_000_000;

    fn curve(points: &[i64]) -> EquityCurve {
        let mut curve = EquityCurve::default();
        for (at, equity) in points.iter().enumerate() {
            curve.push(TsNs(at as i64), Money(i128::from(*equity) * ONE));
        }
        curve
    }

    /// The drawdown over two days is the same as that of one long curve, wherever it is cut.
    #[test]
    fn a_drawdown_across_midnight_is_found() {
        let whole = [4, 9, 7, 8, 3, 5, -2, 6];
        let expected = curve(&whole).max_drawdown();
        assert_eq!(expected, Money(11 * ONE));
        for cut in 1..whole.len() {
            let (first, second) = whole.split_at(cut);
            let second: Vec<i64> = second.iter().map(|v| v - first[cut - 1]).collect();
            let days = [first, &second].map(|points| DailyPnl::of(&curve(points)));
            let both = Performance::of(&days);
            assert_eq!((both.max_drawdown, both.pnl), (expected, Money(6 * ONE)), "cut at {cut}");
        }
    }

    #[test]
    fn sharpe_needs_days_that_differ() {
        let day = |pnl| DailyPnl::of(&curve(&[pnl]));
        assert_eq!(Performance::of(&[day(3)]).sharpe, None);
        assert_eq!(Performance::of(&[day(3), day(3)]).sharpe, None);
        // 0.1 is not exact in floating point, and neither is the mean of ten of them.
        let tenth = DailyPnl { pnl: Money(ONE / 10), ..DailyPnl::default() };
        assert_eq!(Performance::of(&[tenth; 10]).sharpe, None);
        // Mean 2, standard deviation √2.
        let sharpe = Performance::of(&[day(1), day(3)]).sharpe.unwrap();
        assert!((sharpe - 2.0 / 2.0_f64.sqrt() * 365.0_f64.sqrt()).abs() < 1e-9);
    }
}
