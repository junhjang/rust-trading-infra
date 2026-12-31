use serde::Serialize;
use tp_schema::{Money, TsNs};

/// P&L over time.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct EquityCurve {
    points: Vec<(TsNs, Money)>,
}

impl EquityCurve {
    pub fn push(&mut self, ts: TsNs, equity: Money) {
        self.points.push((ts, equity));
    }

    pub fn points(&self) -> &[(TsNs, Money)] {
        &self.points
    }

    pub fn last(&self) -> Money {
        self.points.last().map_or(Money::ZERO, |(_, equity)| *equity)
    }

    /// Largest drop from an earlier peak (maximum drawdown). The curve is taken to start at 0.
    pub fn max_drawdown(&self) -> Money {
        let (mut peak, mut worst) = (Money::ZERO, Money::ZERO);
        for (_, equity) in &self.points {
            peak = peak.max(*equity);
            worst = worst.max(peak - *equity);
        }
        worst
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn drawdown_is_measured_from_the_highest_point_so_far() {
        let mut curve = EquityCurve::default();
        for (ts, equity) in [-3, 5, 2, 9, 1, 8].into_iter().enumerate() {
            curve.push(TsNs(ts as i64), Money(equity));
        }
        assert_eq!(curve.max_drawdown(), Money(8));
        assert_eq!(curve.last(), Money(8));
    }
}
