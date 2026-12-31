//! Verdicts per minute, and the rule that picks one of the two kinds of bars.

#![allow(clippy::unwrap_used)]

use tp_quality::*;
use tp_schema::*;

fn minute(n: i64) -> TsNs {
    "2026-01-05".parse::<UtcDay>().unwrap().start().plus_s(60 * n)
}

fn bar(n: i64, source: BarSource, volume: i64) -> Bar {
    Bar {
        venue: Venue::Okx,
        symbol: "X".into(),
        ts_open: minute(n),
        ts_recv: minute(n + 1),
        source,
        open: Fixed(10),
        high: Fixed(12),
        low: Fixed(9),
        close: Fixed(11),
        volume: Fixed(volume),
    }
}

fn gap(from_s: i64, to_s: i64, missing: Option<u64>) -> Gap {
    Gap {
        stream: StreamKey::new(Venue::Okx, Channel::Trades, "X"),
        from: minute(0).plus_s(from_s),
        to: minute(0).plus_s(to_s),
        missing,
        first_missing: None,
    }
}

fn compare(own: &[(i64, i64)], official: &[(i64, i64)], covered: i64, gaps: &[Gap]) -> Vec<MinuteVerdict> {
    compare_full(own, official, covered, gaps).minutes.into_iter().map(|(_, v)| v).collect()
}

fn compare_full(own: &[(i64, i64)], official: &[(i64, i64)], covered: i64, gaps: &[Gap]) -> Reconciled {
    let make =
        |rows: &[(i64, i64)], source| rows.iter().map(|(n, v)| bar(*n, source, *v)).collect::<Vec<_>>();
    let own = OwnDay { bars: make(own, BarSource::Own), complete_to: minute(4), collected: None };
    let official = OfficialDay {
        bars: make(official, BarSource::Official),
        coverage: vec![(minute(0), minute(covered))],
    };
    reconcile(&own, &official, gaps, (minute(0), minute(4)), time::NS_PER_S)
}

use MinuteVerdict::*;

#[test]
fn both_empty_is_no_trade_only_where_the_exchange_answered() {
    assert_eq!(compare(&[(0, 5)], &[(0, 5)], 4, &[]), [Match, NoTrade, NoTrade, NoTrade]);
    assert_eq!(compare(&[(0, 5)], &[(0, 5)], 2, &[]), [Match, NoTrade, Unknown, Unknown]);
}

#[test]
fn a_difference_is_explained_only_by_a_gap_that_lost_something() {
    let (own, official) = ([(0, 5), (1, 3)], [(0, 5), (1, 7), (2, 4)]);
    assert_eq!(compare(&own, &official, 4, &[]), [Match, Unexplained, Unexplained, NoTrade]);
    let lost = gap(90, 150, Some(4));
    assert_eq!(compare(&own, &official, 4, &[lost]), [Match, ExplainedByGap, ExplainedByGap, NoTrade]);
    let after_the_last_trade = gap(180, 200, None);
    assert_eq!(compare(&own, &official, 4, &[after_the_last_trade])[2], ExplainedByGap, "still on its way");
    let too_late = gap(182, 200, None);
    assert_eq!(compare(&own, &official, 4, &[too_late])[2], Unexplained);
    let harmless = gap(90, 150, Some(0));
    assert_eq!(compare(&own, &official, 4, &[harmless]), [Match, Unexplained, Unexplained, NoTrade]);
}

#[test]
fn a_difference_in_any_one_value_is_found() {
    let official = bar(0, BarSource::Official, 5);
    let compare = |own: Bar| {
        let own = OwnDay { bars: vec![own], complete_to: minute(4), collected: None };
        let official = OfficialDay { bars: vec![official.clone()], coverage: vec![(minute(0), minute(4))] };
        reconcile(&own, &official, &[], (minute(0), minute(1)), time::NS_PER_S).minutes[0].1
    };
    let same = bar(0, BarSource::Own, 5);
    assert_eq!(compare(same.clone()), Match);
    let changes: [fn(&mut Bar); 5] =
        [|b| b.open.0 += 1, |b| b.high.0 += 1, |b| b.low.0 += 1, |b| b.close.0 += 1, |b| b.volume.0 += 1];
    for (n, change) in changes.iter().enumerate() {
        let mut other = same.clone();
        change(&mut other);
        assert_eq!(compare(other), Unexplained, "value {n}");
    }
}

#[test]
fn an_unexplained_minute_is_reported_with_both_values() {
    let result = compare_full(&[(0, 5)], &[(0, 6)], 4, &[]);
    let [item] = result.report.unexplained.as_slice() else { panic!() };
    assert_eq!(item.minute, minute(0));
    assert!(item.own.is_some() && item.official.is_some() && item.own != item.official);
}

/// A gap means that something is missing here. It says nothing about trades that the exchange does not have.
#[test]
fn a_gap_does_not_explain_an_own_bar_with_more_than_the_official_one() {
    let lost = gap(90, 150, Some(4));
    let (own, official) = ([(1, 100), (2, 1)], [(1, 1)]);
    assert_eq!(compare(&own, &official, 4, &[lost]), [NoTrade, Unexplained, Unexplained, NoTrade]);
}

/// The last minute can still receive trades. If it already matches, it is complete.
#[test]
fn a_minute_that_may_still_receive_trades_is_unknown_unless_it_matches() {
    let verdict = |volume| {
        let own = OwnDay {
            bars: vec![bar(3, BarSource::Own, volume)],
            complete_to: minute(4).plus_s(-1),
            collected: None,
        };
        let official = OfficialDay {
            bars: vec![bar(3, BarSource::Official, 5)],
            coverage: vec![(minute(0), minute(4))],
        };
        reconcile(&own, &official, &[], (minute(3), minute(4)), time::NS_PER_S).minutes[0].1
    };
    assert_eq!((verdict(5), verdict(4)), (Match, Unknown));
}

/// The collector started after ten seconds of minute 1 and stopped ten seconds before the end of minute 2.
#[test]
fn minutes_that_were_not_collected_have_no_verdict() {
    let bars = |of: &[(i64, i64)], source| of.iter().map(|(n, v)| bar(*n, source, *v)).collect();
    let own = OwnDay {
        bars: bars(&[(1, 4), (2, 5)], BarSource::Own),
        complete_to: minute(4),
        collected: Some((minute(1).plus_s(10), minute(3).plus_s(-10))),
    };
    let official = OfficialDay {
        bars: bars(&[(0, 7), (1, 6), (2, 5), (3, 7)], BarSource::Official),
        coverage: vec![(minute(0), minute(4))],
    };
    let gaps = [gap(0, 70, None), gap(170, 240, None)];
    let verdicts = reconcile(&own, &official, &gaps, (minute(0), minute(4)), time::NS_PER_S).minutes;
    assert!(verdicts.into_iter().map(|(_, v)| v).eq([Unknown, Unknown, Match, Unknown]));
}
