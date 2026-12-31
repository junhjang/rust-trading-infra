//! Sample exchange messages and the records they become. Formats follow the public docs, values are made up.

#![allow(clippy::unwrap_used)]

use tp_normalize::*;
use tp_schema::*;

const RECV: TsNs = TsNs(1_767_571_200_130_456_789);

fn decode(venue: Venue, text: &str) -> Result<Vec<Decoded>, DecodeError> {
    let mut out = Vec::new();
    codec_for(venue).decode_ws(text.as_bytes(), RECV, &mut out).map(|()| out)
}

fn only_trade(venue: Venue, text: &str) -> (Trade, Position) {
    let mut decoded = decode(venue, text).unwrap();
    assert_eq!(decoded.len(), 1);
    match decoded.remove(0) {
        Decoded { record: Record::Trade(t), position } => (t, position),
        other => panic!("{other:?}"),
    }
}

#[test]
fn binance_agg_trade() {
    let text = r#"{"e":"aggTrade","E":1767571200125,"s":"BTCUSDT","a":5933014,"p":"42219.90","q":"0.123","f":100,"l":105,"T":1767571200123,"m":true}"#;
    let (trade, position) = only_trade(Venue::BinanceUsdm, text);
    assert_eq!(position, Position::Contiguous { first: 5_933_014, last: 5_933_014 });
    assert_eq!((trade.price.to_string(), trade.qty.to_string()), ("42219.9".into(), "0.123".into()));
    assert_eq!(trade.aggressor, Side::Sell, "if the buyer was the maker, the aggressor was the seller");
    assert_eq!((trade.ts_event, trade.ts_recv), (Some(TsNs::from_ms(1_767_571_200_123)), RECV));
}

#[test]
fn binance_book_ticker_keeps_bid_and_ask_apart() {
    let text = r#"{"e":"bookTicker","u":400900217,"E":1767571200125,"T":1767571200124,"s":"BTCUSDT","b":"42219.8","B":"31.21","a":"42219.9","A":"40.66"}"#;
    let decoded = decode(Venue::BinanceUsdm, text).unwrap();
    let Record::Quote(q) = &decoded[0].record else { panic!() };
    let shown =
        [q.bid_price.to_string(), q.bid_qty.to_string(), q.ask_price.to_string(), q.ask_qty.to_string()];
    assert_eq!(shown, ["42219.8", "31.21", "42219.9", "40.66"]);
    assert_eq!(decoded[0].position, Position::Increasing(400_900_217));
}

/// Messages from the `/stream` URL are wrapped. The content is the same as on `/ws`, and
/// unknown fields are ignored.
#[test]
fn binance_combined_stream_messages_decode_like_raw_ones() {
    let trade = r#"{"e":"aggTrade","E":1767571200125,"s":"BTCUSDT","a":5933014,"p":"42219.90","q":"0.123","nq":"0.123","f":100,"l":105,"T":1767571200123,"m":true,"st":1}"#;
    let quote = r#"{"e":"bookTicker","u":400900217,"E":1767571200125,"T":1767571200124,"s":"BTCUSDT","ps":"BTCUSDT","b":"42219.8","B":"31.21","a":"42219.9","A":"40.66","st":1}"#;
    for (stream, raw) in [("btcusdt@aggTrade", trade), ("btcusdt@bookTicker", quote)] {
        let combined = format!(r#"{{"stream":"{stream}","data":{raw}}}"#);
        let decoded = decode(Venue::BinanceUsdm, &combined).unwrap();
        assert_eq!(decoded.len(), 1);
        assert_eq!(Ok(decoded), decode(Venue::BinanceUsdm, raw));
        let codec = codec_for(Venue::BinanceUsdm);
        let kind = |text: &str| codec.kind(&serde_json::from_str(text).unwrap());
        assert_eq!(kind(&combined), kind(raw));
    }
}

#[test]
fn okx_trade_batch_covers_a_range_of_ids() {
    let text = r#"{"arg":{"channel":"trades","instId":"BTC-USDT-SWAP"},"data":[{"instId":"BTC-USDT-SWAP","tradeId":"130639474","px":"42219.9","sz":"0.12060306","side":"buy","ts":"1767571200123","count":"3"}]}"#;
    let (trade, position) = only_trade(Venue::Okx, text);
    assert_eq!(position, Position::Contiguous { first: 130_639_472, last: 130_639_474 });
    assert_eq!(
        (trade.first_trade_id, trade.trade_id, trade.aggressor),
        (130_639_472, 130_639_474, Side::Buy)
    );
}

/// A count of 0, or one larger than the ID, cannot be right. The message is not parsed.
#[test]
fn okx_trade_with_a_wrong_count_is_malformed() {
    for (id, count) in [("5", "0"), ("5", "6"), ("5", "-1")] {
        let text = format!(
            r#"{{"arg":{{"channel":"trades","instId":"BTC-USDT-SWAP"}},"data":[{{"instId":"BTC-USDT-SWAP","tradeId":"{id}","px":"1","sz":"1","side":"buy","ts":"1767571200123","count":"{count}"}}]}}"#
        );
        assert!(matches!(decode(Venue::Okx, &text), Err(DecodeError::Malformed { .. })), "{count}");
    }
}

#[test]
fn okx_bbo_takes_the_symbol_from_the_channel_argument() {
    let text = r#"{"arg":{"channel":"bbo-tbt","instId":"ETH-USDT-SWAP"},"data":[{"asks":[["111.06","55154","0","2"]],"bids":[["111.05","57745","0","2"]],"ts":"1767571200123","seqId":363996337}]}"#;
    let decoded = decode(Venue::Okx, text).unwrap();
    let Record::Quote(q) = &decoded[0].record else { panic!() };
    assert_eq!((q.symbol.as_str(), q.update_id), ("ETH-USDT-SWAP", 363_996_337));
    assert_eq!((q.bid_price.to_string(), q.ask_qty.to_string()), ("111.05".into(), "55154".into()));
}

#[test]
fn control_messages_make_no_records_and_no_errors() {
    assert_eq!(decode(Venue::BinanceUsdm, r#"{"result":null,"id":1}"#), Ok(vec![]));
    let subscribed =
        r#"{"event":"subscribe","arg":{"channel":"trades","instId":"BTC-USDT-SWAP"},"connId":"a4d3ae55"}"#;
    assert_eq!(decode(Venue::Okx, subscribed), Ok(vec![]));
    let closing = r#"{"event":"notice","code":"64008","msg":"The connection will soon be closed for a service upgrade. Please reconnect.","connId":"a4d3ae55"}"#;
    assert_eq!(decode(Venue::Okx, closing), Ok(vec![]));
}

#[test]
fn only_an_announced_shutdown_means_closing_soon() {
    let closing = |venue, text: &str| codec_for(venue).closing_soon(text.as_bytes());
    let shutdown = r#"{"event":"notice","code":"64008","msg":"The connection will soon be closed for a service upgrade. Please reconnect.","connId":"a4d3ae55"}"#;
    assert!(closing(Venue::Okx, shutdown));
    assert!(!closing(Venue::BinanceUsdm, shutdown));
    let port = r#"{"event":"notice","code":"64010","msg":"WebSocket port 8443 will be retired soon. Please migrate to port 443.","connId":"d7d6f1f5"}"#;
    assert!(!closing(Venue::Okx, port), "this connection stays open");
    assert_eq!(decode(Venue::Okx, port), Ok(vec![]));
    let trade = r#"{"arg":{"channel":"trades","instId":"BTC-USDT-SWAP"},"data":[]}"#;
    assert!(!closing(Venue::Okx, trade) && !closing(Venue::Okx, "pong"));
}

#[test]
fn answers_to_a_subscription_are_told_apart() {
    let read = |venue, text: &str| codec_for(venue).subscription(text.as_bytes());
    let confirmed =
        |channel, symbol: &str| Some(Subscription::Confirmed(StreamKey::new(Venue::Okx, channel, symbol)));
    let trades =
        r#"{"event":"subscribe","arg":{"channel":"trades","instId":"BTC-USDT"},"connId":"a4d3ae55"}"#;
    assert_eq!(read(Venue::Okx, trades), confirmed(Channel::Trades, "BTC-USDT"));
    let quotes =
        r#"{"event":"subscribe","arg":{"channel":"bbo-tbt","instId":"BTC-USDT"},"connId":"a4d3ae55"}"#;
    assert_eq!(read(Venue::Okx, quotes), confirmed(Channel::Quotes, "BTC-USDT"));
    let refused = r#"{"event":"error","code":"60012","msg":"Invalid request: {\"op\": \"subscribe\"}","connId":"a4d3ae55"}"#;
    assert_eq!(read(Venue::Okx, refused), Some(Subscription::Refused(refused.into())));
    let trade = r#"{"arg":{"channel":"trades","instId":"BTC-USDT"},"data":[]}"#;
    assert_eq!([read(Venue::Okx, trade), read(Venue::Okx, "pong")], [None, None]);

    let refused = r#"{"error":{"code":2,"msg":"Invalid request"},"id":1}"#;
    assert_eq!(read(Venue::BinanceUsdm, refused), Some(Subscription::Refused(refused.into())));
    let trade = r#"{"stream":"btcusdt@aggTrade","data":{"e":"aggTrade"}}"#;
    for other in [r#"{"result":null,"id":1}"#, trade] {
        assert_eq!(read(Venue::BinanceUsdm, other), None);
    }
}

/// Unknown messages, rejections and schema changes are different errors.
#[test]
fn failures_are_told_apart() {
    use DecodeError::*;
    assert!(matches!(decode(Venue::BinanceUsdm, "ping"), Err(NotJson(_))));
    assert!(
        matches!(decode(Venue::BinanceUsdm, r#"{"e":"forceOrder"}"#), Err(UnknownKind(k)) if k == "forceOrder")
    );
    assert!(matches!(decode(Venue::BinanceUsdm, r#"{"error":{"code":2},"id":1}"#), Err(Rejected(_))));
    let refused = r#"{"code":2,"msg":"Invalid request: unknown stream","id":1}"#;
    assert!(
        matches!(decode(Venue::BinanceUsdm, refused), Err(Rejected(why)) if why.contains("unknown stream"))
    );
    assert!(matches!(
        decode(Venue::Okx, r#"{"event":"error","code":"60012","msg":"Invalid request"}"#),
        Err(Rejected(_))
    ));
    let renamed = r#"{"e":"aggTrade","E":1,"s":"BTCUSDT","a":1,"price":"1","q":"1","T":1,"m":true}"#;
    assert!(
        matches!(decode(Venue::BinanceUsdm, renamed), Err(Malformed { kind: "aggTrade", detail }) if detail.contains("`p`"))
    );
    let exponent = r#"{"e":"aggTrade","E":1,"s":"BTCUSDT","a":1,"p":"4.2e4","q":"1","T":1,"m":true}"#;
    assert!(
        matches!(decode(Venue::BinanceUsdm, exponent), Err(Malformed { detail, .. }) if detail.contains("4.2e4"))
    );
}

#[test]
fn bar_requests_cover_the_range_once_without_overlap() {
    let day: UtcDay = "2026-01-05".parse().unwrap();
    for (venue, pages) in [(Venue::BinanceUsdm, 2), (Venue::Okx, 15)] {
        let codec = codec_for(venue);
        let requests = codec.bar_requests(&"X".into(), day.start(), day.end());
        assert_eq!(requests.len(), pages, "{venue}");
        let empty = if venue == Venue::Okx { r#"{"code":"0","msg":"","data":[]}"# } else { "[]" };
        let mut next = day.start();
        for request in &requests {
            let answer = codec.decode_bars(&request.path, empty.as_bytes(), day.end()).unwrap();
            assert_eq!(answer.coverage.from, next, "{venue}");
            next = answer.coverage.to;
        }
        assert_eq!(next, day.end(), "{venue}");
    }
}

/// Binance pages forward from an ID, OKX backward from the ID after the last one.
#[test]
fn trade_requests_cover_every_missing_id_once() {
    let path = |venue, symbol: &str, ids| -> Vec<String> {
        codec_for(venue).trade_requests(&symbol.into(), ids).into_iter().map(|r| r.path).collect()
    };
    assert_eq!(
        path(Venue::BinanceUsdm, "BTCUSDT", 5_000..6_002),
        [
            "/fapi/v1/aggTrades?symbol=BTCUSDT&fromId=5000&limit=1000",
            "/fapi/v1/aggTrades?symbol=BTCUSDT&fromId=6000&limit=2",
        ]
    );
    assert_eq!(
        path(Venue::Okx, "BTC-USDT-SWAP", 500..601),
        [
            "/api/v5/market/history-trades?instId=BTC-USDT-SWAP&type=1&after=600&limit=100",
            "/api/v5/market/history-trades?instId=BTC-USDT-SWAP&type=1&after=601&limit=1",
        ]
    );
}

#[test]
fn past_trades_decode_like_live_ones() {
    let past = |venue, request: &str, body: &str| {
        codec_for(venue).decode_trades(request, body.as_bytes(), RECV).unwrap()
    };
    let live = r#"{"e":"aggTrade","E":1767571200123,"s":"BTCUSDT","a":7001,"p":"97250.50","q":"0.250","f":100,"l":104,"T":1767571200120,"m":true}"#;
    let body =
        r#"[{"a":7001,"p":"97250.50","q":"0.250","nq":"0.250","f":100,"l":104,"T":1767571200120,"m":true}]"#;
    let request = "/fapi/v1/aggTrades?symbol=BTCUSDT&fromId=7001&limit=1";
    assert_eq!(past(Venue::BinanceUsdm, request, body), [only_trade(Venue::BinanceUsdm, live).0]);

    let row = r#"{"instId":"BTC-USDT-SWAP","side":"sell","sz":"3","source":"0","px":"97250.5","tradeId":"42","ts":"1767571200120"}"#;
    let live = format!(r#"{{"arg":{{"channel":"trades","instId":"BTC-USDT-SWAP"}},"data":[{row}]}}"#);
    let body = format!(r#"{{"code":"0","msg":"","data":[{row}]}}"#);
    let request = "/api/v5/market/history-trades?instId=BTC-USDT-SWAP&type=1&after=43&limit=1";
    assert_eq!(past(Venue::Okx, request, &body), [only_trade(Venue::Okx, &live).0]);
    assert_eq!(past(Venue::Okx, "/api/v5/market/history-candles?instId=X", "[]"), [], "not a trade request");
}

/// Bars that are still open are not stored, and the covered range ends before them. Bars with zero volume
/// mean "no trades" and are dropped.
#[test]
fn unfinished_bars_shrink_the_coverage_and_empty_bars_are_dropped() {
    let open = TsNs::from_ms(1_767_571_200_000);
    let minute = |n: i64| open.plus_s(60 * n);
    let recv = minute(2).plus_s(10);

    let binance = codec_for(Venue::BinanceUsdm);
    let request = &binance.bar_requests(&"BTCUSDT".into(), open, minute(5))[0].path;
    let row = |n: i64, volume: &str| {
        format!(
            r#"[{},"10","12","9","11","{volume}",{},"0",5,"0","0","0"]"#,
            minute(n).ms(),
            minute(n + 1).ms() - 1
        )
    };
    let body = format!("[{},{},{}]", row(0, "3"), row(1, "0"), row(2, "7"));
    let answer = binance.decode_bars(request, body.as_bytes(), recv).unwrap();
    assert_eq!(answer.bars.iter().map(|b| b.ts_open).collect::<Vec<_>>(), [minute(0)]);
    assert_eq!(answer.coverage, Coverage { from: open, to: minute(2) });

    let okx = codec_for(Venue::Okx);
    let request = &okx.bar_requests(&"BTC-USDT-SWAP".into(), open, minute(5))[0].path;
    let row = |n: i64, volume: &str, confirm: u8| {
        format!(r#"["{}","10","12","9","11","0","{volume}","0","{confirm}"]"#, minute(n).ms())
    };
    let body = format!(
        r#"{{"code":"0","msg":"","data":[{},{},{}]}}"#,
        row(2, "7", 0),
        row(1, "4", 1),
        row(0, "3", 1)
    );
    let answer = okx.decode_bars(request, body.as_bytes(), recv).unwrap();
    assert_eq!(answer.bars.iter().map(|b| b.ts_open).collect::<Vec<_>>(), [minute(0), minute(1)]);
    assert_eq!(answer.coverage, Coverage { from: open, to: minute(2) });
}

/// OKX sends the size of a perpetual in contracts. For BTC-USDT-SWAP one contract is 0.01 BTC.
#[test]
fn okx_quantities_are_stored_in_coins() {
    let contracts = r#"{"code":"0","msg":"","data":[{"instId":"BTC-USDT-SWAP","instType":"SWAP","ctType":"linear","ctVal":"0.01","ctMult":"1","ctValCcy":"BTC","tickSz":"0.1","lotSz":"0.01","minSz":"0.01","state":"live"}]}"#;
    let request = "/api/v5/public/instruments?instType=SWAP&instId=BTC-USDT-SWAP";
    let entry = |origin, text: &str| {
        JournalEntry::Frame(RawFrame { ts_recv: RECV, origin, payload: text.as_bytes().to_vec() })
    };
    let mut normalizer = Normalizer::new(Venue::Okx);
    normalizer.feed(0, &entry(Origin::Rest { request: request.into() }, contracts));

    let trade = r#"{"arg":{"channel":"trades","instId":"BTC-USDT-SWAP"},"data":[{"instId":"BTC-USDT-SWAP","tradeId":"1","px":"42219.9","sz":"1","side":"buy","ts":"1767571200123","count":"1"}]}"#;
    let quote = r#"{"arg":{"channel":"bbo-tbt","instId":"BTC-USDT-SWAP"},"data":[{"asks":[["42219.9","55","0","2"]],"bids":[["42219.8","0.5","0","2"]],"ts":"1767571200123","seqId":3}]}"#;
    let mut record = |text| {
        let out = normalizer.feed(0, &entry(Origin::Ws { conn: 1, seq: 0 }, text));
        assert_eq!(out.unparsed, None);
        out.records.into_iter().next().unwrap()
    };
    let Record::Trade(trade) = record(trade) else { panic!() };
    assert_eq!(trade.qty.to_string(), "0.01");
    assert_eq!(Money::of(trade.price, trade.qty).to_string(), "422.199");
    let Record::Quote(quote) = record(quote) else { panic!() };
    assert_eq!((quote.bid_qty.to_string(), quote.ask_qty.to_string()), ("0.005".into(), "0.55".into()));
}

/// Binance lists the rules of every symbol as filters. A symbol without them does not spoil the others.
#[test]
fn binance_rules_come_from_the_filters_of_each_symbol() {
    let body = r#"{"timezone":"UTC","rateLimits":[{"rateLimitType":"REQUEST_WEIGHT","interval":"MINUTE","intervalNum":1,"limit":2400}],"symbols":[
        {"symbol":"BTCUSDT","pair":"BTCUSDT","contractType":"PERPETUAL","status":"TRADING","pricePrecision":2,"filters":[
            {"filterType":"PRICE_FILTER","minPrice":"556.80","maxPrice":"4529764","tickSize":"0.10"},
            {"filterType":"LOT_SIZE","minQty":"0.001","maxQty":"1000","stepSize":"0.001"},
            {"filterType":"MARKET_LOT_SIZE","minQty":"0.001","maxQty":"120","stepSize":"0.005"},
            {"filterType":"MAX_NUM_ORDERS","limit":200},
            {"filterType":"MIN_NOTIONAL","notional":"100"}]},
        {"symbol":"OLDUSDT","pair":"OLDUSDT","contractType":"PERPETUAL","status":"SETTLING","filters":[
            {"filterType":"PRICE_FILTER","tickSize":"0.0001"},{"filterType":"LOT_SIZE","stepSize":"1"}]},
        {"symbol":"ODDUSDT","status":"PENDING_TRADING","filters":[]}]}"#;
    let codec = codec_for(Venue::BinanceUsdm);
    let requests = codec.instrument_requests(&["BTCUSDT".into(), "OLDUSDT".into()]);
    assert_eq!(requests, [RestRequest { path: "/fapi/v1/exchangeInfo".into(), cost: 1 }]);
    let rules = codec.decode_instruments(&requests[0].path, body.as_bytes(), RECV).unwrap();
    let btc = InstrumentSnapshot {
        ts_recv: RECV,
        venue: Venue::BinanceUsdm,
        symbol: "BTCUSDT".into(),
        status: "TRADING".into(),
        tick: Price::parse("0.1").unwrap(),
        lot: Qty::parse("0.001").unwrap(),
        min_notional: Some(Price::parse("100").unwrap()),
        contract_size: None,
    };
    let symbols: Vec<&str> = rules.iter().map(|(symbol, _)| symbol.as_str()).collect();
    assert_eq!(symbols, ["BTCUSDT", "OLDUSDT", "ODDUSDT"]);
    assert_eq!(btc.rules().min_notional.to_string(), "100");
    assert_eq!(rules[0].1, Ok(btc));
    assert!(matches!(&rules[1].1, Ok(old) if old.status == "SETTLING" && old.min_notional.is_none()));
    assert!(
        matches!(&rules[2].1, Err(DecodeError::Malformed { detail, .. }) if detail.starts_with("ODDUSDT"))
    );
    assert_eq!(codec.decode_instruments("/fapi/v1/klines?symbol=X", b"[]", RECV), Ok(vec![]));
}

/// OKX states the lot of a derivative in contracts, and that of a spot symbol in coins.
#[test]
fn okx_lots_are_stored_in_coins() {
    let codec = codec_for(Venue::Okx);
    let requests = codec.instrument_requests(&["BTC-USDT-SWAP".into(), "BTC-USDT".into()]);
    let paths: Vec<&str> = requests.iter().map(|r| r.path.as_str()).collect();
    assert_eq!(
        paths,
        [
            "/api/v5/public/instruments?instType=SWAP&instId=BTC-USDT-SWAP",
            "/api/v5/public/instruments?instType=SPOT&instId=BTC-USDT",
        ]
    );
    let swap = r#"{"code":"0","msg":"","data":[{"instId":"BTC-USDT-SWAP","instType":"SWAP","ctType":"linear","ctVal":"0.01","ctMult":"1","tickSz":"0.1","lotSz":"0.1","minSz":"0.1","state":"live"}]}"#;
    let spot = r#"{"code":"0","msg":"","data":[{"instId":"BTC-USDT","instType":"SPOT","ctType":"","ctVal":"","ctMult":"","tickSz":"0.1","lotSz":"0.00000001","minSz":"0.00001","state":"suspend"}]}"#;
    let rules = |request: &str, body: &str| {
        let i = codec.decode_instruments(request, body.as_bytes(), RECV).unwrap().remove(0).1.unwrap();
        (i.tick.to_string(), i.lot.to_string(), i.contract_size.map(|size| size.to_string()), i.status)
    };
    let text = String::from;
    assert_eq!(rules(paths[0], swap), (text("0.1"), text("0.001"), Some(text("0.01")), text("live")));
    assert_eq!(rules(paths[1], spot), (text("0.1"), text("0.00000001"), None, text("suspend")));
    assert_eq!(codec.contract_requests(&["BTC-USDT".into()]), []);
    let refused = br#"{"code":"51001","msg":"Instrument ID does not exist","data":[]}"#;
    let refused = codec.decode_instruments(paths[0], refused, RECV);
    assert!(matches!(refused, Err(DecodeError::Rejected(why)) if why.contains("does not exist")));
}

/// The bar has both the number of contracts and the quantity in coins.
#[test]
fn okx_bar_volume_is_the_one_in_coins() {
    let codec = codec_for(Venue::Okx);
    let open = TsNs::from_ms(1_767_571_200_000);
    let request = &codec.bar_requests(&"BTC-USDT-SWAP".into(), open, open.plus_s(60))[0].path;
    let body = r#"{"code":"0","msg":"","data":[["1767571200000","10","12","9","11","300","3","33","1"]]}"#;
    let answer = codec.decode_bars(request, body.as_bytes(), open.plus_s(600)).unwrap();
    assert_eq!(answer.bars[0].volume.to_string(), "3");
}

fn only_mark(venue: Venue, text: &str) -> (Mark, Position) {
    let mut decoded = decode(venue, text).unwrap();
    assert_eq!(decoded.len(), 1);
    match decoded.remove(0) {
        Decoded { record: Record::Mark(m), position } => (m, position),
        other => panic!("{other:?}"),
    }
}

#[test]
fn binance_mark_price_message_gives_all_four_values() {
    let raw = r#"{"e":"markPriceUpdate","E":1767571200125,"s":"BTCUSDT","p":"42219.15000000","i":"42218.62659091","P":"42210.25641265","r":"0.00038167","T":1767600000000}"#;
    let wrapped = format!(r#"{{"stream":"btcusdt@markPrice@1s","data":{raw}}}"#);
    let (mark, position) = only_mark(Venue::BinanceUsdm, &wrapped);
    assert_eq!(only_mark(Venue::BinanceUsdm, raw).0, mark);
    assert_eq!(position, Position::Increasing(1_767_571_200_125));
    let shown = [mark.mark_price, mark.index_price].map(|p| p.unwrap().to_string());
    assert_eq!(shown, ["42219.15", "42218.62659091"]);
    assert_eq!(mark.funding_rate.unwrap().to_string(), "0.00038167");
    assert_eq!(mark.funding_time, Some(TsNs::from_ms(1_767_600_000_000)));
    assert_eq!(
        (mark.channel, mark.ts_event, mark.ts_recv),
        (Channel::Marks, Some(TsNs::from_ms(1_767_571_200_125)), RECV)
    );
    let kind = |text: &str| codec_for(Venue::BinanceUsdm).kind(&serde_json::from_str(text).unwrap());
    assert_eq!(kind(&wrapped).as_deref(), Some("markPriceUpdate"));
    assert_eq!(codec_for(Venue::BinanceUsdm).kind_table("markPriceUpdate"), Some("marks"));
}

#[test]
fn okx_mark_price_has_only_the_mark_price() {
    let text = r#"{"arg":{"channel":"mark-price","instId":"BTC-USDT-SWAP"},"data":[{"instType":"SWAP","instId":"BTC-USDT-SWAP","markPx":"42310.6","ts":"1767571200085"}]}"#;
    let (mark, position) = only_mark(Venue::Okx, text);
    assert_eq!(position, Position::Increasing(1_767_571_200_085));
    assert_eq!(mark.channel, Channel::Marks);
    assert_eq!(mark.mark_price.unwrap().to_string(), "42310.6");
    assert_eq!((mark.index_price, mark.funding_rate, mark.funding_time), (None, None, None));
}

#[test]
fn okx_funding_rate_keeps_sixteen_decimals() {
    let text = r#"{"arg":{"channel":"funding-rate","instId":"BTC-USDT-SWAP"},"data":[{"instType":"SWAP","instId":"BTC-USDT-SWAP","fundingRate":"0.0001875391284828","fundingTime":"1767600000000","nextFundingTime":"1767628800000","settFundingRate":"0.0001699799259033","settState":"settled","ts":"1767571200402"}]}"#;
    let (mark, position) = only_mark(Venue::Okx, text);
    assert_eq!(position, Position::Increasing(1_767_571_200_402));
    assert_eq!(mark.channel, Channel::Funding);
    assert_eq!(mark.funding_rate.unwrap().to_string(), "0.0001875391284828");
    assert_eq!(mark.funding_time, Some(TsNs::from_ms(1_767_600_000_000)));
    assert_eq!((mark.mark_price, mark.index_price), (None, None));
    assert_eq!((mark.channel, mark.symbol.as_str()), (Channel::Funding, "BTC-USDT-SWAP"));
}

#[test]
fn only_perpetuals_have_mark_streams_and_funding_requests() {
    let (from, to) = (TsNs::from_ms(1_767_571_200_000), TsNs::from_ms(1_767_657_600_000));
    let cases = [
        (Venue::BinanceUsdm, "BTCUSDT", true, 1),
        (Venue::BinanceUsdm, "BTCUSDT_260327", false, 1),
        (Venue::Okx, "BTC-USDT-SWAP", true, 2),
        (Venue::Okx, "BTC-USDT-260327", false, 2),
        (Venue::Okx, "BTC-USDT", false, 2),
    ];
    for (venue, symbol, perpetual, channels) in cases {
        let (codec, symbol) = (codec_for(venue), Symbol::from(symbol));
        assert_eq!(codec.is_perpetual(&symbol), perpetual, "{symbol}");
        assert_eq!(codec.mark_channels().len(), channels);
        assert_eq!(!codec.funding_requests(&symbol, from, to).is_empty(), perpetual, "{symbol}");
    }
}

#[test]
fn funding_requests_ask_for_exactly_one_day_and_the_answers_say_when_and_how_much() {
    let (from, to) = (TsNs::from_ms(1_767_571_200_000), TsNs::from_ms(1_767_657_600_000));
    let symbol = Symbol::from("BTCUSDT");
    let binance = codec_for(Venue::BinanceUsdm);
    let request = binance.funding_requests(&symbol, from, to).remove(0);
    assert_eq!(
        request.path,
        "/fapi/v1/fundingRate?symbol=BTCUSDT&startTime=1767571200000&endTime=1767657599999&limit=100"
    );
    let range = binance.funding_range(&request.path).unwrap();
    assert_eq!(range, (symbol, Coverage { from, to }));
    // The time has a few milliseconds more than the exact one, and old rows have no mark price.
    let payload = r#"[{"symbol":"BTCUSDT","fundingRate":"-0.00037500","fundingTime":1767571200003,"markPrice":"42219.15000000"},{"symbol":"BTCUSDT","fundingRate":"0.00010000","fundingTime":1767600000000}]"#;
    let settled = binance.decode_funding(&request.path, payload.as_bytes()).unwrap();
    let shown: Vec<_> =
        settled.iter().map(|s| (s.time.ms(), s.rate.to_string(), s.mark.map(|m| m.to_string()))).collect();
    assert_eq!(
        shown,
        [
            (1_767_571_200_003, "-0.000375".into(), Some("42219.15".into())),
            (1_767_600_000_000, "0.0001".into(), None)
        ]
    );

    let symbol = Symbol::from("BTC-USDT-SWAP");
    let okx = codec_for(Venue::Okx);
    let request = okx.funding_requests(&symbol, from, to).remove(0);
    assert_eq!(
        request.path,
        "/api/v5/public/funding-rate-history?instId=BTC-USDT-SWAP&before=1767571199999&after=1767657600000"
    );
    assert_eq!(okx.funding_range(&request.path).unwrap(), (symbol, Coverage { from, to }));
    // Newest first, and the rate that was charged is not the one that was forecast.
    let payload = r#"{"code":"0","msg":"","data":[{"instType":"SWAP","instId":"BTC-USDT-SWAP","fundingRate":"0.0001","realizedRate":"0.0001699799259033","fundingTime":"1767600000000","method":"current_period"},{"instType":"SWAP","instId":"BTC-USDT-SWAP","fundingRate":"0.0002","realizedRate":"-0.0000000000000001","fundingTime":"1767571200000","method":"current_period"}]}"#;
    let settled = okx.decode_funding(&request.path, payload.as_bytes()).unwrap();
    let shown: Vec<_> = settled.iter().map(|s| (s.time.ms(), s.rate.to_string(), s.mark)).collect();
    assert_eq!(
        shown,
        [
            (1_767_571_200_000, "-0.0000000000000001".into(), None),
            (1_767_600_000_000, "0.0001699799259033".into(), None)
        ]
    );
    let refused = okx
        .decode_funding(&request.path, br#"{"code":"51001","msg":"Instrument ID does not exist","data":[]}"#);
    assert!(matches!(refused, Err(DecodeError::Rejected(_))));
    // Answers to other requests give nothing.
    assert_eq!(okx.decode_funding("/api/v5/public/instruments?x=1", payload.as_bytes()), Ok(vec![]));
}
