//! The exact subscribe message of each exchange, as in its public documentation. If the text is wrong, an exchange
//! confirms or refuses it and sends no data.

use tp_normalize::{Subscription, codec_for};
use tp_schema::*;

#[test]
fn every_kind_of_stream_is_subscribed_as_documented() {
    use Channel::*;
    let binance = [
        r#"{"id":1,"method":"SUBSCRIBE","params":["btcusdt@aggTrade","btcusdt@bookTicker","ethusdt@aggTrade","ethusdt@bookTicker"]}"#,
        r#"{"id":1,"method":"SUBSCRIBE","params":["btcusdt@markPrice@1s","ethusdt@markPrice@1s"]}"#,
    ];
    let okx = [
        r#"{"args":[{"channel":"trades","instId":"BTC-USDT-SWAP"},{"channel":"bbo-tbt","instId":"BTC-USDT-SWAP"},{"channel":"trades","instId":"BTC-USDT"},{"channel":"bbo-tbt","instId":"BTC-USDT"}],"op":"subscribe"}"#,
        r#"{"args":[{"channel":"mark-price","instId":"BTC-USDT-SWAP"},{"channel":"funding-rate","instId":"BTC-USDT-SWAP"}],"op":"subscribe"}"#,
    ];
    for (venue, channels, symbols, expected) in [
        (Venue::BinanceUsdm, &[Trades, Quotes][..], &["BTCUSDT", "ETHUSDT"][..], binance[0]),
        (Venue::BinanceUsdm, &[Marks], &["BTCUSDT", "ETHUSDT"], binance[1]),
        (Venue::Okx, &[Trades, Quotes], &["BTC-USDT-SWAP", "BTC-USDT"], okx[0]),
        (Venue::Okx, &[Marks, Funding], &["BTC-USDT-SWAP"], okx[1]),
    ] {
        let of =
            |symbol: &&str| channels.iter().map(|c| StreamKey::new(venue, *c, *symbol)).collect::<Vec<_>>();
        let streams: Vec<_> = symbols.iter().flat_map(of).collect();
        assert_eq!(codec_for(venue).subscribe(&streams), [expected]);
    }
}

#[test]
fn a_funding_rate_subscription_is_confirmed() {
    let answer =
        r#"{"event":"subscribe","arg":{"channel":"funding-rate","instId":"BTC-USDT-SWAP"},"connId":"a"}"#;
    let confirmed = codec_for(Venue::Okx).subscription(answer.as_bytes());
    assert_eq!(
        confirmed,
        Some(Subscription::Confirmed(StreamKey::new(Venue::Okx, Channel::Funding, "BTC-USDT-SWAP")))
    );
}
