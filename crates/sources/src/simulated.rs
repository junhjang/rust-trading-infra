//! A simulated Ethereum node and a simulated central bank, for tests and the demo. Both know what really happened.

use crate::token_supply::{Event, Field, Token, tokens};
use serde_json::{Value, json};
use std::fmt::Write;
use tp_collector::{Clock, Http, HttpResponse};
use tp_schema::{TsNs, UtcDay};
use tp_synth::{Rng, SimClock};

const FIRST_BLOCK: u64 = 24_100_000;
/// Blocks are final about this long after they were made.
const FINAL_AFTER_S: i64 = 900;
const TOKEN: i64 = 1_000_000;

/// An event as it happened.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TrueEvent {
    pub token: &'static str,
    /// Such as `Issue`.
    pub name: String,
    pub block: u64,
    pub log_index: u64,
    /// In millionths of a token, negative if the supply became less.
    pub amount: i64,
    pub account: Option<String>,
    pub tx_hash: String,
}

/// What is wrong with a node.
#[derive(Clone, Copy, Debug, Default)]
pub struct NodeFaults {
    /// It answers only for this many blocks at once.
    pub most_blocks: Option<u64>,
    /// It leaves the time out of the logs, as older nodes do.
    pub logs_without_time: bool,
    /// It leaves out this event, without any sign.
    pub leaves_out: Option<usize>,
    /// It does not know the state of old blocks.
    pub no_old_state: bool,
    /// It answers with the logs of another contract.
    pub wrong_contract: bool,
}

/// A node that knows the blocks from an hour before a day until an hour after it.
pub struct SimNode {
    pub faults: NodeFaults,
    /// How many requests it got.
    pub requests: usize,
    clock: SimClock,
    blocks: Vec<TsNs>,
    events: Vec<TrueEvent>,
}

impl SimNode {
    pub fn new(seed: u64, day: UtcDay, clock: SimClock) -> Self {
        let mut rng = Rng::new(seed);
        let mut blocks = Vec::new();
        let mut at = day.start().plus_s(-3_600 + 11);
        while at < day.end().plus_s(3_600) {
            blocks.push(at);
            // Now and then a block is missing.
            at = at.plus_s(if rng.one_in(150) { 24 } else { 12 });
        }
        let mut events = Vec::new();
        for token in tokens() {
            // Tether moves a lot at once, Circle a little all the time.
            let (count, most) = if token.name == "USDT" { (6, 1_000_000_000) } else { (600, 5_000_000) };
            for _ in 0..count {
                let event = &token.events[rng.between(0, token.events.len() as i64 - 1) as usize];
                let amount = rng.between(1, most) * TOKEN + rng.between(0, TOKEN - 1);
                let block = FIRST_BLOCK + rng.between(0, blocks.len() as i64 - 1) as u64;
                events.push(TrueEvent {
                    token: token.name,
                    name: event.signature.split('(').next().unwrap_or_default().into(),
                    block,
                    log_index: 0,
                    amount: if event.adds { amount } else { -amount },
                    account: event.account.map(|_| format!("0x{:040x}", rng.next_u64())),
                    tx_hash: format!("0x{:064x}", rng.next_u64()),
                });
            }
        }
        events.sort_by_key(|event| event.block);
        for (n, event) in events.iter_mut().enumerate() {
            event.log_index = n as u64;
        }
        SimNode { faults: NodeFaults::default(), requests: 0, clock, blocks, events }
    }

    fn time(&self, block: u64) -> Option<TsNs> {
        self.blocks.get(block.checked_sub(FIRST_BLOCK)? as usize).copied()
    }

    /// What happened to this token on a day.
    pub fn events(&self, token: &str, day: UtcDay) -> Vec<TrueEvent> {
        let of_day = |event: &&TrueEvent| self.time(event.block).is_some_and(|time| time.day() == day);
        self.events.iter().filter(|event| event.token == token).filter(of_day).cloned().collect()
    }

    fn supply(&self, token: &str, block: u64) -> i64 {
        let before = self.events.iter().filter(|event| event.token == token && event.block <= block);
        50_000_000_000 * TOKEN + before.map(|event| event.amount).sum::<i64>()
    }

    /// How much of USDT the issuer has not sold after this block.
    pub fn held(&self, block: u64) -> i64 {
        3_000_000_000 * TOKEN - (block - FIRST_BLOCK) as i64 * 1_234_567
    }

    fn answer(&self, method: &str, params: &Value) -> Result<Value, (i64, &'static str)> {
        let block = |value: &Value| u64::from_str_radix(value.as_str()?.strip_prefix("0x")?, 16).ok();
        let token = |value: &Value| tokens().iter().find(|token| Some(token.contract) == value.as_str());
        match method {
            "eth_getBlockByNumber" => {
                let final_at = self.clock.now().plus_s(-FINAL_AFTER_S);
                let last_final = self.blocks.iter().rposition(|time| *time <= final_at).unwrap_or(0) as u64;
                let block = block(&params[0]).unwrap_or(FIRST_BLOCK + last_final);
                let time = self.time(block).map(|time| time.ms() / 1_000);
                Ok(time
                    .map_or(Value::Null, |s| json!({ "number": hex(block), "timestamp": format!("{s:#x}") })))
            }
            "eth_call" if self.faults.no_old_state => Err((-32_000, "missing trie node")),
            "eth_call" => {
                let token = token(&params[0]["to"]).ok_or((-32_000, "execution reverted"))?;
                let block = block(&params[1]).unwrap_or(0);
                let units = match params[0]["data"].as_str().and_then(|data| data.strip_prefix("0x70a08231"))
                {
                    // `balanceOf`, with the account behind it.
                    Some(account) if account.trim_start_matches('0') == treasury(token) => self.held(block),
                    Some(_) => 0,
                    None => self.supply(token.name, block),
                };
                Ok(json!(format!("0x{units:064x}")))
            }
            "eth_getLogs" => {
                let filter = &params[0];
                let (from, to) = (block(&filter["fromBlock"]), block(&filter["toBlock"]));
                let (Some(from), Some(to)) = (from, to) else { return Err((-32_602, "invalid params")) };
                if self.faults.most_blocks.is_some_and(|most| to - from >= most) {
                    return Err((-32_005, "too many blocks in the range"));
                }
                let token = token(&filter["address"]).ok_or((-32_602, "invalid params"))?;
                let there = self.events.iter().enumerate().filter(|(n, event)| {
                    event.token == token.name
                        && (from..=to).contains(&event.block)
                        && self.faults.leaves_out != Some(*n)
                });
                Ok(there.map(|(_, event)| self.log(token, event)).collect())
            }
            _ => Err((-32_601, "the method does not exist")),
        }
    }

    fn log(&self, token: &Token, event: &TrueEvent) -> Value {
        let is_it = |kind: &&Event| kind.signature.starts_with(&format!("{}(", event.name));
        let Some(kind) = token.events.iter().find(is_it) else { return Value::Null };
        let word = |text: &str| format!("{text:0>64}");
        let account = word(event.account.as_deref().unwrap_or_default().trim_start_matches("0x"));
        let (mut topics, mut data) = (vec![kind.topic()], vec![word(""); 1]);
        match kind.account {
            // The topics before it name others.
            Some(Field::Topic(n)) => {
                topics.resize(n, format!("0x{}", word("1")));
                topics.push(format!("0x{account}"));
            }
            Some(Field::Data(_)) => data = vec![account, word("")],
            None => {}
        }
        if let Field::Data(n) = kind.amount {
            data[n] = format!("{:064x}", event.amount.unsigned_abs());
        }
        let of_another = tokens().iter().find(|other| self.faults.wrong_contract && *other != token);
        let mut log = json!({
            "address": of_another.unwrap_or(token).contract,
            "topics": topics,
            "data": format!("0x{}", data.concat()),
            "blockNumber": hex(event.block),
            "logIndex": hex(event.log_index),
            "transactionHash": event.tx_hash,
            "removed": false,
        });
        if let Some(time) = self.time(event.block).filter(|_| !self.faults.logs_without_time) {
            log["blockTimestamp"] = json!(format!("{:#x}", time.ms() / 1_000));
        }
        log
    }
}

fn treasury(token: &Token) -> &'static str {
    token.treasury.unwrap_or("none").trim_start_matches("0x")
}

fn hex(n: u64) -> String {
    format!("{n:#x}")
}

impl Http for SimNode {
    fn get(&mut self, body: &str) -> Result<HttpResponse, String> {
        self.requests += 1;
        let request: Value = serde_json::from_str(body).map_err(|e| e.to_string())?;
        let answer = match self.answer(request["method"].as_str().unwrap_or_default(), &request["params"]) {
            Ok(result) => json!({ "jsonrpc": "2.0", "id": 1, "result": result }),
            Err((code, why)) => {
                json!({ "jsonrpc": "2.0", "id": 1, "error": { "code": code, "message": why } })
            }
        };
        Ok(HttpResponse { status: 200, body: answer.to_string().into_bytes(), ..Default::default() })
    }
}

/// The rates of a central bank, one line per currency and working day.
pub struct SimBank {
    pub rates: Vec<(UtcDay, &'static str, String)>,
}

impl SimBank {
    /// Two weeks of rates until `last`.
    pub fn new(seed: u64, last: UtcDay) -> Self {
        let mut rng = Rng::new(seed);
        let mut rates = Vec::new();
        for (currency, start) in [("USD", 10_800), ("KRW", 15_200_000), ("JPY", 1_710_000)] {
            let mut rate = start;
            for day in (last.0 - 13..=last.0).map(UtcDay).filter(|day| !day.is_weekend()) {
                rate += rng.between(-rate / 200, rate / 200);
                rates.push((day, currency, format!("{}.{:04}", rate / 10_000, rate % 10_000)));
            }
        }
        SimBank { rates }
    }
}

impl Http for SimBank {
    fn get(&mut self, _path: &str) -> Result<HttpResponse, String> {
        let mut days: Vec<UtcDay> = self.rates.iter().map(|(day, ..)| *day).collect();
        days.sort();
        days.dedup();
        let mut xml = String::from("<?xml version=\"1.0\" encoding=\"UTF-8\"?><gesmes:Envelope><Cube>");
        // The newest day comes first, as in the real file.
        for day in days.into_iter().rev() {
            let _ = write!(xml, "<Cube time=\"{day}\">");
            for (_, currency, rate) in self.rates.iter().filter(|(of, ..)| *of == day) {
                let _ = write!(xml, "<Cube currency=\"{currency}\" rate=\"{rate}\"/>");
            }
            xml += "</Cube>";
        }
        xml += "</Cube></gesmes:Envelope>";
        Ok(HttpResponse { status: 200, body: xml.into_bytes(), ..Default::default() })
    }
}
