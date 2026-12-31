//! How much of a stablecoin was issued and redeemed on Ethereum, from the event logs of its contract.
//!
//! The requests are those of the [JSON-RPC interface](https://ethereum.org/en/developers/docs/apis/json-rpc/) that
//! every Ethereum node has. All go to the same address, so the text of a request is its whole body.
//!
//! A day is made only once its last block is final, so no block of it can be replaced any more. A node that leaves out
//! an event does not go unnoticed: the events of the day have to add up to the change of the total supply, which the
//! contract itself keeps.

use crate::{Answer, Answers, Plan, Source};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use sha3::{Digest, Keccak256};
use std::collections::{BTreeMap, BTreeSet};
use tp_schema::table::TOKEN_SUPPLY;
use tp_schema::{Fixed, TsNs, UtcDay, time};
use tp_store::{Cell, Check, SourceId, SourceRows};

/// Amounts have as many decimals as both tokens.
type Amount = Fixed<6>;

/// Many nodes answer for at most this many blocks at once. If one allows fewer, the range is halved.
const BLOCKS_PER_REQUEST: u64 = 1_000;
/// Blocks are at least this far apart, so a guess from an earlier block never goes too far.
const BLOCK_NS: i64 = 12 * time::NS_PER_S;
/// The first four bytes of the hash of `totalSupply()`.
const TOTAL_SUPPLY: &str = "0x18160ddd";
/// The same of `balanceOf(address)`.
const BALANCE_OF: &str = "0x70a08231";

/// A stablecoin and its contract.
#[derive(Debug, PartialEq, Eq)]
pub struct Token {
    pub name: &'static str,
    pub contract: &'static str,
    /// The account in which the issuer keeps tokens that nobody has bought yet, if it has one. They are a part of
    /// the total supply.
    pub treasury: Option<&'static str>,
    pub(crate) events: &'static [Event],
}

/// An event that changes the total supply.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Event {
    /// Its hash is the first topic of a log.
    pub signature: &'static str,
    pub adds: bool,
    /// Who received the tokens, or whose tokens are gone. The issuer itself is not named.
    pub account: Option<Field>,
    pub amount: Field,
}

/// Where a value is in a log. Both have 32 bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Field {
    Topic(usize),
    Data(usize),
}

use Field::{Data, Topic};

const TOKENS: &[Token] = &[
    Token {
        name: "USDT",
        contract: "0xdac17f958d2ee523a2206206994597c13d831ec7",
        treasury: Some("0x5754284f345afc66a98fbb0a0afe71e0f007b949"),
        events: &[
            Event { signature: "Issue(uint256)", adds: true, account: None, amount: Data(0) },
            Event { signature: "Redeem(uint256)", adds: false, account: None, amount: Data(0) },
            // The tokens of a blocked account.
            Event {
                signature: "DestroyedBlackFunds(address,uint256)",
                adds: false,
                account: Some(Data(0)),
                amount: Data(1),
            },
        ],
    },
    Token {
        name: "USDC",
        contract: "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48",
        treasury: None,
        events: &[
            Event {
                signature: "Mint(address,address,uint256)",
                adds: true,
                account: Some(Topic(2)),
                amount: Data(0),
            },
            Event {
                signature: "Burn(address,uint256)",
                adds: false,
                account: Some(Topic(1)),
                amount: Data(0),
            },
        ],
    },
];

/// The tokens that are known.
pub fn tokens() -> &'static [Token] {
    TOKENS
}

impl Event {
    fn name(&self) -> &'static str {
        self.signature.split('(').next().unwrap_or(self.signature)
    }

    pub(crate) fn topic(&self) -> String {
        let hash = Keccak256::digest(self.signature);
        hash.iter().fold(String::from("0x"), |hex, byte| hex + &format!("{byte:02x}"))
    }
}

pub struct TokenSupply {
    id: SourceId,
    token: &'static Token,
}

impl TokenSupply {
    /// `None` if the token is not known.
    pub fn new(token: &str) -> Option<Self> {
        let token = TOKENS.iter().find(|t| t.name == token)?;
        let id = SourceId { table: &TOKEN_SUPPLY, source: "ethereum".into(), item: token.name.into() };
        Some(TokenSupply { id, token })
    }

    fn logs(&self, from: u64, to: u64) -> String {
        let topics: Vec<String> = self.token.events.iter().map(Event::topic).collect();
        let (from, to) = (hex(from), hex(to));
        let filter =
            json!({ "address": self.token.contract, "fromBlock": from, "toBlock": to, "topics": [topics] });
        call("eth_getLogs", json!([filter]))
    }

    fn supply(&self, block: u64) -> String {
        self.read(TOTAL_SUPPLY, block)
    }

    fn held(&self, block: u64) -> Option<String> {
        let account = self.token.treasury?.trim_start_matches("0x");
        Some(self.read(&format!("{BALANCE_OF}{account:0>64}"), block))
    }

    /// What the contract answers after this block.
    fn read(&self, data: &str, block: u64) -> String {
        call("eth_call", json!([{ "to": self.token.contract, "data": data }, hex(block)]))
    }

    /// The events of these blocks, or the requests that are still needed.
    fn events(
        &self,
        first: u64,
        last: u64,
        answers: &Answers,
    ) -> Result<Result<Vec<Found>, Vec<String>>, String> {
        let starts = (first..=last).step_by(BLOCKS_PER_REQUEST as usize);
        let mut open: Vec<_> = starts.map(|from| (from, last.min(from + BLOCKS_PER_REQUEST - 1))).collect();
        open.reverse();
        let (mut found, mut missing, mut halved) = (Vec::new(), Vec::new(), false);
        while let Some((from, to)) = open.pop() {
            let request = self.logs(from, to);
            let Some(answer) = answers.get(&request) else {
                missing.push(request);
                // One after the other, so that a node that refuses everything is not asked for every block.
                if halved {
                    break;
                }
                continue;
            };
            match result::<Vec<Log>>(answer) {
                Ok(logs) => {
                    for log in logs {
                        let event = self.decode(&log, answer.ts_recv, from..=to);
                        found.push(event.map_err(|why| format!("log {:?}: {why}", log.transaction_hash))?);
                    }
                }
                Err(why) if from == to => return Err(format!("block {from}: {why}")),
                Err(_) => {
                    let middle = from + (to - from) / 2;
                    open.extend([(middle + 1, to), (from, middle)]);
                    halved = true;
                }
            }
        }
        Ok(if missing.is_empty() { Ok(found) } else { Err(missing) })
    }

    fn decode(
        &self,
        log: &Log,
        ts_recv: TsNs,
        blocks: std::ops::RangeInclusive<u64>,
    ) -> Result<Found, String> {
        let block = number(&log.block_number)?;
        if log.removed || !log.address.eq_ignore_ascii_case(self.token.contract) || !blocks.contains(&block) {
            return Err("not what was asked for".into());
        }
        let topic = log.topics.first().ok_or("no topics")?;
        let event = self.token.events.iter().find(|e| e.topic() == *topic).ok_or("an unknown event")?;
        let field = |field: Field| match field {
            Topic(n) => log.topics.get(n).and_then(|text| text.strip_prefix("0x")),
            Data(n) => log.data.strip_prefix("0x").and_then(|text| text.get(64 * n..64 * (n + 1))),
        };
        let amount = amount(field(event.amount).ok_or("no amount")?)?;
        let account = event.account.map(|account| {
            let word = field(account).filter(|word| word.len() == 64).ok_or("no account")?;
            Ok::<_, String>(format!("0x{}", word[24..].to_lowercase()))
        });
        Ok(Found {
            event: event.name(),
            amount: if event.adds { amount } else { Fixed(-amount.0) },
            account: account.transpose()?,
            block,
            log_index: number(&log.log_index)?,
            tx_hash: log.transaction_hash.clone(),
            time: log.block_timestamp.as_deref().map(seconds).transpose()?,
            ts_recv,
        })
    }
}

impl Source for TokenSupply {
    fn id(&self) -> &SourceId {
        &self.id
    }

    fn plan(&self, day: UtcDay, answers: &Answers) -> Result<Plan, String> {
        let last_final = call("eth_getBlockByNumber", json!(["finalized", false]));
        let Some(answer) = answers.get(&last_final) else { return Ok(Plan::Ask(vec![last_final])) };
        let (_, final_until) = result::<Header>(answer)?.read()?;
        if final_until < day.end() {
            return Ok(Plan::NotYet(format!("blocks are final only until {final_until}")));
        }

        let headers = headers(answers);
        let bounds = [day.start(), day.end()].map(|ts| first_block_at(ts, &headers));
        let [Ok(first), Ok(end)] = bounds else {
            let asks: BTreeSet<String> = bounds.into_iter().filter_map(|b| b.err()).map(header).collect();
            return Ok(Plan::Ask(asks.into_iter().collect()));
        };
        // These two blocks tell where the day starts.
        [first.saturating_sub(1), end - 1].iter().for_each(|block| _ = answers.get(&header(*block)));

        let ends = [first.saturating_sub(1), end - 1];
        let (supplies, held) = (ends.map(|block| self.supply(block)), self.held(end - 1));
        let amounts = supplies.iter().chain(&held);
        let mut asks: Vec<_> = amounts.filter(|r| answers.get(r).is_none()).cloned().collect();
        let mut events = match self.events(first, end - 1, answers)? {
            Ok(events) => events,
            Err(missing) => {
                asks.extend(missing);
                Vec::new()
            }
        };
        if !asks.is_empty() {
            return Ok(Plan::Ask(asks));
        }
        // Older nodes leave the time out of a log.
        let mut without_time = BTreeSet::new();
        for event in events.iter_mut().filter(|e| e.time.is_none()) {
            event.time = headers.get(&event.block).copied();
            if event.time.is_none() {
                without_time.insert(event.block);
            }
        }
        if !without_time.is_empty() {
            return Ok(Plan::Ask(without_time.into_iter().map(header).collect()));
        }
        events.sort_by_key(|event| (event.block, event.log_index));
        if events.windows(2).any(|w| (w[0].block, w[0].log_index) == (w[1].block, w[1].log_index)) {
            return Err("the same event twice".into());
        }
        let read = |request: &String| answers.get(request).and_then(|answer| units(answer).ok());
        let held = held.as_ref().and_then(read);
        Ok(Plan::Done(self.rows((first, end - 1), &events, supplies.each_ref().map(read), held)))
    }
}

impl TokenSupply {
    fn rows(
        &self,
        (first, last): (u64, u64),
        events: &[Found],
        supplies: [Option<Amount>; 2],
        held: Option<Amount>,
    ) -> SourceRows {
        let sum = |adds: bool| events.iter().filter(|e| (e.amount.0 > 0) == adds).map(|e| e.amount.0).sum();
        let (added, removed): (i64, i64) = (sum(true), sum(false));
        let show = |units: i64| Amount::to_string(&Fixed(units));
        let mut facts = BTreeMap::from([
            ("first_block".to_string(), first.to_string()),
            ("last_block".into(), last.to_string()),
            ("added".into(), show(added)),
            ("removed".into(), show(-removed)),
        ]);
        facts.extend(held.map(|held| ("issuer_holds".into(), held.to_string())));
        let check = match supplies {
            [Some(before), Some(after)] => {
                facts.insert("supply_before".into(), before.to_string());
                facts.insert("supply_after".into(), after.to_string());
                let off = after.0 - before.0 - added - removed;
                if off == 0 {
                    Check::Passed("the events add up to the change of the total supply".into())
                } else {
                    Check::Failed(format!(
                        "the total supply changed by {} more than the events say",
                        show(off)
                    ))
                }
            }
            _ => Check::NotPossible("the node does not know the total supply of that day any more".into()),
        };
        let row = |event: &Found| {
            vec![
                Cell::Int(event.time.unwrap_or_default().0),
                Cell::Int(event.ts_recv.0),
                Cell::Text(self.token.name.into()),
                Cell::Text(event.event.into()),
                Cell::Int(event.amount.0),
                event.account.clone().map_or(Cell::Null, Cell::Text),
                Cell::Int(event.block as i64),
                Cell::Int(event.log_index as i64),
                Cell::Text(event.tx_hash.clone()),
            ]
        };
        SourceRows { rows: events.iter().map(row).collect(), check, facts }
    }
}

struct Found {
    event: &'static str,
    /// Negative if the supply became less.
    amount: Amount,
    account: Option<String>,
    block: u64,
    log_index: u64,
    tx_hash: String,
    time: Option<TsNs>,
    ts_recv: TsNs,
}

fn call(method: &str, params: Value) -> String {
    json!({ "jsonrpc": "2.0", "id": 1, "method": method, "params": params }).to_string()
}

fn header(block: u64) -> String {
    call("eth_getBlockByNumber", json!([hex(block), false]))
}

/// The number and time of every block that an answer has told.
fn headers(answers: &Answers) -> BTreeMap<u64, TsNs> {
    let of_blocks = answers.iter().filter(|(request, _)| request.contains("eth_getBlockByNumber"));
    of_blocks.filter_map(|(_, answer)| result::<Header>(answer).ok()?.read().ok()).collect()
}

/// The first block at or after `ts`, or the block whose time is needed next. It is known once the block before it is
/// earlier than `ts`. The time between blocks only decides how many requests that takes, usually three or four.
fn first_block_at(ts: TsNs, headers: &BTreeMap<u64, TsNs>) -> Result<u64, u64> {
    let before = headers.iter().rfind(|(_, time)| **time < ts);
    let after = headers.iter().find(|(_, time)| **time >= ts);
    match (before, after) {
        (Some((before, _)), Some((after, _))) if before + 1 == *after => Ok(*after),
        (None, Some((0, _))) => Ok(0),
        (Some((before, time)), after) => {
            let guess = before + ((ts.since(*time) + BLOCK_NS - 1) / BLOCK_NS).max(1) as u64;
            Err(after.map_or(guess, |(after, _)| guess.min(after - 1)))
        }
        (None, Some((after, time))) => Err(after.saturating_sub((time.since(ts) / BLOCK_NS).max(1) as u64)),
        // Not without the last final block.
        (None, None) => Err(0),
    }
}

#[derive(Deserialize)]
struct Header {
    number: String,
    timestamp: String,
}

impl Header {
    fn read(&self) -> Result<(u64, TsNs), String> {
        Ok((number(&self.number)?, seconds(&self.timestamp)?))
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Log {
    address: String,
    topics: Vec<String>,
    data: String,
    block_number: String,
    log_index: String,
    transaction_hash: String,
    #[serde(default)]
    removed: bool,
    block_timestamp: Option<String>,
}

/// The `result` of an answer. A node says in the body that something went wrong, with status 200.
fn result<T: DeserializeOwned>(answer: &Answer) -> Result<T, String> {
    #[derive(Deserialize)]
    struct Reply<T> {
        result: Option<T>,
        error: Option<Problem>,
    }
    #[derive(Deserialize)]
    struct Problem {
        code: i64,
        message: String,
    }
    let body = answer.body.as_ref().map_err(Clone::clone)?;
    match serde_json::from_slice::<Reply<T>>(body).map_err(|e| format!("cannot read the answer: {e}"))? {
        Reply { error: Some(problem), .. } => Err(format!("{} ({})", problem.message, problem.code)),
        Reply { result: Some(result), .. } => Ok(result),
        _ => Err("the node has no result".into()),
    }
}

/// The one number that a contract has answered.
fn units(answer: &Answer) -> Result<Amount, String> {
    let word: String = result(answer)?;
    amount(word.strip_prefix("0x").unwrap_or(&word))
}

fn hex(n: u64) -> String {
    format!("{n:#x}")
}

fn number(text: &str) -> Result<u64, String> {
    let digits = text.strip_prefix("0x").ok_or_else(|| format!("'{text}' is not a hex number"))?;
    u64::from_str_radix(digits, 16).map_err(|_| format!("'{text}' is not a hex number"))
}

fn seconds(text: &str) -> Result<TsNs, String> {
    i64::try_from(number(text)?).map(TsNs::from_s).map_err(|_| format!("'{text}' is not a time"))
}

/// 32 bytes as an amount. More than fits into 63 bits is an error, never cut off.
fn amount(word: &str) -> Result<Amount, String> {
    let wrong = || format!("'{word}' is not an amount");
    let (high, low) = word.split_at_checked(48).filter(|_| word.len() == 64).ok_or_else(wrong)?;
    if high.bytes().any(|b| b != b'0') {
        return Err(wrong());
    }
    let units = u64::from_str_radix(low, 16).map_err(|_| wrong())?;
    i64::try_from(units).map(Fixed).map_err(|_| wrong())
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    /// Published hashes, see the contracts on any block explorer.
    #[test]
    fn events_have_the_known_topics() {
        let topics =
            |token: &Token| token.events.iter().map(|e| e.topic()[..10].to_string()).collect::<Vec<_>>();
        assert_eq!(topics(&TOKENS[0]), ["0xcb8241ad", "0x702d5967", "0x61e6e66b"]);
        assert_eq!(topics(&TOKENS[1]), ["0xab8530f8", "0xcc16f5db"]);
        assert_eq!(&format!("{:x}", Keccak256::digest("totalSupply()"))[..8], &TOTAL_SUPPLY[2..]);
    }

    #[test]
    fn amounts_are_exact_or_an_error() {
        let word = |units: &str| amount(&format!("{units:0>64}"));
        assert_eq!(word("bebc200"), Ok(Fixed(200_000_000)));
        assert_eq!(word("7fffffffffffffff"), Ok(Fixed(i64::MAX)));
        assert!(word("8000000000000000").is_err() && word("10000000000000000").is_err());
        assert!(amount("bebc200").is_err() && word("xyz").is_err());
    }

    /// Finds the first block of a day the way `plan` does, and counts the requests.
    fn search(ts: TsNs, time_of: impl Fn(u64) -> TsNs, last: u64) -> (u64, usize) {
        let mut headers = BTreeMap::from([(last, time_of(last))]);
        loop {
            match first_block_at(ts, &headers) {
                Ok(block) => return (block, headers.len() - 1),
                Err(block) => assert!(headers.insert(block, time_of(block)).is_none(), "asked twice"),
            }
        }
    }

    #[test]
    fn the_first_block_is_found_whatever_the_distance_between_blocks() {
        // Every 200th block is missing, as on the real chain.
        let missed = |block: u64| TsNs::from_s((12 * (block + block / 200)) as i64);
        for ts in [0, 1, 12, 2_388, 2_400, 86_400, 600_000].map(TsNs::from_s) {
            let (block, asked) = search(ts, missed, 100_000);
            assert!(missed(block) >= ts && (block == 0 || missed(block - 1) < ts), "{ts}");
            assert!(asked <= 6, "{asked} requests for {ts}");
        }
        // Half the distance takes more requests, but the result is the same.
        let (block, asked) = search(TsNs::from_s(86_400), |block| TsNs::from_s(6 * block as i64), 100_000);
        assert_eq!(block, 14_400);
        assert!(asked < 40, "{asked}");
    }
}
