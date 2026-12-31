use crate::ports::{Http, HttpResponse};
use std::time::Duration;

const TIMEOUT: Duration = Duration::from_secs(10);

/// Makes real REST requests to one exchange, such as `https://fapi.binance.com`.
pub struct HttpClient {
    base: String,
    agent: ureq::Agent,
}

impl HttpClient {
    pub fn new(base: impl Into<String>) -> Self {
        let config = ureq::Agent::config_builder()
            .timeout_global(Some(TIMEOUT))
            // The status code decides what the request budget does next.
            .http_status_as_error(false)
            .build();
        HttpClient { base: base.into(), agent: config.into() }
    }
}

/// Sends text to one address. Errors do not name the address, because it often has a key in it.
pub struct PostClient {
    url: String,
    agent: ureq::Agent,
}

impl PostClient {
    pub fn new(url: impl Into<String>) -> Self {
        PostClient { url: url.into(), agent: HttpClient::new("").agent }
    }

    /// `kind` is the content type, such as `application/json`.
    pub fn post(&self, kind: &str, body: &str) -> Result<HttpResponse, String> {
        let request = self.agent.post(&self.url).header("content-type", kind);
        read(request.send(body).map_err(|e| e.to_string().replace(&self.url, "the address"))?)
    }
}

/// Makes requests to a JSON-RPC server, such as a blockchain node. All of them go to one address, so the text of a
/// request is its body.
pub struct JsonRpcClient(PostClient);

impl JsonRpcClient {
    pub fn new(url: impl Into<String>) -> Self {
        JsonRpcClient(PostClient::new(url))
    }
}

impl Http for JsonRpcClient {
    fn get(&mut self, body: &str) -> Result<HttpResponse, String> {
        let mut answer = self.0.post("application/json", body)?;
        // A node refuses what is not part of the plan with 403. At an exchange, that means too many requests.
        if answer.status == 403 {
            answer.status = 400;
        }
        Ok(answer)
    }
}

impl Http for HttpClient {
    fn get(&mut self, path: &str) -> Result<HttpResponse, String> {
        read(self.agent.get(format!("{}{path}", self.base)).call().map_err(|e| e.to_string())?)
    }
}

fn read(mut answer: ureq::http::Response<ureq::Body>) -> Result<HttpResponse, String> {
    let number = |name| answer.headers().get(name)?.to_str().ok()?.parse().ok();
    let (used_weight, retry_after_s) = (number("x-mbx-used-weight-1m"), number("retry-after"));
    let status = answer.status().as_u16();
    let body = answer.body_mut().read_to_vec().map_err(|e| e.to_string())?;
    Ok(HttpResponse { status, used_weight, retry_after_s, body })
}
