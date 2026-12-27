use serde_json::{json, Value};
use std::io::{self, BufRead, Write};
use std::time::Duration;

const VERSION: &str = "2025-11-25";
const MODEL: &str = "Qwen4-35B-A3B-Single";

fn tools() -> Value {
    json!([
      {"name":"qwen_health","description":"Read the local inference gateway health.","inputSchema":{"type":"object","properties":{},"additionalProperties":false}},
      {"name":"qwen_models","description":"List local model IDs.","inputSchema":{"type":"object","properties":{},"additionalProperties":false}},
      {"name":"qwen_chat","description":"Ask the local Qwen model for text without executing external tools.","inputSchema":{"type":"object","properties":{"prompt":{"type":"string","minLength":1,"maxLength":1048576},"max_tokens":{"type":"integer","minimum":1,"maximum":4096,"default":512}},"required":["prompt"],"additionalProperties":false}}
    ])
}

fn rpc(id: &Value, result: Value) -> Value {
    json!({"jsonrpc":"2.0","id":id,"result":result})
}
fn error(id: &Value, code: i32, message: &str) -> Value {
    json!({"jsonrpc":"2.0","id":id,"error":{"code":code,"message":message}})
}
fn output(text: String, failed: bool) -> Value {
    json!({"content":[{"type":"text","text":text}],"isError":failed})
}

async fn request(client: &reqwest::Client, base: &str, path: &str, body: Option<Value>) -> Result<Value, String> {
    let url = format!("{base}{path}");
    let req = match body { Some(b) => client.post(url).json(&b), None => client.get(url) };
    let mut response = req.send().await.map_err(|_| "Local gateway unavailable or timed out".to_owned())?;
    if !response.status().is_success() {
        return Err(format!("Local gateway HTTP {}", response.status().as_u16()));
    }
    let mut data = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|_| "Gateway response interrupted".to_owned())? {
        if data.len() + chunk.len() > 8 * 1024 * 1024 { return Err("Gateway response exceeds limit".into()); }
        data.extend_from_slice(&chunk);
    }
    serde_json::from_slice(&data).map_err(|_| "Invalid gateway response".to_owned())
}

async fn call(client: &reqwest::Client, base: &str, params: &Value) -> Result<Value, String> {
    let empty = json!({});
    let args = params.get("arguments").unwrap_or(&empty);
    let args = args.as_object().ok_or("Tool arguments must be an object")?;
    match params["name"].as_str() {
        Some("qwen_health") | Some("qwen_models") if args.is_empty() => {
            let path = if params["name"] == "qwen_health" { "/health" } else { "/v1/models" };
            Ok(output(request(client, base, path, None).await?.to_string(), false))
        }
        Some("qwen_chat") => {
            if args.keys().any(|k| k != "prompt" && k != "max_tokens") { return Err("Unexpected tool argument".into()); }
            let prompt = args.get("prompt").and_then(Value::as_str).filter(|s| !s.is_empty() && s.len() <= 1048576).ok_or("Invalid prompt")?;
            let max = match args.get("max_tokens") {
                None => 512, Some(v) => v.as_u64().filter(|n| (1..=4096).contains(n)).ok_or("Invalid max_tokens")?
            };
            let body = json!({"model":MODEL,"messages":[{"role":"user","content":prompt}],"max_tokens":max,"temperature":0,"stream":false});
            let data = request(client, base, "/v1/chat/completions", Some(body)).await?;
            let choice = &data["choices"][0];
            let content = choice["message"]["content"].as_str().ok_or("Model response has no text")?;
            if !matches!(choice["finish_reason"].as_str(), Some("stop"|"length")) { return Err("Model response did not finish normally".into()); }
            Ok(output(json!({"text":content,"finish_reason":choice["finish_reason"],"usage":data["usage"]}).to_string(), false))
        }
        _ => Err("Unknown tool or invalid arguments".into())
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let port: u16 = match args.as_slice() { [] => 8090, [flag, port] if flag == "--port" => port.parse()?, _ => return Err("Usage: qwen-mcp [--port PORT]".into()) };
    if port < 1024 { return Err("Invalid gateway port".into()); }
    let base = format!("http://127.0.0.1:{port}");
    let client = reqwest::Client::builder().no_proxy().redirect(reqwest::redirect::Policy::none())
        .connect_timeout(Duration::from_secs(5)).timeout(Duration::from_secs(300)).build()?;
    let mut initialized = false;
    let mut ready = false;
    let stdout = io::stdout();
    for line in io::stdin().lock().lines() {
        let line = line?;
        if line.trim().is_empty() { continue; }
        let msg = serde_json::from_str::<Value>(&line);
        let response = match msg {
            Err(_) => error(&Value::Null, -32700, "Parse error"),
            Ok(v) => {
                let id = v.get("id").unwrap_or(&Value::Null);
                let method = v["method"].as_str().unwrap_or("");
                if v["jsonrpc"] != "2.0" || !v.is_object() || method.is_empty() {
                    error(id, -32600, "Invalid request")
                } else if v.get("id").is_none() {
                    if method == "notifications/initialized" && initialized { ready = true; }
                    continue;
                } else {
                    match method {
                        "initialize" if !initialized => {
                            let offered = v["params"]["protocolVersion"].as_str().unwrap_or("");
                            if offered.is_empty() { error(id, -32602, "Missing protocolVersion") }
                            else {
                                let version = match offered { "2024-11-05" | "2025-03-26" | "2025-06-18" | VERSION => offered, _ => VERSION };
                                initialized = true;
                                rpc(id, json!({"protocolVersion":version,"capabilities":{"tools":{}},"serverInfo":{"name":"qwen-native-runtime","version":"0.1.0"}}))
                            }
                        }
                        "ping" => rpc(id, json!({})),
                        _ if !ready => error(id, -32000, "Server not initialized"),
                        "tools/list" => rpc(id, json!({"tools":tools()})),
                        "tools/call" => rpc(id, match call(&client, &base, &v["params"]).await { Ok(r) => r, Err(e) => output(e, true) }),
                        _ => error(id, -32601, "Method not found")
                    }
                }
            }
        };
        let mut out = stdout.lock();
        writeln!(out, "{}", response)?;
        out.flush()?;
    }
    Ok(())
}
