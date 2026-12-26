//! Explicit Agent Flow-only reasoning profile; the ordinary API remains xhigh.
use serde_json::{json, Value};

pub(crate) const PATH: &str = "/qwen/agent-flow/chat/completions";
pub(crate) const CAPABILITIES: &str = "/qwen/agent-flow/capabilities";
pub(crate) const MODEL: &str = "Qwen4-35B-A3B-Single";

/// Validate before GPU admission. No arbitrary model, hidden engine controls,
/// automatic skills, checkpoint/multi-agent execution, or conflicting effort.
pub(crate) fn admit(body: &Value) -> Result<&'static str, &'static str> {
    let object = body.as_object().ok_or("Agent Flow requires an object")?;
    const KEYS: &[&str] = &[
        "model", "messages", "tools", "tool_choice", "parallel_tool_calls",
        "temperature", "seed", "stream", "max_tokens", "reasoning_effort",
        "response_format",
    ];
    if object.keys().any(|key| !KEYS.contains(&key.as_str()))
        || body["model"] != MODEL
        || body["stream"] != false
        || body["parallel_tool_calls"] != false
        || !body["messages"].as_array().is_some_and(|v| !v.is_empty())
        || !body["max_tokens"].as_u64().is_some_and(|v| v > 0)
    {
        return Err("Invalid Agent Flow request scope");
    }
    // Reuse the existing bounded native JSON validator. Admission verifies
    // the contract before taking the GPU lease; native inference validates
    // the returned value independently. Shape does not prove correctness.
    if let Some(format) = object.get("response_format") {
        if serde_json::to_vec(format).map_or(true, |v| v.len() > 64 * 1024)
            || crate::native_contract::Mode::prepare(crate::native_wire::Dialect::Chat, body).is_err()
        {
            return Err("Invalid Agent Flow structured output contract");
        }
    }
    match body["reasoning_effort"].as_str() {
        Some("xhigh") => Ok("xhigh"),
        Some("high") => Ok("high"),
        Some("medium") => Ok("medium"),
        Some("low") => Ok("low"),
        _ => Err("Agent Flow effort must be xhigh, high, medium, or low"),
    }
}

pub(crate) fn apply(mut body: Value, effort: &'static str) -> Value {
    body["reasoning_budget_tokens"] = json!(0);
    body["reasoning_effort"] = json!(effort);
    body["reasoning"] = json!({"effort":effort});
    body["chat_template_kwargs"] =
        json!({"enable_thinking":true,"reasoning_effort":effort});
    body
}

pub(crate) fn capabilities() -> Value {
    json!({"schema":"qwen-agent-flow-effort/v1","endpoint":PATH,"model":MODEL,
        "efforts":["xhigh","high","medium","low"],"ordinary_api_effort":"xhigh",
        "stream":false,"shared_gpu_admission":true,
        "structured_output":"prompt_and_validate"})
}

#[cfg(test)]
mod tests {
    use super::*;
    fn body(effort:&str)->Value {
        json!({"model":MODEL,"messages":[{"role":"user","content":"task"}],
            "stream":false,"parallel_tool_calls":false,"max_tokens":128,
            "reasoning_effort":effort})
    }
    #[test]
    fn applies_exact_native_effort_and_keeps_budget() {
        for effort in ["xhigh","high","medium","low"] {
            let v=body(effort);
            let result=apply(v.clone(),admit(&v).unwrap());
            assert_eq!(result["model"],MODEL);
            assert_eq!(result["reasoning_effort"],effort);
            assert_eq!(result["reasoning"]["effort"],effort);
            assert_eq!(result["chat_template_kwargs"]["reasoning_effort"],effort);
            assert_eq!(result["max_tokens"],128);
        }
    }
    #[test]
    fn fails_closed_on_scope_conflicts() {
        for (key,value) in [
            ("model",json!("external-model")),("reasoning_effort",json!("unsupported")),
            ("reasoning_effort",json!("off")),("max_tokens",json!(0)),
            ("stream",json!(true)),("parallel_tool_calls",json!(true)),
            ("chat_template_kwargs",json!({"reasoning_effort":"xhigh"})),
            ("_qwen_cache",json!({})),("qwen_inputs",json!([])),
            ("continue_final_message",json!(true)),
        ] {
            let mut v=body("low");v[key]=value;
            assert!(admit(&v).is_err(),"{key}");
        }
    }
    #[test]
    fn structured_output_is_explicit_and_bounded() {
        let mut v=body("medium");
        let format=json!({"type":"json_schema","json_schema":{"name":"answer","strict":true,
            "schema":{"type":"integer"}}});
        v["response_format"]=format.clone();
        assert_eq!(admit(&v),Ok("medium"));
        assert_eq!(apply(v.clone(),"medium")["response_format"],format);
        for format in [
            json!({"type":"unknown"}),
            json!({"type":"json_schema","json_schema":{"schema":{"$ref":"https://invalid.example/schema"}}}),
            json!({"type":"json_schema","json_schema":{"schema":{"type":"bad"}}}),
            json!({"type":"text","unused":"x".repeat(65536)}),
        ] {
            v["response_format"]=format;
            assert!(admit(&v).is_err());
        }
    }
}
