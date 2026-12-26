//! Per-request generation budget. Difficulty is explicitly supplied by the
//! caller; this gateway never infers complexity or changes reasoning effort.
use serde::Deserialize;
use serde_json::{json, Value};

pub(crate) const PATH: &str = "/qwen/token-budget";
pub(crate) const SINGLE: &str = "Qwen4-35B-A3B-Single";
// Half the original experimental allocation. D4 retains the full routine
// 8K ceiling because earlier actual code tasks exceeded 4K.
pub(crate) const BASE: u32 = 1024;
pub(crate) const MAX: u32 = 32768;
const MULTIPLIERS: [u32; 5] = [1, 2, 2, 4, 8];
const LABELS: [&str; 5] = ["D0", "D1", "D2", "D3", "D4"];

#[derive(Debug, Clone, Copy, Deserialize)]
enum Difficulty {
    D0,
    D1,
    D2,
    D3,
    D4,
}

#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Tier {
    Initial,
    Expanded,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case", deny_unknown_fields)]
enum Selection {
    Difficulty { difficulty: Difficulty, tier: Tier },
    Manual { max_tokens: u32 },
}

fn limit(value: u32) -> Result<u32, &'static str> {
    if (1..=MAX).contains(&value) {
        Ok(value)
    } else {
        Err("Output budget must be between 1 and 32768 tokens")
    }
}

fn profile(difficulty: Difficulty, tier: Tier) -> u32 {
    let initial = BASE * MULTIPLIERS[difficulty as usize];
    match tier {
        Tier::Initial => initial,
        Tier::Expanded => initial * 2,
    }
}

pub(crate) fn policy() -> Value {
    json!({
        "schema": "qwen-token-budget/v1",
        "status": "experimental",
        "model": SINGLE,
        "scope": "single_request",
        "base_tokens": BASE,
        "max_tokens": MAX,
        "profiles": LABELS.iter().enumerate().map(|(i, id)| {
            let initial = BASE * MULTIPLIERS[i];
            json!({"difficulty": id, "multiplier": MULTIPLIERS[i],
                "initial_tokens": initial, "expanded_tokens": initial * 2})
        }).collect::<Vec<_>>()
    })
}

/// Resolve a managed selection before native option normalization/admission.
/// Legacy ordinary requests are unchanged. Agent Flow always has a bounded
/// positive output cap. No alias can override a selected managed cap.
pub(crate) fn prepare(path: &str, body: &mut Value) -> Result<Option<u32>, &'static str> {
    let flow = path == crate::agent_flow_effort::PATH;
    let Some(selection) = body.get("qwen_budget") else {
        return if flow {
            let n = body["max_tokens"]
                .as_u64()
                .and_then(|n| u32::try_from(n).ok())
                .ok_or("Agent Flow requires a positive integer max_tokens")?;
            limit(n).map(Some)
        } else {
            Ok(None)
        };
    };
    if !(path == crate::CHAT || flow) || body["model"] != SINGLE {
        return Err("Managed output budget requires the Single chat model");
    }
    if [
        "max_tokens",
        "max_completion_tokens",
        "max_output_tokens",
        "n_predict",
    ]
    .iter()
    .any(|k| body.get(k).is_some())
    {
        return Err("Managed output budget conflicts with explicit output token limits");
    }
    let selection: Selection = serde_json::from_value(selection.clone())
        .map_err(|_| "Invalid qwen_budget selection; choose D0-D4 or a manual cap")?;
    let n = limit(match selection {
        Selection::Difficulty { difficulty, tier } => profile(difficulty, tier),
        Selection::Manual { max_tokens } => max_tokens,
    })?;
    let o = body.as_object_mut().ok_or("Expected a JSON object")?;
    o.remove("qwen_budget");
    o.insert("max_tokens".into(), json!(n));
    Ok(Some(n))
}

pub(crate) fn acknowledge(
    mut response: crate::Http,
    budget: Option<u32>,
    effort: &'static str,
) -> crate::Http {
    if let Some(n) = budget.filter(|_| response.status().is_success()) {
        // This is the admitted allocation, not a claim that the model used
        // all tokens or that remaining context could accommodate all of them.
        response
            .headers_mut()
            .insert("X-Qwen-Output-Budget", n.to_string().parse().unwrap());
        response.headers_mut().insert(
            "X-Qwen-Effort",
            axum::http::HeaderValue::from_static(effort),
        );
    }
    response
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request(selection: Value) -> Value {
        json!({"model": SINGLE, "messages": [], "qwen_budget": selection})
    }

    #[test]
    fn every_profile_and_tier_matches_policy() {
        let expected = [1024, 2048, 2048, 4096, 8192];
        let p = policy();
        for (i, id) in LABELS.iter().enumerate() {
            for (tier, factor) in [("initial", 1), ("expanded", 2)] {
                let mut v = request(json!({"mode":"difficulty", "difficulty":id, "tier":tier}));
                let n = expected[i] * factor;
                assert_eq!(prepare(crate::CHAT, &mut v), Ok(Some(n)));
                assert_eq!(v["max_tokens"], n);
                assert!(v.get("qwen_budget").is_none());
                assert_eq!(p["profiles"][i][format!("{tier}_tokens")], n);
                assert!(crate::native_options::normalize(&mut v, true).is_ok());
            }
        }
    }

    #[test]
    fn strict_selection_scope_and_aliases() {
        for invalid in [
            Value::Null,
            json!({"mode":"difficulty","difficulty":"D5","tier":"initial"}),
            json!({"mode":"difficulty","difficulty":"D1","tier":"large"}),
            json!({"mode":"difficulty","difficulty":"D1"}),
            json!({"mode":"manual","max_tokens":0}),
            json!({"mode":"manual","max_tokens":32769}),
            json!({"mode":"manual","max_tokens":1.5}),
            json!({"mode":"manual","max_tokens":"2048"}),
            json!({"mode":"manual","max_tokens":2,"tier":"initial"}),
        ] {
            let mut v = request(invalid);
            let before = v.clone();
            assert!(prepare(crate::CHAT, &mut v).is_err());
            assert_eq!(v, before);
        }
        for key in [
            "max_tokens",
            "max_completion_tokens",
            "max_output_tokens",
            "n_predict",
        ] {
            let mut v = request(json!({"mode":"manual","max_tokens":2048}));
            v[key] = json!(-1);
            assert!(prepare(crate::CHAT, &mut v).is_err());
        }
        for model in ["Qwen4-35B-A3B", "Qwen4-35B-A3B-Skills", "other"] {
            let mut v = request(json!({"mode":"manual","max_tokens":2048}));
            v["model"] = json!(model);
            assert!(prepare(crate::CHAT, &mut v).is_err());
        }
        let mut v = request(json!({"mode":"manual","max_tokens":2048}));
        assert!(prepare("/v1/responses", &mut v).is_err());
        for cap in [1, MAX] {
            let mut v = request(json!({"mode":"manual","max_tokens":cap}));
            assert_eq!(prepare(crate::CHAT, &mut v), Ok(Some(cap)));
        }
    }

    #[test]
    fn legacy_and_agent_flow_caps_are_distinct() {
        let mut legacy = json!({"model":"Qwen4-35B-A3B","max_tokens":-1});
        let original = legacy.clone();
        assert_eq!(prepare(crate::CHAT, &mut legacy), Ok(None));
        assert_eq!(legacy, original);
        let path = crate::agent_flow_effort::PATH;
        for value in [json!(-1), json!(0), json!(32769), json!(1.2), Value::Null] {
            let mut v = json!({"max_tokens":value});
            assert!(prepare(path, &mut v).is_err());
        }
        let mut v = request(json!({"mode":"difficulty","difficulty":"D4","tier":"initial"}));
        v["reasoning_effort"] = json!("medium");
        v["stream"] = json!(false);
        v["parallel_tool_calls"] = json!(false);
        v["messages"] = json!([{"role":"user","content":"task"}]);
        assert_eq!(prepare(path, &mut v), Ok(Some(8192)));
        assert_eq!(crate::agent_flow_effort::admit(&v), Ok("medium"));
        let mut legacy_flow = json!({"max_tokens":32768});
        assert_eq!(prepare(path, &mut legacy_flow), Ok(Some(32768)));
    }

    #[test]
    fn headers_do_not_claim_success_on_rejection() {
        let ok = acknowledge(
            crate::json_reply(axum::http::StatusCode::OK, json!({})),
            Some(2048),
            "medium",
        );
        assert_eq!(ok.headers()["X-Qwen-Output-Budget"], "2048");
        assert_eq!(ok.headers()["X-Qwen-Effort"], "medium");
        let bad = acknowledge(
            crate::fail(axum::http::StatusCode::BAD_REQUEST, "bad"),
            Some(2048),
            "medium",
        );
        assert!(!bad.headers().contains_key("X-Qwen-Output-Budget"));
    }
}
