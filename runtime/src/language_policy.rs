//! Opt-in language policy. Never route tool/code contracts through the text mask.
use crate::progress::{invalid, Err};
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use std::{fs, path::{Path, PathBuf}};

pub fn normalize(o: &mut Map<String, Value>) -> Result<(), Err> {
    let Some(v) = o.get("language_policy") else { return Ok(()) };
    let p = v.as_object().ok_or_else(|| invalid("language_policy must be an object"))?;
    match p.get("mode").and_then(Value::as_str) {
        Some("off") if p.len() == 1 => { o.remove("language_policy"); Ok(()) }
        Some("strict") if p.len() == 2 && p.get("target").and_then(Value::as_str) == Some("ko") => {
            if o.contains_key("qwen_inputs") || o.get("model").and_then(Value::as_str) == Some(crate::skills::MODEL) {
                return Err(invalid("language_policy requires ordinary native text"));
            }
            Ok(())
        }
        _ => Err(invalid("language_policy supports off or strict ko only")),
    }
}
pub fn active(b: &Value) -> bool { b["language_policy"]["mode"] == "strict" }

pub fn admit(b: &Value, enabled: bool, plain: bool) -> Result<bool, Err> {
    if !active(b) { return Ok(false); }
    if !enabled { return Err(invalid("language policy table is not configured")); }
    if !plain || crate::native_options::prefill(b) || crate::native_options::continuation(b)
        || !crate::native_contract::empty(&b["tools"])
        || crate::native_options::advanced(b)
        || !crate::native_options::logit_bias(&b["logit_bias"], 248320)?.is_empty()
    {
        return Err(invalid("strict language policy supports fresh plain text without tools, images, schema, advanced sampling or logit bias"));
    }
    Ok(true)
}

fn verify(path: &Path, digest: &Value, max_bytes: u64) -> Result<(), Err> {
    if !path.is_absolute() || !path.is_file() || fs::metadata(path)?.len() > max_bytes {
        return Err(invalid("invalid language policy asset"));
    }
    let hash = format!("{:x}", Sha256::digest(fs::read(path)?));
    if digest.as_str() != Some(hash.as_str()) { return Err(invalid("language policy asset hash mismatch")); }
    Ok(())
}

pub fn table(cfg: &Value) -> Result<Option<PathBuf>, Err> {
    let p = &cfg["language_policy_ko"];
    if p.is_null() { return Ok(None); }
    if !p.is_object() || p.as_object().unwrap().len() != 4 {
        return Err(invalid("invalid language policy configuration"));
    }
    let path = PathBuf::from(p["table"].as_str().ok_or_else(|| invalid("language policy table path required"))?);
    verify(&path, &p["sha256"], 32 * 1024 * 1024)?;
    let tokenizer = Path::new(cfg["tokenizer"].as_str().ok_or_else(|| invalid("missing tokenizer"))?);
    verify(&tokenizer.join("vocab.json"), &p["vocab_sha256"], 32 * 1024 * 1024)?;
    verify(&tokenizer.join("token_type.json"), &p["token_types_sha256"], 8 * 1024 * 1024)?;
    Ok(Some(path))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test] fn off_is_identical_and_strict_is_explicit() {
        let mut b = json!({"model": crate::BASE, "language_policy":{"mode":"off"}});
        normalize(b.as_object_mut().unwrap()).unwrap();
        assert_eq!(b, json!({"model":crate::BASE}));
        let b = json!({"language_policy":{"mode":"strict","target":"ko"}});
        assert!(admit(&b,true,true).unwrap());
        assert!(admit(&b,false,true).is_err());
        assert!(admit(&b,true,false).is_err());
        assert!(crate::native_options::direct(&b));
    }
    #[test] fn reject_unknown_and_incompatible_options() {
        for mut b in [
            json!({"language_policy":{"mode":"auto"}}),
            json!({"language_policy":{"mode":"strict","target":"../../x"}}),
            json!({"language_policy":{"mode":"strict","target":"ko","extra":1}}),
            json!({"language_policy":{"mode":"strict","target":"ko"},"qwen_inputs":{}}),
        ] { assert!(normalize(b.as_object_mut().unwrap()).is_err()); }
        for b in [
            json!({"language_policy":{"mode":"strict","target":"ko"},"tools":[{}]}),
            json!({"language_policy":{"mode":"strict","target":"ko"},"n_predict":0}),
            json!({"language_policy":{"mode":"strict","target":"ko"},"continue_final_message":true}),
            json!({"language_policy":{"mode":"strict","target":"ko"},"dry_multiplier":1}),
            json!({"language_policy":{"mode":"strict","target":"ko"},"logit_bias":{"1":1}}),
        ] { assert!(admit(&b,true,true).is_err()); }
    }
}
