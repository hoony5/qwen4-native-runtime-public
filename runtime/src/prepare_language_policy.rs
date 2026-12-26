#![forbid(unsafe_code)]
// Offline table preparation. The existing C++ policy compiler owns Q4LP serialization.
// Korean UCD classification and vocabulary preparation adapted from
// Burntgogi/qwen4-35B-lang-output at the pinned UPSTREAM revision (Apache-2.0).
// See engine/language-policy/LICENSE and NOTICE.
use serde_json::json;
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    env, fs,
    io::{self, BufWriter, Write},
    path::{Path, PathBuf},
    process::{Command, ExitCode},
    time::Instant,
};
use uuid::Uuid;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const UPSTREAM: &str = "3b446bba20493e3995f6193a5983e16af35a1ce3";
const HEADER: &str = "d5f0f9f738d259bb8c05b1bd30f1f51b416b634c3f336fa2a6618382e0d91a52";
const UCD: &str = "8b8c633595741bfa859cf4ac655d26c4ddbe15c44b2d144cd77362cb9b1515fc";
const VOCAB: &str = "4ba64f0332abcfb0b600b7df1537d1e836e68009d5fb7cdb77339738dc6365c4";
const TYPES: &str = "4b6efcb1612066847b5ad7522d44908d311484f022bd521f470daa621c29db36";
// Independent golden hashes from the pinned Python/NumPy generator.
const CP_GOLDEN: &str = "1310b8461c5e86db0ee7a497ac245114de01d655f917fe94a2ba256ba743074f";
const PIECES_GOLDEN: &str = "a7f8d966b1a1c68ea01205c866f2c5c5e8069c5903b886c3d8888ac6796f1bf9";
const TABLE_GOLDEN: &str = "d7e230f294c6469429ba93681077f312fa0ed3c1372a9bb816289e62267874de";
const CP_COUNT: usize = 0x110000;
const V: usize = 248320;

fn invalid(message: &str) -> Box<dyn std::error::Error> {
    io::Error::new(io::ErrorKind::InvalidData, message).into()
}
fn check(ok: bool, message: &str) -> Result<()> {
    if ok { Ok(()) } else { Err(invalid(message)) }
}
fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}
fn pinned(path: &Path, expected: &str) -> Result<Vec<u8>> {
    let bytes = fs::read(path)?;
    check(digest(&bytes) == expected, "pinned file hash mismatch")?;
    Ok(bytes)
}

struct UcdRow<'a> {
    lo: usize,
    hi: usize,
    script: &'a str,
    category: &'a str,
}

fn row(line: &str) -> Result<Option<UcdRow<'_>>> {
    let (data, comment) = line.split_once('#').unwrap_or((line, ""));
    if data.trim().is_empty() {
        return Ok(None);
    }
    let (span, script) = data.split_once(';').ok_or_else(|| invalid("missing UCD separator"))?;
    let span = span.trim();
    let (lo, hi) = span.split_once("..").unwrap_or((span, span));
    let (lo, hi) = (usize::from_str_radix(lo, 16)?, usize::from_str_radix(hi, 16)?);
    check(lo <= hi && hi < CP_COUNT, "invalid Unicode range")?;
    Ok(Some(UcdRow {
        lo, hi, script: script.trim(),
        category: comment.split_whitespace().next().unwrap_or(""),
    }))
}

// Port only the Korean profile of q4lp-profile-v3. Category codes are the
// existing native C++ DFA ABI, not a new Unicode classification scheme.
fn korean_classes(aliases: &str, scripts: &str, extensions: &str) -> Result<Vec<u8>> {
    let mut short = HashMap::new();
    for line in aliases.lines().filter(|s| s.starts_with("sc ;") || s.starts_with("sc;")) {
        let mut fields = line.split(';').map(str::trim);
        fields.next();
        let code = fields.next().ok_or_else(|| invalid("invalid script alias"))?;
        let name = fields.next().ok_or_else(|| invalid("invalid script name"))?;
        short.insert(name, code);
    }
    let mut classes = vec![0; CP_COUNT];
    // Flags: common/inherited and punctuation/separator. Only these properties
    // are needed by Korean Script_Extensions overrides.
    let mut flags = vec![0u8; CP_COUNT];
    for line in scripts.lines() {
        let Some(r) = row(line)? else { continue };
        let script = short.get(r.script).copied().unwrap_or(r.script);
        let combining = matches!(r.category, "Mn" | "Mc" | "Me");
        let blocked = matches!(r.category, "Cc" | "Cf" | "Cs" | "Co");
        let punct = r.category.starts_with(['Z', 'P']);
        let common = script == "Zyyy";
        let inherited = script == "Zinh";
        let class = if blocked {
            0
        } else if matches!(script, "Hang" | "Latn" | "Zyyy") {
            if combining { 5 } else if punct { 1 } else { 2 }
        } else if inherited && combining {
            5
        } else {
            0
        };
        classes[r.lo..=r.hi].fill(class);
        flags[r.lo..=r.hi].fill(u8::from(common || inherited) | (u8::from(punct) << 1));
    }
    for line in extensions.lines() {
        let Some(r) = row(line)? else { continue };
        if r.script.split_whitespace().any(|s| matches!(s, "Hang" | "Latn")) {
            continue;
        }
        let cjk = r.script.split_whitespace().any(|s| matches!(s, "Hani" | "Hira" | "Kana" | "Hang" | "Bopo"));
        for i in r.lo..=r.hi {
            if flags[i] & 1 != 0 && !(cjk && flags[i] & 2 != 0) {
                classes[i] = 0;
            }
        }
    }
    for cp in [0x3099, 0x309a, 0xfffd] { classes[cp] = 0; }
    for cp in [0x00b5, 0x03bc, 0x2126, 0x03a9, 0x03c0, 0x0394, 0x03a3] { classes[cp] = 2; }
    for cp in [0x200d, 0xfe0e, 0xfe0f] { classes[cp] = 5; }
    classes[..0x20].fill(0);
    for cp in [9, 10, 13] { classes[cp] = 1; }
    for range in [0x7f..0xa0, 0xd800..0xe000, 0x2ff0..0x3000, 0x31c0..0x31f0] {
        classes[range].fill(0);
    }
    Ok(classes)
}

fn load_classes(upstream: &Path) -> Result<Vec<u8>> {
    let ucd = upstream.join("assets/ucd17");
    let a = fs::read(ucd.join("PropertyValueAliases.txt"))?;
    let s = fs::read(ucd.join("Scripts.txt"))?;
    let x = fs::read(ucd.join("ScriptExtensions.txt"))?;
    let mut h = Sha256::new();
    for data in [&a, &s, &x] { h.update(data); }
    check(format!("{:x}", h.finalize()) == UCD, "Unicode 17 data hash mismatch")?;
    let classes = korean_classes(std::str::from_utf8(&a)?, std::str::from_utf8(&s)?, std::str::from_utf8(&x)?)?;
    check(digest(&classes) == CP_GOLDEN, "Unicode class table differs from reference")?;
    Ok(classes)
}

struct Vocabulary {
    kinds: Vec<u8>,
    offsets: Vec<u32>,
    bytes: Vec<u8>,
}

fn inverse_bpe() -> [Option<u8>; 512] {
    let mut map = [None; 512];
    let mut extra = 256;
    for b in 0u8..=255 {
        let slot = if matches!(b, 33..=126 | 161..=172 | 174..=255) {
            usize::from(b)
        } else {
            let i = extra;
            extra += 1;
            i
        };
        map[slot] = Some(b);
    }
    map
}

fn token_bytes(text: &str, kind: u8, inverse: &[Option<u8>; 512]) -> Vec<u8> {
    if !matches!(kind, 3 | 4) {
        // Preserve the upstream offline loader's literal UTF-8 fallback.
        if let Some(bytes) = text.chars().map(|c| inverse.get(c as usize).copied().flatten()).collect::<Option<Vec<_>>>() {
            return bytes;
        }
    }
    text.as_bytes().to_vec()
}

fn json_bytes(bytes: &[u8]) -> &[u8] {
    bytes.strip_prefix(&[239, 187, 191]).unwrap_or(bytes)
}

fn load_vocabulary(root: &Path) -> Result<Vocabulary> {
    let raw = pinned(&root.join("vocab.json"), VOCAB)?;
    let kinds: Vec<u8> = serde_json::from_slice(json_bytes(&pinned(&root.join("token_type.json"), TYPES)?))?;
    let map: HashMap<String, usize> = serde_json::from_slice(json_bytes(&raw))?;
    check(map.len() == V && kinds.len() == V, "unexpected vocabulary size")?;
    let mut by_id = vec![None; V];
    for (text, id) in map {
        let entry = by_id.get_mut(id).ok_or_else(|| invalid("token ID out of range"))?;
        check(entry.replace(text).is_none(), "duplicate token ID")?;
    }
    let inverse = inverse_bpe();
    let mut bytes = Vec::new();
    let mut offsets = vec![0];
    let mut pieces = Sha256::new();
    let mut eos = Vec::new();
    for (id, text) in by_id.into_iter().enumerate() {
        let text = text.ok_or_else(|| invalid("missing token ID"))?;
        let kind = kinds[id];
        if matches!(kind, 3 | 4) && matches!(text.as_str(), "<|endoftext|>" | "<|im_end|>") {
            eos.push(id);
        }
        if id == 248068 || id == 248069 {
            check(kind == 3 && text == if id == 248068 { "<think>" } else { "</think>" }, "reasoning control mismatch")?;
        }
        let token = token_bytes(&text, kind, &inverse);
        pieces.update([kind]);
        pieces.update(u32::try_from(token.len())?.to_le_bytes());
        pieces.update(&token);
        bytes.extend(token);
        offsets.push(u32::try_from(bytes.len())?);
    }
    check(eos == [248044, 248046], "EOS mismatch")?;
    check(format!("{:x}", pieces.finalize()) == PIECES_GOLDEN, "token pieces differ from reference")?;
    Ok(Vocabulary { kinds, offsets, bytes })
}

// Fixed-size, little-endian build-time-only input to the native compiler.
// The helper has no model, GPU, network or runtime dependencies.
fn write_input(path: &Path, classes: &[u8], vocab: &Vocabulary) -> Result<()> {
    let mut out = BufWriter::new(fs::File::create_new(path)?);
    out.write_all(b"Q4IN\x01\0\0\0")?;
    out.write_all(&u32::try_from(vocab.bytes.len())?.to_le_bytes())?;
    out.write_all(classes)?;
    out.write_all(&vocab.kinds)?;
    for offset in &vocab.offsets { out.write_all(&offset.to_le_bytes())?; }
    out.write_all(&vocab.bytes)?;
    out.flush()?;
    Ok(())
}

fn checked_command(cmd: &mut Command) -> Result<()> {
    check(cmd.status()?.success(), "native compiler process failed")
}
fn check_upstream(up: &Path) -> Result<()> {
    let git = || {
        let mut cmd = Command::new("git");
        cmd.arg("--no-replace-objects").arg("-C").arg(up);
        cmd
    };
    let head = git().args(["rev-parse", "HEAD"]).output()?;
    check(head.status.success() && std::str::from_utf8(&head.stdout)?.trim() == UPSTREAM, "upstream revision mismatch")?;
    let status = git().args(["status", "--porcelain", "--untracked-files=all"]).output()?;
    check(status.status.success() && status.stdout.is_empty(), "upstream checkout must be clean")?;
    pinned(&up.join("native/qwen4_policy.hpp"), HEADER)?;
    Ok(())
}

fn resolve_path(path: &Path) -> Result<PathBuf> {
    match fs::symlink_metadata(path) {
        Ok(_) => Ok(path.canonicalize()?),
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            let parent = path.parent().ok_or_else(|| invalid("invalid output parent"))?;
            let name = path.file_name().ok_or_else(|| invalid("invalid output name"))?;
            Ok(resolve_path(parent)?.join(name))
        }
        Err(e) => Err(e.into()),
    }
}
struct Scratch(PathBuf);
impl Drop for Scratch {
    fn drop(&mut self) { let _ = fs::remove_dir_all(&self.0); }
}

fn prepare(root: &Path, up: &Path, cxx: &Path, output: &Path) -> Result<()> {
    let root = root.canonicalize()?;
    let up = up.canonicalize()?;
    let cxx = cxx.canonicalize()?;
    let output = resolve_path(&env::current_dir()?.join(output))?;
    check(!output.starts_with(&root) && !output.exists(), "output must be new and outside the repository")?;
    check_upstream(&up)?;
    let native = root.join("engine/language-policy");
    let header = pinned(&native.join("qwen4_policy.hpp"), HEADER)?;
    let started = Instant::now();
    let classes = load_classes(&up)?;
    let vocab = load_vocabulary(&root.join("tokenizer"))?;
    let preparation_ms = started.elapsed().as_secs_f64() * 1000.0;

    let parent = output.parent().ok_or_else(|| invalid("missing output parent"))?;
    fs::create_dir_all(parent)?;
    let scratch = parent.join(format!(".q4lp-{}", Uuid::new_v4()));
    fs::create_dir(&scratch)?;
    let scratch = Scratch(scratch);
    write_input(&scratch.0.join("policy-input.bin"), &classes, &vocab)?;
    // Compile from local filenames; clang's include resolution does not
    // reliably handle Windows extended-length source paths.
    fs::write(scratch.0.join("qwen4_policy.hpp"), header)?;
    fs::copy(native.join("compile-policy.cpp"), scratch.0.join("compile-policy.cpp"))?;
    let helper = scratch.0.join("compile-policy.exe");
    checked_command(Command::new(cxx).current_dir(&scratch.0)
        .args(["-std=c++20", "-O2", "-static", "compile-policy.cpp", "-o", "compile-policy.exe"]))?;
    checked_command(Command::new(&helper).current_dir(&scratch.0))?;
    let table = pinned(&scratch.0.join("ko.q4lp"), TABLE_GOLDEN)?;
    let staged = scratch.0.join("tables");
    fs::create_dir(&staged)?;
    fs::rename(scratch.0.join("ko.q4lp"), staged.join("ko.q4lp"))?;
    let config = json!({"language_policy_ko":{
        "table": output.join("ko.q4lp"), "sha256": TABLE_GOLDEN,
        "vocab_sha256": VOCAB, "token_types_sha256": TYPES
    }});
    fs::write(staged.join("backend-config-fragment.json"), serde_json::to_vec_pretty(&config)?)?;
    check(!output.exists(), "output already exists")?;
    fs::rename(staged, &output)?;
    println!("{}", json!({"upstream": UPSTREAM, "table_sha256": TABLE_GOLDEN,
        "bytes": table.len(), "vocab_size": V, "pieces_sha256": PIECES_GOLDEN,
        "codepoint_classes_sha256": CP_GOLDEN, "input_preparation_ms": preparation_ms}));
    Ok(())
}

const USAGE: &str = "prepare-language-policy --upstream PINNED_UPSTREAM --cxx CLANGXX --output NEW_EXTERNAL_DIRECTORY";
fn run() -> Result<()> {
    let mut args = env::args_os().skip(1);
    let mut paths = HashMap::new();
    while let Some(arg) = args.next() {
        if arg == "--help" || arg == "-h" { println!("{USAGE}"); return Ok(()); }
        let key = match arg.to_str() {
            Some("--upstream") => "upstream",
            Some("--cxx") => "cxx",
            Some("--output") => "output",
            _ => return Err(invalid(USAGE)),
        };
        let value = args.next().ok_or_else(|| invalid(USAGE))?;
        check(!value.is_empty() && paths.insert(key, PathBuf::from(value)).is_none(), USAGE)?;
    }
    let get = |k| paths.get(k).map(PathBuf::as_path).ok_or_else(|| invalid(USAGE));
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).parent().ok_or_else(|| invalid("invalid repository root"))?;
    prepare(root, get("upstream")?, get("cxx")?, get("output")?)
}

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => { eprintln!("prepare-language-policy: {e}"); ExitCode::FAILURE }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn codepoint_classes_follow_korean_script_contract() {
        let aliases = "sc ; Hang ; Hangul\nsc ; Latn ; Latin\nsc ; Zyyy ; Common\nsc ; Zinh ; Inherited";
        let scripts = "0041 ; Latin # Lu\n0301 ; Inherited # Mn\n0020 ; Common # Zs\n4E00 ; Han # Lo\nAC00 ; Hangul # Lo\n3001 ; Common # Po\n30FC ; Common # Lm\n202E ; Common # Cf";
        let extensions = "3001 ; Hani Hira Kana\n30FC ; Hira Kana";
        let c = korean_classes(aliases, scripts, extensions).unwrap();
        for (cp, expected) in [(0x41,2), (0x301,5), (0x20,1), (0x4e00,0), (0xac00,2),
            (0x3001,1), (0x30fc,0), (0x202e,0), (0x200d,5), (0x03c0,2), (0xfffd,0), (9,1)] {
            assert_eq!(c[cp], expected, "codepoint {cp:x}");
        }
    }
    #[test]
    fn byte_bpe_mapping_and_controls() {
        let m = inverse_bpe();
        let alphabet: Vec<_> = m.iter().flatten().copied().collect();
        let mut sorted = alphabet;
        sorted.sort_unstable();
        assert_eq!(sorted, (0u8..=255).collect::<Vec<_>>());
        assert_eq!(token_bytes("ĠĊ", 1, &m), b" \n");
        assert_eq!(token_bytes("<think>", 3, &m), b"<think>");
        assert_eq!(token_bytes("한", 1, &m), "한".as_bytes());
    }
    #[test]
    fn malformed_ucd_ranges_fail_closed() {
        for bad in ["110000 ; Hang", "0020..0010 ; Common", "xyz ; Latin", "0041 Latin"] {
            assert!(row(bad).is_err());
        }
    }
}
