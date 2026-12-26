//! Experimental co-prefill contract for the guarded BGEN probe.
//! Not wired into production. The engine's INFO must negotiate co_read=1.
use std::collections::BTreeMap;
use std::fmt::Write;

const VOCAB: u32 = 248_320;
const AGGREGATE: usize = 16_384;
const MAX_SLOTS: usize = 4;
// The only measured complete co-read group used four inputs with
// 3840 prompt tokens in aggregate and 1536 as the longest input.
// This is a conservative experimental envelope, not a discovered
// universal engine limit or production admission guarantee.
const CANDIDATE_PROMPT_BUDGET: usize = 3840;
const CANDIDATE_MAX_PROMPT: usize = 1536;
const CANDIDATE_MAX_NEW: usize = 64;

#[derive(Clone, Copy, Debug)]
pub struct Prompt<'a> {
    pub slot: usize,
    pub ids: &'a [u32],
    pub max_new: usize,
}

/// Parse only the negotiated fields; duplicates and missing fields fail closed.
pub fn supports(info: &str, slots: usize) -> bool {
    let mut words = info.split_whitespace();
    if words.next() != Some("INFO") || !(2..=MAX_SLOTS).contains(&slots) {
        return false;
    }
    let mut count = None;
    let mut co = None;
    for field in words {
        if let Some(s) = field.strip_prefix("batch_slots=") {
            if count.is_some() { return false; }
            count = s.parse::<usize>().ok();
            if count.is_none() { return false; }
        } else if let Some(s) = field.strip_prefix("co_read=") {
            if co.is_some() || !matches!(s, "0" | "1") { return false; }
            co = Some(s == "1");
        }
    }
    count == Some(slots) && co == Some(true)
}

/// All group slots must have been reserved by the single owner and be idle
/// on the wire. BCO may change slot-held KV even before a follower's BGEN.
/// On partial write, malformed ack or timeout, do not silently replay the
/// group without draining/restarting that engine.
pub struct Group {
    expected: BTreeMap<usize, usize>,
    acked: BTreeMap<usize, usize>,
    commands: Option<String>,
    failed: bool,
}

fn append_ids(out: &mut String, ids: &[u32]) {
    for (i, id) in ids.iter().enumerate() {
        if i != 0 { out.push(','); }
        write!(out, "{id}").expect("String write");
    }
    out.push('\n');
}

impl Group {
    /// Separate the known experimental envelope from deliberately wider
    /// diagnostic groups. Keep ordinary BGEN available outside this envelope.
    pub fn bounded_candidate(info: &str, slots: usize, context: usize, prompts: &[Prompt<'_>]) -> Result<Self, &'static str> {
        if slots != 4 || prompts.len() != 4 || prompts.iter().any(|p|p.ids.len()>CANDIDATE_MAX_PROMPT || p.max_new>CANDIDATE_MAX_NEW) ||
            prompts.iter().try_fold(0usize,|n,p|n.checked_add(p.ids.len())).is_none_or(|n|n>CANDIDATE_PROMPT_BUDGET) {
            return Err("outside measured co-read candidate envelope");
        }
        Self::new(info,slots,context,prompts)
    }
    pub fn new(info: &str, slots: usize, context: usize, prompts: &[Prompt<'_>]) -> Result<Self, &'static str> {
        if !supports(info, slots) { return Err("co-read not negotiated"); }
        if context != 4096 || !(2..=slots).contains(&prompts.len()) {
            return Err("unsupported group profile");
        }
        let mut seen = BTreeMap::new();
        let mut budget = 0usize;
        for p in prompts {
            if p.slot >= slots || p.ids.len() < 32 || p.max_new == 0 ||
                p.ids.iter().any(|&id| id >= VOCAB) ||
                p.ids.len().checked_add(p.max_new).is_none_or(|n| n > context) ||
                seen.insert(p.slot, p.ids.len()).is_some() {
                return Err("invalid or duplicate group member");
            }
            budget = budget.checked_add(p.ids.len() + p.max_new).ok_or("aggregate overflow")?;
        }
        if budget > AGGREGATE { return Err("aggregate context exceeded"); }
        let mut commands = String::new();
        let mut expected = BTreeMap::new();
        // Upstream batch_test.py sends BCO for the followers before the
        // leader's BGEN; the leader triggers the shared layer-major read.
        for p in &prompts[1..] {
            expected.insert(p.slot, p.ids.len());
            write!(commands, "BCO {} ", p.slot).expect("String write");
            append_ids(&mut commands, p.ids);
        }
        for p in prompts {
            write!(commands, "BGEN {} {} temperature=0 seed=42 ", p.slot, p.max_new).expect("String write");
            append_ids(&mut commands, p.ids);
        }
        Ok(Self { expected, acked:BTreeMap::new(), commands:Some(commands), failed:false })
    }
    /// Issue the complete group at most once. A partial write is ambiguous.
    pub fn take_commands(&mut self) -> Option<String> {
        if self.failed { None } else { self.commands.take() }
    }
    /// Consume only BCOK. Other lines belong to the ordinary BGEN
    /// demultiplexer, including fatal errors and DONE/BADM/BT/BDONE.
    pub fn observe(&mut self, line: &str) -> Result<bool, &'static str> {
        let mut f = line.split_whitespace();
        if f.next() != Some("BCOK") { return Ok(false); }
        if self.failed || self.commands.is_some() {
            self.failed=true;
            return Err("invalid co-read group state");
        }
        let slot = f.next().and_then(|s|s.parse::<usize>().ok());
        let tokens = f.next().and_then(|s|s.parse::<usize>().ok());
        if let (Some(slot),Some(tokens)) = (slot,tokens) {
            if f.next().is_none() && self.expected.get(&slot)==Some(&tokens) && !self.acked.contains_key(&slot) {
                self.acked.insert(slot,tokens);
                return Ok(true);
            }
        }
        self.failed=true;
        Err("unexpected or duplicate BCOK")
    }
    pub fn fully_acknowledged(&self) -> bool {
        !self.failed && self.commands.is_none() && self.acked == self.expected
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    const INFO: &str = "INFO context=4096 batch_slots=4 co_read=1 sessions=1";
    fn prompts(ids: &[u32]) -> Vec<Prompt<'_>> {
        (0..4).map(|slot| Prompt{slot,ids,max_new:64}).collect()
    }
    #[test] fn capability_must_be_explicit_and_unambiguous() {
        assert!(supports(INFO,4));
        for info in ["INFO batch_slots=4", "INFO batch_slots=4 co_read=0",
            "INFO batch_slots=2 co_read=1", "INFO batch_slots=4 co_read=1 co_read=0",
            "INFO batch_slots=x batch_slots=4 co_read=1", "INFO batch_slots=4 batch_slots=4 co_read=1",
            "READY 4096 stop", "INFO batch_slots=4 co_read=yes"] {
            assert!(!supports(info,4), "{info}");
        }
    }
    #[test] fn saturated_group_matches_wire_order_and_budget() {
        let ids=vec![42;4032];
        let mut g=Group::new(INFO,4,4096,&prompts(&ids)).unwrap();
        let command=g.take_commands().unwrap();
        assert!(g.take_commands().is_none());
        let lines:Vec<_>=command.lines().collect();
        assert_eq!(lines.len(),7);
        for i in 0..3 { assert!(lines[i].starts_with(&format!("BCO {} ",i+1))); }
        for i in 0..4 { assert!(lines[i+3].starts_with(&format!("BGEN {i} 64 temperature=0 seed=42 "))); }
        assert!(!g.fully_acknowledged());
        assert!(g.observe("BCOK 2 4032").unwrap());
        assert!(!g.observe("BT 0 123").unwrap());
        assert!(g.observe("BCOK 1 4032").unwrap());
        assert!(!g.fully_acknowledged());
        assert!(g.observe("BCOK 3 4032").unwrap());
        assert!(g.fully_acknowledged());
    }
    #[test] fn invalid_ack_never_releases_or_fulfills_group() {
        let ids=vec![42;512];
        for l in ["BCOK", "BCOK 0 512", "BCOK 1 511", "BCOK 5 512",
            "BCOK 1 512 junk", "BCOK -1 512", "BCOK 1 bad"] {
            let mut g=Group::new(INFO,4,4096,&prompts(&ids)).unwrap();
            g.take_commands().unwrap();
            assert!(g.observe(l).is_err(), "{l}");
            assert!(!g.fully_acknowledged());
            assert!(g.observe("BCOK 1 512").is_err());
        }
        let mut g=Group::new(INFO,4,4096,&prompts(&ids)).unwrap();
        g.take_commands().unwrap();
        assert!(g.observe("BCOK 1 512").unwrap());
        assert!(g.observe("BCOK 1 512").is_err());
        assert!(!g.fully_acknowledged());
    }
    #[test] fn ack_before_issue_latches_group_failure() {
        let ids=vec![42;512]; let mut g=Group::new(INFO,4,4096,&prompts(&ids)).unwrap();
        assert!(g.observe("BCOK 1 512").is_err());
        assert!(g.take_commands().is_none());
        assert!(!g.fully_acknowledged());
    }
    #[test] fn bounded_candidate_is_byte_identical_for_the_measured_profile() {
        let ids=vec![vec![42;512],vec![43;768],vec![44;1024],vec![45;1536]];
        let ps:Vec<_>=ids.iter().enumerate().map(|(slot,ids)|Prompt{slot,ids,max_new:64}).collect();
        let mut diagnostic=Group::new(INFO,4,4096,&ps).unwrap();
        let mut bounded=Group::bounded_candidate(INFO,4,4096,&ps).unwrap();
        assert_eq!(diagnostic.take_commands(),bounded.take_commands());
        assert!(Group::bounded_candidate(INFO,4,4096,&ps[..3]).is_err());
    }
    #[test] fn candidate_rejects_unqualified_prompt_and_output_budgets() {
        let ids=vec![42;1536]; let mut ps=prompts(&ids);
        assert!(Group::bounded_candidate(INFO,4,4096,&ps).is_err());
        for p in &mut ps {p.ids=&ids[..512];}
        assert!(Group::bounded_candidate(INFO,4,4096,&ps).is_ok());
        ps[0].max_new=65;assert!(Group::bounded_candidate(INFO,4,4096,&ps).is_err());
        ps[0].max_new=64;let long=vec![42;1537];ps[0].ids=&long;
        assert!(Group::bounded_candidate(INFO,4,4096,&ps).is_err());
    }
    #[test] fn rejects_invalid_or_overcommitted_inputs() {
        let ids=vec![42;4032]; let mut ps=prompts(&ids);
        ps[0].max_new=65; assert!(Group::new(INFO,4,4096,&ps).is_err());
        ps[0].max_new=64; ps[1].slot=0; assert!(Group::new(INFO,4,4096,&ps).is_err());
        ps[1].slot=4; assert!(Group::new(INFO,4,4096,&ps).is_err());
        ps[1].slot=1; ps[1].max_new=0; assert!(Group::new(INFO,4,4096,&ps).is_err());
        ps[1].max_new=64; assert!(Group::new(INFO,4,8192,&ps).is_err());
        let bad=vec![VOCAB;512]; ps[1].ids=&bad; assert!(Group::new(INFO,4,4096,&ps).is_err());
        ps[1].ids=&ids[..31]; assert!(Group::new(INFO,4,4096,&ps).is_err());
        assert!(Group::new(INFO,4,4096,&ps[..1]).is_err());
    }
}
