use std::{collections::{HashMap,BinaryHeap},cmp::Reverse,fs,path::Path,io};
use serde_json::Value;
use fancy_regex::Regex;
type E=Box<dyn std::error::Error+Send+Sync>;
fn err(s:&str)->E{io::Error::new(io::ErrorKind::InvalidData,s).into()}
fn read(p:&Path)->Result<Value,E>{let b=fs::read(p)?;Ok(serde_json::from_slice(b.strip_prefix(&[239,187,191]).unwrap_or(&b))?)}
pub(crate) struct Tok { vocab:HashMap<String,u32>, tokens:Vec<String>, types:Vec<u32>, ranks:HashMap<(u32,u32),(usize,u32)>, byte_chars:Vec<char>, inverse:HashMap<char,u8>, pre:Regex, all:regex::Regex, always:regex::Regex }
impl Tok {
 pub(crate) fn load(p:&Path)->Result<Self,E>{
  let m=read(&p.join("tokenizer.json"))?;if m["pre"]!="qwen4"||m["ignore_merges"]!=true{return Err(err("only exact Qwen4 pack supported"))}
  let vocab:HashMap<String,u32>=serde_json::from_value(read(&p.join("vocab.json"))?)?;
  let types:Vec<u32>=serde_json::from_value(read(&p.join("token_type.json"))?)?;
  if vocab.len()!=types.len()||vocab.len()!=248320{return Err(err("unexpected vocabulary size"))}
  let mut tokens=vec![String::new();vocab.len()];
  for (s,i) in &vocab{let k=tokens.get_mut(*i as usize).ok_or_else(||err("bad vocabulary index"))?;if !k.is_empty(){return Err(err("duplicate index"))}*k=s.clone();}
  let mut ranks=HashMap::new();
  for (i,line) in fs::read_to_string(p.join("merges.txt"))?.lines().enumerate(){
   let (a,b)=line.split_once(' ').ok_or_else(||err("invalid BPE merge"))?;
   let left=*vocab.get(a).ok_or_else(||err("unknown merge left"))?;let right=*vocab.get(b).ok_or_else(||err("unknown merge right"))?;
   let out=*vocab.get(&format!("{a}{b}")).ok_or_else(||err("unknown merge result"))?;
   ranks.insert((left,right),(i,out));
  }
  let mut byte_chars=vec!['\0';256];let mut extra=0u32;
  for b in 0..256{byte_chars[b]=if (33..=126).contains(&b)||(161..=172).contains(&b)||(174..=255).contains(&b){char::from_u32(b as u32).unwrap()}else{let c=char::from_u32(256+extra).unwrap();extra+=1;c};}
  let inverse=byte_chars.iter().enumerate().map(|(i,c)|(*c,i as u8)).collect();
  let alt=|control:bool|->Result<regex::Regex,E>{let mut v:Vec<_>=tokens.iter().zip(&types).filter(|(_,t)|**t==4||(control&&**t==3)).map(|(s,_)|s).collect();if v.is_empty(){return Ok(regex::Regex::new(r"\b\B")?);}v.sort_by(|a,b|b.chars().count().cmp(&a.chars().count()).then_with(||a.cmp(b)));Ok(regex::Regex::new(&v.iter().map(|x|regex::escape(x)).collect::<Vec<_>>().join("|"))?)};
  let all=alt(true)?;let always=alt(false)?;
  let pre=Regex::new(m["pre_pattern"].as_str().ok_or_else(||err("missing pre pattern"))?)?;
  Ok(Self{vocab,tokens,types,ranks,byte_chars,inverse,pre,all,always})
 }
 fn piece(&self,s:&str,out:&mut Vec<u32>)->Result<(),E>{
  let mapped:String=s.bytes().map(|b|self.byte_chars[b as usize]).collect();
  if let Some(&id)=self.vocab.get(&mapped){if !matches!(self.types[id as usize],3|4|5){out.push(id);return Ok(())}}
  let mut parts:Vec<Option<u32>>=mapped.chars().map(|c|self.vocab.get(&c.to_string()).copied().ok_or_else(||err("missing byte token")).map(Some)).collect::<Result<_,_>>()?;
  let n=parts.len();if n==0{return Ok(())}
  let mut next:Vec<_>=(1..=n).collect();let mut prev:Vec<_>=(0..n).map(|i|if i==0{n}else{i-1}).collect();
  let mut heap=BinaryHeap::new();
  let add=|i:usize,j:usize,p:&Vec<Option<u32>>,h:&mut BinaryHeap<Reverse<(usize,usize,u32,u32,u32)>>|{if i<n&&j<n{if let(Some(a),Some(b))=(p[i],p[j]){if let Some(&(rank,merge))=self.ranks.get(&(a,b)){h.push(Reverse((rank,i,a,b,merge)));}}}};
  for i in 0..n-1{add(i,i+1,&parts,&mut heap);}
  while let Some(Reverse((_,i,a,b,merge)))=heap.pop(){let j=next[i];if j>=n||parts[i]!=Some(a)||parts[j]!=Some(b){continue}parts[i]=Some(merge);parts[j]=None;let k=next[j];next[i]=k;if k<n{prev[k]=i;add(i,k,&parts,&mut heap)}let l=prev[i];if l<n{add(l,i,&parts,&mut heap)}}
  out.extend(parts.into_iter().flatten());Ok(())
 }
 fn plain(&self,s:&str,out:&mut Vec<u32>)->Result<(),E>{let mut pos=0;for m in self.pre.find_iter(s){let m=m?;if m.start()!=pos{return Err(err("pre-tokenizer gap"))}self.piece(m.as_str(),out)?;pos=m.end();}if pos!=s.len(){return Err(err("pre-tokenizer tail"))}Ok(())}
 fn encode(&self,s:&str,special:bool,spans:&[(usize,usize)])->Result<Vec<u32>,E>{
  let mut out=vec![];let mut pos=0;let mut offsets:Vec<_>=s.char_indices().map(|(i,_)|i).collect();offsets.push(s.len());
  let spans:Vec<_>=spans.iter().map(|(a,b)|Ok((*offsets.get(*a).ok_or_else(||err("invalid span start"))?,*offsets.get(*b).ok_or_else(||err("invalid span end"))?))).collect::<Result<_,E>>()?;
  for m in (if special{&self.all}else{&self.always}).find_iter(s){if spans.iter().any(|&(a,b)|a<=m.start()&&m.start()<b){continue}self.plain(&s[pos..m.start()],&mut out)?;out.push(*self.vocab.get(m.as_str()).ok_or_else(||err("special token missing"))?);pos=m.end();}
  self.plain(&s[pos..],&mut out)?;Ok(out)
 }
 pub(crate) fn id(&self,s:&str)->Option<u32>{self.vocab.get(s).copied()}
 pub(crate) fn literal(&self,id:u32)->&str{self.tokens.get(id as usize).map(String::as_str).unwrap_or("")}
 pub(crate) fn raw_token(&self,id:u32)->Result<Vec<u8>,E>{
  let t=self.tokens.get(id as usize).ok_or_else(||err("unknown token id"))?;
  if matches!(self.types[id as usize],3|4){return Ok(t.as_bytes().to_vec())}
  t.chars().map(|c|self.inverse.get(&c).copied().ok_or_else(||err("unknown byte"))).collect()
 }
 pub(crate) fn prompt(&self,v:&Value)->Result<Vec<u32>,E>{
  // Text modality, including explicit function signatures and tool-result history.
  let ms=v["messages"].as_array().ok_or_else(||err("messages required"))?;
  let effort=v["effort"].as_str().unwrap_or("xhigh");if !matches!(effort,"xhigh"|"high"|"medium"|"low"|"off"){return Err(err("unsupported effort"))}
  let preserve=v["preserve"].as_bool().unwrap_or(true);
  let prefill=v["prefill"]==true;let continuation=v["continuation"]==true;let open_reasoning=v["open_reasoning"]==true;
  let last=ms.iter().rposition(|m|m["role"]=="user").ok_or_else(||err("user required"))?;
  let mut text=format!("<|im_start|>system\nReasoning effort is set to {effort}.");let mut plain=vec![];
  fn data(s:&mut String,spans:&mut Vec<(usize,usize)>,t:&str){let a=s.chars().count();s.push_str(t);spans.push((a,a+t.chars().count()));}
  if let Some(tools)=v["tools"].as_array().filter(|a|!a.is_empty()){
   text+="\n\n# Tools\n\nYou may call one or more functions to assist with the user query.\n\nYou are provided with function signatures within <tools></tools> XML tags:\n<tools>\n";
   for tool in tools{data(&mut text,&mut plain,&tool.to_string());text+="\n";}
   text+="</tools>\n\nIf you choose to call a function, use exactly this format:\n<tool_call>\n<function={function-name}>\n<parameter={parameter-name}>\n{parameter-value}\n</parameter>\n</function>\n</tool_call>";
  }
  if let Some(i)=v["instruction"].as_str(){text+="\n\n";data(&mut text,&mut plain,i);}
  text+="<|im_end|>\n";
  for (i,m) in ms.iter().enumerate(){
   let role=m["role"].as_str().ok_or_else(||err("role required"))?;let role=if role=="developer"{"system"}else{role};
   let c=m["content"].as_str().ok_or_else(||err("string content only"))?;
   if !matches!(role,"system"|"user"|"assistant"|"tool"){return Err(err("unsupported role"))}
   text+=&format!("<|im_start|>{role}\n");
   if role=="assistant"{
    let continuing=continuation&&i+1==ms.len();
    text+="<think>";if preserve||i>=last{
      let reason=m["reasoning_content"].as_str().unwrap_or("");
      data(&mut text,&mut plain,if continuing{reason}else{reason.trim()});
    }
    if !(continuing&&open_reasoning){text+="</think>";data(&mut text,&mut plain,if continuing{c}else{c.trim()});}
    if let Some(calls)=m["tool_calls"].as_array(){for call in calls{
     let f=&call["function"];let name=f["name"].as_str().filter(|s|crate::native_contract::name_ok(s)).ok_or_else(||err("invalid tool name"))?;
     text+="<tool_call>\n<function=";data(&mut text,&mut plain,name);text+=">\n";
     let args=f["arguments"].as_object().ok_or_else(||err("invalid tool arguments"))?;
     for(k,value)in args{if !crate::native_contract::name_ok(k){return Err(err("invalid parameter name"))}text+="<parameter=";data(&mut text,&mut plain,k);text+=">\n";
      if let Some(s)=value.as_str(){data(&mut text,&mut plain,s)}else{data(&mut text,&mut plain,&value.to_string())}text+="\n</parameter>\n";
     }
     text+="</function>\n</tool_call>";
    }}
   }else{
    if let Some(marker)=v["image_marker"].as_str().filter(|s|!s.is_empty()&&matches!(role,"user"|"tool")){
     for (i,part) in c.split(marker).enumerate(){if i>0{text+="<|vision_start|><|image_pad|><|vision_end|>";}data(&mut text,&mut plain,part);}
    }else{data(&mut text,&mut plain,c);}
    if role=="tool"{text+="\n";}
   }
   if !(continuation&&i+1==ms.len()){text+="<|im_end|>\n";}
  }
  if !continuation&&!prefill{text+="<|im_start|>assistant\n<think>";if effort=="off"{text+="</think>";}}
  self.encode(&text,true,&plain)
 }
}
