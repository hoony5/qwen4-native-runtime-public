//! Bounded, offline JSON Schema structural subset (2020-12 semantics).
//! Unknown assertions, recursive/external references, and unsupported regex syntax
//! are rejected at compilation, not silently ignored.
use crate::progress::{Err,invalid};
use serde_json::{Value,Number};
use std::{cmp::Ordering,collections::{HashMap,HashSet}};

const MAX_BYTES:usize=64*1024;
const MAX_NODES:usize=4096;
const MAX_DEPTH:usize=64;
const FUEL:usize=1_000_000;

#[derive(Clone,Copy,Debug)]
struct Decimal{neg:bool,coeff:u128,scale:i32}
impl Decimal{
    fn new(n:&Number)->Result<Self,Err>{
        let raw=n.to_string();let neg=raw.starts_with('-');let raw=raw.trim_start_matches('-');
        let (base,exp)=match raw.split_once(['e','E']){Some((b,e))=>(b,e.parse::<i32>()?),None=>(raw,0)};
        let (whole,frac)=base.split_once('.').unwrap_or((base,""));
        let digits=format!("{whole}{frac}");
        let normalized=digits.trim_start_matches('0');
        if normalized.is_empty(){return Ok(Self{neg:false,coeff:0,scale:0})}
        let significant=normalized.trim_end_matches('0');
        // Bound alignment and remainder*10 below u128::MAX, and exponent work.
        if significant.len()>37{return Err(invalid("JSON decimal precision exceeds 37 significant digits"))}
        let coeff=significant.parse::<u128>()?;
        let scale=exp.checked_sub(i32::try_from(frac.len())?).and_then(|s|s.checked_add((normalized.len()-significant.len()) as i32)).ok_or_else(||invalid("JSON decimal exponent overflow"))?;
        if !(-512..=512).contains(&scale){return Err(invalid("JSON decimal scale outside supported range"))}
        Ok(Self{neg,coeff,scale})
    }
    fn abs_cmp(self,b:Self)->Ordering{
        if self.coeff==0||b.coeff==0{return self.coeff.cmp(&b.coeff)}
        let a_digits=self.coeff.ilog10() as i32+1;let b_digits=b.coeff.ilog10() as i32+1;
        let order=(a_digits+self.scale).cmp(&(b_digits+b.scale));
        if order!=Ordering::Equal{return order}
        let d=a_digits.max(b_digits);
        (self.coeff*10u128.pow((d-a_digits) as u32)).cmp(&(b.coeff*10u128.pow((d-b_digits) as u32)))
    }
    fn cmp(self,b:Self)->Ordering{
        match (self.neg,b.neg){(true,false)=>Ordering::Less,(false,true)=>Ordering::Greater,(true,true)=>self.abs_cmp(b).reverse(),_=>self.abs_cmp(b)}
    }
    fn integer(self)->bool{self.scale>=0}
    fn multiple(self,b:Self)->bool{
        if self.coeff==0{return true}
        if self.scale<b.scale{return false}
        let mut rem=self.coeff%b.coeff;
        for _ in 0..self.scale-b.scale{rem=(rem*10)%b.coeff;}
        rem==0
    }
}
fn number(v:&Value)->Result<Decimal,Err>{Decimal::new(v.as_number().ok_or_else(||invalid("schema numeric keyword requires a number"))?)}
fn eq(a:&Value,b:&Value,fuel:&mut usize)->Result<bool,()>{
    *fuel=fuel.checked_sub(1).ok_or(())?;
    Ok(match (a,b){
        (Value::Number(a),Value::Number(b))=>Decimal::new(a).map_err(|_|())?.cmp(Decimal::new(b).map_err(|_|())?)==Ordering::Equal,
        (Value::Array(a),Value::Array(b))=>{if a.len()!=b.len(){false}else{let mut same=true;for (a,b) in a.iter().zip(b){if !eq(a,b,fuel)?{same=false;break}}same}},
        (Value::Object(a),Value::Object(b))=>{if a.len()!=b.len(){false}else{let mut same=true;for(k,a)in a{let Some(b)=b.get(k)else{same=false;break};if !eq(a,b,fuel)?{same=false;break}}same}},
        _=>a==b
    })
}

#[derive(Default)]
struct Bounds{min:Option<usize>,max:Option<usize>}
impl Bounds{
    fn read(s:&Value,min:&str,max:&str)->Result<Self,Err>{
        let get=|key:&str|->Result<Option<usize>,Err>{s.get(key).map(|v|v.as_u64().and_then(|n|usize::try_from(n).ok()).ok_or_else(||invalid("schema size limit requires nonnegative integer"))).transpose()};
        Ok(Self{min:get(min)?,max:get(max)?})
    }
    fn accepts(&self,n:usize)->bool{self.min.is_none_or(|v|n>=v)&&self.max.is_none_or(|v|n<=v)}
}
#[derive(Clone,Copy)]
enum Kind{Object,Array,String,Number,Integer,Boolean,Null}
impl Kind{
    fn parse(v:&Value)->Result<Self,Err>{Ok(match v.as_str(){
        Some("object")=>Self::Object,Some("array")=>Self::Array,Some("string")=>Self::String,Some("number")=>Self::Number,Some("integer")=>Self::Integer,Some("boolean")=>Self::Boolean,Some("null")=>Self::Null,_=>return Err(invalid("invalid schema type"))
    })}
    fn accepts(self,v:&Value)->bool{match self{
        Self::Object=>v.is_object(),Self::Array=>v.is_array(),Self::String=>v.is_string(),Self::Number=>v.is_number(),Self::Integer=>number(v).is_ok_and(Decimal::integer),Self::Boolean=>v.is_boolean(),Self::Null=>v.is_null()
    }}
}
#[derive(Default)]
pub struct Validator{
    deny:bool,kinds:Vec<Kind>,constant:Option<Value>,enums:Option<Vec<Value>>,
    refs:Vec<Validator>,all:Vec<Validator>,any:Option<Vec<Validator>>,one:Option<Vec<Validator>>,not:Option<Box<Validator>>,
    conditional:Option<(Box<Validator>,Option<Box<Validator>>,Option<Box<Validator>>)>,
    props:HashMap<String,Validator>,required:Vec<String>,additional:Option<Box<Validator>>,prop_names:Option<Box<Validator>>,
    patterns:Vec<(regex::Regex,Validator)>,dependent:HashMap<String,Vec<String>>,dependent_schemas:HashMap<String,Validator>,
    prop_bounds:Bounds,items:Option<Box<Validator>>,prefix:Vec<Validator>,array_bounds:Bounds,unique:bool,
    contains:Option<(Box<Validator>,Bounds)>,string_bounds:Bounds,pattern:Option<regex::Regex>,
    lower:Vec<(Decimal,bool)>,upper:Vec<(Decimal,bool)>,multiple:Option<Decimal>,
}
struct Compiler<'a>{root:&'a Value,nodes:usize,active:HashSet<String>}
fn strings(v:&Value)->Result<Vec<String>,Err>{
    let a=v.as_array().ok_or_else(||invalid("schema requires string array"))?;
    let mut result=Vec::new();let mut seen=HashSet::new();
    for v in a{let s=v.as_str().ok_or_else(||invalid("schema requires string array"))?;if !seen.insert(s){return Err(invalid("duplicate schema array value"))}result.push(s.to_owned());}
    Ok(result)
}
fn pattern(s:&str)->Result<regex::Regex,Err>{
    if s.len()>2048{return Err(invalid("schema pattern exceeds budget"))}
    Ok(regex::RegexBuilder::new(s).size_limit(256*1024).build()?)
}
impl<'a> Compiler<'a>{
    fn node(&mut self,s:&Value,depth:usize)->Result<Validator,Err>{
        self.nodes+=1;if self.nodes>MAX_NODES||depth>MAX_DEPTH{return Err(invalid("schema compilation budget exceeded"))}
        if let Some(b)=s.as_bool(){return Ok(Validator{deny:!b,..Default::default()})}
        let m=s.as_object().ok_or_else(||invalid("schema must be object or boolean"))?;
        let mut v=Validator::default();
        let child=|this:&mut Self,s:&Value|this.node(s,depth+1).map(Box::new);
        let children=|this:&mut Self,s:&Value|->Result<Vec<Validator>,Err>{
            let a=s.as_array().filter(|a|!a.is_empty()).ok_or_else(||invalid("schema composition requires nonempty array"))?;
            a.iter().map(|s|this.node(s,depth+1)).collect()
        };
        for(k,x)in m{
            match k.as_str(){
                "$schema"=>if x!="https://json-schema.org/draft/2020-12/schema"&&x!="https://json-schema.org/draft/2020-12/schema#"{return Err(invalid("only JSON Schema 2020-12 is supported"))},
                "$defs"|"definitions"=>{let defs=x.as_object().ok_or_else(||invalid("schema definitions must be object"))?;for s in defs.values(){if !s.is_object()&&!s.is_boolean(){return Err(invalid("invalid schema definition"))}}},
                "$ref"=>{
                    let r=x.as_str().and_then(|s|s.strip_prefix('#')).ok_or_else(||invalid("external schema references denied"))?;
                    if !r.is_empty()&&!r.starts_with('/')||r.contains('%'){return Err(invalid("only local JSON pointer schema references supported"))}
                    if !self.active.insert(r.to_owned()){return Err(invalid("recursive schema references unsupported"))}
                    let target=self.root.pointer(r).ok_or_else(||invalid("unresolved schema reference"))?;
                    let inner=self.node(target,depth+1)?;self.active.remove(r);v.refs.push(inner);
                }
                "title"|"description"|"$comment"|"default"|"examples"|"deprecated"|"readOnly"|"writeOnly"=>{},
                "type"=>if x.is_array(){for k in strings(x)?{v.kinds.push(Kind::parse(&Value::String(k))?)}if v.kinds.is_empty(){return Err(invalid("empty type union"))}}else{v.kinds.push(Kind::parse(x)?)},
                "const"=>v.constant=Some(x.clone()),
                "enum"=>v.enums=Some(x.as_array().filter(|a|!a.is_empty()).ok_or_else(||invalid("enum requires nonempty array"))?.clone()),
                "allOf"=>v.all=children(self,x)?,"anyOf"=>v.any=Some(children(self,x)?),"oneOf"=>v.one=Some(children(self,x)?),"not"=>v.not=Some(child(self,x)?),
                "if"|"then"|"else"=>{},
                "properties"|"dependentSchemas"=>{
                    let map=x.as_object().ok_or_else(||invalid("schema properties must be object"))?;
                    let out=if k=="properties"{&mut v.props}else{&mut v.dependent_schemas};
                    for(n,s)in map{out.insert(n.clone(),self.node(s,depth+1)?);}
                }
                "required"=>v.required=strings(x)?,
                "additionalProperties"=>v.additional=Some(child(self,x)?),
                "propertyNames"=>v.prop_names=Some(child(self,x)?),
                "patternProperties"=>for(p,s)in x.as_object().ok_or_else(||invalid("patternProperties requires object"))?{v.patterns.push((pattern(p)?,self.node(s,depth+1)?));},
                "dependentRequired"=>for(n,s)in x.as_object().ok_or_else(||invalid("dependentRequired requires object"))?{v.dependent.insert(n.clone(),strings(s)?);},
                "items"=>v.items=Some(child(self,x)?),
                "prefixItems"=>v.prefix=children(self,x)?,
                "uniqueItems"=>v.unique=x.as_bool().ok_or_else(||invalid("uniqueItems requires boolean"))?,
                "contains"|"minContains"|"maxContains"|"minItems"|"maxItems"|"minProperties"|"maxProperties"|"minLength"|"maxLength"=>{},
                "pattern"=>v.pattern=Some(pattern(x.as_str().ok_or_else(||invalid("pattern requires string"))?)?),
                "minimum"|"exclusiveMinimum"=>v.lower.push((number(x)?,k=="exclusiveMinimum")),
                "maximum"|"exclusiveMaximum"=>v.upper.push((number(x)?,k=="exclusiveMaximum")),
                "multipleOf"=>{let n=number(x)?;if n.neg||n.coeff==0{return Err(invalid("multipleOf must be positive"))}v.multiple=Some(n);},
                _=>return Err(invalid(&format!("unsupported JSON Schema keyword: {k}")))
            }
        }
        v.prop_bounds=Bounds::read(s,"minProperties","maxProperties")?;v.array_bounds=Bounds::read(s,"minItems","maxItems")?;v.string_bounds=Bounds::read(s,"minLength","maxLength")?;
        if let Some(x)=s.get("contains"){let mut bounds=Bounds::read(s,"minContains","maxContains")?;if bounds.min.is_none(){bounds.min=Some(1)}v.contains=Some((child(self,x)?,bounds));}
        else if s.get("minContains").is_some()||s.get("maxContains").is_some(){return Err(invalid("contains required for contains bounds"))}
        if let Some(x)=s.get("if"){v.conditional=Some((child(self,x)?,s.get("then").map(|s|child(self,s)).transpose()?,s.get("else").map(|s|child(self,s)).transpose()?));}
        else if s.get("then").is_some()||s.get("else").is_some(){return Err(invalid("if required for then/else"))}
        Ok(v)
    }
}
impl Validator{
    pub fn compile(s:&Value)->Result<Self,Err>{
        if serde_json::to_vec(s)?.len()>MAX_BYTES{return Err(invalid("schema exceeds byte budget"))}
        let mut fuel=FUEL;
        validate_numbers(s,&mut fuel).map_err(|_|invalid("schema exceeds numeric or traversal budget"))?;
        Compiler{root:s,nodes:0,active:HashSet::new()}.node(s,0)
    }
    pub fn is_valid(&self,v:&Value)->bool{
        let mut fuel=FUEL;
        validate_numbers(v,&mut fuel).is_ok()&&self.valid(v,&mut fuel).unwrap_or(false)
    }
    fn valid(&self,v:&Value,fuel:&mut usize)->Result<bool,()>{
        *fuel=fuel.checked_sub(1).ok_or(())?;
        if self.deny||!self.kinds.is_empty()&&!self.kinds.iter().any(|k|k.accepts(v)){return Ok(false)}
        if let Some(c)=&self.constant{if !eq(c,v,fuel)?{return Ok(false)}}
        if let Some(a)=&self.enums{let mut hit=false;for c in a{if eq(c,v,fuel)?{hit=true;break}}if !hit{return Ok(false)}}
        for c in self.refs.iter().chain(&self.all){if !c.valid(v,fuel)?{return Ok(false)}}
        if let Some(a)=&self.any{let mut hit=false;for c in a{if c.valid(v,fuel)?{hit=true;break}}if !hit{return Ok(false)}}
        if let Some(a)=&self.one{let mut n=0;for c in a{if c.valid(v,fuel)?{n+=1;if n>1{return Ok(false)}}}if n!=1{return Ok(false)}}
        if let Some(c)=&self.not{if c.valid(v,fuel)?{return Ok(false)}}
        if let Some((c,t,e))=&self.conditional{if let Some(branch)=if c.valid(v,fuel)?{t}else{e}{if !branch.valid(v,fuel)?{return Ok(false)}}}
        if let Some(m)=v.as_object(){
            if !self.prop_bounds.accepts(m.len())||self.required.iter().any(|k|!m.contains_key(k)){return Ok(false)}
            for(k,x)in m{
                *fuel=fuel.checked_sub(1).ok_or(())?;
                if let Some(s)=&self.prop_names{if !s.valid(&Value::String(k.clone()),fuel)?{return Ok(false)}}
                let mut matched=false;
                if let Some(s)=self.props.get(k){matched=true;if !s.valid(x,fuel)?{return Ok(false)}}
                for(p,s)in &self.patterns{*fuel=fuel.checked_sub(1).ok_or(())?;if p.is_match(k){matched=true;if !s.valid(x,fuel)?{return Ok(false)}}}
                if !matched{if let Some(s)=&self.additional{if !s.valid(x,fuel)?{return Ok(false)}}}
                if self.dependent.get(k).is_some_and(|a|a.iter().any(|n|!m.contains_key(n))){return Ok(false)}
                if let Some(s)=self.dependent_schemas.get(k){if !s.valid(v,fuel)?{return Ok(false)}}
            }
        }
        if let Some(a)=v.as_array(){
            if !self.array_bounds.accepts(a.len()){return Ok(false)}
            let mut contained=0;
            for(i,x)in a.iter().enumerate(){
                *fuel=fuel.checked_sub(1).ok_or(())?;
                if let Some(s)=self.prefix.get(i).or(self.items.as_deref()){if !s.valid(x,fuel)?{return Ok(false)}}
                if self.unique{for y in &a[..i]{if eq(x,y,fuel)?{return Ok(false)}}}
                if let Some((s,_))=&self.contains{if s.valid(x,fuel)?{contained+=1;}}
            }
            if self.contains.as_ref().is_some_and(|(_,b)|!b.accepts(contained)){return Ok(false)}
        }
        if let Some(s)=v.as_str(){if !self.string_bounds.accepts(s.chars().count())||self.pattern.as_ref().is_some_and(|p|!p.is_match(s)){return Ok(false)}}
        if v.is_number(){
            let n=number(v).map_err(|_|())?;
            if self.lower.iter().any(|(b,exclusive)|{let c=n.cmp(*b);c==Ordering::Less||*exclusive&&c==Ordering::Equal})||self.upper.iter().any(|(b,exclusive)|{let c=n.cmp(*b);c==Ordering::Greater||*exclusive&&c==Ordering::Equal})||self.multiple.is_some_and(|b|!n.multiple(b)){return Ok(false)}
        }
        Ok(true)
    }
}
// Check numeric domain independently of assertion traversal, including values
// inside ignored properties and negative assertions. No lossy f64 roundtrip.
fn validate_numbers(v:&Value,fuel:&mut usize)->Result<(),()>{
    *fuel=fuel.checked_sub(1).ok_or(())?;
    match v{
        Value::Number(n)=>{Decimal::new(n).map_err(|_|())?;},
        Value::Array(a)=>for x in a{validate_numbers(x,fuel)?;},
        Value::Object(m)=>for x in m.values(){validate_numbers(x,fuel)?;},
        _=>{}
    }
    Ok(())
}
#[cfg(test)]
mod tests{
    use super::*;
    use serde_json::json;
    #[test]fn structural_and_composition(){
        let v=Validator::compile(&json!({"type":"object","properties":{"a":{"$ref":"#/$defs/a"},"b":{"type":"array","prefixItems":[{"type":"string"}],"items":{"type":"integer"},"uniqueItems":true}},"required":["a","b"],"additionalProperties":false,"$defs":{"a":{"oneOf":[{"const":"x"},{"type":"integer","minimum":2}]}}})).unwrap();
        assert!(v.is_valid(&json!({"a":2,"b":["s",1,2]})));
        for bad in [json!({"a":1,"b":[]}),json!({"a":2,"b":["s",1,1.0]}),json!({"a":"x","b":["s",true]}),json!({"a":"x","b":[],"c":1})]{assert!(!v.is_valid(&bad))}
    }
    #[test]fn decimal_boundaries(){
        let v=Validator::compile(&json!({"type":"number","multipleOf":0.1,"minimum":-0.3,"maximum":0.3})).unwrap();
        assert!(v.is_valid(&json!(0.3)));assert!(v.is_valid(&json!(-0.3)));assert!(!v.is_valid(&json!(0.31)));assert!(!v.is_valid(&json!(0.11)));
        let v=Validator::compile(&json!({"minimum":9007199254740993u64})).unwrap();
        assert!(!v.is_valid(&json!(9007199254740992u64)));assert!(!v.is_valid(&json!(9007199254740992.0)));assert!(v.is_valid(&json!(9007199254740993u64)));
        assert!(Validator::compile(&json!({"type":"integer"})).unwrap().is_valid(&json!(1.0)));
        let exact:Value=serde_json::from_str("9007199254740993.0").unwrap();
        assert!(v.is_valid(&exact));
        let v=Validator::compile(&serde_json::from_str(r#"{"const":0.1000000000000000000000000000000000001}"#).unwrap()).unwrap();
        assert!(!v.is_valid(&json!(0.1)));
        assert!(v.is_valid(&serde_json::from_str("0.1000000000000000000000000000000000001").unwrap()));
        let v=Validator::compile(&json!({"not":{"const":0}})).unwrap();
        assert!(!v.is_valid(&serde_json::from_str("1e1000000").unwrap()));
        assert!(!v.is_valid(&serde_json::from_str("12345678901234567890123456789012345678").unwrap()));
    }
    #[test]fn reject_unsupported_and_recursive(){
        for s in [json!({"format":"email"}),json!({"$ref":"https://example.test/schema"}),json!({"$ref":"#"}),json!({"pattern":"(?=a)"}),json!({"items":[{}]})]{assert!(Validator::compile(&s).is_err())}
    }
}
