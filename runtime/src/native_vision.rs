//! Bounded offline image input and Strata's SVE1/GENI contract.
//! The native request gate owns the encoder and inference in sequence. No URL
//! fetches, client paths, Python, or simultaneous GPU readers are required.
use crate::{native_wire::Dialect,progress::{Err,invalid}};
use base64::{Engine as _,engine::general_purpose::STANDARD};
use serde_json::{Value,json};
use sha2::{Digest,Sha256};
use std::{collections::VecDeque,fs,io::{BufRead,BufReader,Read,Write},path::{Path,PathBuf},process::{Child,ChildStdin,Command,Stdio},sync::{Arc,mpsc},time::{Duration,Instant}};

const MAX_IMAGES:usize=4;
const MAX_IMAGE:usize=4*1024*1024;
const MAX_TOTAL:usize=5*1024*1024;
const MAX_PIXELS:u64=20_000_000;
const MAX_EMBED_CACHE:usize=64*1024*1024;
const MAX_EMBED_ENTRIES:usize=8;
const DIM:u32=2048;
const MAGIC:u32=0x31455653;

pub struct Image{bytes:Vec<u8>,ext:&'static str,key:String}
pub struct Input{pub marker:String,images:Vec<Image>}
impl Input{
    pub fn empty(&self)->bool{self.images.is_empty()}
    pub fn len(&self)->usize{self.images.len()}
}
fn be16(b:&[u8])->u16{u16::from_be_bytes([b[0],b[1]])}
fn be32(b:&[u8])->u32{u32::from_be_bytes(b.try_into().unwrap())}
fn le32(b:&[u8])->u32{u32::from_le_bytes(b.try_into().unwrap())}
fn dimensions(bytes:&[u8],mime:&str)->Result<(u32,u32,&'static str),Err>{
    match mime{
        "image/png" if bytes.len()>=33&&bytes.starts_with(b"\x89PNG\r\n\x1a\n")&&be32(&bytes[8..12])==13&&&bytes[12..16]==b"IHDR"=>
            Ok((be32(&bytes[16..20]),be32(&bytes[20..24]),"png")),
        "image/jpeg" if bytes.starts_with(&[0xff,0xd8])=>{
            let mut i=2;
            while i<bytes.len(){
                if bytes[i]!=0xff{break}
                while i<bytes.len()&&bytes[i]==0xff{i+=1}
                let Some(&mark)=bytes.get(i)else{break};i+=1;
                if matches!(mark,0xd9|0xda){break}
                if mark==0x01||(0xd0..=0xd7).contains(&mark){continue}
                let Some(h)=bytes.get(i..i+2)else{break};let n=be16(h) as usize;
                if n<2||i+n>bytes.len(){break}
                if matches!(mark,0xc0|0xc1|0xc2|0xc3|0xc5|0xc6|0xc7|0xc9|0xca|0xcb|0xcd|0xce|0xcf)&&n>=8{
                    return Ok((be16(&bytes[i+5..i+7]) as u32,be16(&bytes[i+3..i+5]) as u32,"jpg"))
                }
                i+=n;
            }
            Err(invalid("invalid JPEG frame dimensions"))
        }
        _=>Err(invalid("only inline PNG and JPEG images are supported"))
    }
}
fn image(mime:&str,data:&str)->Result<Image,Err>{
    if data.is_empty()||data.len()>4*MAX_IMAGE.div_ceil(3){return Err(invalid("image exceeds 4 MiB or is empty"))}
    let bytes=STANDARD.decode(data).map_err(|_|invalid("invalid image base64"))?;
    if bytes.len()>MAX_IMAGE{return Err(invalid("image exceeds 4 MiB"))}
    let (w,h,ext)=dimensions(&bytes,mime)?;
    if w==0||h==0||w>8192||h>8192||w as u64*h as u64>MAX_PIXELS{return Err(invalid("image dimensions exceed decode budget"))}
    let key=format!("{:x}",Sha256::digest(&bytes));Ok(Image{bytes,ext,key})
}
fn data_url(s:&str)->Result<Image,Err>{
    let (head,data)=s.strip_prefix("data:").and_then(|s|s.split_once(',')).ok_or_else(||invalid("offline vision requires a data: image; remote URLs and paths are not accepted"))?;
    let mime=head.strip_suffix(";base64").ok_or_else(||invalid("base64 data URL required"))?;
    image(mime,data)
}
impl Input{
    fn push(&mut self,p:&Value,d:Dialect)->Result<(),Err>{
        if self.images.len()>=MAX_IMAGES{return Err(invalid("at most four images per request"))}
        let im=match d{
            Dialect::Chat=>data_url(p["image_url"]["url"].as_str().ok_or_else(||invalid("image_url.url required"))?)?,
            Dialect::Responses=>data_url(p["image_url"].as_str().ok_or_else(||invalid("input_image data URL required"))?)?,
            Dialect::Messages=>{
                let s=&p["source"];
                if s["type"]!="base64"{return Err(invalid("Messages image requires inline base64 source"))}
                image(s["media_type"].as_str().ok_or_else(||invalid("image media_type required"))?,s["data"].as_str().ok_or_else(||invalid("image data required"))?)?
            }
        };
        if self.images.iter().map(|x|x.bytes.len()).sum::<usize>()+im.bytes.len()>MAX_TOTAL{return Err(invalid("total decoded image budget exceeded"))}
        self.images.push(im);Ok(())
    }
    fn blocks(&mut self,value:&mut Value,d:Dialect,enabled:bool)->Result<(),Err>{
        let Some(a)=value.as_array_mut()else{return Ok(())};
        for p in a{
            let kind=p["type"].as_str().unwrap_or("");
            let is_image=kind==match d{Dialect::Chat=>"image_url",Dialect::Messages=>"image",Dialect::Responses=>"input_image"};
            if is_image{
                if !enabled{return Err(invalid("vision is not configured"))}
                self.push(p,d)?;
                *p=json!({"type":if d==Dialect::Responses{"input_text"}else{"text"},"text":self.marker});
            }else if d==Dialect::Messages&&kind=="tool_result"{
                self.blocks(&mut p["content"],d,enabled)?;
            }
        }
        Ok(())
    }
}
// Only recognized message/image locations are transformed, never arbitrary JSON
// arguments. The unpredictable per-request marker is not exposed to the caller.
pub fn normalize(d:Dialect,b:&mut Value,enabled:bool)->Result<Input,Err>{
    let mut input=Input{marker:format!("\u{1}qwen-image-{}\u{1}",uuid::Uuid::new_v4().simple()),images:vec![]};
    let key=if d==Dialect::Responses{"input"}else{"messages"};
    if let Some(a)=b[key].as_array_mut(){
        for m in a{
            if matches!(m["role"].as_str(),Some("user"|"tool")){
                input.blocks(&mut m["content"],d,enabled)?;
            }else if d==Dialect::Responses&&m["type"]=="function_call_output"{
                input.blocks(&mut m["output"],d,enabled)?;
            }
        }
    }
    Ok(input)
}
pub fn expand(ids:&[u32],counts:&[usize],start:u32,pad:u32,end:u32)->Result<Vec<u32>,Err>{
    let mut result=Vec::with_capacity(ids.len()+counts.iter().sum::<usize>());
    let mut n=0;
    for (i,id) in ids.iter().enumerate(){
        if *id==pad{
            if i==0||ids.get(i-1)!=Some(&start)||ids.get(i+1)!=Some(&end){return Err(invalid("unexpected image pad in prompt"))}
            let count=*counts.get(n).filter(|c|**c>0).ok_or_else(||invalid("image marker count mismatch"))?;
            result.extend(std::iter::repeat_n(pad,count));n+=1;
        }else{result.push(*id)}
    }
    if n!=counts.len(){return Err(invalid("missing image marker"))}
    Ok(result)
}

#[derive(Clone)]
pub struct Config{exe:PathBuf,projector:PathBuf,model:PathBuf,root:PathBuf,max_tokens:usize,threads:usize,gpu:bool}
impl Config{
    pub fn load(v:&Value,root:&Path)->Result<Option<Self>,Err>{
        let c=&v["vision"];if c.is_null(){return Ok(None)}
        let file=|name:&str|->Result<PathBuf,Err>{
            let p=fs::canonicalize(c[name].as_str().ok_or_else(||invalid("vision file path required"))?)?;
            if !p.is_file(){return Err(invalid("vision asset is not a file"))}Ok(p)
        };
        let a=v["args"].as_array().ok_or_else(||invalid("engine args required"))?;
        let model=a.iter().position(|x|x=="--model").and_then(|i|a.get(i+1)).and_then(Value::as_str).ok_or_else(||invalid("vision text model required"))?;
        let model=fs::canonicalize(model)?;if !model.is_file(){return Err(invalid("vision text model not found"))}
        let max_tokens=c["max_tokens"].as_u64().filter(|n|(49..=1024).contains(n)).unwrap_or(512) as usize;
        let threads=c["cpu_threads"].as_u64().filter(|n|(1..=16).contains(n)).unwrap_or(4) as usize;
        let root=fs::canonicalize(root)?;
        if root.to_string_lossy().chars().any(char::is_whitespace){return Err(invalid("vision IPC cache path must not contain whitespace"))}
        Ok(Some(Self{exe:file("exe")?,projector:file("mmproj")?,model,root,max_tokens,threads,gpu:c["gpu"]==true}))
    }
    pub fn cleanup_abandoned(&self)->Result<(),Err>{
        // Called only after this backend successfully binds its listening socket.
        for entry in fs::read_dir(&self.root)?{
            let entry=entry?;let name=entry.file_name();let name=name.to_string_lossy();
            if name.strip_prefix("vision-job-").is_some_and(|s|s.len()==32&&s.bytes().all(|b|b.is_ascii_hexdigit()))&&entry.file_type()?.is_dir()&&!entry.file_type()?.is_symlink(){
                fs::remove_dir_all(entry.path())?;
            }
        }Ok(())
    }
}
fn wire_path(p:&Path)->Result<&str,Err>{
    let s=p.to_str().ok_or_else(||invalid("invalid vision path"))?;
    let s=s.strip_prefix(r"\\?\").unwrap_or(s);
    if s.chars().any(|c|c.is_whitespace()||c=='\0'){return Err(invalid("invalid vision IPC path"))}
    Ok(s)
}
struct Work(PathBuf);
impl Work{
    fn new(c:&Config)->Result<Self,Err>{let p=c.root.join(format!("vision-job-{}",uuid::Uuid::new_v4().simple()));fs::create_dir(&p)?;Ok(Self(p))}
}
impl Drop for Work{fn drop(&mut self){let _=fs::remove_dir_all(&self.0);}}
struct Reader{child:Child,input:ChildStdin,lines:mpsc::Receiver<String>}
impl Drop for Reader{
    fn drop(&mut self){
        // A hung or cancelled native image decoder must not retain VRAM.
        if self.child.try_wait().ok().flatten().is_none(){let _=self.child.kill();let _=self.child.wait();}
    }
}
impl Reader{
    fn start(c:&Config,gpu:bool,cancel:&impl Fn()->bool)->Result<Self,Err>{
        let mut cmd=Command::new(&c.exe);
        cmd.arg("--mmproj").arg(&c.projector).arg("--model").arg(&c.model)
            .args(["--threads",&c.threads.to_string(),"--max-tokens",&c.max_tokens.to_string()])
            .current_dir(c.exe.parent().unwrap()).stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::null());
        if gpu{cmd.arg("--gpu");}else{cmd.env("CUDA_VISIBLE_DEVICES","-1").env("HIP_VISIBLE_DEVICES","-1");}
        #[cfg(windows)]{use std::os::windows::process::CommandExt;cmd.creation_flags(0x08000000);}
        let mut child=cmd.spawn()?;
        let input=child.stdin.take().ok_or_else(||invalid("vision stdin unavailable"))?;
        let output=child.stdout.take().ok_or_else(||invalid("vision stdout unavailable"))?;
        let (tx,lines)=mpsc::sync_channel(16);
        std::thread::spawn(move||for line in BufReader::new(output).lines(){match line{Ok(s)=>if tx.send(s).is_err(){break},Err(_)=>break}});
        let reader=Self{child,input,lines};let line=reader.line(cancel,Duration::from_secs(60))?;
        if line.split_whitespace().take(2).collect::<Vec<_>>()!=["READY","2048"]{return Err(invalid("vision encoder not ready or wrong embedding dimension"))}
        Ok(reader)
    }
    fn line(&self,cancel:&impl Fn()->bool,timeout:Duration)->Result<String,Err>{
        let end=Instant::now()+timeout;
        loop{if cancel(){return Err(invalid("vision cancelled"))}if Instant::now()>=end{return Err(invalid("vision encoder timeout"))}
            match self.lines.recv_timeout(Duration::from_millis(100)){
                Ok(s)=>return Ok(s),Err(mpsc::RecvTimeoutError::Timeout)=>{},Err(_)=>return Err(invalid("vision encoder disconnected"))
            }
        }
    }
    fn encode(&mut self,im:&Image,w:&Work,c:&Config,cancel:&impl Fn()->bool)->Result<Embedding,Err>{
        let img=w.0.join(format!("input.{}",im.ext));let output=w.0.join("encoded.sve");
        fs::write(&img,&im.bytes)?;
        if output.exists(){fs::remove_file(&output)?;}
        writeln!(self.input,"ENC {} {}",wire_path(&img)?,wire_path(&output)?)?;self.input.flush()?;
        let line=self.line(cancel,Duration::from_secs(120))?;
        let fields:Vec<_>=line.split_whitespace().collect();
        if fields.len()<4||fields[0]!="OK"{return Err(invalid("vision encoder refused image"))}
        let declared=fields[1].parse::<usize>()?;
        let length=fs::metadata(&output)?.len();
        let max=(20+c.max_tokens*DIM as usize*4) as u64;
        if length<20||length>max{return Err(invalid("vision embedding exceeds budget"))}
        let mut bytes=Vec::with_capacity(length as usize);
        fs::File::open(&output)?.take(max+1).read_to_end(&mut bytes)?;
        let tokens=validate_sve(&bytes,c.max_tokens)?;
        if tokens!=declared{return Err(invalid("vision token count mismatch"))}
        fs::remove_file(&img)?;fs::remove_file(&output)?;
        Ok(Embedding{key:im.key.clone(),tokens,bytes:Arc::new(bytes)})
    }
}
fn validate_sve(b:&[u8],max:usize)->Result<usize,Err>{
    if b.len()<20||le32(&b[..4])!=MAGIC{return Err(invalid("invalid SVE1 signature"))}
    let n=le32(&b[4..8]) as usize;let nx=le32(&b[8..12]) as usize;let ny=le32(&b[12..16]) as usize;
    if n==0||n>max||nx.checked_mul(ny)!=Some(n)||le32(&b[16..20])!=DIM||20+n*DIM as usize*4!=b.len(){return Err(invalid("invalid SVE1 dimensions"))}
    if b[20..].chunks_exact(4).any(|x|!f32::from_le_bytes(x.try_into().unwrap()).is_finite()){return Err(invalid("non-finite vision embedding"))}
    Ok(n)
}
#[derive(Clone)]
struct Embedding{key:String,tokens:usize,bytes:Arc<Vec<u8>>}
#[derive(Default)]
pub struct Cache{entries:VecDeque<Embedding>}
impl Cache{
    fn get(&mut self,key:&str)->Option<Embedding>{let i=self.entries.iter().position(|x|x.key==key)?;let e=self.entries.remove(i)?;self.entries.push_front(e.clone());Some(e)}
    fn put(&mut self,e:Embedding){
        self.entries.retain(|x|x.key!=e.key);self.entries.push_front(e);
        while self.entries.len()>MAX_EMBED_ENTRIES||self.entries.iter().map(|e|e.bytes.len()).sum::<usize>()>MAX_EMBED_CACHE{self.entries.pop_back();}
    }
    pub fn encode(&mut self,c:&Config,input:&Input,allow_gpu:bool,cancel:&impl Fn()->bool)->Result<Encoded,Err>{
        if input.empty(){return Err(invalid("empty vision batch"))}
        let work=Work::new(c)?;
        let mut rows=vec![];let mut reader=None;let mut hits=0;let mut gpu=c.gpu&&allow_gpu;let mut mode="cache";
        for im in &input.images{
            if cancel(){return Err(invalid("vision cancelled"))}
            if let Some(e)=self.get(&im.key){hits+=1;rows.push(e);continue}
            let e=loop{
                if reader.is_none(){
                    match Reader::start(c,gpu,cancel){Ok(r)=>reader=Some(r),Err(e) if gpu&&!cancel()=>{eprintln!("[vision] GPU startup failed: {e}; using CPU");gpu=false;continue},Err(e)=>return Err(e)}
                }
                match reader.as_mut().unwrap().encode(im,&work,c,cancel){
                    Ok(e)=>{mode=if gpu{"gpu"}else{"cpu"};break e},
                    Err(e) if gpu&&!cancel()=>{eprintln!("[vision] GPU encode failed: {e}; using CPU");reader=None;gpu=false;continue},
                    Err(e)=>return Err(e)
                }
            };
            self.put(e.clone());rows.push(e);
        }
        // The GPU encoder is gone before the text engine is loaded or used.
        drop(reader);
        let path=work.0.join("combined.sve");let mut f=fs::OpenOptions::new().create_new(true).write(true).open(&path)?;
        for r in &rows{f.write_all(&r.bytes)?;}f.flush()?;drop(f);
        let counts=rows.iter().map(|r|r.tokens).collect();
        let keys=rows.iter().map(|r|&r.key[..16]).collect::<Vec<_>>().join(",");
        Ok(Encoded{_work:work,path,counts,keys,hits,mode})
    }
}
pub struct Encoded{_work:Work,pub path:PathBuf,pub counts:Vec<usize>,pub keys:String,pub hits:usize,pub mode:&'static str}

#[cfg(test)]
mod tests{
    use super::*;
    fn png(w:u32,h:u32)->String{
        let mut b=b"\x89PNG\r\n\x1a\n\0\0\0\rIHDR".to_vec();b.extend(w.to_be_bytes());b.extend(h.to_be_bytes());b.extend([8,2,0,0,0,0,0,0,0]);STANDARD.encode(b)
    }
    #[test]fn inline_dialects_and_limits(){
        let p=png(224,224);let url=format!("data:image/png;base64,{p}");
        let mut chat=json!({"messages":[{"role":"user","content":[{"type":"text","text":"x"},{"type":"image_url","image_url":{"url":url}}]}]});
        let mut msg=json!({"messages":[{"role":"user","content":[{"type":"image","source":{"type":"base64","media_type":"image/png","data":p}}]}]});
        let mut rsp=json!({"input":[{"role":"user","content":[{"type":"input_image","image_url":url}]}]});
        for (d,v) in [(Dialect::Chat,&mut chat),(Dialect::Messages,&mut msg),(Dialect::Responses,&mut rsp)]{
            let r=normalize(d,v,true).unwrap();assert_eq!(r.len(),1);assert!(v.to_string().contains("qwen-image-"));
        }
        assert!(image("image/png",&png(65536,65536)).is_err());assert!(data_url("https://example.org/a.png").is_err());
        assert!(image("image/jpeg",&p).is_err());assert!(image("image/png","@@@@").is_err());
        let mut x=json!({"messages":[{"role":"user","content":[{"type":"image_url","image_url":{"url":url}}]}]});assert!(normalize(Dialect::Chat,&mut x,false).is_err());
    }
    #[test]fn markers_and_sve(){
        assert_eq!(expand(&[1,2,3,4,9,2,3,4],&[3,2],2,3,4).unwrap(),vec![1,2,3,3,3,4,9,2,3,3,4]);
        assert!(expand(&[1,3],&[1],2,3,4).is_err());assert!(expand(&[2,3,4],&[],2,3,4).is_err());
        let mut b=vec![];for n in [MAGIC,1,1,1,DIM]{b.extend(n.to_le_bytes())}b.resize(20+DIM as usize*4,0);
        assert_eq!(validate_sve(&b,512).unwrap(),1);b[20..24].copy_from_slice(&f32::NAN.to_le_bytes());assert!(validate_sve(&b,512).is_err());
    }
}

