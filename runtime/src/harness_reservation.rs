//! Opt-in cross-entrypoint reservation for the existing local harness lease.
//! This is admission control between cooperating local processes, not an
//! authentication boundary against an administrator who can read private files.
use axum::http::HeaderMap;
use sha2::{Digest,Sha256};
use std::{fs,io::{self,Read},path::{Path,PathBuf}};
use crate::progress::{Err,invalid};

pub const OWNER_HEADER:&str="x-qwen-harness-lease";
pub const GATEWAY_HEADER:&str="x-qwen-gateway-token";
const LIMIT:usize=96;

pub fn validate(path:&Path)->Result<(),Err>{
    if !path.is_absolute()||path.file_name().is_none_or(|n|n!="harness-live.lock"){
        return Err(invalid("invalid harness lease path"));
    }
    let parent=path.parent().ok_or_else(||invalid("missing harness lease parent"))?;
    if !parent.is_dir()||fs::symlink_metadata(parent)?.file_type().is_symlink(){
        return Err(invalid("invalid harness lease parent"));
    }
    Ok(())
}
pub fn identity(path:&Path)->Result<String,Err>{
    validate(path)?;
    let canonical=fs::canonicalize(path.parent().ok_or_else(||invalid("missing harness lease parent"))?)?.join("harness-live.lock");
    Ok(format!("{:x}",Sha256::digest(canonical.to_string_lossy().as_bytes())))
}
enum Reservation{Free,Held(Vec<u8>),Invalid}
fn owner_token(b:&[u8])->bool{
    (36..=LIMIT).contains(&b.len())&&b.iter().all(|c|c.is_ascii_alphanumeric()||*c==b'-')
}
fn state(path:Option<&Path>)->Reservation{
    let Some(path)=path else{return Reservation::Free};
    let m=match fs::symlink_metadata(path){
        Ok(m)=>m,
        Err(e)if e.kind()==io::ErrorKind::NotFound=>return if path.parent().is_some_and(Path::is_dir){Reservation::Free}else{Reservation::Invalid},
        Err(_)=>return Reservation::Invalid,
    };
    if !m.is_file()||m.file_type().is_symlink()||m.len()>LIMIT as u64{return Reservation::Invalid}
    let mut b=Vec::new();
    if fs::File::open(path).and_then(|f|f.take((LIMIT+1)as u64).read_to_end(&mut b)).is_err()||!owner_token(&b){
        return Reservation::Invalid
    }
    Reservation::Held(b)
}
fn single<'a>(headers:&'a HeaderMap,name:&str)->Option<&'a [u8]>{
    let mut values=headers.get_all(name).iter();
    let value=values.next()?;
    if values.next().is_some(){return None}
    Some(value.as_bytes())
}
fn same(a:&[u8],b:&[u8])->bool{
    a.len()==b.len()&&a.iter().zip(b).fold(0u8,|x,(l,r)|x|(l^r))==0
}
pub fn gateway(path:Option<&Path>,headers:&HeaderMap,local:bool)->bool{
    match state(path){
        Reservation::Free=>true,
        Reservation::Held(token)=>local&&single(headers,OWNER_HEADER).is_some_and(|v|same(v,&token)),
        Reservation::Invalid=>false
    }
}
pub fn internal_control(headers:&HeaderMap,secret:Option<&str>)->bool{
    secret.is_some_and(|s|s.len()>=32&&single(headers,"x-qwen-thermal-token").is_some_and(|v|same(v,s.as_bytes())))
}
pub fn private_gateway(headers:&HeaderMap,secret:&str)->bool{
    secret.len()>=32&&single(headers,GATEWAY_HEADER).is_some_and(|v|same(v,secret.as_bytes()))
}
pub fn native(path:Option<&Path>,headers:&HeaderMap,private_gateway_token:&str)->bool{
    match state(path){
        Reservation::Free=>true,
        // The public gateway already checked the owner after taking its
        // inference mutex. Keep its internally authenticated continuation
        // requests valid, while blocking every untrusted direct backend call.
        Reservation::Held(_)=>private_gateway(headers,private_gateway_token),
        Reservation::Invalid=>false
    }
}
pub fn configured(value:&serde_json::Value)->Result<Option<PathBuf>,Err>{
    if value.is_null(){return Ok(None)}
    let path=PathBuf::from(value.as_str().ok_or_else(||invalid("invalid harness lease setting"))?);
    validate(&path)?;Ok(Some(path))
}

#[cfg(test)]
mod tests{
    use super::*;
    struct Fixture(PathBuf);
    impl Fixture{
        fn new()->Self{let p=std::env::temp_dir().join(format!("qwen-reservation-{}",uuid::Uuid::new_v4().simple()));fs::create_dir(&p).unwrap();Self(p)}
        fn path(&self)->PathBuf{self.0.join("harness-live.lock")}
    }
    impl Drop for Fixture{fn drop(&mut self){let _=fs::remove_file(self.path());let _=fs::remove_dir(&self.0);}}
    #[test]fn reserved_owner_only_and_release(){
        let f=Fixture::new();let p=f.path();validate(&p).unwrap();
        let mut headers=HeaderMap::new();
        assert!(gateway(Some(&p),&headers,true));
        assert!(native(Some(&p),&headers,"s".repeat(64).as_str()));
        let token="1234-0123456789abcdef0123456789abcdef";
        fs::write(&p,token).unwrap();
        assert!(!gateway(Some(&p),&headers,true));
        assert!(!native(Some(&p),&headers,"s".repeat(64).as_str()));
        headers.insert(OWNER_HEADER,token.parse().unwrap());
        assert!(gateway(Some(&p),&headers,true));
        assert!(!gateway(Some(&p),&headers,false));
        assert!(!native(Some(&p),&headers,"s".repeat(64).as_str()));
        let secret="s".repeat(64);headers.insert(GATEWAY_HEADER,secret.parse().unwrap());
        assert!(native(Some(&p),&headers,&secret));
        headers.append(OWNER_HEADER,token.parse().unwrap());
        assert!(!gateway(Some(&p),&headers,true));
        headers.append(GATEWAY_HEADER,secret.parse().unwrap());
        assert!(!native(Some(&p),&headers,&secret));
        fs::remove_file(&p).unwrap();assert!(gateway(Some(&p),&HeaderMap::new(),true));
    }
    #[test]fn invalid_or_missing_directory_fails_closed(){
        let f=Fixture::new();let p=f.path();let h=HeaderMap::new();
        for bytes in [b"".as_slice(),b"1234".as_slice(),&[b'x';97],b"bad header\r\nbad header 1234567890123456789"]{
            fs::write(&p,bytes).unwrap();
            assert!(!gateway(Some(&p),&h,true));
            assert!(!native(Some(&p),&h,&"s".repeat(64)));
        }
        fs::remove_file(&p).unwrap();fs::remove_dir(&f.0).unwrap();
        assert!(!gateway(Some(&p),&h,true));
        assert!(gateway(None,&h,true));
    }
}
