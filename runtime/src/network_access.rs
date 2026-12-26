//! Portable guest listener, independent of GPU/model policy and the legacy
//! exact-client LAN ingress. Never treat a forwarding header as a socket peer.
use crate::progress::{Err,invalid};
use axum::http::{header,HeaderMap,Method,Request};
use serde::{Deserialize,Serialize};
use sha2::{Digest,Sha256};
use std::{collections::HashSet,net::{IpAddr,Ipv4Addr,Ipv6Addr,SocketAddr}};

const PROXY_HEADER:&str="x-qwen-proxy-token";
#[derive(Debug,Clone,Default,Serialize,Deserialize,PartialEq,Eq)]
#[serde(tag="mode",rename_all="snake_case",deny_unknown_fields)]
pub(crate) enum Access{
    #[default]
    Local,
    TrustedNetwork{bind:IpAddr,port:u16,allowed_subnets:Vec<String>,hosts:Vec<String>},
    // The reverse proxy must authenticate clients, terminate TLS, strip
    // the inbound credential header and insert its own random capability.
    // Only its digest belongs in the operator's configuration.
    ReverseProxy{port:u16,hosts:Vec<String>,proxy_token_sha256:String},
}

#[derive(Debug,Clone,Copy)]
struct Subnet{network:IpAddr,prefix:u8}
impl Subnet{
    fn parse(s:&str)->Result<Self,Err>{
        let (ip,bits)=s.split_once('/').ok_or_else(||invalid("CIDR prefix required"))?;
        let network:IpAddr=ip.parse()?;let prefix:u8=bits.parse()?;
        let n=Self{network,prefix};
        // Permit private/overlay networks, including narrower subdivisions.
        // Reject public networks, /0, link-local and IPv4 mapped aliases.
        let within=match network{
            IpAddr::V4(a)=>{
                let v=u32::from(a);
                (prefix>=8&&v>>24==10)||(prefix>=12&&v>>20==0xac1)||
                (prefix>=16&&v>>16==0xc0a8)||(prefix>=10&&v>>22==0x191)
            }
            IpAddr::V6(a)=>prefix>=7&&(u128::from(a)>>121)==0x7e,
        };
        if !within||!n.canonical(){return Err(invalid("guest CIDR must be a canonical private/VPN subnet"))}
        Ok(n)
    }
    fn canonical(self)->bool{
        match self.network{
            IpAddr::V4(a)=>self.prefix<=32&&(self.prefix==32||u32::from(a)&(u32::MAX>>self.prefix)==0),
            IpAddr::V6(a)=>self.prefix<=128&&(self.prefix==128||u128::from(a)&(u128::MAX>>self.prefix)==0),
        }
    }
    fn contains(self,ip:IpAddr)->bool{
        match(self.network,ip){
            (IpAddr::V4(a),IpAddr::V4(b))=>{
                let mask=u32::MAX<<(32-self.prefix);
                let v=u32::from(b);let host=v&!mask;
                // Network and directed broadcast are not usable peers for
                // ordinary subnets; /31 point-to-point and /32 are allowed.
                (u32::from(a)&mask)==(v&mask)&&(self.prefix>=31||host!=0&&host!=!mask)
            },
            (IpAddr::V6(a),IpAddr::V6(b))=>u128::from(a)>>(128-self.prefix)==u128::from(b)>>(128-self.prefix),
            _=>false
        }
    }
}
fn one<'a>(h:&'a HeaderMap,name:&str)->Option<&'a str>{
    let all=h.get_all(name);let mut it=all.iter();
    let v=it.next()?.to_str().ok()?;
    it.next().is_none().then_some(v)
}
fn hex64(s:&str)->bool{s.len()==64&&s.bytes().all(|b|b.is_ascii_digit()||(b'a'..=b'f').contains(&b))}
fn same(a:&[u8],b:&[u8])->bool{a.len()==b.len()&&a.iter().zip(b).fold(0u8,|v,(a,b)|v|(a^b))==0}

fn exact_host(s:&str)->bool{
    // Host names or literal IPv4/IPv6 addresses, with optional port.
    // No wildcard, userinfo, path, whitespace or arbitrary URI scheme.
    if s.is_empty()||s.len()>260||!s.is_ascii()||s.bytes().any(|b|b.is_ascii_whitespace()||b"/\\@?#%*".contains(&b)){return false}
    let Ok(a)=s.parse::<axum::http::uri::Authority>() else{return false};
    if a.as_str()!=s||a.port().is_some()&&a.port_u16().is_none()||a.port_u16()==Some(0){return false}
    let h=a.host();
    if h.starts_with('[')&&h.ends_with(']'){return h[1..h.len()-1].parse::<Ipv6Addr>().is_ok()}
    if h.parse::<Ipv4Addr>().is_ok(){return true}
    h.split('.').all(|l|!l.is_empty()&&l.len()<=63&&!l.starts_with('-')&&!l.ends_with('-')&&l.bytes().all(|b|b.is_ascii_alphanumeric()||b==b'-'))
}

#[derive(Clone)]
pub(crate) struct Listener{
    address:SocketAddr,
    hosts:HashSet<String>,
    subnets:Vec<Subnet>,
    proxy_digest:Option<String>,
}
impl Access{
    pub(crate) fn listener(&self,admin_port:u16,backend_port:u16)->Result<Option<Listener>,Err>{
        let (address,hosts,subnets,proxy_digest)=match self{
            Self::Local=>return Ok(None),
            Self::TrustedNetwork{bind,port,allowed_subnets,hosts}=>{
                if allowed_subnets.is_empty()||allowed_subnets.len()>64{return Err(invalid("private/VPN peer allowlist required"))}
                let ranges=allowed_subnets.iter().map(|s|Subnet::parse(s)).collect::<Result<Vec<_>,_>>()?;
                if !bind.is_unspecified()&&!ranges.iter().any(|r|r.contains(*bind)){return Err(invalid("guest bind must belong to an allowed private/VPN subnet"))}
                (SocketAddr::new(*bind,*port),hosts,ranges,None)
            },
            Self::ReverseProxy{port,hosts,proxy_token_sha256}=>{
                if !hex64(proxy_token_sha256){return Err(invalid("invalid reverse proxy capability digest"))}
                (SocketAddr::from((Ipv4Addr::LOCALHOST,*port)),hosts,vec![],Some(proxy_token_sha256.clone()))
            }
        };
        if address.port()<1024||[admin_port,backend_port].contains(&address.port()){return Err(invalid("guest port must be distinct from internal ports"))}
        if hosts.is_empty()||hosts.len()>32||hosts.iter().any(|s|!exact_host(s)){return Err(invalid("exact guest Host allowlist required"))}
        // For directly connected guests only accept authorities with the
        // actual guest port. Reverse proxies use the external HTTPS port.
        if proxy_digest.is_none()&&hosts.iter().any(|s|s.parse::<axum::http::uri::Authority>().ok().and_then(|a|a.port_u16())!=Some(address.port())){
            return Err(invalid("direct guest Host must include its listener port"))
        }
        let allowed:HashSet<_>=hosts.iter().map(|h|h.to_ascii_lowercase()).collect();
        if allowed.len()!=hosts.len(){return Err(invalid("duplicate guest Host"))}
        Ok(Some(Listener{address,hosts:allowed,subnets,proxy_digest}))
    }
}
impl Listener{
    pub(crate) fn address(&self)->SocketAddr{self.address}
    pub(crate) fn authorize<B>(&self,peer:SocketAddr,r:&Request<B>)->bool{
        // In reverse proxy mode the local socket and a high-entropy
        // capability are required. X-Forwarded-For never grants authority.
        if let Some(want)=&self.proxy_digest{
            if peer.ip()!=IpAddr::V4(Ipv4Addr::LOCALHOST){return false}
            let Some(token)=one(r.headers(),PROXY_HEADER).filter(|s|hex64(s)) else{return false};
            let digest=format!("{:x}",Sha256::digest(token.as_bytes()));
            if !same(want.as_bytes(),digest.as_bytes()){return false}
        }else{
            let ip=match peer.ip(){IpAddr::V6(a)=>a.to_ipv4_mapped().map(IpAddr::V4).unwrap_or(peer.ip()),a=>a};
            if !self.subnets.iter().any(|n|n.contains(ip)){return false}
        }
        let Some(host)=one(r.headers(),"host") else{return false};
        if !self.hosts.contains(&host.to_ascii_lowercase()){return false}
        if r.headers().contains_key(header::ORIGIN){
            let scheme=if self.proxy_digest.is_some(){"https"}else{"http"};
            if one(r.headers(),"origin")!=Some(format!("{scheme}://{host}").as_str()){return false}
        }
        !r.headers().get_all("sec-fetch-site").iter().any(|v|v.as_bytes().eq_ignore_ascii_case(b"cross-site"))
    }
}
#[derive(Clone,Copy,Debug,PartialEq,Eq)]
pub(crate) enum Route{Denied,Forward,EmptyProgress}
pub(crate) fn route(method:&Method,path:&str,query:bool,assets:&HashSet<String>)->Route{
    if !path.starts_with('/')||path.contains("//")||path.contains(['%','\\','#'])||path.split('/').any(|p|matches!(p,"."|"..")){
        return Route::Denied
    }
    if *method==Method::GET||*method==Method::HEAD{
        if path=="/qwen/progress.js"&&!query{return Route::EmptyProgress}
        if !query&&(matches!(path,"/health"|"/v1/models"|"/models"|"/props")||
            path.strip_prefix("/v1/models/").is_some_and(safe_id)){return Route::Forward}
        if path=="/"||path=="/chat"||path=="/chat/"||path.strip_prefix("/chat/").is_some_and(|s|safe_id(s.trim_end_matches('/'))){
            return Route::Forward
        }
        let public_asset=path.starts_with("/_app/")||(path.matches('/').count()==1&&
            matches!(path.rsplit('.').next(),Some("png"|"svg"|"ico"|"webmanifest"|"js"|"css"|"woff"|"woff2"|"wasm")));
        if public_asset&&assets.contains(path){return Route::Forward}
    }
    if *method==Method::POST&&!query&&matches!(path,
        "/v1/chat/completions"|"/v1/messages"|"/v1/responses"|"/v1/messages/count_tokens"|"/v1/responses/input_tokens"){
        return Route::Forward
    }
    Route::Denied
}
fn safe_id(s:&str)->bool{!s.is_empty()&&s.len()<=128&&s.bytes().all(|b|b.is_ascii_alphanumeric()||b"-_.".contains(&b))}
pub(crate) fn strip_internal(headers:&mut HeaderMap){
    let names:Vec<_>=headers.keys().filter(|k|k.as_str().starts_with("x-qwen-")||matches!(k.as_str(),"authorization"|"cookie"|"forwarded")||k.as_str().starts_with("x-forwarded-")).cloned().collect();
    for n in names{headers.remove(n);}
}

#[cfg(test)]
mod tests{
    use super::*;
    #[test]fn flexible_private_cidrs_are_canonical(){
        for (cidr,yes,no) in [("10.32.0.0/16","10.32.4.8","10.33.0.1"),("172.20.0.0/20","172.20.15.254","172.20.16.1"),("100.64.0.0/10","100.100.1.2","100.128.0.1"),("fd12:3456::/48","fd12:3456::1234","fd12:3457::1")]{
            let r=Subnet::parse(cidr).unwrap();assert!(r.contains(yes.parse().unwrap()));assert!(!r.contains(no.parse().unwrap()));
        }
        for s in ["0.0.0.0/0","8.8.8.8/32","192.168.1.1/24","10.0.0.0/7","100.0.0.0/8","::/0","fc00::/129","127.0.0.1/32"]{assert!(Subnet::parse(s).is_err(),"{s}");}
        let n=Subnet::parse("192.168.0.0/23").unwrap();
        assert!(n.contains("192.168.0.255".parse().unwrap()));
        assert!(!n.contains("192.168.1.255".parse().unwrap()));
    }
    fn request(host:&str,origin:Option<&str>)->Request<()>{
        let mut b=Request::builder().header("Host",host);if let Some(o)=origin{b=b.header("Origin",o)}b.body(()).unwrap()
    }
    #[test]fn subnet_and_host_not_forwarded_identity(){
        let a=Access::TrustedNetwork{bind:"0.0.0.0".parse().unwrap(),port:8090,allowed_subnets:vec!["10.0.0.0/8".into(),"100.64.0.0/10".into()],hosts:vec!["qwen.local:8090".into()]};
        let l=a.listener(8091,18090).unwrap().unwrap();
        let r=request("qwen.local:8090",Some("http://qwen.local:8090"));
        assert!(l.authorize("10.2.0.2:5000".parse().unwrap(),&r));
        assert!(l.authorize("100.70.0.2:5000".parse().unwrap(),&r));
        let mut r=r;r.headers_mut().insert("x-forwarded-for","10.2.0.2".parse().unwrap());
        assert!(!l.authorize("8.8.8.8:5000".parse().unwrap(),&r));
        assert!(!l.authorize("127.0.0.1:5000".parse().unwrap(),&r));
        assert!(!l.authorize("10.2.0.2:5000".parse().unwrap(),&request("evil.test:8090",None)));
        assert!(!l.authorize("10.2.0.2:5000".parse().unwrap(),&request("qwen.local:8090",Some("https://evil.test"))));
        assert!(a.listener(8090,18090).is_err());
    }
    #[test]fn proxy_requires_exact_capability_and_https_origin(){
        let token="a".repeat(64);let a=Access::ReverseProxy{port:18091,hosts:vec!["chat.example.test".into()],proxy_token_sha256:format!("{:x}",Sha256::digest(token.as_bytes()))};
        let l=a.listener(8090,18090).unwrap().unwrap();
        let peer="127.0.0.1:3456".parse().unwrap();
        let mut r=request("chat.example.test",Some("https://chat.example.test"));
        assert!(!l.authorize(peer,&r));r.headers_mut().insert(PROXY_HEADER,token.parse().unwrap());
        assert!(l.authorize(peer,&r));assert!(!l.authorize("10.0.0.2:3456".parse().unwrap(),&r));
        r.headers_mut().append(PROXY_HEADER,"b".repeat(64).parse().unwrap());assert!(!l.authorize(peer,&r));
        strip_internal(r.headers_mut());assert!(!r.headers().contains_key(PROXY_HEADER));
    }
    #[test]fn guest_never_inherits_admin_routes(){
        let assets=HashSet::from(["/_app/test.js".into(),"/config.json".into()]);
        assert_eq!(route(&Method::GET,"/qwen/progress.js",false,&assets),Route::EmptyProgress);
        assert_eq!(route(&Method::GET,"/_app/test.js",false,&assets),Route::Forward);
        for path in ["/qwen/jobs","/qwen/checkpoints","/qwen/thermal","/qwen/agent-flow/chat/completions","/v1/status","/unload","/config.json","/_app/%2e%2e/x"]{
            for method in [Method::GET,Method::POST]{assert_eq!(route(&method,path,false,&assets),Route::Denied,"{path}")}
        }
    }
}
