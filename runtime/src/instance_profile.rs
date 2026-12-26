//! Machine-local deployment settings, independent of immutable kit and
//! hardware/model policies. Relative paths are relative to this file.
use crate::{hardware_profile::Profile,network_access::Access,progress::{Err,invalid}};
use serde::{Deserialize,Serialize};
use std::{fs,io::Read,path::{Path,PathBuf,Component}};

#[derive(Debug,Clone,Serialize,Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Paths{
    pub kit:PathBuf,
    pub models:PathBuf,
    pub state:PathBuf,
    #[serde(default)] pub hardware_profile:Option<PathBuf>,
    #[serde(default)] pub network_profile:Option<PathBuf>,
    #[serde(default)] pub cache_root:Option<PathBuf>,
    #[serde(default)] pub log_root:Option<PathBuf>,
    #[serde(default)] pub harness_lease_file:Option<PathBuf>,
}
#[derive(Debug,Clone,Copy,Serialize,Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Ports{pub gateway:u16,pub native:u16}
#[derive(Debug,Clone,Serialize,Deserialize)]
#[serde(deny_unknown_fields)]
struct Input{schema_version:u32,paths:Paths,ports:Ports}
#[derive(Debug,Clone,Serialize)]
pub(crate) struct Instance{
    pub paths:Paths,
    pub ports:Ports,
    pub network:Access,
}
fn read_json<T:serde::de::DeserializeOwned>(path:&Path)->Result<T,Err>{
    let mut bytes=Vec::new();fs::File::open(path)?.take(65537).read_to_end(&mut bytes)?;
    if bytes.len()>65536{return Err(invalid("instance/profile file exceeds 64 KiB"))}
    Ok(serde_json::from_slice(bytes.strip_prefix(&[239,187,191]).unwrap_or(&bytes))?)
}
fn resolve(parent:&Path,path:&mut PathBuf)->Result<(),Err>{
    if path.as_os_str().is_empty(){return Err(invalid("empty instance path"))}
    if !path.is_absolute(){
        if path.components().any(|c|matches!(c,Component::Prefix(_)|Component::RootDir)){
            return Err(invalid("ambiguous drive-relative instance path"))
        }
        *path=parent.join(&path);
    }
    Ok(())
}
impl Instance{
    pub(crate) fn read(file:&Path)->Result<Self,Err>{
        let file=fs::canonicalize(file)?;
        let root=file.parent().ok_or_else(||invalid("missing instance profile parent"))?;
        let Input{schema_version,mut paths,ports}=read_json(&file)?;
        if schema_version!=1||ports.gateway<1024||ports.native<1024||ports.gateway==ports.native{
            return Err(invalid("invalid instance version or ports"))
        }
        for p in [&mut paths.kit,&mut paths.models,&mut paths.state]{resolve(root,p)?}
        for p in [&mut paths.hardware_profile,&mut paths.network_profile,&mut paths.cache_root,&mut paths.log_root,&mut paths.harness_lease_file].into_iter().flatten(){resolve(root,p)?}
        if paths.kit==paths.state||paths.models==paths.state||paths.kit==paths.models{
            return Err(invalid("instance directories must be distinct"))
        }
        if paths.harness_lease_file.as_ref().is_some_and(|p|p.file_name().is_none_or(|n|n!="harness-live.lock")){
            return Err(invalid("invalid shared harness lease filename"))
        }
        let network=match &paths.network_profile{Some(p)=>read_json(p)?,None=>Access::Local};
        let _:Option<crate::network_access::Listener>=network.listener(ports.gateway,ports.native)?;
        if let Some(p)=&paths.hardware_profile{Profile::read(p)?;}
        Ok(Self{paths,ports,network})
    }
    pub(crate) fn hardware(&self,state:&Path)->Result<(Profile,bool),Err>{
        match &self.paths.hardware_profile{
            Some(p)=>Ok((Profile::read(p)?,true)),
            None=>Profile::from_state(state)
        }
    }
    pub(crate) fn lease(&self,state:&Path)->Result<PathBuf,Err>{
        let p=self.paths.harness_lease_file.clone().unwrap_or_else(||state.join("harness-live.lock"));
        crate::harness_reservation::validate(&p)?;Ok(p)
    }
    pub(crate) fn path_string(p:&Path)->Result<String,Err>{
        p.to_str().map(str::to_owned).ok_or_else(||invalid("instance path must be UTF-8"))
    }
}

#[cfg(test)]
mod tests{
    use super::*;
    use serde_json::json;
    #[test]fn paths_follow_profile_not_working_directory(){
        let root=std::env::temp_dir().join(format!("qwen-instance-{}",uuid::Uuid::new_v4().simple()));
        fs::create_dir(&root).unwrap();let file=root.join("instance.json");
        fs::write(root.join("network.json"),br#"{"mode":"local"}"#).unwrap();
        let mut body=json!({"schema_version":1,"paths":{"kit":"kit","models":"models","state":"state","network_profile":"network.json","cache_root":"ssd"},"ports":{"gateway":8090,"native":18090}});
        let write=|v:&serde_json::Value|fs::write(&file,serde_json::to_vec(v).unwrap()).unwrap();
        write(&body);
        let p=Instance::read(&file).unwrap();
        assert_eq!(p.paths.kit,fs::canonicalize(&root).unwrap().join("kit"));
        assert_eq!(p.paths.cache_root.unwrap(),fs::canonicalize(&root).unwrap().join("ssd"));
        assert_eq!(p.network,Access::Local);
        body["ports"]["native"]=json!(8090);write(&body);assert!(Instance::read(&file).is_err());
        body["ports"]["native"]=json!(18090);body["paths"]["unknown"]=json!("x");write(&body);assert!(Instance::read(&file).is_err());
        fs::remove_dir_all(root).unwrap();
    }
}
