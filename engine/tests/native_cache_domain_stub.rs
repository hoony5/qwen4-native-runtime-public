//! Deliberate native protocol double for host isolation tests. No model/GPU.
use std::{fs, io::{self, BufRead, Read, Write}};
fn main() -> io::Result<()> {
    if !std::env::args().any(|x|x=="--serve") {return Err(io::Error::other("expected isolated serve"))}
    let delay=std::env::args().find_map(|x|x.strip_prefix("--synthetic-delay-ms=").and_then(|n|n.parse::<u64>().ok())).unwrap_or(0);
    let mut input=io::stdin().lock();let mut output=io::stdout().lock();
    let mut state=Vec::<u32>::new();
    writeln!(output,"INFO advanced_sampling=1")?;writeln!(output,"READY synthetic")?;output.flush()?;
    loop {
        let mut line=String::new();
        if input.read_line(&mut line)?==0 {break}
        let line=line.trim_end_matches(['\r','\n']);
        if line=="QUIT" {break}
        if line=="STOP" {continue}
        if let Some(path)=line.strip_prefix("SAVE ") {
            let data:Vec<u8>=state.iter().flat_map(|v|v.to_le_bytes()).collect();
            fs::write(path,&data)?;
            writeln!(output,"SAVED {} {} 0.1",state.len(),data.len())?;
        } else if let Some(path)=line.strip_prefix("RESTORE ") {
            let data=fs::read(path)?;
            if data.len()%4!=0{return Err(io::Error::other("invalid synthetic state"))}
            state=data.chunks_exact(4).map(|b|u32::from_le_bytes(b.try_into().unwrap())).collect();
            writeln!(output,"RESTORED {} {} 0.1",state.len(),data.len())?;
        } else if line.starts_with("GEN ") {
            let mut fields=line.split_whitespace();fields.next();
            let max:usize=fields.next().and_then(|x|x.parse().ok()).ok_or(io::Error::other("missing max"))?;
            let n:usize=fields.find_map(|s|s.strip_prefix("bin=")?.parse().ok()).filter(|n:&usize|*n>0&&*n<=131072).ok_or(io::Error::other("missing binary length"))?;
            let mut data=vec![0;n*4];input.read_exact(&mut data)?;
            let ids:Vec<u32>=data.chunks_exact(4).map(|b|u32::from_le_bytes(b.try_into().unwrap())).collect();
            let reuse=state.iter().zip(&ids).take_while(|(a,b)|a==b).count().min(n.saturating_sub(1));
            state=ids;
            let generated=usize::from(max>0);
            writeln!(output,"RESUME {reuse}")?;
            if generated==1&&delay>0{output.flush()?;std::thread::sleep(std::time::Duration::from_millis(delay.min(2000)));}
            if generated==1{writeln!(output,"T 42")?;state.push(42);}
            writeln!(output,"DONE {generated} {n} 0.1 0.1 stop 0 0 {reuse}")?;
        } else {return Err(io::Error::other("unexpected synthetic command"))}
        output.flush()?;
    }
    Ok(())
}
