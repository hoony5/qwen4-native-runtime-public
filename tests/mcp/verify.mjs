import {Client} from "@modelcontextprotocol/sdk/client/index.js";
import {StdioClientTransport} from "@modelcontextprotocol/sdk/client/stdio.js";
import {spawn,spawnSync} from "node:child_process";
import {writeFileSync,createWriteStream,mkdirSync} from "node:fs";
import {resolve} from "node:path";
import assert from "node:assert/strict";
const [kitArg,stateArg,outArg]=process.argv.slice(2);
if(!kitArg||!stateArg||!outArg)throw Error("Usage: node verify.mjs <kit> <state> <output-dir>");
const out=resolve(outArg); mkdirSync(out,{recursive:true});
const kit=resolve(kitArg);
const port=28791, backend=28792;
const base="http://127.0.0.1:"+port;
const evidence={sdk:"@modelcontextprotocol/sdk@1.25.1",port,checks:[]};
const log=createWriteStream(resolve(out,"gateway.log"));
const proc=spawn(resolve(kit,"qwen-runtime.exe"),["run-native",resolve(stateArg),String(port),String(backend)],{cwd:kit,windowsHide:true,stdio:["ignore","pipe","pipe"]});
proc.stdout.pipe(log,{end:false});proc.stderr.pipe(log,{end:false});
let client;
try {
 for(let i=0;i<150;i++){
   if(proc.exitCode!==null)throw Error("Gateway exited: "+proc.exitCode);
   try{const r=await fetch(base+"/health",{signal:AbortSignal.timeout(1500)});if(r.ok)break;}catch{}
   if(i===149)throw Error("Gateway start timed out");
   await new Promise(r=>setTimeout(r,500));
 }
 client=new Client({name:"release-verify",version:"0.1.0"});
 const transport=new StdioClientTransport({command:resolve(kit,"qwen-mcp.exe"),args:["--port",String(port)],stderr:"inherit"});
 await client.connect(transport);
 const server=client.getServerVersion();
 assert.equal(server.name,"qwen-native-runtime"); evidence.checks.push({name:"initialize",ok:true,server});
 const list=await client.listTools();
 assert.deepEqual(list.tools.map(t=>t.name).sort(),["qwen_chat","qwen_health","qwen_models"]);
 evidence.checks.push({name:"tools/list",ok:true,tools:list.tools.map(t=>t.name)});
 const health=await client.callTool({name:"qwen_health",arguments:{}});
 assert.equal(health.isError,false); assert.ok(JSON.parse(health.content[0].text).status||JSON.parse(health.content[0].text).ok);
 evidence.checks.push({name:"health",ok:true});
 const models=await client.callTool({name:"qwen_models",arguments:{}});
 assert.equal(models.isError,false);const m=JSON.parse(models.content[0].text);
 assert.ok(m.data.some(x=>x.id==="Qwen4-35B-A3B-Single"));
 evidence.checks.push({name:"models",ok:true,ids:m.data.map(x=>x.id)});
 const invalid=await client.callTool({name:"qwen_chat",arguments:{prompt:"invalid",max_tokens:0}});
 assert.equal(invalid.isError,true);evidence.checks.push({name:"invalid-args",ok:true});
 const start=performance.now();
 const chat=await client.callTool({name:"qwen_chat",arguments:{prompt:"Calculate 19+23. Return only the integer.",max_tokens:512}},undefined,{timeout:300000});
 assert.equal(chat.isError,false,JSON.stringify(chat));
 const value=JSON.parse(chat.content[0].text);
 assert.equal(value.text.trim(),"42");assert.equal(value.finish_reason,"stop");
 evidence.checks.push({name:"actual-gpu-chat",ok:true,elapsed_ms:Math.round(performance.now()-start),answer:value.text.trim(),usage:value.usage});
 evidence.ok=true;
 console.log(JSON.stringify(evidence));
} catch(e){evidence.ok=false;evidence.error=String(e);console.error(String(e));process.exitCode=1;}
finally {
 if(client)await client.close().catch(()=>{});
 if(proc.exitCode===null){spawnSync("taskkill.exe",["/PID",String(proc.pid),"/T","/F"],{windowsHide:true});}
 await new Promise(r=>{if(proc.exitCode!==null)r();else proc.once("exit",r);});
 log.end();
 writeFileSync(resolve(out,"mcp-evidence.json"),JSON.stringify(evidence,null,2));
}
