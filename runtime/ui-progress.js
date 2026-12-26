(() => {
  "use strict";
  if(window.__qwenProgressInstalled)return;
  window.__qwenProgressInstalled=true;
  let feed=null,thermalFeed=null,panel=null,metric=null,status=null,detail=null,control=null,button=null,timer=null,started=false,working=false;
  const original=window.fetch.bind(window);
  let jobs=[],recovery=null,jobSelect=null,recoverButton=null,discardButton=null,recoveryMessage=null,recoveryOutput=null;
  let lastThermal=null,lastRevision=null,loadingJobs=false,recovering=false,stopButton=null,stopping=false;
  function selectedJob(){return jobs.find(j=>j.id===jobSelect?.value);}
  function updateRecoveryButtons(){
    if(!recovery)return;
    const job=selectedJob();
    const busy=recovering||!lastThermal||!!lastThermal.active;
    const t=lastThermal?.thermal;
    const canResume=t?.ready||(t?.available&&t.manual_hold&&!t.thermal_hold&&!t.tripped);
    const blocked=job&&!["complete","pending"].includes(job.status);
    recoverButton.disabled=!job||busy||!!blocked||(job.status==="pending"&&!canResume);
    recoverButton.textContent=blocked?"복구 불가":job?.status==="complete"?"저장 답변 보기":"중단 작업 이어가기";
    discardButton.disabled=!job||busy;
    jobSelect.disabled=recovering;
  }
  async function reloadJobs(){
    if(!recovery||loadingJobs)return;loadingJobs=true;
    try{
      const r=await original("/qwen/checkpoints",{cache:"no-store",signal:AbortSignal.timeout(6000)});
      if(!r.ok)throw Error("저장 작업 조회 실패");
      const data=await r.json(),old=jobSelect.value;
      jobs=Array.isArray(data.jobs)?data.jobs:[];
      jobSelect.replaceChildren();
      for(const j of jobs){
        const option=document.createElement("option");option.value=j.id;
        const date=new Date(j.updated*1000).toLocaleString("ko-KR",{month:"numeric",day:"numeric",hour:"2-digit",minute:"2-digit"});
        const label={complete:"완료",pending:"미완료",incompatible:"실행판 불일치",invalid:"손상/읽기 오류",expired:"기간 만료"}[j.status]||"복구 불가";
        const count=Number.isInteger(j.completed_stages)?j.completed_stages+"/"+j.total_stages+" 단계":"복구 불가";
        option.textContent=label+" · "+count+" · "+date+" · "+j.id.slice(0,6);
        jobSelect.append(option);
      }
      if(jobs.some(j=>j.id===old))jobSelect.value=old;
      else if(jobs.length)jobSelect.value=(jobs.find(j=>j.status==="pending")||jobs.find(j=>j.status==="complete")||jobs[0]).id;
      recovery.hidden=!data.enabled;
      if(jobs.some(j=>j.status==="pending"))recovery.open=true;
      const blocked=jobs.filter(j=>!["pending","complete"].includes(j.status)).length;
      recovery.querySelector("summary").textContent="저장 작업 ("+jobs.filter(j=>j.status==="pending").length+"개 미완료"+(blocked?", "+blocked+"개 복구 불가":"")+")";
      if(!jobs.length&&!recovering)recoveryMessage.textContent="저장된 작업 없음";
      else if(!recovering&&recoveryOutput.hidden)recoveryMessage.textContent="도구 없는 텍스트 채팅을 단계별로 보존합니다.";
    }catch{recoveryMessage.textContent="저장 작업 조회 불가";lastRevision=null;}
    finally{loadingJobs=false;updateRecoveryButtons();}
  }
  async function recoverJob(){
    const job=selectedJob();if(!job||recovering||recoverButton.disabled)return;
    recovering=true;updateRecoveryButtons();recoveryOutput.hidden=false;recoveryOutput.value="";
    recoveryMessage.textContent=job.status==="complete"?"저장된 답변 읽는 중":"마지막 완료 단계부터 이어가는 중";
    let answer="",finish=null,done=false,buf="",lastPaint=0;
    try{
      // The explicit resume click may clear a manual hold, but never overrides a thermal trip.
      if(job.status==="pending"&&lastThermal?.thermal?.manual_hold){
        const t=lastThermal.thermal;
        if(!t.available||t.thermal_hold||t.tripped)throw Error("먼저 GPU 냉각 또는 보호 초기화가 필요합니다.");
        const result=await original("/qwen/thermal/control",{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify({action:"resume"})});
        if(!result.ok)throw Error("유휴 해제 실패");
        const state=await result.json();render(state);
        if(!state.thermal?.ready)throw Error("아직 추론을 재개할 수 없습니다.");
      }
      begin();
      const r=await original("/qwen/checkpoint/resume",{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify({id:job.id})});
      if(!r.ok){const error=await r.json();throw Error(error.error?.message||"복구 요청 실패");}
      if(!r.body)throw Error("응답 스트림 없음");
      const reader=r.body.getReader(),dec=new TextDecoder();
      function event(raw){
        const data=raw.split("\n").filter(s=>s.startsWith("data:")).map(s=>s.slice(5).trimStart()).join("\n");
        if(!data)return;
        if(data==="[DONE]"){done=true;return;}
        const v=JSON.parse(data);if(v.error)throw Error(v.error.message||"복구 중단");
        for(const ch of v.choices||[]){if(ch.delta?.content)answer+=ch.delta.content;if(ch.finish_reason)finish=ch.finish_reason;}
        if(v.qwen_progress)recoveryMessage.textContent=v.qwen_progress.message||"작업 복구 중";
        if(Date.now()-lastPaint>=250){recoveryOutput.value=answer;lastPaint=Date.now();}
      }
      function consume(chunk){buf+=chunk;buf=buf.replace(/\r\n/g,"\n");let i;while((i=buf.indexOf("\n\n"))>=0){const raw=buf.slice(0,i);buf=buf.slice(i+2);event(raw);}}
      try{for(;;){const x=await reader.read();if(x.done)break;consume(dec.decode(x.value,{stream:true}));}consume(dec.decode());}
      finally{await reader.cancel().catch(()=>{});}
      if(!done||finish!=="stop")throw Error("작업 미완료 · 저장된 단계에서 다시 복구 가능");
      recoveryMessage.textContent="복구 완료 · 아래 답변을 복사해 사용할 수 있습니다.";
    }catch(e){recoveryMessage.textContent="미완료: "+e.message;close();}
    finally{recoveryOutput.value=answer;recovering=false;await reloadJobs();updateRecoveryButtons();}
  }
  function mountRecovery(){
    recovery=document.createElement("details");recovery.id="qwen-recovery";recovery.hidden=true;
    const summary=document.createElement("summary");summary.textContent="저장 작업";
    jobSelect=document.createElement("select");jobSelect.setAttribute("aria-label","복구할 작업");
    jobSelect.addEventListener("change",()=>{recoveryOutput.hidden=true;recoveryMessage.textContent="선택한 작업을 복구할 수 있습니다.";updateRecoveryButtons();});
    const row=document.createElement("div");row.className="qwen-top";
    recoverButton=document.createElement("button");recoverButton.type="button";recoverButton.textContent="중단 작업 이어가기";recoverButton.disabled=true;
    recoverButton.addEventListener("click",recoverJob);
    discardButton=document.createElement("button");discardButton.type="button";discardButton.textContent="저장 삭제";discardButton.disabled=true;
    discardButton.addEventListener("click",async()=>{
      const job=selectedJob();if(!job||recovering||!window.confirm("선택한 저장 작업을 삭제하시겠습니까?"))return;
      try{const r=await original("/qwen/checkpoint/discard",{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify({id:job.id})});
        if(!r.ok)throw Error("삭제 실패");recoveryOutput.hidden=true;recoveryMessage.textContent="삭제 완료";await reloadJobs();
      }catch(e){recoveryMessage.textContent=e.message;}
    });
    row.append(recoverButton,discardButton);
    recoveryMessage=document.createElement("div");recoveryMessage.setAttribute("role","status");recoveryMessage.textContent="저장 작업 확인 중";
    recoveryOutput=document.createElement("textarea");recoveryOutput.readOnly=true;recoveryOutput.rows=6;recoveryOutput.hidden=true;recoveryOutput.setAttribute("aria-label","복구된 답변 (채팅 기록과 별도)");
    recovery.append(summary,jobSelect,row,recoveryMessage,recoveryOutput);panel.append(recovery);
  }
  const css=document.createElement("style");
  css.textContent="#qwen-work-status{position:fixed;right:1rem;top:4.5rem;z-index:1000;width:min(25rem,calc(100vw - 2rem));padding:.7rem .85rem;border:1px solid color-mix(in srgb,currentColor 20%,transparent);border-radius:.75rem;background:Canvas;color:CanvasText;box-shadow:0 3px 12px #0002;font:inherit;font-size:.8125rem;line-height:1.5}#qwen-work-status strong{font-size:.875rem}#qwen-work-status .qwen-top{display:flex;align-items:center;justify-content:space-between;gap:.75rem}#qwen-work-status button{font:inherit;min-height:32px;padding:.25rem .6rem;border:1px solid color-mix(in srgb,currentColor 35%,transparent);border-radius:.5rem;background:Canvas;color:CanvasText;cursor:pointer}#qwen-work-status button:disabled{opacity:.55;cursor:default}#qwen-work-status button:focus-visible{outline:2px solid currentColor;outline-offset:2px}#qwen-work-metric,#qwen-work-detail,#qwen-work-control{font-variant-numeric:tabular-nums;opacity:.8;overflow-wrap:anywhere}#qwen-work-status[data-warn=true] #qwen-work-metric{font-weight:700}#qwen-work-control{margin:.25rem 0}";
  css.textContent+="#qwen-work-status{max-height:75vh;overflow:auto}#qwen-recovery{border-top:1px solid color-mix(in srgb,currentColor 20%,transparent);padding-top:.45rem;margin-top:.45rem}#qwen-recovery summary{cursor:pointer}#qwen-recovery select,#qwen-recovery textarea{box-sizing:border-box;width:100%;margin:.35rem 0;padding:.3rem;font:inherit;background:Canvas;color:CanvasText;border:1px solid color-mix(in srgb,currentColor 25%,transparent);border-radius:.3rem}#qwen-recovery select{min-height:32px}#qwen-recovery textarea{resize:vertical}#qwen-recovery[hidden],#qwen-recovery textarea[hidden]{display:none}";
  document.head.append(css);
  function ensure(){
    if(panel&&panel.isConnected)return;
    panel=document.createElement("aside");panel.id="qwen-work-status";panel.setAttribute("aria-label","GPU와 추론 제어");
    const top=document.createElement("div");top.className="qwen-top";
    const title=document.createElement("strong");title.textContent="GPU · 작업 상태";
    button=document.createElement("button");button.type="button";button.textContent="유휴 요청";button.disabled=true;
    button.addEventListener("click",async()=>{
      const action=button.dataset.action;if(!action||working)return;working=true;button.disabled=true;
      try{const r=await original("/qwen/thermal/control",{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify({action})});
        const p=await r.json();if(!r.ok){control.textContent=p.error?.message||"요청 실패";return;}render(p);
      }catch{control.textContent="제어 연결 실패";}finally{working=false;}
    });
    const controls=document.createElement("div");controls.style.display="flex";controls.style.gap=".35rem";
    stopButton=document.createElement("button");stopButton.type="button";stopButton.textContent="중단";stopButton.id="qwen-stop-workflow";stopButton.disabled=true;
    stopButton.title="현재 추론 취소 · 완료 단계 보존";
    stopButton.addEventListener("click",async()=>{
      const run=lastThermal?.active_workflow;
      if(!run||stopping||run.stop_requested||stopButton.disabled)return;
      stopping=true;stopButton.disabled=true;
      try{
        const result=await original("/qwen/checkpoint/stop",{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify({id:run.id,attempt:run.attempt})});
        const data=await result.json();
        if(!result.ok)throw Error(data.error?.message||"중단 요청 실패");
        render(data);display("중단 요청됨","완료된 단계 보존 · GPU 요청 종료 대기");
      }catch(e){display("중단 요청 실패",e.message);}
      finally{stopping=false;updateStopButton();}
    });
    controls.append(button,stopButton);top.append(title,controls);metric=document.createElement("div");metric.id="qwen-work-metric";metric.textContent="GPU 센서 연결 중";
    control=document.createElement("div");control.id="qwen-work-control";control.setAttribute("aria-live","polite");
    status=document.createElement("div");status.setAttribute("role","status");status.setAttribute("aria-live","polite");detail=document.createElement("div");detail.id="qwen-work-detail";
    panel.append(top,metric,control,status,detail);mountRecovery();document.body.append(panel);
  }
  function updateStopButton(){
    if(!stopButton)return;
    const run=lastThermal?.active_workflow;
    stopButton.disabled=stopping||!run||!!run.stop_requested;
    stopButton.textContent=run?.stop_requested?"중단 중":"중단";
  }
  function render(p){
    ensure();lastThermal=p;
    if(p.checkpoint_enabled&&lastRevision!==p.checkpoint_revision){
      if(!loadingJobs){lastRevision=p.checkpoint_revision;reloadJobs();}
    }
    updateRecoveryButtons();updateStopButton();
    const x=p.thermal||p;panel.dataset.warn=String(!!x.warning||!!x.tripped);panel.dataset.sample=String(x.sample_sequence);
    const num=(v,d=0)=>Number.isFinite(v)?v.toFixed(d):"—";
    metric.textContent=x.available?(num(x.temperature_c)+"℃ · "+num(x.power_w,1)+"/"+num(x.power_limit_w)+" W · 팬 "+num(x.fan_pct)+"% · GPU "+num(x.utilization_pct)+"%"):"GPU 센서 확인 불가";
    control.textContent=x.tripped?"보호 중단 · 70℃ 이하에서 초기화":x.manual_hold?(p.active&&!p.waiting?"현재 단계 종료 후 유휴":"유휴 상태 · 이어가기 대기"):x.thermal_hold?(p.active&&!p.waiting?"고온 · 현재 단계 종료 후 냉각":"자동 냉각 대기 · 70℃ 이하에서 재개"):x.message||"";
    const resume=x.manual_hold||x.tripped;button.textContent=resume?"이어가기":"유휴 요청";button.dataset.action=resume?"resume":"pause";button.disabled=working||!!p.active_workflow?.stop_requested||(!x.available&&resume)||(x.tripped&&(!x.available||x.temperature_c>70));
  }
  function connectThermal(){
    if(thermalFeed)return;
    const current=new EventSource("/qwen/thermal/events");thermalFeed=current;
    current.onopen=()=>{lastRevision=null;};
    current.onmessage=e=>{if(thermalFeed!==current)return;try{render(JSON.parse(e.data));}catch{}};
    current.onerror=()=>{if(thermalFeed===current){ensure();metric.textContent="GPU 스트림 재연결 중 · 이전 수치 사용 안 함";button.disabled=true;lastThermal=null;updateRecoveryButtons();updateStopButton();}};
  }
  function close(){if(feed){feed.close();feed=null;}clearTimeout(timer);}
  function display(a,b){ensure();status.textContent=a;detail.textContent=b||"";}
  function begin(){
    close();started=false;display("요청 전달 중","");
    const current=new EventSource("/qwen/progress");feed=current;
    timer=setTimeout(()=>{if(feed===current&&!started){display("진행 상태를 확인하지 못했습니다.","답변 스트림은 별도로 유지됩니다.");close();}},18000);
    current.onmessage=e=>{
      if(feed!==current)return;let p;try{p=JSON.parse(e.data)}catch{return}
      if(!p.active){if(started){display(p.message||"추론 슬롯 반환 완료",p.detail||"");close();}return;}
      started=true;clearTimeout(timer);display(p.message||"엔진 처리 중",p.detail||"");
    };
    current.onerror=()=>{if(feed===current){display("진행 상태 연결 종료","답변 스트림 상태를 확인하세요.");close();}};
  }
  window.fetch=function(input,init){
    let tracked=false;try{const u=new URL(typeof input==="string"||input instanceof URL?input:input.url,location.href);const m=(init?.method||input?.method||"GET").toUpperCase();tracked=u.origin===location.origin&&m==="POST"&&["/v1/chat/completions","/v1/messages","/v1/responses"].includes(u.pathname);if(tracked)begin();}catch{}
    return Reflect.apply(original,this,arguments).then(r=>{if(tracked&&!r.ok){display("요청이 완료되지 않았습니다.","HTTP "+r.status);close();}return r;},e=>{if(tracked){display("요청 연결 종료","");close();}throw e;});
  };
  function boot(){ensure();connectThermal();}
  if(document.readyState==="loading")document.addEventListener("DOMContentLoaded",boot,{once:true});else boot();
  window.addEventListener("pagehide",()=>{close();if(thermalFeed){thermalFeed.close();thermalFeed=null;}});
  window.addEventListener("pageshow",e=>{if(e.persisted)boot();});
})();
