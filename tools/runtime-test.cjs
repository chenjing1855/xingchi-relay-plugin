'use strict';
const assert = require('node:assert/strict');
const { spawn } = require('node:child_process');
const readline = require('node:readline');
const http = require('node:http');
const path = require('node:path');
async function main() {
  const mock = http.createServer((req, res) => { let raw=''; req.on('data',c=>raw+=c); req.on('end',()=>{ const b=JSON.parse(raw); assert.equal(b.model,'provider/original-session-model'); assert.equal(req.headers.authorization,'Bearer runtime-test-key');res.setHeader('content-type','application/json');res.end(JSON.stringify({id:'runtime-test',status:'completed',output:[{type:'message',content:[{type:'output_text',text:'runtime-ok'}]}],usage:{input_tokens:1,output_tokens:1,total_tokens:2}})); }); });
  await new Promise(resolve=>mock.listen(0,'127.0.0.1',resolve));
  const reserve=http.createServer();await new Promise(resolve=>reserve.listen(0,'127.0.0.1',resolve));const localPort=reserve.address().port;await new Promise(resolve=>reserve.close(resolve));
  let child=spawn(process.execPath,[path.resolve(__dirname,'../dist/main.js')],{stdio:['pipe','pipe','pipe']});
  let output=readline.createInterface({input:child.stdout});
  const waits=new Map(),secrets=new Map(),provider=[];let sequence=0,stderr='',failSave=false;
  child.stderr.on('data',c=>stderr+=c);
  function send(x){child.stdin.write(JSON.stringify(x)+'\n');}
  function onLine(line) {
    let m;try{m=JSON.parse(line);}catch(e){throw new Error('运行时 stdout 非 JSON: '+line);}
    if(m.method?.startsWith('host.')){
      let result;
      if(m.method==='host.secrets.get') result={value:secrets.get(m.params.key)||null};
      else if(m.method==='host.secrets.set'){
        if(failSave)return send({jsonrpc:'2.0',id:m.id,error:{message:'simulated encrypted storage failure'}});
        secrets.set(m.params.key,m.params.value);result={ok:true};
      }
      else if(m.method.startsWith('host.providers.')){provider.push(m);result={ok:true};}
      else return send({jsonrpc:'2.0',id:m.id,error:{message:'unexpected host method '+m.method}});
      send({jsonrpc:'2.0',id:m.id,result});return;
    }
    const wait=waits.get(m.id);if(wait){waits.delete(m.id);clearTimeout(wait.timer);m.error?wait.reject(new Error(m.error.message)):wait.resolve(m.result);}
  }
  output.on('line',onLine);
  function invoke(handler,args={},method='ui.invoke'){
    const id=++sequence;return new Promise((resolve,reject)=>{const timer=setTimeout(()=>{waits.delete(id);reject(new Error('RPC timeout '+handler));},15000);waits.set(id,{resolve,reject,timer});send({jsonrpc:'2.0',id,method,params:{handler,args}});});
  }
  try{
    const initial=await invoke('ui.getState');assert.equal(initial.config.port,19861);assert.equal(initial.running,false);assert.equal(initial.config.hasToken,false);
    await invoke('ui.saveConfig',{upstream:`http://127.0.0.1:${mock.address().port}/v1/responses`,port:localPort,token:'runtime-test-key',actorAuthorization:'runtime-test-actor',extraHeaders:{'x-extra':'private-header'}});
    const saved=await invoke('tools.status',{},'tool.invoke');assert.equal(saved.config.hasToken,true);assert.equal(saved.config.hasActorAuthorization,true);assert.equal(saved.config.extraHeaders['x-extra'],'[SAVED]');assert.ok(!JSON.stringify(saved).includes('runtime-test-key'));assert.ok(!JSON.stringify(saved).includes('runtime-test-actor'));
    await invoke('ui.saveConfig',{defaultModel:'test-runtime',extraHeaders:{'x-extra':'[SAVED]'}});
    assert.equal(JSON.parse(secrets.get('xingchi-config')).extraHeaders['x-extra'],'private-header');
    await invoke('ui.saveConfig',{token:'',actorAuthorization:'   '});
    const blankSaved=JSON.parse(secrets.get('xingchi-config'));assert.equal(blankSaved.token,'runtime-test-key');assert.equal(blankSaved.actorAuthorization,'runtime-test-actor');
    const beforeFailedSave=secrets.get('xingchi-config');failSave=true;
    await assert.rejects(invoke('ui.saveConfig',{token:'replacement-must-not-stick'}),/simulated encrypted storage failure/);failSave=false;
    assert.equal(secrets.get('xingchi-config'),beforeFailedSave);
    const running=await invoke('ui.start');assert.equal(running.running,true);assert.equal(running.port,localPort);assert.equal(running.providerSync.ok,true);assert.equal(running.providerSync.baseUrlSync,'manual');assert.equal(running.providerSync.baseUrl,`http://127.0.0.1:${localPort}/v1`);
    const key=provider.find(x=>x.method==='host.providers.setApiKey').params.apiKey;assert.ok(key && key!=='runtime-test-key');
    const result=await new Promise((resolve,reject)=>{const body=JSON.stringify({model:'provider/original-session-model',messages:[{role:'user',content:'ping'}],stream:false});const req=http.request({hostname:'127.0.0.1',port:localPort,path:'/v1/chat/completions',method:'POST',headers:{authorization:'Bearer '+key,'content-type':'application/json','content-length':Buffer.byteLength(body)}},res=>{let s='';res.on('data',c=>s+=c);res.on('end',()=>resolve(JSON.parse(s)));});req.on('error',reject);req.end(body);});
    assert.equal(result.choices[0].message.content,'runtime-ok');
    const state=await invoke('ui.getState');assert.equal(state.stats.ok,1);assert.equal(state.records.length,1);
    const stopped=await invoke('ui.stop');assert.equal(stopped.running,false);
    await new Promise(resolve=>reserve.listen(localPort,'127.0.0.1',resolve));
    const fallback=await invoke('ui.start');assert.notEqual(fallback.port,localPort);assert.equal(fallback.portFallback,true);assert.equal(fallback.config.port,fallback.port);assert.equal(fallback.providerSync.baseUrl,fallback.localBaseUrl);assert.equal(JSON.parse(secrets.get('xingchi-config')).port,fallback.port);await invoke('ui.stop');await new Promise(resolve=>reserve.close(resolve));
    const persisted=JSON.parse(secrets.get('xingchi-config'));
    child.stdin.end();await new Promise(resolve=>child.once('exit',resolve));output.close();
    child=spawn(process.execPath,[path.resolve(__dirname,'../dist/main.js')],{stdio:['pipe','pipe','pipe'],env:{...process.env,AICODE_SESSION_ID:'a-completely-new-session'}});
    child.stderr.on('data',c=>stderr+=c);output=readline.createInterface({input:child.stdout});output.on('line',onLine);
    const restored=await invoke('ui.getState');assert.equal(restored.config.hasToken,true);assert.equal(restored.config.hasActorAuthorization,true);assert.equal(restored.config.port,persisted.port);
    assert.deepEqual(JSON.parse(secrets.get('xingchi-config')),persisted);
    const boot=await invoke('hooks.boot',{},'hook.invoke');assert.equal(boot.running,false);
    const restarted=await invoke('ui.start');assert.equal(restarted.running,true);assert.equal(provider.filter(x=>x.method==='host.providers.setApiKey').at(-1).params.apiKey,key);await invoke('ui.stop');
    await assert.rejects(invoke('ui.saveConfig',{port:887.5}),/port/);
    await invoke('ui.saveConfig',{clearToken:true,clearActorAuthorization:true});
    const cleared=await invoke('ui.getState');assert.equal(cleared.config.hasToken,false);assert.equal(cleared.config.hasActorAuthorization,false);
    assert.equal(stderr,'');console.log('RUNTIME PASS: defaults=19861 original-session-model encrypted-config redaction blank-preserves-secret failed-save-retains-key restart-and-new-session-persistence UI/tools/hooks provider-sync local-auth HTTP-conversion stop clear-secrets validation');
  }finally{
    child.stdin.end();await new Promise(resolve=>child.once('exit',resolve));output.close();await new Promise(resolve=>mock.close(resolve));for(const w of waits.values())clearTimeout(w.timer);
  }
}
main().catch(e=>{console.error(e.stack);process.exitCode=1;});
