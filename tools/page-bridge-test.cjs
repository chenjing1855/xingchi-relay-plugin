'use strict';
const fs = require('node:fs');
const vm = require('node:vm');
const path = require('node:path');
const assert = require('node:assert/strict');
async function check(file) {
  const html=fs.readFileSync(file,'utf8');
  const scripts=[...html.matchAll(/<script\b([^>]*)>([\s\S]*?)<\/script>/g)];
  const elements=new Map();
  for(const m of html.matchAll(/<(input|select|textarea|button|[a-z0-9]+)\b([^>]*\bid="([^"]+)"[^>]*)>/g)) {
    const attrs=m[2],id=m[3];elements.set(id,{type:(attrs.match(/\btype="([^"]+)"/)||[])[1]||'',value:(attrs.match(/\bvalue="([^"]*)"/)||[])[1]||'',checked:/\bchecked\b/.test(attrs),textContent:'',className:'',disabled:false,children:[],appendChild(x){this.children.push(x);},replaceChildren(){this.children=[];}});
  }
  elements.get('profile').value='codex';elements.get('extraHeaders').value='{}';
  elements.get('token').value='typed-before-initial-state';
  const state={running:false,config:{upstream:'https://example.invalid/v1/responses',defaultModel:'fallback-only',port:8791,profile:'codex',userAgent:'',extraHeaders:{},autoStart:false,compactEnabled:true,keepTurns:80,hasToken:false,hasActorAuthorization:false},stats:{},records:[],providerSync:{}};
  const calls=[],timers=[];let bridgeLoaded=false;
  const context={console,Date,JSON,Number,String,Error,Promise,document:{hidden:false,getElementById:id=>elements.get(id),querySelectorAll:()=>[],createElement:()=>({textContent:'',children:[],appendChild(x){this.children.push(x);}})},navigator:{clipboard:{writeText:async()=>{}}},setInterval:fn=>{timers.push(fn);return timers.length;},clearInterval:()=>{},setTimeout,clearTimeout,structuredClone};
  context.window=context;context.addEventListener=()=>{};context.confirm=()=>true;
  vm.createContext(context);
  for(const script of scripts){
    const src=(script[1].match(/\bsrc="([^"]+)"/)||[])[1];
    if(src){
      assert.equal(src,'/__aicode/aicode.js');bridgeLoaded=true;
      context.aicode={invoke:async(handler,args={})=>{calls.push({handler,args});if(handler==='ui.saveConfig'){state.config.hasToken=!!args.token||state.config.hasToken;}return structuredClone(state);},clipboard:{write:async()=>{}}};
    }else vm.runInContext(script[2],context,{filename:file});
  }
  for(let i=0;i<51;i++){if(timers[0])timers[0]();await new Promise(resolve=>setImmediate(resolve));if(calls.length)break;}
  const readCompleted=calls.some(x=>x.handler==='ui.getState');
  const unsavedDraftPreserved=elements.get('token').value==='typed-before-initial-state';
  elements.get('token').value='page-regression-fixture-key';
  await elements.get('save').onclick();
  const saveCompleted=calls.some(x=>x.handler==='ui.saveConfig'&&x.args.token==='page-regression-fixture-key');
  const stateLabel=elements.get('keyStatus').textContent;
  if(bridgeLoaded){assert(readCompleted);assert(unsavedDraftPreserved);assert(saveCompleted);assert(stateLabel.includes('已保存'));assert.equal(elements.get('token').value,'');}
  return {bridgeLoaded,readCompleted,saveCompleted,unsavedDraftPreserved,keyStatus:stateLabel||'密钥状态待读取'};
}
const file=path.resolve(process.argv[2]||path.join(__dirname,'../pages/config.html'));
check(file).then(result=>console.log(JSON.stringify(result))).catch(error=>{console.error(error.stack);process.exitCode=1;});
