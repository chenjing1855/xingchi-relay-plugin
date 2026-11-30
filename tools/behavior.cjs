'use strict';
const fs=require('node:fs');const vm=require('node:vm');const path=require('node:path');const {createRequire}=require('node:module');
const target=path.resolve(process.argv[2]);
const localRequire=createRequire(target);
const stub={...require('node:fs'),readFileSync:(p,...args)=>String(p).endsWith('config.json')?JSON.stringify({upstream:'https://example.invalid/v1/responses',defaultModel:'baseline',port:0}):fs.readFileSync(p,...args),appendFileSync:()=>{}};
const context={require:n=>n==='node:fs'?stub:n==='node:http'?{...require(n),createServer:()=>({listen:()=>{}})}:localRequire(n),__dirname:path.dirname(target),module:{exports:{}},URL,Buffer,console:{log:()=>{}},setTimeout,clearTimeout,setInterval,clearInterval};
vm.createContext(context);vm.runInContext(fs.readFileSync(target,'utf8'),context,{filename:target});
const value=vm.runInContext(`(()=>{const result=forceCompact([{role:'user',content:'hello'},{role:'assistant',content:'old'},{role:'user',content:'next'}],0);return {items:result.length,modelTurns:result.filter(x=>x.role==='assistant'||x.type==='function_call').length};})()`,context);
console.log(JSON.stringify(value));
