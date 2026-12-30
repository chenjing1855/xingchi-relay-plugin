'use strict';
const fs=require('node:fs');const path=require('node:path');
const root=path.resolve(__dirname,'..');fs.mkdirSync(path.join(root,'dist'),{recursive:true});
for(const name of ['main.js','core.js','model-follow.js','profiles.json']) fs.copyFileSync(path.join(root,'src',name),path.join(root,'dist',name));
console.log('Built dist/main.js, dist/core.js, dist/model-follow.js, dist/profiles.json');
