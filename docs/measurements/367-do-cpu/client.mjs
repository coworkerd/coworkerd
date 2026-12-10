import assert from 'node:assert/strict';
import { Agent, request } from 'node:http';
import { readFileSync, readdirSync } from 'node:fs';
import { execFileSync } from 'node:child_process';
import { setTimeout as delay } from 'node:timers/promises';
const [url, encoded] = process.argv.slice(2);
const options = JSON.parse(encoded);
const hz = Number(execFileSync('getconf', ['CLK_TCK'], {encoding:'utf8'}));
const agent = new Agent({keepAlive:true,maxSockets:1});
function snapshot() {
  const processes = {};
  for (const [role,pid] of Object.entries(options.pids)) {
    const text = readFileSync(`/proc/${pid}/stat`,'utf8');
    const f = text.slice(text.lastIndexOf(')')+2).split(/\s+/);
    processes[role]={pid,start:f[19],user:Number(f[11]),system:Number(f[12]),threads:Number(f[17])};
  }
  return {processes,at:performance.now()};
}
async function one() {
  return new Promise((resolve,reject)=>{
    const started=performance.now();
    const req=request(url,{agent},response=>{
      let body='';response.setEncoding('utf8');response.on('data',x=>body+=x);response.on('error',reject);
      response.on('end',()=>{
        try {assert.equal(response.statusCode,200);assert.equal(body,'ok');resolve({ms:performance.now()-started,reused:req.reusedSocket});}catch(e){reject(e);}
      });
    });
    req.on('error',reject);req.setTimeout(10000,()=>req.destroy(new Error('request timeout')));req.end();
  });
}
try {
  if(options.mode!=='idle') for(let i=0;i<(options.warm??200);i++) await one();
  await delay(100);
  const before=snapshot(),started=performance.now(),samples=[];let newConnections=0;
  if(options.mode==='idle') await delay(options.idleMs??5000);
  else {
    do {const sample=await one();samples.push(sample.ms);if(!sample.reused)newConnections++;}
    while(options.durationMs ? performance.now()-started<options.durationMs : samples.length<options.count);
  }
  const requestMs=performance.now()-started;
  await delay(50);const after=snapshot();
  const cpu={};
  for(const [role,b] of Object.entries(before.processes)) {
    const a=after.processes[role];assert.equal(a.start,b.start);
    cpu[role]={userMs:(a.user-b.user)*1000/hz,systemMs:(a.system-b.system)*1000/hz};
    cpu[role].totalMs=cpu[role].userMs+cpu[role].systemMs;
  }
  const sorted=[...samples].sort((a,b)=>a-b),q=p=>sorted[Math.min(sorted.length-1,Math.floor(sorted.length*p))]??null;
  console.log(JSON.stringify({options,hz,before,after,cpu,count:samples.length,requestMs,cpuWindowMs:after.at-before.at,newConnections,p50:q(.5),p95:q(.95),p99:q(.99),samples}));
} finally {agent.destroy();}
