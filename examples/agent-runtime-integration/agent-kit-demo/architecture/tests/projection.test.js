import {test} from 'node:test';
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {parse} from 'svelte/compiler';
import {project} from '../src/projection.js';

const appSource=readFileSync(new URL('../src/App.svelte',import.meta.url),'utf8');
const appScript=parse(appSource).instance.content.body;
const graphExpression=appScript.flatMap(n=>n.declarations??[]).find(n=>n.id?.name==='graph').init.arguments[0];
// Execute the actual reactive caller without requiring a browser DOM or duplicating its clock choice.
const appGraph=new Function('project','snapshot','jobId','now','replay','replayIndex','connection',
  `return ${appSource.slice(graphExpression.start,graphExpression.end)}`);

function sample() {
  const services=['console','temporal','go-worker','python-worker','model'].map(service=>({id:service,kind:'container',service,label:'opaque-container-id',status:'running'}));
  return {nodes:[...services,
    {id:'old',kind:'workflow',job_id:'old-job',created_at:1,closed:true},
    {id:'workflow',kind:'workflow',job_id:'job',created_at:2,closed:false,label:'Orders',status:'RUNNING'},
    {id:'sandbox',kind:'sandbox',job_id:'job',status:'running'},
    {id:'process',kind:'process',job_id:'job',label:'claude',status:'observed'},
    {id:'stream',kind:'transport',job_id:'job',workflow_id:'workflow',source:'native NDJSON',status:'record observed',source_open:true,last_record_at:100},
    {id:'exec',kind:'transport',job_id:'job',source:'Docker exec event',status:'exec running',exec_running:true}],
    edges:[],events:[{source:'application',action:'sessions reconciled',observed_at:100}],sources:{docker:'connected',application:'connected'}};
}

test('primary slots retain direction, process containment and readable identity separation',()=>{
  const graph=project(sample(),{now:100});
  assert.equal(graph.nodes.filter(n=>n.data.kind==='container').length,5);
  assert.ok(graph.nodes.find(n=>n.id==='temporal').position.x<graph.nodes.find(n=>n.id==='sandbox').position.x);
  assert.equal(graph.nodes.find(n=>n.id==='process').parentId,'sandbox');
  assert.equal(graph.nodes.find(n=>n.id==='exec').parentId,'sandbox');
  assert.ok(graph.nodes.every(n=>!n.data.title.includes('opaque')));
  assert.equal(graph.job.job_id,'job');assert.ok(!graph.nodes.some(n=>n.id==='old'));
  for(const edge of graph.edges){
    assert.equal(edge.type,'default');assert.equal(edge.markerEnd.type,'arrowclosed');
    assert.ok(graph.nodes.find(n=>n.id===edge.source).data.ports.some(p=>p.id===edge.sourceHandle&&p.used));
    assert.ok(graph.nodes.find(n=>n.id===edge.target).data.ports.some(p=>p.id===edge.targetHandle&&p.used));
  }
});

test('blank sources have no blueprint actors and missing resources remain history only',()=>{
  assert.deepEqual(project({nodes:[],edges:[],events:[],sources:{}},{now:100}).nodes,[]);
  const snapshot=sample();snapshot.nodes.find(n=>n.id==='sandbox').status='absent at reconciliation';
  const graph=project(snapshot,{now:100});
  for(const id of ['sandbox','process','exec']) assert.ok(!graph.nodes.some(n=>n.id===id));
  assert.ok(!graph.edges.some(e=>['sandbox','process','exec'].includes(e.source)||['sandbox','process','exec'].includes(e.target)));
  assert.equal(graph.byId.get('sandbox').status,'absent at reconciliation');
  assert.ok(graph.edges.every(e=>['receiving','sustained'].includes(e.data.state)));
});

test('quiet proven channels stay thin while unsupported potential routes never appear',()=>{
  const graph=project(sample(),{now:110});
  assert.deepEqual(graph.edges.map(e=>e.data.label).sort(),['NDJSON source open','SDK exec running']);
  assert.ok(graph.edges.every(e=>e.data.state==='sustained'&&!e.animated));
  assert.ok(!graph.edges.some(e=>e.target==='model'||e.source==='model'));
});

test('owner observation uses the clear vertical gap instead of crossing the destination card',()=>{
  const graph=project(sample(),{now:100});
  const edge=graph.edges.find(e=>e.source==='workflow'&&e.target==='temporal');
  assert.ok(edge);
  const source=graph.nodes.find(n=>n.id===edge.source),target=graph.nodes.find(n=>n.id===edge.target);
  assert.equal(source.data.ports.find(p=>p.id===edge.sourceHandle).side,'top');
  assert.equal(target.data.ports.find(p=>p.id===edge.targetHandle).side,'bottom');
  assert.equal(source.position.x,target.position.x);
  const targetHeight=Number(target.style.match(/height:(\d+)px/)[1]);
  assert.ok(source.position.y>target.position.y+targetHeight);
});

test('source close and exec termination remove connections rather than retain ended state',()=>{
  const snapshot=sample();snapshot.nodes.find(n=>n.id==='stream').source_open=false;
  snapshot.nodes.find(n=>n.id==='stream').status='source-ended';
  snapshot.nodes.find(n=>n.id==='exec').exec_running=false;
  const graph=project(snapshot,{now:110});
  assert.ok(!graph.nodes.some(n=>['stream','exec'].includes(n.id)));
  assert.equal(graph.edges.length,0);
  assert.ok(snapshot.nodes.some(n=>n.id==='stream'));
});

test('source receipt lights only observed paths and replay suppresses animation',()=>{
  const graph=project(sample(),{now:100});
  assert.ok(graph.edges.some(e=>e.animated));
  assert.ok(graph.edges.filter(e=>e.animated).every(e=>e.data.receivedAt===100));
  assert.ok(project(sample(),{now:100,replay:true}).edges.every(e=>!e.animated));
  assert.equal(project(sample(),{online:false}).nodes.length,0);
});

test('actual App caller uses the selected recorded time and keeps live time independent',()=>{
  const first=sample();first.events[0].observed_at=90;
  first.nodes.find(n=>n.id==='stream').last_record_at=90;
  const rows=[{event:{observed_at:90},snapshot:first},{event:{observed_at:100},snapshot:sample()}];
  for(const index of [0,1]) {
    const graph=appGraph(project,rows[index].snapshot,'',10000,rows,index,'recorded replay');
    assert.ok(graph.edges.some(e=>e.data.label==='owner API read'));
    assert.ok(graph.edges.some(e=>e.data.label==='owner state read'));
    assert.ok(graph.edges.filter(e=>e.data.state==='receiving').every(e=>e.data.receivedAt===rows[index].event.observed_at));
    assert.ok(graph.edges.every(e=>!e.animated));
  }
  assert.deepEqual(appGraph(project,sample(),'',110,null,0,'live'),project(sample(),{now:110}));
});

test('actual replay loader refuses records without a finite observation time',async()=>{
  const loader=appScript.find(n=>n.type==='FunctionDeclaration'&&n.id.name==='loadReplay');
  const run=new Function('event',`return (async()=>{let replay=null,replayIndex=0,snapshot=null,connection='',error='',jobId='';
    ${appSource.slice(loader.start,loader.end)};await loadReplay(event);return {replay,error};})()`);
  for(const event of [{},{observed_at:null},{observed_at:'100'}]) {
    const result=await run({target:{files:[{text:async()=>JSON.stringify({event,snapshot:sample()})}]}});
    assert.equal(result.replay,null);assert.match(result.error,/observation times/);
  }
  const result=await run({target:{files:[{text:async()=>JSON.stringify({event:{observed_at:100},snapshot:sample()})}]}});
  assert.equal(result.error,'');assert.equal(result.replay.length,1);
});

test('Docker-only discovery retains observed actors without inventing an owner or native source',()=>{
  const snapshot=sample();snapshot.sources.application='disconnected: HTTP Error 500';
  snapshot.nodes=snapshot.nodes.filter(n=>!['workflow','stream'].includes(n.id)&&n.kind!=='workflow');
  const before=structuredClone(snapshot),graph=project(snapshot,{now:100});
  assert.equal(graph.job.id,'sandbox');assert.equal(graph.job.kind,'sandbox');
  for(const id of ['sandbox','process','exec']) assert.ok(graph.nodes.some(n=>n.id===id));
  assert.ok(!graph.nodes.some(n=>n.data.kind==='workflow'||n.id==='stream'));
  assert.deepEqual(graph.edges.map(e=>e.data.label),['SDK exec running']);
  assert.deepEqual(snapshot,before);
  snapshot.nodes.find(n=>n.id==='sandbox').status='absent at reconciliation';
  const absent=project(snapshot,{now:100});
  assert.ok(!absent.nodes.some(n=>['sandbox','process','exec'].includes(n.id)));
  assert.ok(absent.byId.has('sandbox'));
});

test('Docker focus beats stale owner discovery, respects selection, then joins recovered owner facts',()=>{
  const snapshot=sample();snapshot.nodes=snapshot.nodes.filter(n=>n.id!=='workflow');
  snapshot.nodes.find(n=>n.id==='old').closed=false;
  for(const state of ['connected','disconnected: HTTP Error 500']) {
    snapshot.sources.application=state;
    const current=appGraph(project,snapshot,'',100,null,0,'live');
    assert.equal(current.job.job_id,'job');
    for(const id of ['sandbox','process','exec']) assert.ok(current.nodes.some(n=>n.id===id));
    assert.ok(!current.nodes.some(n=>n.data.kind==='workflow'));
    const selected=appGraph(project,snapshot,'old-job',100,null,0,'live');
    assert.equal(selected.job.job_id,'old-job');
    assert.equal(selected.nodes.some(n=>n.data.kind==='workflow'),state==='connected');
  }
  snapshot.sources.application='connected';snapshot.nodes.push(sample().nodes.find(n=>n.id==='workflow'));
  const recovered=project(snapshot,{now:100});
  assert.equal(recovered.job.kind,'workflow');assert.equal(recovered.jobs.filter(n=>n.job_id==='job').length,1);
  assert.ok(recovered.nodes.some(n=>n.id==='workflow'));
});

test('actual App focus uses Docker creation and owner admission facts rather than insertion order',()=>{
  const snapshot=sample();snapshot.nodes=snapshot.nodes.filter(n=>n.kind!=='workflow'&&n.id!=='stream');
  snapshot.nodes.find(n=>n.id==='sandbox').container_created_at='1970-01-01T00:01:40.123456789Z';
  snapshot.nodes.unshift({id:'newer-sandbox',kind:'sandbox',job_id:'newer-job',status:'running',container_created_at:'1970-01-01T00:03:20.123456789Z'});
  const render=(jobId='')=>appGraph(project,snapshot,jobId,300,null,0,'live');
  assert.equal(render().job.job_id,'newer-job');
  snapshot.nodes.reverse();assert.equal(render().job.job_id,'newer-job');
  assert.equal(render('job').job.job_id,'job');
  assert.ok(!render().nodes.some(n=>n.data.kind==='workflow'||n.id==='stream'));
  snapshot.nodes.push({id:'later-owner',kind:'workflow',job_id:'later-job',created_at:250,closed:false});
  assert.equal(render().job.job_id,'later-job');
  snapshot.nodes.find(n=>n.id==='later-owner').closed=true;
  snapshot.nodes.push({id:'matching-owner',kind:'workflow',job_id:'newer-job',created_at:190,closed:false});
  assert.equal(render().job.id,'matching-owner');
  assert.equal(render('job').job.job_id,'job');
  snapshot.nodes.find(n=>n.id==='matching-owner').closed=true;
  assert.ok(render().nodes.some(n=>n.id==='newer-sandbox'));
  assert.ok(!render().nodes.some(n=>n.id==='matching-owner'));
  snapshot.nodes.find(n=>n.id==='newer-sandbox').status='absent at reconciliation';
  assert.equal(render().job.job_id,'job');
  snapshot.nodes.find(n=>n.id==='sandbox').status='destroy observed';
  assert.ok(render().nodes.every(n=>n.data.kind==='container'));
});
