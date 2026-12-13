import {test} from 'node:test';
import assert from 'node:assert/strict';
import {project} from '../src/projection.js';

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
