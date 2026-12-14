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
    {id:'workflow',kind:'workflow',workflow_id:'workflow',agent_run_id:'agent-run',owner_workflow_id:'owner',owner_run_id:'owner-run',job_id:'job',created_at:2,closed:false,label:'Orders',status:'RUNNING'},
    {id:'sandbox',kind:'sandbox',job_id:'job',status:'running'},
    {id:'process',kind:'process',container_id:'sandbox',job_id:'job',label:'claude',status:'observed'},
    {id:'stream',kind:'transport',job_id:'job',workflow_id:'workflow',source:'native NDJSON',status:'record observed',source_open:true,last_record_at:100},
    {id:'exec',kind:'transport',container_id:'sandbox',job_id:'job',source:'Docker exec event',status:'exec running',exec_running:true}],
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

test('actual observer containers appear before execution without invented channels',()=>{
  const nodes=['architecture','terminal'].map(service=>({id:service,service,kind:'container',status:'running'}));
  const graph=project({nodes,edges:[],events:[],sources:{docker:'connected'}},{now:100});
  assert.deepEqual(graph.nodes.map(n=>n.id),['architecture','terminal']);
  assert.deepEqual(graph.edges,[]);
  assert.equal(graph.job,undefined);
});

test('source-defined worker and sandbox content explains isolation without inventing process facts',()=>{
  const snapshot=sample(),before=structuredClone(snapshot),graph=project(snapshot,{now:100});
  const worker=graph.nodes.find(n=>n.id==='python-worker').data.placement;
  const sandbox=graph.nodes.find(n=>n.id==='sandbox').data.placement;
  assert.equal(worker.boundary,'Outside the job sandbox');
  assert.ok(worker.roles.includes('Agent Kit runtime'));
  assert.ok(worker.roles.includes('Temporal Workflows and Activities'));
  assert.ok(worker.roles.includes('Claude SDK integration'));
  assert.ok(worker.roles.includes('NativeObserverHooks'));
  assert.equal(sandbox.boundary,'Inside the job sandbox');
  assert.deepEqual(sandbox.excluded,['Temporal Worker','Workflow code','Namespace credentials','Agent Kit runtime']);
  for(const label of ['Native process guard','Local MCP subprocesses (remote servers can be outside)','Retained native session state']) assert.ok(sandbox.roles.includes(label));
  assert.match(sandbox.reference,/not claims of current subprocess activity/);
  assert.deepEqual(snapshot,before);
  assert.ok(!graph.nodes.some(n=>['Temporal Worker','Workflow code','Namespace credentials','Agent Kit runtime'].includes(n.data.title)));
  assert.deepEqual(graph.edges.map(e=>e.id),project(before,{now:100}).edges.map(e=>e.id));
  const empty=project({nodes:[],edges:[],events:[],sources:{}},{now:100});
  assert.deepEqual(empty.nodes,[]);
  const absent=sample();absent.nodes.find(n=>n.id==='sandbox').status='absent at reconciliation';
  assert.ok(!project(absent,{now:100}).nodes.some(n=>n.data.placement?.boundary==='Inside the job sandbox'));
});

test('primitive history ports require fresh server facts and never animate backfill or Query guesses',()=>{
  const snapshot=sample();
  snapshot.primitive_sources=[{source:'temporal-history-v1',workflow_id:'workflow',run_id:'run',available:true,caught_up:true}];
  const fact={source:'temporal-history-v1',workflow_id:'workflow',run_id:'run',job_id:'job',role:'agent',
    event_id:9,event_type:'workflow_execution_signaled_event_attributes',received_at:100,historical:false,
    primitive:'Signal',phase:'received',name:'native-completion',association:'known',scheduled_event_id:0,task_queue:''};
  snapshot.primitive_events=[fact];
  const primitiveEdges=()=>project(snapshot,{now:100}).edges.filter(e=>/Signal|Activity|Update/.test(e.data.label));
  assert.equal(primitiveEdges().length,1);assert.equal(primitiveEdges()[0].target,'python-worker');
  assert.match(primitiveEdges()[0].data.reference,/Server-recorded Temporal history/);
  assert.match(primitiveEdges()[0].data.reference,/not packets/);
  assert.ok(project(snapshot,{now:100}).nodes.find(n=>n.id==='temporal').data.ports.find(p=>p.id==='signal-out').used);
  for(const change of [{historical:true},{received_at:0},{run_id:'other'},{primitive:'Query'}]) {
    snapshot.primitive_events=[{...fact,...change}];assert.deepEqual(primitiveEdges(),[]);
  }
  snapshot.primitive_events=[fact];
  assert.equal(project(snapshot,{now:101}).edges.filter(e=>/Signal/.test(e.data.label)).length,0);
  for(const change of [{available:false},{caught_up:false}]) {
    snapshot.primitive_sources=[{source:'temporal-history-v1',workflow_id:'workflow',run_id:'run',available:true,caught_up:true,...change}];
    assert.deepEqual(primitiveEdges(),[]);
  }
});

test('Activity ports keep known taskqueue association and accepted Updates do not imply handler completion',()=>{
  const snapshot=sample();
  snapshot.primitive_sources=[{source:'temporal-history-v1',workflow_id:'workflow',run_id:'run',available:true,caught_up:true}];
  const base={source:'temporal-history-v1',workflow_id:'workflow',run_id:'run',job_id:'job',role:'agent',
    event_id:9,received_at:100,historical:false,association:'known',scheduled_event_id:5};
  snapshot.primitive_events=[{...base,primitive:'Activity',phase:'completed',name:'claude-agent-sdk-read',task_queue:'private-worker-queue'}];
  let graph=project(snapshot,{now:100}),edge=graph.edges.find(e=>e.data.label.startsWith('Activity'));
  assert.equal(edge.target,'python-worker');assert.match(edge.data.reference,/schedule 5/);
  assert.match(edge.data.reference,/Retry attempts are not fully represented/);
  snapshot.primitive_events[0].association='unknown';
  assert.ok(!project(snapshot,{now:100}).edges.some(e=>e.data.label.startsWith('Activity')));
  snapshot.primitive_events=[{...base,primitive:'Update',phase:'accepted',name:'send_agent_message',task_queue:''}];
  edge=project(snapshot,{now:100}).edges.find(e=>e.data.label.startsWith('Update'));
  assert.match(edge.data.reference,/not packets, sender identity, client attempts or handler completion/);
  assert.ok(project(snapshot,{now:100,replay:true}).edges.every(e=>!e.animated));
});

test('quiet proven channels stay thin while unsupported potential routes never appear',()=>{
  const graph=project(sample(),{now:110});
  assert.deepEqual(graph.edges.map(e=>e.data.label).sort(),['NDJSON source open','SDK exec running']);
  assert.ok(graph.edges.every(e=>e.data.state==='sustained'&&!e.animated));
  assert.ok(!graph.edges.some(e=>e.target==='model'||e.source==='model'));
});

test('owner identity nests in registered Go executor while child correlation and server state stay distinct',()=>{
  const graph=project(sample(),{now:100});
  const owner=graph.nodes.find(n=>n.id==='owner:owner:owner-run');
  assert.equal(owner.parentId,'go-worker');assert.equal(owner.extent,'parent');
  assert.equal(owner.data.raw.workflow_id,'owner');assert.equal(owner.data.raw.run_id,'owner-run');
  assert.equal(owner.data.raw.native_workflow_id,'workflow');assert.equal(owner.data.raw.native_run_id,'agent-run');
  assert.equal(owner.data.raw.durable_state_owner,'Temporal Server');
  assert.match(owner.data.raw.executor_placement,/not current WorkflowTask CPU residence/);
  assert.equal(graph.job.workflow_id,'workflow');assert.equal(graph.byId.get('workflow').id,'workflow');
  const edge=graph.edges.find(e=>e.source===owner.id&&e.target==='temporal');
  assert.ok(edge);
  const source=graph.nodes.find(n=>n.id===edge.source),target=graph.nodes.find(n=>n.id===edge.target);
  assert.equal(source.data.ports.find(p=>p.id===edge.sourceHandle).side,'left');
  assert.equal(target.data.ports.find(p=>p.id===edge.targetHandle).side,'right');
  const parent=graph.nodes.find(n=>n.id===source.parentId),targetWidth=Number(target.style.match(/width:(\d+)px/)[1]);
  assert.ok(parent.position.x+source.position.x>target.position.x+targetWidth);
});

test('missing ambiguous stopped or unobserved Go executor never gains owner containment',()=>{
  for(const change of ['missing','ambiguous','stopped','source-gap']){
    const snapshot=sample();
    if(change==='missing')snapshot.nodes=snapshot.nodes.filter(n=>n.id!=='go-worker');
    if(change==='ambiguous')snapshot.nodes.push({id:'another-go',kind:'container',service:'go-worker',status:'running'});
    if(change==='stopped')snapshot.nodes.find(n=>n.id==='go-worker').status='exited';
    if(change==='source-gap')snapshot.sources.docker='disconnected';
    const graph=project(snapshot,{now:100}),owner=graph.nodes.find(n=>n.id==='owner:owner:owner-run');
    assert.ok(owner);assert.equal(owner.parentId,undefined);assert.equal(owner.data.raw.executor_container_id,null);
    if(change==='missing')assert.ok(!graph.nodes.some(n=>n.data.raw.service==='go-worker'));
  }
  const legacy=sample();delete legacy.nodes.find(n=>n.id==='workflow').owner_workflow_id;
  const graph=project(legacy,{now:100}),unknown=graph.nodes.find(n=>n.id==='workflow');
  assert.equal(unknown.parentId,undefined);assert.equal(unknown.data.title,'Observed Workflow');
  assert.ok(!graph.edges.some(e=>e.data.label==='owner state read'));
});

test('derived owner evidence stays current after closure while native admission identity is untouched',()=>{
  const snapshot=sample(),before=structuredClone(snapshot);
  const first=project(snapshot,{now:100});assert.equal(first.byId.get('owner:owner:owner-run').status,'RUNNING');
  assert.deepEqual(snapshot,before);
  const admission=snapshot.nodes.find(n=>n.id==='workflow');admission.closed=true;admission.status='COMPLETED';
  const closed=project(snapshot,{now:101});
  assert.ok(!closed.nodes.some(n=>n.id==='owner:owner:owner-run'));
  assert.equal(closed.byId.get('owner:owner:owner-run').status,'COMPLETED');
  assert.equal(closed.byId.get('workflow').workflow_id,'workflow');
});

test('actual selected owner drawer refreshes after closure and automatic focus advances',()=>{
  const snapshot=sample(),first=appGraph(project,snapshot,'',100,null,0,'live');
  const selected=first.nodes.find(node=>node.id==='owner:owner:owner-run').data.raw;
  const expression=appSource.match(/JSON\.stringify\((graph\.byId\.get\(selected\.id\)\?\?selected),null,2\)/)?.[1];
  assert.ok(expression);
  const drawerValue=new Function('graph','selected',`return (${expression});`);
  const admission=snapshot.nodes.find(node=>node.id==='workflow');
  Object.assign(admission,{closed:true,status:'COMPLETED',execution_status:'COMPLETED'});
  snapshot.nodes.push({...admission,id:'child-b',workflow_id:'child-b',agent_run_id:'child-run-b',
    owner_run_id:'owner-run-b',job_id:'job-b',created_at:3,closed:false,status:'RUNNING',execution_status:'RUNNING'});
  const before=structuredClone(snapshot);
  for(const connection of ['live','disconnected, reconnecting']){
    const graph=appGraph(project,snapshot,'',101,null,0,connection);
    assert.equal(graph.job.job_id,'job-b');
    const current=drawerValue(graph,selected);
    assert.equal(current.status,'COMPLETED');assert.equal(current.run_id,'owner-run');
    assert.equal(current.native_workflow_id,'workflow');assert.equal(current.native_run_id,'agent-run');
    assert.ok(!graph.nodes.some(node=>node.id===selected.id));
    assert.equal(drawerValue(graph,admission).execution_status,'COMPLETED');
  }
  const pinned=appGraph(project,snapshot,'job',101,null,0,'live');
  assert.equal(drawerValue(pinned,selected).status,'COMPLETED');
  assert.equal(pinned.byId.get('owner:owner:owner-run-b').status,'RUNNING');
  assert.deepEqual(snapshot,before);assert.equal(selected.status,'RUNNING');
});

test('HTTP client nests only in its self-observed collector and guest relay stays in the exact sandbox',()=>{
  const snapshot=sample(),id='a'.repeat(64);
  snapshot.nodes.push({id,kind:'container',service:'architecture',status:'running'});
  snapshot.observer={hostname:id.slice(0,12)};
  const graph=project(snapshot,{now:100}),stream=graph.nodes.find(n=>n.id==='stream');
  assert.equal(stream.parentId,id);assert.equal(stream.data.raw.client_container_id,id);
  assert.match(stream.data.raw.source_meaning,/Client-held HTTP response/);
  assert.equal(graph.nodes.find(n=>n.id===id).data.group,true);
  assert.equal(graph.nodes.find(n=>n.id==='exec').parentId,'sandbox');
  assert.equal(graph.nodes.find(n=>n.id==='exec').data.subtitle,'Guest stdio relay');
  assert.ok(!graph.nodes.some(n=>n.parentId==='console'));
  for(const change of ['host','different','ambiguous','absent']){
    const copy=structuredClone(snapshot);
    if(change==='host')delete copy.observer;
    if(change==='different')copy.observer.hostname='unrelated';
    if(change==='ambiguous')copy.nodes.push({id:'a'.repeat(12)+'b'.repeat(52),kind:'container',service:'architecture',status:'running'});
    if(change==='absent')copy.nodes.find(n=>n.id===id).status='absent at reconciliation';
    const fallback=project(copy,{now:100}).nodes.find(n=>n.id==='stream');
    assert.ok(fallback);assert.equal(fallback.parentId,undefined);assert.equal(fallback.data.raw.client_container_id,null);
  }
  for(const key of ['process','exec'])snapshot.nodes.find(n=>n.id===key).container_id='different-sandbox';
  const wrong=project(snapshot,{now:100});
  assert.ok(!wrong.nodes.some(n=>['process','exec'].includes(n.id)));
  assert.ok(wrong.byId.has('process')&&wrong.byId.has('exec'));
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
  assert.ok(recovered.nodes.some(n=>n.id==='owner:owner:owner-run'));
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
