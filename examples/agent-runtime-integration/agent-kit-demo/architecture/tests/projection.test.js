import {test} from 'node:test';
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {parse} from 'svelte/compiler';
import {getBezierPath, adoptUserNodes, nodeHasDimensions, getEdgePosition} from '@xyflow/system';
import {project} from '../src/projection.js';
import {architecture} from '../src/architecture.js';

const appSource=readFileSync(new URL('../src/App.svelte',import.meta.url),'utf8');
const appScript=parse(appSource).instance.content.body;
const graphExpression=appScript.flatMap(n=>n.declarations??[]).find(n=>n.id?.name==='graph').init.arguments[0];
// Execute the actual reactive caller without requiring a browser DOM or duplicating its clock choice.
const appGraph=new Function('project','snapshot','jobId','now','replay','replayIndex','connection',
  `return ${appSource.slice(graphExpression.start,graphExpression.end)}`);
const syncNodes=appScript.find(node=>node.type==='ExpressionStatement'&&node.expression.callee?.name==='$effect').expression.arguments[0];
const refreshNodes=new Function('graph','nodePositions',`let nodes,edges;(${appSource.slice(syncNodes.start,syncNodes.end)})();return {nodes,edges};`);
const positionHandler=appScript.find(node=>node.type==='FunctionDeclaration'&&node.id.name==='rememberPositions');
const rememberPositions=new Function('nodePositions','event',`${appSource.slice(positionHandler.start,positionHandler.end)};rememberPositions(event);`);
const admissionReset=appScript.find(node=>node.type==='FunctionDeclaration'&&node.id.name==='resetPositionsForAdmission');
const resetPositions=new Function('nodePositions','positionRun','next',`${appSource.slice(admissionReset.start,admissionReset.end)};resetPositionsForAdmission(next);return positionRun;`);

function sample() {
  const services=['console','temporal','go-worker','python-worker','model','terminal'].map(service=>({id:service,kind:'container',service,label:'opaque-container-id',status:'running',address_observed_at:100}));
  return {nodes:[...services,
    {id:'old',kind:'workflow',job_id:'old-job',created_at:1,closed:true},
    {id:'workflow',kind:'workflow',workflow_id:'workflow',agent_run_id:'agent-run',owner_workflow_id:'owner',owner_run_id:'owner-run',job_id:'job',created_at:2,closed:false,label:'Orders',status:'RUNNING'},
    {id:'sandbox',kind:'sandbox',service:'',job_id:'job',status:'running'},
    {id:'process',kind:'process',container_id:'sandbox',job_id:'job',label:'claude',status:'observed',process_available:true},
    {id:'stream',kind:'transport',job_id:'job',workflow_id:'workflow',run_id:'agent-run',source:'native NDJSON',delivery_service:'terminal',status:'record observed',source_open:true,last_record_at:100,last_output_at:100},
    {id:'exec',kind:'transport',container_id:'sandbox',job_id:'job',source:'Docker exec event',status:'exec running',exec_running:true,exec_observed_at:100}],
    edges:[],events:[{source:'application',action:'admission snapshot',observed_at:100}],sources:{docker:'connected',application:'connected'}};
}

function withTerminalIngress() {
  const snapshot=sample();snapshot.sources['native ingress']='connected';
  snapshot.nodes.push({id:'architecture',kind:'container',service:'architecture',status:'running'});
  snapshot.observer={hostname:'architecture'};
  snapshot.nodes.push({id:'terminal-ingress',kind:'ingress-request',source:'terminal-native-ingress-v1',
      job_id:'job',workflow_id:'workflow',run_id:'agent-run',source_available:true,server_container_id:'terminal',
      status:'POST open',source_open:true,metadata_observed_at:100,last_activity_at:100,client_container_id:'python-worker'});
  return snapshot;
}

function withModelRequest(){
  const snapshot=sample();snapshot.sources['model HTTP']='connected';
  for(const id of ['model','sandbox'])snapshot.nodes.find(node=>node.id===id).address_observed_at=100;
  snapshot.nodes.push({id:'model-request:instance:request',kind:'model-request',source:'synthetic-model-http-v1',
    source_available:true,metadata_observed_at:100,job_id:'job',workflow_id:'workflow',run_id:'agent-run',
    server_container_id:'model',client_container_id:'sandbox',request_id:'request',endpoint:'messages',
    response_id:'msg_response',response_unique:true,outcome:'open',response_started_at:99,send_generation:2,
    request_activity_at:0,response_activity_at:0});
  return snapshot;
}

function withWorkflowStream(){
  const snapshot=withTerminalIngress();snapshot.sources['Workflow Stream HTTP']='connected';
  snapshot.nodes.find(n=>n.id==='console').container_created_at='1970-01-01T00:01:00Z';
  snapshot.workflow_stream={source:'workflow-stream-http-v1',available:true,complete:true,instance_id:'console-process',
    binding:{instance_id:'console-process',container_id:'console',hostname:'console',container_created_at:'1970-01-01T00:01:00Z',docker_observed_at:100},
    server_container_id:'console',observed_at:100,subscriptions:[{subscription_id:'http-response',job_id:'job',
      workflow_id:'workflow',run_id:'agent-run',response_open:true,opened_at:90,body_generation:3,last_body_at:100,received_at:0}]};
  return snapshot;
}

test('single Console card owns API ports while validated stock HTTP response evidence admits Workflow Stream',()=>{
  const snapshot=withWorkflowStream(),graph=project(snapshot,{now:100});
  const children=graph.nodes.filter(n=>n.parentId==='console').sort((a,b)=>a.position.x-b.position.x);
  assert.deepEqual(children,[]);
  const consoleNode=graph.nodes.find(n=>n.id==='console');
  assert.equal(consoleNode.data.group,false);assert.equal(consoleNode.draggable,true);
  assert.equal(consoleNode.data.ports.length,4);
  const stream=()=>project(snapshot,{now:100}).edges.find(e=>e.sourceHandle==='workflow-stream-out');
  assert.equal(stream().target,'console');assert.equal(stream().targetHandle,'workflow-stream-in');
  assert.equal(stream().data.state,'sustained');assert.equal(stream().animated,false);
  assert.match(stream().data.reference,/not proof of an exact backend Temporal poll run/);
  snapshot.workflow_stream.subscriptions[0].received_at=100;
  assert.equal(stream().animated,true);
  for(const change of [s=>s.sources['Workflow Stream HTTP']='unavailable',s=>s.workflow_stream.available=false,
    s=>s.workflow_stream.complete=false,s=>s.workflow_stream.server_container_id='replaced',
    s=>s.workflow_stream.binding=null,s=>s.workflow_stream.binding.instance_id='replaced',
    s=>s.workflow_stream.binding.container_id='replaced',s=>s.workflow_stream.binding.hostname='foreign',
    s=>s.workflow_stream.binding.container_created_at='different',s=>s.sources.docker='disconnected',
    s=>s.sources.application='disconnected',s=>s.nodes.find(n=>n.id==='console').status='exited',
    s=>s.nodes.find(n=>n.id==='console').status='absent at reconciliation',
    s=>s.workflow_stream.observed_at=94,s=>s.workflow_stream.subscriptions[0].run_id='foreign',
    s=>s.workflow_stream.subscriptions[0].response_open=false]){
    const copy=structuredClone(snapshot);change(copy);
    assert.ok(!project(copy,{now:100}).edges.some(e=>e.sourceHandle==='workflow-stream-out'));
  }
  const component=readFileSync(new URL('../src/ResourceNode.svelte',import.meta.url),'utf8');
  assert.ok(!component.includes('headingWidth'));
  for(const age of [6.050,5.632,6.444,8,11]){
    snapshot.nodes.find(n=>n.id==='console').address_observed_at=100-age;
    assert.equal(stream().target,'console',`validated same-instance HTTP membership survives Docker age ${age}`);
  }
});

test('native outer dragging survives source refresh while nested cards and native endpoints follow their parent',()=>{
  const snapshot=withTerminalIngress(),initial=project(snapshot,{now:100}),positions=new Map();
  for(const node of initial.nodes)assert.equal(node.draggable,!node.parentId,node.id);
  const parent=initial.nodes.find(node=>node.id==='python-worker');
  const child=initial.nodes.find(node=>node.id==='python-worker:sdk');
  const moved={...parent,position:{x:parent.position.x+75,y:parent.position.y+45}};
  rememberPositions(positions,{targetNode:moved,nodes:[moved,{...child,position:{x:0,y:0}}]});
  assert.deepEqual(positions.get(parent.id),moved.position);assert.equal(positions.has(child.id),false);
  function endpoints(nodes){
    const lookup=new Map(),parents=new Map();adoptUserNodes(nodes,lookup,parents,{});
    const edge=initial.edges.find(edge=>edge.data.label==='SDK exec running');
    return getEdgePosition({id:edge.id,sourceNode:lookup.get(edge.source),targetNode:lookup.get(edge.target),
      sourceHandle:edge.sourceHandle,targetHandle:edge.targetHandle,connectionMode:'strict'});
  }
  const before=endpoints(initial.nodes);
  for(let step=0;step<6;step++){
    const graph=project(structuredClone(snapshot),{now:100+step*0.5});
    const current=refreshNodes(graph,positions);
    assert.deepEqual(current.nodes.find(node=>node.id===parent.id).position,moved.position);
    assert.deepEqual(current.nodes.find(node=>node.id===child.id).position,child.position);
    assert.equal(current.nodes.find(node=>node.id===child.id).draggable,false);
    assert.deepEqual(current.edges,graph.edges);
    const after=endpoints(current.nodes);assert.ok(after);
    assert.equal(after.sourceX,before.sourceX+75);assert.equal(after.sourceY,before.sourceY+45);
    assert.equal(after.targetX,before.targetX);assert.equal(after.targetY,before.targetY);
    assert.match(getBezierPath(after)[0],/C/);
  }
  for(const event of ['onnodedragstart','onnodedrag','onnodedragstop'])assert.ok(appSource.includes(`${event}={rememberPositions}`));
});

test('page position memory is bounded and ignores nested, invalid and empty drag callbacks',()=>{
  const positions=new Map();
  for(let index=0;index<300;index++)rememberPositions(positions,{targetNode:{id:String(index),draggable:true,position:{x:index,y:-index}}});
  assert.equal(positions.size,256);assert.equal(positions.has('0'),false);assert.equal(positions.has('299'),true);
  const before=structuredClone(positions);
  for(const targetNode of [null,{id:'child',parentId:'outer',draggable:false,position:{x:3,y:4}},
    {id:'invalid',draggable:true,position:{x:NaN,y:3}}])rememberPositions(positions,{targetNode,nodes:[]});
  assert.deepEqual(positions,before);
});

test('new admitted jobs restore base placement while activity, outages and history selection preserve current drags',()=>{
  const snapshot=withTerminalIngress(),positions=new Map();
  let run=resetPositions(positions,'',snapshot);
  const consoleNode=project(snapshot,{now:100}).nodes.find(node=>node.id==='console');
  positions.set(consoleNode.id,{x:-700,y:200});
  for(const same of [structuredClone(snapshot),{nodes:[]},
    {...snapshot,nodes:[...snapshot.nodes,{id:'historical',kind:'workflow',job_id:'historical',created_at:0}]}]){
    run=resetPositions(positions,run,same);
    assert.equal(run,'job');assert.equal(positions.size,1);
  }
  const old=snapshot.nodes.find(node=>node.id==='workflow');
  const next={...snapshot,nodes:[...snapshot.nodes,{...old,id:'next',job_id:'next-job',created_at:3}]};
  run=resetPositions(positions,run,next);
  assert.equal(run,'next-job');assert.equal(positions.size,0);
  const defaults=project(next,{now:100});
  const current=refreshNodes(defaults,positions);
  assert.deepEqual(current.nodes.find(node=>node.id==='console').position,consoleNode.position);
  const freshPage=refreshNodes(project(structuredClone(next),{now:100}),new Map());
  assert.deepEqual(current.nodes.map(node=>({id:node.id,position:node.position})),
    freshPage.nodes.map(node=>({id:node.id,position:node.position})));
});

test('one observed Python Worker contains runtime and SDK roles with an exec-backed integration relationship',()=>{
  const graph=project(withTerminalIngress(),{now:100});
  const worker=graph.nodes.find(node=>node.id==='python-worker');
  const children=graph.nodes.filter(node=>node.parentId===worker.id).sort((a,b)=>a.position.x-b.position.x);
  assert.equal(worker.data.group,true);assert.equal(children.length,2);
  assert.deepEqual(children.map(node=>node.data.title),['Agent Kit Runtime','Claude SDK Connection']);
  assert.ok(children.every(node=>node.data.kind==='logical-role'&&node.data.raw.container_id===worker.id));
  assert.equal(children[0].position.x,30);assert.equal(worker.width-children[1].position.x-children[1].width,30);
  assert.ok(children[1].position.x-children[0].position.x-children[0].width>=100);
  assert.ok(children.every(node=>worker.height-node.position.y-node.height>=40));
  const integration=graph.edges.find(edge=>edge.source===children[0].id&&edge.target===children[1].id);
  assert.equal(integration.data.label,'SDK integration in use');
  assert.equal(integration.animated,false);assert.equal(integration.data.receivedAt,0);
  assert.equal(integration.data.category,'logical code relationship');
  const stopped=withTerminalIngress();stopped.nodes.find(node=>node.id==='exec').exec_running=false;
  assert.ok(!project(stopped,{now:100}).edges.some(edge=>edge.data.label==='SDK integration in use'));
  const exec=graph.edges.find(edge=>edge.data.label==='SDK exec running');
  const post=graph.edges.find(edge=>edge.data.label==='original native record POST');
  assert.equal(exec.source,children[1].id);assert.equal(post.source,children[1].id);assert.equal(post.target,'terminal');
  const terminal=graph.nodes.find(node=>node.id==='terminal');
  assert.ok(terminal.position.x>worker.position.x+worker.width);
  assert.ok(terminal.position.y>=worker.position.y);
  assert.equal(terminal.data.ports.find(port=>port.id==='observation-out').label,'native records');
  assert.equal(children[1].data.ports.find(port=>port.id==='terminal-out').label,'outbound msgs');
  assert.deepEqual(worker.data.placement.summary,[]);
});

test('factory coordinates retain the captured outer placement and absent sandbox default',()=>{
  const graph=project(withTerminalIngress(),{now:100});
  const expected={console:{x:477.641,y:819.101},temporal:{x:-54.549,y:221.318},
    'go-worker':{x:555.986,y:262.564},'python-worker':{x:380.771,y:-348.615},
    model:{x:2105.68,y:194.407},architecture:{x:1917.35,y:649.417},
    terminal:{x:1449.53,y:740.825},sandbox:{x:1275.78,y:6.82843}};
  for(const [id,position] of Object.entries(expected))assert.deepEqual(graph.nodes.find(node=>node.id===id).position,position,id);
  const placement=graph.nodes.find(node=>node.id==='sandbox').data.placement;
  assert.equal(placement.nodeBoundary,'');assert.deepEqual(placement.summary,[]);
  assert.equal(placement.boundary,'Inside the job sandbox');
  assert.ok(placement.roles.includes('Native process guard'));assert.ok(placement.roles.includes('Skills and plugins'));
  for(const role of ['runtime','sdk'])assert.equal(graph.nodes.find(node=>node.id===`python-worker:${role}`).data.subtitle,'');
  assert.equal(graph.nodes.find(node=>node.id==='python-worker').data.subtitle,'Python Worker');
});

test('model facts expose directed server observations at the exact sandbox boundary, without new cards',()=>{
  const snapshot=withModelRequest(),graph=project(snapshot,{now:100});
  const edges=graph.edges.filter(edge=>edge.data.label.startsWith('model HTTP'));
  assert.equal(edges.length,2);assert.deepEqual(edges.map(edge=>[edge.source,edge.target]),[['sandbox','model'],['model','sandbox']]);
  assert.ok(edges.every(edge=>!edge.animated&&edge.data.sustained));
  assert.ok(!graph.nodes.some(node=>node.data.kind==='model-request'));
  assert.equal(graph.nodes.find(node=>node.id==='model').data.title,'Synthetic Model API');
  assert.match(graph.byId.get('model').purpose,/Scripted Anthropic HTTP replies/);
  for(const change of ['stale','unavailable','wrong-run','wrong-server','wrong-client','docker-gap','replaced']){
    const copy=structuredClone(snapshot),fact=copy.nodes.at(-1);
    if(change==='stale')fact.metadata_observed_at=94;
    if(change==='unavailable')copy.sources['model HTTP']='disconnected';
    if(change==='wrong-run')fact.run_id='other';
    if(change==='wrong-server')fact.server_container_id='other';
    if(change==='wrong-client')fact.client_container_id='other';
    if(change==='docker-gap')copy.sources.docker='disconnected';
    if(change==='replaced')copy.nodes.find(node=>node.id==='sandbox').address_observed_at=94;
    assert.ok(!project(copy,{now:100}).edges.some(edge=>edge.source==='model'||edge.target==='model'),change);
  }
  const fact=snapshot.nodes.at(-1);fact.outcome='complete';
  assert.ok(!project(snapshot,{now:100}).edges.some(edge=>edge.source==='model'||edge.target==='model'));
  fact.request_activity_at=100;fact.response_activity_at=100;
  const fast=project(snapshot,{now:100}).edges.filter(edge=>edge.source==='model'||edge.target==='model');
  assert.equal(fast.length,2);assert.ok(fast.every(edge=>edge.animated&&!edge.data.sustained));
  assert.ok(project(snapshot,{now:100,replay:true}).edges.every(edge=>!edge.animated));
});

test('present role ports and public attachment geometry stay fixed across connection lifetimes and model correlation',()=>{
  const snapshot=withModelRequest();
  snapshot.nodes.find(node=>node.id==='stream').run_id='agent-run';
  const geometry=graph=>graph.nodes.map(node=>({id:node.id,handles:node.handles,
    ports:node.data.ports.map(({id,type,side,top,label})=>({id,type,side,top,label}))}));
  const baseline=geometry(project(snapshot,{now:100}));
  for(const state of ['missing','stale','quiet','receiving','correlated','complete']){
    const copy=structuredClone(snapshot),fact=copy.nodes.at(-1);
    if(state==='missing')copy.nodes.pop();
    if(state==='stale')fact.metadata_observed_at=90;
    if(state==='receiving'){fact.request_activity_at=100;fact.response_activity_at=100;}
    if(state==='complete')fact.outcome='complete';
    if(state==='correlated')copy.model_correlations=[{response_id:'msg_response',workflow_id:'workflow',run_id:'agent-run',connection_id:'connection'}];
    assert.deepEqual(geometry(project(copy,{now:100})),baseline,state);
  }
  const quiet=project(sample(),{now:110});
  const expected={console:['workflow-stream-in','signal-out','update-out','query-out'],
    temporal:['signal-in','update-in','query-in','workflow-result-in','activity-result-in','workflow-task-out','activity-task-out','workflow-stream-out'],
    'go-worker':['control-out','workflow-task-in','activity-task-in','workflow-result-out','activity-result-out'],
    'python-worker':[],'python-worker:runtime':['workflow-task-in','activity-task-in','workflow-result-out','activity-result-out','signal-out','sdk-call-out'],
    'python-worker:sdk':['sdk-out','terminal-out','sdk-call-in','signal-out','activity-task-in','activity-result-out'],terminal:['terminal-in','observation-out'],
    model:['model-request-in','model-response-out'],sandbox:['control-in','model-request-out','model-response-in'],
    process:['records-out','model-request-out','model-response-in'],exec:['sdk-in','records-in'],
    stream:['observation-in'],'owner:owner:owner-run':[]};
  for(const [id,ids] of Object.entries(expected)){
    const node=quiet.nodes.find(node=>node.id===id);
    assert.deepEqual(node.data.ports.map(port=>port.id).sort(),ids.sort(),id);
    for(const port of node.data.ports){
      assert.ok(port.label||port.labelDelegatedTo==='process',id+':'+port.id);
      assert.ok(['left','right'].includes(port.side),id+':'+port.id);
      assert.ok(port.top>=0&&port.top<node.height-40,id+':'+port.id);
      assert.ok(port.used||port.tone==='#777381');
    }
  }
  const component=readFileSync(new URL('../src/ResourceNode.svelte',import.meta.url),'utf8');
  assert.match(component,/\{#each data\.ports as port\}/);
  assert.ok(!component.includes('Container boundary'));
});

test('role-specific handle lanes preserve input/output meaning and readable Temporal sections',()=>{
  const graph=project(sample(),{now:100}),node=id=>graph.nodes.find(n=>n.id===id);
  for(const [id,direct,external] of [['python-worker:runtime','sdk-call-out','left'],['python-worker:sdk','sdk-call-in','right']]){
    for(const port of node(id).data.ports){
      assert.equal(port.side,port.id===direct?(external==='left'?'right':'left'):external,`${id}:${port.id}`);
      assert.equal(port.type,port.id.endsWith('-in')?'target':'source');
    }
  }
  const temporal=node('temporal'),inputs=['signal-in','update-in','query-in','workflow-result-in','activity-result-in'];
  const outputs=['workflow-task-out','activity-task-out','workflow-stream-out'];
  assert.deepEqual(temporal.data.portSections,[{label:'Input',top:90},{label:'Output',top:290,divider:265}]);
  for(const [ids,type,low,high] of [[inputs,'target',102,253],[outputs,'source',302,393]]){
    const rows=ids.map(id=>temporal.data.ports.find(p=>p.id===id));
    assert.equal(rows.length,ids.length);
    for(const port of rows){assert.equal(port.type,type);assert.equal(port.side,'right');assert.ok(port.top>=low&&port.top<=high);}
    assert.ok(rows.every((port,index)=>!index||port.top-rows[index-1].top>=30));
  }
  assert.ok(temporal.data.portSections[1].divider>240+12);
  assert.ok(temporal.data.portSections[1].divider<290-12);
  assert.ok(380+12<temporal.height-35);
  assert.equal(node('model').data.ports.find(p=>p.id==='model-response-out').side,'left');
  assert.deepEqual(node('go-worker').data.ports.map(({id,side})=>[id,side]),[
    ['control-out','right'],['workflow-task-in','left'],['activity-task-in','left'],['workflow-result-out','right'],['activity-result-out','right']]);
  const component=readFileSync(new URL('../src/ResourceNode.svelte',import.meta.url),'utf8');
  assert.match(component,/data\.portSections \?\? \[\]/);assert.match(component,/class="port-divider"/);
});

test('outward port sections separate semantic directions without moving the direct SDK handles',()=>{
  const graph=project(sample(),{now:100});
  const cases=[['python-worker:runtime','left',['Input','Output']],['python-worker:sdk','right',['Input','Output']],['process','right',['Output','Input']]];
  for(const [id,side,labels] of cases){
    const node=graph.nodes.find(n=>n.id===id),sections=node.data.portSections;
    assert.deepEqual(sections.map(s=>s.label),labels,id);
    assert.ok(sections.every(s=>s.side===side),id);
    const external=node.data.ports.filter(p=>!p.id.startsWith('sdk-call-')&&!(id==='process'&&p.id==='records-out'));
    assert.ok(external.every(p=>p.side===side),id);
    for(let i=0;i<sections.length;i++){
      const section=sections[i],type=section.label==='Input'?'target':'source';
      const ports=external.filter(p=>p.type===type).sort((a,b)=>a.top-b.top);
      assert.ok(ports.length>0,id);
      assert.ok(ports[0].top-section.top>=30,id);
      assert.ok(ports.every((p,j)=>!j||p.top-ports[j-1].top>=30),id);
      assert.ok(ports.at(-1).top+12<node.height-50,id);
      if(i===0)assert.ok(ports.at(-1).top+12<sections[1].divider,id);
      else assert.ok(section.divider<section.top-12,id);
    }
    const parent=graph.nodes.find(n=>n.id===node.parentId);
    assert.ok(parent.height-node.position.y-node.height>=50,id);
    assert.equal(node.draggable,false,id);
  }
  const runtime=graph.nodes.find(n=>n.id==='python-worker:runtime');
  const sdk=graph.nodes.find(n=>n.id==='python-worker:sdk');
  assert.equal(runtime.data.ports.find(p=>p.id==='sdk-call-out').top,275);
  assert.equal(sdk.data.ports.find(p=>p.id==='sdk-call-in').top,175);
  const cli=graph.nodes.find(n=>n.id==='process');
  assert.equal(cli.data.ports.find(p=>p.id==='records-out').side,'left');
  assert.equal(cli.data.portSections.filter(section=>section.side==='left').length,0);
  const request=cli.data.ports.find(p=>p.id==='model-request-out'),response=cli.data.ports.find(p=>p.id==='model-response-in');
  assert.equal(request.type,'source');assert.equal(response.type,'target');assert.ok(response.top>request.top);
  const component=readFileSync(new URL('../src/ResourceNode.svelte',import.meta.url),'utf8');
  assert.match(component,/class:right=\{section\.side==='right'\}/);
});

test('declared connection pairs produce native edges with source-to-target animation independent of handle side',()=>{
  const snapshot=withWorkflowStream();snapshot.workflow_stream.subscriptions[0].received_at=100;
  const graph=project(snapshot,{now:100}),lookup=new Map(),parents=new Map();
  adoptUserNodes(graph.nodes,lookup,parents,{});
  assert.equal(architecture.animationDirection,'source-to-target');
  const ports=new Map(architecture.ports.map(port=>[port[0],port]));
  assert.equal(ports.size,architecture.ports.length);
  for(const [role,ids] of Object.entries(architecture.rolePorts)){
    assert.equal(new Set(ids).size,ids.length,role);
    for(const id of ids)assert.ok(ports.has(id),`${role}:${id}`);
  }
  for(const [out,declaration] of Object.entries(architecture.connections)){
    assert.equal(ports.get(out)[1],'source');assert.equal(ports.get(declaration.input)[1],'target');
    for(const [from,to] of declaration.pairs){
      assert.ok(architecture.roles[from]&&architecture.roles[to]);
      assert.ok(architecture.rolePorts[from].includes(out),`${from}:${out}`);
      assert.ok(architecture.rolePorts[to].includes(declaration.input),`${to}:${declaration.input}`);
    }
  }
  for(const edge of graph.edges){
    const source=graph.nodes.find(n=>n.id===edge.source),target=graph.nodes.find(n=>n.id===edge.target);
    const declaration=architecture.connections[edge.sourceHandle];
    assert.equal(edge.targetHandle,declaration.input);
    assert.ok(declaration.pairs.some(([from,to])=>from===source.data.role&&to===target.data.role));
    const position=getEdgePosition({id:edge.id,sourceNode:lookup.get(edge.source),targetNode:lookup.get(edge.target),
      sourceHandle:edge.sourceHandle,targetHandle:edge.targetHandle,connectionMode:'strict'});
    assert.ok(position);assert.match(getBezierPath(position)[0],/C/);
    assert.equal(edge.type,'default');assert.equal(edge.markerEnd.type,'arrowclosed');
  }
  const edge=graph.edges.find(e=>e.sourceHandle==='workflow-stream-out');
  assert.equal(edge.source,'temporal');assert.equal(edge.target,'console');assert.equal(edge.animated,true);
});

test('actual Docker sandbox shape retains native renderable ports before and after model correlation',()=>{
  const snapshot=withModelRequest();
  Object.assign(snapshot.nodes.find(node=>node.id==='sandbox'),{
    service:'',compose_project:'example',container_created_at:'1970-01-01T00:01:30Z'});
  snapshot.nodes.find(node=>node.id==='stream').run_id='agent-run';
  let handles;
  for(const correlated of [false,true,false]){
    snapshot.model_correlations=correlated?[{response_id:'msg_response',workflow_id:'workflow',run_id:'agent-run',connection_id:'connection'}]:[];
    const graph=project(snapshot,{now:100}),lookup=new Map(),parents=new Map();
    const sandbox=graph.nodes.find(node=>node.id==='sandbox');
    assert.deepEqual(sandbox.data.ports.map(port=>port.id),['control-in','model-request-out','model-response-in']);
    if(handles)assert.deepEqual(sandbox.handles,handles);else handles=sandbox.handles;
    adoptUserNodes(graph.nodes,lookup,parents,{});
    const edges=graph.edges.filter(edge=>edge.source==='model'||edge.target==='model');
    assert.equal(edges.length,2);
    assert.deepEqual(edges.map(edge=>[edge.source,edge.target]),correlated?
      [['process','model'],['model','process']]:[['sandbox','model'],['model','sandbox']]);
    for(const edge of edges){
      const position=getEdgePosition({id:edge.id,sourceNode:lookup.get(edge.source),targetNode:lookup.get(edge.target),
        sourceHandle:edge.sourceHandle,targetHandle:edge.targetHandle,connectionMode:'strict'});
      assert.ok(position);assert.ok([position.sourceX,position.sourceY,position.targetX,position.targetY].every(Number.isFinite));
      assert.match(getBezierPath({...position,...edge.pathOptions})[0],/C/);
    }
  }
});

test('Sandbox delegates only duplicate model text to the observed Claude card while keeping truthful boundary endpoints',()=>{
  const snapshot=withModelRequest();snapshot.nodes.find(node=>node.id==='stream').run_id='agent-run';
  const binding={response_id:'msg_response',workflow_id:'workflow',run_id:'agent-run',connection_id:'connection'};
  const initial=project(snapshot,{now:100}),sandbox=initial.nodes.find(node=>node.id==='sandbox');
  const modelPorts=node=>node.data.ports.filter(port=>port.id.startsWith('model-'));
  const geometry=node=>modelPorts(node).map(({id,side,top,label,labelDelegatedTo})=>({id,side,top,label,labelDelegatedTo}));
  const baseline=geometry(sandbox);
  for(const mode of ['uncorrelated','correlated','mixed','quiet','unavailable']){
    const copy=structuredClone(snapshot);
    if(['correlated','mixed'].includes(mode))copy.model_correlations=[binding];
    if(mode==='mixed')copy.nodes.push({...copy.nodes.at(-1),id:'pending-model-request',response_id:'not-yet-observed',send_generation:0,response_started_at:0});
    if(mode==='quiet')Object.assign(copy.nodes.at(-1),{outcome:'complete',request_activity_at:0,response_activity_at:0});
    if(mode==='unavailable')copy.sources['model HTTP']='disconnected';
    const graph=project(copy,{now:100}),parent=graph.nodes.find(node=>node.id==='sandbox');
    const cli=graph.nodes.find(node=>node.id==='process');
    assert.deepEqual(geometry(parent),baseline,mode);assert.deepEqual(parent.handles,sandbox.handles,mode);
    for(const port of modelPorts(parent)){
      const childPort=modelPorts(cli).find(child=>child.id===port.id);
      assert.equal(port.label,'');assert.equal(port.labelDelegatedTo,cli.id);
      assert.equal(port.top,cli.position.y+childPort.top);
      assert.ok(parent.handles.some(handle=>handle.id===port.id));
    }
    assert.deepEqual([...modelPorts(parent),...modelPorts(cli)].filter(port=>port.label).map(port=>port.label),['request','response']);
    const edges=graph.edges.filter(edge=>edge.source==='model'||edge.target==='model');
    if(mode==='uncorrelated')assert.deepEqual(edges.map(edge=>[edge.source,edge.target]),[['sandbox','model'],['model','sandbox']]);
    if(mode==='correlated')assert.deepEqual(edges.map(edge=>[edge.source,edge.target]),[['process','model'],['model','process']]);
    if(mode==='mixed'){
      assert.equal(edges.filter(edge=>edge.source==='process'||edge.target==='process').length,2);
      assert.equal(edges.filter(edge=>edge.source==='sandbox').length,1);
    }
    const lookup=new Map(),parents=new Map();adoptUserNodes(graph.nodes,lookup,parents,{});
    for(const edge of edges){
      assert.match(edge.data.reference,/HTTP peer identifies the Sandbox; PID ownership is unknown/);
      assert.ok(getEdgePosition({id:edge.id,sourceNode:lookup.get(edge.source),targetNode:lookup.get(edge.target),
        sourceHandle:edge.sourceHandle,targetHandle:edge.targetHandle,connectionMode:'strict'}));
    }
  }
  snapshot.nodes=snapshot.nodes.filter(node=>node.id!=='process');
  const absent=project(snapshot,{now:100}),boundary=absent.nodes.find(node=>node.id==='sandbox');
  assert.deepEqual(modelPorts(boundary).map(port=>port.label),['request','response']);
  assert.deepEqual(boundary.handles,sandbox.handles);
  assert.deepEqual(absent.edges.filter(edge=>edge.source==='model'||edge.target==='model').map(edge=>[edge.source,edge.target]),
    [['sandbox','model'],['model','sandbox']]);
});

test('records delivery enters from beside its compact parent without crossing the parent heading',()=>{
  const snapshot=sample(),id='a'.repeat(64);
  snapshot.observer={hostname:id.slice(0,12)};
  snapshot.nodes.push({id,kind:'container',service:'architecture',status:'running'});
  const graph=project(snapshot,{now:100}),lookup=new Map(),parents=new Map();
  adoptUserNodes(graph.nodes,lookup,parents,{});
  const edge=graph.edges.find(edge=>edge.target==='stream');
  const position=getEdgePosition({id:edge.id,sourceNode:lookup.get(edge.source),targetNode:lookup.get(edge.target),
    sourceHandle:edge.sourceHandle,targetHandle:edge.targetHandle,connectionMode:'strict'});
  const path=getBezierPath({...position,...edge.pathOptions})[0];
  const [x0,y0,x1,y1,x2,y2,x3,y3]=path.match(/-?\d+(?:\.\d+)?/g).map(Number);
  assert.equal(y2,y3);assert.ok(x2<x3);
  assert.equal(edge.type,'default');assert.equal(position.sourcePosition,'right');assert.equal(position.targetPosition,'left');
  const parent=graph.nodes.find(node=>node.id===id),child=graph.nodes.find(node=>node.id==='stream');
  const python=graph.nodes.find(node=>node.id==='python-worker'),temporal=graph.nodes.find(node=>node.id==='temporal');
  const terminal=graph.nodes.find(node=>node.id==='terminal');
  assert.ok(python.position.x+python.width<terminal.position.x);
  assert.ok(terminal.position.x+terminal.width<parent.position.x);
  assert.equal(edge.source,terminal.id);assert.equal(edge.target,child.id);
  assert.equal(edge.data.category,'subscription delivery');
  assert.match(edge.data.reference,/initiates an exact-run HTTP GET/);
  assert.match(edge.data.reference,/not a terminal-initiated push, WebSocket or TCP setup direction/);
  assert.equal(terminal.data.ports.find(port=>port.id==='observation-out').label,'native records');
  assert.equal(child.data.ports.find(port=>port.id==='observation-in').label,'records');
  const consoleNode=graph.nodes.find(node=>node.id==='console');
  assert.ok(consoleNode.position.y>python.position.y+python.height);
  assert.ok(consoleNode.position.x+consoleNode.width<parent.position.x);
  assert.ok(parent.position.x-python.position.x-python.width>=150);
  assert.ok(parent.position.x>temporal.position.x+temporal.width||parent.position.y>temporal.position.y+temporal.height);
  for(let step=0;step<=1000;step++){
    const t=step/1000,u=1-t;
    const x=u*u*u*x0+3*u*u*t*x1+3*u*t*t*x2+t*t*t*x3;
    const y=u*u*u*y0+3*u*u*t*y1+3*u*t*t*y2+t*t*t*y3;
    const inHeading=x>=parent.position.x&&x<=parent.position.x+parent.width&&
      y>=parent.position.y&&y<=parent.position.y+child.position.y;
    assert.ok(!inHeading,`records curve intersects parent heading at ${t}`);
  }
});

test('unique original model response IDs correlate a Claude role without claiming its socket or replay pulses',()=>{
  const snapshot=withModelRequest(),fact=snapshot.nodes.at(-1);
  snapshot.nodes.find(node=>node.id==='stream').run_id='agent-run';
  snapshot.model_correlations=[{response_id:'msg_response',workflow_id:'workflow',run_id:'agent-run',connection_id:'connection',ambiguous:false}];
  fact.request_activity_at=100;fact.response_activity_at=100;
  const graph=project(snapshot,{now:100}),edges=graph.edges.filter(edge=>edge.data.label.startsWith('native model'));
  assert.equal(edges.length,2);assert.deepEqual(edges.map(edge=>[edge.source,edge.target]),[['process','model'],['model','process']]);
  assert.ok(edges.every(edge=>!edge.animated)); // A newly available correlation is not another HTTP fact.
  assert.match(edges[1].data.reference,/logical correlation, not socket\/PID ownership/);
  fact.request_connection_id='connection';fact.response_connection_id='connection';
  assert.ok(project(snapshot,{now:100}).edges.filter(edge=>edge.data.label.startsWith('native model')).every(edge=>edge.animated));
  for(const change of ['ambiguous-id','wrong-run','native-failure','two-roles','duplicate-response']){
    const copy=structuredClone(snapshot);
    if(change==='ambiguous-id')copy.model_correlations[0].ambiguous=true;
    if(change==='wrong-run')copy.model_correlations[0].run_id='other';
    if(change==='native-failure')copy.nodes.find(node=>node.id==='stream').status='disconnected';
    if(change==='two-roles')copy.nodes.push({...copy.nodes.find(node=>node.id==='process'),id:'other-process'});
    if(change==='duplicate-response')copy.nodes.at(-1).response_unique=false;
    const fallback=project(copy,{now:100});
    assert.equal(fallback.edges.filter(edge=>edge.data.label.startsWith('model HTTP')).length,2,change);
    assert.ok(!fallback.edges.some(edge=>edge.data.label.startsWith('native model')),change);
  }
  snapshot.nodes.push({...fact,id:'second-request',request_id:'second'});
  const concurrent=project(snapshot,{now:100}).edges;
  assert.equal(new Set(concurrent.map(edge=>edge.id)).size,concurrent.length);
  // Use the installed native router to verify visibly curved opposing-port geometry.
  const lookup=new Map(),parents=new Map(),current=project(snapshot,{now:100});
  adoptUserNodes(current.nodes,lookup,parents,{});
  for(const edge of current.edges.filter(edge=>edge.data.label.startsWith('native model'))){
    const position=getEdgePosition({id:edge.id,sourceNode:lookup.get(edge.source),targetNode:lookup.get(edge.target),
      sourceHandle:edge.sourceHandle,targetHandle:edge.targetHandle,connectionMode:'strict'});
    assert.ok(position);assert.ok(Math.abs(position.sourceX-position.targetX)>=100);
    assert.ok(Math.abs(position.sourceY-position.targetY)>=30);
    assert.match(getBezierPath(position)[0],/C/);
  }
});

test('actual live SSE handler refreshes the page clock before projecting fresh quiet membership',()=>{
  const mount=appScript.find(node=>node.type==='ExpressionStatement'&&node.expression.callee?.name==='onMount').expression.arguments[0];
  const handler=mount.body.body.find(node=>node.type==='ExpressionStatement'&&node.expression.type==='AssignmentExpression'&&
    node.expression.left.property?.name==='onmessage').expression.right;
  const deliver=new Function('state','data','Date',`let {snapshot,connection,replay,now}=state;
    const nodePositions=state.nodePositions??new Map();let positionRun=state.positionRun??'';
    ${appSource.slice(admissionReset.start,admissionReset.end)};
    (${appSource.slice(handler.start,handler.end)})({data:JSON.stringify(data)});return {snapshot,connection,replay,now,nodePositions,positionRun};`);
  let state={snapshot:sample(),connection:'live',replay:null,now:100};
  for(let index=0;index<12;index++){
    const snapshot=withTerminalIngress(),received=100.2+index*0.45;
    const subscription=snapshot.nodes.find(node=>node.id==='terminal-ingress');
    subscription.metadata_observed_at=received-0.1;subscription.last_activity_at=95;
    for(const id of ['terminal','python-worker'])snapshot.nodes.find(node=>node.id===id).address_observed_at=received-0.12;
    state.now=received-0.2;
    state=deliver(state,snapshot,{now:()=>received*1000});
    if(index===0)state.nodePositions.set('console',{x:-777,y:222});
    assert.deepEqual(state.nodePositions.get('console'),{x:-777,y:222});
    const graph=appGraph(project,state.snapshot,'',state.now,state.replay,0,state.connection);
    assert.ok(graph.edges.some(edge=>edge.target==='terminal'&&edge.data.label==='original native record POST'));
    assert.ok(!graph.nodes.some(node=>node.data.kind==='subscription'));
    assert.equal(graph.edges.find(edge=>edge.target==='terminal').animated,false);
  }
  const expired=appGraph(project,state.snapshot,'',state.now+6,null,0,'live');
  assert.ok(!expired.edges.some(edge=>edge.target==='terminal'));
  const closed=structuredClone(state.snapshot);closed.nodes.find(node=>node.id==='terminal-ingress').source_open=false;
  assert.ok(!appGraph(project,closed,'',state.now,null,0,'live').edges.some(edge=>edge.target==='terminal'));
  const unavailable=structuredClone(state.snapshot);unavailable.sources['native ingress']='disconnected';
  assert.ok(!appGraph(project,unavailable,'',state.now,null,0,'live').edges.some(edge=>edge.target==='terminal'));
  const replay=[{event:{observed_at:state.now},snapshot:state.snapshot}];
  const recorded={...state,replay};
  assert.deepEqual(deliver(recorded,sample(),{now:()=>999000}),recorded);
  assert.ok(appGraph(project,state.snapshot,'',999,replay,0,'recorded replay').edges.some(edge=>edge.target==='terminal'));
  const next=withTerminalIngress(),previous=next.nodes.find(node=>node.id==='workflow');
  next.nodes.push({...previous,id:'next-admission',job_id:'next-job',created_at:3});
  const admitted=deliver(state,next,{now:()=>(state.now+1)*1000});
  assert.equal(admitted.positionRun,'next-job');assert.equal(admitted.nodePositions.size,0);
});

test('inner rows use consistent side and footer spacing after each header or reserved port lane',()=>{
  const snapshot=withTerminalIngress(),id='a'.repeat(64);
  snapshot.observer={hostname:id.slice(0,12)};
  snapshot.nodes.push({id,kind:'container',service:'architecture',status:'running'});
  const graph=project(snapshot,{now:100});
  const rows={};
  for(const parentId of ['go-worker','python-worker','sandbox',id]){
    const parent=graph.nodes.find(node=>node.id===parentId),children=graph.nodes.filter(node=>node.parentId===parentId);
    assert.equal(children.length,['python-worker','sandbox'].includes(parentId)?2:1);
    assert.equal(Math.min(...children.map(child=>child.position.x)),30);
    assert.equal(parent.width-Math.max(...children.map(child=>child.position.x+child.width)),30);
    assert.equal(parent.height-Math.max(...children.map(child=>child.position.y+child.height)),50);
    rows[parentId]=children[0].position.y;
    assert.ok(children.every(child=>child.position.y===rows[parentId]));
    if(parentId==='go-worker'){
      assert.equal(children[0].height,180);
      assert.ok(parent.data.ports.every(port=>port.top+30<rows[parentId]));
    }
  }
  assert.equal(rows['python-worker'],rows[id]);assert.ok(rows[id]<140);
  assert.ok(rows.sandbox<200);assert.ok(rows['go-worker']<220);
  const lifecycle=graph.nodes.find(node=>node.id==='sandbox').data.ports.find(port=>port.id==='control-in');
  assert.ok(lifecycle.top+30<rows.sandbox);
});

test('lifecycle handles describe Docker correlation and never imply a listening Sandbox transport',()=>{
  const snapshot=sample(),initial=project(snapshot,{now:100});
  for(const [id,portId] of [['go-worker','control-out'],['sandbox','control-in']]){
    const port=initial.nodes.find(node=>node.id===id).data.ports.find(port=>port.id===portId);
    assert.equal(port.label,'lifecycle');assert.equal(port.used,false);
  }
  assert.ok(!initial.edges.some(edge=>edge.data.label==='lifecycle observed'));
  snapshot.events.push({source:'docker event',action:'start',id:'sandbox',observed_at:100});
  const active=project(snapshot,{now:100}),edge=active.edges.find(edge=>edge.data.label==='lifecycle observed');
  assert.ok(edge);assert.equal(edge.data.category,'logical lifecycle correlation');
  assert.match(edge.data.reference,/not a listening Sandbox port, direct socket route or persistent/);
  assert.ok(!project(snapshot,{now:101}).edges.some(edge=>edge.data.label==='lifecycle observed'));
});

test('public fixed geometry survives fresh native adoption without a measurement reset',()=>{
  const lookup=new Map(),parents=new Map(),snapshot=withTerminalIngress();
  for(let step=0;step<40;step++){
    const now=100+step*0.025;
    const graph=project(structuredClone(snapshot),{now});
    adoptUserNodes(graph.nodes,lookup,parents,{});
    for(const node of graph.nodes){
      assert.ok(nodeHasDimensions(lookup.get(node.id)),node.id);
      assert.ok(!Object.hasOwn(node,'measured'));
      assert.ok(Array.isArray(node.handles));
      assert.equal(node.handles.length,node.data.ports.length);
      assert.ok(node.handles.every(handle=>node.data.ports.some(port=>port.id===handle.id)));
    }
    for(const edge of graph.edges){
      const position=getEdgePosition({id:edge.id,sourceNode:lookup.get(edge.source),targetNode:lookup.get(edge.target),
        sourceHandle:edge.sourceHandle,targetHandle:edge.targetHandle,connectionMode:'strict'});
      assert.ok(position,edge.data.label);
      assert.ok([position.sourceX,position.sourceY,position.targetX,position.targetY].every(Number.isFinite));
    }
  }
  const source=readFileSync(new URL('../src/FramePath.svelte',import.meta.url),'utf8');
  const ast=parse(source).instance.content.body;
  const effect=ast.find(node=>node.type==='ExpressionStatement'&&node.expression.callee?.name==='$effect').expression.arguments[0];
  const fits=[];
  const runFrame=new Function('architecture','store','signature','framed','fitBounds',`(${source.slice(effect.start,effect.end)})();return framed;`);
  const frame=(...args)=>runFrame(architecture,...args);
  let framed=frame({width:1000,height:600,viewportInitialized:false},'job:false:false','',(...args)=>fits.push(args));
  assert.equal(fits.length,0);
  framed=frame({width:1000,height:600,viewportInitialized:true},'job:false:false',framed,(...args)=>fits.push(args));
  assert.equal(fits.length,1);
  const bounds=fits[0][0];
  for(const node of project(withTerminalIngress(),{now:100}).nodes.filter(node=>!node.parentId)){
    assert.ok(node.position.x>=bounds.x&&node.position.y>=bounds.y,node.id);
    assert.ok(node.position.x+node.width<=bounds.x+bounds.width&&node.position.y+node.height<=bounds.y+bounds.height,node.id);
  }
  framed=frame({width:1000,height:600,viewportInitialized:true},'job:false:false',framed,(...args)=>fits.push(args));
  assert.equal(fits.length,1);
  frame({width:800,height:600,viewportInitialized:true},'job:true:false',framed,(...args)=>fits.push(args));
  assert.equal(fits.length,2);
});

test('API subscriber metadata stays history-only and cannot invent a Console native hop',()=>{
  const snapshot=withTerminalIngress();
  snapshot.nodes.push({id:'second-request',kind:'subscription',source_open:true});
  const graph=project(snapshot,{now:100});
  assert.ok(!graph.nodes.some(node=>node.data.kind==='subscription'));
  assert.ok(graph.edges.some(edge=>edge.target==='terminal'&&edge.data.label==='original native record POST'));
  assert.equal(graph.byId.get('second-request').source_open,true);
  snapshot.nodes.find(node=>node.id==='workflow').closed=true;
  const completed=project(snapshot,{now:100});
  assert.ok(!completed.edges.some(edge=>edge.data.label==='owner API read'));
  assert.ok(completed.byId.get('workflow').closed);
  assert.equal(snapshot.events[0].action,'admission snapshot');
  for(const [id,handle] of [['console','dispatch-out'],['temporal','dispatch-in']]){
    const node=completed.nodes.find(node=>node.id===id);
    assert.ok(!node.data.ports.some(port=>port.id===handle));
    assert.ok(!node.handles.some(port=>port.id===handle));
  }
});

test('guest output faces the inner corridor with separated attachment levels',()=>{
  const graph=project(sample(),{now:100});
  const cli=graph.nodes.find(node=>node.id==='process'),relay=graph.nodes.find(node=>node.id==='exec');
  const group=graph.nodes.find(node=>node.id==='sandbox');
  assert.ok(cli.position.x-relay.position.x-relay.width>=100);
  assert.equal(relay.position.x,30);assert.equal(group.width-cli.position.x-cli.width,30);
  const edge=graph.edges.find(edge=>edge.data.label==='output observed');
  const out=cli.data.ports.find(port=>port.id===edge.sourceHandle),input=relay.data.ports.find(port=>port.id===edge.targetHandle);
  assert.equal(out.side,'left');assert.equal(input.side,'right');
  assert.equal(out.top,180);assert.equal(input.top,120);
  assert.equal(out.type,'source');assert.equal(input.type,'target');
  assert.equal(edge.source,cli.id);assert.equal(edge.target,relay.id);
  assert.equal(edge.type,'default');assert.equal(edge.pathOptions.curvature,0.25);
  assert.equal(edge.markerEnd.type,'arrowclosed');
  assert.ok(Math.abs(cli.position.y+out.top-relay.position.y-input.top)>=60);
  assert.ok(out.top>100&&out.top<cli.height-60);
  assert.ok(input.top>100&&input.top<relay.height-100);
});

test('logical guest output remains idle between validated outputs and only output refreshes its pulse',()=>{
  const snapshot=sample(),stream=snapshot.nodes.find(n=>n.id==='stream');
  const output=now=>project(snapshot,{now}).edges.find(edge=>edge.sourceHandle==='records-out');
  const active=output(100);
  assert.equal(active.data.state,'receiving');assert.equal(active.animated,true);
  assert.match(active.style,/stroke:#7ce4c6/);assert.equal(active.data.receivedAt,100);
  const idle=output(110);
  assert.equal(idle.id,active.id);assert.equal(idle.data.state,'sustained');assert.equal(idle.animated,false);
  assert.match(idle.style,/stroke-width:1\.1/);
  assert.match(idle.data.reference,/Source-defined logical native output path/);
  assert.match(idle.data.reference,/not a measured continuous guard socket/);
  stream.last_record_at=110;stream.last_record_kind='input';
  assert.deepEqual(output(110),idle);
  delete stream.last_output_at;
  assert.equal(output(110).data.state,'sustained');assert.equal(output(110).data.receivedAt,0);
  stream.last_output_at=110;
  assert.equal(output(110).animated,true);
  assert.equal(project(snapshot,{now:110,replay:true}).edges.find(e=>e.sourceHandle==='records-out').animated,false);
});

test('logical guest output withdraws on closed, unknown, unavailable, foreign and ambiguous supporting evidence',()=>{
  const changes={
    'process unknown':s=>delete s.nodes.find(n=>n.id==='process').process_available,
    'process unavailable':s=>s.nodes.find(n=>n.id==='process').process_available=false,
    'process ended':s=>s.nodes.find(n=>n.id==='process').status='no longer observed',
    'process missing':s=>s.nodes=s.nodes.filter(n=>n.id!=='process'),
    'foreign process container':s=>s.nodes.find(n=>n.id==='process').container_id='other',
    'foreign process job':s=>s.nodes.find(n=>n.id==='process').job_id='other',
    'ambiguous process':s=>s.nodes.push({...s.nodes.find(n=>n.id==='process'),id:'other-process'}),
    'exec unavailable':s=>Object.assign(s.nodes.find(n=>n.id==='exec'),{exec_running:null,status:'exec observation unavailable'}),
    'exec ended':s=>s.nodes.find(n=>n.id==='exec').exec_running=false,
    'exec uninspected':s=>delete s.nodes.find(n=>n.id==='exec').exec_observed_at,
    'foreign exec container':s=>s.nodes.find(n=>n.id==='exec').container_id='other',
    'foreign exec job':s=>s.nodes.find(n=>n.id==='exec').job_id='other',
    'ambiguous exec':s=>s.nodes.push({...s.nodes.find(n=>n.id==='exec'),id:'other-exec'}),
    'closed stream':s=>s.nodes.find(n=>n.id==='stream').source_open=false,
    'stream unavailable':s=>s.nodes.find(n=>n.id==='stream').status='disconnected',
    'stream incomplete':s=>s.nodes.find(n=>n.id==='stream').status='incomplete',
    'foreign native source':s=>s.nodes.find(n=>n.id==='stream').source='HTTP membership',
    'foreign run':s=>s.nodes.find(n=>n.id==='stream').run_id='other',
    'unknown run':s=>delete s.nodes.find(n=>n.id==='stream').run_id,
    'foreign workflow':s=>s.nodes.find(n=>n.id==='stream').workflow_id='other',
    'foreign stream job':s=>s.nodes.find(n=>n.id==='stream').job_id='other',
    'ambiguous stream':s=>s.nodes.push({...s.nodes.find(n=>n.id==='stream'),id:'other-stream'}),
    'docker unavailable':s=>s.sources.docker='disconnected',
    'application unavailable':s=>s.sources.application='disconnected',
    'closed admission':s=>s.nodes.find(n=>n.id==='workflow').closed=true,
    'unavailable admission':s=>s.nodes.find(n=>n.id==='workflow').admission_available=false,
    'ambiguous admission':s=>s.nodes.push({...s.nodes.find(n=>n.id==='workflow'),id:'other-admission',agent_run_id:'other'}),
    'stopped sandbox':s=>s.nodes.find(n=>n.id==='sandbox').status='exited',
    'absent sandbox':s=>s.nodes.find(n=>n.id==='sandbox').status='absent at reconciliation',
    'replacement sandbox':s=>s.nodes.find(n=>n.id==='sandbox').id='replacement',
    'ambiguous sandbox':s=>s.nodes.push({...s.nodes.find(n=>n.id==='sandbox'),id:'other-sandbox'}),
  };
  for(const [name,change] of Object.entries(changes)){
    const snapshot=sample();change(snapshot);
    assert.ok(!project(snapshot,{now:100}).edges.some(edge=>edge.sourceHandle==='records-out'),name);
    assert.ok(snapshot.nodes.some(n=>n.id==='stream'),name+' keeps historical source facts');
  }
});

test('every observed connector has a noncollinear native cubic including short guest output',()=>{
  for(const packaged of [false,true]){
    const snapshot=withWorkflowStream();
    snapshot.events.push({source:'docker event',action:'start',id:'sandbox',observed_at:100});
    snapshot.primitive_sources=[];snapshot.primitive_events=[];
    for(const [role,workflow,run,queue] of [['owner','owner','owner-run','agent-kit-go'],['agent','workflow','agent-run','agent-kit-python']]){
      snapshot.primitive_sources.push({source:'temporal-history-v1',workflow_id:workflow,run_id:run,available:true,caught_up:true});
      for(const primitive of ['Activity','WorkflowTask'])snapshot.primitive_events.push({source:'temporal-history-v1',workflow_id:workflow,run_id:run,
        role,job_id:'job',primitive,historical:false,received_at:100,association:'known',task_queue:queue,name:'observed',phase:'started',scheduled_event_id:3});
      for(const primitive of ['Activity','WorkflowTask'])snapshot.primitive_events.push({source:'temporal-history-v1',workflow_id:workflow,run_id:run,
        role,job_id:'job',primitive,historical:false,received_at:100,association:'known',task_queue:queue,name:'observed',phase:'completed',scheduled_event_id:3,
        started_event_id:4,worker_identity:'worker'});
    }
    snapshot.primitive_events.push({source:'temporal-history-v1',workflow_id:'workflow',run_id:'agent-run',role:'agent',job_id:'job',
      primitive:'Activity',historical:false,received_at:100,association:'known',task_queue:'private',name:'claude-agent-sdk-read',phase:'started',scheduled_event_id:3});
    if(packaged){const id='a'.repeat(64);snapshot.observer={hostname:id.slice(0,12)};snapshot.nodes.push({id,kind:'container',service:'architecture',status:'running'});}
    const graph=project(snapshot,{now:100});
    assert.ok(graph.edges.some(edge=>edge.data.label==='output observed'));
    assert.equal(graph.edges.filter(edge=>edge.data.category==='logical history delivery').length,5);
    assert.equal(graph.edges.filter(edge=>edge.data.category==='logical history result').length,4);
    assert.ok(graph.edges.some(edge=>edge.sourceHandle==='workflow-stream-out'));
    function point(node,port){
      const parent=graph.nodes.find(candidate=>candidate.id===node.parentId);
      const [width,height]=[...node.style.matchAll(/(?:width|height):(\d+)px/g)].map(match=>Number(match[1]));
      return {x:node.position.x+(parent?.position.x??0)+(port.side==='right'?width:port.side==='left'?0:width/2),
        y:node.position.y+(parent?.position.y??0)+(port.side==='bottom'?height:port.side==='top'?0:port.top)};
    }
    for(const edge of graph.edges){
      const source=graph.nodes.find(node=>node.id===edge.source),target=graph.nodes.find(node=>node.id===edge.target);
      const out=source.data.ports.find(port=>port.id===edge.sourceHandle),input=target.data.ports.find(port=>port.id===edge.targetHandle);
      const start=point(source,out),end=point(target,input);
      const [path]=getBezierPath({sourceX:start.x,sourceY:start.y,targetX:end.x,targetY:end.y,sourcePosition:out.side,targetPosition:input.side,...edge.pathOptions});
      const [x0,y0,x1,y1,x2,y2,x3,y3]=path.match(/-?\d+(?:\.\d+)?/g).map(Number);
      const deviations=[0.2,0.4,0.6,0.8].map(t=>{
        const u=1-t,x=u*u*u*x0+3*u*u*t*x1+3*u*t*t*x2+t*t*t*x3,y=u*u*u*y0+3*u*u*t*y1+3*u*t*t*y2+t*t*t*y3;
        return Math.abs((end.x-start.x)*(y-start.y)-(end.y-start.y)*(x-start.x))/Math.hypot(end.x-start.x,end.y-start.y);
      });
      assert.equal(edge.type,'default');assert.ok(Math.max(...deviations)>2,edge.data.label+' must visibly deviate from its chord');
    }
  }
});

test('terminal below the SDK has a real producer POST and independent replay response',()=>{
  const snapshot=withTerminalIngress();snapshot.nodes.find(node=>node.id==='stream').last_record_at=0;
  const graph=project(snapshot,{now:100}),terminal=graph.nodes.find(node=>node.id==='terminal'),api=graph.nodes.find(node=>node.id==='console');
  const sdk=graph.nodes.find(node=>node.id==='python-worker:sdk');
  assert.ok(terminal.position.x>api.position.x+api.width);
  assert.equal(sdk.parentId,'python-worker');
  assert.ok(Math.abs(terminal.position.x-api.position.x)>=100);
  assert.ok(!graph.nodes.some(node=>node.data.kind==='subscription'));
  assert.equal(graph.byId.get('terminal-ingress').client_container_id,'python-worker');
  const edge=graph.edges.find(edge=>edge.target==='terminal');
  assert.equal(edge.source,sdk.id);assert.equal(edge.animated,true);assert.match(edge.data.reference,/not terminal viewer rendering/);
  assert.equal(graph.edges.find(edge=>edge.target==='stream').animated,false);
  assert.ok(graph.edges.some(edge=>edge.source==='terminal'&&edge.target==='stream'));
  assert.ok(!graph.edges.some(edge=>edge.source==='console'||edge.source==='python-worker'));
  assert.equal(project(snapshot,{now:102}).edges.find(edge=>edge.target==='terminal').animated,false);
  assert.equal(project(snapshot,{now:100,replay:true}).edges.find(edge=>edge.target==='terminal').animated,false);
  Object.assign(snapshot.nodes.find(node=>node.id==='terminal-ingress'),{source_open:false,last_activity_at:0});
  const closed=project(snapshot,{now:100});
  assert.ok(!closed.edges.some(edge=>edge.target==='terminal'));
  assert.ok(closed.edges.some(edge=>edge.target==='stream'));
});

test('terminal container help or replay cannot invent a subscriber and unavailable membership clears it',()=>{
  for(const change of ['no-subscription','membership-gap','admission-gap','old-snapshot','future-snapshot','wrong-run']){
    const snapshot=withTerminalIngress(),subscription=snapshot.nodes.find(node=>node.id==='terminal-ingress');
    if(change==='no-subscription')snapshot.nodes=snapshot.nodes.filter(node=>node!==subscription);
    if(change==='membership-gap')snapshot.sources['native ingress']='disconnected';
    if(change==='admission-gap')snapshot.sources.application='disconnected';
    if(change==='old-snapshot')subscription.metadata_observed_at=94;
    if(change==='future-snapshot')subscription.metadata_observed_at=101;
    if(change==='wrong-run')subscription.run_id='other-run';
    const graph=project(snapshot,{now:100});
    assert.ok(graph.nodes.some(node=>node.id==='terminal'));
    assert.ok(!graph.edges.some(edge=>edge.target==='terminal'),change);
    assert.ok(graph.edges.some(edge=>edge.target==='stream'));
  }
  for(const change of ['unknown-peer','stopped','old-inspect','future-inspect','docker-gap']){
    const snapshot=withTerminalIngress(),terminal=snapshot.nodes.find(node=>node.id==='terminal');
    if(change==='unknown-peer')snapshot.nodes.find(node=>node.id==='terminal-ingress').client_container_id=null;
    if(change==='stopped')terminal.status='exited';
    if(change==='old-inspect')terminal.address_observed_at=94;
    if(change==='future-inspect')terminal.address_observed_at=101;
    if(change==='docker-gap')snapshot.sources.docker='disconnected';
    const graph=project(snapshot,{now:100});
    assert.ok(!graph.edges.some(edge=>edge.target==='terminal'),change);
    assert.ok(!graph.nodes.some(node=>node.data.kind==='subscription'));
    assert.ok(graph.byId.has('terminal-ingress'));
  }
});

test('native Bezier endpoints visibly bend without a custom edge renderer',()=>{
  const snapshot=withTerminalIngress(),id='a'.repeat(64);
  snapshot.observer={hostname:id.slice(0,12)};
  snapshot.nodes.push({id,kind:'container',service:'architecture',status:'running'});
  const graph=project(snapshot,{now:100});
  function point(node,port){
    const parent=graph.nodes.find(candidate=>candidate.id===node.parentId);
    return {x:node.position.x+(parent?.position.x??0)+(port.side==='right'?node.width:port.side==='left'?0:node.width/2),
      y:node.position.y+(parent?.position.y??0)+(port.side==='bottom'?node.height:port.side==='top'?0:port.top)};
  }
  for(const target of ['stream','terminal']){
    const edge=graph.edges.find(edge=>edge.target===target),source=graph.nodes.find(node=>node.id===edge.source),destination=graph.nodes.find(node=>node.id===target);
    const sourcePort=source.data.ports.find(port=>port.id===edge.sourceHandle),targetPort=destination.data.ports.find(port=>port.id===edge.targetHandle);
    const start=point(source,sourcePort),end=point(destination,targetPort);
    const [path]=getBezierPath({sourceX:start.x,sourceY:start.y,targetX:end.x,targetY:end.y,
      sourcePosition:sourcePort.side,targetPosition:targetPort.side,...edge.pathOptions});
    const coordinates=path.match(/-?\d+(?:\.\d+)?/g).map(Number);
    const distance=(x,y)=>Math.abs((end.x-start.x)*(y-start.y)-(end.y-start.y)*(x-start.x))/Math.hypot(end.x-start.x,end.y-start.y);
    assert.equal(edge.type,'default');assert.equal(sourcePort.side,'right');
    assert.equal(targetPort.side,'left');
    const [x0,y0,x1,y1,x2,y2,x3,y3]=coordinates;
    assert.deepEqual([x0,y0,x3,y3],[start.x,start.y,end.x,end.y]);
    assert.equal(y1,y0);assert.equal(y2,y3);
    assert.ok(x1>x0&&x1<x3&&x2>x0&&x2<x3);
    const deviations=[0.2,0.4,0.6,0.8].map(t=>{
      const u=1-t;
      return distance(u*u*u*x0+3*u*u*t*x1+3*u*t*t*x2+t*t*t*x3,
        u*u*u*y0+3*u*u*t*y1+3*u*t*t*y2+t*t*t*y3);
    });
    assert.ok(Math.max(...deviations)>2,edge.data.label+' must visibly deviate from its chord');
  }
});

test('primary slots retain direction, process containment and readable identity separation',()=>{
  const graph=project(sample(),{now:100});
  assert.equal(graph.nodes.filter(n=>n.data.kind==='container').length,6);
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
  snapshot.primitive_sources=[{source:'temporal-history-v1',workflow_id:'workflow',run_id:'agent-run',available:true,caught_up:true}];
  const fact={source:'temporal-history-v1',workflow_id:'workflow',run_id:'agent-run',job_id:'job',role:'agent',
    event_id:9,event_type:'workflow_execution_signaled_event_attributes',received_at:100,historical:false,
    primitive:'Signal',phase:'received',name:'native-completion',association:'known',scheduled_event_id:0,task_queue:''};
  snapshot.primitive_events=[fact];
  const primitiveEdges=()=>project(snapshot,{now:100}).edges.filter(e=>/Signal|Activity|Update/.test(e.data.label));
  const used=()=>project(snapshot,{now:100}).nodes.find(n=>n.id==='temporal').data.ports.find(p=>p.id==='signal-in').used;
  assert.deepEqual(primitiveEdges(),[]);assert.equal(used(),true);
  for(const id of ['python-worker:runtime','python-worker:sdk','console'])
    assert.equal(project(snapshot,{now:100}).nodes.find(n=>n.id===id).data.ports.find(p=>p.id==='signal-out').used,false);
  for(const change of [{historical:true},{received_at:0},{run_id:'other'},{primitive:'Query'}]) {
    snapshot.primitive_events=[{...fact,...change}];assert.deepEqual(primitiveEdges(),[]);assert.equal(used(),false);
  }
  snapshot.primitive_events=[fact];
  assert.equal(project(snapshot,{now:101}).edges.filter(e=>/Signal/.test(e.data.label)).length,0);
  for(const change of [{available:false},{caught_up:false}]) {
    snapshot.primitive_sources=[{source:'temporal-history-v1',workflow_id:'workflow',run_id:'agent-run',available:true,caught_up:true,...change}];
    assert.deepEqual(primitiveEdges(),[]);assert.equal(used(),false);
  }
});

test('task STARTED and identified results have opposite directions while Update history identifies no sender',()=>{
  const snapshot=sample();
  snapshot.primitive_sources=[{source:'temporal-history-v1',workflow_id:'workflow',run_id:'agent-run',available:true,caught_up:true}];
  const base={source:'temporal-history-v1',workflow_id:'workflow',run_id:'agent-run',job_id:'job',role:'agent',
    event_id:9,received_at:100,historical:false,association:'known',scheduled_event_id:5};
  snapshot.primitive_events=[{...base,primitive:'Activity',phase:'started',name:'claude-agent-sdk-read',task_queue:'private-worker-queue'}];
  let graph=project(snapshot,{now:100}),edge=graph.edges.find(e=>e.data.label.startsWith('Activity'));
  assert.equal(edge.source,'temporal');assert.equal(edge.target,'python-worker:sdk');assert.match(edge.data.reference,/Schedule 5/);
  assert.match(edge.data.reference,/retry attempts are not fully represented/);
  for(const primitive of ['Activity','WorkflowTask']){
    const fact={...base,primitive,phase:'started',name:'task',task_queue:'agent-kit-python',scheduled_task_queue:'sticky-worker',started_event_id:8,worker_identity:'worker'};
    snapshot.primitive_events=[fact];edge=project(snapshot,{now:100}).edges.find(e=>e.data.category==='logical history delivery');
    assert.equal(edge.source,'temporal');assert.equal(edge.target,'python-worker:runtime');
    for(const phase of primitive==='WorkflowTask'?['completed']:['completed','failed']){
      snapshot.primitive_events=[{...fact,phase}];edge=project(snapshot,{now:100}).edges.find(e=>e.data.category==='logical history result');
      assert.equal(edge.source,'python-worker:runtime');assert.equal(edge.target,'temporal');
      assert.equal(edge.sourceHandle,primitive==='Activity'?'activity-result-out':'workflow-result-out');
    }
    for(const change of [{phase:'scheduled'},{phase:'timed-out'},{association:'unknown'},{task_queue:'unknown'},{historical:true},
      {phase:'failed',worker_identity:''},{phase:'completed',started_event_id:0},...(primitive==='WorkflowTask'?[{phase:'failed'}]:[])]){
      snapshot.primitive_events=[{...fact,...change}];
      assert.ok(!project(snapshot,{now:100}).edges.some(e=>e.data.category.startsWith('logical history')));
    }
  }
  snapshot.primitive_events[0].association='unknown';
  assert.ok(!project(snapshot,{now:100}).edges.some(e=>e.data.label.startsWith('Activity')));
  snapshot.primitive_events=[{...base,primitive:'Update',phase:'accepted',name:'send_agent_message',task_queue:''}];
  graph=project(snapshot,{now:100});assert.ok(!graph.edges.some(e=>e.data.label.startsWith('Update')));
  assert.equal(graph.nodes.find(n=>n.id==='temporal').data.ports.find(p=>p.id==='update-in').used,true);
  assert.ok(project(snapshot,{now:100,replay:true}).edges.every(e=>!e.animated));
});

test('multiple task facts coalesce to the latest event per worker direction with unique native edge ids',()=>{
  const snapshot=sample();
  snapshot.primitive_sources=[{source:'temporal-history-v1',workflow_id:'workflow',run_id:'agent-run',available:true,caught_up:true}];
  const base={source:'temporal-history-v1',workflow_id:'workflow',run_id:'agent-run',job_id:'job',role:'agent',
    primitive:'WorkflowTask',received_at:100,event_time:100,historical:false,association:'known',task_queue:'agent-kit-python',
    scheduled_event_id:3,started_event_id:4,worker_identity:'worker',name:'Workflow Task'};
  snapshot.primitive_events=[{...base,event_id:10,phase:'started'},{...base,event_id:12,phase:'completed'},
    {...base,event_id:9,phase:'started'},{...base,event_id:11,phase:'failed'}];
  const graph=project(snapshot,{now:100}),tasks=graph.edges.filter(e=>e.data.category.startsWith('logical history'));
  assert.equal(tasks.length,2);assert.equal(new Set(graph.edges.map(e=>e.id)).size,graph.edges.length);
  assert.match(tasks.find(e=>e.data.category==='logical history delivery').data.reference,/event 10:/);
  assert.match(tasks.find(e=>e.data.category==='logical history result').data.reference,/event 12:/);
});

test('quiet proven channels stay thin while unsupported potential routes never appear',()=>{
  const snapshot=sample();snapshot.nodes.find(node=>node.id==='terminal').address_observed_at=110;
  const graph=project(snapshot,{now:110});
  assert.deepEqual(graph.edges.map(e=>e.data.label),['SDK exec running','SDK integration in use','output observed']);
  assert.ok(!graph.edges.some(edge=>edge.target==='stream'));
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
  assert.deepEqual(owner.data.ports,[]);
  assert.ok(!graph.edges.some(edge=>edge.source===owner.id||edge.target===owner.id));
  assert.ok(!graph.edges.some(edge=>edge.source==='console'||edge.target==='console'));
  const target=graph.nodes.find(n=>n.id==='temporal');
  assert.ok(target.data.ports.every(port=>port.side==='right'));
  assert.equal(graph.nodes.find(node=>node.id==='console').data.ports.length,4);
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
  assert.deepEqual(graph.nodes.filter(n=>n.parentId==='console'),[]);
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
  first.nodes.find(n=>n.id==='stream').last_output_at=90;
  const rows=[{event:{observed_at:90},snapshot:first},{event:{observed_at:100},snapshot:sample()}];
  for(const index of [0,1]) {
    const graph=appGraph(project,rows[index].snapshot,'',10000,rows,index,'recorded replay');
    assert.ok(!graph.edges.some(e=>e.data.label==='owner API read'));
    assert.ok(!graph.edges.some(e=>e.data.label==='owner state read'));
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
  assert.deepEqual(graph.edges.map(e=>e.data.label),['SDK exec running','SDK integration in use']);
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
  assert.ok(render().nodes.every(n=>['container','logical-role'].includes(n.data.kind)));
});
