import {architecture} from './architecture.js';

/** Render observed current state. Historical resources stay in the evidence snapshot. */
export function project(snapshot, {jobId='',now=Date.now()/1000,replay=false,online=true}={}) {
  const raw=snapshot.nodes;
  const absent=n=>/destroy|absent/.test(n?.status??'');
  const stopped=n=>absent(n)||/no longer|exited|dead|exec_die|exec ended|source-ended|^die$|^stop$|^kill$/.test(n?.status??'');
  const workflows=raw.filter(n=>n.kind==='workflow').sort((a,b)=>b.created_at-a.created_at);
  const sandboxJobs=[...new Map(raw.filter(n=>n.kind==='sandbox').map(n=>[n.job_id,n])).values()]
    .filter(n=>!workflows.some(owner=>owner.job_id===n.job_id));
  const jobs=[...workflows,...sandboxJobs];
  const presentSandboxes=raw.filter(n=>n.kind==='sandbox'&&!absent(n));
  const focusTime=n=>{
    if(n.kind==='workflow') return n.created_at??0;
    const created=presentSandboxes.filter(s=>s.job_id===n.job_id)
      .map(s=>typeof s.container_created_at==='string'?Date.parse(s.container_created_at):NaN);
    // Old recordings have no Docker creation time: show present facts without claiming their age.
    return created.every(Number.isFinite)?Math.max(...created)/1000:Infinity;
  };
  const current=jobs.filter(n=>(n.kind==='workflow'&&!n.closed)||presentSandboxes.some(s=>s.job_id===n.job_id))
    .sort((a,b)=>focusTime(b)-focusTime(a));
  const job=jobs.find(n=>n.job_id===jobId)??current[0]??workflows[0];
  const ownerAvailable=snapshot.sources?.application==='connected'&&job?.admission_available!==false;
  const byId=new Map(raw.map(n=>[n.id,n]));
  const containers=name=>raw.filter(n=>n.kind==='container'&&n.service===name&&!absent(n));
  const goCandidates=containers('go-worker'),runningGo=goCandidates.filter(n=>!stopped(n));
  const executorId=snapshot.sources?.docker==='connected'&&runningGo.length===1?runningGo[0].id:null;
  const ownerViews=new Map(workflows.filter(admission=>
    typeof admission.owner_workflow_id==='string'&&!!admission.owner_workflow_id&&
    typeof admission.owner_run_id==='string'&&!!admission.owner_run_id).map(admission=>[admission.id,{...admission,
      id:`owner:${admission.owner_workflow_id}:${admission.owner_run_id}`,
      workflow_id:admission.owner_workflow_id,run_id:admission.owner_run_id,
      native_workflow_id:admission.workflow_id??admission.id,native_run_id:admission.agent_run_id,
      status:admission.execution_status??admission.status,source:'Admitted owner Workflow description',
      executor_container_id:executorId,
      executor_placement:'Registered Go Worker executor role, not current WorkflowTask CPU residence or fixed affinity',
      durable_state_owner:'Temporal Server'}]));
  for(const owner of ownerViews.values())byId.set(owner.id,owner);
  const nodes=[],edges=[];
  if (!online) return {nodes,edges,job,jobs,byId};
  const members=raw.filter(n=>n.job_id&&n.job_id===job?.job_id);
  const {innerInset,childTop}=architecture.geometry;
  const {ports,rolePorts,rolePortTops,rolePortSides}=architecture;
  function add(item,role,options={}) {
    if (!item) return null;
    const {title,subtitle,x,y,group=false,parentId,width,height}={...architecture.roles[role],...options};
    const relevant=rolePorts[role]??[];
    const node={id:item.id,type:'resource',position:{x,y},width,height,draggable:!parentId,
      ...(parentId?{parentId,extent:'parent'}:{}),style:`width:${width}px;height:${height}px`,
      data:{title,subtitle,status:item.status,kind:item.kind,group,raw:item,role,portSections:architecture.portSections[role],
        ports:ports.filter(([id])=>relevant.includes(id)).map(([id,type,side,top,label])=>({
          id,type,side:rolePortSides[role]?.[id]??side,top:rolePortTops[role]?.[id]??top,
          label:label||(/^(activity|signal|update)-/.test(id)?id.split('-')[0].replace(/^./,c=>c.toUpperCase()):''),
          tone:'#777381',used:false}))}};
    nodes.push(node);byId.set(item.id,item);return node;
  }
  function service(name,options={}) {
    return add(containers(name).at(-1),name,options);
  }
  const consoleNode=service('console');
  const temporal=service('temporal');
  const goRaw=(runningGo.length?runningGo:goCandidates).at(-1);
  const go=add(goRaw,'go-worker');
  const goParent=executorId?go:null;
  const python=service('python-worker');
  if (python) python.data.placement={
    boundary:'Outside the job sandbox',
    nodeBoundary:'',
    summary:[],
    roles:['Agent Kit runtime','Temporal Workflows and Activities','Claude SDK integration','NativeObserverHooks'],
    excluded:[],
    reference:'Source-defined placement: native_workflow.py, run_worker.py, runtime.py and native_observer.py. These roles describe this worker implementation; Docker inspect establishes the container, not which function is executing now.'};
  const logicalRole=role=>python?add({id:`${python.id}:${role}`,kind:'logical-role',role,
    status:python.data.status,container_id:python.id,source:'Source-defined role in the observed Python Worker',
    meaning:'Logical code responsibility, not another process or execution runner'},role,{parentId:python.id}):null;
  const runtime=logicalRole('runtime');
  const sdk=logicalRole('sdk');
  const model=service('model');
  if(model){
    model.data.raw={...model.data.raw,purpose:'Scripted Anthropic HTTP replies consumed by the real Claude CLI; no paid inference. Request edges require observed server facts.'};
    byId.set(model.id,model.data.raw);
  }
  const hostname=snapshot.observer?.hostname;
  const observerCandidates=containers('architecture');
  const selfObservers=typeof hostname==='string'?observerCandidates.filter(n=>n.id===hostname||n.id.slice(0,12)===hostname):[];
  const observerRaw=selfObservers.length===1?selfObservers[0]:observerCandidates.at(-1);
  const selfObserved=selfObservers.length===1;
  const collector=add(observerRaw,'architecture',
    selfObserved?architecture.variants.collector:{});
  const collectorParent=selfObserved?collector:null;
  const terminalRaw=containers('terminal').at(-1);
  const terminal=add(terminalRaw,'terminal');
  const sandboxRaw=members.findLast(n=>n.kind==='sandbox'&&!absent(n));
  const sandbox=add(sandboxRaw,'sandbox');
  if (sandbox) sandbox.data.placement={
    boundary:'Inside the job sandbox',
    nodeBoundary:'',
    summary:[],
    roles:['Native process guard','Claude CLI and native agent loop','Skills and plugins','Local MCP subprocesses (remote servers can be outside)','Shell tools and workspace filesystem','Retained native session state'],
    excluded:['Temporal Worker','Workflow code','Namespace credentials','Agent Kit runtime'],
    reference:'Source-defined placement: connector.py and native_workflow.py configure the external native transport and admitted job package; the parent README documents the compute boundary. Listed capabilities are not claims of current subprocess activity. Docker top supplies separate observed process cards.'};
  const cliRaw=sandbox&&!stopped(sandboxRaw)?members.find(n=>n.kind==='process'&&n.label==='claude'&&n.container_id===sandbox.id&&!stopped(n)):null;
  const cli=add(cliRaw,'process',{parentId:sandbox?.id});
  if(cli){
    for(const port of sandbox.data.ports.filter(port=>['model-request-out','model-response-in'].includes(port.id))){
      port.label='';port.labelDelegatedTo=cli.id;
    }
  }
  const execRaw=sandbox&&!stopped(sandboxRaw)&&snapshot.sources?.docker==='connected'?
    members.findLast(n=>n.kind==='transport'&&n.container_id===sandbox.id&&n.exec_running===true&&!stopped(n)):null;
  const connection=add(execRaw,'relay',{parentId:sandbox?.id});
  const streamRaw=members.find(n=>n.kind==='transport'&&n.source_open===true&&!/source-ended|disconnected|incomplete/.test(n.status));
  const streamView=streamRaw?{...streamRaw,client_container_id:collectorParent?.id??null,
    client_placement:collectorParent?'Self-observed Architecture Observer container':'Host or collector container identity unavailable',
    source_meaning:'Client-held HTTP response, not an API server process'}:null;
  const stream=add(streamView,'delivery',{...(streamRaw?.delivery_source==='capture-v1'?architecture.variants.captureDelivery:{}),
    ...(collectorParent?{x:innerInset,y:childTop.plain,parentId:collectorParent.id}:{})});
  const ownerView=ownerViews.get(job?.id),ownerKnown=!!ownerView;
  const ownerParent=ownerKnown?goParent:null;
  const workflow=job?.kind==='workflow'&&ownerAvailable&&!job.closed?
    add(ownerView??job,'owner',{...(ownerKnown?{}:architecture.variants.unboundOwner),
      ...(ownerParent?{}:go?architecture.variants.ownerBelowWorker:architecture.variants.ownerWithoutWorker),parentId:ownerParent?.id}):null;
  const recordAt=streamRaw?.last_record_at??0;
  const fresh=at=>at>0&&at>now-0.8;
  const nativeProcesses=members.filter(n=>n.kind==='process'&&n.label==='claude'&&
    n.container_id===sandbox?.id&&!stopped(n));
  const nativeExecs=members.filter(n=>n.kind==='transport'&&n.container_id===sandbox?.id&&
    n.exec_running===true&&!stopped(n));
  const nativeStreams=members.filter(n=>n.kind==='transport'&&n.source==='native NDJSON'&&
    n.source_open===true&&!/source-ended|disconnected|incomplete/.test(n.status));
  const nativePath=job?.kind==='workflow'&&ownerAvailable&&!job.closed&&
    snapshot.sources?.docker==='connected'&&
    workflows.filter(n=>n.job_id===job.job_id&&!n.closed).length===1&&
    members.filter(n=>n.kind==='sandbox'&&!absent(n)).length===1&&!!sandboxRaw&&!stopped(sandboxRaw)&&
    nativeProcesses.length===1&&nativeProcesses[0]===cliRaw&&cliRaw.process_available===true&&
    nativeExecs.length===1&&nativeExecs[0]===execRaw&&execRaw.exec_observed_at>0&&
    nativeStreams.length===1&&nativeStreams[0]===streamRaw&&
    typeof job.workflow_id==='string'&&!!job.workflow_id&&typeof job.agent_run_id==='string'&&!!job.agent_run_id&&
    streamRaw.workflow_id===job.workflow_id&&streamRaw.run_id===job.agent_run_id;

  function route(source,target,out,label,{sustained=false,receivedAt=0,reference,key='',curvature=0.25,category='observation'}={}) {
    if (!source||!target||(!sustained&&!fresh(receivedAt))) return;
    const connection=architecture.connections[out];
    if(!connection?.pairs.some(([from,to])=>source.data.role===from&&target.data.role===to))return;
    const input=connection.input;
    label??=connection.label;
    const receiving=fresh(receivedAt);
    const tone=receiving?'#7ce4c6':'#9b8fbc';
    edges.push({id:`state:${source.id}:${target.id}:${out}${key?':'+key:''}`,source:source.id,target:target.id,
      sourceHandle:out,targetHandle:input,type:'default',pathOptions:{curvature},ariaLabel:label,animated:receiving&&!replay&&architecture.animationDirection==='source-to-target',
      markerEnd:{type:'arrowclosed',color:tone,width:15,height:15},selectable:false,interactionWidth:0,
      style:`stroke:${tone};stroke-width:${receiving?2.5:1.1}`,
      labelStyle:`fill:${tone};font-size:14px`,labelBgStyle:{fill:'#141419',fillOpacity:0.96},labelBgPadding:[5,4],
      data:{label,state:receiving?'receiving':'sustained',reference,receivedAt,sustained,category}});
    for(const [node,id] of [[source,out],[target,input]]) {
      const port=node.data.ports.find(p=>p.id===id);if(port){port.used=true;port.tone=tone;}
    }
  }
  route(go,sandbox,'control-out',undefined,{
    receivedAt:Math.max(0,...snapshot.events.filter(e=>e.source==='docker event'&&e.id===sandboxRaw?.id&&
      /^(create|start)$/.test(e.action)).map(e=>e.observed_at)),
    category:'logical lifecycle correlation',
    reference:'Docker create/start and exact admitted job identity correlate the Sandbox with the Go owner role. The lifecycle handle denotes that logical relationship, not a listening Sandbox port, direct socket route or persistent owner-to-container transport.'});
  route(sdk,connection,'sdk-out',undefined,{
    sustained:!!execRaw,receivedAt:execRaw?recordAt:0,
    reference:'GET /exec/{id}/json proves the guest control.py stdio relay Running and exact container/job binding. The SDK client/Docker subprocess caller is outside in Python Worker; receipt is not packet capture'});
  route(runtime,sdk,'sdk-call-out',undefined,{
    sustained:!!execRaw,receivedAt:0,category:'logical code relationship',
    reference:'Source-defined Agent Kit runtime calls its Claude SDK integration while the exact admitted SDK exec is validated running. This describes integration in use, not measured function invocations, packets or native output moving in the caller direction.'});
  route(nativePath?cli:null,connection,'records-out',undefined,{
    sustained:!!nativePath,receivedAt:nativePath?(streamRaw.last_output_at??0):0,category:'logical native output path',
    reference:'Source-defined logical native output path: the exact admitted container/job has a currently observed Claude process and running inspected SDK exec, with an open exact Workflow/run native source. Green marks validated new output only. Process and exec observations have polling-interval limits; this is not a measured continuous guard socket or proof of guard attachment.'});
  const terminalFresh=terminal&&!stopped(terminalRaw)&&snapshot.sources?.docker==='connected'&&
    0<=now-terminalRaw.address_observed_at&&now-terminalRaw.address_observed_at<=5;
  route(terminalFresh&&collectorParent?terminal:null,stream,'observation-out',undefined,{
    sustained:streamRaw?.delivery_service==='terminal',receivedAt:streamRaw?.delivery_service==='terminal'?recordAt:0,category:'subscription delivery',
    reference:'Subscription delivery: the Architecture Observer initiates an exact-run HTTP GET and directly holds the terminal API NDJSON response open. The arrow shows original native record information flowing back to that consumer on the same response, not a terminal-initiated push, WebSocket or TCP setup direction. The nested object is the client-held response; neither an attached viewer nor producer POST lifetime follows from this GET.'});
  const ingress=members.filter(node=>!!python&&node.kind==='ingress-request'&&node.source==='terminal-native-ingress-v1'&&
    node.source_available===true&&snapshot.sources?.['native ingress']==='connected'&&ownerAvailable&&terminalFresh&&
    node.client_container_id===python?.id&&node.server_container_id===terminal?.id&&
    !stopped(python.data.raw)&&
    node.run_id===job?.agent_run_id&&node.workflow_id===job?.workflow_id&&
    0<=now-node.metadata_observed_at&&now-node.metadata_observed_at<=5&&
    0<=now-python.data.raw.address_observed_at&&now-python.data.raw.address_observed_at<=5);
  if(ingress.length){
    route(sdk,terminal,'terminal-out',undefined,{
      sustained:ingress.some(request=>request.source_open),receivedAt:Math.max(0,...ingress.map(request=>request.last_activity_at??0)),
      reference:`Terminal ingress observed ${ingress.length} retained HTTP POST facts for exact admitted ${job.workflow_id}/${job.agent_run_id}, unique fresh Python Worker direct peer. SDK role identifies the source-defined raw hook publisher in that worker, not socket/PID ownership. Per-request lifetimes remain in evidence. Durable record acceptance is not terminal viewer rendering. Closed POSTs do not imply a persistent connection.`});
  }
  const endpointFresh=node=>node&&!stopped(node)&&snapshot.sources?.docker==='connected'&&
    0<=now-node.address_observed_at&&now-node.address_observed_at<=5;
  const modelFacts=members.filter(node=>node.kind==='model-request'&&node.source==='synthetic-model-http-v1'&&
    node.source_available===true&&snapshot.sources?.['model HTTP']==='connected'&&ownerAvailable&&
    node.workflow_id===job?.workflow_id&&node.run_id===job?.agent_run_id&&
    node.server_container_id===model?.id&&node.client_container_id===sandbox?.id&&
    endpointFresh(byId.get(model?.id))&&endpointFresh(sandboxRaw)&&
    0<=now-node.metadata_observed_at&&now-node.metadata_observed_at<=5);
  for(const fact of modelFacts){
    const correlations=(snapshot.model_correlations??[]).filter(binding=>binding.response_id===fact.response_id&&!binding.ambiguous&&
      binding.workflow_id===fact.workflow_id&&binding.run_id===fact.run_id&&binding.connection_id);
    const native=members.find(node=>node.kind==='transport'&&node.workflow_id===fact.workflow_id&&node.run_id===fact.run_id&&
      !/disconnected|incomplete/.test(node.status));
    const roles=members.filter(node=>node.kind==='process'&&node.label==='claude'&&node.container_id===sandbox?.id&&!stopped(node));
    const logical=!!(fact.response_unique&&correlations.length===1&&native&&roles.length===1&&cli?.id===roles[0].id);
    const endpoint=logical?cli:sandbox,connectionId=logical?correlations[0].connection_id:null;
    const reference=`Synthetic model server ${fact.server_container_id} request ${fact.request_id} (${fact.endpoint}), exact admitted ${fact.workflow_id}/${fact.run_id}. HTTP peer identifies the Sandbox; PID ownership is unknown. ${logical?`Original native response ID ${fact.response_id} correlates connection ${connectionId} with the observed Claude role; this is logical correlation, not socket/PID ownership.`:'No unique original native response-ID correlation; only the Sandbox HTTP boundary is claimed.'} Successful server sends do not prove remote receipt or rendering.`;
    route(endpoint,model,'model-request-out',logical?'native model request correlation':'model HTTP request accepted',{
      sustained:fact.outcome==='open',receivedAt:!logical||fact.request_connection_id===connectionId?fact.request_activity_at:0,reference,key:fact.id});
    route(model,endpoint,'model-response-out',logical?'native model response correlation':'model HTTP response send',{
      sustained:fact.outcome==='open'&&fact.send_generation>0&&fact.response_started_at>0,
      receivedAt:!logical||fact.response_connection_id===connectionId?fact.response_activity_at:0,reference,key:fact.id});
  }
  const primitiveSources=snapshot.primitive_sources??[];
  const primitiveFacts=(snapshot.primitive_events??[]).filter(fact=>fact.job_id===job?.job_id&&
    primitiveSources.some(source=>source.source==='temporal-history-v1'&&source.workflow_id===fact.workflow_id&&
      source.run_id===fact.run_id&&source.available&&source.caught_up));
  const taskRoutes=new Map();
  function latestTaskRoute(fact,source,target,out,label,options){
    if(!source||!target)return;
    const key=`${source.id}:${target.id}:${out}`,previous=taskRoutes.get(key);
    const when=fact.event_time??fact.received_at??0,eventId=fact.event_id??0;
    if(!previous||when>previous.when||(when===previous.when&&eventId>=previous.eventId))
      taskRoutes.set(key,{when,eventId,args:[source,target,out,label,options]});
  }
  for(const fact of primitiveFacts.filter(fact=>!fact.historical&&fresh(fact.received_at))) {
    const exact=fact.role==='owner'?fact.workflow_id===job?.owner_workflow_id&&fact.run_id===job?.owner_run_id:
      fact.role==='agent'&&fact.workflow_id===job?.workflow_id&&fact.run_id===job?.agent_run_id;
    if(!ownerAvailable||!exact)continue;
    if((fact.primitive==='Signal'&&fact.phase==='received')||(fact.primitive==='Update'&&fact.phase==='accepted')){
      const port=temporal?.data.ports.find(port=>port.id===`${fact.primitive.toLowerCase()}-in`);
      if(port){port.used=true;port.tone='#7ce4c6';}
      continue; // Target history establishes receipt, never the sender's identity.
    }
    if(!['WorkflowTask','Activity'].includes(fact.primitive)||fact.association!=='known'||!fact.task_queue||!fact.scheduled_event_id)continue;
    const privateActivity=fact.primitive==='Activity'&&fact.role==='agent'&&[
      'claude-agent-sdk-reserve-private-task-queue','claude-agent-sdk-connect','claude-agent-sdk-write',
      'claude-agent-sdk-read','claude-agent-sdk-end-input','claude-agent-sdk-close'].includes(fact.name);
    const worker=privateActivity?sdk:fact.task_queue==='agent-kit-go'?goParent:
      fact.role==='agent'&&fact.task_queue==='agent-kit-python'?runtime:null;
    if(!worker)continue;
    const handle=fact.primitive==='WorkflowTask'?'workflow':'activity';
    const reference=`Server-recorded Temporal history ${fact.workflow_id}/${fact.run_id} event ${fact.event_id}: ${fact.event_type}. Logical task/queue correlation, not packets, socket ownership or current CPU residence. Schedule ${fact.scheduled_event_id}, started ${fact.started_event_id||'unknown'}, normal queue ${fact.task_queue}, scheduled queue ${fact.scheduled_task_queue||fact.task_queue}, worker identity ${fact.worker_identity||'unavailable'}. Source-defined private SDK Activity queue association does not prove a host/PID. ActivityTaskStarted may be persisted only when that Activity closes; retry attempts are not fully represented.`;
    if(fact.phase==='started')latestTaskRoute(fact,temporal,worker,`${handle}-task-out`,`${fact.primitive==='WorkflowTask'?'Workflow Task':'Activity Task'} started: ${fact.name}`,{
      receivedAt:fact.received_at,category:'logical history delivery',reference});
    else if((fact.phase==='completed'||fact.primitive==='Activity'&&fact.phase==='failed')&&fact.started_event_id>0&&fact.worker_identity)
      latestTaskRoute(fact,worker,temporal,`${handle}-result-out`,`${fact.primitive==='WorkflowTask'?'Workflow Task':'Activity Task'} ${fact.phase}: ${fact.name}`,{
        receivedAt:fact.received_at,category:'logical history result',reference});
  }
  for(const {args} of taskRoutes.values())route(...args);
  const workflowStream=snapshot.workflow_stream;
  const binding=workflowStream?.binding;
  if(consoleNode&&temporal&&ownerAvailable&&!stopped(consoleNode.data.raw)&&snapshot.sources?.docker==='connected'&&
    snapshot.sources?.['Workflow Stream HTTP']==='connected'&&workflowStream?.source==='workflow-stream-http-v1'&&
    workflowStream.available===true&&workflowStream.complete===true&&workflowStream.instance_id&&
    binding?.instance_id===workflowStream.instance_id&&binding.container_id===consoleNode.id&&
    binding.container_created_at&&binding.container_created_at===consoleNode.data.raw.container_created_at&&
    (binding.hostname===consoleNode.id||binding.hostname===consoleNode.id.slice(0,12))&&
    workflowStream.server_container_id===consoleNode.id&&0<=now-workflowStream.observed_at&&now-workflowStream.observed_at<=5){
    const subscriptions=(workflowStream.subscriptions??[]).filter(row=>row.response_open===true&&row.subscription_id&&
      row.job_id===job?.job_id&&row.workflow_id===job?.workflow_id&&row.run_id===job?.agent_run_id);
    if(subscriptions.length)route(temporal,consoleNode,'workflow-stream-out',undefined,{
      sustained:true,receivedAt:Math.max(0,...subscriptions.map(row=>row.received_at??0)),category:'logical stock stream delivery',
      reference:'The Console outer /api/attach SSE response is observed open for the admitted Workflow/run relationship. The stock source path provides logical Workflow Stream delivery. This is not proof of an exact backend Temporal poll run, network socket, new producer event or browser receipt. Activity marks a successful later SSE body send, not initial or recovered counters.'});
  }
  // Fixed public geometry keeps native adoption independent of repeated DOM measurement.
  for(const node of nodes){
    node.handles=node.data.ports.map(port=>({id:port.id,type:port.type,position:port.side,width:0,height:0,
      x:port.side==='left'?0:port.side==='right'?node.width:node.width/2,
      y:port.side==='top'?0:port.side==='bottom'?node.height:port.top}));
  }
  return {nodes,edges,job,jobs,byId};
}
