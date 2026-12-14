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
  const ownerAvailable=snapshot.sources?.application==='connected';
  const job=jobs.find(n=>n.job_id===jobId)??current[0]??workflows[0];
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
  const ports=[
    ['dispatch-in','target','left',178,'dispatch'],['dispatch-out','source','right',178,'dispatch'],
    ['control-in','target','left',148,'control'],['control-out','source','right',148,'control'],
    ['sdk-in','target','left',208,'stdio relay'],['sdk-out','source','right',258,'SDK transport'],
    ['records-in','target','right',248,'records'],['records-out','source','left',248,'records'],
    ['observation-in','target','top',0,'records'],['observation-out','source','bottom',0,'records'],
    ['owner-in','target','right',298,'owner state'],['owner-out','source','left',190,'owner state'],
    ['activity-in','target','left',208,''],['activity-out','source','right',208,'Activity'],
    ['signal-in','target','left',238,''],['signal-out','source','right',238,'Signal'],
    ['update-in','target','left',268,''],['update-out','source','right',268,'Update'],
  ];
  function add(item,title,subtitle,x,y,{group=false,parentId,width=group?500:260,height=group?470:320}={}) {
    if (!item) return null;
    const node={id:item.id,type:'resource',position:{x,y},draggable:false,
      ...(parentId?{parentId,extent:'parent'}:{}),style:`width:${width}px;height:${height}px`,
      data:{title,subtitle,status:item.status,kind:item.kind,group,raw:item,
        ports:ports.map(([id,type,side,top,label])=>({id,type,side,top,label,tone:'unused',used:false}))}};
    nodes.push(node);byId.set(item.id,item);return node;
  }
  function service(name,title,subtitle,x,y,options={}) {
    return add(containers(name).at(-1),title,subtitle,x,y,options);
  }
  const consoleNode=service('console','Agent Kit Console & API','Web Service',0,350);
  const temporal=service('temporal','Temporal Server','Durable Execution',320,300,{height:380});
  const goRaw=(runningGo.length?runningGo:goCandidates).at(-1);
  const go=add(goRaw,'Sandbox Lifecycle Owner','Go Worker',650,20,{group:true});
  const goParent=executorId?go:null;
  const python=service('python-worker','Agent Kit Application','Python Worker',650,560);
  if (python) python.data.placement={
    boundary:'Outside the job sandbox',
    nodeBoundary:'',
    summary:['Agent Kit','Claude SDK'],
    roles:['Agent Kit runtime','Temporal Workflows and Activities','Claude SDK integration','NativeObserverHooks'],
    excluded:[],
    reference:'Source-defined placement: native_workflow.py, run_worker.py, runtime.py and native_observer.py. These roles describe this worker implementation; Docker inspect establishes the container, not which function is executing now.'};
  service('model','Mock Model Endpoint','Model Service',1920,350);
  const hostname=snapshot.observer?.hostname;
  const observerCandidates=containers('architecture');
  const selfObservers=typeof hostname==='string'?observerCandidates.filter(n=>n.id===hostname||n.id.slice(0,12)===hostname):[];
  const observerRaw=selfObservers.length===1?selfObservers[0]:observerCandidates.at(-1);
  const selfObserved=selfObservers.length===1;
  const collector=add(observerRaw,'Architecture Observer','Read-only Collector',selfObserved?0:1120,selfObserved?700:860,{group:selfObserved});
  const collectorParent=selfObserved?collector:null;
  service('terminal','Native Terminal Observer','Passive Viewer',1900,760);
  const sandboxRaw=members.findLast(n=>n.kind==='sandbox'&&!absent(n));
  const sandbox=add(sandboxRaw,'Job Sandbox','Docker Container',1220,120,{group:true,width:620,height:540});
  if (sandbox) sandbox.data.placement={
    boundary:'Inside the job sandbox',
    nodeBoundary:'Inside sandbox',
    summary:['Guard · Claude CLI · Skills / local MCP'],
    roles:['Native process guard','Claude CLI and native agent loop','Skills and plugins','Local MCP subprocesses (remote servers can be outside)','Shell tools and workspace filesystem','Retained native session state'],
    excluded:['Temporal Worker','Workflow code','Namespace credentials','Agent Kit runtime'],
    reference:'Source-defined placement: connector.py and native_workflow.py configure the external native transport and admitted job package; the parent README documents the compute boundary. Listed capabilities are not claims of current subprocess activity. Docker top supplies separate observed process cards.'};
  const cliRaw=sandbox&&!stopped(sandboxRaw)?members.find(n=>n.kind==='process'&&n.label==='claude'&&n.container_id===sandbox.id&&!stopped(n)):null;
  const cli=add(cliRaw,'Claude Code','Native Agent Process',330,200,{parentId:sandbox?.id,height:300});
  const execRaw=sandbox&&!stopped(sandboxRaw)&&snapshot.sources?.docker==='connected'?
    members.findLast(n=>n.kind==='transport'&&n.container_id===sandbox.id&&n.exec_running===true&&!stopped(n)):null;
  const connection=add(execRaw,'Native Connection','Guest stdio relay',30,200,{parentId:sandbox?.id,height:300});
  const streamRaw=members.find(n=>n.kind==='transport'&&n.source_open===true&&!/source-ended|disconnected|incomplete/.test(n.status));
  const streamView=streamRaw?{...streamRaw,client_container_id:collectorParent?.id??null,
    client_placement:collectorParent?'Self-observed Architecture Observer container':'Host or collector container identity unavailable',
    source_meaning:'Client-held HTTP response, not an API server process'}:null;
  const stream=add(streamView,'Native Record Delivery',streamRaw?.delivery_source==='capture-v1'?'Capture HTTP client':'Native HTTP client',
    collectorParent?30:0,collectorParent?150:850,{parentId:collectorParent?.id,height:260});
  if(stream&&collectorParent){
    if(consoleNode)Object.assign(consoleNode.data.ports.find(p=>p.id==='observation-out'),{side:'left',top:208});
    Object.assign(stream.data.ports.find(p=>p.id==='observation-in'),{side:'left',top:178});
  }
  const ownerView=ownerViews.get(job?.id),ownerKnown=!!ownerView;
  const ownerParent=ownerKnown?goParent:null;
  const workflow=job?.kind==='workflow'&&ownerAvailable&&!job.closed?
    add(ownerView??job,ownerKnown?'Job Execution':'Observed Workflow',ownerKnown?'Owner Workflow':'Owner identity unavailable',
      ownerParent?30:650,ownerParent?150:go?930:20,{parentId:ownerParent?.id,height:260}):null;
  const recordAt=streamRaw?.last_record_at??0;
  const fresh=at=>at>0&&at>now-0.8;
  const latest=(source,action,id)=>Math.max(0,...snapshot.events.filter(e=>e.source===source&&
    (!action||e.action===action)&&(!id||e.id===id)).map(e=>e.observed_at));

  function route(source,target,out,input,label,{sustained=false,receivedAt=0,reference}={}) {
    if (!source||!target||(!sustained&&!fresh(receivedAt))) return;
    const receiving=fresh(receivedAt);
    const tone=receiving?'#7ce4c6':'#9b8fbc';
    edges.push({id:`state:${source.id}:${target.id}:${out}`,source:source.id,target:target.id,
      sourceHandle:out,targetHandle:input,type:'default',ariaLabel:label,animated:receiving&&!replay,
      markerEnd:{type:'arrowclosed',color:tone,width:15,height:15},selectable:false,interactionWidth:0,
      style:`stroke:${tone};stroke-width:${receiving?2.5:1.1}`,
      labelStyle:`fill:${tone};font-size:14px`,labelBgStyle:{fill:'#141419',fillOpacity:0.96},labelBgPadding:[5,4],
      data:{label,state:receiving?'receiving':'sustained',reference,receivedAt,sustained}});
    for(const [node,id] of [[source,out],[target,input]]) {
      const port=node.data.ports.find(p=>p.id===id);if(port){port.used=true;port.tone=tone;}
    }
  }
  route(consoleNode,temporal,'dispatch-out','dispatch-in','owner API read',{
    receivedAt:snapshot.sources?.application==='connected'?latest('application','sessions reconciled'):0,
    reference:'The observer received console.py /api/sessions, whose owner descriptions read Temporal; this is an observed API operation, not proof of an idle TCP connection'});
  route(go,sandbox,'control-out','control-in','lifecycle observed',{
    receivedAt:Math.max(0,...snapshot.events.filter(e=>e.source==='docker event'&&e.id===sandboxRaw?.id&&
      /^(create|start)$/.test(e.action)).map(e=>e.observed_at)),
    reference:'Docker create/start and admitted job identity correlate the sandbox with the owner role. No persistent owner-to-container connection is inferred'});
  route(python,connection,'sdk-out','sdk-in','SDK exec running',{
    sustained:!!execRaw,receivedAt:execRaw?recordAt:0,
    reference:'GET /exec/{id}/json proves the guest control.py stdio relay Running and exact container/job binding. The SDK client/Docker subprocess caller is outside in Python Worker; receipt is not packet capture'});
  route(cli,connection,'records-out','records-in','output observed',{
    receivedAt:execRaw?recordAt:0,
    reference:'Native record received for this admitted job/run while its exact SDK exec and Claude process are observed; no continuous guard attachment is claimed'});
  route(consoleNode,stream,'observation-out','observation-in','NDJSON source open',{
    sustained:!!streamRaw,receivedAt:recordAt,
    reference:'The Architecture Observer client holds this console.py native NDJSON response open. The nested object is its client response, not a Console API process; no guest attachment is inferred'});
  route(workflow,temporal,'owner-out','owner-in','owner state read',{
    receivedAt:ownerKnown&&snapshot.sources?.application==='connected'?latest('application','sessions reconciled'):0,
    reference:'Exact owner Workflow/run state returned by /api/sessions. Nesting identifies registered Go executor code, not current CPU residence; durable state remains Temporal Server-owned. This is a read observation, not an idle RPC channel'});
  const primitiveSources=snapshot.primitive_sources??[];
  const primitiveFacts=(snapshot.primitive_events??[]).filter(fact=>fact.job_id===job?.job_id&&
    primitiveSources.some(source=>source.source==='temporal-history-v1'&&source.workflow_id===fact.workflow_id&&
      source.run_id===fact.run_id&&source.available&&source.caught_up));
  for(const primitive of ['Activity','Signal','Update']) {
    for(const worker of [go,python]) {
      const fact=primitiveFacts.filter(fact=>fact.primitive===primitive&&!fact.historical&&fresh(fact.received_at)&&
        (primitive==='Activity'?
          fact.association==='known'&&(worker===go?fact.task_queue==='agent-kit-go':
            fact.role==='agent'&&(fact.task_queue==='agent-kit-python'||[
              'claude-agent-sdk-reserve-private-task-queue','claude-agent-sdk-connect','claude-agent-sdk-write',
              'claude-agent-sdk-read','claude-agent-sdk-end-input','claude-agent-sdk-close'].includes(fact.name))):
          fact.role===(worker===go?'owner':'agent'))).at(-1);
      if (!fact) continue;
      const handle=primitive.toLowerCase();
      route(temporal,worker,`${handle}-out`,`${handle}-in`,`${primitive} ${fact.phase}: ${fact.name}`,{
        receivedAt:fact.received_at,
        reference:`Server-recorded Temporal history ${fact.workflow_id}/${fact.run_id} event ${fact.event_id}: ${fact.event_type}. Logical association with the owning Workflow/known Activity task queue, not packets, sender identity, client attempts or handler completion. Activity schedule ${fact.scheduled_event_id||'n/a'}, type ${fact.name||'unknown'}, queue ${fact.task_queue||'n/a'}. Retry attempts are not fully represented. Query observations are unavailable from history.`});
    }
  }
  return {nodes,edges,job,jobs,byId};
}
