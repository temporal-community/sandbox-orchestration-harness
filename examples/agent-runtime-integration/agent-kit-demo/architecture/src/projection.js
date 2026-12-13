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
  const nodes=[],edges=[];
  if (!online) return {nodes,edges,job,jobs,byId};
  const members=raw.filter(n=>n.job_id&&n.job_id===job?.job_id);
  const ports=[
    ['dispatch-in','target','left',118,'dispatch'],['dispatch-out','source','right',118,'dispatch'],
    ['control-in','target','left',148,'control'],['control-out','source','right',148,'control'],
    ['sdk-in','target','left',178,'SDK transport'],['sdk-out','source','right',178,'SDK transport'],
    ['records-in','target','right',208,'records'],['records-out','source','left',208,'records'],
    ['observation-in','target','top',0,'records'],['observation-out','source','bottom',0,'records'],
    ['owner-in','target','bottom',0,'control'],['owner-out','source','top',0,'control'],
  ];
  function add(item,title,subtitle,x,y,{group=false,parentId}={}) {
    if (!item) return null;
    const node={id:item.id,type:'resource',position:{x,y},draggable:false,
      ...(parentId?{parentId,extent:'parent'}:{}),style:`width:${group?560:218}px;height:${group?470:280}px`,
      data:{title,subtitle,status:item.status,kind:item.kind,group,raw:item,
        ports:ports.map(([id,type,side,top,label])=>({id,type,side,top,label,tone:'unused',used:false}))}};
    nodes.push(node);return node;
  }
  function service(name,title,subtitle,x,y) {
    return add(raw.findLast(n=>n.kind==='container'&&n.service===name&&!absent(n)),title,subtitle,x,y);
  }
  const consoleNode=service('console','Agent Kit Console & API','Web Service',0,220);
  const temporal=service('temporal','Temporal Server','Durable Execution',300,220);
  const go=service('go-worker','Sandbox Lifecycle Owner','Go Worker',600,20);
  const python=service('python-worker','Agent Kit Application','Python Worker',600,390);
  service('model','Mock Model Endpoint','Model Service',1620,220);
  const sandboxRaw=members.findLast(n=>n.kind==='sandbox'&&!absent(n));
  const sandbox=add(sandboxRaw,'Job Sandbox','Docker Container',920,120,{group:true});
  const cliRaw=sandbox&&!stopped(sandboxRaw)?members.find(n=>n.kind==='process'&&n.label==='claude'&&!stopped(n)):null;
  const cli=add(cliRaw,'Claude Code','Native Agent Process',310,150,{parentId:sandbox?.id});
  const execRaw=sandbox&&!stopped(sandboxRaw)&&snapshot.sources?.docker==='connected'?
    members.findLast(n=>n.kind==='transport'&&n.exec_running===true&&!stopped(n)):null;
  const connection=add(execRaw,'Native Connection','SDK Transport',30,150,{parentId:sandbox?.id});
  const streamRaw=members.find(n=>n.kind==='transport'&&n.source_open===true&&!/source-ended|disconnected|incomplete/.test(n.status));
  const stream=add(streamRaw,'Native Record Delivery','Workflow Stream Client',0,680);
  const workflow=job?.kind==='workflow'&&ownerAvailable&&!job.closed?add(job,'Job Execution','Owner Workflow',300,680):null;
  const recordAt=streamRaw?.last_record_at??0;
  const fresh=at=>at>now-0.8;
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
    reference:'GET /exec/{id}/json proves Running, exact native control command and container/job binding. Caller role is correlated from connector.py; activity means native data received, not packet capture'});
  route(cli,connection,'records-out','records-in','output observed',{
    receivedAt:execRaw?recordAt:0,
    reference:'Native record received for this admitted job/run while its exact SDK exec and Claude process are observed; no continuous guard attachment is claimed'});
  route(python,temporal,'records-out','records-in','record received',{
    receivedAt:execRaw?recordAt:0,
    reference:'native_observer.py publishes and flushes the admitted Workflow/run record. The timestamp is observer receipt, not native execution time'});
  route(temporal,consoleNode,'records-out','records-in','record response observed',{
    receivedAt:recordAt,
    reference:'The exact Workflow/run record returned through console.py is backed by the Temporal Workflow Stream; this marks received application data, not an idle RPC channel'});
  route(consoleNode,stream,'observation-out','observation-in','NDJSON source open',{
    sustained:!!streamRaw,receivedAt:recordAt,
    reference:'The observer currently holds this console.py native NDJSON response open. This proves the observation channel, not the guest attachment'});
  route(workflow,temporal,'owner-out','owner-in','owner state read',{
    receivedAt:snapshot.sources?.application==='connected'?latest('application','sessions reconciled'):0,
    reference:'Current admitted owner state returned by /api/sessions. This is a received observation, not an asserted persistent RPC channel'});
  return {nodes,edges,job,jobs,byId};
}
