<script>
  import { onMount } from 'svelte';
  import { SvelteFlow, Background, Controls } from '@xyflow/svelte';
  import ResourceNode from './ResourceNode.svelte';
  import FramePath from './FramePath.svelte';
  import {project} from './projection.js';
  import '@xyflow/svelte/dist/style.css';

  let snapshot = $state({nodes:[],edges:[],events:[],sources:{}});
  let connection = $state('connecting'), jobId = $state(''), selected = $state(null), drawer = $state(false);
  let replay = $state(null), replayIndex = $state(0), playing = $state(false), now = $state(Date.now()/1000);
  let nodes = $state([]), edges = $state([]), error = $state('');
  const nodeTypes = {resource:ResourceNode};
  const nodePositions = new Map();
  let positionRun = '';
  const graph = $derived(project(snapshot,{jobId,now:replay?replay[replayIndex].event.observed_at:now,replay:!!replay,online:connection==='live'||!!replay}));
  const placement = $derived(graph.nodes.find(n=>n.id===selected?.id)?.data.placement);
  const frameSignature = $derived(nodes.length ? `${graph.job?.job_id ?? 'services'}:${drawer}:${!!replay}` : '');
  $effect(() => {
    nodes=graph.nodes.map(node=>{
      const position=nodePositions.get(node.id);
      return !node.parentId&&position?{...node,position:{...position}}:node;
    });
    edges=graph.edges;
  });
  onMount(() => {
    const source = new EventSource('/api/events');
    source.onmessage = e => {if (!replay) {
      now=Date.now()/1000;
      const next=JSON.parse(e.data);
      resetPositionsForAdmission(next);
      snapshot=next;connection='live';
    }};
    source.onerror = () => {if (!replay) connection='disconnected, reconnecting';};
    const clock = setInterval(() => {
      now=Date.now()/1000;
      if (replay && playing && replayIndex < replay.length-1) {replayIndex++;snapshot=replay[replayIndex].snapshot;}
    },500);
    return () => {source.close();clearInterval(clock);};
  });
  function inspect({node}) {selected=node.data.raw;drawer=true;}
  function resetPositionsForAdmission(next) {
    const admitted=(next.nodes??[]).filter(node=>node.kind==='workflow'&&node.job_id)
      .sort((a,b)=>(b.created_at??0)-(a.created_at??0))[0]?.job_id;
    if(admitted&&admitted!==positionRun){nodePositions.clear();positionRun=admitted;}
  }
  function rememberPositions({targetNode,nodes:draggedNodes}) {
    const moved=draggedNodes?.length?draggedNodes:targetNode?[targetNode]:[];
    for(const node of moved){
      if(node.parentId||!node.draggable||!Number.isFinite(node.position?.x)||!Number.isFinite(node.position?.y))continue;
      nodePositions.delete(node.id);
      nodePositions.set(node.id,{x:node.position.x,y:node.position.y});
      while(nodePositions.size>256)nodePositions.delete(nodePositions.keys().next().value);
    }
  }
  async function loadReplay(event) {
    const file=event.target.files?.[0];if (!file) return;
    try {
      const rows=(await file.text()).trim().split('\n').map(line=>JSON.parse(line));
      if (!rows.length || rows.some(r=>!Array.isArray(r.snapshot?.nodes)||!Number.isFinite(r.event?.observed_at))) throw Error('Expected observer JSONL snapshots with observation times');
      replay=rows;replayIndex=0;snapshot=rows[0].snapshot;connection='recorded replay';error='';jobId='';
    } catch(e) {error=e.message;}
  }
  function live() {replay=null;playing=false;connection='connecting';}
</script>

<header>
  <div class="heading"><h1>Runtime Architecture State</h1><span>Agent Kit native sandbox demo</span></div>
  <span class="connection" class:offline={connection.includes('disconnected')}>{connection}</span>
  <a href={snapshot.console_url || 'http://127.0.0.1:18031'} target="_blank" rel="noreferrer">Agent Kit ↗</a>
</header>
<nav aria-label="Architecture controls">
  <label>Job <select bind:value={jobId}><option value="">Active / most recent job</option>{#each graph.jobs as job}<option value={job.job_id}>{job.kind==='workflow'?job.label:'Docker-observed job'} · {job.job_id.slice(0,8)}</option>{/each}</select></label>
  {#if graph.job}<span class="job-state">{graph.job.kind==='workflow'?(snapshot.sources.application==='connected'?graph.job.execution_status:'Owner state unavailable'):'Docker observed · owner state unavailable'}</span>{:else}<span class="quiet">Start a job in Agent Kit to observe its sandbox and Claude process.</span>{/if}
  <div class="nav-end"><label class="file-button">Replay JSONL <input type="file" accept=".jsonl" onchange={loadReplay}/></label><button class:pressed={drawer} onclick={()=>drawer=!drawer}>Evidence & history</button></div>
</nav>
{#if replay}<div class="replay-bar"><button onclick={()=>playing=!playing}>{playing?'Pause':'Play'}</button><input aria-label="Replay position" type="range" min="0" max={replay.length-1} bind:value={replayIndex} oninput={()=>snapshot=replay[replayIndex].snapshot}/><span>{Number(replayIndex)+1} / {replay.length}</span><button onclick={live}>Return to live</button></div>{/if}
{#if error}<p role="alert" class="error">{error}</p>{/if}
<main class:with-drawer={drawer}>
  <section class="graph" aria-label="Runtime information flow, left to right">
    <SvelteFlow bind:nodes {edges} {nodeTypes} nodesDraggable={true} nodesConnectable={false}
      onnodeclick={inspect} onnodedragstart={rememberPositions} onnodedrag={rememberPositions} onnodedragstop={rememberPositions}
      minZoom={0.2} maxZoom={1.6} colorMode="dark" fitView={false}>
      <Background gap={24} color="#34313d"/><Controls showLock={false}/><FramePath signature={frameSignature}/>
    </SvelteFlow>
    <div class="path-title"><span>OBSERVED STATE</span><span>Resources appear when observed and leave when absent. No blueprint connections.</span></div>
    <div class="source-strip" aria-label="Source availability">{#each Object.entries(snapshot.sources) as [source,state]}<span class:offline={state.includes('disconnected')}>{source}: {state.startsWith('disconnected')?'disconnected':state}</span>{/each}</div>
  </section>
  {#if drawer}<aside>
    <div class="drawer-title"><h2>Evidence & history</h2><button aria-label="Close evidence" onclick={()=>drawer=false}>×</button></div>
    <details open><summary>Connection meaning</summary><p>Green movement marks data just received from a source. Thin connections remain only while their source is proven open or the exact SDK transport exec is inspected running. When neither condition holds, the connection disappears. Configured potential routes are not drawn.</p><p>Network membership is not TCP traffic. Current guard attachment remains unexposed. Process cards come from Docker top snapshots. History below retains absent resources and past observations without presenting them as live state.</p></details>
    <h2>{selected ? 'Selected resource' : 'Inspect a resource'}</h2>
    {#if placement}<section class="placement-detail" aria-label="Source-defined isolation boundary">
      <h3>{placement.boundary}</h3><p>Implementation roles, separate from observed process activity:</p>
      <ul>{#each placement.roles as role}<li>{role}</li>{/each}</ul>
      {#if placement.excluded.length}<p>Kept outside this job:</p><ul>{#each placement.excluded as role}<li>{role}</li>{/each}</ul>{/if}
      <p>{placement.reference}</p>
    </section>{/if}
    {#if selected}<pre>{JSON.stringify(graph.byId.get(selected.id)??selected,null,2)}</pre>{:else}<p>Select a role card for its full container, Workflow/run, process or source identity.</p>{/if}
    <details><summary>Current relationships and sources</summary>{#each edges as edge}<details><summary>{edge.data.label} · {edge.data.state}</summary><p>{edge.data.reference}</p><pre>{JSON.stringify({source:edge.source,target:edge.target,sourcePort:edge.sourceHandle,targetPort:edge.targetHandle,...edge.data},null,2)}</pre></details>{/each}</details>
    <details><summary>Temporal history metadata · Query unavailable</summary>
      <p>These are server-recorded Activity lifecycle, received Signal and accepted Update facts. Logical ports do not prove packets, client attempts, sender identity, handler completion or every Activity retry. Queries do not enter history. Initial and recovered backfill never pulses.</p>
      <pre>{JSON.stringify({sources:snapshot.primitive_sources??[],events:(snapshot.primitive_events??[]).filter(event=>event.job_id===graph.job?.job_id)},null,2)}</pre>
    </details>
    <details><summary>All resources and retained history ({snapshot.nodes.length})</summary>{#each snapshot.nodes as item}<button class="history-row" onclick={()=>selected=item}>{item.service || item.kind} · {item.kind==='process'?item.label:item.status}</button>{/each}</details>
    <details><summary>Observed events</summary>{#each snapshot.events.slice(-50).reverse() as event}<details><summary><time>{new Date(event.observed_at*1000).toLocaleTimeString()}</time> {event.source}: {event.action.split(':')[0]}</summary><pre>{JSON.stringify(event,null,2)}</pre></details>{/each}</details>
  </aside>{/if}
</main>
<footer><span>Sustained observation channel <i class="observed"></i></span><span>Receiving source data <i class="recent"></i></span><span>Temporal service <i class="service-role"></i></span><span>Temporal SDK worker <i class="worker-role"></i></span><span class="footer-note">No channel evidence means no connector. Transport observations are not packet capture.</span></footer>
