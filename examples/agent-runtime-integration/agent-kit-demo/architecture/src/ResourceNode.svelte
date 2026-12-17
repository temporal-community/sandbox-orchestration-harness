<script>
  import { Handle, Position, useViewport } from '@xyflow/svelte';
  let {data, selected} = $props();
  const viewport = useViewport();
  const labelSize = $derived(Math.min(20,Math.max(14,11/viewport.current.zoom)));
  const labelGap = $derived(4/viewport.current.zoom);
  const roleBorderWidth = $derived(Math.max(1.5,1/viewport.current.zoom)+1/viewport.current.zoom);
  const placementSize = $derived(Math.min(20,Math.max(13,10/viewport.current.zoom)));
  const titleSize = $derived(Math.min(20,Math.max(17,11/viewport.current.zoom)));
  const subtitleSize = $derived(Math.max(11,8/viewport.current.zoom));
  const kindSize = $derived(Math.min(14,Math.max(10,7/viewport.current.zoom)));
  const positions={left:Position.Left,right:Position.Right,top:Position.Top,bottom:Position.Bottom};
</script>
<article class:group={data.group} class:selected
  class:temporal-service={data.kind==='container'&&data.raw.service==='temporal'}
  class:temporal-worker={data.kind==='container'&&['go-worker','python-worker'].includes(data.raw.service)}
  style={`--role-border-width:${roleBorderWidth}px;--placement-size:${placementSize}px;--title-size:${titleSize}px;--subtitle-size:${subtitleSize}px;--kind-size:${kindSize}px`} aria-label={`${data.title}: ${data.status}`}>
  <div class="kind">{data.group ? 'Container' : data.kind}{data.placement?' · source roles':''}</div>
  <div class="title">{data.title}</div><div class="subtitle">{data.subtitle}</div>
  {#if data.placement}
    <div class="placement" title="Source-defined implementation roles; select for full boundary details"><strong>{data.placement.nodeBoundary}</strong>
      {#each data.placement.summary as line}<span>{line}</span>{/each}
    </div>
  {/if}
  <div class="status">{data.status}</div>
  {#each data.portSections ?? [] as section}
    {#if section.divider}<div class="port-divider" style:top={`${section.divider}px`}></div>{/if}
    <span class="port-section" class:right={section.side==='right'} style={`top:${section.top}px;font-size:${labelSize}px`}>{section.label}</span>
  {/each}
  {#each data.ports as port}
    <Handle id={port.id} type={port.type} position={positions[port.side]}
      class="architecture-port" style={`${port.side==='left'||port.side==='right'?`top:${port.top}px;`:'left:50%;'}background:${port.tone};border-color:${port.tone};`}/>
    {#if port.label}
      <span class="port-label" class:right={port.side === 'right'} class:vertical={port.side==='top'||port.side==='bottom'}
        style={`${port.side==='bottom'?'bottom:40px':port.side==='top'?`top:${labelGap}px`:`top:${port.top}px;transform:translateY(-50%)`};color:${port.tone};font-size:${labelSize}px`}>{port.label}</span>
    {/if}
  {/each}
</article>
<style>
  article{height:100%;width:100%;border:1px solid #45424f;border-radius:9px;background:#202027;color:#f0eef7;box-shadow:0 3px 14px #0002;padding:17px 18px;position:relative;overflow:visible}
  .placement{margin-top:6px;font-size:var(--placement-size);line-height:1.15;color:#ded9eb}.placement strong{display:block;color:#bcb0da;font-weight:500}.placement span{display:block}.group .placement{margin-top:0}
  .temporal-service,.temporal-worker{border-width:var(--role-border-width)}.temporal-service{border-color:#fecb2f}.temporal-worker{border-color:#444ce7}
  article.group{background:#191a21c9;border-color:#5d5776;border-style:solid;border-radius:13px}.kind{font-size:10px;color:#aaa5b9;text-transform:uppercase;letter-spacing:.8px}.title{font-size:17px;font-weight:600;line-height:1.2;margin-top:6px;letter-spacing:-.3px}.subtitle{position:absolute;right:18px;bottom:13px;max-width:55%;font-size:11px;line-height:1.1;color:#b5b0c3;text-align:right}.status{position:absolute;bottom:13px;left:18px;font:11px ui-monospace,monospace;color:#c7bddf;max-width:30%;line-height:1.5;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}.group .status{bottom:15px;max-width:20%}.group .subtitle{max-width:65%}.selected{outline:2px solid #a69ae1;outline-offset:4px}.port-label{position:absolute;left:12px;font:14px/1.2 ui-monospace,monospace;pointer-events:none;opacity:.95}.port-label.right{left:auto;right:12px}.port-label.vertical{left:50%;transform:translateX(-50%)}:global(.architecture-port){width:7px!important;height:7px!important;border-width:1px!important}
  article.group.temporal-worker{border-color:#444ce7}
  .port-section{position:absolute;left:12px;right:12px;transform:translateY(-50%);font:600 14px/1.2 ui-monospace,monospace;color:#ded9eb}.port-section.right{text-align:right}.port-divider{position:absolute;left:12px;right:12px;border-top:1px solid #777381}
  .kind{font-size:var(--kind-size)}.title{font-size:var(--title-size)}.subtitle{font-size:var(--subtitle-size)}
</style>
