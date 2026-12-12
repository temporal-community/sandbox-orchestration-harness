<script>
  import { Handle, Position } from '@xyflow/svelte';
  let {data, selected} = $props();
  const positions={left:Position.Left,right:Position.Right,top:Position.Top,bottom:Position.Bottom};
</script>
<article class:group={data.group} class:selected aria-label={`${data.title}: ${data.status}`}>
  <div class="kind">{data.kind === 'sandbox' ? 'Container boundary' : data.kind}</div>
  <div class="title">{data.title}</div><div class="subtitle">{data.subtitle}</div>
  <div class="status">{data.status}</div>
  {#each data.ports.filter(p => p.used) as port}
    <Handle id={port.id} type={port.type} position={positions[port.side]}
      class="architecture-port" style={`${port.side==='left'||port.side==='right'?`top:${port.top}px;`:'left:50%;'}background:${port.tone};border-color:${port.tone};`}/>
    <span class="port-label" class:right={port.side === 'right'} class:vertical={port.side==='top'||port.side==='bottom'}
      style={`${port.side==='bottom'?'top:auto;bottom:-19px':port.side==='top'?'top:-20px':`top:${port.top-7}px`};color:${port.tone}`}>{port.label}</span>
  {/each}
</article>
<style>
  article{height:100%;width:100%;border:1px solid #45424f;border-radius:9px;background:#202027;color:#f0eef7;box-shadow:0 3px 14px #0002;padding:17px 18px;position:relative;overflow:visible}
  article.group{background:#191a21c9;border-color:#5d5776;border-style:solid;border-radius:13px}.kind{font-size:10px;color:#aaa5b9;text-transform:uppercase;letter-spacing:.8px}.title{font-size:17px;font-weight:600;line-height:1.2;margin-top:6px;letter-spacing:-.3px}.subtitle{font-size:11px;color:#b5b0c3;margin-top:5px}.status{position:absolute;bottom:13px;left:18px;font:11px ui-monospace,monospace;color:#c7bddf;max-width:180px;line-height:1.5}.group .status{bottom:15px}.selected{outline:2px solid #a69ae1;outline-offset:4px}.port-label{position:absolute;left:12px;font:9px ui-monospace,monospace;pointer-events:none;opacity:.95}.port-label.right{left:auto;right:12px}.port-label.vertical{left:50%;transform:translateX(-50%)}.group .port-label{font-size:10px}:global(.architecture-port){width:7px!important;height:7px!important;border-width:1px!important}
</style>
