<script>
  import { useSvelteFlow } from '@xyflow/svelte';
  import { tick } from 'svelte';
  let {signature} = $props();
  const {fitBounds} = useSvelteFlow();
  let framed = '';
  $effect(() => {
    if (!signature || signature === framed) return;
    framed = signature;
    tick().then(() => requestAnimationFrame(() => fitBounds({x:-50,y:-20,width:1940,height:1020},{padding:0.06,duration:180})));
  });
</script>
