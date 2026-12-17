<script>
  import { useSvelteFlow, useStore } from '@xyflow/svelte';
  import {architecture} from './architecture.js';
  let {signature} = $props();
  const {fitBounds} = useSvelteFlow();
  const store = useStore();
  let framed = '';
  $effect(() => {
    // Projection supplies native dimensions and handles before the viewport is framed.
    const {width,height,viewportInitialized} = store;
    if (!signature || !viewportInitialized || width<=0 || height<=0) return;
    const key = `${signature}:${width}:${height}`;
    if (key === framed) return;
    framed = key;
    fitBounds(architecture.frame,{padding:0.06,duration:0});
  });
</script>
