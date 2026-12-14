<script>
  import { useSvelteFlow, useStore, useNodesInitialized } from '@xyflow/svelte';
  let {signature} = $props();
  const {fitBounds} = useSvelteFlow();
  const store = useStore();
  const nodesInitialized = useNodesInitialized();
  let framed = '';
  $effect(() => {
    const {width,height,viewportInitialized} = store;
    if (!signature || !viewportInitialized || !nodesInitialized.current || width<=0 || height<=0) return;
    const key = `${signature}:${width}:${height}`;
    if (key === framed) return;
    framed = key;
    fitBounds({x:-180,y:-20,width:2460,height:1240},{padding:0.06,duration:0});
  });
</script>
