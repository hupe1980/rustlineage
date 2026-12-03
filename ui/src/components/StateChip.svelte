<script lang="ts">
  import { stateLook } from "../lib/format";
  import type { State } from "../lib/types";
  let { state, compact = false }: { state: State | null | undefined; compact?: boolean } = $props();
  const look = $derived(stateLook(state));
</script>

<span class="state {look.tone}" title={compact ? look.word : undefined}>
  <span aria-hidden="true">{look.symbol}</span>{#if compact}<span class="sr-only">{look.word}</span>{:else}{look.word}{/if}
</span>
