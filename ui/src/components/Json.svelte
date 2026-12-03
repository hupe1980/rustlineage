<!-- A JSON value as text. Large ones start collapsed; nothing from the value is ever markup. -->
<script lang="ts">
  let { value, limit = 2048 }: { value: unknown; limit?: number } = $props();
  const text = $derived(typeof value === "string" ? value : JSON.stringify(value, null, 2) ?? "null");
  let open = $state(false);
  const large = $derived(text.length > limit);
  const size = $derived(text.length > 1024 ? `${Math.round(text.length / 1024)} KB` : `${text.length} characters`);
</script>

<pre class="json mono">{large && !open ? text.slice(0, limit) + "…" : text}</pre>
{#if large}
  <button class="btn plain more" onclick={() => (open = !open)}>{open ? "Show less" : `Show all (${size})`}</button>
{/if}

<style>
  .json {
    margin: 0;
    padding: var(--s3);
    background: var(--surface-2);
    border-radius: var(--r-sm);
    white-space: pre-wrap;
    overflow-wrap: anywhere;
    max-height: 420px;
    overflow: auto;
  }
  .more {
    margin-top: var(--s1);
  }
</style>
