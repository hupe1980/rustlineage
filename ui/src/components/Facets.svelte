<!-- Facets the page does not show otherwise, each as JSON under its name. -->
<script lang="ts">
  import Json from "./Json.svelte";
  let { facets, skip = [] }: { facets: Record<string, unknown>; skip?: string[] } = $props();
  const rest = $derived(Object.entries(facets).filter(([k]) => !skip.includes(k)));
</script>

{#if rest.length}
  <ul class="facets">
    {#each rest as [name, value] (name)}
      <li>
        <details>
          <summary><code>{name}</code></summary>
          <Json {value} />
        </details>
      </li>
    {/each}
  </ul>
{:else}
  <p class="muted">No other facets.</p>
{/if}

<style>
  .facets {
    list-style: none;
    margin: 0;
    padding: 0;
    display: grid;
    gap: var(--s1);
  }
  summary {
    cursor: default;
    padding: 4px 0;
  }
  details[open] summary {
    margin-bottom: var(--s2);
  }
</style>
