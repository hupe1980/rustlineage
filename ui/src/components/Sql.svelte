<!-- SQL with keywords and strings tinted. Tokens are rendered as text: nothing becomes markup. -->
<script lang="ts">
  let { sql, lines = 40 }: { sql: string; lines?: number } = $props();
  const KEYWORDS = new Set(
    "select from where join left right inner outer full cross on group by order having limit offset union all distinct as and or not in is null case when then else end insert into update delete create table view with copy to values set cast sum count min max avg over partition merge using".split(" "),
  );
  type Token = { text: string; kind: "kw" | "str" | "comment" | "plain" };
  function tokens(text: string): Token[] {
    const out: Token[] = [];
    const re = /(--[^\n]*)|('(?:[^']|'')*'?)|([A-Za-z_][A-Za-z0-9_]*)|(\s+|[^A-Za-z_'\s-]+|-)/g;
    for (const m of text.matchAll(re)) {
      if (m[1]) out.push({ text: m[1], kind: "comment" });
      else if (m[2]) out.push({ text: m[2], kind: "str" });
      else if (m[3]) out.push({ text: m[3], kind: KEYWORDS.has(m[3].toLowerCase()) ? "kw" : "plain" });
      else out.push({ text: m[0], kind: "plain" });
    }
    return out;
  }
  let open = $state(false);
  const all = $derived(sql.split("\n"));
  const shown = $derived(open || all.length <= lines ? sql : all.slice(0, lines).join("\n") + "\n…");
</script>

<pre class="sql mono">{#each tokens(shown) as t, i (i)}{#if t.kind === "plain"}{t.text}{:else}<span class={t.kind}>{t.text}</span>{/if}{/each}</pre>
{#if all.length > lines}
  <button class="btn plain" onclick={() => (open = !open)}>{open ? "Show less" : `Show all ${all.length} lines`}</button>
{/if}

<style>
  .sql {
    margin: 0;
    padding: var(--s3);
    background: var(--surface-2);
    border-radius: var(--r-sm);
    white-space: pre-wrap;
    overflow: auto;
    max-height: 480px;
  }
  .kw {
    color: var(--code-keyword);
    font-weight: 600;
  }
  .str {
    color: var(--code-string);
  }
  .comment {
    color: var(--code-comment);
    font-style: italic;
  }
</style>
