<!-- Asks for the server's token. It is kept for this tab's session only and sent only as a header. -->
<script lang="ts">
  let { asking = $bindable(null) }: { asking?: ((token: string | null) => void) | null } = $props();
  let value = $state("");
  let dialog = $state<HTMLDialogElement | undefined>();

  $effect(() => {
    if (asking && dialog && !dialog.open) {
      value = "";
      dialog.showModal();
    } else if (!asking && dialog?.open) dialog.close();
  });

  function answer(token: string | null): void {
    const done = asking;
    asking = null;
    done?.(token);
  }
</script>

<dialog bind:this={dialog} class="sheet" aria-labelledby="token-title" onclose={() => asking && answer(null)}>
  <form method="dialog" onsubmit={(e) => { e.preventDefault(); answer(value.trim() || null); }}>
    <h2 id="token-title">This server needs a token</h2>
    <p class="muted">It was started with <code>--token</code>. The token stays in this tab until you close it and is never put in a link.</p>
    <!-- svelte-ignore a11y_autofocus -->
    <input type="password" bind:value aria-label="Token" autocomplete="current-password" autofocus />
    <div class="actions">
      <button type="button" class="btn" onclick={() => answer(null)}>Cancel</button>
      <button type="submit" class="btn primary" disabled={!value.trim()}>Continue</button>
    </div>
  </form>
</dialog>

<style>
  .sheet {
    width: min(420px, calc(100vw - 32px));
    border: 0;
    border-radius: var(--r-xl);
    padding: var(--s5);
    background: var(--surface);
    color: var(--text);
    box-shadow: var(--shadow-sheet);
  }
  .sheet::backdrop {
    background: rgba(0, 0, 0, 0.25);
  }
  form {
    display: grid;
    gap: var(--s3);
  }
  h2 {
    margin: 0;
    font: 600 17px var(--display);
  }
  p {
    margin: 0;
  }
  .actions {
    display: flex;
    justify-content: flex-end;
    gap: var(--s2);
  }
</style>
