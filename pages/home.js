const snippet = document.getElementById('snippet');
const install = snippet.textContent;
const publish = `curl http://localhost:8080/events \\
  -H "X-API-Key: $EVENTFLOW_KEY" \\
  -H "Content-Type: application/json" \\
  -d '[{"id":"550e8400-e29b-41d4-a716-446655440000",
        "entity_id":"cart-42","type":"cart.created",
        "data":{"items":2}}]'`;
const copy = document.getElementById('copy');
for (const button of document.querySelectorAll('[aria-pressed]')) {
  button.onclick = () => {
    snippet.textContent = button.id === 'install' ? install : publish;
    for (const tab of document.querySelectorAll('[aria-pressed]'))
      tab.setAttribute('aria-pressed', String(tab === button));
    copy.textContent = 'Copy';
  };
}
copy.onclick = async () => {
  try {
    await navigator.clipboard.writeText(snippet.textContent);
    copy.textContent = 'Copied';
  } catch {
    window.getSelection().selectAllChildren(snippet);
    copy.textContent = 'Selected';
  }
  setTimeout(() => (copy.textContent = 'Copy'), 1800);
};
