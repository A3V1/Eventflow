(() => {
  const root = document.documentElement;
  try {
    root.dataset.theme = localStorage.getItem('eventflow.theme') || 'dark';
  } catch {
    root.dataset.theme = 'dark';
  }
  document.addEventListener('DOMContentLoaded', () => {
    const theme = document.getElementById('theme');
    if (!theme) return;
    function update() {
      const dark = root.dataset.theme === 'dark';
      theme.title = dark ? 'Use light mode' : 'Use dark mode';
      theme.setAttribute('aria-label', theme.title);
      theme.innerHTML =
        '<svg width="18" height="18" viewBox="0 0 24 24" stroke="currentColor" stroke-width="1.6" fill="none" stroke-linecap="round">' +
        (dark
          ? '<circle cx="12" cy="12" r="4"/><path d="M12 2v2m0 16v2M2 12h2m16 0h2M5 5l1.5 1.5m11 11L19 19M5 19l1.5-1.5m11-11L19 5"/>'
          : '<path d="M21 13A9 9 0 0 1 11 3a9 9 0 1 0 10 10Z"/>') +
        '</svg>';
    }
    theme.onclick = () => {
      root.dataset.theme = root.dataset.theme === 'dark' ? 'light' : 'dark';
      try {
        localStorage.setItem('eventflow.theme', root.dataset.theme);
      } catch {}
      update();
    };
    update();
  });
})();
