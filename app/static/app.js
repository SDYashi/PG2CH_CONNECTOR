// Minimal shared JS utilities (Bootstrap 5).
(function () {
  window.pgch = window.pgch || {};

  window.pgch.toast = function (message, type) {
    try {
      // Create a simple floating toast container on first use
      let container = document.getElementById('pgchToastContainer');
      if (!container) {
        container = document.createElement('div');
        container.id = 'pgchToastContainer';
        container.className = 'toast-container position-fixed top-0 end-0 p-3';
        container.style.zIndex = 1080;
        document.body.appendChild(container);
      }

      const el = document.createElement('div');
      el.className = 'toast align-items-center text-bg-' + (type || 'dark') + ' border-0';
      el.role = 'alert';
      el.ariaLive = 'assertive';
      el.ariaAtomic = 'true';
      el.innerHTML = `
        <div class="d-flex">
          <div class="toast-body">${message}</div>
          <button type="button" class="btn-close btn-close-white me-2 m-auto" data-bs-dismiss="toast" aria-label="Close"></button>
        </div>`;
      container.appendChild(el);
      const t = new bootstrap.Toast(el, { delay: 4000 });
      t.show();
      el.addEventListener('hidden.bs.toast', () => el.remove());
    } catch (e) {
      // fallback
      console.log(message);
    }
  };

  window.pgch.pollTask = async function (taskId, onUpdate, intervalMs) {
    intervalMs = intervalMs || 1500;
    let stopped = false;

    async function tick() {
      if (stopped) return;
      try {
        const res = await fetch(`/api/tasks/${taskId}`);
        const data = await res.json();
        if (onUpdate) onUpdate(data);
        if (data && (data.state === 'SUCCESS' || data.state === 'FAILURE' || data.state === 'REVOKED')) {
          stopped = true;
          return;
        }
      } catch (e) {
        // ignore
      }
      setTimeout(tick, intervalMs);
    }

    tick();
    return () => { stopped = true; };
  };
})();
