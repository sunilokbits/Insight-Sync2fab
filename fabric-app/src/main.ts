import "./style.css";

// The full Sync2Fab Migration Studio (Azure App Service) is shown inside this
// Fabric App in a frame. Override at build time with VITE_SYNC2FAB_URL.
const APP_URL: string = (import.meta.env.VITE_SYNC2FAB_URL || "https://insight-sync2fab.azurewebsites.net").replace(/\/+$/, "");
const BUILD: string = import.meta.env.VITE_BUILD_ID || "local";

type Module = { title: string; path: string };

// Quick links in the bar. Navigation inside the embedded app works as usual;
// these just jump straight to a page.
const MODULES: Module[] = [
  { title: "Dashboard", path: "/dashboard" },
  { title: "Settings", path: "/settings" },
  { title: "Assessment", path: "/assessment" },
  { title: "Job Configuration", path: "/job-configuration" },
  { title: "Job Scheduler", path: "/scheduler" },
  { title: "Conversion", path: "/conversion" },
  { title: "Data Migration", path: "/data-migration" },
  { title: "Validation", path: "/validation" },
  { title: "Monitoring", path: "/monitoring" },
  { title: "FinOps", path: "/cost-governance" },
  { title: "Reports", path: "/reports" },
  { title: "Data Modeling", path: "/data-modeling" },
  { title: "Help", path: "/help" },
];

const esc = (s: string) => s.replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[c]!);
const icon = (d: string) => `<svg viewBox="0 0 24 24" aria-hidden="true"><path d="${d}"/></svg>`;
const EXTERNAL = "M14 3h7v7h-2V6.4l-9.3 9.3-1.4-1.4L17.6 5H14V3ZM5 5h6v2H7v10h10v-4h2v6H5V5Z";
const RELOAD = "M17.7 6.3A8 8 0 1 0 20 12h-2a6 6 0 1 1-1.8-4.2L13 11h7V4l-2.3 2.3Z";
const LOGO = "M4 12h12.2l-4.6-4.6L13 6l7 7-7 7-1.4-1.4 4.6-4.6H4v-2Z";

// Only same-app paths are accepted from the URL hash (e.g. #/settings).
function pathFromHash(): string {
  const raw = decodeURIComponent(location.hash.replace(/^#/, ""));
  const known = MODULES.find((m) => m.path === raw.split("?")[0]);
  return known ? raw : "/dashboard";
}

function render(): void {
  const start = pathFromHash();
  const root = document.getElementById("app")!;
  root.innerHTML = `
    <header class="bar">
      <div class="brand">${icon(LOGO)}<strong>Sync2Fab</strong><span>Migration Studio</span></div>
      <label class="jump">
        <span class="sr">Go to</span>
        <select id="jump" aria-label="Go to page">
          ${MODULES.map((m) => `<option value="${esc(m.path)}" ${m.path === start.split("?")[0] ? "selected" : ""}>${esc(m.title)}</option>`).join("")}
        </select>
      </label>
      <div class="tools">
        <button id="reload" class="btn" title="Reload the embedded app">${icon(RELOAD)}<span>Reload</span></button>
        <a id="newtab" class="btn" href="${esc(APP_URL + start)}" target="_blank" rel="noopener" title="Open in a new tab">${icon(EXTERNAL)}<span>Open in new tab</span></a>
      </div>
    </header>
    <main class="stage">
      <div id="loading" class="loading"><span class="dot"></span> Loading Migration Studio…</div>
      <iframe id="studio" title="Sync2Fab Migration Studio" src="${esc(APP_URL + start)}"
        allow="clipboard-read; clipboard-write; fullscreen" referrerpolicy="strict-origin-when-cross-origin"></iframe>
      <div id="blocked" class="blocked" hidden>
        <h2>The Migration Studio couldn't be shown here</h2>
        <p>Your organisation may block embedded content in Fabric Apps. You can still use it in its own tab.</p>
        <a class="btn primary" href="${esc(APP_URL + start)}" target="_blank" rel="noopener">${icon(EXTERNAL)} Open Migration Studio</a>
      </div>
    </main>
    <footer class="foot">Hosted on Azure: <code>${esc(APP_URL.replace(/^https?:\/\//, ""))}</code> · build ${esc(BUILD)}</footer>`;

  const frame = document.getElementById("studio") as HTMLIFrameElement;
  const jump = document.getElementById("jump") as HTMLSelectElement;
  const newtab = document.getElementById("newtab") as HTMLAnchorElement;
  const loading = document.getElementById("loading")!;
  const blocked = document.getElementById("blocked")!;

  const go = (path: string) => {
    loading.hidden = false;
    frame.src = APP_URL + path;
    newtab.href = APP_URL + path;
    history.replaceState(null, "", "#" + path);
  };

  // A frame blocked by policy never fires "load" with content in some browsers;
  // show the fallback if nothing loads in time.
  let loaded = false;
  frame.addEventListener("load", () => { loaded = true; loading.hidden = true; blocked.hidden = true; });
  window.setTimeout(() => { if (!loaded) { loading.hidden = true; blocked.hidden = false; } }, 20000);

  jump.addEventListener("change", () => go(jump.value));
  document.getElementById("reload")!.addEventListener("click", () => go(jump.value));
}

render();
