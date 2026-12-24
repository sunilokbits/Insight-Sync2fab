import "./style.css";

// Where the full Sync2Fab app runs (Azure App Service). Override at build time
// with VITE_SYNC2FAB_URL, e.g. to point a test build at another environment.
const APP_URL: string = (import.meta.env.VITE_SYNC2FAB_URL || "https://insight-sync2fab.azurewebsites.net").replace(/\/+$/, "");
const BUILD: string = import.meta.env.VITE_BUILD_ID || "local";

type Tile = { step: number; title: string; path: string; desc: string; icon: string };
type Group = { name: string; tiles: Tile[] };

// Simple inline icons (no external fonts: Fabric's strict CSP blocks outside content).
const I = {
  gear: "M12 8a4 4 0 1 0 0 8 4 4 0 0 0 0-8Zm8.5 4a8.6 8.6 0 0 0-.1-1.3l2-1.6-2-3.4-2.4 1a8 8 0 0 0-2.2-1.3L15.5 3h-4l-.4 2.4a8 8 0 0 0-2.2 1.3l-2.4-1-2 3.4 2 1.6a8.6 8.6 0 0 0 0 2.6l-2 1.6 2 3.4 2.4-1a8 8 0 0 0 2.2 1.3l.4 2.4h4l.4-2.4a8 8 0 0 0 2.2-1.3l2.4 1 2-3.4-2-1.6c.1-.4.1-.9.1-1.3Z",
  chart: "M4 20V10h3v10H4Zm6.5 0V4h3v16h-3ZM17 20v-7h3v7h-3Z",
  list: "M4 6h16v2H4V6Zm0 5h16v2H4v-2Zm0 5h10v2H4v-2Z",
  clock: "M12 2a10 10 0 1 0 0 20 10 10 0 0 0 0-20Zm1 10.4 3.5 2.1-1 1.7L11 13V7h2v5.4Z",
  swap: "M7 7h11l-3-3 1.4-1.4L22 8l-5.6 5.4L15 12l3-3H7V7Zm10 10H6l3 3-1.4 1.4L2 16l5.6-5.4L9 12l-3 3h11v2Z",
  move: "M4 12h12.2l-4.6-4.6L13 6l7 7-7 7-1.4-1.4 4.6-4.6H4v-2Z",
  check: "M9.5 16.2 5.3 12l-1.4 1.4 5.6 5.6L21 7.5l-1.4-1.4L9.5 16.2Z",
  monitor: "M3 4h18v12H3V4Zm2 2v8h14V6H5Zm3 12h8v2H8v-2Z",
  coin: "M12 2a10 10 0 1 0 0 20 10 10 0 0 0 0-20Zm1 15v1.5h-2V17a3.5 3.5 0 0 1-2.8-2.3l1.9-.7c.3.8 1 1.2 1.9 1.2 1 0 1.6-.5 1.6-1.1 0-.7-.6-1-1.9-1.3-1.7-.4-3.2-1-3.2-2.9 0-1.4 1-2.5 2.5-2.8V5.5h2V7a3.2 3.2 0 0 1 2.4 2l-1.8.8c-.3-.6-.8-1-1.6-1-.9 0-1.4.4-1.4 1 0 .6.6.9 2 1.2 1.9.4 3.1 1.2 3.1 3 0 1.5-1.1 2.7-2.7 3Z",
  doc: "M6 2h8l6 6v14H6V2Zm7 1.5V9h5.5L13 3.5ZM8 12h8v2H8v-2Zm0 4h8v2H8v-2Z",
  model: "M5 3h5v5H5V3Zm9 0h5v5h-5V3ZM9.5 16h5v5h-5v-5ZM7 8v3h10V8h2v5h-6v3h-2v-3H5V8h2Z",
  help: "M12 2a10 10 0 1 0 0 20 10 10 0 0 0 0-20Zm1 16h-2v-2h2v2Zm2.1-7.7-.9.9c-.7.7-1.2 1.3-1.2 2.8h-2v-.5c0-1.1.5-2.1 1.2-2.8l1.2-1.3a2 2 0 1 0-3.4-1.4H8a4 4 0 1 1 8 0c0 .9-.4 1.7-.9 2.3Z",
};

const GROUPS: Group[] = [
  { name: "Plan", tiles: [
    { step: 1, title: "Settings", path: "/settings", desc: "Source and Fabric connections, migration path", icon: I.gear },
    { step: 2, title: "Assessment", path: "/assessment", desc: "Readiness score, sizes, blockers and PII", icon: I.chart },
    { step: 3, title: "Job Configuration", path: "/job-configuration", desc: "Tables, load type, keys and layers", icon: I.list },
    { step: 4, title: "Job Scheduler", path: "/scheduler", desc: "Schedules and run history", icon: I.clock },
  ]},
  { name: "Migrate", tiles: [
    { step: 5, title: "Conversion", path: "/conversion", desc: "DDL, types and procedures for Fabric", icon: I.swap },
    { step: 6, title: "Data Migration", path: "/data-migration", desc: "Bronze → Silver loads into OneLake", icon: I.move },
    { step: 7, title: "Validation", path: "/validation", desc: "Row counts, checksums and reconciliation", icon: I.check },
  ]},
  { name: "Operate", tiles: [
    { step: 8, title: "Monitoring", path: "/monitoring", desc: "Live runs, throughput and failures", icon: I.monitor },
    { step: 9, title: "FinOps", path: "/cost-governance", desc: "AI Cost Advisor: right F-SKU, time and cost", icon: I.coin },
    { step: 10, title: "Reports", path: "/reports", desc: "Dashboards, Excel and PDF exports", icon: I.doc },
    { step: 11, title: "Data Modeling", path: "/data-modeling", desc: "Gold layer: AI star / snowflake design", icon: I.model },
  ]},
];

const esc = (s: string) => s.replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[c]!);
const svg = (d: string) => `<svg viewBox="0 0 24 24" aria-hidden="true"><path d="${d}"/></svg>`;
const link = (path: string) => esc(APP_URL + path);

function render(): void {
  const root = document.getElementById("app")!;
  root.innerHTML = `
    <header class="hero">
      <div class="brand">
        <div class="logo">${svg(I.move)}</div>
        <div>
          <h1>Sync2Fab Migration Studio</h1>
          <p>Migrate SQL Server, Azure SQL, Synapse, MySQL and Snowflake into Microsoft Fabric — assess, convert, load, validate and govern.</p>
        </div>
      </div>
      <div class="actions">
        <a class="btn primary" href="${link("/dashboard")}" target="_blank" rel="noopener">Open Migration Studio ${svg("M14 3h7v7h-2V6.4l-9.3 9.3-1.4-1.4L17.6 5H14V3ZM5 5h6v2H7v10h10v-4h2v6H5V5Z")}</a>
        <a class="btn" href="${link("/help")}" target="_blank" rel="noopener">${svg(I.help)} Help &amp; architecture</a>
      </div>
    </header>
    ${GROUPS.map((g) => `
      <section>
        <h2>${esc(g.name)}</h2>
        <div class="grid">
          ${g.tiles.map((t) => `
            <a class="tile" href="${link(t.path)}" target="_blank" rel="noopener">
              <span class="ico">${svg(t.icon)}</span>
              <span class="txt"><strong><em>${t.step}</em>${esc(t.title)}</strong><small>${esc(t.desc)}</small></span>
            </a>`).join("")}
        </div>
      </section>`).join("")}
    <footer>
      <span>Each module opens the Migration Studio in a new tab and uses its own sign-in.</span>
      <span>Hosted on Azure: <code>${esc(APP_URL.replace(/^https?:\/\//, ""))}</code> · build ${esc(BUILD)}</span>
    </footer>`;
}

render();
