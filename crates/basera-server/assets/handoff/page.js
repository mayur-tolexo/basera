import RFB from "../novnc/core/rfb.js";

const base = location.pathname.replace(/\/+$/, "");
const $ = (id) => document.getElementById(id);
const status = (text) => {
  $("status").textContent = text;
  $("status").hidden = !text;
};
let rfb = null;
let over = false;

function end(text) {
  over = true;
  $("done").disabled = true;
  if (rfb) rfb.disconnect();
  status(text);
}

async function info() {
  const r = await fetch(base + "/info", { cache: "no-store" });
  if (r.status === 404) return end("This handoff has ended. You can close this page.");
  if (!r.ok) return;
  const i = await r.json();
  $("agent").textContent = i.agent;
  // The agent's own words: shown as text, never as markup.
  $("message").textContent = i.message || "";
  $("until").textContent = i.until ? " until " + new Date(i.until).toLocaleTimeString() : "";
  if (i.holder !== "human") end("The agent has the screen back. You can close this page.");
}

function connect() {
  const ws = (location.protocol === "https:" ? "wss://" : "ws://") + location.host + base + "/vnc";
  rfb = new RFB($("screen"), ws);
  rfb.scaleViewport = true;
  rfb.addEventListener("connect", () => {
    status("");
    $("done").disabled = false;
  });
  rfb.addEventListener("disconnect", () => {
    $("done").disabled = true;
    if (!over) status("Disconnected. Reload the page to reconnect.");
  });
}

$("done").addEventListener("click", async () => {
  $("done").disabled = true;
  const r = await fetch(base + "/done", { method: "POST" });
  if (r.ok || r.status === 404) end("Thanks, the agent has the screen back. You can close this page.");
  else $("done").disabled = false;
});

await info();
if (!over) connect();
setInterval(() => { if (!over) info(); }, 5000);
