import {renderer} from "./wasm.mjs";

// Browser host only. Blood produces a complete frame and its next state.
// Patch in place so polling preserves focus, selections and scroll positions.
function patch(current, next) {
  if (current.nodeName !== next.nodeName) return current.replaceWith(next);
  if (current.isEqualNode(next)) return;
  if (current.nodeType === Node.TEXT_NODE) { current.data = next.data; return; }
  if (next instanceof SVGElement) return current.replaceWith(next);
  for (const {name} of [...current.attributes])
    if (!next.hasAttribute(name)) current.removeAttribute(name);
  for (const {name,value} of next.attributes)
    if (current.getAttribute(name) !== value) current.setAttribute(name,value);
  const children = [...next.childNodes];
  children.forEach((child,i) => {
    if (current.childNodes[i]) patch(current.childNodes[i],child);
    else current.append(child);
  });
  while (current.childNodes.length > children.length) current.lastChild.remove();
}

const root = document.getElementById("root"), hover = document.getElementById("hover");
const template = document.createElement("template");
let draw, state = {}, snapshot = '{"time":0,"jobs":[]}', busy = false, offline = false;
let pointer, sources = [], previousFocus;
const notice = document.getElementById("notice");
let scaling = false, hideNotice;
function tooltip() {
  const target = pointer ? document.elementFromPoint(pointer.clientX,pointer.clientY) :
    document.activeElement?.matches(":focus-visible") ? document.activeElement : null;
  const button = target?.closest("[data-preview]");
  const card = button && document.getElementById(button.dataset.preview);
  const text = target?.dataset.tip;
  hover.hidden = state.panel || (!card && !text);
  if (hover.hidden) return;
  hover.classList.toggle("peek",!!card);
  if (card) {
    hover.replaceChildren(...Array.from(card.childNodes,node => node.cloneNode(true)));
  } else hover.textContent = text;
  const rect = button?.getBoundingClientRect();
  const x = pointer ? pointer.clientX : rect.left + rect.width/2;
  const y = pointer ? pointer.clientY : rect.top;
  const top = y > hover.offsetHeight+18 ? y-hover.offsetHeight-12 : y+18;
  hover.style.left = Math.max(8,Math.min(x+12,innerWidth-hover.offsetWidth-8))+"px";
  hover.style.top = Math.max(8,Math.min(top,innerHeight-hover.offsetHeight-8))+"px";
}
function announce(message) {
  clearTimeout(hideNotice);
  notice.textContent = message;
  notice.hidden = false;
  hideNotice = setTimeout(() => notice.hidden = true, 3000);
}
async function scale(button) {
  if (scaling || button.disabled || offline || state.paused) return;
  scaling = true;
  root.classList.add("scaling");
  const {job} = state, operator = button.dataset.scale, instances = button.value;
  try {
    const result = await fetch("/api/scale", {
      method:"POST", headers:{"Content-Type":"application/json","X-Millrace":"scale"},
      body:JSON.stringify({job,operator,instances}), signal:AbortSignal.timeout(15000)
    });
    if (!result.ok) throw Error(result.status);
    await poll();
    announce(instances === "auto" ? "Autoscaling restored" : "Instance count set to " + instances);
  } catch {
    announce("Could not update instances. Check cluster capacity and try again.");
  } finally {
    root.classList.remove("scaling");
    scaling = false;
  }
}
function dispatch(action = "", value = "") {
  const plot = document.getElementById("plot");
  const frame = draw({state,action,value,sources,width:plot?.clientWidth||0,height:plot?.clientHeight||0,
                      zone:new Date().getTimezoneOffset(),offline}, snapshot);
  const paused = state.paused;
  const hadPanel = state.panel;
  if (!hadPanel && frame.state.panel) previousFocus = document.activeElement;
  state = frame.state;
  template.innerHTML = frame.markup;
  patch(root.firstElementChild,template.content.firstElementChild);
  const panel = document.querySelector('[role="dialog"]');
  if (panel && !hadPanel) panel.querySelector("[data-action=close]").focus({preventScroll:true});
  if (panel && ["node","edge"].includes(action)) panel.querySelector(".inspectBody").scrollTo(0,0);
  if (hadPanel && !panel) previousFocus?.focus({preventScroll:true});
  const route = state.cluster ? "@cluster" : encodeURIComponent(state.job);
  if (route && location.hash.slice(1) !== route) history.replaceState(null,"","#"+route);
  if (!plot && document.getElementById("plot")) return dispatch();
  if (paused && !state.paused) poll();
  tooltip();
}

async function poll() {
  if (busy || state.paused) return;
  busy = true;
  const previous = snapshot;
  try {
    const result = await fetch("/api/jobs",{signal:AbortSignal.timeout(3500)});
    if (!result.ok) throw Error(result.status);
    const data = await result.text();
    if (state.paused) return;
    snapshot = data;
    offline = false;
    dispatch();
  } catch (error) {
    snapshot = previous;
    offline = true;
    dispatch();
    console.warn(error);
  } finally { busy = false; }
}

async function boot() {
  const {instance} = await WebAssembly.instantiateStreaming(fetch("/dashboard.wasm"));
  draw = renderer(instance.exports);
  const catalog = await fetch("/api/sources");
  if (catalog.ok) sources = await catalog.json();
  dispatch("job",location.hash.slice(1));
  root.onclick = e => {
    if (e.target.closest("button[data-jump]")) {
      const source = root.querySelector(".sourceLabel");
      source?.scrollIntoView({block:"start"});
      source?.focus({preventScroll:true});
      return;
    }
    const step = e.target.closest("button[data-scale]");
    if (step) return scale(step);
    const button = e.target.closest("button[data-action]");
    if (button) dispatch(button.dataset.action,button.value);
    else if (e.target.matches("[data-dismiss]")) dispatch("close");
  };
  root.oninput = e => dispatch(e.target.dataset.action,e.target.value);
  window.onhashchange = () => dispatch("job",location.hash.slice(1));
  document.onkeydown = e => {
    pointer = null;
    if (e.key === "Escape") dispatch("escape");
    if (state.panel && e.key === "Tab") {
      const items = root.querySelectorAll('[role="dialog"] :is(button:enabled,[tabindex="0"])');
      const first = items[0], last = items[items.length-1];
      if (e.shiftKey && document.activeElement === first) { e.preventDefault(); last.focus(); }
      if (!e.shiftKey && document.activeElement === last) { e.preventDefault(); first.focus(); }
    }
    if (!state.panel && e.key === "/" && document.activeElement.tagName !== "INPUT") {
      e.preventDefault();
      document.getElementById("search").focus();
    }
  };
  window.onresize = () => dispatch();
  root.onfocusin = root.onfocusout = () => queueMicrotask(tooltip);
  window.addEventListener("scroll",tooltip,true);
  root.onpointermove = e => { if (e.pointerType !== "touch") { pointer = e; tooltip(); } };
  root.onpointerleave = () => { pointer = null; tooltip(); };
  await poll();
  setInterval(poll,1000);
}

boot().catch(error => {
  root.textContent = "Could not start the Blood dashboard. Check the WebAssembly build and reload.";
  console.error(error);
});
