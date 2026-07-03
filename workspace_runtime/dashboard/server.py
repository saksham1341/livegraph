from __future__ import annotations
import json
from starlette.applications import Starlette
from starlette.responses import StreamingResponse, HTMLResponse, JSONResponse
from starlette.routing import Route
from workspace_runtime.dashboard.hub import DashboardHub
from workspace_runtime.workspace import Workspace
from workspace_runtime.loop import EventLoop


async def run_goal(goal: str, hub: DashboardHub, subscribers=()):
    """Framework glue: run one goal on a FRESH workspace/loop, streaming to the hub.
    Returns the finished Workspace so the caller can read results."""
    ws = Workspace()
    loop = EventLoop(ws)
    loop.subscribe(hub.publish)
    for s in subscribers:
        loop.subscribe(s)
    loop.goal = goal
    await loop.run_until_idle()
    return ws


INDEX_HTML = """<!doctype html>
<meta charset="utf-8"><title>Workspace Runtime — live graph</title>
<style>
 html,body{margin:0;height:100%;font:13px system-ui,sans-serif;background:#0f1117;color:#e6e6e6}
 header{padding:8px 14px;background:#171a23;border-bottom:1px solid #2a2f3a;display:flex;gap:12px;align-items:center;flex-wrap:wrap}
 header b{font-weight:600}
 #goal{flex:1;min-width:220px;background:#0f1117;border:1px solid #2a2f3a;color:#e6e6e6;border-radius:6px;padding:6px 9px;font:13px system-ui}
 #goal:focus{outline:none;border-color:#4a90ff}
 #run{background:#2d6cdf;border:0;color:#fff;border-radius:6px;padding:6px 14px;font-weight:600;cursor:pointer}
 #run:hover{background:#3b7bef}
 #demand{color:#7aa2ff}
 .stat{color:#8b93a7}.stat span{color:#e6e6e6;font-weight:600}
 .s-ok{color:#3ecf7b}.s-fail{color:#ff5c5c}.s-run{color:#4a90ff}
 #wrap{position:absolute;top:47px;left:0;right:0;bottom:0;overflow:auto}
 svg{display:block}
 .edge{fill:none;stroke:#39415a;stroke-width:1.5;opacity:.75}
 .edge.par{stroke-dasharray:3 3;opacity:.4}
 .node rect{rx:7;stroke-width:1.5}
 .node text{pointer-events:none}
 .node .t{font-weight:600;font-size:11px}
 .node .l{font-size:10px}
 .PENDING rect{fill:#1b2130;stroke:#5b6270}.PENDING .t{fill:#c3c9d6}.PENDING .l{fill:#7a808e}
 .RUNNING rect{fill:#12294a;stroke:#4a90ff}.RUNNING .t{fill:#dbe8ff}.RUNNING .l{fill:#9db9e8}
 .RUNNING{animation:pulse 1.1s ease-in-out infinite}
 .COMPLETE rect{fill:#123521;stroke:#3ecf7b}.COMPLETE .t{fill:#c6f5d8}.COMPLETE .l{fill:#7fc9a0}
 .FAILED rect{fill:#3a1620;stroke:#ff5c5c}.FAILED .t{fill:#ffcccc}.FAILED .l{fill:#e79b9b}
 .CANCELLED{opacity:.5}.CANCELLED rect{fill:#171a23;stroke:#3a3f4c}
 .CANCELLED .t{fill:#7a808e;text-decoration:line-through}.CANCELLED .l{fill:#5b6270}
 @keyframes pulse{50%{opacity:.55}}
 #empty{padding:40px;color:#6b7280}
 .node{cursor:pointer}
 #panel{position:fixed;top:47px;right:0;bottom:0;width:400px;max-width:92vw;background:#141721;border-left:1px solid #2a2f3a;display:flex;flex-direction:column;z-index:20;box-shadow:-8px 0 24px rgba(0,0,0,.4)}
 #panel[hidden]{display:none}
 #panel-head{display:flex;align-items:center;justify-content:space-between;gap:8px;padding:9px 12px;background:#171a23;border-bottom:1px solid #2a2f3a}
 #panel-title{font-weight:600;font-size:12px;word-break:break-all}
 #panel-close{background:none;border:0;color:#8b93a7;font-size:16px;cursor:pointer;flex:0 0 auto}
 #panel-close:hover{color:#e6e6e6}
 #panel-body{padding:12px;overflow:auto}
 #panel-body h4{margin:8px 0 4px;color:#7aa2ff;font-size:10px;text-transform:uppercase;letter-spacing:.06em}
 #panel-body pre{margin:0;white-space:pre-wrap;word-break:break-word;background:#0f1117;border:1px solid #2a2f3a;border-radius:6px;padding:8px;font:11px ui-monospace,SFMono-Regular,monospace;color:#c3c9d6;max-height:42vh;overflow:auto}
</style>
<header>
 <b>Workspace Runtime</b>
 <input id="goal" placeholder="Enter a goal, then press Run…" autofocus />
 <button id="run">Run</button>
 <span id="demand">connecting…</span>
 <span class="stat">nodes <span id="c-total">0</span></span>
 <span class="stat s-run">running <span id="c-run">0</span></span>
 <span class="stat s-ok">done <span id="c-ok">0</span></span>
 <span class="stat s-fail">failed <span id="c-fail">0</span></span>
 <span class="stat">cancelled <span id="c-can">0</span></span>
</header>
<div id="wrap"><div id="empty">Enter a goal above and press Run to invoke the system.</div></div>
<div id="panel" hidden>
 <div id="panel-head"><span id="panel-title"></span><button id="panel-close" title="Close (Esc)">✕</button></div>
 <div id="panel-body"></div>
</div>
<script>
const nodes = {};
const order = [];
const wrap = document.getElementById('wrap');
const demand = document.getElementById('demand');
const goalIn = document.getElementById('goal');
const runBtn = document.getElementById('run');
const NW=140, NH=38, COLW=190, ROWH=56, PADX=28, PADY=28;

function invoke(){
  const goal = goalIn.value.trim();
  if(!goal){ goalIn.focus(); return; }
  demand.textContent = 'invoking…';
  fetch('/invoke', {method:'POST', headers:{'Content-Type':'application/json'},
                    body: JSON.stringify({goal})})
    .catch(()=>{ demand.textContent = 'invoke failed'; });
}
runBtn.onclick = invoke;
goalIn.addEventListener('keydown', e=>{ if(e.key==='Enter') invoke(); });

function resetView(){
  for(const k in nodes) delete nodes[k];
  order.length = 0;
  closePanel();
  wrap.innerHTML = '<div id="empty">running…</div>';
}

function setStatus(id, st){ if(nodes[id]) nodes[id].status = st; }

function fold(ev){
  if(ev.kind==='Reset'){ resetView(); demand.textContent='running…'; }
  else if(ev.kind==='AddNode'){
    if(!nodes[ev.node_id]) order.push(ev.node_id);
    nodes[ev.node_id]={type:ev.node_type,label:ev.label,status:'PENDING',
                       deps:ev.deps||[],parent:ev.parent,inputs:ev.inputs,result:undefined,error:undefined};
  }
  else if(ev.kind==='NodeComplete'){ setStatus(ev.node_id, ev.status); if(nodes[ev.node_id]) nodes[ev.node_id].result = ev.result; }
  else if(ev.kind==='NodeFailed'){ setStatus(ev.node_id, ev.status); if(nodes[ev.node_id]) nodes[ev.node_id].error = ev.error; }
  else if(ev.kind==='UpdateNode'||ev.kind==='NodeCancelled'){
    setStatus(ev.node_id, ev.status);
  }
  else if(ev.kind==='NeedPlanner'){ demand.textContent = 'NEED_PLANNER: '+ev.reason; }
}

function depthOf(){
  const d={};
  function calc(id, seen){
    if(d[id]!=null) return d[id];
    if(seen.has(id)) return 0;
    seen.add(id);
    let m=0; const n=nodes[id];
    if(n) for(const dep of n.deps){ if(nodes[dep]) m=Math.max(m, calc(dep,seen)+1); }
    d[id]=m; return m;
  }
  order.forEach(id=>calc(id,new Set()));
  return d;
}

function render(){
  const ids = order.filter(id=>nodes[id]);
  document.getElementById('c-total').textContent = ids.length;
  const cnt={RUNNING:0,COMPLETE:0,FAILED:0,CANCELLED:0};
  ids.forEach(id=>{ const s=nodes[id].status; if(cnt[s]!=null) cnt[s]++; });
  document.getElementById('c-run').textContent=cnt.RUNNING;
  document.getElementById('c-ok').textContent=cnt.COMPLETE;
  document.getElementById('c-fail').textContent=cnt.FAILED;
  document.getElementById('c-can').textContent=cnt.CANCELLED;
  if(!ids.length){ return; }

  const depth = depthOf();
  const cols={}; let maxCol=0;
  ids.forEach(id=>{ const c=depth[id]; (cols[c]=cols[c]||[]).push(id); maxCol=Math.max(maxCol,c); });
  const pos={}; let maxRows=0;
  Object.keys(cols).forEach(c=>{
    cols[c].forEach((id,i)=>{ pos[id]={x:PADX+c*COLW, y:PADY+i*ROWH}; });
    maxRows=Math.max(maxRows, cols[c].length);
  });
  const W = PADX*2 + (maxCol+1)*COLW;
  const H = PADY*2 + maxRows*ROWH;
  const cx = id => pos[id].x, cy = id => pos[id].y;
  let edges='', boxes='';
  ids.forEach(id=>{
    const n=nodes[id], p=pos[id];
    (n.deps||[]).forEach(dep=>{ if(pos[dep]){
      const x1=cx(dep)+NW, y1=cy(dep)+NH/2, x2=p.x, y2=p.y+NH/2;
      edges+='<path class="edge" d="M'+x1+' '+y1+' C'+(x1+45)+' '+y1+' '+(x2-45)+' '+y2+' '+x2+' '+y2+'"/>';
    }});
    if(n.parent && pos[n.parent] && !(n.deps||[]).includes(n.parent)){
      const x1=cx(n.parent)+NW, y1=cy(n.parent)+NH/2, x2=p.x, y2=p.y+NH/2;
      edges+='<path class="edge par" d="M'+x1+' '+y1+' C'+(x1+45)+' '+y1+' '+(x2-45)+' '+y2+' '+x2+' '+y2+'"/>';
    }
    const lbl=(n.label||id).toString();
    const short = lbl.length>22 ? lbl.slice(0,21)+'…' : lbl;
    boxes+='<g class="node '+(n.status||'PENDING')+'" data-id="'+esc(id)+'" transform="translate('+p.x+','+p.y+')">'
         + '<rect width="'+NW+'" height="'+NH+'"/>'
         + '<text class="t" x="8" y="15">'+esc(n.type)+'</text>'
         + '<text class="l" x="8" y="29">'+esc(short)+'</text></g>';
  });
  wrap.innerHTML='<svg width="'+W+'" height="'+H+'">'+edges+boxes+'</svg>';
  renderPanel();
}
function esc(s){ return (s==null?'':s.toString()).replace(/[&<>]/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;'}[c])); }

let dirty=false;
function schedule(){ if(dirty) return; dirty=true; requestAnimationFrame(()=>{dirty=false; render();}); }
let openId = null;
function pretty(v){
  if(v===undefined) return '(pending)';
  if(v===null) return 'null';
  if(typeof v==='string') return v;
  try{ return JSON.stringify(v,null,2); }catch(e){ return String(v); }
}
function renderPanel(){
  if(openId==null) return;
  const n = nodes[openId];
  const panel = document.getElementById('panel');
  if(!n){ panel.hidden=true; openId=null; return; }
  document.getElementById('panel-title').textContent = n.type+'  ['+openId+']  \u00b7 '+(n.status||'PENDING');
  const inp = (n.inputs && Object.keys(n.inputs).length) ? pretty(n.inputs) : '(none)';
  let out;
  if(n.status==='FAILED') out = n.error || '(failed \u2014 no message)';
  else if(n.result!==undefined) out = pretty(n.result);
  else out = '(not complete yet)';
  document.getElementById('panel-body').innerHTML =
    '<h4>Input</h4><pre>'+esc(inp)+'</pre><h4>Output</h4><pre>'+esc(out)+'</pre>';
}
function openPanel(id){ openId=id; document.getElementById('panel').hidden=false; renderPanel(); }
function closePanel(){ openId=null; document.getElementById('panel').hidden=true; }
document.getElementById('panel-close').onclick = closePanel;
document.addEventListener('keydown', e=>{ if(e.key==='Escape') closePanel(); });
wrap.addEventListener('click', e=>{ const g=e.target.closest('g.node'); if(g) openPanel(g.getAttribute('data-id')); });
const es = new EventSource('/events');
es.onopen = ()=>{ if(demand.textContent==='connecting…') demand.textContent='ready'; };
es.onmessage = (m)=>{ fold(JSON.parse(m.data)); schedule(); };
</script>
"""


async def event_stream(hub: DashboardHub):
    q = hub.subscribe()
    try:
        while True:
            wire = await q.get()
            yield f"data: {json.dumps(wire)}\n\n"
    finally:
        hub.unsubscribe(q)


def make_app(hub: DashboardHub, on_invoke=None) -> Starlette:
    """Serve the live dashboard. If `on_invoke(goal)` is provided, the page's goal box
    POSTs to /invoke and the framework starts a run; without it the dashboard is
    read-only."""
    async def events(request):
        return StreamingResponse(event_stream(hub), media_type="text/event-stream")

    async def index(request):
        return HTMLResponse(INDEX_HTML)

    async def invoke(request):
        if on_invoke is None:
            return JSONResponse({"error": "read-only dashboard"}, status_code=405)
        data = await request.json()
        goal = (data or {}).get("goal", "").strip()
        if not goal:
            return JSONResponse({"error": "missing goal"}, status_code=400)
        await on_invoke(goal)
        return JSONResponse({"ok": True})

    return Starlette(routes=[
        Route("/", index),
        Route("/events", events),
        Route("/invoke", invoke, methods=["POST"]),
    ])
