from __future__ import annotations
import json
from starlette.applications import Starlette
from starlette.responses import StreamingResponse, HTMLResponse
from starlette.routing import Route
from workspace_runtime.dashboard.hub import DashboardHub

INDEX_HTML = """<!doctype html>
<meta charset="utf-8"><title>Workspace Runtime - live graph</title>
<style>
 html,body{margin:0;height:100%;font:13px system-ui,sans-serif;background:#0f1117;color:#e6e6e6}
 header{padding:9px 14px;background:#171a23;border-bottom:1px solid #2a2f3a;display:flex;gap:16px;align-items:center}
 header b{font-weight:600}
 #demand{color:#7aa2ff}
 .stat{color:#8b93a7}.stat span{color:#e6e6e6;font-weight:600}
 .s-ok{color:#3ecf7b}.s-fail{color:#ff5c5c}.s-run{color:#4a90ff}
 #wrap{position:absolute;top:41px;left:0;right:0;bottom:0;overflow:auto}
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
</style>
<header>
 <b>Workspace Runtime</b>
 <span id="demand">connecting...</span>
 <span class="stat">nodes <span id="c-total">0</span></span>
 <span class="stat s-run">running <span id="c-run">0</span></span>
 <span class="stat s-ok">done <span id="c-ok">0</span></span>
 <span class="stat s-fail">failed <span id="c-fail">0</span></span>
 <span class="stat">cancelled <span id="c-can">0</span></span>
</header>
<div id="wrap"><div id="empty">waiting for the first plan...</div></div>
<script>
const nodes = {};            // id -> {type,label,status,deps,parent}
const order = [];            // insertion order
const wrap = document.getElementById('wrap');
const demand = document.getElementById('demand');
const NW=140, NH=38, COLW=190, ROWH=56, PADX=28, PADY=28;

function setStatus(id, st){ if(nodes[id]) nodes[id].status = st; }

function fold(ev){
  if(ev.kind==='GraphCreated'){ /* graphs are implied by nodes; nothing to draw yet */ }
  else if(ev.kind==='AddNode'){
    if(!nodes[ev.node_id]) order.push(ev.node_id);
    nodes[ev.node_id]={type:ev.node_type,label:ev.label,status:'PENDING',
                       deps:ev.deps||[],parent:ev.parent};
  }
  else if(ev.kind==='UpdateNode'||ev.kind==='NodeComplete'||ev.kind==='NodeFailed'||ev.kind==='NodeCancelled'){
    setStatus(ev.node_id, ev.status);
  }
  else if(ev.kind==='NeedPlanner'){ demand.textContent = 'NEED_PLANNER: '+ev.reason; }
}

function depthOf(){                       // longest path over deps -> column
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
    boxes+='<g class="node '+(n.status||'PENDING')+'" transform="translate('+p.x+','+p.y+')">'
         + '<rect width="'+NW+'" height="'+NH+'"/>'
         + '<text class="t" x="8" y="15">'+esc(n.type)+'</text>'
         + '<text class="l" x="8" y="29">'+esc(short)+'</text></g>';
  });
  wrap.innerHTML='<svg width="'+W+'" height="'+H+'">'+edges+boxes+'</svg>';
}
function esc(s){ return (s==null?'':s.toString()).replace(/[&<>]/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;'}[c])); }

let dirty=false;
function schedule(){ if(dirty) return; dirty=true; requestAnimationFrame(()=>{dirty=false; render();}); }
const es = new EventSource('/events');
es.onopen = ()=>{ demand.textContent='live'; };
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

def make_app(hub: DashboardHub) -> Starlette:
    async def events(request):
        return StreamingResponse(event_stream(hub), media_type="text/event-stream")
    async def index(request):
        return HTMLResponse(INDEX_HTML)
    return Starlette(routes=[Route("/", index), Route("/events", events)])
