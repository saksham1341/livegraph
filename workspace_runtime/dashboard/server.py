from __future__ import annotations
import json
from starlette.applications import Starlette
from starlette.responses import StreamingResponse, HTMLResponse
from starlette.routing import Route
from workspace_runtime.dashboard.hub import DashboardHub

INDEX_HTML = """<!doctype html>
<meta charset="utf-8"><title>Workspace Runtime — live</title>
<style>
 body{margin:0;font:13px system-ui,sans-serif;background:#0f1117;color:#e6e6e6}
 header{padding:10px 14px;background:#171a23;border-bottom:1px solid #2a2f3a}
 #demand{color:#7aa2ff}
 #board{display:flex;flex-wrap:wrap;gap:14px;padding:14px}
 .graph{border:1px solid #2a2f3a;border-radius:8px;padding:8px 10px;min-width:150px;background:#141721}
 .graph h4{margin:0 0 6px;font-size:11px;color:#8b93a7;font-weight:600}
 .node{display:flex;align-items:center;gap:6px;margin:3px 0;padding:3px 7px;border-radius:6px;background:#1b1f2b}
 .dot{width:9px;height:9px;border-radius:50%;flex:0 0 auto}
 .PENDING .dot{background:#5b6270}.RUNNING .dot{background:#4a90ff;animation:p 1s infinite}
 .COMPLETE .dot{background:#3ecf7b}.FAILED .dot{background:#ff5c5c}
 .CANCELLED .dot{background:#5b6270}.CANCELLED .lbl{text-decoration:line-through;color:#7a808e}
 .FAILED .lbl{color:#ff9a9a}
 @keyframes p{50%{opacity:.35}}
 .type{color:#6b7280;font-size:11px}
</style>
<header>Workspace Runtime — <span id="demand">connecting…</span></header>
<div id="board"></div>
<script>
const graphs = {};
const board = document.getElementById('board');
const demand = document.getElementById('demand');
function render(){
  board.innerHTML = '';
  for(const gid of Object.keys(graphs)){
    const g = graphs[gid];
    const box = document.createElement('div'); box.className='graph';
    const h = document.createElement('h4'); h.textContent = gid+'  (owner '+g.owner+')'; box.appendChild(h);
    for(const nid of Object.keys(g.nodes)){
      const n = g.nodes[nid];
      const row = document.createElement('div'); row.className='node '+(n.status||'PENDING');
      const d = document.createElement('span'); d.className='dot'; row.appendChild(d);
      const lbl = document.createElement('span'); lbl.className='lbl'; lbl.textContent = (n.label||nid); row.appendChild(lbl);
      const ty = document.createElement('span'); ty.className='type'; ty.textContent = n.type; row.appendChild(ty);
      box.appendChild(row);
    }
    board.appendChild(box);
  }
}
function fold(ev){
  if(ev.kind==='GraphCreated'){ graphs[ev.graph_id] = {owner:ev.owner, nodes:{}}; }
  else if(ev.kind==='AddNode'){ (graphs[ev.graph_id]=graphs[ev.graph_id]||{owner:'?',nodes:{}}).nodes[ev.node_id]={type:ev.node_type,label:ev.label,status:'PENDING',deps:ev.deps}; }
  else if(ev.kind==='UpdateNode'||ev.kind==='NodeComplete'||ev.kind==='NodeFailed'||ev.kind==='NodeCancelled'){
    for(const gid in graphs){ const nd=graphs[gid].nodes[ev.node_id]; if(nd){ nd.status=ev.status; } }
  }
  else if(ev.kind==='NeedPlanner'){ demand.textContent = 'NEED_PLANNER '+ev.reason; }
  else if(ev.kind==='GraphComplete'){ /* could badge the graph as done */ }
}
const es = new EventSource('/events');
es.onopen = ()=>{ demand.textContent='live'; };
es.onmessage = (m)=>{ fold(JSON.parse(m.data)); render(); };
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
