/* Student B local graph explorer. All graph facts are read from the adjacent verified exports. */
(() => {
  'use strict';
  const DATA='../data/';
  const SOURCES={
    behavioral:{subset:'behavioral_graph_visualization_subset.json',full:'behavioral_graph_full.json.gz',group:'behavioral',title:'Behavioral · directed'},
    reciprocal:{subset:'reciprocal_behavioral_graph_visualization_subset.json',full:'reciprocal_behavioral_graph_full.json.gz',group:'reciprocal_behavioral',title:'Behavioral · reciprocal'},
    metadata:{subset:'metadata_graph_visualization_subset.json',full:'metadata_graph_full.json.gz',group:'metadata',title:'Metadata relationships'}
  };
  const $=id=>document.getElementById(id), canvas=$('graph'),ctx=canvas.getContext('2d');
  const state={type:'behavioral',data:null,allData:new Map(),adjData:new Map(),loadingData:new Map(),allAdj:null,analytics:null,communities:null,centrality:null,nodes:[],edges:[],weightedEdgesSource:null,weightedEdges:[],byId:new Map(),selected:null,hovered:null,focusIds:new Set(),communityIds:new Set(),labelIds:new Set(),maxPageRank:0,maxDegree:0,community:null,communityView:null,queryResults:[],communityMembers:[],recommendationExamples:[],recommendationNames:new Map(),recommendationAlpha:null,radius:1,mode:'subset',camera:{x:0,y:0,scale:1},drag:null,simulationFrame:0,simulationToken:0,cameraFrame:0,cameraToken:0,focusFrame:0,focusAmount:0,revealFrame:0,revealStart:0,graphToken:0,overviewKey:'',toastTimer:0};
  const palette=['#5078A8','#A13D50','#796582','#8995A6'];
  const metadataColors={game:'#5078A8',genre:'#A13D50',publisher:'#796582'};
  const caption={behavioral:'Directed shared-audience graph · saved community colors are categorical, with no sentiment meaning.',reciprocal:'Reciprocal graph · synthesized reverse edges are dashed and subdued; community hues are categorical.',metadata:'Saved game, genre and publisher nodes connected by has_genre and published_by relationships.'};
  const key=id=>String(id);
  function safeText(v){return v===null||v===undefined?'—':String(v)}
  function motionEnabled(){return $('animate').checked}
  function stopMotion(){for(const k of ['simulationFrame','cameraFrame','focusFrame','revealFrame'])if(state[k])cancelAnimationFrame(state[k]);state.simulationFrame=state.cameraFrame=state.focusFrame=state.revealFrame=0;state.simulationToken++;state.cameraToken++}
  function smooth(t){return t<.5?4*t*t*t:1-Math.pow(-2*t+2,3)/2}
  function transitionCamera(target,duration=220){const from={...state.camera},to={...target};if(!motionEnabled()){state.camera=to;draw();return}const token=++state.cameraToken,start=performance.now();if(state.cameraFrame)cancelAnimationFrame(state.cameraFrame);const tick=now=>{if(token!==state.cameraToken)return;const t=Math.min(1,(now-start)/duration),q=smooth(t);state.camera={x:from.x+(to.x-from.x)*q,y:from.y+(to.y-from.y)*q,scale:from.scale+(to.scale-from.scale)*q};draw();if(t<1)state.cameraFrame=requestAnimationFrame(tick);else state.cameraFrame=0};state.cameraFrame=requestAnimationFrame(tick)}
  function animateFocus(target){if(!motionEnabled()){state.focusAmount=target;draw();return}if(state.focusFrame)cancelAnimationFrame(state.focusFrame);const from=state.focusAmount,start=performance.now(),duration=150;const tick=now=>{const t=Math.min(1,(now-start)/duration);state.focusAmount=from+(target-from)*smooth(t);draw();if(t<1)state.focusFrame=requestAnimationFrame(tick);else state.focusFrame=0};state.focusFrame=requestAnimationFrame(tick)}
  function revealValue(seed,now){if(!motionEnabled())return 1;const age=Math.max(0,now-state.revealStart-(seed%280));return Math.min(1,age/420)}
  function beginReveal(){if(state.revealFrame)cancelAnimationFrame(state.revealFrame);if(!motionEnabled()){state.revealStart=0;draw();return}state.revealStart=performance.now();const end=state.revealStart+720;const tick=now=>{draw();if(now<end)state.revealFrame=requestAnimationFrame(tick);else state.revealFrame=0};state.revealFrame=requestAnimationFrame(tick)}
  function setStatus(s){$('status').innerHTML='<span class="pulse"></span>'+s}
  function toast(s){const el=$('toast');el.textContent=s;el.classList.add('visible');clearTimeout(state.toastTimer);state.toastTimer=setTimeout(()=>el.classList.remove('visible'),2800)}
  async function readJSON(path){const r=await fetch(DATA+path);if(!r.ok)throw new Error(`Could not read ${path} (${r.status})`);return r.json()}
  async function readGzip(path){const r=await fetch(DATA+path);if(!r.ok)throw new Error(`Could not read ${path} (${r.status})`);if(!('DecompressionStream'in window))throw new Error('This browser does not support local gzip decompression. Use a current Chrome or Edge browser.');const stream=r.body.pipeThrough(new DecompressionStream('gzip'));return JSON.parse(await new Response(stream).text())}
  function mergeAnalytics(data,type){const group=SOURCES[type].group,comm=state.communities?.[group]?.vertex_communities||[],cent=state.centrality?.[group]?.vertices||[],cm=new Map(comm.map(x=>[key(x.id),x])),pm=new Map(cent.map(x=>[key(x.id),x]));for(const v of data.vertices){const c=cm.get(key(v.id)),p=pm.get(key(v.id));if(v.community_label==null&&c)v.community_label=c.label;if(v.pagerank==null&&p?.pagerank)v.pagerank=p.pagerank.pagerank;v._centrality=p||null;}return data}
  function stableHash(value){let h=2166136261;for(const c of String(value)){h^=c.charCodeAt(0);h=Math.imul(h,16777619)}return h>>>0}
  function seedPosition(node){const h=stableHash(node.id),angle=(h/4294967296)*Math.PI*2,radius=20+((h>>>8)%97)*1.12;return{x:Math.cos(angle)*radius,y:Math.sin(angle)*radius}}
  function normalizeData(data,type){mergeAnalytics(data,type);data.vertices=data.vertices.map(v=>{const p=seedPosition(v);return{...v,_x:p.x,_y:p.y,_vx:0,_vy:0}});return data}
  function centerGraph(){if(!state.nodes.length)return;let x=0,y=0;for(const n of state.nodes){x+=n._x;y+=n._y}x/=state.nodes.length;y/=state.nodes.length;for(const n of state.nodes){n._x-=x;n._y-=y}fitGraph()}
  function resize(){const r=canvas.getBoundingClientRect(),dpr=Math.min(window.devicePixelRatio||1,2);canvas.width=Math.max(1,Math.floor(r.width*dpr));canvas.height=Math.max(1,Math.floor(r.height*dpr));ctx.setTransform(dpr,0,0,dpr,0,0);draw()}
  function fitGraph(){if(!state.nodes.length)return;const w=canvas.clientWidth,h=canvas.clientHeight,pad=70;let minX=Infinity,maxX=-Infinity,minY=Infinity,maxY=-Infinity;for(const n of state.nodes){minX=Math.min(minX,n._x);maxX=Math.max(maxX,n._x);minY=Math.min(minY,n._y);maxY=Math.max(maxY,n._y)}const sx=(w-2*pad)/Math.max(1,maxX-minX),sy=(h-2*pad)/Math.max(1,maxY-minY),scale=Math.max(.12,Math.min(2.8,Math.min(sx,sy)));transitionCamera({scale,x:w/2-(minX+maxX)/2*scale,y:h/2-(minY+maxY)/2*scale})}
  function centerOnNode(node){if(!node)return;const s=Math.max(.65,Math.min(1.7,state.camera.scale));transitionCamera({x:canvas.clientWidth/2-node._x*s,y:canvas.clientHeight/2-node._y*s,scale:s},240)}
  function updateNodeScales(){const degree=new Map(state.nodes.map(n=>[key(n.id),0]));for(const e of state.edges){degree.set(key(e.src),(degree.get(key(e.src))||0)+1);degree.set(key(e.dst),(degree.get(key(e.dst))||0)+1)}state.maxPageRank=Math.max(0,...state.nodes.map(n=>Number(n.pagerank)||0));state.maxDegree=0;for(const n of state.nodes){const c=n._centrality,hasSavedDegree=!!(c?.in_degree||c?.out_degree);n._visualDegree=hasSavedDegree?(Number(c?.in_degree?.inDegree)||0)+(Number(c?.out_degree?.outDegree)||0):(state.allAdj?.get(key(n.id))?.length||degree.get(key(n.id))||0);state.maxDegree=Math.max(state.maxDegree,n._visualDegree)}}
  function nodeRadius(n){const mode=$('node-size').value;if(mode==='uniform')return 3.1;if(mode==='pagerank'){const ratio=state.maxPageRank?Math.max(0,Number(n.pagerank)||0)/state.maxPageRank:0;return 2.5+3.5*Math.sqrt(ratio)}const ratio=state.maxDegree?Math.max(0,n._visualDegree||0)/state.maxDegree:0;return 2.5+3.5*Math.sqrt(ratio)}
  function nodeColor(n){if(state.type==='metadata')return metadataColors[n.vertex_type]||palette[3];if(n.community_label===null||n.community_label===undefined)return palette[3];const label=Number(n.community_label);return palette[(Number.isFinite(label)?Math.abs(Math.trunc(label)):stableHash(n.community_label))%palette.length]}
  function communityColor(label){const n=Number(label);return palette[(Number.isFinite(n)?Math.abs(Math.trunc(n)):stableHash(label))%palette.length]}
  function updateLabels(){const ranked=state.nodes.slice().sort((a,b)=>(Number(b.pagerank)||0)-(Number(a.pagerank)||0)||key(a.id).localeCompare(key(b.id)));const limit=Math.min(ranked.length,Math.max(12,Math.ceil(Math.sqrt(ranked.length)*1.6)));state.labelIds=new Set(ranked.slice(0,limit).map(n=>key(n.id)))}
  function updateFocus(node){state.focusIds=new Set();if(!node)return;state.focusIds.add(key(node.id));const links=state.allAdj?.get(key(node.id));if(links)for(const link of links)state.focusIds.add(link.node);else for(const e of state.edges){if(key(e.src)===key(node.id))state.focusIds.add(key(e.dst));if(key(e.dst)===key(node.id))state.focusIds.add(key(e.src))}}
  function edgeScore(e){const n=Number(e.weight);return Number.isFinite(n)?n:1}
  function activeEdges(){const es=state.edges;if(!$('show-edges').checked)return[];const pct=+$('density').value;if(pct>=100||es.length<=1)return es;if(state.type==='metadata')return es.slice(0,Math.max(1,Math.ceil(es.length*pct/100)));if(state.weightedEdgesSource!==es){state.weightedEdgesSource=es;state.weightedEdges=es.slice().sort((a,b)=>edgeScore(b)-edgeScore(a))}return state.weightedEdges.slice(0,Math.max(1,Math.ceil(es.length*pct/100)))}
  function draw(){
    const w=canvas.clientWidth,h=canvas.clientHeight;if(!w||!h)return;
    ctx.clearRect(0,0,w,h);const cam=state.camera,by=state.byId,edges=activeEdges(),now=performance.now(),focusMix=state.focusAmount;
    const focus=state.selected?state.focusIds:(state.hovered?state.focusIds:null);
    ctx.save();ctx.translate(cam.x,cam.y);ctx.scale(cam.scale,cam.scale);
    for(const e of edges){
      const a=by.get(key(e.src)),b=by.get(key(e.dst));if(!a||!b)continue;
      const inFocus=focus&&(focus.has(key(a.id))||focus.has(key(b.id))),inCommunity=state.communityIds.has(key(a.id))&&state.communityIds.has(key(b.id));
      const baseWeight=state.type==='metadata'?.22:.075+.2*Math.max(0,Math.min(1,Number(e.weight)||0));
      const edgeAlpha=e.is_reverse_synthesized?baseWeight*.52:baseWeight,highlight=inFocus?(state.selected?.82:.66):.035;
      const edgeReveal=revealValue(stableHash(key(e.src)+'>'+key(e.dst)),now);
      const communityAlpha=state.community?(inCommunity?.68:.025):edgeAlpha;
      ctx.globalAlpha=(state.selected||state.hovered?edgeAlpha*(1-focusMix)+highlight*focusMix:state.community?edgeAlpha*(1-focusMix)+communityAlpha*focusMix:edgeAlpha)*edgeReveal;
      ctx.strokeStyle=state.type==='metadata'?(e.relationship==='has_genre'?'#5078A8':'#796582'):(e.is_reverse_synthesized?'#796582':'#8995A6');
      ctx.lineWidth=(inFocus?1.25:.82)*(e.is_reverse_synthesized?.72:1)/Math.max(.5,cam.scale);
      ctx.setLineDash(e.is_reverse_synthesized?[5/Math.max(cam.scale,.1),4/Math.max(cam.scale,.1)]:[]);
      ctx.beginPath();ctx.moveTo(a._x,a._y);ctx.lineTo(b._x,b._y);ctx.stroke();ctx.setLineDash([]);
      if(state.type!=='metadata'&&edges.length<18000&&cam.scale>.48){
        const dx=b._x-a._x,dy=b._y-a._y,d=Math.hypot(dx,dy)||1,t=.46;
        const x=a._x+dx*t,y=a._y+dy*t,angle=Math.atan2(dy,dx),size=3.2/cam.scale;
        ctx.globalAlpha*=.72;ctx.fillStyle=ctx.strokeStyle;ctx.beginPath();
        ctx.moveTo(x+size*Math.cos(angle),y+size*Math.sin(angle));
        ctx.lineTo(x+size*.8*Math.cos(angle+2.45),y+size*.8*Math.sin(angle+2.45));
        ctx.lineTo(x+size*.8*Math.cos(angle-2.45),y+size*.8*Math.sin(angle-2.45));ctx.fill();
      }
    }
    ctx.globalAlpha=1;
    for(const n of state.nodes){
      const id=key(n.id),selected=state.selected&&id===key(state.selected.id),hovered=state.hovered&&id===key(state.hovered.id),near=focus?.has(id),inCommunity=state.communityIds.has(id),reveal=revealValue(stableHash(id),now),r=nodeRadius(n)*(1+(selected ? .16 : hovered ? .075 : 0)*focusMix);
      const normal=.94,dim=.19,communityAlpha=inCommunity?1:.2,alpha=(state.selected||state.hovered?((selected||near?1:dim)*focusMix+normal*(1-focusMix)):state.community?communityAlpha*focusMix+normal*(1-focusMix):normal)*reveal;
      if((selected||hovered)&&reveal>.05){ctx.shadowColor=selected?'#E7EAF0':'#AAB2BF';ctx.shadowBlur=(selected?10:6)*focusMix/cam.scale;ctx.beginPath();ctx.arc(n._x,n._y,r+(selected?2.8:1.8)*focusMix/cam.scale,0,Math.PI*2);ctx.fillStyle=selected?'#E7EAF044':'#8995A644';ctx.fill();ctx.shadowBlur=0}
      ctx.beginPath();if(state.type==='metadata'&&n.vertex_type==='genre'){ctx.moveTo(n._x,n._y-r);ctx.lineTo(n._x+r,n._y);ctx.lineTo(n._x,n._y+r);ctx.lineTo(n._x-r,n._y);ctx.closePath()}else if(state.type==='metadata'&&n.vertex_type==='publisher'){ctx.rect(n._x-r*.82,n._y-r*.82,r*1.64,r*1.64)}else ctx.arc(n._x,n._y,r,0,Math.PI*2);
      ctx.globalAlpha=alpha;ctx.fillStyle=nodeColor(n);ctx.fill();ctx.globalAlpha=1;
      ctx.strokeStyle=selected?'#E7EAF0':hovered?'#AAB2BF':'#202735';ctx.lineWidth=(selected?1.45:hovered?1.05:.7)/cam.scale;ctx.stroke();
      const labelEnabled=$('show-labels').checked&&(state.nodes.length<=70||state.labelIds.has(id)||selected||hovered);
      if(labelEnabled&&cam.scale>.38&&reveal>.8){const label=n.label||n.vertex_name||n.id;ctx.font=`${10/cam.scale}px Segoe UI,Arial`;ctx.fillStyle='#E7EAF0';ctx.globalAlpha=alpha>.4?.9:.55;ctx.fillText(label.length>31?label.slice(0,28)+'…':label,n._x+r+3/cam.scale,n._y+3/cam.scale);ctx.globalAlpha=1}
    }
    ctx.restore();$('visible-count').textContent=`${state.nodes.length.toLocaleString()} nodes`;$('edge-count').textContent=`${edges.length.toLocaleString()} edges`;updateGraphOverview(edges);
  }
  function applyLayout(){const layout=$('layout').value,N=state.nodes.length;if(!N)return;state.simulationToken++;if(state.simulationFrame)cancelAnimationFrame(state.simulationFrame);state.simulationFrame=0;if(layout==='force'){for(const n of state.nodes){const p=seedPosition(n);n._x=p.x;n._y=p.y;n._vx=0;n._vy=0;n._settled=false}updateNodeScales();centerGraph();startSimulation(state.mode==='subset'?150:120);return}const cx=0,cy=0;for(let i=0;i<N;i++){const n=state.nodes[i];if(layout==='grid'){const cols=Math.ceil(Math.sqrt(N));n._x=(i%cols)*42-(cols-1)*21;n._y=Math.floor(i/cols)*42-(Math.ceil(N/cols)-1)*21}else{const r=18+Math.sqrt(N)*7,a=2*Math.PI*i/N;n._x=cx+Math.cos(a)*r;n._y=cy+Math.sin(a)*r}n._vx=n._vy=0;n._settled=true}fitGraph()}
  function startSimulation(steps=140){
    if(!state.nodes.length||state.nodes.length>650)return;
    if(state.nodes.every(n=>n._settled)){fitGraph();return}
    state.simulationToken++;
    const token=state.simulationToken;
    if(state.simulationFrame)cancelAnimationFrame(state.simulationFrame);
    state.simulationFrame=0;updateNodeScales();
    const ns=state.nodes,edges=state.edges,by=state.byId,N=ns.length;
    let iteration=0,calm=0;
    function step(){
      for(const n of ns){n._fx=-n._x*.00075;n._fy=-n._y*.00075}
      for(let i=0;i<N;i++){
        const a=ns[i],ar=nodeRadius(a);
        for(let j=i+1;j<N;j++){
          const b=ns[j];let dx=a._x-b._x,dy=a._y-b._y,d=Math.hypot(dx,dy);
          if(d<.01){const angle=stableHash(key(a.id)+'|'+key(b.id))/4294967296*Math.PI*2;dx=Math.cos(angle)*.01;dy=Math.sin(angle)*.01;d=.01}
          const ux=dx/d,uy=dy/d,minDist=ar+nodeRadius(b)+9;
          let force=Math.min(2.2,155/(d*d+20));
          if(d<minDist)force+=Math.min(2.8,(minDist-d)*.14);
          a._fx+=ux*force;a._fy+=uy*force;b._fx-=ux*force;b._fy-=uy*force;
        }
      }
      for(const e of edges){
        const a=by.get(key(e.src)),b=by.get(key(e.dst));if(!a||!b)continue;
        const dx=b._x-a._x,dy=b._y-a._y,d=Math.hypot(dx,dy)||.01;
        const weight=state.type==='metadata'?0:Math.max(0,Math.min(1,Number(e.weight)||0));
        const target=54+(1-weight)*25,synthetic=e.is_reverse_synthesized?.24:1;
        const spring=(d-target)*(.0022+.0038*weight)*synthetic;
        a._fx+=dx/d*spring;a._fy+=dy/d*spring;b._fx-=dx/d*spring;b._fy-=dy/d*spring;
      }
      for(const n of ns){
        if(state.drag?.node===n)continue;
        n._vx=Math.max(-6,Math.min(6,(n._vx+n._fx)*.76));
        n._vy=Math.max(-6,Math.min(6,(n._vy+n._fy)*.76));
        n._x+=n._vx;n._y+=n._vy;
      }
      iteration++;
      const speed=ns.reduce((sum,n)=>sum+Math.hypot(n._vx,n._vy),0)/N;
      calm=speed<.075?calm+1:0;
    }
    function animateStep(){
      if(token!==state.simulationToken)return;
      step();if(iteration%2===0||iteration>=steps||calm>12)draw();
      if(iteration<steps&&calm<=12)state.simulationFrame=requestAnimationFrame(animateStep);
      else{state.simulationFrame=0;for(const n of ns)n._settled=true;fitGraph()}
    }
    if(motionEnabled())state.simulationFrame=requestAnimationFrame(animateStep);
    else{for(;iteration<Math.min(steps,32)&&calm<=12;)step();for(const n of ns)n._settled=true;fitGraph()}
  }
  function renderGraph(data,mode='subset'){
    state.simulationToken++;if(state.simulationFrame)cancelAnimationFrame(state.simulationFrame);state.simulationFrame=0;
    state.data=data;state.mode=mode;state.nodes=data.vertices;state.edges=data.edges;state.weightedEdgesSource=null;state.overviewKey='';$('graph-select').value=state.type;$('presentation-graph-select').value=state.type;
    state.byId=new Map(state.nodes.map(n=>[key(n.id),n]));state.selected=null;state.hovered=null;state.focusIds.clear();state.communityIds.clear();state.communityMembers=[];state.communityView=null;state.radius=1;state.community=null;
    $('view-title').textContent=SOURCES[state.type].title;
    const fullV=data.full_graph_counts?.vertices,fullE=data.full_graph_counts?.edges,subV=data.subset_counts?.vertices??data.vertices.length,subE=data.subset_counts?.edges??data.edges.length;
    $('view-subtitle').textContent=mode==='subset'?`${subV.toLocaleString()} / ${Number(fullV||subV).toLocaleString()} nodes · ${subE.toLocaleString()} / ${Number(fullE||subE).toLocaleString()} edges · filtered visualization subset`:`${data.vertices.length.toLocaleString()} nodes in ${mode} · ${data.edges.length.toLocaleString()} induced edges`;
    $('graph-caption').textContent=caption[state.type];$('density-label').textContent=$('density').value+'%';
    updateNodeScales();updateLabels();populateCommunities();populateLegend();
    $('detail-content').innerHTML='<div class="empty-state"><span>◉</span><strong>Select a node</strong><small>Attributes, graph connections, and neighborhood controls will appear here.</small></div>';
    centerGraph();beginReveal();if($('layout').value==='force')startSimulation(mode==='subset'?150:120);else applyLayout();setStatus(`${SOURCES[state.type].title} ready`)
  }
  function populateCommunities(){const select=$('community-select');select.innerHTML='<option value="">All communities</option>';const labels=new Map();const group=SOURCES[state.type].group;const members=state.communities?.[group]?.vertex_communities||[];if(members.length){for(const n of members)labels.set(String(n.label),(labels.get(String(n.label))||0)+1)}else for(const n of state.nodes)if(n.community_label!=null)labels.set(String(n.community_label),(labels.get(String(n.community_label))||0)+1);const ordered=[...labels].sort((a,b)=>(+a[0])- (+b[0]));for(const [id,count] of ordered){const o=document.createElement('option');o.value=id;o.textContent=`Community ${id} · ${count.toLocaleString()}`;select.appendChild(o)}const total=state.communities?.[group]?.community_summary?.num_communities??labels.size;$('community-note').textContent=`${total} saved numeric labels; counts from full membership export.`;$('community-explorer').hidden=true;$('community-member-select').innerHTML='<option value="">Choose a saved member…</option>';state.communityMembers=[]}
  function updateGraphOverview(edges=activeEdges()){const full=state.data?.full_graph_counts||{},group=SOURCES[state.type].group,summary=state.communities?.[group]?.community_summary,communityCount=summary?.num_communities??'—',scope=state.mode==='neighborhood'?`Expanded ${state.radius}-hop neighborhood`:state.mode==='community'?'Selected community with context':'150-node visualization subset';const scopeText=state.community?`${scope} · community ${state.community} highlighted`:scope;const parts=[state.type,full.vertices??'—',full.edges??'—',state.nodes.length,edges.length,communityCount,scopeText].join('|');if(parts===state.overviewKey)return;state.overviewKey=parts;const item=(label,value,visible=false)=>`<div class="overview-item${visible?' visible':''}"><span>${label}</span><strong>${typeof value==='number'?value.toLocaleString():escapeHTML(String(value))}</strong></div>`;$('graph-overview').innerHTML=`<div class="overview-title"><strong>Graph overview</strong><span>${escapeHTML(SOURCES[state.type].title)}</span></div><div class="overview-grid">${item('Full vertices',full.vertices??'—')}${item('Full edges',full.edges??'—')}${item('Communities',communityCount)}${item('Visible vertices',state.nodes.length,true)}${item('Visible edges',edges.length,true)}${item('View scope',state.mode==='neighborhood'?`${state.radius}-hop`:state.mode==='community'?'Community':'Subset',true)}</div><div class="overview-scope">Counts are source graph totals vs the current rendered view. · ${escapeHTML(scopeText)}</div>`;if(state.community)$('community-summary').innerHTML=`<span class="community-color" style="background:${communityColor(state.community)}"></span>Community <strong>${escapeHTML(state.community)}</strong> · <strong>${state.nodes.filter(n=>state.communityIds.has(key(n.id))).length.toLocaleString()}</strong> visible of <strong>${state.communityMembers.length.toLocaleString()}</strong> known members.`}

  function populateLegend(){const rows=state.type==='metadata'?[['#5078A8','Game vertex · circle'],['#A13D50','Genre vertex · diamond'],['#796582','Publisher vertex · square'],['#5078A8','has_genre relationship'],['#796582','published_by relationship']]:[['#5078A8','Community category · blue'],['#A13D50','Community category · burgundy'],['#796582','Community category · plum'],['#8995A6','Community category · slate'],['#8995A6','Observed edge'],...(state.type==='reciprocal'?[['#796582','Synthesized reverse · dashed']]:[])];const items=rows.map(([c,l],i)=>`<div class="legend-row">${(state.type==='metadata'?i>=3:i>=4)?`<i class="legend-line ${state.type==='reciprocal'&&i===5?'dashed':''}" style="border-color:${c}"></i>`:`<i class="legend-dot" style="background:${c}"></i>`}<span>${l}</span></div>`).join('');const note=state.type==='metadata'?'Saved vertex types and relationship labels.':'Saved community IDs map to stable palette colors; hues do not encode positive or negative sentiment.';const html=items+`<small class="muted">${note}</small>`;$('legend').innerHTML=html;$('presentation-legend').innerHTML='<div class="section-label">LEGEND</div><div class="legend">'+html+'</div>'}
  async function switchGraph(){const requested=$('graph-select').value,token=++state.graphToken,prior=state.type;if(motionEnabled())canvas.classList.add('switching');setStatus('Loading '+SOURCES[requested].title+'…');$('search-results').innerHTML='';try{let data=state.allData.get(requested);if(!data){data=await readJSON(SOURCES[requested].subset);state.allData.set(requested,data)}if(token!==state.graphToken)return;state.type=requested;state.allAdj=state.adjData.get(state.type)||null;renderGraph(normalizeData(structuredClone(data),state.type),'subset');requestAnimationFrame(()=>canvas.classList.remove('switching'))}catch(e){if(token!==state.graphToken)return;console.error(e);$('graph-select').value=prior;state.type=prior;setStatus('Data load failed');canvas.classList.remove('switching');toast(e.message)}}
  async function loadAnalytics(){try{const [c,p]=await Promise.all([readGzip('community_information.json.gz'),readGzip('centrality_information.json.gz')]);state.communities=c;state.centrality=p;if(state.data){const updated=normalizeData(structuredClone(state.allData.get(state.type)),state.type);if(state.mode==='subset')renderGraph(updated,'subset')}}catch(e){console.error(e);toast('Community/centrality details unavailable: '+e.message)}}
  async function loadFull(){const loadingType=state.type,cached=state.allData.get('full:'+loadingType);if(cached){state.allAdj=state.adjData.get(loadingType)||null;return cached}let job=state.loadingData.get(loadingType);if(!job){setStatus('Loading complete '+SOURCES[loadingType].title+'…');job=(async()=>{const d=await readGzip(SOURCES[loadingType].full);const result=normalizeData(d,loadingType);state.allData.set('full:'+loadingType,result);const adj=new Map(result.vertices.map(v=>[key(v.id),[]]));for(const e of result.edges){adj.get(key(e.src))?.push({node:key(e.dst),edge:e,out:true});adj.get(key(e.dst))?.push({node:key(e.src),edge:e,out:false})}state.adjData.set(loadingType,adj);return result})();state.loadingData.set(loadingType,job)}try{const result=await job;if(state.type===loadingType)state.allAdj=state.adjData.get(loadingType)||null;return result}finally{if(state.loadingData.get(loadingType)===job)state.loadingData.delete(loadingType);setStatus(SOURCES[state.type].title+' ready')}}
  function fullForCurrent(){return state.allData.get('full:'+state.type)}
  function labelOf(n){return n.label||n.vertex_name||n.name||n.id}
  function showSearchSuggestions(){
    const q=$('search').value.trim().toLocaleLowerCase(),box=$('search-results');if(q.length<2){box.innerHTML='';return}
    const source=state.allData.get(state.type),nodes=source?.vertices||[],hits=nodes.filter(n=>labelOf(n).toLocaleLowerCase().includes(q)||String(n.app_id??'').includes(q)||key(n.id).toLocaleLowerCase().includes(q)).slice(0,6);
    if(!hits.length){box.innerHTML='<small class="muted">No suggestions in the current overview. Press Enter to search the full graph.</small>';return}
    box.innerHTML='<div class="search-result-heading">Suggestions from the saved overview</div>'+hits.map((n,i)=>`<button class="search-result" data-suggestion="${i}">${escapeHTML(labelOf(n))}<small>${n.app_id==null?escapeHTML(n.vertex_type||''): 'AppID '+escapeHTML(n.app_id)}</small></button>`).join('');
    box.querySelectorAll('[data-suggestion]').forEach(el=>el.addEventListener('click',()=>selectNode(hits[+el.dataset.suggestion])));
  }
  async function search(){const q=$('search').value.trim().toLocaleLowerCase();if(!q){$('search-results').innerHTML='';return}const requestedType=state.type;try{const full=await loadFull();if(state.type!==requestedType)return;const hits=full.vertices.filter(n=>labelOf(n).toLocaleLowerCase().includes(q)||String(n.app_id??'').includes(q)||key(n.id).toLocaleLowerCase().includes(q)).slice(0,20);state.queryResults=hits;const box=$('search-results');box.innerHTML=hits.length?`<div class="search-result-heading">${hits.length} match${hits.length===1?'':'es'} in the full graph</div>`+hits.map((n,i)=>`<button class="search-result" data-hit="${i}">${escapeHTML(labelOf(n))}<small>${n.app_id==null?escapeHTML(n.vertex_type||''):'AppID '+escapeHTML(n.app_id)}</small></button>`).join(''):'<div class="search-empty">No saved game or metadata node matches this name or AppID.</div>';box.querySelectorAll('[data-hit]').forEach(el=>el.addEventListener('click',()=>selectNode(hits[+el.dataset.hit])));if(hits.length===1)selectNode(hits[0]);else if(hits.length>1)toast(`${hits.length} saved matches; choose one to inspect`)}catch(e){toast(e.message)}}
  function escapeHTML(s){return String(s).replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]))}
  async function selectNode(node){let full=fullForCurrent();if(!full)full=await loadFull();const actual=full.vertices.find(n=>key(n.id)===key(node.id))||node;state.selected=actual;state.hovered=null;state.radius=1;showNeighborhood(actual,1);renderDetails(actual);animateFocus(1);centerOnNode(state.byId.get(key(actual.id))||actual);hideTooltip()}
  function getNeighborhood(root,radius){const adj=state.allAdj,ids=new Set([key(root.id)]),front=new Set(ids);for(let r=0;r<radius;r++){const next=new Set();for(const id of front)for(const x of (adj.get(id)||[]))if(!ids.has(x.node)){ids.add(x.node);next.add(x.node)}front.clear?.();for(const x of next)front.add(x)}return ids}
  function showNeighborhood(root,radius){const full=fullForCurrent();if(!full)return;const ids=getNeighborhood(root,radius),cap=600;let use=[...ids];if(use.length>cap){const rest=use.filter(id=>id!==key(root.id)).slice(0,cap-1);use=[key(root.id),...rest];toast(`Neighborhood has ${ids.size.toLocaleString()} nodes; showing ${cap} deterministically capped nodes.`)}const set=new Set(use),vertices=use.map(id=>full.vertices.find(v=>key(v.id)===id)).filter(Boolean);const edges=full.edges.filter(e=>set.has(key(e.src))&&set.has(key(e.dst)));state.nodes=vertices;state.edges=edges;state.weightedEdgesSource=null;state.byId=new Map(vertices.map(n=>[key(n.id),n]));state.mode='neighborhood';state.radius=radius;state.selected=root;state.hovered=null;updateNodeScales();updateLabels();updateFocus(root);$('view-title').textContent=`${SOURCES[state.type].title} · ${radius}-hop neighborhood`;$('view-subtitle').textContent=`Full-graph ${radius}-hop neighborhood · ${ids.size.toLocaleString()} nodes · ${edges.length.toLocaleString()} induced edges${ids.size>cap?' · 600-node display cap':''}`;fitGraph();if($('layout').value==='force')startSimulation(vertices.length>250?100:130);else applyLayout()}
  function formatNumber(v){if(v==null||!Number.isFinite(Number(v)))return'—';const n=Number(v);return n>=1000?n.toLocaleString():n.toLocaleString(undefined,{maximumFractionDigits:4})}
  function clearSelection(){state.selected=null;state.focusIds.clear();state.hovered=null;hideTooltip();if(state.mode==='neighborhood'&&state.data){if(state.community&&state.communityView){state.nodes=state.communityView.nodes;state.edges=state.communityView.edges;state.byId=new Map(state.nodes.map(n=>[key(n.id),n]));state.mode='community';$('view-title').textContent=`${SOURCES[state.type].title} · Community ${state.community}`;$('view-subtitle').textContent=`Community ${state.community} · ${state.nodes.filter(n=>state.communityIds.has(key(n.id))).length.toLocaleString()} visible / ${state.communityMembers.length.toLocaleString()} saved members`}else{state.nodes=state.data.vertices;state.edges=state.data.edges;state.byId=new Map(state.nodes.map(n=>[key(n.id),n]));state.mode='subset';state.radius=1;updateNodeScales();updateLabels();const v=state.data.full_graph_counts?.vertices,e=state.data.full_graph_counts?.edges,sv=state.data.subset_counts?.vertices??state.nodes.length,se=state.data.subset_counts?.edges??state.edges.length;$('view-title').textContent=SOURCES[state.type].title;$('view-subtitle').textContent=`${sv.toLocaleString()} / ${Number(v||sv).toLocaleString()} nodes · ${se.toLocaleString()} / ${Number(e||se).toLocaleString()} edges · filtered visualization subset`}}$('detail-content').innerHTML='<div class="empty-state"><span>◉</span><strong>Select a node</strong><small>Attributes, graph connections, and neighborhood controls will appear here.</small></div>';state.overviewKey='';animateFocus(state.community?1:0);fitGraph();draw()}

  function renderDetails(n){
    const id=key(n.id),adj=state.allAdj?.get(id)||[],out=adj.filter(x=>x.out),ins=adj.filter(x=>!x.out),incident=adj.slice(0,16),central=n._centrality||null,adjKnown=state.allAdj?.has(id)??false;
    const inDegree=central?.in_degree?.inDegree??(adjKnown?ins.length:null),outDegree=central?.out_degree?.outDegree??(adjKnown?out.length:null);
    const weightedIn=central?.weighted_in_degree?.weighted_in_degree??null,weightedOut=central?.weighted_out_degree?.weighted_out_degree??null;
    const metric=(label,value)=>`<div class="inspector-metric"><strong>${escapeHTML(formatNumber(value))}</strong><span>${label}</span></div>`;
    const full=state.allData.get('full:'+state.type),neighbors=incident.map(entry=>{const nid=entry.node,x=full?.vertices.find(v=>key(v.id)===nid),edge=entry.edge,rel=state.type==='metadata'?safeText(edge?.relationship):(entry.out?'out':'in')+(edge?.weight!=null?' · weight '+formatNumber(edge.weight):'')+(edge?.is_reverse_synthesized?' · synthesized reverse':'');return`<div class="neighbor-row" data-neighbor="${escapeHTML(nid)}"><span class="neighbor-name">${escapeHTML(x?labelOf(x):nid)}</span><small>${escapeHTML(rel)}</small></div>`}).join('');
    const community=n.community_label==null?'—':String(n.community_label),type=n.vertex_type??null,app=n.app_id??null;
    $('detail-content').innerHTML=`<div class="identity-block"><div class="node-title">${escapeHTML(labelOf(n))}</div><div class="identity-meta"><span class="node-id">${escapeHTML(id)}</span>${app==null?'':`<span class="node-type">AppID ${escapeHTML(app)}</span>`}${type==null?'':`<span class="node-type">${escapeHTML(type)}</span>`}</div></div><section class="inspector-section"><div class="subhead">GRAPH IMPORTANCE</div><div class="inspector-metrics">${metric('PageRank',n.pagerank)}${metric('In-degree',inDegree)}${metric('Out-degree',outDegree)}${metric('Weighted degree',weightedIn==null||weightedOut==null?null:Number(weightedIn)+Number(weightedOut))}${metric('Weighted in-degree',weightedIn)}${metric('Weighted out-degree',weightedOut)}</div></section><section class="inspector-section"><div class="subhead">COMMUNITY INFORMATION</div><div class="community-summary"><span class="community-color" style="background:${community==='—'?'#8995A6':communityColor(community)}"></span>Saved GraphFrames label <strong>${escapeHTML(community)}</strong>. Numeric labels are identifiers, not semantic categories.</div></section><section class="inspector-section"><div class="subhead">CONNECTIONS · ${adjKnown?adj.length.toLocaleString():'—'}</div><div class="connection-list">${neighbors||'<small class="muted">No incident connections are available for this node.</small>'}</div>${adj.length>incident.length?`<small class="muted">Showing ${incident.length} of ${adj.length.toLocaleString()} saved connections.</small>`:''}<div class="detail-actions"><button id="expand-one" class="secondary">Expand +1 hop</button><button id="return-subset" class="secondary">Return to overview</button></div></section>`;
    $('detail-content').querySelectorAll('[data-neighbor]').forEach(el=>el.addEventListener('click',()=>{const target=state.allData.get('full:'+state.type)?.vertices.find(v=>key(v.id)===el.dataset.neighbor);if(target)selectNode(target)}));
    $('expand-one').addEventListener('click',()=>{showNeighborhood(n,state.radius+1);renderDetails(n)});$('return-subset').addEventListener('click',()=>{const d=state.allData.get(state.type);if(d)renderGraph(normalizeData(structuredClone(d),state.type),'subset')});
  }
  async function applyCommunity(){
    const val=$('community-select').value;
    if(!val){state.community=null;state.communityIds.clear();state.communityMembers=[];state.communityView=null;$('community-explorer').hidden=true;$('community-member-select').innerHTML='<option value="">Choose a saved member…</option>';if(state.data){state.nodes=state.data.vertices;state.edges=state.data.edges;state.byId=new Map(state.nodes.map(n=>[key(n.id),n]));state.mode='subset';state.selected=null;state.focusIds.clear();updateNodeScales();updateLabels()}$('detail-content').innerHTML='<div class="empty-state"><span>◉</span><strong>Select a node</strong><small>Attributes, graph connections, and neighborhood controls will appear here.</small></div>';$('view-title').textContent=SOURCES[state.type].title;$('view-subtitle').textContent='Saved visualization subset';state.overviewKey='';animateFocus(0);fitGraph();draw();return}
    const requestedType=state.type,full=await loadFull();if(state.type!==requestedType||$('community-select').value!==val)return;
    const matches=full.vertices.filter(n=>String(n.community_label)===val).sort((a,b)=>labelOf(a).localeCompare(labelOf(b))||key(a.id).localeCompare(key(b.id))),cap=600,communityNodes=matches.slice(0,cap),memberIds=new Set(communityNodes.map(n=>key(n.id))),context=(state.data?.vertices||[]).filter(n=>!memberIds.has(key(n.id))).slice(0,Math.max(0,cap-communityNodes.length)),nodes=[...communityNodes,...context],ids=new Set(nodes.map(n=>key(n.id))),edges=full.edges.filter(e=>ids.has(key(e.src))&&ids.has(key(e.dst)));
    state.community=val;state.communityMembers=matches;state.communityIds=new Set(matches.map(n=>key(n.id)));state.communityView={nodes,edges};state.nodes=nodes;state.edges=edges;state.byId=new Map(nodes.map(n=>[key(n.id),n]));state.weightedEdgesSource=null;state.mode='community';state.radius=1;state.selected=null;state.hovered=null;state.focusIds.clear();updateNodeScales();updateLabels();
    const select=$('community-member-select');select.innerHTML='<option value="">Choose a saved member…</option>'+matches.map(n=>`<option value="${escapeHTML(key(n.id))}">${escapeHTML(labelOf(n))}${n.app_id==null?'':` · AppID ${escapeHTML(n.app_id)}`}</option>`).join('');
    const visible=nodes.filter(n=>state.communityIds.has(key(n.id))).length,color=communityColor(val);$('community-summary').innerHTML=`<span class="community-color" style="background:${color}"></span>Community <strong>${escapeHTML(val)}</strong> · <strong>${visible.toLocaleString()}</strong> visible of <strong>${matches.length.toLocaleString()}</strong> known members. Label is numeric, with no assigned semantic name.`;$('community-explorer').hidden=false;
    $('view-title').textContent=`${SOURCES[state.type].title} · Community ${val}`;$('view-subtitle').textContent=`Community ${val} · ${visible.toLocaleString()} visible / ${matches.length.toLocaleString()} saved members · induced view capped at ${cap}`;state.overviewKey='';fitGraph();if($('layout').value==='force')startSimulation(nodes.length>250?90:110);else applyLayout();animateFocus(1);toast(`${matches.length.toLocaleString()} actual members in saved community ${val}`)
  }
  function doSearchFromEnter(){search()}
  function getPos(ev){const r=canvas.getBoundingClientRect();return{x:ev.clientX-r.left,y:ev.clientY-r.top}}
  function showTooltip(node,pos){const el=$('graph-tooltip'),title=el.querySelector('strong'),meta=el.querySelector('small');if(!node){hideTooltip();return}title.textContent=labelOf(node);const bits=[];if(node.app_id!=null)bits.push('AppID '+node.app_id);if(node.vertex_type)bits.push(node.vertex_type);if(node.community_label!=null)bits.push('Community '+node.community_label);if(node.pagerank!=null)bits.push('PageRank '+formatNumber(node.pagerank));meta.textContent=bits.join(' · ');el.hidden=false;const wrap=$('explorer').getBoundingClientRect(),x=Math.min(wrap.width-285,Math.max(10,pos.x+14)),y=Math.min(wrap.height-72,Math.max(10,pos.y+14));el.style.left=x+'px';el.style.top=y+'px'}
  function hideTooltip(){$('graph-tooltip').hidden=true}
  function zoomAt(pos,factor){const current=state.camera,targetScale=Math.max(.08,Math.min(5,current.scale*factor)),ratio=targetScale/current.scale;transitionCamera({scale:targetScale,x:pos.x-(pos.x-current.x)*ratio,y:pos.y-(pos.y-current.y)*ratio},150)}
  function nearest(pos){const c=state.camera;let best=null,bd=Infinity;for(const n of state.nodes){const x=c.x+n._x*c.scale,y=c.y+n._y*c.scale,d=Math.hypot(x-pos.x,y-pos.y);if(d<Math.max(9,nodeRadius(n)*c.scale+3)&&d<bd){best=n;bd=d}}return best}
  canvas.addEventListener('pointerdown',ev=>{
    canvas.setPointerCapture(ev.pointerId);const p=getPos(ev),n=nearest(p);
    state.drag=n?{node:n,start:p,offsetX:(p.x-state.camera.x)/state.camera.scale-n._x,offsetY:(p.y-state.camera.y)/state.camera.scale-n._y}:{pan:true,start:p,cx:state.camera.x,cy:state.camera.y};
    canvas.classList.add('dragging');
  });
  canvas.addEventListener('pointermove',ev=>{
    const p=getPos(ev);
    if(!state.drag){const next=nearest(p);if((next?.id??null)!==(state.hovered?.id??null)){state.hovered=next;updateFocus(state.selected||next);canvas.style.cursor=next?'pointer':'grab';animateFocus(next||state.selected?1:0)}if(next)showTooltip(next,p);else hideTooltip();return}
    if(state.drag.node){state.drag.node._x=(p.x-state.camera.x)/state.camera.scale-state.drag.offsetX;state.drag.node._y=(p.y-state.camera.y)/state.camera.scale-state.drag.offsetY;state.drag.node._vx=state.drag.node._vy=0;draw()}
    else if(state.drag.pan){state.camera.x=state.drag.cx+(p.x-state.drag.start.x);state.camera.y=state.drag.cy+(p.y-state.drag.start.y);draw()}
  });
  canvas.addEventListener('pointerup',async ev=>{
    const d=state.drag,p=getPos(ev);state.drag=null;canvas.classList.remove('dragging');
    if(d&&Math.hypot(p.x-d.start.x,p.y-d.start.y)<5){const n=d.node||nearest(p);if(n)await selectNode(n);else clearSelection()}
  });
  canvas.addEventListener('pointerleave',()=>{if(state.drag)return;state.hovered=null;updateFocus(state.selected);animateFocus(state.selected?1:0);hideTooltip();canvas.style.cursor='grab'});
  canvas.addEventListener('wheel',ev=>{ev.preventDefault();zoomAt(getPos(ev),ev.deltaY<0?1.12:.89)},{passive:false});
  async function initRecommendations(){
    try{
      const d=await readJSON('recommendation_examples.json'),catalog=await readJSON('recommendation_game_catalog.json');if(d.availability!=='actual_saved_user_level_results'||d.test_labels_included!==false||!Array.isArray(d.users))throw new Error('Saved test-recovery recommendation examples with labels excluded are unavailable.');
      if(!Array.isArray(catalog.games)||catalog.games.length!==catalog.entry_count)throw new Error('The lightweight recommendation title lookup is incomplete.');for(const v of catalog.games)state.recommendationNames.set(String(v.app_id),v.name);
      state.recommendationAlpha=d.selected_alpha;state.recommendationExamples=d.users.map((u,i)=>({label:`Saved test example ${String(i+1).padStart(2,'0')}`,recommendations:(u.recommendations||[]).map(r=>({rank:r.rank,candidate_app_id:r.candidate_app_id,logit:r.logit,probability:r.probability,game_name:state.recommendationNames.get(String(r.candidate_app_id))||null}))}));
      const select=$('recommendation-user');select.innerHTML='';state.recommendationExamples.forEach((u,i)=>{const o=document.createElement('option');o.value=String(i);o.textContent=u.label;select.appendChild(o)});select.addEventListener('change',()=>renderRecommendations(+select.value));$('recommendation-context').textContent=`Validation-selected alpha ${d.selected_alpha} · saved top-10 test-recovery rankings · source contains ${Number(d.user_count_in_source).toLocaleString()} held-out users; labels excluded.`;renderRecommendations(0);
    }catch(e){$('recommendation-list').textContent='Saved recommendation examples are unavailable.';$('recommendation-context').textContent=e.message;console.error(e)}
  }
  function renderRecommendations(i){const u=state.recommendationExamples[i];if(!u)return;$('recommendation-list').innerHTML=u.recommendations.map(r=>`<div class="rec-item" title="Saved rank ${escapeHTML(r.rank)} · logit ${escapeHTML(formatNumber(r.logit))}"><span class="rec-rank">${escapeHTML(r.rank)}.</span><span class="rec-name"><strong>${escapeHTML(r.game_name||'Game name unavailable')}</strong><small>AppID ${escapeHTML(r.candidate_app_id)}</small></span><span class="rec-score" aria-label="Saved conditional candidate score">${escapeHTML(formatNumber(r.probability))}</span></div>`).join('')||'<small class="muted">This saved example has no ranked candidates.</small>'}
  function setPresentationMode(enabled){document.body.classList.toggle('presentation-mode',enabled);$('presentation-toggle').setAttribute('aria-pressed',String(enabled));$('presentation-toggle').textContent=enabled?'Exit presentation':'Presentation mode';const section=$('search-section');if(enabled){$('presentation-graph-select').value=state.type;$('presentation-controls').appendChild(section)}else $('search-home').appendChild(section);requestAnimationFrame(resize)}
  function wire(){
    $('graph-select').addEventListener('change',()=>{$('presentation-graph-select').value=$('graph-select').value;switchGraph()});$('presentation-graph-select').addEventListener('change',()=>{$('graph-select').value=$('presentation-graph-select').value;switchGraph()});
    $('presentation-toggle').addEventListener('click',()=>setPresentationMode(!document.body.classList.contains('presentation-mode')));
    $('search-button').addEventListener('click',doSearchFromEnter);$('search').addEventListener('keydown',e=>{if(e.key==='Enter')doSearchFromEnter()});$('search').addEventListener('input',showSearchSuggestions);$('clear-search').addEventListener('click',()=>{$('search').value='';$('search-results').innerHTML='';$('search').focus()});
    $('community-select').addEventListener('change',()=>{if($('community-select').value)applyCommunity().catch(e=>toast(e.message));else applyCommunity()});$('clear-community').addEventListener('click',()=>{$('community-select').value='';applyCommunity()});$('community-member-select').addEventListener('change',()=>{const id=$('community-member-select').value;if(!id)return;const member=state.communityMembers.find(n=>key(n.id)===id);if(member)selectNode(member)});
    $('density').addEventListener('input',()=>{$('density-label').textContent=$('density').value+'%';draw()});$('show-edges').addEventListener('change',draw);$('show-labels').addEventListener('change',draw);$('node-size').addEventListener('change',draw);
    $('animate').addEventListener('change',()=>{if(!motionEnabled()){stopMotion();state.revealStart=0;state.focusAmount=(state.selected||state.hovered)?1:0}const note=$('motion-note');note.textContent=motionEnabled()?'Smooth graph transitions enabled':'Reduced motion · transitions disabled';draw()});
    $('layout').addEventListener('change',applyLayout);$('relayout').addEventListener('click',applyLayout);$('fit').addEventListener('click',fitGraph);
    $('reset').addEventListener('click',()=>{if($('layout').value==='force')applyLayout();else fitGraph()});$('zoom-in').addEventListener('click',()=>zoomAt({x:canvas.clientWidth/2,y:canvas.clientHeight/2},1.2));$('zoom-out').addEventListener('click',()=>zoomAt({x:canvas.clientWidth/2,y:canvas.clientHeight/2},1/1.2));
    $('close-details').addEventListener('click',clearSelection);window.addEventListener('resize',resize)
  }
  async function init(){if(window.matchMedia?.('(prefers-reduced-motion: reduce)').matches){$('animate').checked=false;$('motion-note').textContent='Reduced motion preference detected · transitions disabled'}wire();resize();try{await switchGraph();loadAnalytics();initRecommendations()}catch(e){setStatus('Unable to load graph data');toast(e.message);console.error(e)}}
  init();
})();
