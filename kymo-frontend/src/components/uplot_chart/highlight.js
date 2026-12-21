(()=>{
if(window.__kymo_setHl)return;

// group: the highlighted run's name while same-name grouping is on, else null.
let hoverName=null,group=null,framePending=false;
// setHl's chartId limits dimming and lifting to the hovered chart, so a run change there repaints one canvas; null (sidebar hover) covers every chart. Tooltip and sidebar rows follow the run everywhere.
let scope=null;
// The run menu's Keep highlighted (keepHl): while a run is kept, hover neither moves nor clears the highlight. __kymo_keptMatch is matches while a run is kept and null otherwise; hover.js gates the dot with it.
window.__kymo_keptMatch=null;

function nameKey(name){return typeof name==='string'?name:null;}
function matches(rid,name){
  let hot=window.__kymo_hlrun;
  if(hot==null)return false;
  return group!==null?name===group:rid===hot;
}
// Tooltip rows use series indices, keeping raw identities out of their HTML.
window.__kymo_retagRows=function(tp,runs,names){
  let trs=tp.querySelectorAll('[data-r]');
  for(let j=0;j<trs.length;j++){
    let r=trs[j],i=+r.dataset.r;
    r.classList.toggle('kymo-tip-row-hot',matches(runs[i],names[i]));
  }
};
function retagSidebar(){
  // Resolve the current root because navigation may have replaced the sidebar.
  let sidebar=document.querySelector('.sidebar-body');
  if(!sidebar)return;
  for(let row of sidebar.querySelectorAll('.sidebar-run-hl'))row.classList.remove('sidebar-run-hl');
  let rid=window.__kymo_hlrun;
  if(rid==null)return;
  let attr=group!==null?'data-run-name':'data-run-id';
  let value=group!==null?group:rid;
  for(let row of sidebar.querySelectorAll('.sidebar-run['+attr+'="'+window.CSS.escape(value)+'"]'))row.classList.add('sidebar-run-hl');
}
window.__kymo_applyHl=function(c){
  let m=c.__kymo_hl;if(!m)return;
  let tp=c.__kymo_tip;
  // Retag rebuilt tooltips even when the canvas already has the final selection.
  if(tp&&tp.style.display!=='none')window.__kymo_retagRows(tp,m.runs,m.names);
  let rid=scope===null||window.__kymo_charts[scope]===c?window.__kymo_hlrun||null:null;
  let present=rid!==null&&(group!==null?m.names.includes(group):m.runs.includes(rid));
  // A kept run absent from this chart leaves it undimmed; a hovered one dims it.
  if(!present&&window.__kymo_keptMatch)rid=null;
  // Different selections absent from this chart have identical pixels.
  let eff=rid===null?'':present?selectionKey(rid,group):'#';
  if(c.__kymo_hleff===eff)return;
  c.__kymo_hleff=eff;
  // Native focus selects one series; a run group spans raw, envelope, and line columns across charts.
  let n=m.runs.length,lb=1+n*m.rs;
  for(let i=0;i<n;i++){
    let hl=rid!==null&&matches(m.runs[i],m.names[i]);
    let a=(rid===null||hl)?1:0.25;
    // All columns share alpha; _focus lifts each envelope with its band.
    for(let k=0;k<m.rs;k++){let se=c.series[1+i*m.rs+k];se.alpha=a;se._focus=hl;}
    let sl=c.series[lb+i];sl.alpha=a;sl._focus=hl;
  }
  c.redraw(false);
};
function scheduleCharts(){
  // Coalesce hover changes into one paint of the final selection.
  if(framePending)return;
  framePending=true;
  requestAnimationFrame(function(){
    framePending=false;
    let cs=window.__kymo_charts||{};
    for(let k in cs)window.__kymo_applyHl(cs[k]);
  });
}
function selectionKey(rid,group){
  return rid===null?'':group!==null?'n'+group:'r'+rid;
}
function updateHl(rid,name,refreshSidebar,chartId){
  rid=rid||null;
  name=rid===null?null:nameKey(name);
  chartId=rid===null?null:chartId||null;
  let byName=document.documentElement.getAttribute('data-kymo-highlight-same-name')==='true';
  // Keep the prior mode until after comparison so a setting-only flip changes the selection.
  let previous=selectionKey(window.__kymo_hlrun||null,group);
  let nextGroup=byName?name:null;
  let changed=previous!==selectionKey(rid,nextGroup);
  // A scope change alone also repaints; applyHl's cache skips charts whose lift is unchanged.
  let moved=chartId!==scope;
  // Keep the latest member so disabling grouping restores its raw ID.
  window.__kymo_hlrun=rid;
  hoverName=name;
  group=nextGroup;
  scope=chartId;
  if(changed||refreshSidebar)retagSidebar();
  if(changed||moved)scheduleCharts();
}
window.__kymo_setHl=function(rid,name,chartId){
  if(!window.__kymo_keptMatch)updateHl(rid,name,false,chartId);
};
// Keep rid's highlight on every chart; null releases it and clears what hover had highlighted.
window.__kymo_keepHl=function(rid,name){
  window.__kymo_keptMatch=rid?matches:null;
  updateHl(rid,name,false,null);
  // Keeping the hovered run or a namesake can leave both selection and scope unchanged, yet the charts without that group must still undim; updateHl schedules only on a change to either.
  scheduleCharts();
  // Re-read the dot and readout of the chart the pointer rests on (after a release, hover takes it), without publishing to its peers, whose marked rows the scheduled frame retags. A chart rebuilt for the change starts with no cursor, as every rebuild does.
  let src=window.__kymo_hoversrc&&window.__kymo_charts[window.__kymo_hoversrc];
  if(src)src.setCursor(src.cursor,true,false);
};
// Refresh settings and names, and restamp sidebar rows after a render.
window.__kymo_refreshHl=function(freshChart){
  let rid=window.__kymo_hlrun;
  let name=hoverName;
  // A kept run's name comes from keepHl, which follows renames.
  if(rid!=null&&!window.__kymo_keptMatch){
    function chartName(c){
      let m=c&&c.__kymo_hl,i=m?m.runs.indexOf(rid):-1;
      return i>=0?nameKey(m.names[i]):null;
    }
    // Prefer the fresh chart, then live sidebar rows, then mounted charts; retain the hover name if none resolves it.
    let resolved=chartName(freshChart);
    if(resolved===null){
      let sidebar=document.querySelector('.sidebar-body');
      let row=sidebar&&sidebar.querySelector('.sidebar-run[data-run-id="'+window.CSS.escape(rid)+'"]');
      if(row)resolved=nameKey(row.getAttribute('data-run-name'));
    }
    if(resolved===null){
      let cs=window.__kymo_charts||{};
      for(let k in cs){resolved=chartName(cs[k]);if(resolved!==null)break;}
    }
    if(resolved!==null)name=resolved;
  }
  // A new chart leaves the run list's rows as they were: they change only with the selection.
  updateHl(rid,name,!freshChart,scope);
};
})();
