(()=>{
if(window.__kymo_setHl)return;

// The highlighted run's id, or null. runName is its name, null when unknown, and group is that name while same-name grouping is on, else null.
window.__kymo_hlrun=null;
let runName=null,group=null,framePending=false;
// setHl's chartId limits dimming and lifting to the hovered chart, so a run change there repaints one canvas; null (sidebar hover) covers every chart. Tooltip and sidebar rows follow the run everywhere.
let scope=null;
// The run menu's Keep highlighted (keepHl): while a run is kept, hover neither moves nor clears the highlight. __kymo_keptMatch is matches while a run is kept and null otherwise; hover.js gates the dot with it.
window.__kymo_keptMatch=null;

function matches(rid,name){return group!==null?name===group:rid===window.__kymo_hlrun;}
// Tooltip rows use series indices, keeping raw identities out of their HTML.
window.__kymo_retagRows=function(tp,runs,names){
  let trs=tp.querySelectorAll('[data-r]');
  for(let j=0;j<trs.length;j++){
    let r=trs[j],i=+r.dataset.r;
    r.classList.toggle('kymo-tip-row-hot',matches(runs[i],names[i]));
  }
};
// The run-list rows marked as highlighted. The mark moves at every row the pointer crosses, so a run's row is found by its id, without searching a list that can hold thousands; only a name group's rows are searched for.
let hotRows=[];
let rowOf=rid=>document.getElementById('sidebar-run-'+rid);
function retagSidebar(){
  for(let row of hotRows)row.classList.remove('sidebar-run-hl');
  let rid=window.__kymo_hlrun;
  if(group===null)hotRows=[rid&&rowOf(rid)].filter(Boolean);
  else hotRows=document.getElementById('sidebar-body')?.querySelectorAll('.sidebar-run[data-run-name="'+window.CSS.escape(group)+'"]')??[];
  for(let row of hotRows)row.classList.add('sidebar-run-hl');
}
window.__kymo_applyHl=function(c){
  let m=c.__kymo_hl;if(!m)return;
  let tp=c.__kymo_tip;
  // Retag rebuilt tooltips even when the canvas already has the final selection.
  if(tp&&tp.style.display!=='none')window.__kymo_retagRows(tp,m.runs,m.names);
  let rid=scope===null||window.__kymo_charts[scope]===c?window.__kymo_hlrun:null;
  // A kept run counts as present only with a point here.
  let keptMatch=window.__kymo_keptMatch;
  let present=rid!==null&&(keptMatch?m.runs.some((run,i)=>keptMatch(run,m.names[i])&&m.hasPoints(i)):group!==null?m.names.includes(group):m.runs.includes(rid));
  // A kept run absent from this chart leaves it undimmed; a hovered one dims it.
  if(!present&&keptMatch)rid=null;
  // Different selections absent from this chart have identical pixels.
  let eff=rid===null?'':present?selectionKey(rid,group):'#';
  if(c.__kymo_hleff===eff)return;
  c.__kymo_hleff=eff;
  // Native focus selects one series; a run group spans raw, envelope, and line columns across charts.
  let n=m.runs.length,lb=1+n*m.rs;
  for(let i=0;i<n;i++){
    let hl=present&&matches(m.runs[i],m.names[i]);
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
function updateHl(rid,name,chartId){
  if(rid===null)name=chartId=null;
  let byName=document.documentElement.getAttribute('data-kymo-highlight-same-name')==='true';
  // Keep the prior mode until after comparison so a setting-only flip changes the selection.
  let previous=selectionKey(window.__kymo_hlrun,group);
  let nextGroup=byName?name:null;
  let changed=previous!==selectionKey(rid,nextGroup);
  // A scope change alone also repaints; applyHl's cache skips charts whose lift is unchanged.
  let moved=chartId!==scope;
  // Keep the latest member so disabling grouping restores its raw ID.
  window.__kymo_hlrun=rid;
  runName=name;
  group=nextGroup;
  scope=chartId;
  if(changed)retagSidebar();
  if(changed||moved)scheduleCharts();
}
window.__kymo_setHl=function(rid,name,chartId=null){
  if(!window.__kymo_keptMatch)updateHl(rid,name,chartId);
};
// Keep rid's highlight on every chart; null releases it and clears what hover had highlighted.
window.__kymo_keepHl=function(rid,name){
  window.__kymo_keptMatch=rid?matches:null;
  updateHl(rid,name,null);
  // updateHl schedules nothing when selection and scope stay the same, as when the kept run is the hovered one or its namesake, yet the charts with no point of it must undim.
  scheduleCharts();
  // Re-read the dot and readout of the chart the pointer rests on (after a release, hover takes it), without publishing to its peers, whose marked rows the scheduled frame retags. A chart rebuilt for the change starts with no cursor, as every rebuild does.
  let src=window.__kymo_hoversrc&&window.__kymo_charts[window.__kymo_hoversrc];
  if(src)src.setCursor(src.cursor,true,false);
};
// After the run list renders or a setting changes: restamp the rows, and follow a row's hover through a rename or to its end. A chart's hover needs no lookup (a rename rebuilds the chart, which ends it), nor does a kept run (keepHl follows its name).
window.__kymo_refreshHl=function(){
  let rid=window.__kymo_hlrun,name=runName;
  if(rid!==null&&scope===null&&!window.__kymo_keptMatch){
    // A row that leaves the list (even a rename can filter it out) or enters Trash mode under a resting pointer sends no mouseleave.
    let row=rowOf(rid);
    if(row&&!row.closest('.sidebar-trash-mode'))name=row.getAttribute('data-run-name');
    else rid=null;
  }
  updateHl(rid,name,scope);
  retagSidebar();
};
})();
