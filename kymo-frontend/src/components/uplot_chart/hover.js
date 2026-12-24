function updateHover(u){
  // Embedded verbatim in create.js: no template placeholders. Shares the chart closure's DOM nodes, series layout, and formatters.
  let idx=u.cursor.idx;
  let isSrc=window.__kymo_hoversrc===el.id;
  // The source tooltip stacks above synced readouts (z 71 vs 70).
  tip.classList.toggle('kymo-tip-src',isSrc);
  if(idx==null){
    tip.style.display='none';
    hotpt.style.display='none';
    if(isSrc)window.__kymo_setHl(null);
    return
  }
  let l=u.cursor.left,t=u.cursor.top;
  // Hide covered charts' fixed tips immediately, before zone virtualization unmounts them. The maximized chart lives outside the inert main element.
  if(!isSrc&&el.closest('[inert]')){tip.style.display='none';return}
  let bx=el.getBoundingClientRect();
  // Offscreen charts must not leave fixed, viewport-clamped readouts at the screen edge.
  if(!isSrc&&(bx.bottom<=0||bx.top>=window.innerHeight||bx.right<=0||bx.left>=window.innerWidth)){tip.style.display='none';return}
  // Only values and border circles in this column can win the highlight. Borrowing affects the readout alone.
  let ph=u.bbox.height/devicePixelRatio;
  if(isSrc){
    let hot=-1,hotD=1e9,y=null,sx=u.scales.x,sy=u.scales.y;
    // A kept run limits the dot to its series (or its name group, see highlight.js).
    let keptMatch=window.__kymo_keptMatch;
    // Mirror the draw hook's border inset in CSS pixels. Only +∞ uses the top border.
    let topMarker=markR+markGap,bottomMarker=ph-topMarker;
    for(let i=0;i<labels.length;i++){
      let v=u.data[lineBase+i][idx];
      // A missing value or one below the log scale can use its circle. Measure all other values where uPlot puts them.
      let marker=nanCols&&(v==null||sy.distr===3&&v<sy.min)?u.data[nanBase+i][idx]:null;
      if(v==null&&marker==null)continue;
      if(keptMatch&&!keptMatch(runIds[i],runNames[i]))continue;
      let py=marker?(marker===2?topMarker:bottomMarker):u.valToPos(v,'y');
      let d=Math.abs(py-t);
      if(d<hotD){hotD=d;hot=i;y=v;}
    }
    // Only an in-bounds value gets a dot. u.over doesn't clip children, and bbox rounds to half device pixels, so test in value space.
    let x=u.data[0][idx],on=y!=null&&x>=sx.min&&x<=sx.max&&y>=sy.min&&y<=sy.max;
    if(on){hotpt.style.left=u.valToPos(x,'x')+'px';hotpt.style.top=u.valToPos(y,'y')+'px';hotpt.style.borderColor=colors[hot];}
    hotpt.style.display=on?'block':'none';
    window.__kymo_setHl(hot>=0?runIds[hot]:null,hot>=0?runNames[hot]:null,el.id);
  }else hotpt.style.display='none';

  // Fresh data expires both caches. Viewport width sets the tooltip's 33vw width cap. Highlight changes only retag rows.
  let showNearest=document.documentElement.getAttribute('data-kymo-show-nearest-point')==='true';
  let key=(isSrc?'s':'y')+idx+'|'+showNearest+'|'+window.innerWidth;
  let tc=u.data.__kymo_tipc;
  if(tc?.key===key){
    if(tc.empty){tip.style.display='none';return}
  }else{
    // Bucket bounds are real, unshifted x values, unioned across series. Single points undo both step-log and log-time rendering shifts.
    let fmtPointX=function(pi){
      if(hasXr){
        let xl=u.data[xrBase][pi],xh=u.data[xrBase+1][pi];
        if(xl!=null&&xh!=null&&xh>xl)return fmtX(xl)+'\u2013'+fmtX(xh);
      }
      return fmtX(u.data[0][pi]-readoutXShift);
    };
    let html=isSrc?'<div class="kymo-tip-step">'+fmtPointX(idx)+'</div>':'';
    let pointIndex=u.data.__kymo_pointIndex ??= createHoverPointLookup(u.data,sampleStride,lineBase,nanBase,nanCols);
    let points=[],hasPointX=false;
    for(let i=0;i<labels.length;i++){
      let slot=pointIndex(i,idx,showNearest);
      if(slot<0)continue;
      if(slot!==idx)hasPointX=true;
      points.push({i,slot,value:u.data[lineBase+i][slot]});
    }
    // Descending values, then points without a value. Ties keep series order.
    points.sort((a,b)=>{
      if(a.value==null||b.value==null)return (a.value==null)-(b.value==null);
      return b.value-a.value;
    });
    // Columns are name/value/[raw]/[x] on the source, value/[x] on peers. Borrowed x metadata gets its own column so numeric values stay aligned.
    let rows='';
    // The gray column's first populated cell is classed for what it holds, a raw value or a range, so contextual help can label it (kymo.css).
    let gray=false;
    for(let {i,slot,value} of points){
      let firstCol=1+i*sampleStride,sample=u.data[firstCol][slot];
      let marker=nanCols?u.data[nanBase+i][slot]:null;
      // Only kinds 1–3 are logged values. An unplottable x (4) or log-y circle (5) can mark a sample without a smoothed value.
      let vs=value!=null?value.toPrecision(4):{1:'NaN',2:'+∞',3:'-∞'}[marker]??(sample!=null?'—':'no plottable x');
      // Show a run's unplottable-x count at its kind-4 anchors (one per custom-x gap).
      if(marker===4&&xnanC[i]>1)vs+=' ×'+xnanC[i];
      let rowOpen='<div class="kymo-tip-row" data-r="'+i+'">';
      let pointX=hasPointX?'<span class="kymo-tip-x">'+(slot!==idx?'@ '+fmtPointX(slot):'')+'</span>':'';
      if(isSrc){
        let row=rowOpen+'<span class="kymo-tip-name fade-overflow" style="color:'+colors[i]+'">'+labels[i]+'</span><span class="kymo-tip-val" style="color:'+colors[i]+'">'+vs+'</span>';
        if(hasRange||hasRaw){
          // A single raw value adds information beside a smoothed value, a dash or a logged NaN or infinity.
          let minCol=firstCol+(hasRaw?1:0);
          let lo=hasRange?u.data[minCol][slot]:null,hi=hasRange?u.data[minCol+1][slot]:null;
          let range=lo!==hi,rs='';
          if(range)rs=lo.toPrecision(4)+'\u2013'+hi.toPrecision(4);
          else if(sample!=null&&(isSmoothed||value==null))rs=sample.toPrecision(4);
          let first=!gray&&rs?(range?' kymo-tip-range':' kymo-tip-rawval'):'';
          if(first)gray=true;
          row+='<span class="kymo-tip-raw'+first+'">'+rs+'</span>';
        }
        rows+=row+pointX+'</div>';
      }else{
        // Synced chart: value colored by the run, followed by borrowed x metadata when needed.
        rows+=rowOpen+'<span class="kymo-tip-val" style="color:'+colors[i]+'">'+vs+'</span>'+pointX+'</div>';
      }
    }
    if(!rows){
      // Cache empty content too; a header alone is not a useful tooltip.
      u.data.__kymo_tipc={key:key,empty:true};
      tip.style.display='none';return
    }
    // A readout with a borrowed point is classed, so contextual help can explain its @ (kymo.css).
    html+='<div class="kymo-tip-grid'+(hasPointX?' kymo-tip-borrowed':'')+'" style="grid-template-columns:'+(isSrc?('minmax(0,max-content) max-content'+((hasRange||hasRaw)?' max-content':'')):'max-content')+(hasPointX?' max-content':'')+'">'+rows+'</div>';
    tip.innerHTML=html;
    tip.style.display='block';
    // Measure at left 0 so fixed-position shrink-to-fit uses only the intended 33vw cap. Reposition before paint.
    tip.style.left='0px';
    // Sizes measured once per content; retags can't change them (the hot class is paint-only — gutter reserved unconditionally, see CSS).
    tc=u.data.__kymo_tipc={key:key,w:tip.offsetWidth,h:tip.offsetHeight};
  }
  // Retag every show; synced hooks may run before the source publishes its highlight, so applyHl retags again after that publication. Hidden tips also miss changes while setHl may early-return.
  window.__kymo_retagRows(tip,runIds,runNames);
  tip.style.display='block';
  let cx=bx.left+u.bbox.left/devicePixelRatio+l;
  let tw=tc.w,th=tc.h;
  let tx,ty;
  if(isSrc){
    // Place fixed source tips beside the crosshair, flipping at viewport edges.
    let cy=bx.top+u.bbox.top/devicePixelRatio+t;
    let gap=14;
    tx=cx+gap;
    if(tx+tw>window.innerWidth-4)tx=cx-gap-tw;
    ty=cy-th-10;
    if(ty<4)ty=cy+12;
    // A tall row list placed below can still run off the bottom.
    if(ty+th>window.innerHeight-4)ty=Math.max(4,window.innerHeight-4-th);
  }else{
    // Center synced readouts beside the mirrored crosshair.
    tx=cx+12;
    if(tx+tw>window.innerWidth-4)tx=cx-12-tw;
    ty=bx.top+u.bbox.top/devicePixelRatio+ph/2-th/2;
    ty=Math.min(Math.max(ty,4),window.innerHeight-th-4);
  }
  tip.style.left=tx+'px';
  tip.style.top=ty+'px';
}
