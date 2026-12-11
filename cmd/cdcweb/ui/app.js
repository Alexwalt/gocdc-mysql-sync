"use strict";
const by = id => document.getElementById(id);
const q = (scope, selector) => scope.querySelector(selector);
const all = (scope, selector) => Array.from(scope.querySelectorAll(selector));
const managed = "/api/managed";
const modes = {full:"仅全量",incremental:"仅增量","full-incremental":"全量 + 增量",existing:"已有增量"};
const labels = {draft:"待启动",starting:"启动中",running:"运行中",paused:"已暂停",review:"待结构审批",stopping:"停止中",stopped:"已停止",failed:"执行失败",interrupted:"已中断",completed:"已完成",archived:"已归档",offline:"连接异常"};
const phases = {pending:"待运行",exporting:"全量导出",importing:"全量导入",swapping:"原子换表","snapshot-ready":"快照完成",incremental:"增量复制",schema:"结构审批","schema-approved":"结构已确认",done:"已完成"};
const pages = {tasks:"复制任务",sources:"数据源",compare:"数据库对比",oidc:"登录与权限",notify:"钉钉通知"};
let user, page = "tasks", jobs = [], sources = [], legacy = [], detailID = "", detailView = "overview", comparisonID = "";
const html = (target, trustedMarkup) => { target.innerHTML = trustedMarkup; };
const el = (tag,text,cls) => {
  const node = document.createElement(tag);
  if (text !== undefined) node.textContent = text;
  if (cls) node.className = cls;
  return node;
};
const button = (title, action, cls) => {
  const node = el("button",title,cls);
  node.type = "button";
  node.addEventListener("click",action);
  return node;
};
function feedback(message, error = false) {
  const n = by("notice");
  n.textContent = message;
  n.dataset.error = error;
  n.hidden = !message;
}
async function api(path, method = "GET", data) {
  const form = data instanceof URLSearchParams;
  const body = data === undefined ? undefined : form ? data : JSON.stringify(data);
  const response = await fetch(path,{method,body,cache:"no-store",headers:body && !form ? {"Content-Type":"application/json"} : undefined});
  if (response.status === 204) return null;
  const payload = await response.json().catch(() => ({}));
  if (response.ok) return payload;
  const err = new Error(payload.error || "请求失败");
  err.status = response.status;
  err.login = payload.login;
  throw err;
}
function section(title, hint, action) {
  const area = by("content");
  area.replaceChildren();
  const head = el("header",undefined,"heading");
  const words = el("div");
  words.append(el("h1",title));
  if (hint) words.append(el("p",hint,"muted"));
  head.append(words);
  if (action) head.append(action);
  area.append(head);
  return area;
}
function table(headers) {
  const panel = el("div",undefined,"panel");
  const wrap = el("div",undefined,"table-wrap");
  const t = el("table");
  const head = t.createTHead().insertRow();
  for (const text of headers) {
    const header = el("th",text);
    header.scope = "col";
    head.append(header);
  }
  const body = t.createTBody();
  wrap.append(t);
  panel.append(wrap);
  return {panel,body};
}
function cell(row, value, sub) {
  const td = row.insertCell();
  td.append(value instanceof Node ? value : document.createTextNode(value ?? "—"));
  if (sub) td.append(el("small",sub,"muted"));
  return td;
}

async function deleteComparison(run) {
  if(!confirm("删除后这次对比记录和明细无法恢复。确认删除吗？"))return;
  await api(managed+"/comparisons/"+run.id,"DELETE");
  if(comparisonID===run.id)comparisonID="";
  await navigate("compare");
  feedback("对比记录已删除");
}
function badge(state) {
  const node = el("span",labels[state] || state || "状态未知","badge");
  node.dataset.state = state;
  return node;
}
function taskRoute(source, target, compact = false) {
  const route = el("div",undefined,compact ? "task-route compact-route" : "task-route");
  const from = el("div",undefined,"route-endpoint");
  const to = el("div",undefined,"route-endpoint");
  const arrow = el("span","→","route-arrow");
  arrow.setAttribute("aria-hidden","true");
  if (!compact) {
    from.append(el("small","源端"));
    to.append(el("small","目标端"));
  }
  from.append(el("span",source || "—"));
  to.append(el("span",target || "—"));
  route.append(from,arrow,to);
  return route;
}
function taskPhase(job) {
  return job.phase ? phases[job.phase] || job.phase : job.mode === "existing" ? phases.incremental : "—";
}
function openDialog(title, markup, size) {
  by("dialog-title").textContent = title;
  html(by("dialog-content"),markup);
  const d=by("dialog");
  if(size)d.dataset.size=size; else d.removeAttribute("data-size");
  if (!d.open) d.showModal();
  return by("dialog-content");
}

function isManagedJob(job) {
  return String(job.id||"").startsWith("job-");
}

function canDeleteJob(job) {
  return isManagedJob(job) && ["draft","failed","stopped","interrupted","completed","archived"].includes(job.state);
}
function dialogError(where,err) {
  const output = q(where,"[role=status]");
  output.textContent = err.message;
  output.className = "form-error";
}
async function action(btn, fn, onError = err => feedback(err.message,true)) {
  btn.disabled = true;
  try { await fn(); } catch (err) { onError(err); } finally { btn.disabled=false; }
}
async function loadJobs() {
  legacy = await api("/api/tasks");
  jobs = await api(managed + "/jobs").catch(err => {
    if (err.status !== 404) throw err;
    return [];
  });
  if (!Array.isArray(jobs)) jobs=[];
  await Promise.allSettled(legacy.map(async j => {
    j.state = (await api("/api/tasks/"+j.id+"/status").catch(() => ({}))).state || "offline";
    j.mode="existing";
  }));
}
async function renderTasks() {
  const area=section("复制任务","",user.operator ? button("新建复制任务",() => wizard(),"primary") : undefined);
  await loadJobs();
  if (page !== "tasks" || detailID) return;
  const rows=[...jobs,...legacy];
  const {panel,body}=table(["任务","源端 → 目标端","复制类型","状态与阶段",...(user.operator?["操作"]:[])]);
  panel.classList.add("task-list");
  const scrollRegion=q(panel,".table-wrap");
  scrollRegion.tabIndex=0;
  scrollRegion.setAttribute("role","region");
  scrollRegion.setAttribute("aria-label","复制任务列表");
  q(panel,"table").setAttribute("role","table");
  for (const group of all(panel,"thead,tbody")) group.setAttribute("role","rowgroup");
  q(panel,"thead tr").setAttribute("role","row");
  for (const header of all(panel,"th")) header.setAttribute("role","columnheader");
  const tools=el("div",undefined,"toolbar task-toolbar");
  html(tools,'<div class="filters"><input type="search" aria-label="搜索任务" placeholder="搜索名称、库表或地址"><select aria-label="任务状态"></select></div>');
  const search=q(tools,"input"), state=q(tools,"select");
  state.append(new Option("全部未归档",""));
  for (const [value,title] of Object.entries(labels)) state.append(new Option(title,value));
  const metrics=el("div",undefined,"metrics task-filters");
  metrics.setAttribute("role","group");
  metrics.setAttribute("aria-label","按任务状态筛选");
  const stateMatches=(job,value)=>value ? job.state===value : job.state!=="archived";
  for (const [value,title] of [["","未归档任务"],["running","运行中"],["review","待结构审批"],["failed","执行失败"]]) {
    const item=button("",()=>{state.value=value;filter();},"metric task-filter");
    item.dataset.filter=value;
    item.append(el("span",title),el("strong",String(rows.filter(j=>stateMatches(j,value)).length)));
    metrics.append(item);
  }
  const filter=() => {
    body.replaceChildren();
    for (const item of metrics.children) item.setAttribute("aria-pressed",String(item.dataset.filter===state.value));
    const term=search.value.trim().toLowerCase();
    const matches=rows.filter(j=>stateMatches(j,state.value) && [j.name,j.schema,j.source,j.target,...(j.tables||[])].some(x=>x?.toLowerCase().includes(term)));
    for (const j of matches) {
      const tr=body.insertRow();
      tr.setAttribute("role","row");
      const stage=taskPhase(j);
      cell(tr,button(j.name,()=>navigate("tasks",j.id),"name-button"),j.schema || (j.tables||[]).join("、")).dataset.field="name";
      cell(tr,taskRoute(j.source,j.target,true)).dataset.field="route";
      cell(tr,modes[j.mode]||j.mode).dataset.field="mode";
      cell(tr,badge(j.state),stage===labels[j.state]?undefined:stage).dataset.field="status";
      if(user.operator){
        const actions=el("div",undefined,"actions");
        if(canDeleteJob(j))actions.append(button("删除",()=>deleteManagedJob(j),"text-button danger"));
        cell(tr,actions.children.length?actions:"—").dataset.field="actions";
      }
      for (const td of tr.cells) td.setAttribute("role","cell");
    }
    if (!matches.length) {
      const tr=body.insertRow();
      tr.setAttribute("role","row");
      const td=tr.insertCell();
      td.setAttribute("role","cell");
      td.colSpan=user.operator?5:4;td.className="empty";
      td.textContent=rows.length?"没有匹配的任务":"暂无复制任务";
    }
  };
  search.addEventListener("input",filter);
  state.addEventListener("change",filter);
  tools.append(button("刷新",()=>navigate("tasks")));
  panel.prepend(tools);area.append(metrics,panel);filter();
}
function factGrid(data) {
  const list=el("dl",undefined,"facts");
  for (const [k,v] of data) {
    const item=el("div");
    item.append(el("dt",k),el("dd",v ?? "—"));
    list.append(item);
  }
  return list;
}
async function renderDetail(id,overviewOnly=false) {
  const fixed=legacy.find(j=>j.id===id) || (await api("/api/tasks")).find(j=>j.id===id);
  const j=fixed || await api(managed+"/jobs/"+id);
  const status=fixed ? await api("/api/tasks/"+id+"/status").catch(()=>({state:"offline"})) : j.worker;
  if (detailID!==id || page!=="tasks" || (overviewOnly && detailView!=="overview")) return;
  const canCompare=user.operator && !fixed && j.source_id && j.target_id && j.schema && j.tables?.length;
  const area=section(j.name,"",button("返回任务列表",()=>navigate("tasks")));
  const panel=el("section",undefined,"panel task-detail");
  const head=el("header",undefined,"panel-head");
  const current=el("div",undefined,"task-current");
  const state=fixed ? status?.state : status?.state==="paused" ? "paused" : j.state;
  const stage=fixed ? phases.incremental : taskPhase(j);
  current.append(badge(state));
  if(stage!==labels[state])current.append(el("span",stage,"muted"));
  const refresh=button("刷新详情",()=>action(refresh,()=>renderDetail(id)));
  head.append(current,refresh);
  const route=el("div",undefined,"panel-body task-detail-route");
  route.append(taskRoute(j.source,j.target));
  const actions=el("div",undefined,"actions task-actions");
  const rpc=fixed ? "/api/tasks/" + id : managed+"/jobs/"+id;
  function operation(verb,title) {
    const btn=button(title,()=>action(btn,async()=>{
      await api(rpc+"/"+verb,"POST",{});
      await renderDetail(id);
    }),verb==="start"?"primary":undefined);
    actions.append(btn);
  }
  if (user.operator) {
    if (!fixed && (["draft","failed","stopped","interrupted"].includes(j.state)||(j.state==="completed"&&j.replace_full)) && (!j.import_attempted||j.snapshot_imported)) operation("start","启动任务");
    if (status?.state==="running") operation("pause","暂停增量");
    if (status?.state==="paused") operation("resume","恢复增量");
    if (!fixed && j.state==="running" && j.phase==="incremental") operation("stop","停止增量");
    if (!fixed && j.state==="review") actions.append(button("查看结构差异",()=>review(j),"primary"));
    if(!fixed&&j.state!=="archived")actions.append(button("编辑限速",()=>editLimits(j)));
    if (!fixed && !["running","starting","stopping","archived"].includes(j.state)) {
      actions.append(button("编辑调度",()=>editSchedule(j)));
      const archive=button("归档",()=>action(archive,async()=>{
        if(!confirm("归档后此任务将停止调度，任务记录和数据会保留。继续归档吗？"))return;
        await api(rpc+"/archive","POST",{});
        navigate("tasks");
      }));
      actions.append(archive);
    }
  }
  if (!fixed && user.operator && canDeleteJob(j)) actions.append(button("删除任务",()=>deleteManagedJob(j),"text-button danger"));
  if(actions.children.length)route.append(actions);

  const views=[
    ["overview","运行总览",()=>renderTaskOverview(j,status,fixed)],
    ["objects","同步对象",()=>renderTaskObjects(j,canCompare)]
  ];
  if(user.operator && !fixed)views.push(["logs","执行日志",()=>renderTaskLogs(j)]);
  const nav=el("nav",undefined,"settings-tabs task-views");
  nav.setAttribute("aria-label","任务详情");
  const body=el("div",undefined,"panel-body task-view");
  function showView(key) {
    const view=views.find(([id])=>id===key)||views[0];
    detailView=view[0];
    const url=new URL(location.href);
    if(detailView==="overview")url.searchParams.delete("view");
    else url.searchParams.set("view",detailView);
    window.history.replaceState(null,"",url);
    for(const tab of nav.children)tab.setAttribute("aria-current",tab.dataset.view===detailView?"page":"false");
    refresh.hidden=detailView==="logs";
    body.replaceChildren(view[2]());
  }
  for(const [key,label] of views){
    const tab=button(label,()=>{if(detailView!==key)showView(key);});
    tab.dataset.view=key;
    nav.append(tab);
  }
  panel.append(head,route,nav,body);
  area.append(panel);
  showView(detailView);
}
function renderTaskOverview(j,status,fixed) {
  const body=document.createDocumentFragment();
  if (user.operator && (j.error || status?.last_error)) {
    const error=el("section",undefined,"task-error");
    error.append(el("h2","最近报错"),el("pre",j.error||status.last_error));
    body.append(error);
  }
  const progress=!fixed && taskTransfer(j);
  if(progress)body.append(progress);
  const pos=status?.checkpoint||j.checkpoint;
  const runtime=[["类型",modes[j.mode]||"已有增量"],["持久位点",pos ? pos.binlog_file+":"+pos.binlog_pos : "—"],
    ["待提交事务",status?.pending_txns ?? "—"],["目标已应用行数",status?.applied_rows],
    ["源端采集批次",status?.batches]];
  if(!fixed)runtime.push(["最近更新",formatTime(j.updated_at)]);
  body.append(el("h2","运行信息","task-detail-title"),factGrid(runtime));
  if(!fixed){
    body.append(el("h2","任务配置","task-detail-title"),factGrid([
      ["全量读取限速",j.read_mib ? j.read_mib+" MiB/s" : "不限速"],
      ["全量导入限速",j.write_mib ? j.write_mib+" MiB/s" : "不限速"],
      ["增量目标写并发",j.active_write_concurrency&&j.active_write_concurrency!==j.write_concurrency ?
        j.active_write_concurrency+"（下次 "+j.write_concurrency+"）" : j.write_concurrency||"—"],
      ["调度",scheduleLabel(j.schedule)],["最近调度",formatTime(j.last_slot)]]));
  }
  if(user.operator && j.approvals?.length){
    const history=el("details",undefined,"detail-block");
    history.append(el("summary","结构变更记录"));
    for(const a of j.approvals.slice().reverse())history.append(el("p",formatTime(a.at)+" · "+a.actor+" · "+({applied:"已执行",verified:"已复查",failed:"执行失败"}[a.result]||a.result)),el("pre",a.sql||"结构已确认"));
    body.append(history);
  }
  return body;
}
function renderTaskObjects(j,canCompare) {
  const body=document.createDocumentFragment();
  const tables=j.tables||[];
  const controls=el("div",undefined,"task-view-tools");
  const title=el("div");
  title.append(el("h2","同步对象"),el("p",j.schema ? "数据库 "+j.schema : "任务登记的表","muted"));
  controls.append(title);
  if(canCompare){
    const actions=el("div",undefined,"actions");
    actions.append(button("发起结构对比",()=>wizard("schema",j)),button("发起数据对比",()=>wizard("data",j)));
    controls.append(actions);
  }
  body.append(controls);
  if(!tables.length){body.append(el("p","此任务未登记同步对象","empty"));return body;}
  const search=el("input");search.type="search";search.placeholder="搜索表名";search.setAttribute("aria-label","搜索同步对象");
  const count=el("p",undefined,"muted");count.setAttribute("role","status");
  const list=el("ul",undefined,"task-objects");
  const empty=el("p","没有匹配的表","empty");
  function filter() {
    const term=search.value.trim().toLowerCase();
    const matches=tables.filter(name=>name.toLowerCase().includes(term));
    list.replaceChildren();
    for(const name of matches)list.append(el("li",name,"mono"));
    empty.hidden=matches.length!==0;
    count.textContent=`显示 ${matches.length} / ${tables.length} 张表`;
  }
  search.addEventListener("input",filter);
  body.append(search,count,list,empty);
  filter();
  return body;
}
async function deleteManagedJob(job) {
  if(!confirm("删除后将移除任务记录、执行日志和临时快照，且不可恢复。继续删除吗？"))return;
  await api(managed+"/jobs/"+job.id,"DELETE");
  navigate("tasks");
  feedback("任务已删除");
}
function taskTransfer(j) {
  const active=j.phase==="exporting"||j.phase==="importing";
  if(!active && !j.snapshot_bytes)return null;
  const box=el("section",undefined,"task-transfer");
  const size=bytes=>(bytes/1048576).toFixed(2)+" MiB";
  const bytes=j.transfer_bytes||0, total=j.transfer_total||0;
  const heading=active?taskPhase(j):"全量快照";
  box.append(el("h2",heading,"task-detail-title"));
  if(active && total>0){
    const bar=el("progress");
    bar.max=total;bar.value=Math.min(bytes,total);
    bar.setAttribute("aria-label",heading+"进度");
    box.append(bar,el("p",`${size(bytes)} / ${size(total)}（${Math.floor(bar.value/total*100)}%）`,"muted"));
  } else {
    box.append(el("p",active?"已传输 "+size(bytes):size(j.snapshot_bytes),"muted"));
  }
  return box;
}
function editLimits(j){
  const area=openDialog("编辑任务限速",'<form class="form-grid"><label>全量读取 MiB/s<input name="read_mib" type="number" min="0" max="500" required></label><label>全量导入 MiB/s<input name="write_mib" type="number" min="0" max="500" required></label><label class="form-wide">增量目标写并发<input name="write_concurrency" type="number" min="1" max="16" required></label><p class="form-wide muted">0 表示不限速。全量读写速率保存后生效，增量写并发在下次启动时生效。</p><p class="form-wide" role="status"></p><button class="primary" type="submit">保存限速</button></form>');
  const form=q(area,"form");
  for(const key of ["read_mib","write_mib","write_concurrency"])form.elements[key].value=j[key]??(key==="write_concurrency"?1:0);
  form.addEventListener("submit",e=>{
    e.preventDefault();
    const data=Object.fromEntries([...new FormData(form)].map(([k,v])=>[k,Number(v)]));
    action(e.submitter,async()=>{
      await api(managed+"/jobs/"+j.id+"/limits","POST",data);
      by("dialog").close();await renderDetail(j.id);feedback("限速已保存");
    },err=>dialogError(area,err));
  });
}
function scheduleLabel(s) {
  if (!s||!s.mode||s.mode==="manual") return "手动执行";
  if (s.mode==="once") return formatTime(s.at);
  if (s.mode==="interval") return "每 "+s.interval_minutes+" 分钟，窗口 "+s.duration_minutes+" 分钟";
  return (s.mode==="weekly"?"每周 ":"每天 ")+s.time+"，窗口 "+s.duration_minutes+" 分钟";
}
function editSchedule(j) {
  const area=openDialog("编辑调度",'<form class="form-grid"><label>执行计划<select name="mode"><option value="manual">手动</option><option value="once">指定时间</option><option value="daily">每天</option><option value="weekly">每周</option><option value="interval">固定间隔</option></select></label><label>指定时间（北京时间）<input name="at" type="datetime-local"></label><label>开始时间（北京时间）<input name="clock" type="time"></label><label>间隔（分钟）<input name="interval" type="number" min="5"></label><label>运行窗口（分钟）<input name="duration" type="number" min="0"></label><div class="week form-wide actions"></div><p class="form-wide" role="status"></p><button type="submit" class="primary">保存调度</button></form>');
  const form=q(area,"form"), f=form.elements, current=j.schedule||{};
  f.mode.value=current.mode||"manual";f.clock.value=current.time||"02:00";
  f.interval.value=current.interval_minutes||60;f.duration.value=current.duration_minutes ?? 30;
  if(current.at) f.at.value=new Date(Date.parse(current.at)+8*3600000).toISOString().slice(0,16);
  for(let i=1;i<=7;i++){
    const day=i%7,label=el("label",undefined,"check"),input=el("input");
    input.type="checkbox";input.name="weekday";input.value=day;input.checked=(current.days||[]).includes(day);
    label.append(input,document.createTextNode("周"+["日","一","二","三","四","五","六"][day]));
    q(form,".week").append(label);
  }
  function fields(){
    f.at.parentElement.hidden=f.mode.value!=="once";
    f.clock.parentElement.hidden=!["daily","weekly"].includes(f.mode.value);
    f.interval.parentElement.hidden=f.mode.value!=="interval";
    f.duration.parentElement.hidden=f.mode.value==="manual" || j.mode==="full";
    q(form,".week").hidden=f.mode.value!=="weekly";
  }
  f.mode.addEventListener("change",fields);fields();
  form.addEventListener("submit",e=>{
    e.preventDefault();action(e.submitter,async()=>{
      await api(managed+"/jobs/"+j.id+"/schedule","POST",{
        mode:f.mode.value, at:f.at.value?f.at.value+":00+08:00":"",time:f.clock.value,
        interval_minutes:Number(f.interval.value), duration_minutes:j.mode==="full"?0:Number(f.duration.value),
        days:all(form,'input[name="weekday"]:checked').map(n=>Number(n.value))
      });
      by("dialog").close();await renderDetail(j.id);
    },err=>dialogError(area,err));
  });
}
function formatTime(iso) {
  if (!iso || iso.startsWith("0001")) return "—";
  return new Intl.DateTimeFormat("zh-CN",{dateStyle:"short",timeStyle:"short",timeZone:"Asia/Shanghai"}).format(new Date(iso));
}
function renderTaskLogs(j) {
  const view=el("section");
  const tools=el("div",undefined,"task-view-tools");
  const search=el("input");search.type="search";search.placeholder="输入日志关键字";search.setAttribute("aria-label","搜索执行日志");
  const status=el("p",undefined,"muted");status.setAttribute("role","status");
  const output=el("pre");output.tabIndex=0;output.setAttribute("aria-label","执行日志内容");
  let log="";
  function filter() {
    const term=search.value.trim().toLowerCase();
    const lines=term?log.split("\n").filter(line=>line.toLowerCase().includes(term)):[];
    output.textContent=term?lines.join("\n"):log;
    output.hidden=!output.textContent;
    status.textContent=!log?"暂无执行日志":term?`匹配 ${lines.length} 行`:"显示最近 32 KiB 日志";
  }
  const refresh=button("刷新日志",()=>load());
  function load() {
    return action(refresh,async()=>{
      status.textContent="正在读取执行日志…";
      const data=await api(managed+"/jobs/"+j.id+"/logs");
      log=data.log||"";
      filter();
    },err=>{status.textContent=err.message;});
  }
  search.addEventListener("input",filter);
  tools.append(search,refresh);
  view.append(el("h2","执行日志"),tools,status,output);
  output.hidden=true;
  void load();
  return view;
}
function addDiffs(target, rows) {
  for (const row of rows || []) {
    const box=el("article",undefined,"detail-block");
    const head=el("div",undefined,"panel-head diff-title");
    const failed=!row.target_missing&&(row.error||!row.source||!row.target);
    head.append(el("h3",row.table),resultPill(row.equal?"一致":failed?"核对失败":"有差异",row.equal?"good":failed?"error":"warn"));
    box.append(head);
    if(row.reasons?.length){
      const list=el("ul",undefined,"issue-list");
      for(const reason of row.reasons)list.append(el("li",reason));
      box.append(list);
    }
    if (row.note && !row.target_missing) box.append(el("p",row.note,"muted"));
    if(row.row_diffs?.length && !row.equal){
      const chips=el("div",undefined,"diff-chips");
      const diff=rowCountDiff(row);
      for(const [name,count,tone] of [["仅源端 "+diff.only_src,diff.only_src,"warn"],["仅目标端 "+diff.only_dst,diff.only_dst,"warn"],["值不同 "+diff.changed,diff.changed,"error"]]){
        if(count)chips.append(resultPill(name,tone));
      }
      if(chips.children.length)box.append(chips);
    }
    const grid=el("div",undefined,"diff-grid");
    for (const [title, value] of [["源端",row.source],["目标端",row.target]]) {
      const part=el("div");
      part.append(el("p",title,"muted"),el("pre",value||"—"));
      grid.append(part);
    }
    box.append(grid);
    if(row.schema_change)box.append(schemaChangePanel(row.table,row.schema_change));
    for(const d of row.row_diffs || []){
      const entry=el("div",undefined,"diff-grid");
      for(const [name,values] of [["仅源端",d.only_src],["仅目标端",d.only_dst],["值不同",d.changed]]){
        if(values?.length){
          const total=name==="仅源端"?d.counts?.only_src:name==="仅目标端"?d.counts?.only_dst:d.counts?.changed;
          const part=el("div",undefined,"row-diff-part");
          part.append(el("strong",name+" "+values.length+(total&&total!==values.length?" / "+total:"")));
          part.append(el("p",values.join(", "),"mono"));
          entry.append(part);
        }
      }
      if(d.note)entry.append(el("p",d.note,"muted"));
      box.append(entry);
    }
    target.append(box);
  }
}
function schemaChangePanel(table, change) {
  const panel=el("section",undefined,"schema-change");
  const header=el("div",undefined,"panel-head diff-title");
  header.append(el("h3","变更 SQL"));
  panel.append(header);
  if(change.sql?.length){
    const sql=el("textarea",undefined,"schema-sql");
    sql.value=change.sql.join("\n\n");
    sql.readOnly=true;
    sql.rows=Math.min(12,Math.max(3,sql.value.split("\n").length));
    sql.spellcheck=false;
    sql.setAttribute("aria-label",table+" 的目标端变更 SQL");
    const status=el("p",undefined,"muted");
    status.setAttribute("role","status");
    const copy=button("复制 SQL",async()=>{
      try{
        await navigator.clipboard.writeText(sql.value);
        status.textContent="已复制 SQL";
      }catch{
        sql.focus();
        sql.select();
        if(document.execCommand?.("copy")){
          copy.focus();
          status.textContent="已复制 SQL";
        }else{
          status.textContent="已选中 SQL，请手动复制";
        }
      }
    });
    copy.setAttribute("aria-label","复制 "+table+" 的变更 SQL");
    header.append(copy);
    panel.append(el("p","请审核后在目标库执行，再重新对比。","muted"),sql,status);
  }
  if(change.notes?.length){
    const notes=el("ul",undefined,"issue-list");
    for(const note of change.notes)notes.append(el("li",note));
    panel.append(notes);
  }
  return panel;
}
async function review(j) {
  const area=openDialog("结构差异审批",'<p role="status">正在对比源端和目标端结构…</p><div id="diff-results"></div><div class="actions"></div>');
  try {
    const result=await api(managed+"/jobs/"+j.id+"/review");
    const out=q(area,"#diff-results");
    q(area,"[role=status]").textContent=result.manual?"请通过 CloudDM 完成变更，然后重新校验。":result.compatible?"确认后将保留目标端兼容的独有列，并继续同步。":"确认后将修改目标表结构，然后继续数据同步。";
    if (result.pending) out.append(el("pre",result.pending.file+":"+result.pending.position+"\n"+result.pending.sql));
    addDiffs(out,result.changes);
    for (const stmt of result.sql || []) out.append(el("pre",stmt));
    if (user.admin) {
      const btn=button(result.manual?"已手动变更，校验并继续":result.compatible?"保留目标列并继续":"同步表结构并继续",()=>action(btn,async()=>{
        await api(managed+"/jobs/"+j.id+"/approve","POST",{key:result.key,manual:result.manual});
        by("dialog").close();await renderDetail(j.id);
      },error=>dialogError(area,error)),"primary");
      q(area,".actions").append(btn,button("重新对比",()=>review(j)));
    }
  } catch(e){dialogError(area,e);}
}
async function renderSources() {
  const area=section("数据源","登记连接并检查可用数据库。账号密码仅保存在后端。",
    user.admin ? button("＋ 添加数据源",()=>sourceDialog(),"primary") : undefined);
  sources=await api(managed+"/data-sources");
  if (page!=="sources") return;
  const {panel,body}=table(["数据源","类型","地址","账号","操作"]);
  for (const s of sources) {
    const row=body.insertRow();
    cell(row,s.name);cell(row,"MySQL");cell(row,el("code",s.address));cell(row,s.user);
    if(user.admin){
      const actions=el("div",undefined,"actions");
      actions.append(button("编辑",()=>sourceDialog(s)),button("删除",()=>deleteDataSource(s)));
      cell(row,actions);
    }else cell(row,"—");
  }
  if (!sources.length) panel.append(el("p","暂无已登记的数据源","empty"));
  area.append(panel);
}
function sourceDialog(existing) {
  const area=openDialog(existing?"编辑数据源":"添加 MySQL 数据源",'<form class="form-grid"><label class="form-wide">名称<input name="name" required maxlength="100"></label><label>IP 或 RDS 域名<input name="host" required></label><label>端口<input name="port" type="number" required min="1" max="65535" value="3306"></label><label>账号<input name="user" required autocomplete="off"></label><label>密码<input name="password" type="password" autocomplete="new-password" required></label><label class="check form-wide"><input name="tls" type="checkbox">启用 TLS 并校验证书</label><p class="form-wide" role="status"></p><div class="actions form-wide"><button type="button">测试连接</button><button type="submit" class="primary">保存数据源</button></div></form>');
  const form=q(area,"form");
  if (existing) {
    const pos=existing.address.lastIndexOf(":");
    form.elements.name.value=existing.name;form.elements.user.value=existing.user;
    form.elements.host.value=existing.address.slice(0,pos).replace(/^\[|\]$/g,"");
    form.elements.port.value=existing.address.slice(pos+1);
    form.elements.tls.checked=existing.tls;
  }
  const connect=(test,btn)=>action(btn,async()=>{
    if (!form.reportValidity()) return;
    const fields=Object.fromEntries(new FormData(form));
    await api(managed+"/data-sources"+(test?"/test":""),"POST",{...fields,port:Number(fields.port),tls:form.elements.tls.checked,kind:"mysql",id:existing?.id||""});
    if (test) q(area,"[role=status]").textContent="MySQL 连接成功";
    else {by("dialog").close();await renderSources();}
  },e=>dialogError(area,e));
  q(form,'button[type=button]').addEventListener("click",event=>connect(true,event.currentTarget));
  form.addEventListener("submit",event=>{event.preventDefault();connect(false,event.submitter);});
}
async function deleteDataSource(source) {
  if(!confirm("删除数据源后，使用它的未归档任务将无法继续。确认删除吗？"))return;
  await api(managed+"/data-sources/"+source.id,"DELETE");
  await renderSources();
  feedback("数据源已删除");
}
const roleNames={admin:"管理员",operator:"运维",viewer:"只读"};
const roleHelp={admin:"管理用户、数据源、通知及结构审批",operator:"创建、执行和调节任务",viewer:"查看任务及对比报告"};
async function renderAccounts(area){
  const anchor=area.lastElementChild;
  const users=await api("/api/settings/accounts");
  if(page!=="oidc"||!anchor.isConnected)return;
  const grid=table(["用户","来源","角色","最近登录","操作"]);
  const toolbar=el("div",undefined,"toolbar");
  const filter=el("input");filter.placeholder="搜索姓名或账号";filter.setAttribute("aria-label","搜索用户");
  const select=el("select");select.setAttribute("aria-label","按角色筛选");
  select.append(new Option("全部角色",""),...Object.entries(roleNames).map(([key,label])=>new Option(label,key)));
  const fields=el("div",undefined,"filters");fields.append(filter,select);toolbar.append(fields,el("small",users.length+" 位用户","muted"));
  grid.panel.prepend(toolbar);
  function apply(){
    grid.body.replaceChildren();
    const query=filter.value.trim().toLowerCase();
    const list=users.filter(u=>(!select.value||u.role===select.value)&&[u.name,u.username,u.subject].some(s=>s?.toLowerCase().includes(query)));
    for(const u of list){
      const row=grid.body.insertRow();
      const identity=el("div",undefined,"member");
      const avatar=el("span",Array.from(u.name||u.username||"?")[0],"member-avatar");
      avatar.setAttribute("aria-hidden","true");
      const names=el("div");names.append(el("strong",u.name),el("small",u.username || u.subject || "SSH 恢复账号","muted"));
      identity.append(avatar,names);cell(row,identity);
      cell(row,u.id==="local"?"本地":"Passport");
      const role=el("span",roleNames[u.role]||u.role,"role-pill");role.dataset.role=u.role;cell(row,role);
      cell(row,formatTime(u.last_login),u.changed_at?"最近授权 "+formatTime(u.changed_at):undefined);
      const controls=el("div",undefined,"table-actions");
      if(u.id==="local" && user.subject==="local:admin") {
        controls.append(button("修改密码",()=>passwordDialog(),"text-button"));
      } else if(u.id!=="local" && !(user.subject===u.subject&&user.subject!=="local:admin")) {
        controls.append(button("调整角色",()=>accountDialog(u),"text-button"));
        controls.append(button("删除",()=>deleteAccount(u),"text-button danger"));
      }
      cell(row,controls.children.length?controls:"—");
    }
    if(!list.length){const td=grid.body.insertRow().insertCell();td.colSpan=5;td.className="empty";td.textContent="没有匹配的用户";}
  }
  filter.addEventListener("input",apply);select.addEventListener("change",apply);apply();
  area.append(grid.panel);
  if(users.every(u=>u.id==="local"))area.append(el("p","暂无 Passport 用户。启用单点登录后，让用户先登录一次，再为其分配角色。","settings-hint"));
}

async function deleteAccount(account) {
  if(!confirm("删除授权后，该 Passport 用户再次登录会恢复为只读。确认删除吗？"))return;
  await api("/api/settings/accounts/"+account.id,"DELETE");
  await navigate("oidc");
  feedback("用户授权已删除");
}

function passwordDialog(){
  const area=openDialog("修改本地管理员密码",'<form class="password-form"><label>当前密码<input name="current_password" type="password" autocomplete="current-password" required></label><label>新密码<input name="new_password" type="password" autocomplete="new-password" minlength="12" maxlength="128" required></label><label>确认新密码<input name="confirm_password" type="password" autocomplete="new-password" minlength="12" maxlength="128" required></label><p class="muted">新密码至少 12 位。修改后立即生效。</p><p role="status"></p><div class="dialog-actions"><button type="button">取消</button><button type="submit" class="primary">修改密码</button></div></form>',"compact");
  q(area,'button[type=button]').addEventListener("click",()=>by("dialog").close());
  q(area,"form").addEventListener("submit",e=>{
    e.preventDefault();
    const form=e.currentTarget;
    if(form.elements.new_password.value!==form.elements.confirm_password.value){
      const notice=q(area,"[role=status]");
      notice.textContent="两次输入的新密码不一致";
      notice.className="form-error";
      return;
    }
    action(e.submitter,async()=>{
      await api("/api/settings/local-password","POST",{
        current_password:form.elements.current_password.value,
        new_password:form.elements.new_password.value
      });
      by("dialog").close();
      await navigate("oidc");
      feedback("本地管理员密码已修改");
    },err=>dialogError(area,err));
  });
}
function accountDialog(account){
  const area=openDialog("调整用户角色",'<form><p class="muted" id="account-target"></p><div id="role-choices"></div><p role="status"></p><button class="primary" type="submit">保存角色</button></form>');
  q(area,"#account-target").textContent=account.name+" · "+(account.username||account.subject);
  for(const role of ["viewer","operator","admin"]){
    const choice=el("label",undefined,"check role-option");
    const input=el("input");input.type="radio";input.name="role";input.value=role;input.checked=account.role===role;
    const text=el("div");text.append(el("strong",roleNames[role]),el("small",roleHelp[role],"muted"));
    choice.append(input,text);q(area,"#role-choices").append(choice);
  }
  q(area,"form").addEventListener("submit",e=>{
    e.preventDefault();
    const role=new FormData(e.currentTarget).get("role");
    action(e.submitter,async()=>{
      await api("/api/settings/accounts/"+account.id+"/role","POST",{role});
      by("dialog").close();await navigate("oidc");feedback("用户角色已更新");
    },err=>dialogError(area,err));
  });
}

async function renderNotifications(){
  const area=section("钉钉通知","向指定群机器人发送复制和数据库对比报告。");
  const c=await api("/api/settings/dingtalk");
  if(page!=="notify")return;
  const layout=el("div",undefined,"notification-grid");
  const settings=el("div",undefined,"panel panel-body");const preview=el("div",undefined,"panel panel-body report-preview");
  html(settings,'<h2>群机器人</h2><form class="form-grid"><label class="form-wide">Webhook<input name="webhook" type="password" autocomplete="new-password" placeholder="https://oapi.dingtalk.com/robot/send?access_token=…"></label><label class="form-wide">加签密钥<input name="secret" type="password" autocomplete="new-password" placeholder="SEC…"></label><label class="check form-wide"><input type="checkbox" name="enabled">启用自动通知</label><label class="check"><input type="checkbox" name="compare">数据和结构对比</label><label class="check"><input type="checkbox" name="replication">复制完成、失败和窗口结束</label><p class="form-wide" role="status"></p><div class="actions form-wide"><button type="button">发送测试消息</button><button type="submit" class="primary">保存设置</button></div></form>');
  html(preview,'<h2>消息预览</h2><article><h3>gocdc · 数据对比发现差异</h3><p><strong>结论</strong> · 发现差异</p><p><strong>任务</strong> · 预发数据核对</p><h4>核对结果</h4><ul><li>一致 2 张 · 差异 1 张</li><li><strong>orders</strong> · 行数不同（源 120 / 目标 118）</li></ul><p class="preview-link">打开管理台查看详情</p></article>');
  const f=q(settings,"form");
  for(const key of ["enabled","compare","replication"])f.elements[key].checked=c[key];
  if(c.configured)for(const key of ["webhook","secret"])f.elements[key].placeholder="已配置 · 留空保留";
  function send(verb,btn){action(btn,async()=>{
    const data={webhook:f.elements.webhook.value.trim(),secret:f.elements.secret.value.trim()};
    for(const key of ["enabled","compare","replication"])data[key]=f.elements[key].checked;
    await api("/api/settings/dingtalk/"+verb,"POST",data);
    if(verb==="save"){await renderNotifications();feedback("钉钉设置已保存");}
    else {const n=q(settings,"[role=status]");n.className="form-wide";n.textContent="钉钉已确认接收测试消息";}
  },err=>dialogError(settings,err));}
  q(f,'button[type=button]').addEventListener("click",e=>send("test",e.currentTarget));
  f.addEventListener("submit",e=>{e.preventDefault();send("save",e.submitter);});
  layout.append(settings,preview);area.append(layout);
  const panel=table(["通知标题","发送状态","产生时间","操作"]);
  const state={pending:"待发送",sending:"发送中",sent:"钉钉已接收",failed:"发送失败",cancelled:"已取消",unknown:"结果未知"};
  for(const item of c.history||[]){
    const row=panel.body.insertRow();cell(row,item.title);cell(row,state[item.state]||item.state);cell(row,formatTime(item.at));
    cell(row,button("删除",()=>deleteNotification(item),"text-button danger"));
  }
  area.append(el("h2","通知记录","section-title"),panel.panel);
  if(!c.history?.length)panel.panel.append(el("p","暂无自动通知记录","empty"));
}

async function deleteNotification(item) {
  if(!confirm("删除后这条钉钉通知记录无法恢复。确认删除吗？"))return;
  await api("/api/settings/dingtalk/"+item.id,"DELETE");
  await renderNotifications();
  feedback("通知记录已删除");
}

async function renderOIDC(view="users") {
  const area=section("登录与权限","通过 Passport 登录的用户会自动加入列表，默认只读。");
  const tabs=el("nav",undefined,"settings-tabs");
  tabs.setAttribute("aria-label","登录与权限");
  const tabItems=[["users","用户授权"],["oidc","Passport 配置"]];
  for(const [key,label] of tabItems){
    const tab=button(label,()=>renderOIDC(key).catch(err=>feedback(err.message,true)));
    tab.setAttribute("aria-current",key===view?"page":"false");tabs.append(tab);
  }
  area.append(tabs);
  if(view==="users"){await renderAccounts(area);return;}
  const c=await api("/api/settings/oidc");
  if(page!=="oidc" || !tabs.isConnected)return;
  const panel=el("section",undefined,"panel panel-body");
  html(panel,'<form class="form-grid"><label>Passport Issuer<input name="issuer" type="url" required></label><label>Client ID<input name="client_id" required></label><label class="form-wide">Client Secret<input name="secret" type="password" autocomplete="new-password"></label><label class="check form-wide"><input name="enabled" type="checkbox">启用 Passport 登录</label><p class="form-wide muted" id="callback"></p><p class="form-wide" role="status"></p><div class="actions form-wide"><button type="button">测试 Discovery</button><button type="submit" class="primary">保存并应用</button></div></form>');
  const f=q(panel,"form");
  for (const name of ["issuer","client_id"]) f.elements[name].value=c[name]||"";
  f.elements.enabled.checked=c.enabled;
  if(c.has_secret)f.elements.secret.placeholder="已配置。留空保留当前密码";
  q(panel,"#callback").textContent="登录回调 "+c.origin+"/auth/oidc/callback";
  const apply=(verb,btn)=>action(btn,async()=>{
    if((verb==="test"||f.elements.enabled.checked)&&!f.reportValidity())return;
    const d=Object.fromEntries(new FormData(f));d.enabled=f.elements.enabled.checked;
    await api("/api/settings/oidc/"+verb,"POST",d);
    q(panel,"[role=status]").textContent=verb==="test"?"Discovery 校验通过":"已保存。角色可在用户授权页管理。";
    if(verb==="save")f.elements.secret.value="";
  },e=>dialogError(panel,e));
  q(f,'button[type=button]').addEventListener("click",e=>apply("test",e.currentTarget));
  f.addEventListener("submit",e=>{e.preventDefault();apply("save",e.submitter);});
  area.append(panel);
}
async function wizard(kind,replication) {
  const comparing=Boolean(kind);
  const area=openDialog(comparing?(kind==="schema"?"新建结构对比":"新建数据对比"):"新建复制任务",'<p role="status">正在加载数据源…</p>');
  const loading=q(area,"[role=status]");
  let availableSources;
  try {availableSources=await api(managed+"/data-sources");}
  catch(e){if(loading.isConnected)dialogError(area,e);return;}
  if(!loading.isConnected || !by("dialog").open)return;
  if(availableSources.length<2){
    q(area,"[role=status]").textContent="请先登记两个不同的 MySQL 数据源。";
    area.append(button("前往数据源",()=>{by("dialog").close();navigate("sources");},"primary"));
    return;
  }
  html(area,'<div class="steps"><span>数据源与库表</span><span>执行配置</span><span>检查并提交</span></div><form><div class="step form-grid"><label class="form-wide">名称<input name="name" maxlength="60" required></label><label>源数据源<select name="source_id" required></select></label><label>目标数据源<select name="target_id" required></select></label><label class="form-wide">数据库<select name="schema" required></select></label><div class="form-wide scope-picker"><label>搜索表<input name="search" type="search" placeholder="输入表名筛选"></label><p id="selection-count" class="selection-count" aria-live="polite">已选 0 张表</p></div><div class="form-wide options" aria-label="选择要同步的表"></div></div><div class="step form-grid" hidden><label class="form-wide">复制类型<select name="mode"><option value="full-incremental">全量 + 增量</option><option value="full">仅全量</option><option value="incremental">仅增量</option></select></label><label class="position">Binlog 文件<input name="file" placeholder="mysql-bin.000001"></label><label class="position">Binlog 位置<input name="position" type="number" min="4" placeholder="4"></label><label>全量读取限速 MiB/s<input name="read_mib" type="number" min="0" max="500" value="10"></label><label>全量导入限速 MiB/s<input name="write_mib" type="number" min="0" max="500" value="10"></label><label>增量目标写并发<input name="write_concurrency" type="number" min="1" max="16" value="1"></label><label>执行计划<select name="schedule"><option value="manual">手动启动</option><option value="once">指定时间</option><option value="daily">每天</option><option value="weekly">按星期</option><option value="interval">固定间隔</option></select></label><label class="at">启动时间（北京时间）<input name="at" type="datetime-local"></label><label class="clock">每天开始时间（北京时间）<input name="clock" type="time" value="02:00"></label><label class="interval">间隔（分钟）<input name="interval" type="number" min="5" max="10080" value="60"></label><label class="duration">运行窗口（分钟）<input name="duration" type="number" min="0" max="1440" value="30"></label><div class="week form-wide actions" aria-label="选择执行星期"></div><label class="check form-wide replace"><input type="checkbox" name="replace_full">覆盖目标同名表（全量导入后原子换表）</label><label class="check form-wide"><input type="checkbox" name="ddl_review" checked>源库表结构变化时等待审批（关闭后跳过源端 DDL）</label><p class="form-wide muted">全量使用单个一致性快照读取会话。吞吐限制按任务逻辑流量计算。0 表示不限速。</p></div><div class="step" hidden><div id="confirmation"></div><div class="form-grid" id="compare-config" hidden><label>主键分桶宽度<input name="compare_chunk" type="number" min="1" max="100000" value="5000"></label><label>分桶读间隔（毫秒）<input name="compare_delay_ms" type="number" min="0" max="1000" value="25"></label></div></div><p role="status" class="form-wide"></p><footer class="actions"><button id="back-step" type="button">返回</button><button id="advance" type="submit" class="primary">下一步</button></footer></form>');
  const form=q(area,"form"), f=form.elements, steps=all(area,".step"), markers=all(area,".steps span");
  let step=0, data, selected=new Set(), catalogVersion=0;
  for(const select of [f.source_id,f.target_id]){
    select.append(new Option("请选择",""));
    for(const s of availableSources)select.append(new Option(s.name+" · "+s.address,s.id));
  }
  for(let day=1;day<=7;day++){
    const label=el("label",undefined,"check");
    const input=el("input");input.type="checkbox";input.name="weekday";input.value=day%7;
    label.append(input,document.createTextNode("周"+["日","一","二","三","四","五","六"][day%7]));
    q(form,".week").append(label);
  }
  const updateFields=()=>{
    const mode=f.mode.value,s=f.schedule.value;
    all(form,".position").forEach(node=>node.hidden=mode!=="incremental");
    q(form,".at").hidden=s!=="once";
    q(form,".clock").hidden=!(s==="daily"||s==="weekly");
    q(form,".week").hidden=s!=="weekly";
    q(form,".interval").hidden=s!=="interval";
    q(form,".duration").hidden=s==="manual" || mode==="full";
    q(form,".replace").hidden=mode!=="full";
  };
  const setStep=n=>{
    step=n;steps.forEach((node,i)=>node.hidden=i!==step);
    markers.forEach((node,i)=>{
      const current=i===step;
      node.classList.toggle("current",current);
      if(current)node.setAttribute("aria-current","step");
      else node.removeAttribute("aria-current");
    });
    q(area,"#back-step").hidden=step===0;
    q(area,"#compare-config").hidden=step!==2||kind!=="data";
    q(area,"#advance").textContent=step===2?(comparing?"开始对比":"创建任务"):"下一步";
    q(area,"[role=status]").textContent="";
    q(area,"[role=status]").className="form-wide";
  };
  const optionBox=q(form,".options");
  const visibleTables=()=>all(optionBox,"label[data-table] input").filter(input=>!input.parentElement.hidden);
  const updateSelection=()=>{
    q(area,"#selection-count").textContent=`已选 ${selected.size} 张表`;
    const selectAll=q(optionBox,".select-visible");
    if(!selectAll)return;
    const visible=visibleTables();
    const checked=visible.filter(input=>input.checked).length;
    selectAll.disabled=visible.length===0;
    selectAll.checked=visible.length>0&&checked===visible.length;
    selectAll.indeterminate=checked>0&&checked<visible.length;
  };
  const filterTables=()=>{
    const term=f.search.value.trim().toLowerCase();
    all(optionBox,"label[data-table]").forEach(node=>node.hidden=!node.dataset.table.toLowerCase().includes(term));
    updateSelection();
  };
  const loadCatalog=async()=>{
    const version=++catalogVersion;
    q(form,"[role=status]").textContent="";
    q(form,"[role=status]").className="form-wide";
    f.schema.replaceChildren(new Option("请选择","")); optionBox.replaceChildren();selected=new Set();updateSelection();
    if(!f.source_id.value||!f.target_id.value||f.source_id.value===f.target_id.value)return;
    const [a,b]=await Promise.all([f.source_id.value,f.target_id.value].map(id=>api(managed+"/data-sources/"+id+"/catalog")));
    if(version!==catalogVersion || !form.isConnected)return;
    for(const db of a.filter(x=>b.includes(x)))f.schema.append(new Option(db,db));
    if(f.schema.options.length===1)q(area,"[role=status]").textContent="两端暂无同名且可见的许可数据库。";
  };
  const showCatalogError=err=>{if(form.isConnected && by("dialog").open)dialogError(area,err);};
  for(const node of [f.source_id,f.target_id])node.addEventListener("change",()=>loadCatalog().catch(showCatalogError));
  async function loadTables(checkedTables=[]) {
    const version=++catalogVersion;
    q(form,"[role=status]").textContent="";
    q(form,"[role=status]").className="form-wide";
    selected=new Set();optionBox.replaceChildren();updateSelection();
    if(!f.schema.value)return;
    try {
      const list=await api(managed+"/data-sources/"+f.source_id.value+"/catalog?schema="+encodeURIComponent(f.schema.value));
      if(version!==catalogVersion || !form.isConnected)return;
      const checked=new Set(checkedTables);
      const head=el("label");const selectAll=el("input",undefined,"select-visible");selectAll.type="checkbox";
      selectAll.addEventListener("change",()=>{
        for(const input of visibleTables()){
          input.checked=selectAll.checked;
          if(input.checked)selected.add(input.value);else selected.delete(input.value);
        }
        updateSelection();
      });
      head.append(selectAll,document.createTextNode("选择当前筛选结果"));
      optionBox.append(head);
      for(const t of list) {
        const label=el("label");
        label.dataset.table=t.name;
        const input=el("input");input.type="checkbox";input.value=t.name;
        input.checked=checked.has(t.name);
        if(input.checked)selected.add(t.name);
        input.addEventListener("change",()=>{
          if(input.checked)selected.add(t.name);else selected.delete(t.name);
          updateSelection();
        });
        label.append(input,el("span",t.name),el("small",t.primary_key?("主键 "+t.primary_key):"无主键"));
        optionBox.append(label);
      }
      if(!list.length)optionBox.append(el("p","没有可选择的表","empty"));
      if(checked.size>selected.size)q(form,"[role=status]").textContent=`有 ${checked.size-selected.size} 张任务表在源端不可选，请核对本次对比范围。`;
      filterTables();
    } catch(e){if(version===catalogVersion)showCatalogError(e);}
  }
  f.schema.addEventListener("change",()=>loadTables());
  f.search.addEventListener("input",filterTables);
  for(const input of [f.mode,f.schedule])input.addEventListener("change",updateFields);
  q(area,"#back-step").addEventListener("click",()=>setStep(comparing?0:step-1));
  const reviewRequest=()=>{
    const mode=comparing?"full":f.mode.value;
    const schedule=comparing?{mode:"manual"}:{
      mode:f.schedule.value,at:f.at.value?f.at.value+":00+08:00":"",time:f.clock.value,
      interval_minutes:Number(f.interval.value),duration_minutes:mode==="full"?0:Number(f.duration.value),
      days:all(form,'input[name="weekday"]:checked').map(node=>Number(node.value))
    };
    return {name:f.name.value,source_id:f.source_id.value,target_id:f.target_id.value,schema:f.schema.value,tables:[...selected],
      mode,file:mode==="incremental"?f.file.value:"",position:mode==="incremental"?Number(f.position.value):0,ddl_review:f.ddl_review.checked,replace_full:!comparing&&mode==="full"&&f.replace_full.checked,
      schedule,read_mib:Number(f.read_mib.value),write_mib:Number(f.write_mib.value),write_concurrency:Number(f.write_concurrency.value)};
  };
  form.noValidate=true;
  form.addEventListener("submit",e=>{
    e.preventDefault();
    action(e.submitter,async()=>{
      if(step===0){
        for(const input of [f.name,f.source_id,f.target_id,f.schema])if(!input.reportValidity())return;
        if(f.source_id.value===f.target_id.value)throw new Error("源端和目标端必须使用不同的数据源。");
        if(selected.size===0)throw new Error("请至少选择一张表。");
        if(!comparing){setStep(1);return;}
      }
      if(step!==2){
        const reviewingStep=step;
        const request=reviewRequest();
        const source=f.source_id.selectedOptions[0].textContent;
        const destination=f.target_id.selectedOptions[0].textContent;
        let checks=[];
        if(!comparing)checks=await api(managed+"/preflight","POST",request);
        if(!form.isConnected || !by("dialog").open || step!==reviewingStep)return;
        data=request;
        const out=q(area,"#confirmation");
        const fields=[["名称",data.name],["类型",comparing?(kind==="schema"?"结构对比":"数据对比"):modes[data.mode]],
          ["数据库",data.schema],[`已选 ${data.tables.length} 张表`,data.tables.join("、")]];
        if(!comparing){
          fields.push(["调度",scheduleLabel(data.schedule)]);
          if(data.mode!=="incremental")fields.push(["目标同名表",data.replace_full?"原子覆盖":"存在时停止"]);
        }
        out.replaceChildren(taskRoute(source,destination),factGrid(fields));
        if(data.replace_full)out.append(el("p","任务运行后会替换目标端同名表及其数据。","replace-notice"));
        for(const check of checks)out.append(el("p",check,"subtext"));
        setStep(2);return;
      }
      if(comparing){
        q(area,"[role=status]").textContent="正在读取两端数据，请等待…";
        data.compare_chunk=Number(f.compare_chunk.value);data.compare_delay_ms=Number(f.compare_delay_ms.value);
        const run=await api(managed+"/comparisons","POST",{kind,spec:data});
        by("dialog").close();
        return navigate("compare",run.id);
      }
      const job=await api(managed+"/jobs","POST",data);
      by("dialog").close();navigate("tasks",job.id);
    },err=>dialogError(area,err));
  });
  if(comparing)markers[1].hidden=true;
  updateFields();setStep(0);
  if(replication){
    const suffix=kind==="schema"?" · 结构对比":" · 数据对比";
    let name="";
    for(const character of replication.name){
      if(name.length+character.length+suffix.length>f.name.maxLength)break;
      name+=character;
    }
    f.name.value=name+suffix;
    f.source_id.value=replication.source_id;
    f.target_id.value=replication.target_id;
    const fields=[f.source_id,f.target_id,f.schema];
    for(const field of fields)field.disabled=true;
    await action(q(form,"#advance"),async()=>{
      await loadCatalog();
      if(!form.isConnected || !by("dialog").open)return;
      if(f.source_id.value!==replication.source_id || f.target_id.value!==replication.target_id){
        q(form,"[role=status]").textContent="任务的原数据源不可用或已更改，请核对后选择。";
        return;
      }
      f.schema.value=replication.schema;
      if(f.schema.value)await loadTables(replication.tables);
      else q(form,"[role=status]").textContent="两端当前看不到任务的数据库，请核对后选择。";
    },showCatalogError);
    for(const field of fields)field.disabled=false;
  }
}
function resultPill(text,tone){
  const node=el("span",text,"result-pill");
  node.dataset.tone=tone;
  return node;
}
function comparisonResult(r){
  if(r.state==="failed" || r.state==="interrupted")return ["执行失败","error"];
  if(r.state!=="completed")return [labels[r.state]||r.state,"neutral"];
  const s=r.summary;
  if(!s)return ["结果待读取","neutral"];
  if(s.errors)return ["核对失败","error"];
  if(s.different)return ["发现差异","warn"];
  return ["全部一致","good"];
}
function rowCountDiff(row) {
  const counts={only_src:0,only_dst:0,changed:0};
  for(const diff of row.row_diffs||[]){
    if(diff.counts) {
      counts.only_src += diff.counts.only_src || 0;
      counts.only_dst += diff.counts.only_dst || 0;
      counts.changed += diff.counts.changed || 0;
    } else {
      counts.only_src += diff.only_src?.length || 0;
      counts.only_dst += diff.only_dst?.length || 0;
      counts.changed += diff.changed?.length || 0;
    }
  }
  return counts;
}
function comparisonVisual(run,rows) {
  const visual=el("div",undefined,"comparison-visual");
  const s=run.summary, total=(s?.equal||0)+(s?.different||0)+(s?.errors||0);
  if(s && total) {
    const metrics=el("div",undefined,"comparison-metrics");
    for(const [label,count,tone] of [["一致",s.equal,"good"],["不一致",s.different,"warn"],["核对失败",s.errors,"error"]]){
      const item=el("div",undefined,"comparison-metric "+tone);
      item.append(el("strong",String(count)),el("span",label));
      metrics.append(item);
    }
    const bar=el("div",undefined,"comparison-bar");
    bar.setAttribute("role","img");
    bar.setAttribute("aria-label",`一致 ${s.equal} 张，不一致 ${s.different} 张，核对失败 ${s.errors} 张`);
    for(const [count,tone] of [[s.equal,"good"],[s.different,"warn"],[s.errors,"error"]]){
      if(!count)continue;
      const segment=el("span",undefined,"bar-segment "+tone);
      segment.style.width=(count/total*100)+"%";
      bar.append(segment);
    }
    const legend=el("div",undefined,"comparison-legend");
    for(const [label,count,tone] of [["一致",s.equal,"good"],["不一致",s.different,"warn"],["核对失败",s.errors,"error"]]){
      const item=el("span",undefined,"legend-item");
      item.append(el("i",undefined,"legend-dot "+tone),document.createTextNode(label+" "+count));
      legend.append(item);
    }
    visual.append(metrics,bar,legend);
  }
  if(run.kind==="data") {
    const totals=rows.reduce((acc,row)=> {
      const value=rowCountDiff(row);
      acc.only_src+=value.only_src;acc.only_dst+=value.only_dst;acc.changed+=value.changed;return acc;
    },{only_src:0,only_dst:0,changed:0});
    const buckets=el("div",undefined,"difference-buckets");
    for(const [label,count,tone,hint] of [
      ["仅源端",totals.only_src,"warn","目标端缺失"],
      ["仅目标端",totals.only_dst,"warn","源端缺失"],
      ["值不同",totals.changed,"error","主键相同但内容不同"]
    ]){
      const item=el("div",undefined,"difference-bucket "+tone);
      item.append(el("strong",String(count)),el("span",label),el("small",hint));
      buckets.append(item);
    }
    visual.append(el("h2","已定位行差异","section-title"),buckets);
  }
  const map=el("div",undefined,"consistency-map");
  const consistent=el("div",undefined,"consistency-column good");
  const inconsistent=el("div",undefined,"consistency-column bad");
  consistent.append(el("h3","一致对象"));
  inconsistent.append(el("h3","不一致对象"));
  for(const row of rows){
    const error=row.error||(!row.source&&!row.target);
    const target=(row.equal?consistent:inconsistent).querySelector("ul")||(()=> {
      const list=el("ul",undefined,"object-list");(row.equal?consistent:inconsistent).append(list);return list;
    })();
    const item=el("li",undefined,row.equal?"consistent-item":"inconsistent-item");
    item.append(el("strong",row.table));
    const reason=row.reasons?.[0] || (error?"源端或目标端核对失败":row.equal?"结构或数据一致":"存在差异");
    item.append(el("small",reason));
    target.append(item);
  }
  for(const column of [consistent,inconsistent])if(!column.querySelector("ul"))column.append(el("p","无","empty"));
  map.append(consistent,inconsistent);
  visual.append(el("h2","一致性分布","section-title"),map);
  return visual;
}
async function renderCompare() {
  const actions=el("div",undefined,"actions");
  if(user.operator)actions.append(button("新建结构对比",()=>wizard("schema")),button("新建数据对比",()=>wizard("data"),"primary"));
  const area=section("数据库对比","查看每次核对的结论和具体差异。",actions);
  const runs=await api(managed+"/comparisons");
  if(page!=="compare"||comparisonID)return;
  const {panel:history,body}=table(["对比任务","连接方向","核对结论","问题对象","发起时间","操作"]);
  const toolbar=el("div",undefined,"toolbar");
  const select=el("select");
  select.setAttribute("aria-label","筛选核对结论");
  select.append(new Option("所有结论",""),new Option("发现差异","warn"),new Option("核对失败","error"),new Option("全部一致","good"));
  const filterGroup=el("div");filterGroup.append(select);
  toolbar.append(filterGroup,button("刷新",()=>navigate("compare")));history.prepend(toolbar);
  function filter(){
    body.replaceChildren();
    for(const r of runs){
      const [label,tone]=comparisonResult(r);
      if(select.value && tone!==select.value)continue;
      const tr=body.insertRow();
      cell(tr,button(r.name,()=>navigate("compare",r.id),"name-button"),(r.kind==="data"?"数据对比":"结构对比")+" · "+r.schema);
      cell(tr,r.source+" → "+r.target);
      const stats=r.summary;
      cell(tr,resultPill(label,tone),stats?("一致 "+stats.equal+" · 差异 "+stats.different+" · 失败 "+stats.errors):undefined);
      const problems=el("div",undefined,"issue-preview");
      for(const issue of stats?.preview?.slice(0,2)||[]){
        const line=el("div");line.append(el("strong",issue.table+" "),document.createTextNode(issue.reason));problems.append(line);
      }
      const rest=(stats?.different||0)+(stats?.errors||0)-problems.children.length;
      if(rest>0)problems.append(el("small","另有 "+rest+" 张表","muted"));
      if(!problems.children.length)problems.append(el("span",r.error||"—","muted"));
      const compareActions=el("div",undefined,"table-actions");
      if(user.operator && r.state!=="running"){
        const remove=button("删除",()=>action(remove,()=>deleteComparison(r)),"text-button danger");
        compareActions.append(remove);
      }
      cell(tr,problems);cell(tr,formatTime(r.created_at));cell(tr,compareActions);
    }
    if(!body.rows.length){const td=body.insertRow().insertCell();td.colSpan=6;td.className="empty";td.textContent="没有匹配的对比记录";}
  }
  select.addEventListener("change",filter);filter();area.append(history);
}
async function renderComparisonDetail(id) {
  const run=await api(managed+"/comparisons/"+id);
  if(page!=="compare"||comparisonID!==id)return;
  const rows=run.rows||[], summary=run.summary;
  const [label,tone]=comparisonResult(run);
  const area=section(run.name,run.error||(run.state==="running"?"正在读取两端数据，离开页面后仍会继续。":label),button("返回对比记录",()=>navigate("compare")));
  const p=el("div",undefined,"panel panel-body");p.dataset.runState=run.state;
  if(summary)p.append(comparisonVisual(run,rows));
  p.append(factGrid([["数据库",run.schema],["对比结论",label],["源端",run.source],["目标端",run.target],["开始",formatTime(run.created_at)],["结束",formatTime(run.finished_at)]]));
  if(run.state==="completed"){
    const control=el("div",undefined,"actions results-actions");
    const search=el("input");search.type="search";search.placeholder="搜索表名";search.setAttribute("aria-label","搜索对比对象");
    const filter=el("select");filter.setAttribute("aria-label","筛选表结果");
    filter.append(new Option("仅看问题","issues"),new Option("全部表","all"),new Option("仅一致","equal"));
    filter.value=rows.some(row=>!row.equal)?"issues":"all";
    const report=el("div");
    const show=()=>{
      report.replaceChildren();
      const term=search.value.trim().toLowerCase();
      const visible=rows.filter(row=>row.table.toLowerCase().includes(term) &&
        (filter.value==="all"||(filter.value==="issues"?!row.equal:row.equal)));
      if(visible.length)addDiffs(report,visible);
      else report.append(el("p","没有符合条件的表","empty"));
    };
    search.addEventListener("input",show);
    filter.addEventListener("change",show);
    control.append(search,filter,button("导出 JSON",()=>{
      const url=URL.createObjectURL(new Blob([JSON.stringify(run,null,2)],{type:"application/json"}));
      const a=el("a");a.href=url;a.download="comparison-"+id+".json";a.click();
      setTimeout(()=>URL.revokeObjectURL(url),1000);
    }));
    p.append(control,report);show();
  }
  area.append(p);
}
async function navigate(next,id="",view="overview"){
  page=next;detailID=next==="tasks"?id:"";comparisonID=next==="compare"?id:"";detailView=view;feedback("");
  const query=new URLSearchParams();
  if(id)query.set(next==="compare"?"comparison":"task",id);
  if(detailID && detailView!=="overview")query.set("view",detailView);
  history.replaceState(null,"",query.size?"/?"+query:"/");
  by("breadcrumb").textContent=pages[next]+(id?" / 任务详情":"");
  for(const n of all(by("navigation"),"button"))n.setAttribute("aria-current",n.dataset.page===next?"page":"false");
  try{
    if(next==="tasks")await(id?renderDetail(id):renderTasks());
    if(next==="sources")await renderSources();
    if(next==="compare")await (id?renderComparisonDetail(id):renderCompare());
    if(next==="oidc")await renderOIDC();
    if(next==="notify")await renderNotifications();
  } catch(e){feedback(e.message,true);}
}
async function start(){
  try {
    user=await api("/api/session");
    by("gate").hidden=true;by("shell").hidden=false;
    by("identity").textContent=user.name+" · "+(user.admin?"管理员":user.operator?"运维":"只读");
    by("oidc-nav").hidden=!user.admin;by("notify-nav").hidden=!user.admin;
    const query=new URLSearchParams(location.search);
    const report=query.get("comparison"), task=query.get("task");
    if(/^job-[a-f0-9]{20}$/.test(report||""))await navigate("compare",report);
    else if(/^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$/.test(task||""))await navigate("tasks",task,query.get("view")||"overview");
    else await navigate("tasks");
  } catch(e){
    by("local").hidden=e.login!=="local";
    by("passport").hidden=e.status!==401||e.login==="local";
    by("gate-status").textContent=e.status===401?"":e.message;
  }
}
by("local").addEventListener("submit",e=>{
  e.preventDefault();const form=e.currentTarget;
  action(e.submitter,async()=>{
    await api("/auth/local/login","POST",new URLSearchParams(new FormData(form)));
    form.elements.password.value="";await start();
  },err=>{by("gate-status").textContent=err.message;form.elements.password.select();});
});
by("logout").addEventListener("click",async()=>{try{await api("/auth/logout","POST",{});location.reload();}catch(e){feedback(e.message,true);}});
by("close-dialog").addEventListener("click",()=>by("dialog").close());
by("navigation").addEventListener("click",e=>{const target=e.target.closest("button[data-page]");if(target)navigate(target.dataset.page);});
setInterval(()=>{
  if(document.hidden||by("dialog").open)return;
  if(detailID&&page==="tasks"&&detailView==="overview"&&!by("content").contains(document.activeElement))renderDetail(detailID,true).catch(()=>{});
  if(comparisonID&&page==="compare"&&q(by("content"),"[data-run-state=running]"))renderComparisonDetail(comparisonID).catch(()=>{});
},5000);
void start();
