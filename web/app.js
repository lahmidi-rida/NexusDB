const $ = id => document.getElementById(id)
const historyRows = []
let nodes=[],leader,op='put',busy=false
function add(parent,tag,text,cls=''){
  const el=document.createElement(tag)
  el.textContent=text
  el.className=cls
  parent.append(el)
  return el
}
function log(message){
  const now=new Date()
  historyRows.push({at:now.toISOString(),message})
  if(historyRows.length>500)historyRows.shift()
  const row=document.createElement('div')
  row.className='event'
  add(row,'time',now.toLocaleTimeString())
  add(row,'span',message)
  $('events').prepend(row)
  if($('events').children.length>50)$('events').lastChild.remove()
}
async function request(path,data){
  const options=data?{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(data)}:{}
  const response=await fetch(path,{...options,signal:AbortSignal.timeout(5000)})
  const result=await response.json()
  if(!response.ok||result.error)throw Error(result.error||'Request failed')
  return result
}
const nameOf=i=>'Node 0'+(i+1)
function showLog(){
  const selected=$('source').value
  const node=selected==='auto'?leader:nodes[Number(selected)]
  $('entries').replaceChildren()
  $('hint').textContent=node?.tail?nameOf(node.id)+' · Latest nine entries · NOOP marks a new leader term':'No active source. Select an online replica.'
  for(const [index,term,action,key,value] of node?.tail||[]){
    const row=add($('entries'),'tr','')
    for(const cell of [index,term,action.toUpperCase(),action==='noop'?'—':key+(action==='put'?' = '+value:'')])add(row,'td',cell)
    const committed=index<=node.commit
    add(row,'td',committed?'Committed':'Pending',committed?'good':'bad')
  }
}
$('source').onchange=showLog
const cards=[0,1,2].map(i=>{
  const card=add($('nodes'),'div','','node')
  const head=add(card,'div','','line')
  add(head,'strong',nameOf(i))
  const role=add(head,'span','…','role')
  const fields=add(card,'div','','metrics')
  const metrics=['TERM','LOG END','COMMIT'].map(label=>{
    const field=add(fields,'div','')
    add(field,'label',label)
    return add(field,'b','—')
  })
  const bar=add(add(card,'div','','track'),'div','')
  const bottom=add(card,'div','','line')
  const addr=add(bottom,'span','')
  const button=add(bottom,'button','Wait')
  button.disabled=true
  button.onclick=()=>control(i,nodes[i].role==='offline'?'start':'stop')
  const link=add(bottom,'button','Isolate')
  link.onclick=()=>control(i,nodes[i].isolated?'heal':'isolate')
  return {card,role,metrics,bar,addr,button,link}
})
function render(next){
  const online=next.filter(n=>n.role!=='offline')
  const end=Math.max(1,...online.map(n=>n.last))
  leader=online.filter(n=>n.role==='leader'&&!n.isolated).sort((a,b)=>b.term-a.term)[0]
  $('overview').textContent=online.length+'/3 online   ·   '+(online.filter(n=>!n.isolated).length<2?'No majority':leader?nameOf(leader.id)+' leads term '+leader.term+'   ·   '+leader.keys+' live keys':'Election in progress')
  $('pulse').textContent='●  '+(online.filter(n=>!n.isolated).length<2?'No quorum':leader?'Live':'Electing')
  $('pulse').className=online.filter(n=>!n.isolated).length<2?'bad':'good'
  $('fail').disabled=!leader||busy
  for(const n of next){
    const old=nodes[n.id]
    if(old?.role!==n.role||old?.term!==n.term)log(nameOf(n.id)+' → '+n.role+(n.term!==undefined?' · term '+n.term:''))
    const el=cards[n.id]
    el.card.className='node '+n.role
    el.role.textContent=n.role+(n.isolated?' · isolated':'')
    el.link.textContent=n.isolated?'Heal':'Isolate'
    el.link.disabled=busy||n.role==='offline'
    el.metrics.forEach((m,i)=>m.textContent=[n.term,n.last,n.commit][i]??'—')
    el.bar.style.width=(n.commit||0)/end*100+'%'
    el.addr.textContent='127.0.0.1:'+n.port
    el.button.textContent=n.role==='offline'?'Restart':'Stop'
    el.button.disabled=busy
  }
  $('links').replaceChildren()
  for(const [a,b] of [[0,1],[1,2],[0,2]]){
    const up=[next[a],next[b]].every(n=>!n.isolated&&n.role!=='offline')
    add($('links'),'span',nameOf(a)+(up?' ↔ ':' × ')+nameOf(b),up?'good':'bad')
  }
  $('snapshot').textContent=leader?JSON.stringify(Object.fromEntries(leader.items),null,2):'No connected leader'
  nodes=next
  showLog()
}
async function poll(){
  try{render(await request('/status'))}
  catch{ $('pulse').textContent='Disconnected';$('pulse').className='bad';$('fail').disabled=true }
  setTimeout(poll,750)
}
function result(text,error=false){
  $('reply').textContent=text
  $('reply').className=error?'bad':'good'
}
async function control(id,action){
  if(busy)return
  busy=true
  $('fail').disabled=true
  try{
    await request('/control',{id,action})
    log(nameOf(id)+' · '+action+' requested')
  }catch(e){result(e.message,true)}
  finally{busy=false}
}
$('fail').onclick=()=>{if(leader)control(leader.id,'stop')}
document.querySelectorAll('[data-op]').forEach(button=>button.onclick=()=>{
  op=button.dataset.op
  document.querySelector('.chosen').classList.remove('chosen')
  button.classList.add('chosen')
  $('valuebox').hidden=op!=='put'
  $('send').textContent={put:'Write to cluster →',get:'Read from cluster →',del:'Delete key →'}[op]
})
$('command').onsubmit=async event=>{
  event.preventDefault()
  const body={op,key:$('key').value,value:$('value').value}
  if(op==='del'&&!confirm('Delete key '+body.key+'?'))return
  $('send').disabled=true
  try{
    const r=await request('/command',body)
    const line=body.op.toUpperCase()+' · '+nameOf(r.leader)+' · index '+r.commit+' · '+r.ms+' ms'
    result(line+'\n'+(body.op==='del'?'Deleted':r.value===null?'Key absent':JSON.stringify(r.value)))
    log(line)
  }catch(e){result(e.message,true);log(e.message)}
  finally{$('send').disabled=false}
}
$('export').onclick=()=>{
  const a=document.createElement('a')
  a.href=URL.createObjectURL(new Blob([JSON.stringify(historyRows,null,2)],{type:'application/json'}))
  a.download='nexus-session.json'
  a.click()
  setTimeout(()=>URL.revokeObjectURL(a.href),500)
}
$('fail').disabled=true
poll()
