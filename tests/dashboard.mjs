import assert from "node:assert/strict";
import {readFile} from "node:fs/promises";
import {renderer} from "../web/wasm.mjs";

const module = await WebAssembly.compile(await readFile(".build/dashboard.wasm"));
assert.deepEqual(WebAssembly.Module.imports(module), []);
const wasm = (await WebAssembly.instantiate(module)).exports;
const render = renderer(wasm);
const time = 1762000000000;
const request = {state:{}, action:"", value:"", width:360, height:180, zone:0, offline:false};
const sample = {
  time, jobs:[{
    job:{job:"safe-name", revision:"v1", metadata:"local", workers:["local","10.0.0.2:7411"],
         stages:[{name:"drop",kind:"filter",runtime:'<img onerror="warn">',replicas:["local"]}],
         shards:4,window_ms:1000,sink:null},
    status:"running",updated_ms:time,elapsed_us:4000,offset:25,watermark:24000,open_count:3,
    trace:[{input:99,output:80,elapsed_us:1500}],
    totals:{input:123456789,closed:12,filtered:4,late:3,failovers:0},
    pending:false,unacked:false,history:Array.from({length:900},(_,i)=>[time-(899-i)*1000,12.4,10.2])
  }]
};
const raw = JSON.stringify(sample).replace("123456789","9007199254740993");
const first = render(request,raw);
assert.match(first.markup,/9,007,199,254,740,993/);
assert.match(first.markup,/99 in → 80 out · 1.5 ms/);
assert.match(first.markup,/Watermark <strong>24000 ms/);
assert.doesNotMatch(first.markup,/<img/);
assert.equal(first.state.job,"safe-name");
assert.equal(first.markup.match(/data-tip=/g).length,61);
const full = render({...request,state:first.state,action:"range",value:"900"},raw);
assert.equal(full.markup.match(/data-tip=/g).length,900);
const windowOp = render({...request,state:full.state,action:"node",value:"2"},raw);
assert.match(windowOp.markup,/Tumbling sum &amp; count/);
assert.match(windowOp.markup,/Record previews are off/);
assert.equal(first.markup.match(/class="node window"/g).length,1);
assert.equal(first.markup.match(/data-preview="line-/g).length,3);
assert.doesNotMatch(first.markup,/Worker [0-9]|Primary shards|10.0.0.2:7411/);
const empty = render({...request,offline:true},JSON.stringify({time,jobs:[]}));
assert.match(empty.markup,/No jobs found/);
assert.match(empty.markup,/Monitor unavailable/);
console.log("PASS Blood Wasm rendering, stage metrics, routing, full history, escaping, 64-bit counters and offline state");

const source = {job:"safe-name",revision:"v1",node:"drop",symbol:"Drop",language:"Java",
  file:"Example.java",first:42,code:'class Drop {\n    String text = "<script>example</script>"; // °C\n}'};
const open = {...request, state:first.state, sources:[source], action:"node",value:"1"};
const code = render(open,raw);
assert.equal(code.state.panel,true);
assert.match(code.markup,/Example.java · 42–44/);
assert.match(code.markup,/data-line="43"/);
assert.doesNotMatch(code.markup,/<script>/);
assert.match(code.markup,/&lt;script&gt;/);
assert.match(code.markup,/°C/);
assert.match(render({...open,sources:[{...source,revision:"v2"}]},raw).markup,/Source unavailable/);
assert.doesNotMatch(render({...open,state:code.state,action:"escape"},raw).markup,/role="dialog"/);
console.log("PASS Blood source reader, source revision, line numbers, UTF-8 and escaped markup");

const cluster = {group:"demo",time,ttl:5000,board_bytes:42000,board_limit:49152,nodes:[
  {id:"node-a",boot:"a",address:"127.0.0.1:7800",slots:2,seen:time-120},
  {id:"node-b",boot:"b",address:"127.0.0.1:7801",slots:2,seen:time-6000}],
  jobs:[{job:"safe-name",language:"Python",revision:"v1",window_ms:5000,owner:"node-a",
    workers:["127.0.0.1:7800"],scale:{goal:1,changes:3,checked:time,hot:3,cool:0,limited:true},
    queued:20,slot:1,epoch:2,offset:15,watermark:24000,reason:"node lost",
    pending:false,unacked:false,suspended:false,failures:0}]};
const body = JSON.stringify({...sample,cluster});
const view = render({...request,action:"cluster"},body);
for (const text of ["Oxia connected","42,000 / 49,152 bytes","Near capacity","Offline","node-a","At capacity","Epoch 2","5s","24000","3 scale changes"])
  assert.ok(view.markup.includes(text),text);
const job = render({...request,state:view.state,action:"job",value:"safe-name"}, body);
assert.ok(job.markup.includes("20 queued") && !job.state.cluster);
const stale = render({...request,action:"cluster"},JSON.stringify({...sample,time:time+7500,cluster}));
assert.ok(stale.markup.includes("Oxia unavailable"));
console.log("PASS cluster view, heartbeat expiry, scaling, navigation and stale data");

cluster.jobs[0].operators=[
  {name:"drop",active:2,capacity:3,pinned:true,changes:1},
  {name:"@window",active:1,capacity:2,pinned:false,changes:2}];
const input={key:"before",ts:10,value:9}, output={key:"<img onerror=alert(1)>",ts:10,value:8};
Object.assign(sample.jobs[0],{preview:true,inputs:[input],last_input:99,
  windows:[{key:"old",start:0,end:1000,count:3,sum:92}],window_offset:23});
Object.assign(sample.jobs[0].trace[0],{rows:[output],
  instances:[{address:"localhost:7421",input:49,output:40,elapsed_us:200}]});
const live = JSON.stringify({...sample,cluster,controls:true});
const transform = render(open,live);
for (const text of ['aria-label="2 instances"','data-preview="op-1"','data-scale="drop" value="3"',
  'data-scale="drop" value="1"','Manual · Capacity 3','localhost:7421','Operator source','before','&lt;img'])
  assert.ok(transform.markup.includes(text),text);
assert.doesNotMatch(transform.markup,/<img/);
const connection=render({...open,action:"edge"},live);
assert.ok(connection.state.edge && connection.state.panel);
const dialog=connection.markup.split('role="dialog"')[1];
assert.match(dialog,/Drop → Window/);
assert.match(dialog,/80 records/);
assert.match(dialog,/Upstream · 2 instances/);
assert.match(dialog,/Downstream · 1 instance/);
assert.match(transform.markup,/data-jump>View source/);
assert.match(dialog,/&lt;img/);
assert.doesNotMatch(dialog,/data-scale=|Operator source|before/);
assert.match(render({...open,action:"edge",value:"2"},live).markup,/Latest closed windows · Batch 23/);
assert.doesNotMatch(render({...open,action:"",state:transform.state},body).markup,/data-scale=/);
assert.doesNotMatch(render(open,JSON.stringify({...sample,cluster,controls:true,time:time+8000})).markup,/data-scale=/);
console.log("PASS logical topology, bounded scaling controls, connection previews and escaped live records");

sample.jobs[0].job.labels = [
  {operator:"drop",name:"Filter <events>",stream:"valid.orders"},
  {operator:"@window",name:"Totals",stream:"net.1s"}
];
const named = JSON.stringify({...sample,cluster,controls:true});
const details = render(open,named);
assert.match(details.markup,/Filter &lt;events&gt;/);
assert.doesNotMatch(details.markup,/<events>/);
assert.match(details.markup,/data-scale="drop"/);
assert.match(details.markup,/class="streamName">valid.orders/);
assert.match(details.markup,/Output · valid.orders/);
assert.match(details.markup,/Example.java/);
assert.match(render({...open,action:"edge"},named).markup,/valid.orders · Filter &lt;events&gt; → Totals/);
assert.match(render({...open,value:"2"},named).markup,/Input · valid.orders/);
assert.match(render({...open,value:"3"},named).markup,/Received windows · net.1s/);
console.log("PASS stream names and display labels preserve operator IDs, scaling and source lookup");

Object.assign(sample.jobs[0].job, {mode:"stateless", workers:[], shards:0, window_ms:0,
  labels:sample.jobs[0].job.labels.slice(0,1)});
const direct = JSON.stringify(sample);
const sink = render({...open,value:"2"},direct).markup;
assert.doesNotMatch(sink,/class="node window"|Tumbling sum|Received windows/);
assert.match(sink,/Received events · valid.orders/);
assert.match(sink,/&lt;img/);
assert.equal(sink.match(/data-preview="line-/g).length,2);
console.log("PASS stateless topology and direct event preview");
