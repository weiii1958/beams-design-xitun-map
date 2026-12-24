// 即時連線：不用登入。用兩個公開的 MQTT 中繼站互相備援，資料只有名字和遊戲進度。
// 介面和 Claude 頁面的資料庫一樣：doc(path).set/delete/onSnapshot、collection(path).onSnapshot
window.PARTY_NET=(()=>{
const PRE='twparty-8f3kq2/v1/',HUBS=['wss://broker.emqx.io:8084/mqtt','wss://broker.hivemq.com:8884/mqtt'];
const rep={},me='twp'+Math.random().toString(36).slice(2,12);const st={},mine={},subs=[],want=new Set();let cs=[],up=false,wait=[],cb=()=>{};
const snap=p=>({id:p.split('/').pop(),exists:!!(st[p]&&st[p].d),data:()=>st[p]&&st[p].d,metadata:{fromCache:false}});
const qs=c=>({docs:Object.keys(st).filter(p=>st[p].d&&p.startsWith(c+'/')&&p.split('/').length==c.split('/').length+1).map(snap),metadata:{fromCache:false}});
const fire=p=>subs.slice().forEach(s=>{if(s.p==p)s.f(snap(p));else if(s.c&&p.startsWith(s.p+'/')&&p.split('/').length==s.p.split('/').length+1)s.f(qs(s.p))});
// 收到的文字一律去掉能變成網頁語法的符號
const clean=x=>typeof x=='string'?x.replace(/[<>&"'`]/g,''):Array.isArray(x)?x.map(clean):x&&typeof x=='object'?Object.fromEntries(Object.entries(x).filter(([k])=>k!='__proto__').map(([k,v])=>[clean(k),clean(v)])):x;
const recv=(t,m)=>{if(!t.startsWith(PRE)||m.length>90000)return;const p=t.slice(PRE.length);
if(p.endsWith('/_ask')){const r=p.slice(0,-5);if(!rep[r]){rep[r]=1;setTimeout(()=>{delete rep[r];for(const q in mine)if(q==r||q.startsWith(r+'/'))send(q)},100+Math.random()*900)}return}
let v;try{v=JSON.parse(m)}catch(e){return}if(!v||typeof v.v!='number')return;const o=st[p];if(o&&o.v>=v.v)return;st[p]={v:v.v,d:v.d&&typeof v.d=='object'?clean(v.d):null};fire(p)};
const send=p=>cs.forEach(c=>{if(c.connected)c.publish(PRE+p,JSON.stringify(st[p]),{qos:1,retain:true})});
const ask=r=>cs.forEach(c=>{if(c.connected)c.publish(PRE+r+'/_ask','1',{qos:0})});
const room=p=>p.split('/').slice(0,2).join('/');
const join=r=>{if(!want.has(r)){want.add(r);cs.forEach(c=>{if(c.connected)c.subscribe(PRE+r+'/#',{qos:1},()=>c.publish(PRE+r+'/_ask','1',{qos:0}))})}};
const put=async(p,d)=>{join(room(p));if(!up)await new Promise((ok,no)=>{wait.push(ok);setTimeout(()=>no({code:'unavailable'}),12000)});const v=Math.max(Date.now(),(st[p]?.v||0)+1);st[p]={v,d:d&&JSON.parse(JSON.stringify(d))};mine[p]=1;send(p);fire(p)};
const on=(p,f,c)=>{const s={p,f,c};subs.push(s);join(room(p));setTimeout(()=>{if(subs.includes(s))f(c?qs(p):snap(p))},0);return()=>{const i=subs.indexOf(s);if(i>=0)subs.splice(i,1)}};
const start=onstate=>{cb=onstate;cs=HUBS.map((u,i)=>{const c=mqtt.connect(u,{clientId:me+i,keepalive:20,connectTimeout:8000,reconnectPeriod:1000,clean:true});
c.on('connect',()=>{c.lt=Date.now();c.subscribe(PRE+'ping/'+me);want.forEach(r=>c.subscribe(PRE+r+'/#',{qos:1},()=>c.publish(PRE+r+'/_ask','1',{qos:0})));for(const p in mine)if(want.has(room(p)))c.publish(PRE+p,JSON.stringify(st[p]),{qos:1,retain:true});state()});
c.on('message',(t,m)=>{c.lt=Date.now();if(!t.startsWith(PRE+'ping/'))recv(t,m.toString())});c.on('close',()=>setTimeout(state,1200));c.on('error',()=>{});return c});
// 手機鎖屏回來時馬上重連、重新要一次最新進度
const ping=()=>cs.forEach(c=>{if(c.connected)c.publish(PRE+'ping/'+me,'1',{qos:0})});
const fresh=ms=>cs.forEach(c=>{if(c.connected&&Date.now()-c.lt>ms){c.lt=Date.now();try{c.stream.destroy()}catch(e){}}});
const wake=()=>{if(document.hidden)return;cs.forEach(c=>{if(!c.connected)c.reconnect()});ping();setTimeout(()=>{fresh(4000);want.forEach(ask)},2500)};
document.addEventListener('visibilitychange',wake);addEventListener('online',wake);addEventListener('pageshow',wake);
setInterval(()=>{if(!document.hidden)ping()},6000);setInterval(()=>{if(!document.hidden)fresh(16000)},5000);setInterval(()=>{if(!document.hidden)want.forEach(ask)},45000)};
const state=()=>{const n=cs.some(c=>c.connected);if(n){wait.splice(0).forEach(f=>f())}if(n!=up){up=n;cb(n)}};
return{start,db:{doc:p=>({set:d=>put(p,d),delete:()=>put(p,null),onSnapshot:f=>on(p,f)}),collection:p=>({onSnapshot:f=>on(p,f,1)})}}})();
