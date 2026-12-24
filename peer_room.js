// Stand-in for claude.use('room') outside claude.ai.
// Every pad joins several "paths" at once and treats each as a broadcast bus:
//  - PeerJS (WebRTC): the first pad in a room is the hub and forwards every message to the others.
//  - MQTT over secure WebSocket, one path per free public broker.
// Each pad keeps one table of everyone's presence. When a pad hears someone on one path
// but another path is missing them, it passes that presence on (with its age), so pads
// that ended up on different paths still see each other. Stale entries expire.
(function(){
  const PREFIX='earthtrip-2026-';
  const rid=()=>Math.random().toString(36).slice(2,10);
  const BROKERS=window.MQTT_BROKERS||['wss://broker.emqx.io:8084/mqtt','wss://broker.hivemq.com:8884/mqtt','wss://test.mosquitto.org:8081/mqtt'];
  const sleep=ms=>new Promise(r=>setTimeout(r,ms));
  const FRESH=6000,EXPIRE=10000,BEAT=2500;

  /* ---------------- PeerJS bus (star with hub forwarding) ---------------- */
  function peerPath(name,onMsg){
    const hubId=PREFIX+name;
    let peer=null,hub=false,conns=new Set(),hubConn=null,closed=false,retrying=false,ok=false;
    const seen=new Map();let lastHub=Date.now();
    const sendAll=(msg,except)=>{for(const c of conns)if(c!==except&&c.open)try{c.send(msg)}catch(e){}};
    function becomeHub(){
      return new Promise((res,rej)=>{
        if(typeof Peer==='undefined'){window.__peerErr='server';return rej(new Error('nopeer'))}
        peer=new Peer(hubId,window.PEER_OPTS||{});
        const to=setTimeout(()=>{window.__peerErr='server';rej(new Error('timeout'))},9000);
        peer.on('open',()=>{clearTimeout(to);hub=true;res()});
        peer.on('error',e=>{if(!hub){clearTimeout(to);window.__peerErr=e&&e.type==='unavailable-id'?'':'server';rej(e)}});
        peer.on('connection',c=>{conns.add(c);seen.set(c,Date.now());
          c.on('data',d=>{seen.set(c,Date.now());if(!d||d.t==='ping')return;sendAll(d,c);onMsg(d)});
          c.on('close',()=>{conns.delete(c);seen.delete(c)});
        });
        peer.on('disconnected',()=>{if(!closed)try{peer.reconnect()}catch(e){}});
      });
    }
    function becomeGuest(){
      return new Promise((res,rej)=>{
        peer=new Peer(window.PEER_OPTS||{});
        const to0=setTimeout(()=>{window.__peerErr='server';rej(new Error('timeout'))},9000);
        peer.on('open',()=>{clearTimeout(to0);
          hubConn=peer.connect(hubId,{reliable:true});
          const to=setTimeout(()=>{window.__peerErr='p2p';rej(new Error('timeout'))},12000);
          hubConn.on('open',()=>{clearTimeout(to);lastHub=Date.now();res()});
          hubConn.on('data',d=>{lastHub=Date.now();if(d&&d.t!=='beat')onMsg(d)});
          hubConn.on('close',()=>{if(closed||!hubConn||hubConn.peer!==hubId)return;hubConn=null;retry()});
        });
        peer.on('error',e=>{clearTimeout(to0);window.__peerErr=e&&e.type==='peer-unavailable'?'retry':(e&&/network|server|socket/.test(e.type)?'server':'p2p');rej(e)});
      });
    }
    async function connect(){
      for(let k=0;k<3;k++){
        try{await becomeHub();return}catch(e){try{peer&&peer.destroy()}catch(_){}}
        if(window.__peerErr!=='server'){try{await becomeGuest();return}catch(e){try{peer&&peer.destroy()}catch(_){}}}
        if(closed)throw new Error('closed');
        await sleep(1000+k*1500+Math.random()*800);
      }
      throw new Error('peer');
    }
    async function retry(){
      if(retrying||closed)return;retrying=true;ok=false;
      try{peer&&peer.destroy()}catch(e){}
      hub=false;conns=new Set();hubConn=null;
      await sleep(500+Math.random()*1500);
      if(closed){retrying=false;return}
      try{await connect();ok=true;lastHub=Date.now();retrying=false}catch(e){retrying=false;setTimeout(retry,4000)}
    }
    const beat=setInterval(()=>{
      if(closed){clearInterval(beat);return}
      if(hub){const now=Date.now();for(const[c,t]of seen)if(now-t>8000){seen.delete(c);conns.delete(c);try{c.close()}catch(e){}}sendAll({t:'beat'})}
      else if(hubConn&&hubConn.open){try{hubConn.send({t:'ping'})}catch(e){}if(Date.now()-lastHub>8000){lastHub=Date.now();const h=hubConn;hubConn=null;try{h.close()}catch(e){}retry()}}
    },2000);
    const ready=connect().then(()=>{ok=true},e=>{if(!closed)setTimeout(retry,5000);throw e});
    return{id:'peer',ready,
      send(msg){if(hub)sendAll(msg);else if(hubConn&&hubConn.open)try{hubConn.send(msg)}catch(e){}},
      live:()=>ok&&(hub||!!(hubConn&&hubConn.open)),
      close(){closed=true;try{peer&&peer.destroy()}catch(e){}}};
  }

  /* ---------------- tiny MQTT 3.1.1 client over WebSocket ---------------- */
  const te=new TextEncoder(),td=new TextDecoder();
  function vlen(n){const a=[];do{let b=n%128;n=Math.floor(n/128);if(n>0)b|=128;a.push(b)}while(n>0);return a}
  function str(s){const b=te.encode(s);return[b.length>>8,b.length&255,...b]}
  function pkt(h,body){const l=vlen(body.length);const u=new Uint8Array(1+l.length+body.length);u[0]=h;u.set(l,1);u.set(body,1+l.length);return u}
  function mqttConn(url,topicSub,onMsg){
    return new Promise((res,rej)=>{
      let ws;try{ws=new WebSocket(url,['mqtt'])}catch(e){return rej(e)}
      ws.binaryType='arraybuffer';let buf=new Uint8Array(0),up=false,pid=1;
      const to=setTimeout(()=>{try{ws.close()}catch(e){}rej(new Error('timeout'))},7000);
      const send=u=>{if(ws.readyState===1)ws.send(u)};
      const api={
        pub(topic,obj){const t=str(topic),p=te.encode(JSON.stringify(obj));const body=new Uint8Array(t.length+p.length);body.set(t,0);body.set(p,t.length);send(pkt(0x30,body))},
        live:()=>up&&ws.readyState===1,
        close(){try{ws.close()}catch(e){}},
        onDown:null
      };
      ws.onopen=()=>{const cid='mr'+rid()+rid();send(pkt(0x10,new Uint8Array([...str('MQTT'),4,0x02,0,30,...str(cid)])))};
      ws.onmessage=ev=>{const d=new Uint8Array(ev.data);const n=new Uint8Array(buf.length+d.length);n.set(buf);n.set(d,buf.length);buf=n;
        for(;;){if(buf.length<2)break;let mul=1,len=0,i=1,b;do{if(i>=buf.length)return;b=buf[i++];len+=(b&127)*mul;mul*=128}while(b&128);
          if(buf.length<i+len)break;const h=buf[0],body=buf.slice(i,i+len);buf=buf.slice(i+len);
          const type=h>>4;
          if(type===2){if(body[1]!==0){clearTimeout(to);rej(new Error('refused'));try{ws.close()}catch(e){}return}
            send(pkt(0x82,new Uint8Array([0,pid++,...str(topicSub),0])))}
          else if(type===9){if(!up){up=true;clearTimeout(to);res(api)}}
          else if(type===3){const tl=(body[0]<<8)|body[1];const qos=(h>>1)&3;const off=2+tl+(qos?2:0);try{onMsg(JSON.parse(td.decode(body.slice(off))))}catch(e){}}
        }};
      const ping=setInterval(()=>send(new Uint8Array([0xC0,0])),20000);
      ws.onclose=ws.onerror=()=>{clearInterval(ping);clearTimeout(to);if(!up)rej(new Error('ws'));else{up=false;if(api.onDown){const f=api.onDown;api.onDown=null;f()}}};
    });
  }
  function mqttPath(url,name,me,onMsg){
    const base='mrboard26/'+PREFIX+name+'/';let closed=false,conn=null;
    async function open(tries){
      for(let k=0;!closed;k++){
        try{const c=await mqttConn(url,base+'+',m=>{if(m&&m.k!==me)onMsg(m)});if(closed){c.close();return}conn=c;
          c.onDown=()=>{conn=null;if(!closed)setTimeout(()=>open(0).catch(()=>{}),1500+Math.random()*2000)};return}
        catch(e){if(tries&&k>=tries)throw e;await sleep(Math.min(15000,2000+k*2500))}
      }
    }
    const ready=open(2);ready.catch(()=>{if(!closed)open(0).catch(()=>{})});
    return{id:url,ready,send(msg){if(conn&&conn.live())conn.pub(base+me,msg)},live:()=>!!(conn&&conn.live()),close(){closed=true;if(conn)conn.close()}};
  }

  /* ---------------- room: one presence table shared by all paths ---------------- */
  function makeRoom(name){
    const me=rid();let myPres={},s=0;const subs=new Set();let snap=[];
    const T=new Map(); // k -> {p, seen, src:{pathId:time}}
    const rebuild=()=>{snap=Object.freeze([...T.entries()].map(([k,e])=>Object.freeze({peer:k,presence:e.p,isMe:false,sameTab:false,kind:'viewer',guest:false,by:null,updatedAt:e.seen})));
      subs.forEach(f=>{try{f({peers:snap})}catch(e){}})};
    let qd=0;const onChange=()=>{if(qd)return;qd=setTimeout(()=>{qd=0;rebuild()},30)};
    function recv(pathId,m){
      if(!m||typeof m.k!=='string'||m.k===me)return;const now=Date.now();
      if(m.bye){if(T.delete(m.k))onChange();return}
      let e=T.get(m.k);if(!e){e={p:{},seen:0,s:-1,src:{}};T.set(m.k,e)}
      if(typeof m.s==='number'&&m.s>=e.s||now-e.seen>3000){e.p=m.p||{};e.s=typeof m.s==='number'?m.s:e.s}
      e.seen=now;e.src[pathId]=now;
      for(const r of Array.isArray(m.r)?m.r:[]){if(!r||typeof r.k!=='string'||r.k===me||typeof r.a!=='number')continue;
        const t=now-Math.max(0,r.a);let x=T.get(r.k);
        if(!x){if(r.a>FRESH)continue;x={p:{},seen:0,s:-1,src:{}};T.set(r.k,x)}
        if(typeof r.s==='number'&&r.s>x.s){x.p=r.p||{};x.s=r.s}
        if(t>x.seen)x.seen=t}
      if(paths.some(P=>P.id!==pathId&&P.live()&&!(e.src[P.id]&&now-e.src[P.id]<FRESH)))push();
      onChange()}
    const paths=[];
    const q=new URLSearchParams(location.search);
    if(!q.has('nopeer'))paths.push(peerPath(name,m=>recv('peer',m)));
    if(!q.has('nomqtt'))for(const u of BROKERS)paths.push(mqttPath(u,name,me,m=>recv(u,m)));
    function sendAll(){s++;const now=Date.now();
      for(const P of paths){if(!P.live())continue;
        const r=[];for(const[k,e]of T){if(now-e.seen>FRESH)continue;const heard=e.src[P.id];if(heard&&now-heard<FRESH)continue;r.push({k,p:e.p,s:e.s,a:now-e.seen})}
        P.send(r.length?{k:me,s,p:myPres,r}:{k:me,s,p:myPres})}}
    let pend=0;const push=()=>{if(pend)return;pend=setTimeout(()=>{pend=0;sendAll()},20)};
    const beat=setInterval(()=>{if(closed){clearInterval(beat);return}sendAll();const now=Date.now();let ch=false;for(const[k,e]of T)if(now-e.seen>EXPIRE){T.delete(k);ch=true}if(ch)onChange()},BEAT);
    let closed=false;
    window.__roomErr='';window.__peerErr='';
    const api={
      name,
      presence(patch){for(const k in patch){if(patch[k]===null)delete myPres[k];else myPres[k]=patch[k]}push();return Promise.resolve()},
      peers:()=>snap,
      onPeers(f){subs.add(f);setTimeout(()=>f({peers:snap}),0);return()=>subs.delete(f)},
      connected:()=>paths.some(p=>p.live()),
      leave(){closed=true;for(const P of paths){try{P.send({k:me,bye:1})}catch(e){}P.close()}return Promise.resolve()}
    };
    return new Promise((res,rej)=>{let fails=0;
      paths.forEach(p=>p.ready.then(()=>{push();res(api)},()=>{if(++fails===paths.length){window.__roomErr=window.__peerErr==='p2p'?'p2p':'server';closed=true;for(const x of paths)x.close();rej(new Error('room'))}}));});
  }
  const room={join:makeRoom};
  window.roomErrText=()=>{const e=window.__roomErr;
    if(e==='server')return '연결 서버에 닿지 못했어요. 학교 인터넷에서 막혔을 수 있어요. 휴대폰 핫스팟으로 바꿔 보거나, 그동안 "이 기기 하나로" 해요.';
    if(e==='p2p')return '방은 찾았지만 패드끼리 직접 연결이 막혔어요. 학교 와이파이가 기기끼리 연결을 막는 경우예요. 모두 같은 휴대폰 핫스팟에 연결하면 대부분 돼요.';
    return '다른 패드와 연결하지 못했어요. 잠깐 뒤 다시 눌러 보세요. 그동안 "이 기기 하나로" 할 수 있어요.'};
  window.claude={use:async n=>n==='room'?room:null};
})();
