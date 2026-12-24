// Stand-in for claude.use('room') outside claude.ai.
// Two paths run side by side, and a pad counts as connected when either works:
//  1) PeerJS (WebRTC): the first pad in a room becomes the hub and relays everyone's presence.
//  2) MQTT over secure WebSocket through free public brokers: every pad publishes its presence
//     to a room topic. This works even where pad-to-pad WebRTC is blocked.
// Presence from both paths is merged by each pad's key, so pads on different paths still meet.
(function(){
  const PREFIX='earthtrip-2026-';
  const rid=()=>Math.random().toString(36).slice(2,10);
  const BROKERS=window.MQTT_BROKERS||['wss://broker.emqx.io:8084/mqtt','wss://broker.hivemq.com:8884/mqtt','wss://test.mosquitto.org:8081/mqtt'];
  const sleep=ms=>new Promise(r=>setTimeout(r,ms));

  /* ---------------- path 1: PeerJS star ---------------- */
  function peerPath(name,me,getPres,onChange){
    const hubId=PREFIX+name;
    let peer=null,hub=false,conns=new Map(),hubConn=null,closed=false,retrying=false,ok=false;
    const others=new Map(),seen=new Map();let lastHub=Date.now();
    const sendAll=msg=>{for(const c of conns.values())if(c.open)try{c.send(msg)}catch(e){}};
    const hubBroadcast=()=>{const all={};all[me]=getPres();for(const[k,p]of others)all[k]=p;sendAll({t:'all',all})};
    function becomeHub(){
      return new Promise((res,rej)=>{
        if(typeof Peer==='undefined'){window.__peerErr='server';return rej(new Error('nopeer'))}
        peer=new Peer(hubId,window.PEER_OPTS||{});
        const to=setTimeout(()=>{window.__peerErr='server';rej(new Error('timeout'))},9000);
        peer.on('open',()=>{clearTimeout(to);hub=true;res()});
        peer.on('error',e=>{if(!hub){clearTimeout(to);window.__peerErr=e&&e.type==='unavailable-id'?'':'server';rej(e)}});
        peer.on('connection',c=>{
          c.on('data',d=>{if(!d)return;if(d.t==='ping'){seen.set(d.k,Date.now());return}if(d.t==='p'){seen.set(d.k,Date.now());others.set(d.k,d.p);conns.set(d.k,c);onChange();hubBroadcast()}});
          c.on('close',()=>{for(const[k,v]of conns)if(v===c){conns.delete(k);others.delete(k)}onChange();hubBroadcast()});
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
          hubConn.on('open',()=>{clearTimeout(to);lastHub=Date.now();hubConn.send({t:'p',k:me,p:getPres()});res()});
          hubConn.on('data',d=>{lastHub=Date.now();if(d&&d.t==='all'){others.clear();for(const k in d.all)if(k!==me)others.set(k,d.all[k]);onChange()}});
          hubConn.on('close',()=>{if(closed||!hubConn||hubConn.peer!==hubId)return;hubConn=null;others.clear();onChange();retry()});
        });
        peer.on('error',e=>{clearTimeout(to0);window.__peerErr=e&&e.type==='peer-unavailable'?'retry':(e&&/network|server|socket/.test(e.type)?'server':'p2p');rej(e)});
      });
    }
    async function connect(){
      for(let k=0;k<3;k++){
        try{await becomeHub();return}catch(e){try{peer&&peer.destroy()}catch(_){}}
        if(window.__peerErr!=='server'){
          try{await becomeGuest();return}catch(e){try{peer&&peer.destroy()}catch(_){}}
        }
        if(closed)throw new Error('closed');
        await sleep(1000+k*1500+Math.random()*800);
      }
      throw new Error('peer');
    }
    async function retry(){
      if(retrying||closed)return;retrying=true;
      try{peer&&peer.destroy()}catch(e){}
      hub=false;conns=new Map();hubConn=null;
      await sleep(500+Math.random()*1500);
      if(closed){retrying=false;return}
      try{await connect();ok=true;lastHub=Date.now();retrying=false;push()}catch(e){retrying=false;setTimeout(retry,4000)}
    }
    function push(){if(hub)hubBroadcast();else if(hubConn&&hubConn.open)try{hubConn.send({t:'p',k:me,p:getPres()})}catch(e){}}
    const beat=setInterval(()=>{
      if(closed){clearInterval(beat);return}
      if(hub){const now=Date.now();let ch=false;for(const[k,t]of seen)if(now-t>7000){seen.delete(k);others.delete(k);const c=conns.get(k);conns.delete(k);try{c&&c.close()}catch(e){}ch=true}if(ch)onChange();sendAll({t:'beat'})}
      else if(hubConn&&hubConn.open){try{hubConn.send({t:'ping',k:me})}catch(e){}if(Date.now()-lastHub>7000){lastHub=Date.now();const h=hubConn;hubConn=null;try{h.close()}catch(e){}others.clear();onChange();retry()}}
    },2000);
    const ready=connect().then(()=>{ok=true},e=>{if(!closed)setTimeout(retry,5000);throw e});
    return{ready,others,push,live:()=>ok&&(hub||(hubConn&&hubConn.open)),close(){closed=true;try{peer&&peer.destroy()}catch(e){}}};
  }

  /* ---------------- path 2: tiny MQTT 3.1.1 client over WebSocket ---------------- */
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
      ws.onopen=()=>{const cid='mr'+rid()+rid();
        const body=new Uint8Array([...str('MQTT'),4,0x02,0,30,...str(cid)]);send(pkt(0x10,body))};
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
  function mqttPath(name,me,getPres,onChange){
    const base='mrboard26/'+PREFIX+name+'/';
    const others=new Map(),stamp=new Map(),seq=new Map();let closed=false;const conns=new Map();
    const onMsg=m=>{if(!m||typeof m.k!=='string'||m.k===me)return;
      if(m.bye){if(others.delete(m.k)){stamp.delete(m.k);onChange()}return}
      if(typeof m.s==='number'&&seq.has(m.k)&&m.s<seq.get(m.k)&&Date.now()-stamp.get(m.k)<4000)return;
      seq.set(m.k,m.s);stamp.set(m.k,Date.now());others.set(m.k,m.p||{});onChange()};
    let s=0;
    const push=()=>{s++;for(const c of conns.values())if(c.live())c.pub(base+me,{k:me,s,p:getPres()})};
    async function open(url,tries){
      for(let k=0;!closed;k++){
        try{const c=await mqttConn(url,base+'+',onMsg);if(closed){c.close();return}conns.set(url,c);c.onDown=()=>{conns.delete(url);if(!closed)setTimeout(()=>open(url,0).catch(()=>{}),1500+Math.random()*2000)};push();return true}
        catch(e){if(tries&&k>=tries)throw e;await sleep(Math.min(15000,2000+k*2500))}
      }
    }
    const ready=new Promise((res,rej)=>{let fails=0;
      BROKERS.forEach(u=>open(u,2).then(()=>res(),()=>{if(++fails===BROKERS.length)rej(new Error('mqtt'));open(u,0).then(()=>res(),()=>{})}));});
    const beat=setInterval(()=>{if(closed){clearInterval(beat);return}push();const now=Date.now();let ch=false;for(const[k,t]of stamp)if(now-t>9000){stamp.delete(k);others.delete(k);ch=true}if(ch)onChange()},2500);
    return{ready,others,push,live:()=>[...conns.values()].some(c=>c.live()),close(){closed=true;for(const c of conns.values()){try{c.pub(base+me,{k:me,bye:1})}catch(e){}c.close()}}};
  }

  /* ---------------- room = both paths merged ---------------- */
  function makeRoom(name){
    const me=rid();let myPres={};const subs=new Set();let snap=[];
    const getPres=()=>myPres;
    const paths=[];
    const rebuild=()=>{const all=new Map();for(const p of paths)for(const[k,v]of p.others)all.set(k,v);
      snap=Object.freeze([...all.entries()].map(([k,p])=>Object.freeze({peer:k,presence:p,isMe:false,sameTab:false,kind:'viewer',guest:false,by:null,updatedAt:Date.now()})));
      subs.forEach(f=>{try{f({peers:snap})}catch(e){}})};
    let qd=0;const onChange=()=>{if(qd)return;qd=setTimeout(()=>{qd=0;rebuild()},30)};
    window.__roomErr='';window.__peerErr='';
    const q=new URLSearchParams(location.search);
    if(!q.has('nopeer'))paths.push(peerPath(name,me,getPres,onChange));
    if(!q.has('nomqtt'))paths.push(mqttPath(name,me,getPres,onChange));
    const api={
      name,
      presence(patch){for(const k in patch){if(patch[k]===null)delete myPres[k];else myPres[k]=patch[k]}for(const p of paths)p.push();return Promise.resolve()},
      peers:()=>snap,
      onPeers(f){subs.add(f);setTimeout(()=>f({peers:snap}),0);return()=>subs.delete(f)},
      connected:()=>paths.some(p=>p.live()),
      leave(){for(const p of paths)p.close();return Promise.resolve()}
    };
    return new Promise((res,rej)=>{let fails=0;
      paths.forEach(p=>p.ready.then(()=>res(api),()=>{if(++fails===paths.length){window.__roomErr=window.__peerErr==='p2p'?'p2p':'server';for(const x of paths)x.close();rej(new Error('room'))}}));});
  }
  const room={join:makeRoom};
  window.roomErrText=()=>{const e=window.__roomErr;
    if(e==='server')return '연결 서버에 닿지 못했어요. 학교 인터넷에서 막혔을 수 있어요. 휴대폰 핫스팟으로 바꿔 보거나, 그동안 "이 기기 하나로" 해요.';
    if(e==='p2p')return '방은 찾았지만 패드끼리 직접 연결이 막혔어요. 학교 와이파이가 기기끼리 연결을 막는 경우예요. 모두 같은 휴대폰 핫스팟에 연결하면 대부분 돼요.';
    return '다른 패드와 연결하지 못했어요. 잠깐 뒤 다시 눌러 보세요. 그동안 "이 기기 하나로" 할 수 있어요.'};
  window.claude={use:async n=>n==='room'?room:null};
})();
