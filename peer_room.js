// Stand-in for claude.use('room') outside claude.ai, built on PeerJS (WebRTC).
// The first pad in a room becomes the hub; every other pad connects to it,
// and the hub relays everyone's presence to everyone (star layout).
(function(){
  const PREFIX='earthtrip-2026-';
  const rid=()=>Math.random().toString(36).slice(2,10);
  function makeRoom(name){
    const hubId=PREFIX+name;
    let peer=null,hub=false,conns=new Map(),hubConn=null,closed=false;
    const me=rid();let myPres={};
    const others=new Map(); // peerKey -> presence
    const seen=new Map();let lastHub=Date.now();
    const subs=new Set();
    let snap=[];
    const rebuild=()=>{snap=Object.freeze([...others.entries()].map(([k,p])=>Object.freeze({peer:k,presence:p,isMe:false,sameTab:false,kind:'viewer',guest:false,by:null,updatedAt:Date.now()})));subs.forEach(f=>{try{f({peers:snap})}catch(e){}})};
    const sendAll=msg=>{for(const c of conns.values())if(c.open)c.send(msg)};
    const hubBroadcast=()=>{const all={};all[me]=myPres;for(const[k,p]of others)all[k]=p;sendAll({t:'all',all})};
    function becomeHub(){
      return new Promise((res,rej)=>{
        peer=new Peer(hubId,window.PEER_OPTS||{});
        peer.on('open',()=>{hub=true;res()});
        peer.on('error',e=>{if(!hub)rej(e)});
        peer.on('connection',c=>{
          c.on('data',d=>{if(!d)return;if(d.t==='ping'){seen.set(d.k,Date.now());return}if(d.t==='p'){seen.set(d.k,Date.now());others.set(d.k,d.p);conns.set(d.k,c);rebuild();hubBroadcast()}});
          c.on('close',()=>{for(const[k,v]of conns)if(v===c){conns.delete(k);others.delete(k)}rebuild();hubBroadcast()});
        });
        peer.on('disconnected',()=>{if(!closed)try{peer.reconnect()}catch(e){}});
      });
    }
    function becomeGuest(){
      return new Promise((res,rej)=>{
        peer=new Peer(window.PEER_OPTS||{});
        peer.on('open',()=>{
          hubConn=peer.connect(hubId,{reliable:true});
          const to=setTimeout(()=>rej(new Error('timeout')),8000);
          hubConn.on('open',()=>{clearTimeout(to);lastHub=Date.now();hubConn.send({t:'p',k:me,p:myPres});res()});
          hubConn.on('data',d=>{lastHub=Date.now();if(d&&d.t==='all'){others.clear();for(const k in d.all)if(k!==me)others.set(k,d.all[k]);rebuild()}});
          hubConn.on('close',()=>{if(closed||!hubConn||hubConn.peer!==hubId)return;hubConn=null;others.clear();rebuild();retry()});
        });
        peer.on('error',e=>rej(e));
      });
    }
    async function connect(){
      try{await becomeHub()}catch(e){try{peer&&peer.destroy()}catch(_){}await becomeGuest()}
    }
    async function retry(){
      if(retrying)return;retrying=true;
      try{peer&&peer.destroy()}catch(e){}
      hub=false;conns=new Map();hubConn=null;
      await new Promise(r=>setTimeout(r,500+Math.random()*1500));
      if(closed)return;
      try{await connect();lastHub=Date.now();retrying=false;push()}catch(e){retrying=false;setTimeout(retry,2000)}
    }
    function push(){if(hub)hubBroadcast();else if(hubConn&&hubConn.open)hubConn.send({t:'p',k:me,p:myPres})}
    const beat=setInterval(()=>{
      if(closed){clearInterval(beat);return}
      if(hub){const now=Date.now();let ch=false;for(const[k,t]of seen)if(now-t>7000){seen.delete(k);others.delete(k);const c=conns.get(k);conns.delete(k);try{c&&c.close()}catch(e){}ch=true}if(ch)rebuild();sendAll({t:'beat'})}
      else if(hubConn&&hubConn.open){hubConn.send({t:'ping',k:me});if(Date.now()-lastHub>7000){lastHub=Date.now();const h=hubConn;hubConn=null;try{h.close()}catch(e){}others.clear();rebuild();retry()}}
    },2000);
    let retrying=false;
    const api={
      name,
      presence(patch){for(const k in patch){if(patch[k]===null)delete myPres[k];else myPres[k]=patch[k]}push();return Promise.resolve()},
      peers:()=>snap,
      onPeers(f){subs.add(f);setTimeout(()=>f({peers:snap}),0);return()=>subs.delete(f)},
      connected:()=>!!peer&&!peer.disconnected,
      leave(){closed=true;try{peer&&peer.destroy()}catch(e){}return Promise.resolve()}
    };
    return connect().then(()=>api);
  }
  const room={join:makeRoom};
  window.claude={use:async n=>n==='room'?room:null};
})();
