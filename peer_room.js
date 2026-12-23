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
        peer.on('error',e=>{if(!hub){if(e&&e.type!=='unavailable-id')window.__roomErr='server';rej(e)}});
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
          const to=setTimeout(()=>{window.__roomErr='p2p';rej(new Error('timeout'))},15000);
          hubConn.on('open',()=>{clearTimeout(to);lastHub=Date.now();hubConn.send({t:'p',k:me,p:myPres});res()});
          hubConn.on('data',d=>{lastHub=Date.now();if(d&&d.t==='all'){others.clear();for(const k in d.all)if(k!==me)others.set(k,d.all[k]);rebuild()}});
          hubConn.on('close',()=>{if(closed||!hubConn||hubConn.peer!==hubId)return;hubConn=null;others.clear();rebuild();retry()});
        });
        peer.on('error',e=>{window.__roomErr=e&&e.type==='peer-unavailable'?'retry':(e&&/network|server|socket/.test(e.type)?'server':'p2p');rej(e)});
      });
    }
    async function connect(){
      window.__roomErr='';
      for(let k=0;k<2;k++){
        try{await becomeHub();return}catch(e){try{peer&&peer.destroy()}catch(_){}}
        if(window.__roomErr==='server')throw new Error('server');
        try{await becomeGuest();return}catch(e){try{peer&&peer.destroy()}catch(_){}if(k)throw e;await new Promise(r=>setTimeout(r,800+Math.random()*800))}
      }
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
  window.roomErrText=()=>{const e=window.__roomErr;
    if(typeof Peer==='undefined')return '연결 프로그램을 불러오지 못했어요. 인터넷이 되는지 확인하고 새로고침해 보세요. 그동안 "이 기기 하나로" 할 수 있어요.';
    if(e==='server')return '연결 서버에 닿지 못했어요. 학교 인터넷에서 막혔을 수 있어요. 휴대폰 핫스팟으로 바꿔 보거나, 그동안 "이 기기 하나로" 해요.';
    if(e==='p2p')return '방은 찾았지만 패드끼리 직접 연결이 막혔어요. 학교 와이파이가 기기끼리 연결을 막는 경우예요. 모두 같은 휴대폰 핫스팟에 연결하면 대부분 돼요.';
    return '다른 패드와 연결하지 못했어요. 잠깐 뒤 다시 눌러 보세요. 그동안 "이 기기 하나로" 할 수 있어요.'};
  window.claude={use:async n=>n==='room'?room:null};
})();
