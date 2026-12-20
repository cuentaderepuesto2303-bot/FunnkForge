// Funkforge: servidor web y relay de salas para hasta dos jugadores por sala.
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const {WebSocketServer, WebSocket} = require('ws');
const ROOT=__dirname, clients=new Map(), rooms=new Map();
const PORT=Number(process.env.PORT)||8080;
const assets={'/':'index.html','/index.html':'index.html','/room-adapter.js':'room-adapter.js','/robots.txt':'robots.txt'};
const server=http.createServer((req,res)=>{
  let pathname;try{pathname=new URL(req.url,'http://localhost').pathname}catch{return res.writeHead(400).end()}
  if(pathname==='/api/health'){res.writeHead(200,{'Content-Type':'application/json'});return res.end(JSON.stringify({ok:true,online:true}))}
  const file=assets[pathname];
  if(!file){res.writeHead(404);return res.end('No encontrado')}
  fs.readFile(path.join(ROOT,file),(err,data)=>{
    if(err){res.writeHead(404);return res.end('No encontrado')}
    const type=file.endsWith('.js')?'application/javascript; charset=utf-8':file.endsWith('.txt')?'text/plain; charset=utf-8':'text/html; charset=utf-8';
    res.writeHead(200,{'Content-Type':type,'X-Content-Type-Options':'nosniff'});res.end(data);
  });
});
const wss=new WebSocketServer({server,path:'/ws',maxPayload:20000});
function send(c,o){if(c.ws.readyState===WebSocket.OPEN)c.ws.send(JSON.stringify(o))}
function snapshot(room){return [...(rooms.get(room)||[])].map(id=>{const c=clients.get(id);return c?{peer:id,presence:c.presence}:null}).filter(Boolean)}
function broadcast(room){const peers=snapshot(room);for(const id of rooms.get(room)||[]){const c=clients.get(id);if(c)send(c,{type:'peers',peers})}}
function leave(c){const members=rooms.get(c.room);if(members){members.delete(c.id);if(!members.size)rooms.delete(c.room);else broadcast(c.room)}}
wss.on('connection',ws=>{
  const c={id:crypto.randomBytes(12).toString('hex'),ws,room:null,presence:{}};
  clients.set(c.id,c);
  ws.on('message',raw=>{
    let m;try{m=JSON.parse(raw.toString())}catch{return}
    if(!m||typeof m!=='object')return;
    if(m.type==='join'){
      if(typeof m.room!=='string'||!/^(lobby|ff[a-z0-9]{5}|q[a-z0-9]{2,40})$/.test(m.room))return;
      if(c.room)return;
      let members=rooms.get(m.room);if(!members){members=new Set();rooms.set(m.room,members)}
      if(m.room!=='lobby'&&members.size>=2){send(c,{type:'error',message:'Sala llena'});return}
      c.room=m.room;members.add(c.id);send(c,{type:'joined',id:c.id});broadcast(c.room);
    }else if(m.type==='presence'&&c.room){
      if(JSON.stringify(m.data||{}).length>4000)return;
      c.presence=(m.data&&typeof m.data==='object'&&!Array.isArray(m.data))?m.data:{};broadcast(c.room);
    }else if(m.type==='emit'&&c.room){
      if(!/^(meta|chunk|need|have|go|fin|fx)$/.test(m.event))return;
      for(const id of rooms.get(c.room)||[]){if(id!==c.id){const other=clients.get(id);if(other)send(other,{type:'event',event:m.event,data:m.data,peer:c.id})}}
    }
  });
  ws.on('close',()=>{if(c.room)leave(c);clients.delete(c.id)});
  ws.on('error',()=>{});
});
server.listen(PORT,'0.0.0.0',()=>console.log(`Funkforge en puerto ${PORT}`));
