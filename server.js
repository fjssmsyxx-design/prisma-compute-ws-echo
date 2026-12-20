const http=require('http'),net=require('net'),tls=require('tls'),dns=require('dns').promises;
const {WebSocketServer}=require('ws');
const UUID=(process.env.UUID||'').replace(/-/g,'').toLowerCase();
const PORT=process.env.PORT||8080;
function probe(host,port,useTls){return new Promise(res=>{const t=Date.now();const s=useTls?tls.connect({host,port,servername:host,rejectUnauthorized:false}):net.connect({host,port});const done=(ok,extra)=>{try{s.destroy()}catch{};res({host,port,tls:!!useTls,ok,ms:Date.now()-t,...extra})};s.setTimeout(6000,()=>done(false,{err:'timeout'}));s.on('error',e=>done(false,{err:e.code||e.message}));s.on(useTls?'secureConnect':'connect',()=>done(true,useTls?{alpn:s.alpnProtocol||null}:{}));});}
const server=http.createServer(async(req,res)=>{
 if(req.url==='/health'){res.setHeader('content-type','application/json');return res.end(JSON.stringify({ok:true,service:'prisma-harbor',uuidSet:!!UUID}));}
 if(req.url==='/probe'){const targets=[['www.gstatic.com',443,1],['50.39.199.184',1442,0],['74.101.116.127',1570,0],['www.vpngate.net',443,1]];
  const out=[];for(const t of targets)out.push(await probe(...t));
  let dnsOk=null;try{dnsOk=await dns.lookup('www.google.com')}catch(e){dnsOk={err:e.code}}
  res.setHeader('content-type','application/json');return res.end(JSON.stringify({dns:dnsOk,probes:out},null,2));}
 res.statusCode=404;res.end('not found');});
const wss=new WebSocketServer({server,path:'/ch/us'});
wss.on('connection',ws=>{
 const hb=setInterval(()=>{if(ws.readyState===1)ws.ping()},25000);ws.on('close',()=>clearInterval(hb));
 let stage=0,buf=Buffer.alloc(0),tcp=null;
 ws.on('message',data=>{
  if(stage===1){if(tcp&&!tcp.destroyed)tcp.write(data);return;}
  buf=Buffer.concat([buf,Buffer.from(data)]);
  if(buf.length<24)return;
  if(buf[0]!==0)return ws.close();
  const id=buf.subarray(1,17).toString('hex');if(UUID&&id!==UUID)return ws.close();
  const addLen=buf[17];let off=18+addLen;if(buf.length<off+4)return;
  const cmd=buf[off];const port=buf.readUInt16BE(off+1);const atyp=buf[off+3];off+=4;let host;
  if(atyp===1){host=[...buf.subarray(off,off+4)].join('.');off+=4;}
  else if(atyp===2){const l=buf[off];host=buf.subarray(off+1,off+1+l).toString();off+=1+l;}
  else if(atyp===3){const p=[];for(let i=0;i<8;i++)p.push(buf.readUInt16BE(off+i*2).toString(16));host=p.join(':');off+=16;}
  else return ws.close();
  if(cmd!==1)return ws.close();
  stage=1;const rest=buf.subarray(off);
  tcp=net.connect({host,port},()=>{ws.send(Buffer.from([0,0]));if(rest.length)tcp.write(rest);});
  tcp.on('data',d=>{if(ws.readyState===1)ws.send(d)});
  tcp.on('error',()=>ws.close());tcp.on('close',()=>ws.close());ws.on('close',()=>tcp.destroy());
 });});
server.listen(PORT,'0.0.0.0',()=>console.log('listening',PORT));
