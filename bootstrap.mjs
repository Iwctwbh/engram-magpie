// Runs outside Magpie's request loop. Never install packages into the user's Python.
import {spawnSync,spawn} from "node:child_process";
import {createHash} from "node:crypto";
import {homedir} from "node:os";
import {join,dirname} from "node:path";
import {fileURLToPath} from "node:url";
import {existsSync,readFileSync,writeFileSync,mkdirSync,renameSync,unlinkSync} from "node:fs";
import {inflateRawSync} from "node:zlib";

const root=dirname(fileURLToPath(import.meta.url));
const base=join(homedir(),".config","engram");
const win=process.platform==="win32";
const platform=process.platform+"-"+process.arch;
const runtime=join(base,"runtime");
const lockfile=join(root,"requirements.lock");
const hash=b=>createHash("sha256").update(b).digest("hex");
function pluginOptions(){
  for(const file of [join(homedir(),".config","magpie","plugins.json"),join(homedir(),".config","magpie","plugins.yml")]){
    try{
      const data=JSON.parse(readFileSync(file,"utf8"));
      const item=(data.plugins||[]).find(p=>p.options && (p.spec||"").includes("engram"));
      if(item)return item.options;
    }catch{}
  }
  return {};
}
const configured=pluginOptions();
const proxyMode=configured.proxyMode||"inherit";
if(proxyMode==="manual" && typeof configured.proxyUrl==="string"){
  try{
    const url=new URL(configured.proxyUrl);
    if(!["http:","https:"].includes(url.protocol)||url.username||url.password||url.search||url.hash)throw Error();
    for(const name of ["HTTP_PROXY","HTTPS_PROXY","ALL_PROXY","http_proxy","https_proxy","all_proxy"])process.env[name]=configured.proxyUrl;
  }catch{}
}else if(proxyMode==="off"){
  for(const name of ["HTTP_PROXY","HTTPS_PROXY","ALL_PROXY","http_proxy","https_proxy","all_proxy"])delete process.env[name];
}
const version=platform+"-"+hash(readFileSync(lockfile)).slice(0,16);
const envDir=join(runtime,version);
const interpreter=join(envDir,win?"Scripts/python.exe":"bin/python");
const ready=join(envDir,".ready");
const log=join(base,"bootstrap-status.json");
const detailLog=join(base,"bootstrap.log");
function publishPluginStatus(value){
  try{
    const file=join(homedir(),".config","magpie","plugins.json");
    const data=JSON.parse(readFileSync(file,"utf8"));
    const item=(data.plugins||[]).find(p=>p.options && (p.spec||"").includes("engram"));
    if(!item)return;
    item.options={...(item.options||{}),engramStatus:value};
    const temp=file+"."+process.pid+".tmp";
    const serialized=JSON.stringify(data,null,2)+"\n";
    writeFileSync(temp,serialized,{mode:0o600,flag:"wx"});
    // Windows cannot replace an existing file with renameSync. Keep the
    // atomic path on Linux and use a short direct write on Windows so the
    // diagnostic is still published there.
    if(process.platform==="win32"){
      writeFileSync(file,serialized,{mode:0o600});
      unlinkSync(temp);
    }else renameSync(temp,file);
  }catch{}
}
const options={cwd:root,windowsHide:true,encoding:"utf8",timeout:300000,
  env:{...process.env,UV_NO_PROGRESS:"1",UV_NO_CONFIG:"1",PIP_DISABLE_PIP_VERSION_CHECK:"1",PIP_NO_INPUT:"1"}};
function status(stage){
  const proxy = ["HTTPS_PROXY","https_proxy","HTTP_PROXY","http_proxy","ALL_PROXY","all_proxy"]
    .some(name => typeof process.env[name] === "string" && process.env[name].trim());
  const value = {stage,version,time:new Date().toISOString(),proxyConfigured:proxy,proxyMode};
  writeFileSync(log,JSON.stringify(value),{mode:0o600});
  try { writeFileSync(detailLog,JSON.stringify(value)+"\n",{flag:"a",mode:0o600}); } catch {}
  publishPluginStatus(value);
}
function run(program,args){
  const result=spawnSync(program,args,options);
  return result.status===0;
}
function pythonWorks(p){
  return run(p,["-I","-c","import sys;assert (3,11)<=sys.version_info[:2]<(3,15)"]);
}

// Only read the uv entry from a pinned wheel after verifying the entire archive.
function uvBinary(zip){
  const end=zip.lastIndexOf(Buffer.from([80,75,5,6]));
  if(end<0)throw Error("invalid-wheel");
  let pos=zip.readUInt32LE(end+16);
  for(let i=0;i<zip.readUInt16LE(end+10);i++){
    if(zip.readUInt32LE(pos)!==0x02014b50)break;
    const length=zip.readUInt16LE(pos+28);
    const name=zip.toString("utf8",pos+46,pos+46+length);
    if(name.endsWith("/scripts/"+(win?"uv.exe":"uv"))){
      const off=zip.readUInt32LE(pos+42);
      const start=off+30+zip.readUInt16LE(off+26)+zip.readUInt16LE(off+28);
      const bytes=zip.subarray(start,start+zip.readUInt32LE(pos+20));
      const method=zip.readUInt16LE(pos+10);
      if(method===8)return inflateRawSync(bytes);
      if(method===0)return bytes;
      break;
    }
    pos+=46+length+zip.readUInt16LE(pos+30)+zip.readUInt16LE(pos+32);
  }
  throw Error("uv-entry-missing");
}
async function acquireUV(){
  const uv=win?"uv.exe":"uv";
  for(const cmd of [uv,join(homedir(),".local","bin",uv)]){
    if(run(cmd,["--version"]))return cmd;
  }
  const spec=JSON.parse(readFileSync(join(root,"uv-wheels.json"),"utf8"))[platform];
  if(!spec)throw Error("unsupported-platform");
  const target=join(runtime,"uv-"+spec.sha256.slice(0,12)+(win?".exe":""));
  if(existsSync(target))return target;
  status("downloading-uv");
  let zip;
  try {
    const res=await fetch(spec.url,{redirect:"error",signal:AbortSignal.timeout(120000)});
    if(!res.ok)throw Error("uv-download-failed");
    zip=Buffer.from(await res.arrayBuffer());
  }catch {
    // Bun cannot use all system proxy protocols. curl also honours system proxy variables.
    const result=spawnSync(win?"curl.exe":"curl",["-q","-fsS","--proto","=https","--max-time","120",spec.url],
      {...options,encoding:null,maxBuffer:64*1024*1024});
    if(result.status!==0)throw Error("uv-download-failed");
    zip=result.stdout;
  }
  if(hash(zip)!==spec.sha256)throw Error("uv-hash-mismatch");
  const temp=target+"."+process.pid;
  writeFileSync(temp,uvBinary(zip),{mode:0o700,flag:"wx"});
  renameSync(temp,target);
  return target;
}
async function install(){
  if(existsSync(ready)&&pythonWorks(interpreter)&&run(interpreter,["-I","-c","import fastapi,uvicorn,numpy,PIL"]))return;
  const mutex=join(runtime,version+".lock");
  try{writeFileSync(mutex,String(process.pid),{flag:"wx",mode:0o600})}
  catch(e){
    if(e.code!=="EEXIST")throw e;
    const owner=Number(readFileSync(mutex,"utf8"));
    if(!Number.isSafeInteger(owner)||owner<=0)return false;
    try{process.kill(owner,0);return false}catch(err){if(err.code!=="ESRCH")return false}
    unlinkSync(mutex);
    return install();
  }
  try{
    status("creating-venv");
    const py=(win?["python.exe","python3.exe"]:["python3","python"]).find(pythonWorks);
    const deps=["--only-binary",":all:","--require-hashes","-r",lockfile];
    if(py && run(py,["-I","-m","venv",envDir])){
      status("installing-dependencies");
      if(run(interpreter,["-I","-m","pip","install",...deps])){
        writeFileSync(ready,version,{mode:0o600});return;
      }
    }
    const uv=await acquireUV();
    status("preparing-python");
    if(!run(uv,["venv","--allow-existing","--python",">=3.11,<3.15",envDir]))throw Error("python-install-failed");
    status("installing-dependencies");
    if(!run(uv,["pip","install","--python",interpreter,...deps]))throw Error("dependency-install-failed");
    writeFileSync(ready,version,{mode:0o600});
  }finally{unlinkSync(mutex)}
}
try{
  mkdirSync(runtime,{recursive:true,mode:0o700});
  if(await install()!==false && process.argv[2]!=="--prepare"){
    status("starting");
    const child=spawn(interpreter,["-I","-B",join(root,"bootstrap.py")],{
      cwd:root,windowsHide:true,stdio:"ignore",detached:true,
      env:process.env
    });
    child.on("error",()=>status("launch-failed"));
    child.unref();
  }
}catch(error){
  const stage=["unsupported-platform","uv-download-failed","uv-hash-mismatch","uv-entry-missing","python-install-failed","dependency-install-failed"].includes(error.message)?error.message:"bootstrap-failed";
  status(stage);
  const failure={stage,error:String(error?.message||error),time:new Date().toISOString()};
  try { writeFileSync(detailLog,JSON.stringify(failure)+"\n",{flag:"a",mode:0o600}); } catch {}
  publishPluginStatus(failure);
  process.exitCode=1;
}
