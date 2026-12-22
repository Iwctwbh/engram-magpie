// Runs outside Magpie's request loop. Never install packages into the user's Python.
import {spawn} from "node:child_process";
import {createHash} from "node:crypto";
import {homedir} from "node:os";
import {join,dirname,resolve} from "node:path";
import {fileURLToPath} from "node:url";
import {existsSync,readFileSync,writeFileSync,mkdirSync,renameSync,unlinkSync} from "node:fs";
import {createInterface} from "node:readline";
import {inflateRawSync} from "node:zlib";
import {report, reportReady} from "./diagnostics.mjs";
import {panelReady, pluginVersion, registeredService} from "./service.mjs";

const script=fileURLToPath(import.meta.url);
const root=dirname(script);
const base=join(homedir(),".config","engram");
const win=process.platform==="win32";
const platform=process.platform+"-"+process.arch;
const runtime=join(base,"runtime");
const lockfile=join(root,"requirements.lock");
const hash=b=>createHash("sha256").update(b).digest("hex");
const version=platform+"-"+hash(readFileSync(lockfile)).slice(0,16);
const envDir=join(runtime,version);
const interpreter=join(envDir,win?"Scripts/python.exe":"bin/python");
const ready=join(envDir,".ready");
const proxies=["HTTP_PROXY","HTTPS_PROXY","ALL_PROXY","http_proxy","https_proxy","all_proxy"];
const backendEnv={...process.env, ENGRAM_PLUGIN_VERSION:pluginVersion};
delete backendEnv.ENGRAM_SETUP_OPTIONS;

export function setupEnvironment(input, original) {
  const env={...original,UV_NO_PROGRESS:"1",UV_NO_CONFIG:"1",PIP_DISABLE_PIP_VERSION_CHECK:"1",PIP_NO_INPUT:"1"};
  delete env.ENGRAM_SETUP_OPTIONS;
  const mode=input?.proxyMode ?? "inherit";
  if (!["manual","off","inherit"].includes(mode)) throw Error("proxy-invalid");
  if (mode!=="inherit") {
    for(const name of Object.keys(env)){
      if (proxies.includes(name.toUpperCase()) || name.toUpperCase()==="PIP_PROXY") delete env[name];
    }
    env.NO_PROXY=env.no_proxy="localhost,127.0.0.1,::1";
  }
  if (mode==="manual") {
    let url;
    const raw=input.proxyUrl;
    if (typeof raw !== "string" || !/^https?:\/\/[^\s\\/?#@]+\/?$/i.test(raw)) throw Error("proxy-invalid");
    try { url=new URL(raw); } catch { throw Error("proxy-invalid"); }
    if (url.username || url.password || url.pathname!=="/" || url.port==="0" || /:\/?$/.test(raw)) throw Error("proxy-invalid");
    for (const name of proxies) env[name]=url.origin;
  }
  return env;
}

function scrub(line, env) {
  let clean=line.replace(/\x1b\[[0-9;?]*[A-Za-z]/g,"").replace(/[\x00-\x1f\x7f]/g," ").trim();
  if (/authorization|password|api[-_ ]?key|bearer\s|(?:^|[\s_-])token\b|secret|cookie:/i.test(clean))
    return "[已隐藏可能包含凭据的输出]";
  for (const name of proxies) {
    if (!env[name]) continue;
    try {
      const url=new URL(env[name]);
      clean=clean.replaceAll(url.hostname,"[代理]");
    } catch { clean=clean.replaceAll(env[name],"[代理]"); }
  }
  return clean.replace(/(?:https?|socks\w*):\/\/[^\s'"]+/gi,"[链接]")
    .replace(/[\w.-]+:[^\s@]+@[^\s]+/g,"[凭据]")
    .replace(/\b(?:gh[pousr]_|github_pat_|sk-)[A-Za-z0-9_-]{8,}/g,"[凭据]")
    .replaceAll(homedir(),"~").slice(0,300);
}

// Keep the first line live and batch chatty progress output. Never log command
// arguments, forwarded environment variables, or curl's binary stdout.
export async function runCommand(label, program, args, env, log, {timeout=300000, binary=false}={}) {
  let child;
  try {
    child=spawn(program,args,{cwd:root,windowsHide:true,env,stdio:["ignore","pipe","pipe"]});
  } catch (error) {
    log(label+" · 启动失败 "+(error.code||error.name||"unknown"));
    return {ok:false};
  }
  const chunks=[];
  let size=0, failure="", lastOutput=Date.now(), pending=[], flushTimer;
  let finish, settled=false, forceTimer;
  const abort=(reason)=>{
    failure=reason;
    try { child.kill("SIGKILL"); } catch {}
    // A descendant can keep stdio handles open after SIGKILL on Windows.
    // Bound the wait so a failed installer never leaves the page waiting.
    if (!forceTimer) {
      forceTimer=setTimeout(()=>finish?.({code:null,signal:"SIGKILL"}),2000);
      forceTimer.unref?.();
    }
  };
  const flush=()=>{
    clearTimeout(flushTimer);
    flushTimer=undefined;
    if (pending.length) log(pending.join(" · "));
    pending=[];
  };
  const receive=(channel,line)=>{
    const clean=scrub(line,env);
    if (!clean) return;
    lastOutput=Date.now();
    if (pending.length===4) pending.shift();
    pending.push(label+" "+channel+" | "+clean);
    if (!flushTimer) flushTimer=setTimeout(flush,350);
  };
  if (binary) {
    child.stdout.on("data",chunk=>{
      size+=chunk.length;
      if (size<=64*1024*1024) chunks.push(chunk);
      else abort("下载超过 64 MB");
    });
  } else {
    createInterface({input:child.stdout,crlfDelay:Infinity}).on("line",line=>receive("stdout",line));
  }
  createInterface({input:child.stderr,crlfDelay:Infinity}).on("line",line=>receive("stderr",line));
  const deadline=setTimeout(()=>{
    abort("执行超时（"+Math.ceil(timeout/1000)+" 秒）");
  },timeout);
  const heartbeat=setInterval(()=>{
    const seconds=Math.floor((Date.now()-lastOutput)/1000);
    if(seconds>=15) log(label+" 正在运行，已 "+seconds+" 秒无新输出");
  },15000);
  const result=await new Promise(resolve=>{
    finish=value=>{
      if (settled) return;
      settled=true;
      if (forceTimer) clearTimeout(forceTimer);
      resolve(value);
    };
    child.once("error",error=>{failure=error.code||"命令无法启动"; finish({});});
    child.once("close",(code,signal)=>finish({code,signal}));
  });
  clearTimeout(deadline);
  clearInterval(heartbeat);
  flush();
  const ok=!failure && result.code===0;
  log(label+" · "+(failure || (result.signal ? "信号 "+result.signal : "退出码 "+result.code)));
  return {ok, data:binary && ok ? Buffer.concat(chunks) : undefined};
}

let proxyMode="inherit", proxyConfigured=false, currentStage="creating-venv", env;
function status(stage,message) {
  currentStage=stage;
  // Diagnostics are best-effort. A read-only home or a page asset that is
  // being replaced must never turn a working Python setup into a failed one.
  try { report(stage,message,{proxyMode,proxyConfigured}); } catch {}
}
function output(line){status(currentStage,line);}
async function run(label,program,args,timeout) {
  return (await runCommand(label,program,args,env,output,{timeout})).ok;
}
function pythonWorks(p){
  return run("检测 Python",p,["-I","-c","import sys;print(sys.version.split()[0]);assert (3,11)<=sys.version_info[:2]<(3,15)"],15000);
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
    if(await run("检测 uv",cmd,["--version"],15000))return cmd;
  }
  const spec=JSON.parse(readFileSync(join(root,"uv-wheels.json"),"utf8"))[platform];
  if(!spec)throw Error("unsupported-platform");
  const target=join(runtime,"uv-"+spec.sha256.slice(0,12)+(win?".exe":""));
  if(existsSync(target))return target;
  status("downloading-uv","从 files.pythonhosted.org 下载 uv，限时 120 秒");
  let zip;
  try {
    // Bun fetch observes the installer process environment. The Python
    // service is always launched with the original backendEnv below.
    if (proxyMode!=="inherit") {
      for (const name of [...proxies,"NO_PROXY","no_proxy"]) {
        if (env[name]) process.env[name]=env[name];
        else delete process.env[name];
      }
    }
    // Bun's fetch does not consistently honor HTTP(S)_PROXY on all releases.
    // Manual and disabled proxy modes therefore use curl, whose environment is
    // explicit and isolated in `env`; inherit mode can use fetch first.
    if (proxyMode !== "inherit" && proxyConfigured) throw Error("curl-proxy");
    const res=await fetch(spec.url,{redirect:"error",signal:AbortSignal.timeout(120000)});
    output("下载响应 HTTP "+res.status);
    if(!res.ok)throw Error("uv-download-failed");
    zip=Buffer.from(await res.arrayBuffer());
  }catch(error){
    const reason=error.message==="curl-proxy" ? "通过代理下载" : "下载异常 "+(error.cause?.code||error.name);
    output(reason+"，改用 curl");
    const result=await runCommand("curl",win?"curl.exe":"curl",["-q","-fsS","--proto","=https","--max-time","120",spec.url],
      env,output,{binary:true,timeout:125000});
    if(!result.ok)throw Error("uv-download-failed");
    zip=result.data;
  }
  if(hash(zip)!==spec.sha256)throw Error("uv-hash-mismatch");
  const temp=target+"."+process.pid;
  writeFileSync(temp,uvBinary(zip),{mode:0o700,flag:"wx"});
  renameSync(temp,target);
  return target;
}

// The environment is not the end of initialization. Keep ownership through
// pairing and Uvicorn startup, even if Magpie reloads the hook in between.
async function withSetupLock(work){
  const mutex=join(runtime,version+".lock");
  try{writeFileSync(mutex,String(process.pid),{flag:"wx",mode:0o600})}
  catch(e){
    if(e.code!=="EEXIST")throw e;
    const owner=Number(readFileSync(mutex,"utf8"));
    if(!Number.isSafeInteger(owner)||owner<=0)return false;
    try{process.kill(owner,0);return false}catch(err){if(err.code!=="ESRCH")return false}
    unlinkSync(mutex);
    return withSetupLock(work);
  }
  try { return await work(); }
  finally { unlinkSync(mutex); }
}

async function install(){
    let input;
    try { input=JSON.parse(process.env.ENGRAM_SETUP_OPTIONS||"{}"); } catch {throw Error("proxy-invalid");}
    proxyMode=["manual","off","inherit"].includes(input?.proxyMode) ? input.proxyMode : "inherit";
    env=setupEnvironment(input,backendEnv);
    proxyConfigured=proxies.some(name=>Boolean(env[name]?.trim()));
    status("starting-bootstrap","检测 Python 3.11–3.14 · "+platform);
    if(existsSync(ready)&&await pythonWorks(interpreter)&&await run("检查已安装依赖",interpreter,["-I","-c","import fastapi,uvicorn,numpy,PIL"]))return;
    status("creating-venv","查找可用的 Python 并创建独立环境");
    let py;
    for(const candidate of win?["python.exe","python3.exe"]:["python3","python"]){
      if(await pythonWorks(candidate)){py=candidate;break;}
    }
    const deps=["--only-binary",":all:","--require-hashes","-r",lockfile];
    if(py && await run("python -m venv",py,["-I","-m","venv",envDir])){
      status("installing-dependencies","使用 pip 安装锁定依赖，限时 300 秒");
      if(await run("pip",interpreter,["-I","-m","pip","install",...deps])){
        writeFileSync(ready,version,{mode:0o600});return;
      }
    }
    status("preparing-python","系统 Python 或 pip 不可用，尝试 uv");
    const uv=await acquireUV();
    status("preparing-python","使用 uv 准备 Python 3.11–3.14");
    if(!await run("uv venv",uv,["venv","--allow-existing","--python",">=3.11,<3.15",envDir]))throw Error("python-install-failed");
    status("installing-dependencies","使用 uv 安装锁定依赖，限时 300 秒");
    if(!await run("uv pip",uv,["pip","install","--python",interpreter,...deps]))throw Error("dependency-install-failed");
    writeFileSync(ready,version,{mode:0o600});
}

const errors={
  "unsupported-platform":"当前系统或架构没有匹配的 uv 安装包",
  "uv-download-failed":"下载 uv 失败，请检查上方网络错误和代理设置",
  "uv-hash-mismatch":"uv 文件校验失败，请检查网络后重试",
  "invalid-wheel":"下载的 uv 文件格式无效，请检查网络和代理设置",
  "uv-entry-missing":"uv 安装包缺少可执行文件",
  "python-install-failed":"uv 创建 Python 环境失败",
  "dependency-install-failed":"依赖安装失败，请查看上方 uv pip 输出",
  "proxy-invalid":"代理配置无效，请填写不含账号密码的 HTTP 或 HTTPS 代理地址",
};
async function serviceStarted() {
  const local = await registeredService();
  if (local?.version !== pluginVersion || !await panelReady(local)) return false;
  // A host reload during pairing may outlive the original hook monitor.
  reportReady(local.port);
  return true;
}

export function serviceExitMessage(code, signal) {
  const reason = {
    2: "请检查账本目录和启动参数",
    65: "启动配置无效或缺少必要字段",
    66: "启动所需的文件或目录不存在",
    73: "磁盘剩余空间不足",
    77: "访问被拒绝，请检查目录和端口权限",
    98: "记忆服务的端口仍被占用，请检查同机服务",
  }[code];
  const detail = signal ? "信号 " + signal : "退出码 " + code;
  return "Python 服务登记前退出 · " + detail + (reason ? " · " + reason : "");
}

async function initialize() {
  const prepare = process.argv[2] === "--prepare";
  if (!prepare && await serviceStarted()) return;
  await install();
  if (prepare) {
    status("starting","Python 环境准备完成");
    return;
  }
  if (await serviceStarted()) return;
  status("starting","正在启动 Python 记忆服务");
  const child=spawn(interpreter,["-I","-B",join(root,"bootstrap.py")],{
    cwd:root,windowsHide:true,stdio:"ignore",detached:true,env:backendEnv
  });
  let failure;
  child.once("error",error=>{ failure=["launch-failed","Python 启动失败 "+(error.code||"")]; });
  child.once("exit",(code,signal)=>{
    failure=["service-failed",serviceExitMessage(code,signal)];
  });
  child.unref();
  const deadline = Date.now() + 300000;
  while (Date.now() < deadline) {
    if (await serviceStarted()) return;
    if (failure) {
      status(...failure);
      process.exitCode=1;
      return;
    }
    await new Promise(resolve=>setTimeout(resolve,500));
  }
  status("bootstrap-timeout","Python 服务 5 分钟内未就绪，请检查端口和账本目录");
  process.exitCode=1;
}

async function main(){
  try{
    mkdirSync(runtime,{recursive:true,mode:0o700});
    await withSetupLock(initialize);
  }catch(error){
    if(Object.hasOwn(errors,error.message))status(error.message,errors[error.message]);
    else status("bootstrap-failed","初始化失败 "+(error.code||error.name));
    process.exitCode=1;
  }
}

if(process.argv[1] && resolve(process.argv[1])===script)await main();
