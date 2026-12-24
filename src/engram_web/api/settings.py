"""Local machine configuration; secrets are write-only on the web API."""
import hashlib
import json
import os
import socket
import sys
from pathlib import Path
from threading import RLock
from typing import Literal
from urllib.parse import urlsplit

from fastapi import APIRouter, HTTPException, Request, Response
from pydantic import BaseModel, ConfigDict, Field

from engram.connections import public_connection, resolve_connection, valid_url
from engram.machine_config import hydrate, raw, save
from engram.provenance import config_lock, machine_slug

from ..core import magpie, reclassification, semantic
from ._deps import same_origin

router = APIRouter(prefix="/api/settings")
LOCK = RLock()


class Connection(BaseModel):
    model_config = ConfigDict(extra="forbid")
    id: str = Field(min_length=1, max_length=200)
    name: str = Field(min_length=1, max_length=200)
    base_url: str = ""
    models: list[str] = Field(default_factory=list)
    api_key: str | None = None
    secret_ref: dict[str, str] | None = None
    source_path: str | None = None
    has_api_key: bool = False
    proxy_mode: Literal["auto", "direct", "environment"] = "auto"


class ClassificationBinding(BaseModel):
    model_config = ConfigDict(extra="forbid")
    revision: str
    classification_connection: str | None = Field(default=None, min_length=1, max_length=200)
    classification_model: str | None = Field(default=None, min_length=1, max_length=240)


class Values(ClassificationBinding):
    device: str | None = None
    memory_root: str | None = None
    python: str | None = None
    machine_id: str | None = None
    embed_backend: str | None = None
    connections: list[Connection] | None = None
    embedding_connection: str | None = None
    embedding_model: str | None = None
    embedding_revision: str | None = None
    ai_connection: str | None = None
    ai_selected_model: str | None = None
    ai_base_url: str = ""
    ai_model: str = ""
    ai_api_key: str | None = None  # omitted preserves existing secret; empty clears


def read_config(path):
    try:
        raw = path.read_bytes() if path.exists() else b"{}"
        data = json.loads(raw.decode("utf-8-sig"))
        if not isinstance(data, dict) or (data.get("ai") is not None and not isinstance(data.get("ai"), dict)):
            raise ValueError()
        hydrate(path, data)
        if 'connections' not in data:
            ai = data.get('ai') or {}
            data['connections'] = ([{'id': 'legacy-ai', 'name': '已有 AI 连接', 'base_url': ai.get('base_url', ''), 'models': [ai['model']] if ai.get('model') else [], 'api_key': ai.get('api_key', '')}] if any(ai.get(k) for k in ('base_url', 'model', 'api_key')) else [])
            if data['connections']:
                data.setdefault('ai_connection', 'legacy-ai')
                data.setdefault('ai_selected_model', ai.get('model', ''))
        return data, hashlib.sha256(raw).hexdigest()
    except (ValueError, OSError):
        raise HTTPException(422, f"{path.name} 无法读取，请先修复文件格式")


def view(request):
    data, revision = read_config(request.app.state.config_path)
    ai = data.get("ai") or {}
    return {"revision": revision, "values": {k: data.get(k) for k in
            ("memory_root", "python", "machine_id", "embed_backend", "device", "embedding_connection", "embedding_model", "embedding_revision", "ai_connection", "ai_selected_model",
             "classification_connection", "classification_model")},
            "connections": [public_connection(p) for p in data.get("connections", [])],
            "ai": {"base_url": ai.get("base_url", ""), "model": ai.get("model", ""),
                   "has_api_key": bool(ai.get("api_key"))},
            "placeholders": {
                "machine_id": os.environ.get("ENGRAM_MACHINE_ID") or data.get("machine_id") or
                              f"m-{machine_slug(socket.gethostname())}-<random6>",
                "device": os.environ.get("ENGRAM_DEVICE") or data.get("device") or socket.gethostname(),
                "python": sys.executable,
            },
            "config_path": str(request.app.state.config_path),
            "active_ledger": str(request.app.state.ledger_dir.resolve()),
            "active_derived": str(request.app.state.derived_root.resolve()),
            "overrides": {k: os.environ[k] for k in
                ("SESSION_MEMORY_ROOT", "SESSION_MEMORY_PYTHON", "ENGRAM_MACHINE_ID") if os.environ.get(k)}}


@router.get("")
def get_settings(request: Request, response: Response):
    response.headers["Cache-Control"] = "no-store"
    with LOCK:
        return view(request)


def _classification_binding(data, body):
    keys = {"classification_connection", "classification_model"}
    if not keys.issubset(body.model_fields_set):
        if keys & body.model_fields_set or not isinstance(body, Values):
            raise HTTPException(422, "请同时指定归类连接和模型")
        # Older settings clients don't know about the binding. Keep it intact.
        connection = data.get("classification_connection")
        model = data.get("classification_model")
    else:
        connection = body.classification_connection
        model = body.classification_model
    if connection is None and model is None:
        for key in keys:
            data.pop(key, None)
        return
    if not connection or not model or not model.strip() or not model.isprintable():
        raise HTTPException(422, "请选择归类连接并填写模型 ID")
    model = model.strip()
    try:
        if connection == "magpie":
            # Saving other settings must also work while the gateway is offline.
            previous = data.get("classification_connection"), data.get("classification_model")
            if previous != (connection, model) and model not in magpie.models():
                raise ValueError("所选网关归类模型不可用，请刷新模型列表")
        elif not valid_url(resolve_connection(data, connection).get("base_url", "")):
            raise ValueError("归类模型的独立连接地址无效")
    except ValueError as exc:
        raise HTTPException(422, str(exc)) from None
    data.update(classification_connection=connection, classification_model=model)


@router.post("/classification")
def save_classification(body: ClassificationBinding, request: Request):
    """The inline picker never resubmits credentials or writes extraction settings."""
    same_origin(request)
    path = request.app.state.config_path
    with LOCK, config_lock(path):
        data, revision = read_config(path)
        if revision != body.revision:
            raise HTTPException(409, "配置已在其他窗口修改，请重新选择归类模型")
        _classification_binding(data, body)
        # read_config synthesizes a connection for legacy configs. Preserve the
        # actual file format, including the legacy AI selection and credentials.
        original = hydrate(path, raw(path))
        for key in ("classification_connection", "classification_model"):
            if key in data:
                original[key] = data[key]
            else:
                original.pop(key, None)
        save(path, original)
    reclassification.pause_if_changed(request.app.state.center)
    return {"saved": True}


@router.put("")
def save_settings(body: Values, request: Request, response: Response):
    same_origin(request)
    updates = {k: (getattr(body, k) or None) for k in
               ("memory_root", "python", "machine_id", "embed_backend", "device")}
    if body.embed_backend not in (None, "", "qwen3-gguf", "agent", "api", "magpie"):
        raise HTTPException(422, "不支持的向量后端")
    for key in ("memory_root", "python"):
        value = updates[key]
        if value and (not Path(value).is_absolute() or "\x00" in value):
            raise HTTPException(422, f"{key} 必须是绝对路径")
    if body.ai_base_url:
        url = urlsplit(body.ai_base_url)
        if url.scheme not in ("http", "https") or not url.hostname or url.username or url.password or url.query or url.fragment:
            raise HTTPException(422, "API 地址须为 http(s) 地址，不包含密钥、查询参数或片段")
    with LOCK, config_lock(request.app.state.config_path):
        data, revision = read_config(request.app.state.config_path)
        if revision != body.revision:
            raise HTTPException(409, "配置已被其他窗口修改，请重新打开设置后编辑")
        before = semantic.provider_signature(data)
        if body.connections is not None:
            old = {p['id']: p for p in data.get('connections', [])}
            merged = []
            seen = set()
            for entry in body.connections:
                p = entry.model_dump(exclude={'has_api_key', 'source_path'})
                p['models'] = list(dict.fromkeys(m.strip() for m in p['models'] if m.strip()))
                if p['id'] in seen: raise HTTPException(422, '连接 ID 重复')
                seen.add(p['id'])
                if p['base_url'] and not valid_url(p['base_url']): raise HTTPException(422, '连接地址无效')
                if p['api_key'] is None:
                    prior = old.get(p['id'], {})
                    p['api_key'] = prior.get('api_key', '') if prior.get('base_url') == p['base_url'] else ''
                if p.pop('secret_ref', None):
                    raise HTTPException(422, '密钥引用已停用，请手动配置 API Key')
                merged.append(p)
            for selected in (body.embedding_connection, body.ai_connection):
                if selected and selected != 'magpie' and selected not in seen: raise HTTPException(422, '所选连接已删除，请重新选择')
            if body.embed_backend in ('api', 'magpie'):
                if body.embed_backend == 'magpie':
                    if body.embedding_connection != 'magpie' or not body.embedding_model:
                        raise HTTPException(422, 'Magpie 向量需要选择网关模型')
                    chosen = None
                else:
                    chosen = next((p for p in merged if p['id'] == body.embedding_connection), None)
                if body.embed_backend == 'api' and (not chosen or not chosen['base_url'] or not body.embedding_model):
                    raise HTTPException(422, 'API 向量需要选择连接并填写向量模型')
            data['connections'] = merged
            for k in ('embedding_connection', 'embedding_model', 'embedding_revision', 'ai_connection', 'ai_selected_model'):
                data[k] = getattr(body, k)
        _classification_binding(data, body)
        data.pop("agent", None)
        data.pop("model", None)
        data.update(updates)
        ai = dict(data.get("ai") or {})
        if ai.get("base_url", "") != body.ai_base_url:
            ai.pop("api_key", None)
        ai.update(base_url=body.ai_base_url, model=body.ai_model)
        if body.ai_api_key is not None:
            ai["api_key"] = body.ai_api_key
        if body.connections is None:
            data["ai"] = ai
        else:
            data.pop("ai", None)
        save(request.app.state.config_path, data)
        response.headers["Cache-Control"] = "no-store"
        result = view(request)
    reclassification.pause_if_changed(request.app.state.center)
    if before != semantic.provider_signature(data):
        request.app.state.center.index.reset()
    return result


@router.post("/open-folder")
def open_folder(request: Request):
    same_origin(request)
    data, _ = read_config(request.app.state.config_path)
    folder = Path(data.get('memory_root') or request.app.state.ledger_dir.parent).resolve()
    if not folder.is_dir(): raise HTTPException(422, '记忆目录不存在，请先检查保存的路径')
    try:
        if os.name == 'nt': os.startfile(str(folder))
        else:
            import subprocess
            import sys
            subprocess.Popen(['open' if sys.platform == 'darwin' else 'xdg-open', str(folder)])
    except OSError:
        raise HTTPException(422, '无法打开系统文件管理器') from None
    return {'opened': True}


@router.post("/choose-folder")
def choose_folder(request: Request, response: Response):
    same_origin(request)
    from ..core.folder_picker import choose_directory
    data, _ = read_config(request.app.state.config_path)
    initial = Path(data.get('memory_root') or request.app.state.ledger_dir.parent)
    try:
        result = choose_directory(initial)
    except ValueError as exc:
        raise HTTPException(422, str(exc)) from None
    response.headers['Cache-Control'] = 'no-store'
    return {'path': result}
