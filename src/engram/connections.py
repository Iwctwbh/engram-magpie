"""Shared model connections configured manually in the local config."""
import ipaddress
import json
from urllib.parse import urlsplit
from urllib.request import ProxyHandler

from .paths import config_path


def config(path=None):
    p = config_path(path)
    from .machine_config import hydrate, raw
    return hydrate(p, raw(p))


def valid_url(value):
    try:
        u = urlsplit(value)
        return u.scheme in ('http', 'https') and bool(u.hostname) and not (u.username or u.password or u.query or u.fragment) and not any(c.isspace() for c in value)
    except ValueError:
        return False


def public_connection(p):
    return {k: p.get(k) for k in ('id', 'name', 'base_url', 'models', 'secret_ref')} | {'has_api_key': bool(p.get('api_key')), 'proxy_mode': p.get('proxy_mode', 'auto')}


def resolve_connection(data, connection_id):
    p = next((p for p in data.get('connections', []) if p['id'] == connection_id), None)
    if p is None: raise ValueError('请先选择模型连接')
    p = dict(p)
    if p.get('secret_ref'):
        raise ValueError('密钥引用已停用，请在模型连接中手动配置 API Key')
    return p


def connection_proxy(connection):
    mode = connection.get('proxy_mode', 'auto')
    if mode == 'direct':
        return ProxyHandler({})
    if mode == 'environment':
        return ProxyHandler()
    if mode != 'auto':
        raise ValueError('不支持的代理方式')
    host = urlsplit(connection.get('base_url', '')).hostname
    try:
        address = ipaddress.ip_address(host)
        direct = address.is_private or address.is_loopback or address.is_link_local
    except ValueError:
        direct = host == 'localhost'
    return ProxyHandler({}) if direct else ProxyHandler()
