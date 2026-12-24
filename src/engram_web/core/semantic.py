"""Per-ledger online index. Only a scoped search can request document embeddings."""

import json
import os
import re
import threading
import time
from collections import OrderedDict
from datetime import UTC, datetime
from itertools import islice

from engram.domain.temporal import validity

BATCH = 16
QUERY_TIMEOUT = 2.0


def documents(snap):
    """Prepare immutable (scope, content) references once per published generation."""
    from .center import sensitive

    docs = {mid: (n["scope"], n["text"]) for mid, n in snap.all_nodes_by_id.items()
            if n["status"] == "active" and n["text"] and not sensitive(n["text"]) and snap.limits.get(mid) != {}}
    docs.update({"topic:" + tid: (card["scope"], card["summary"])
                 for tid, card in snap.topics.items() if not card.get("unbounded") and not sensitive(card["summary"])})
    return docs


def provider_signature(config):
    from .center import digest

    selected = config.get("embedding_connection")
    connection = next((c for c in config.get("connections", []) if c.get("id") == selected), None)
    return digest(config.get("embed_backend"), selected, config.get("embedding_model"),
                  config.get("embedding_revision"), connection, os.getenv("MAGPIE_ADDR"))


def _signature(center):
    from .center import digest

    options = center.options()
    if not options.semantic:
        return ""
    return digest(provider_signature(center.config()), [r.model_dump() for r in options.routes],
                  options.recall, options.learn, options.ai_routing)


def _error(exc):
    """No provider messages, URLs, credentials or queries in persistent diagnostics."""
    if isinstance(exc, TimeoutError) or "超时" in str(exc):
        return "向量服务连接失败或超时"
    if isinstance(exc, ImportError):
        return "向量依赖未安装"
    match = re.fullmatch(r"向量 API 请求失败（HTTP (\d{3})）", str(exc))
    if match:
        return f"向量服务返回 HTTP {match[1]}"
    if isinstance(exc, ValueError):
        return "向量配置或返回数据无效，请检查模型和维度"
    return "向量服务暂不可用"


def _unit(value):
    import numpy as np

    vector = np.asarray(value, dtype=np.float32)
    if vector.ndim != 1 or not vector.size or not np.isfinite(vector).all():
        raise ValueError("invalid embedding")
    norm = float(np.linalg.norm(vector))
    if not (0 < norm < float("inf")):
        raise ValueError("invalid embedding magnitude")
    return vector / norm


class OnlineIndex:
    def __init__(self, center):
        self.center = center
        self.lock = threading.Lock()
        self.signal = threading.Event()
        self.thread = threading.Thread(target=self.run, daemon=True, name="engram-index")
        self.slots = threading.BoundedSemaphore(2)
        self.pending = OrderedDict()
        self.cache = {}
        self.signature = ""
        self.epoch = 0
        self.batch_size = BATCH
        self.generation = None
        self.error = ""
        self.retry = self.failures = 0
        self.last = {}

    def reset(self, signature=""):
        with self.lock:
            self.epoch += 1
            self.signature = signature
            self.batch_size = BATCH
            self.generation = None
            self.pending.clear()
            self.cache.clear()
            self.last = {}
            self.retry = self.failures = 0
            self.error = ""

    def _prune(self, snap):
        if self.generation == snap.fingerprint:
            return
        self.generation = snap.fingerprint
        for mid in list(self.cache):
            if self.cache[mid][0] != snap.documents.get(mid):
                del self.cache[mid]
        for mid in list(self.pending):
            if self.pending[mid] != snap.documents.get(mid):
                del self.pending[mid]

    def status(self, snap=None):
        with self.lock:
            if snap is not None:
                self._prune(snap)
            return {"ready": len(self.cache), "pending": len(self.pending), "error": self.error,
                    "retry_at": self.retry, "last": self.last.copy()}

    def run(self):
        if not self.center.halt.wait(0.25):
            try:
                self.restore()
            except Exception as exc:  # noqa: BLE001 - a stale cache must not terminate the indexer
                with self.lock:
                    self.error = _error(exc)
        while not self.center.halt.is_set():
            self.signal.wait(0.5 if self.pending else 30)
            self.signal.clear()
            if self.center.halt.is_set():
                return
            self.step()

    def restore(self):
        """Load valid cached API vectors after restart. Never warm via an unsolicited upload."""
        if not self.center.path.exists() or self.center.config().get("embed_backend") not in ("api", "magpie"):
            return
        signature = _signature(self.center)
        if not signature:
            return
        epoch = self.epoch
        import numpy as np

        from .center import digest

        version = self.center.provider().digest()
        with self.center.state.snapshots.lease() as snap:
            docs = snap.documents
        ready = {}
        with self.center.db() as db:
            for mid, stamp, value in db.execute("SELECT id, stamp, vector FROM vectors"):
                if mid in docs and stamp == digest(version, docs[mid][1]):
                    try:
                        ready[mid] = (docs[mid], _unit(np.frombuffer(value, dtype=np.float32)))
                    except ValueError:
                        continue
        if signature != _signature(self.center):
            return
        with self.lock:
            if epoch == self.epoch and self.signature in ("", signature):
                self.signature = signature
                self.cache.update(ready)
                for mid in ready:
                    if self.pending.get(mid) == ready[mid][0]:
                        self.pending.pop(mid)

    def step(self):
        """Bounded reads and short writes. No DB, snapshot or query lock during I/O."""
        if not self.pending or time.time() < self.retry or not self.center.vector_lock.acquire(False):
            return
        epoch = self.epoch
        try:
            self._batch()
        except Exception as exc:  # noqa: BLE001 - isolate third-party embedding failures
            with self.lock:
                if epoch != self.epoch:
                    return
                self.error = _error(exc)
                self.failures += 1
                self.retry = int(time.time()) + (10, 30, 120, 600)[min(self.failures, 4)-1]
        finally:
            self.center.vector_lock.release()

    def _batch(self):
        import numpy as np

        from .center import digest

        with self.lock:
            signature = self.signature
            epoch = self.epoch
            batch_size = self.batch_size
            batch = dict(islice(self.pending.items(), 256))
        if not signature or signature != _signature(self.center):
            if epoch == self.epoch:
                self.reset()
            return
        with self.center.state.snapshots.lease() as snap:
            # A queued request cannot authorize changed text, a moved scope,
            # a retired fact or a later topic revision.
            docs = {mid: doc for mid, doc in batch.items() if snap.documents.get(mid) == doc}
            now = datetime.now(UTC)
            for mid, start, end in snap.conn.execute(
                    "SELECT memory_id,valid_from,valid_until FROM memory_nodes "
                    "WHERE memory_id IN (SELECT value FROM json_each(?))", (json.dumps(list(docs)),)):
                if validity({"valid_from": start, "valid_until": end}, now) in ("past", "future"):
                    docs.pop(mid, None)
        with self.lock:
            if epoch != self.epoch:
                return
            for mid in batch.keys() - docs.keys():
                if self.pending.get(mid) == batch[mid]:
                    self.pending.pop(mid)
        if not docs:
            return
        provider = self.center.provider()
        version = provider.digest()
        ready, missing = {}, {}
        with self.center.db() as db:
            rows = {r["id"]: r for r in db.execute(
                "SELECT * FROM vectors WHERE id IN (SELECT value FROM json_each(?))", (json.dumps(list(docs)),))}
        for mid, (_, text) in docs.items():
            stamp = digest(version, text)
            if mid in rows and rows[mid]["stamp"] == stamp:
                try:
                    ready[mid] = _unit(np.frombuffer(rows[mid]["vector"], dtype=np.float32))
                    continue
                except ValueError:
                    pass
            if len(missing) < batch_size:
                missing[mid] = stamp
        self._publish(epoch, docs, ready)
        if missing:
            if signature != _signature(self.center) or epoch != self.epoch:
                return
            try:
                values = provider.embed_documents([docs[mid][1] for mid in missing])
            except ValueError as exc:
                # Providers have different per-request limits. Isolate a
                # rejected document so later, valid ones can still be indexed.
                if re.fullmatch(r"向量 API 请求失败（HTTP (400|413|422)）", str(exc)):
                    with self.lock:
                        if epoch == self.epoch:
                            self.batch_size = max(1, len(missing) // 2)
                            for mid in missing:
                                if mid in self.pending:
                                    self.pending.move_to_end(mid)
                raise
            made = {mid: _unit(v) for mid, v in zip(missing, values, strict=True)}
            if len({v.size for v in made.values()}) > 1:
                raise ValueError("mixed vector dimensions")
            if signature != _signature(self.center) or epoch != self.epoch or self.center.state.snapshots.closed:
                return
            with self.center.lock, self.center.db() as db:
                if epoch != self.epoch:
                    return
                db.executemany("INSERT OR REPLACE INTO vectors VALUES(?,?,?)",
                               [(mid, missing[mid], vec.tobytes()) for mid, vec in made.items()])
            self._publish(epoch, docs, made)
        with self.lock:
            if epoch == self.epoch:
                self.error = ""
                self.retry = self.failures = 0

    def _publish(self, epoch, docs, made):
        with self.lock:
            if epoch != self.epoch:
                return
            for mid, vector in made.items():
                if self.pending.get(mid) == docs[mid]:
                    self.cache[mid] = (self.pending.pop(mid), vector)

    def _query(self, query, signature, epoch):
        # Bound even slow DNS or a local model busy with a document batch.
        if not self.slots.acquire(False):
            return None
        done, result = threading.Event(), []

        def request():
            try:
                provider = self.center.provider()
                if signature != _signature(self.center) or epoch != self.epoch:
                    raise ValueError("Changed embedding settings")
                provider.request_timeout = QUERY_TIMEOUT
                result.append(_unit(provider.embed_query(query)))
            except Exception as exc:  # noqa: BLE001 - propagate provider errors to the waiting request
                result.append(exc)
            finally:
                self.slots.release()
                done.set()

        threading.Thread(target=request, daemon=True, name="engram-query").start()
        if not done.wait(QUERY_TIMEOUT):
            raise TimeoutError
        if isinstance(result[0], Exception):
            raise result[0]
        return result[0]

    def lookup(self, snap, query, limit, allowed, cards, scores, diagnostics):
        info = {"mode": "keyword", "ready": 0, "total": 0, "reason": ""}
        epoch = self.epoch
        try:
            signature = _signature(self.center)
            if not signature:
                info["reason"] = "语义检索已关闭"
                return []
            if signature != self.signature:
                self.reset(signature)
            ids = allowed | {"topic:" + k for k in cards}
            available = {}
            with self.lock:
                if self.signature != signature:
                    info["reason"] = "向量设置已更新"
                    return []
                epoch = self.epoch
                self._prune(snap)
                for mid in ids:
                    doc = snap.documents.get(mid)
                    if not doc:
                        continue
                    info["total"] += 1
                    if mid in self.cache and self.cache[mid][0] == doc:
                        available[mid] = self.cache[mid][1]
                    else:
                        self.pending[mid] = doc
                error = self.error
                if self.pending:
                    self.signal.set()
            info["ready"] = len(available)
            if not available:
                info["reason"] = (error or "后台正在建立索引") if info["total"] else "范围内无可索引内容"
                return []
            q = self._query(query, signature, epoch)
            if self.epoch != epoch or signature != _signature(self.center):
                info["reason"] = "向量设置已更新"
                return []
            if q is None:
                info["reason"] = "并发查询繁忙"
                return []
            hits = [(float(v @ q), mid) for mid, v in available.items() if v.shape == q.shape]
            if len(hits) != len(available):
                raise ValueError("vector dimension mismatch")
            if scores is not None:
                scores.update((k.removeprefix("topic:"), v) for v, k in hits if k.startswith("topic:"))
            info["mode"] = "hybrid"
            if info["ready"] < info["total"]:
                info["reason"] = error or "后台正在补齐索引"
            return sorted(((v, k) for v, k in hits if k in allowed and v >= .4), reverse=True)[:limit]
        except Exception as exc:  # noqa: BLE001 - only a safe status crosses the provider boundary
            info["reason"] = _error(exc)
            return []
        finally:
            if diagnostics is not None:
                diagnostics["semantic"] = info
                with self.lock:
                    if self.epoch == epoch:
                        self.last = info
