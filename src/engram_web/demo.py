"""Synthetic demo ledger for server-web animations.

Builds a believable slice of project memory — decisions, rules, receipts,
supersede chains, contradictions — so the graph, retrieval waves, entrance
choreography, and drill-down all have real material to play with.

The builder only uses the engine's public surface (append_events + replay),
so everything it writes is valid, hashed, and replay-clean by construction.
"""
from __future__ import annotations

import argparse
from datetime import UTC, datetime, timedelta
from pathlib import Path

from engram.ledger import append_events
from engram.replay import replay

HUB = "hub"
ENG = "projects/engram-lattice"
WEB = "projects/server-web"


def _iso(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


class _Ev:
    def __init__(self) -> None:
        self.seq = 0
        self.last: str | None = None

    def next(self, kind: str, days_ago: float, actor: str,
             payload: dict) -> dict:
        self.seq += 1
        eid = f"demo-{self.seq:04d}"
        ev = {
            "id": eid,
            "parents": [self.last] if self.last else [],
            "kind": kind,
            "ts": _iso(datetime.now(UTC) - timedelta(days=days_ago)),
            "actor": actor,
            "payload": payload,
        }
        self.last = eid
        return ev


def build_events() -> list[dict]:
    ev = _Ev()
    out: list[dict] = []

    def up(mid, mtype, text, *, scope=ENG, level="normal", days=60.0,
           conf=0.8, imp=0.6, aff=0.0, vol="medium", evidence=(),
           semantic_key=None):
        p = {"memory_id": mid, "type": mtype, "text": text, "scope": scope,
             "level": level, "confidence": conf, "importance": imp,
             "affect": aff, "volatility": vol,
             "recorded_at": _iso(datetime.now(UTC) - timedelta(days=days))}
        if evidence:
            p["evidence_ids"] = list(evidence)
        if semantic_key:
            p["semantic_key"] = semantic_key
        out.append(ev.next("memory_upsert", days, "agent", p))

    def edge(src, dst, rel, *, w=0.6, days=55.0):
        out.append(ev.next("edge_upsert", days, "agent",
                           {"src": src, "dst": dst, "relation": rel,
                            "weight": w}))

    def receipt(kind, mid, *, days, actor="agent", delta=1):
        p = {"memory_id": mid}
        if kind in ("recall_receipt", "usage_receipt"):
            p["delta"] = delta
        out.append(ev.next(kind, days, actor, p))

    # ---- evidence ------------------------------------------------------
    evidences = [
        ("ev-ledger", "commit", "git:831e31b ledger replay baseline"),
        ("ev-schema", "doc", "docs/architecture/memory-model.md"),
        ("ev-adr0002", "doc", "docs/decisions/0002-sqlite-canonical-state.md"),
        ("ev-adr0007", "doc", "docs/decisions/0007-derived-artifacts-out-of-canonical-store.md"),
        ("ev-adr0016", "doc", "docs/decisions/0016-empirical-half-life.md"),
        ("ev-score", "code", "src/engram/scoring.py gate/value factors"),
        ("ev-trigram", "code", "schema.sql trigram tokenizer"),
        ("ev-obsidian", "reference", "Obsidian graph view screenshots"),
        ("ev-sigma", "reference", "MemoryPanel sigma.js graph stack survey"),
        ("ev-gsap", "reference", "OpenViking web-studio GSAP animation survey"),
    ]
    for eid, kind, locator in evidences:
        out.append(ev.next("evidence_upsert", 70.0, "agent",
                           {"evidence_id": eid, "kind": kind,
                            "locator": locator, "note": "demo fixture"}))

    # ---- core decisions (hub scope, long-lived) ------------------------
    up("m-ledger-truth", "decision",
       "JSONL 账本是唯一真相;SQLite 与 Memory.md 都是可重建投影",
       scope=HUB, level="core", days=68, conf=0.95, imp=0.95,
       vol="none", evidence=("ev-ledger", "ev-adr0002"))
    up("m-derived-out", "decision",
       "派生工件(相似边/检索波次/排名)永不入正典库,只做指纹键缓存",
       scope=HUB, level="core", days=67, conf=0.9, imp=0.85,
       vol="none", evidence=("ev-adr0007",))
    up("m-replay-pure", "decision",
       "replay 是事件集合的纯函数:拓扑序打破平局,重复事件并集合并",
       scope=HUB, level="core", days=66, conf=0.9, imp=0.8,
       vol="none", evidence=("ev-ledger",))
    up("m-halflife", "decision",
       "半衰期走生存界回执节奏(ADR 0016):只有已验证回执的间隔算证据",
       scope=HUB, level="core", days=40, conf=0.85, imp=0.8,
       evidence=("ev-adr0016", "ev-score"))
    up("m-scope-split", "decision",
       "作用域分区渲染:hub 核心段 + 每项目一文件(ADR 0008)",
       scope=HUB, level="normal", days=50, conf=0.8, imp=0.6)

    # ---- rules / preferences -------------------------------------------
    up("m-rule-append-only", "rule",
       "账本只追加:任何修正都是新事件,绝不改写旧行",
       scope=HUB, level="locked", days=68, conf=1.0, imp=0.9,
       vol="none", semantic_key="ledger.append-only")
    up("m-rule-no-secret", "rule",
       "私有记忆只进私有 hub 仓库,绝不推公共远端",
       scope=HUB, level="locked", days=68, conf=1.0, imp=0.95,
       vol="none", semantic_key="privacy.private-only")
    up("m-rule-isolation", "rule",
       "引擎零依赖且永不 import 服务层;反向引用由 CI 扫描禁止",
       scope=ENG, level="core", days=64, conf=0.95, imp=0.85,
       semantic_key="engine.purity")
    up("m-pref-cli-parity", "preference",
       "server 关闭时 CLI 必须全量可用:二者是对等客户端",
       scope=WEB, days=45, conf=0.9, imp=0.8,
       semantic_key="server.cli-parity")
    up("m-pref-mono", "preference",
       "图谱常态灰阶单色,颜色只留给激活轨迹与事件编排",
       scope=WEB, days=44, conf=0.85, imp=0.6,
       semantic_key="graph.monochrome-rest", evidence=("ev-obsidian",))

    # ---- facts / experience / procedure ---------------------------------
    up("m-fact-trigram", "fact",
       "trigram 分词器让 FTS 支持 CJK 与子串召回,短语查询需 >=3 字符",
       scope=ENG, days=60, conf=0.9, imp=0.7, evidence=("ev-trigram",))
    up("m-fact-fingerprint", "fact",
       "账本指纹 = 事件 id:hash 的有序聚合;URL 携带指纹即可复现查询",
       scope=ENG, days=58, conf=0.85, imp=0.7)
    up("m-fact-score", "fact",
       "打分 = 门控乘积(状态/置信/证据/权威/鲜度/采纳) × 价值 V(q/i/a/u)",
       scope=ENG, days=52, conf=0.9, imp=0.75, evidence=("ev-score",))
    up("m-exp-supersede", "experience",
       "supersede 后语义键随即释放,继任者可直接落位;前身灰化为 ghost",
       scope=ENG, days=36, conf=0.85, imp=0.65, aff=0.2)
    up("m-exp-receipt", "experience",
       "回执节奏决定半衰期:burst 同日折叠,只算跨日的生存间隔",
       scope=ENG, days=30, conf=0.8, imp=0.7, aff=0.1,
       evidence=("ev-adr0016",))
    up("m-proc-verify", "procedure",
       "发布流程:append → verify OK → checkpoint → render → git push",
       scope=ENG, days=48, conf=0.9, imp=0.8, vol="slow",
       semantic_key="ops.publish-flow")
    up("m-proc-drill", "procedure",
       "钻取排障:先查 memory_fts,再查 memory_events 生命线,最后 grep 账本行",
       scope=ENG, days=25, conf=0.85, imp=0.7,
       semantic_key="ops.drill-flow")
    up("m-task-demo", "task",
       "server-web demo:图谱动画 + BFS/DFS 检索 + 抽丝剥茧钻取",
       scope=WEB, days=12, conf=0.9, imp=0.85, aff=0.3, vol="fast")
    up("m-task-drill", "task",
       "drill 端点:节点 → SQLite 投影行 → JSONL 原文行 三层剥离",
       scope=WEB, days=10, conf=0.85, imp=0.8, vol="fast")
    up("m-fact-stack", "fact",
       "前端定版:Vite+React+TS 壳,zustand 状态,自绘 SVG+d3-force 物理层",
       scope=WEB, days=9, conf=0.95, imp=0.8,
       evidence=("ev-sigma", "ev-gsap"))
    up("m-exp-animal", "experience",
       "sigma.js 渲染模型难做定制编排,自绘 SVG 对百级节点足够",
       scope=WEB, days=8, conf=0.8, imp=0.6, aff=0.1,
       evidence=("ev-sigma",))
    up("m-fact-sse", "fact",
       "实时链路:watcher stat-poll 账本目录 0.5s,SSE appended 携带事件明细",
       scope=WEB, days=7, conf=0.9, imp=0.75)
    up("m-ref-obsidian", "fact",
       "Obsidian 图谱观感基准:度数定大小,hub 显标签,hover 才全亮",
       scope=WEB, days=6, conf=0.9, imp=0.5, evidence=("ev-obsidian",))

    # ---- superseded lineage (history chains) -----------------------------
    up("m-plan-graphviz", "decision",
       "[已废弃] 图谱动画计划:算法留在客户端外推",
       scope=WEB, days=20, conf=0.6, imp=0.5)
    up("m-plan-serverweb", "decision",
       "server-web 全新实现:检索扩散上移服务端做成确定性纯函数",
       scope=WEB, level="core", days=5, conf=0.9, imp=0.9,
       evidence=("ev-adr0007",))
    up("m-plan-old-stack", "decision",
       "[已废弃] 前端沿用零构建 vanilla JS",
       scope=WEB, days=18, conf=0.5, imp=0.4)
    out.append(ev.next("supersede", 5.0, "user",
                       {"target": "m-plan-graphviz",
                        "reason": "算法必须可测,客户端外推作废"}))
    out.append(ev.next("supersede", 4.5, "user",
                       {"target": "m-plan-old-stack",
                        "reason": "改用 React 壳 + 自绘引擎"}))
    up("m-ghost-conv", "decision",
       "[已过期] v2 会话记忆以 Markdown DAG 为中心",
       scope=HUB, days=75, conf=0.5, imp=0.4)
    out.append(ev.next("status_change", 30.0, "user",
                       {"memory_id": "m-ghost-conv", "from": "active",
                        "to": "expired"}))

    # ---- edges -----------------------------------------------------------
    # semantic support
    edge("m-derived-out", "m-ledger-truth", "supports", w=0.8, days=66)
    edge("m-replay-pure", "m-ledger-truth", "supports", w=0.7, days=65)
    edge("m-halflife", "m-fact-score", "supports", w=0.7, days=39)
    edge("m-exp-receipt", "m-halflife", "supports", w=0.8, days=29)
    edge("m-fact-trigram", "m-proc-verify", "supports", w=0.5, days=47)
    edge("m-fact-fingerprint", "m-replay-pure", "supports", w=0.6, days=57)
    edge("m-exp-supersede", "m-replay-pure", "supports", w=0.5, days=35)
    edge("m-fact-sse", "m-task-demo", "supports", w=0.7, days=6)
    edge("m-fact-stack", "m-task-demo", "supports", w=0.8, days=8)
    edge("m-exp-animal", "m-fact-stack", "supports", w=0.6, days=7)
    edge("m-ref-obsidian", "m-pref-mono", "supports", w=0.9, days=5)
    # topic clustering (related_to)
    edge("m-fact-score", "m-halflife", "related_to", w=0.7, days=38)
    edge("m-fact-trigram", "m-fact-fingerprint", "related_to", w=0.5, days=56)
    edge("m-proc-verify", "m-rule-append-only", "related_to", w=0.6, days=46)
    edge("m-proc-drill", "m-proc-verify", "related_to", w=0.6, days=24)
    edge("m-task-drill", "m-proc-drill", "related_to", w=0.8, days=9)
    edge("m-task-demo", "m-task-drill", "related_to", w=0.9, days=9)
    edge("m-pref-cli-parity", "m-task-demo", "related_to", w=0.6, days=11)
    edge("m-pref-mono", "m-ref-obsidian", "related_to", w=0.8, days=5)
    edge("m-fact-sse", "m-pref-cli-parity", "related_to", w=0.5, days=6)
    edge("m-scope-split", "m-derived-out", "related_to", w=0.4, days=49)
    edge("m-rule-isolation", "m-derived-out", "related_to", w=0.6, days=63)
    edge("m-rule-isolation", "m-rule-append-only", "related_to", w=0.5, days=63)
    edge("m-rule-no-secret", "m-ledger-truth", "related_to", w=0.5, days=67)
    edge("m-fact-stack", "m-exp-animal", "related_to", w=0.7, days=7)
    # part_of structure
    edge("m-task-drill", "m-task-demo", "part_of", w=0.9, days=9)
    edge("m-fact-sse", "m-task-demo", "part_of", w=0.8, days=6)
    edge("m-halflife", "m-fact-score", "derived_from", w=0.5, days=39)
    edge("m-plan-serverweb", "m-plan-graphviz", "derived_from", w=0.6, days=4)
    # one contradiction (spice for the graph)
    edge("m-plan-serverweb", "m-plan-old-stack", "contradicts", w=0.7, days=4)
    edge("m-exp-animal", "m-plan-old-stack", "contradicts", w=0.6, days=7)

    # ---- receipts (rhythm -> half-life spread) ---------------------------
    rhythm = {
        "m-ledger-truth": (60, 45, 30, 20, 12, 5, 1),
        "m-rule-append-only": (66, 55, 44, 33, 22, 11, 3),
        "m-fact-score": (50, 42, 35, 28, 21, 14, 7, 2),
        "m-halflife": (38, 31, 24, 17, 10, 4),
        "m-task-demo": (11, 8, 6, 4, 2, 0.5),
        "m-task-drill": (9, 6, 3, 1),
        "m-fact-stack": (8, 5, 2),
        "m-proc-verify": (47, 38, 29, 19, 9),
        "m-proc-drill": (24, 18, 12, 6, 2),
        "m-fact-trigram": (59, 49, 39, 27, 15),
        "m-pref-mono": (43, 33, 23, 13, 3),
        "m-ref-obsidian": (5, 3, 1),
        "m-plan-serverweb": (4, 2, 0.5),
        "m-exp-receipt": (29, 22, 15, 8),
        "m-fact-fingerprint": (57, 47, 37),
        "m-exp-supersede": (35, 26, 17),
        "m-fact-sse": (6, 4, 2, 0.5),
        "m-exp-animal": (7, 5, 2),
        "m-rule-isolation": (63, 52, 41, 30, 19, 8),
        "m-derived-out": (66, 54, 42, 30, 18, 6),
        "m-replay-pure": (65, 53, 41, 29, 17),
        "m-scope-split": (49, 39, 29),
        "m-rule-no-secret": (67, 56, 45, 34, 23, 12),
        "m-pref-cli-parity": (44, 34, 24, 14, 4),
    }
    adoption = {"m-ledger-truth", "m-rule-append-only", "m-fact-score",
                "m-plan-serverweb", "m-task-demo", "m-proc-verify"}
    for mid, days_list in rhythm.items():
        for i, d in enumerate(days_list):
            kind = "recall_receipt"
            if i % 3 == 1:
                kind = "usage_receipt"
            receipt(kind, mid, days=d,
                    actor="agent" if i % 2 == 0 else "skill")
    for mid in sorted(adoption):
        receipt("adoption_receipt", mid, days=2.0, actor="user")

    return out


def build(ledger_dir: Path) -> dict:
    events = build_events()
    append_events(Path(ledger_dir), events)
    conn, meta = replay(Path(ledger_dir))
    nodes = conn.execute("SELECT count(*) FROM memory_nodes").fetchone()[0]
    edges = conn.execute("SELECT count(*) FROM memory_edges").fetchone()[0]
    conn.close()
    return {"events": len(events), "nodes": nodes, "edges": edges,
            "fingerprint": meta["ledger_fingerprint"]}


def main(argv: list[str] | None = None) -> None:
    ap = argparse.ArgumentParser(
        description="generate the synthetic demo ledger for server-web")
    ap.add_argument("ledger_dir", nargs="?", default=".demo-ledger")
    ap.add_argument("--force", action="store_true",
                    help="wipe an existing demo ledger first")
    args = ap.parse_args(argv)
    target = Path(args.ledger_dir)
    if args.force and target.exists():
        for f in target.glob("*.jsonl"):
            f.unlink()
    info = build(target)
    print(f"demo ledger ready at {target}: {info}")


if __name__ == "__main__":
    main()
