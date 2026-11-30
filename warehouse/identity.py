from __future__ import annotations
import pandas as pd

PRIORITY = {"user_id": 0, "customer_id": 1, "email": 2, "anonymous_id": 3}


def resolve(edges: list[tuple[str, str, str, str]]) -> pd.DataFrame:
    """Union-find over (type_a, id_a, type_b, id_b) edges -> alias_id -> customer_id."""
    parent: dict[str, str] = {}
    kinds: dict[str, str] = {}

    def find(x: str) -> str:
        parent.setdefault(x, x)
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x

    def union(a: str, b: str) -> None:
        ra, rb = find(a), find(b)
        if ra != rb:
            parent[max(ra, rb)] = min(ra, rb)

    for ta, ia, tb, ib in edges:
        if not ia or not ib:
            continue
        kinds.setdefault(ia, ta)
        kinds.setdefault(ib, tb)
        union(ia, ib)

    clusters: dict[str, list[str]] = {}
    for node in kinds:
        clusters.setdefault(find(node), []).append(node)

    rows = []
    for members in clusters.values():
        canonical = sorted(members, key=lambda m: (PRIORITY.get(kinds[m], 9), m))[0]
        for m in members:
            rows.append({
                "alias_type": kinds[m], "alias_id": m,
                "customer_id": canonical, "identity_cluster_size": len(members),
            })
    return pd.DataFrame(rows, columns=["alias_type", "alias_id", "customer_id", "identity_cluster_size"])
