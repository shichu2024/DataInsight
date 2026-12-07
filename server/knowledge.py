"""Tiny BM25 knowledge retriever over the markdown knowledge base."""
from __future__ import annotations

import math
import re
from collections import Counter
from dataclasses import dataclass
from pathlib import Path

from config import KNOWLEDGE_DIR


def tokenize(text: str) -> list[str]:
    text = text.lower()
    latin = re.findall(r"[a-z0-9_]{2,}", text)
    chinese = re.findall(r"[\u4e00-\u9fff]{2,}", text)
    grams: list[str] = []
    for chunk in chinese:
        grams.extend(chunk[i : i + 2] for i in range(max(1, len(chunk) - 1)))
        if len(chunk) <= 4:
            grams.append(chunk)
    return latin + grams


def parse_frontmatter(raw: str) -> tuple[dict, str]:
    meta: dict = {}
    body = raw
    match = re.match(r"^---\n(.*?)\n---\n", raw, re.S)
    if match:
        body = raw[match.end() :]
        for line in match.group(1).splitlines():
            if ":" not in line:
                continue
            key, value = line.split(":", 1)
            value = value.strip()
            if value.startswith("[") and value.endswith("]"):
                meta[key.strip()] = [v.strip() for v in value[1:-1].split(",") if v.strip()]
            else:
                meta[key.strip()] = value
    return meta, body


@dataclass
class KnowledgeDoc:
    doc_id: str
    title: str
    category: str
    tags: list[str]
    body: str
    path: str
    tf: Counter
    length: int


class KnowledgeBase:
    def __init__(self, root: Path):
        self.docs: list[KnowledgeDoc] = []
        self.df: Counter = Counter()
        for path in sorted(root.glob("*.md")):
            raw = path.read_text(encoding="utf-8")
            meta, body = parse_frontmatter(raw)
            tokens = tokenize(meta.get("title", "") * 3 + " " + " ".join(meta.get("tags", [])) * 2 + " " + body)
            doc = KnowledgeDoc(
                doc_id=f"KB-{len(self.docs) + 1:02d}",
                title=str(meta.get("title", path.stem)),
                category=str(meta.get("category", "general")),
                tags=list(meta.get("tags", [])),
                body=body,
                path=str(path.relative_to(root.parent)),
                tf=Counter(tokens),
                length=max(1, len(tokens)),
            )
            self.docs.append(doc)
            for term in set(tokens):
                self.df[term] += 1
        self.avg_len = sum(d.length for d in self.docs) / max(1, len(self.docs))
        self.n = max(1, len(self.docs))

    def search(self, query: str, limit: int = 3) -> list[dict]:
        q_tokens = [t for t in tokenize(query) if t not in {"的", "了", "是", "在", "和", "与", "有", "年", "月"}]
        if not q_tokens:
            q_tokens = ["指标"]
        scores: list[tuple[float, KnowledgeDoc]] = []
        for doc in self.docs:
            score = 0.0
            for term in set(q_tokens):
                tf = doc.tf.get(term, 0)
                if not tf:
                    continue
                idf = math.log(1 + (self.n - self.df[term] + 0.5) / (self.df[term] + 0.5))
                denom = tf + 1.5 * (1 - 0.75 + 0.75 * doc.length / self.avg_len)
                score += idf * tf * 2.5 / denom
            if score:
                scores.append((score, doc))
        scores.sort(key=lambda item: -item[0])
        top = scores[:limit]
        if not top:
            top = [(0.12, self.docs[0])] if self.docs else []
        best = top[0][0] if top else 1.0
        results = []
        for raw_score, doc in top:
            results.append(
                {
                    "id": doc.doc_id,
                    "title": doc.title,
                    "category": doc.category,
                    "path": doc.path,
                    "score": round(raw_score / best, 3),
                    "snippet": self._snippet(doc.body, q_tokens),
                    "tags": doc.tags[:4],
                }
            )
        return results

    @staticmethod
    def _snippet(body: str, tokens: list[str], width: int = 180) -> str:
        clean = re.sub(r"\|.*?\|", "", body)
        clean = re.sub(r"[#>*`\-]", " ", clean)
        clean = re.sub(r"\s+", " ", clean).strip()
        pos = -1
        for token in tokens:
            pos = clean.find(token)
            if pos >= 0:
                break
        if pos < 0:
            return clean[:width] + ("…" if len(clean) > width else "")
        start = max(0, pos - 55)
        end = min(len(clean), start + width)
        return ("…" if start else "") + clean[start:end] + ("…" if end < len(clean) else "")

    def stats(self) -> dict:
        categories = Counter(d.category for d in self.docs)
        return {
            "documents": len(self.docs),
            "categories": dict(categories),
            "terms": len(self.df),
        }


KB = KnowledgeBase(KNOWLEDGE_DIR)
