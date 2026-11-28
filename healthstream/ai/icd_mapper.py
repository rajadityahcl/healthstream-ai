"""
AI Use Case #3 — Map messy clinician diagnosis text -> standard ICD-10 codes (feeds existing dim_diagnosis).

Tiered "confidence cascade" (cheap -> expensive, with a human in the loop):
  Tier 1  Similarity search (kNN) against HISTORICAL text->code pairs already in the EDW
          (existing claims already carry icd10_code -> free labelled training data!)
          + the official ICD-10 descriptions from dim_diagnosis.
          Locally: TF-IDF char n-grams. In prod: embeddings (Databricks Vector Search /
          Snowflake Cortex EMBED_TEXT + VECTOR_COSINE_SIMILARITY).
  Tier 2  LLM re-ranks the top-k candidates for low-confidence rows (RAG: candidates in prompt,
          so the model can only choose a valid code -> no hallucinated codes).
  Tier 3  Still low confidence -> write to ai_icd_review_queue for a coder (HITL). Their answers
          are appended to the knowledge base => the mapper improves every run.
"""
import os

import numpy as np
import pandas as pd
from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.metrics.pairwise import cosine_similarity

from healthstream.llm import LLMClient


class ICDMapper:
    def __init__(self, auto_accept: float = 0.60, review_below: float = 0.40, k: int = 5):
        self.auto_accept, self.review_below, self.k = auto_accept, review_below, k
        self.llm_budget = int(os.environ.get("ICD_LLM_MAX_CALLS", "40"))  # cost/latency cap per run
        self.vec = TfidfVectorizer(analyzer="char_wb", ngram_range=(2, 4), lowercase=True)
        self.llm = LLMClient()

    def fit(self, history: pd.DataFrame, reference: pd.DataFrame):
        """history: diagnosis_text, icd10_code   reference: icd10_code, icd10_description"""
        kb = pd.concat([
            history[["diagnosis_text", "icd10_code"]].rename(columns={"diagnosis_text": "text"}),
            reference.rename(columns={"icd10_description": "text"})[["text", "icd10_code"]],
        ]).dropna().drop_duplicates()
        self.kb = kb.reset_index(drop=True)
        self.ref = dict(zip(reference.icd10_code, reference.icd10_description))
        self.kb_matrix = self.vec.fit_transform(self.kb.text.str.lower())
        return self

    def _llm_pick(self, text: str, candidates: list[str]) -> str | None:
        if not self.llm.available:
            return None
        opts = "\n".join(f"- {c}: {self.ref.get(c, '')}" for c in candidates)
        r = self.llm.complete_json(
            f"Clinician diagnosis text: '{text}'.\nChoose the single best ICD-10 code ONLY from:\n{opts}\n"
            'JSON: {"icd10_code": "...", "confidence": 0-1}')
        if r and r.get("icd10_code") in candidates:
            return r["icd10_code"]
        return None

    def predict(self, texts: pd.Series) -> pd.DataFrame:
        uniq = texts.fillna("").str.lower().unique()
        sims = cosine_similarity(self.vec.transform(uniq), self.kb_matrix)
        rows = []
        for t, s in zip(uniq, sims):
            top = np.argsort(-s)[: self.k]
            # vote: aggregate similarity per code over the top-k neighbours
            scores: dict[str, float] = {}
            for i in top:
                scores[self.kb.icd10_code[i]] = scores.get(self.kb.icd10_code[i], 0) + s[i]
            best = max(scores, key=scores.get)
            conf = float(s[top[0]])
            method = "knn_similarity"
            if conf < self.auto_accept and self.llm_budget > 0:
                self.llm_budget -= 1
                pick = self._llm_pick(t, list(scores))
                if pick:
                    best, method, conf = pick, "llm_rerank", max(conf, self.auto_accept)
            status = "AUTO_ACCEPTED" if conf >= self.auto_accept else (
                "NEEDS_REVIEW" if conf < self.review_below else "ACCEPTED_LOW_CONF")
            rows.append({"diagnosis_text_norm": t, "predicted_icd10": best, "mapping_confidence": round(conf, 3),
                         "mapping_method": method, "mapping_status": status})
        return pd.DataFrame(rows)
