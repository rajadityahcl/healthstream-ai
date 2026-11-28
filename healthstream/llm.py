"""
Provider-agnostic LLM client.

- If OLLAMA_MODEL is set -> local model via Ollama (default http://localhost:11434). Nothing leaves your machine.
- If ANTHROPIC_API_KEY is set -> Claude via Anthropic API
- If AZURE_OPENAI_ENDPOINT + AZURE_OPENAI_API_KEY are set -> Azure OpenAI (common in Azure shops)
- Otherwise -> returns None so every AI step falls back to a deterministic path.
  (Pipelines must NEVER hard-fail because an LLM is down. That is a key design principle.)

HIPAA note: only send de-identified text to an external model, and only under a BAA.
In Snowflake, prefer Cortex (data never leaves the account). In Databricks, prefer
Model Serving / Foundation Model APIs inside the workspace.
"""
import json
import os

# Circuit breaker shared by every LLMClient in the process: after N consecutive failures the LLM is
# switched off for the rest of the run, so a sick model server can't stall the pipeline.
_BREAKER = {"failures": 0, "open": False}
MAX_FAILURES = int(os.environ.get("LLM_MAX_FAILURES", "3"))


class LLMClient:
    def __init__(self, model: str | None = None):
        self.provider = None
        if os.environ.get("OLLAMA_MODEL"):
            self.provider = "ollama"
            self.model = model or os.environ["OLLAMA_MODEL"]
            self.host = os.environ.get("OLLAMA_HOST", "http://localhost:11434").rstrip("/")
            if not self.host.startswith("http"):
                self.host = "http://" + self.host
        elif os.environ.get("ANTHROPIC_API_KEY"):
            self.provider = "anthropic"
            self.model = model or os.environ.get("ANTHROPIC_MODEL", "claude-sonnet-5-5")
        elif os.environ.get("AZURE_OPENAI_ENDPOINT") and os.environ.get("AZURE_OPENAI_API_KEY"):
            self.provider = "azure_openai"
            self.model = model or os.environ.get("AZURE_OPENAI_DEPLOYMENT", "gpt-4o")

    @property
    def available(self) -> bool:
        return self.provider is not None and not _BREAKER["open"]

    def complete(self, prompt: str, system: str = "You are a precise healthcare data engineering assistant.",
                 max_tokens: int = 800, json_mode: bool = False) -> str | None:
        if not self.available:
            return None
        try:
            if self.provider == "ollama":
                import urllib.request
                body = {"model": self.model, "stream": False, "keep_alive": "10m",
                        "options": {"temperature": 0, "num_predict": max_tokens,
                                    "num_ctx": int(os.environ.get("OLLAMA_NUM_CTX", "2048"))},
                        "messages": [{"role": "system", "content": system}, {"role": "user", "content": prompt}]}
                if json_mode:
                    body["format"] = "json"
                req = urllib.request.Request(f"{self.host}/api/chat", data=json.dumps(body).encode(),
                                             headers={"Content-Type": "application/json"})
                with urllib.request.urlopen(req, timeout=int(os.environ.get("OLLAMA_TIMEOUT", "180"))) as r:
                    out = json.loads(r.read())["message"]["content"]
                _BREAKER["failures"] = 0
                return out
            if self.provider == "anthropic":
                import anthropic
                msg = anthropic.Anthropic().messages.create(
                    model=self.model, max_tokens=max_tokens, system=system,
                    messages=[{"role": "user", "content": prompt}])
                return msg.content[0].text
            if self.provider == "azure_openai":
                from openai import AzureOpenAI
                c = AzureOpenAI(api_version="2024-06-01")
                r = c.chat.completions.create(model=self.model, max_tokens=max_tokens,
                                              messages=[{"role": "system", "content": system},
                                                        {"role": "user", "content": prompt}])
                return r.choices[0].message.content
        except Exception as e:  # never break the pipeline because of the LLM
            detail = ""
            if hasattr(e, "read"):  # HTTPError: show the server's reason (e.g. out of memory, model not found)
                try:
                    detail = " | server says: " + e.read().decode()[:300]
                except Exception:
                    pass
            _BREAKER["failures"] += 1
            print(f"[llm] call failed ({_BREAKER['failures']}/{MAX_FAILURES}), using fallback: {e}{detail}")
            if _BREAKER["failures"] >= MAX_FAILURES:
                _BREAKER["open"] = True
                print("[llm] circuit breaker OPEN -> LLM disabled for the rest of this run, deterministic fallbacks only")
        return None

    def complete_json(self, prompt: str, **kw) -> dict | None:
        out = self.complete(prompt + "\n\nReturn ONLY valid JSON, no prose.", json_mode=True, **kw)
        if not out:
            return None
        try:
            start, end = out.find("{"), out.rfind("}")
            return json.loads(out[start:end + 1])
        except Exception:
            return None
