"""Llama 3.3 70B initialization for the fraud intelligence agent.

Wraps the existing databricks-meta-llama-3-3-70b-instruct endpoint
in a lazily created singleton ChatDatabricks instance.
"""

from databricks_langchain import ChatDatabricks

from config import LLM_ENDPOINT, LLM_TEMPERATURE, LLM_MAX_TOKENS

_llm = None


def get_llm() -> ChatDatabricks:
    """Return the shared ChatDatabricks Llama instance, creating it once."""
    global _llm
    if _llm is None:
        _llm = ChatDatabricks(
            endpoint=LLM_ENDPOINT,
            temperature=LLM_TEMPERATURE,
            max_tokens=LLM_MAX_TOKENS,
        )
    return _llm
