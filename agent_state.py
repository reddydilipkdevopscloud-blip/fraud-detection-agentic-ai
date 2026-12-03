"""LangGraph state definition for the fraud intelligence agent."""

from typing import Annotated, TypedDict

from langchain_core.messages import BaseMessage
from langgraph.graph.message import add_messages


class FraudAgentState(TypedDict):
    """Agent state shared across the retrieve / assistant / tools nodes."""

    messages: Annotated[list[BaseMessage], add_messages]
    question: str
    documents: list
    sources: list
    answer: str
