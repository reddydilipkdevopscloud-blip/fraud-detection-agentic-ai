"""Assistant node, tool routing, graph compilation and agent invocation.

Assembles the end-to-end fraud intelligence graph:
    START -> retrieve -> assistant <-> tools

The assistant decides via tools_condition whether to call the fraud
prediction tool; RAG retrieval always runs first.
"""

from langchain_core.messages import HumanMessage, SystemMessage
from langgraph.graph import StateGraph, START, END
from langgraph.prebuilt import ToolNode, tools_condition

from agent_state import FraudAgentState
from config import RECURSION_LIMIT
from fraud_tools import fraud_prediction
from llm import get_llm
from rag_retriever import retrieve_documents
import observability

TOOLS = [fraud_prediction]


def get_llm_with_tools():
    """Return the Llama instance with the fraud tools bound."""
    return get_llm().bind_tools(TOOLS)


def retrieval_node(state: FraudAgentState):
    """Query the Vector Search index and update documents + sources."""
    return retrieve_documents(state["question"])


def assistant_node(state: FraudAgentState):
    """Synthesize an answer using RAG context and the bound tools."""

    context = "\n\n".join(
        f"Source: {doc['source']}\n{doc['chunk_text']}"
        for doc in state.get("documents", [])
    )

    system_message = SystemMessage(
        content=f"""
        You are a Fraud Intelligence Assistant.

        Use the retrieved documents to answer fraud-related questions.
        Use the fraud prediction tool when transaction prediction is
        requested and the raw transaction fields are supplied (step,
        type, amount, oldbalanceOrg, newbalanceOrig, oldbalanceDest,
        newbalanceDest).

        Never invent transaction data or claim a prediction is a
        confirmed fraud investigation.

        Cite source filenames where relevant.

        Retrieved knowledge:
        {context}
        """
    )

    with observability.timed("llm_invoke"):
        response = get_llm_with_tools().invoke(
            [system_message] + state["messages"]
        )

    return {
        "messages": [response],
        "answer": response.content,
    }


def build_agent_graph():
    """Compile and return the fraud intelligence LangGraph."""

    builder = StateGraph(FraudAgentState)

    builder.add_node("retrieve", retrieval_node)
    builder.add_node("assistant", assistant_node)
    builder.add_node("tools", ToolNode(TOOLS))

    builder.add_edge(START, "retrieve")
    builder.add_edge("retrieve", "assistant")

    builder.add_conditional_edges(
        "assistant",
        tools_condition,
    )

    builder.add_edge("tools", "assistant")

    return builder.compile()


_graph = None


def get_agent_graph():
    """Return the compiled graph, compiling it once on first use."""
    global _graph
    if _graph is None:
        _graph = build_agent_graph()
    return _graph


def ask_fraud_agent(question: str) -> dict:
    """Invoke the fraud intelligence agent and print the answer + sources."""

    result = get_agent_graph().invoke(
        {
            "question": question,
            "messages": [
                HumanMessage(content=question)
            ],
            "documents": [],
            "sources": [],
            "answer": "",
        },
        config={"recursion_limit": RECURSION_LIMIT},
    )

    print("ANSWER:\n")
    print(result["answer"])

    print("\nSOURCES:")
    for source in result["sources"]:
        print("-", source)

    return result


if __name__ == "__main__":
    ask_fraud_agent(
        "What are common money laundering indicators identified "
        "by financial institutions?"
    )
