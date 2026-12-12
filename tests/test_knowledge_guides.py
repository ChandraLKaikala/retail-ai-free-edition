"""Exercise grounded knowledge answers without a Databricks workspace."""

import ast
from pathlib import Path
import re
import runpy

NOTEBOOKS = Path(__file__).resolve().parents[1] / "RetailAI_EndToEnd_Lakehouse"
guides = runpy.run_path(str(NOTEBOOKS / "retail_knowledge_guides.py"))
contract = runpy.run_path(str(NOTEBOOKS / "retail_agent_contract.py"))


def load_knowledge():
    tree = ast.parse((NOTEBOOKS / "05_genai_agent.py").read_text(encoding="utf-8"))
    names = {"KnowledgeAgent", "AgentOrchestrator", "KNOWLEDGE_EXPECTATIONS", "TEST_CASES"}
    nodes = [
        node for node in tree.body
        if (isinstance(node, ast.ClassDef) and node.name in names)
        or (isinstance(node, ast.Assign) and any(
            isinstance(target, ast.Name) and target.id in names for target in node.targets
        ))
    ]
    scope = {**guides, **contract, "re": re}
    exec(compile(ast.Module(body=nodes, type_ignores=[]), "<retail-knowledge>", "exec"), scope)
    return scope


def test_all_existing_knowledge_cases_return_the_reviewed_cited_source():
    scope = load_knowledge()
    expectations = {query: source for kind, query, _, _, source in contract["EVALUATION_CASES"] if kind == "knowledge"}
    questions = list(expectations)
    route = scope["AgentOrchestrator"]().route
    answer = scope["KnowledgeAgent"]().handle
    verify = scope["verified_guide_response"]
    assert len(questions) == 10 and set(questions) == set(expectations)
    phrases = {
        "DEMO-RETURNS": "Only Approved returns contribute to approved refunds",
        "DEMO-SHIPPING": "timeliness is unknown",
        "DEMO-INVENTORY": "stock at 10 or below is critical",
        "DEMO-SUPPORT": "using resolved_date as evidence of closure",
    }
    for question in questions:
        assert route(question) == "knowledge"
        guide_id = expectations[question]
        response = answer(question)
        assert phrases[guide_id] in response
        assert verify(guide_id, response)
        assert not verify(guide_id, response + " Extra policy claim.")


def test_only_a_single_reviewed_matching_source_certifies_a_response():
    scope = load_knowledge()
    assert scope["reviewed_guide"]("Does our privacy policy sell data?") is None
    assert scope["reviewed_guide"]("Compare returns and shipment delays") is None
    assert scope["reviewed_guide"]("inventory risk " * 250) is None
    response = scope["KnowledgeAgent"]().handle("inventory management best practices")
    assert not scope["verified_guide_response"]("DEMO-SUPPORT", response)
    assert not scope["verified_guide_response"]("DEMO-INVENTORY", "Grounded matches [DEMO-INVENTORY]")
