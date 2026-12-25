"""Review effective data permissions for the existing Retail app without changing them."""

import argparse
import json
from pathlib import Path
import re
from urllib.parse import urlsplit

SOURCE = Path(__file__).resolve().parents[1] / "extensions/app/app.py"
MAX_GRANT_PAGES = 20
LEGACY = {
    "retail_gold.active_anomaly_kpi", "retail_gold.anomaly_kpi",
    "retail_ml.active_anomaly_scores", "retail_ml.anomaly_scores",
    "retail_ml.active_customer_segments", "retail_ml.customer_segments",
}


def app_tables(source):
    names = set(re.findall(
        r"\b(?:FROM|JOIN)\s+\{CATALOG\}\.(retail_\w+\.\w+)", source, re.IGNORECASE,
    ))
    if not names:
        raise ValueError("No Retail App SQL table references found.")
    return names


def effective_access(client, kind, name, principal):
    privileges = set()
    page_token = None
    seen_tokens = set()
    for _ in range(MAX_GRANT_PAGES):
        result = client.grants.get_effective(kind, name, principal=principal, max_results=0, page_token=page_token)
        for assignment in result.privilege_assignments or ():
            if getattr(assignment, "principal", principal) != principal:
                raise RuntimeError("Databricks returned grants for a different principal.")
            for grant in assignment.privileges or ():
                value = getattr(grant.privilege, "value", None)
                if not isinstance(value, str) or not re.fullmatch(r"[A-Z][A-Z_0-9]{0,79}", value):
                    raise RuntimeError("Databricks returned an invalid privilege in the grant response.")
                privileges.add(value)
        page_token = result.next_page_token
        if page_token is None or page_token == "":
            return privileges
        if not isinstance(page_token, str) or not page_token.strip() or page_token in seen_tokens:
            break
        seen_tokens.add(page_token)
    raise RuntimeError("The grant response is incomplete.")


def review(client, catalog, tables):
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", catalog):
        raise ValueError("Expected a valid catalog identifier.")
    if not tables or any(not re.fullmatch(r"retail_[A-Za-z0-9_]+\.[A-Za-z_][A-Za-z0-9_]*", table) for table in tables):
        raise ValueError("Expected a nonempty set of Retail App tables.")
    app = client.apps.get("retail-ai-platform")
    principal = app.service_principal_client_id
    if not isinstance(principal, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,128}", principal):
        raise RuntimeError("The existing Retail App has no observable service identity.")
    result = {"missing": [], "extra": []}
    scopes = {("catalog", catalog): {"USE_CATALOG"}}
    scopes.update({("schema", f"{catalog}.{table.split('.')[0]}"): {"USE_SCHEMA"} for table in tables})
    scopes.update({("table", f"{catalog}.{table}"): {"SELECT"} for table in tables})
    scopes.update({("table", f"{catalog}.{table}"): set() for table in LEGACY - tables})
    for (kind, name), expected in sorted(scopes.items()):
        actual = effective_access(client, kind, name, principal)
        if expected - actual:
            result["missing"].append({"object": name, "privileges": sorted(expected - actual)})
        if actual - expected:
            result["extra"].append({"object": name, "privileges": sorted(actual - expected)})
    state = getattr(getattr(app, "app_status", None), "state", None)
    result["app_state"] = getattr(state, "value", state) or "UNAVAILABLE"
    result["active_snapshot_present"] = app.active_deployment is not None
    result["required_tables"] = len(tables)
    return result


def main():
    from databricks.sdk import WorkspaceClient

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--catalog", default="workspace")
    arguments = parser.parse_args()
    client = WorkspaceClient()
    if urlsplit(client.config.host).scheme != "https":
        raise ValueError("Expected HTTPS for the Databricks workspace.")
    result = review(client, arguments.catalog, app_tables(SOURCE.read_text(encoding="utf-8")))
    print(json.dumps(result, indent=2))
    return int(bool(result["missing"] or result["extra"]))


if __name__ == "__main__":
    raise SystemExit(main())
