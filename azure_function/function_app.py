"""Azure Functions (Python v2 model) wrapper for the pipeline-triage agent.
Deploy: Consumption/Flex plan (has a monthly free grant). ADF Web activity POSTs {pipeline, run_id}.
Local test: func start  ->  curl -X POST localhost:7071/api/triage -d '{"pipeline":"pl_master_free","run_id":"1"}'
"""
import json
import os
import sys

import azure.functions as func

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [HERE, os.path.dirname(HERE)]  # ai_agents/ + healthstream/ are copied in at deploy time
from ai_agents.pipeline_triage_agent import main as triage_main  # noqa: E402

app = func.FunctionApp(http_auth_level=func.AuthLevel.FUNCTION)


@app.route(route="triage", methods=["POST"])
def triage(req: func.HttpRequest) -> func.HttpResponse:
    result = triage_main(req.get_json())
    return func.HttpResponse(json.dumps(result), mimetype="application/json")
