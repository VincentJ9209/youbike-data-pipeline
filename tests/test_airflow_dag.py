import ast
from pathlib import Path


DAG_PATH = Path(__file__).parents[1] / "airflow" / "dags" / "youbike_pipeline.py"


def test_pipeline_dag_defines_the_required_three_task_chain() -> None:
    module = ast.parse(DAG_PATH.read_text(encoding="utf-8"))
    calls = [node for node in ast.walk(module) if isinstance(node, ast.Call)]
    task_ids = {
        keyword.value.value
        for call in calls
        for keyword in call.keywords
        if keyword.arg == "task_id" and isinstance(keyword.value, ast.Constant)
    }
    dag_calls = [
        call
        for call in calls
        if isinstance(call.func, ast.Name) and call.func.id == "DAG"
    ]
    dag_keywords = {keyword.arg: keyword.value for keyword in dag_calls[0].keywords}

    assert task_ids == {"extract_and_load", "dbt_run", "dbt_test"}
    assert isinstance(dag_keywords["catchup"], ast.Constant)
    assert dag_keywords["catchup"].value is False
    assert isinstance(dag_keywords["schedule"], ast.Constant)
    assert dag_keywords["schedule"].value == "*/10 * * * *"
    assert "extract_and_load >> dbt_run >> dbt_test" in ast.unparse(module)
