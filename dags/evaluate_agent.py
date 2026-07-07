from __future__ import annotations

from datetime import datetime, timedelta

from airflow.decorators import dag, task
from airflow.models.param import Param

from pipeline.evaluate_agent import (
    build_run_config,
    prepare_run_dir,
    run_agent_batch,
    run_swebench_eval,
    summarize_and_log as summarize_run_and_log,
)


@dag(
    dag_id="evaluate-agent",
    description="Run mini-swe-agent on SWE-bench tasks, evaluate patches, and log metrics/artifacts.",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=["mlops", "swe-bench", "mini-swe-agent"],
    params={
        "split": Param("test", type="string"),
        "subset": Param("verified", type="string"),
        "workers": Param(5, type="integer", minimum=1),
        "model": Param("nebius/moonshotai/Kimi-K2.6", type="string"),
        "task_slice": Param("0:3", type="string"),
        "run_id": Param("", type="string"),
        "cost_limit": Param(0, type="number"),
    },
)
def evaluate_agent_dag():
    # P7: sensible per-task execution_timeout (retries already set).
    #   prepare_run       — trivial fs/config work, short cap.
    #   run_agent         — LLM inference over N tasks, the longest step.
    #   run_eval          — SWE-bench harness builds+tests containers, also long.
    #   summarize_and_log — metrics + archive + S3 upload + MLflow, medium cap.
    @task(retries=1, execution_timeout=timedelta(minutes=10))
    def prepare_run(**context) -> dict:
        run_config = build_run_config(context["params"])
        run_dir = prepare_run_dir(run_config)
        return {"run_config": run_config, "run_dir": run_dir}

    @task(retries=1, execution_timeout=timedelta(hours=3))
    def run_agent(prepared: dict) -> dict:
        preds_path = run_agent_batch(prepared["run_config"], prepared["run_dir"])
        return prepared | {"preds_path": preds_path}

    @task(retries=1, execution_timeout=timedelta(hours=2))
    def run_eval(agent_result: dict) -> dict:
        eval_dir = run_swebench_eval(agent_result["run_config"], agent_result["preds_path"], agent_result["run_dir"])
        return agent_result | {"eval_dir": eval_dir}

    @task(retries=1, execution_timeout=timedelta(minutes=30))
    def summarize_and_log(eval_result: dict) -> dict:
        metrics = summarize_run_and_log(eval_result["run_config"], eval_result["run_dir"])
        return eval_result | {"metrics": metrics}

    summarize_and_log(run_eval(run_agent(prepare_run())))


evaluate_agent_dag()
