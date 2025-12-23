def sla_miss_callback(dag, task_list, blocking_task_list, slas, blocking_tis):
    # Minimal: log; in real life: alert_warning or paging
    print("[SLA_MISS]", {
        "dag_id": dag.dag_id,
        "tasks": task_list,
        "blocking_tasks": blocking_task_list,
    })
