# System Design

## Requirements

TODO: Add these

## Sequence Diagram

This sequence shows how **task-instance anomaly detection** runs after a successful task: the worker invokes **`AnomalyDetector`** as an **`on_success_callback`**, builds a runtime window from the current TI and prior successful TIs via **`get_previous_ti`**, runs the configured **algorithm** (e.g. `ThresholdAnomaly`) to produce an **`AnomalyResult`**, and sends a **`RecordTaskAnomaly`** message through **supervisor comms** to the **execution API** (`PUT …/task-instances/{id}/anomaly`), which persists **`TaskInstanceAnomaly`** rows in the metadata database. The **Core API** (`GET /task_instance_anomaly`) and **UI** read those rows later for dashboards and Dag views. Branches mark early exits when context, history, or comms are unavailable.

```mermaid
sequenceDiagram
    autonumber

    participant Worker as Task worker<br/>(Task SDK runner)
    participant AD as AnomalyDetector<br/>(on_success_callback)
    participant TI as Runtime TI<br/>(context["ti"])
    participant SUP as Supervisor<br/>(SUPERVISOR_COMMS)
    participant ExecAPI as Execution API<br/>PUT .../task-instances/{id}/anomaly
    participant DB as Metadata DB<br/>task_instance_anomaly
    participant CoreAPI as Core REST API<br/>GET /task_instance_anomaly
    participant UI as Airflow UI

    Note over Worker,AD: Runs only if the task defines<br/>AnomalyDetector as on_success_callback<br/>and the TI finishes successfully.

    Worker->>AD: __call__(context)

    AD->>TI: read dag_id, run_id, task_id,<br/>map_index, try_number, start_date, end_date

    alt missing ti or incomplete timing
        AD-->>Worker: skip (log)
    else enough context
        AD->>AD: current_duration = end_date - start_date
        AD->>TI: _get_historical_runtimes()<br/>(get_previous_ti SUCCESS, same map_index)
        TI-->>AD: prior durations[]

        AD->>AD: runtimes = historical + [current_duration]

        alt len(runtimes) < min_runs
            AD-->>Worker: skip insufficient history
        else
            AD->>AD: result = algorithm(runtimes)<br/>e.g. ThresholdAnomaly, AlwaysAnomaly -> AnomalyResult

            alt supervisor comms unavailable
                AD-->>Worker: skip emit
            else
                AD->>SUP: send(RecordTaskAnomaly(...))
                SUP->>ExecAPI: record_anomaly(ti_id, payload)
                ExecAPI->>DB: record_task_instance_anomaly(session, ti, ...)
                DB-->>ExecAPI: upsert TaskInstanceAnomaly row
                ExecAPI-->>SUP: 201 Created
                SUP-->>AD: ack
            end
        end
    end

    Note over CoreAPI,UI: Later: dashboards / Dag views

    UI->>CoreAPI: GET /task_instance_anomaly?dag_id=...
    CoreAPI->>DB: SELECT TaskInstanceAnomaly ...
    DB-->>CoreAPI: rows
    CoreAPI-->>UI: TaskInstanceAnomalyCollectionResponse
```

## Class Diagrams
TODO: make these

# Code Summary

| **File** | **Component** | **Description** |
| --- | --- | --- |
| `task-sdk/src/airflow/sdk/definitions/anomaly_detection.py` | Task-SDK | Contains class definition for AnomalyDetector, as well as anomaly detection algorithms and evaluation logic. |
| `airflow-core/src/airflow/models/task_instance_anomaly.py` | Backend | DESCRIPTION |
| `airflow-core/src/airflow/api_fastapi/core_api/routes/public/task_instance_anomaly.py` | Backend |DESCRIPTION |
| `airflow-core/src/airflow/api_fastapi/core_api/datamodels/task_instance_anomaly.py` | Backend |DESCRIPTION |

TODO: @Oceana include the primary UI files changed.
TODO: @David add descriptions for backend files.

## Task SDK

## Backend API

### Persistence & Migrations

# Final UI Designs

# Testing
TODO: describe this

# Deployment
TODO: describe this

# Developer Workflow
TODO: describe style guide, etc.