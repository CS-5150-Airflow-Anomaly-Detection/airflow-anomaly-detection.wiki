# 1 System Design

## 1.1 Requirements

TODO: Add these

## 1.2 Sequence Diagram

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

## 1.3 Class Diagrams

Anomaly detection logic is implemented in **`task-sdk/src/airflow/sdk/definitions/anomaly_detection.py`**.  The `AnomalyDetector` gets attached to a task instance as an `on_success_callback`, then gets called by the task executor upon successful task completion.  The `AnomalyDetector` calls its algorithm, passing in a list of runtimes.  The class diagrams for these types are listed below.

### 1.3.1 Anomaly Detection SDK

Anomaly algorithms are intentionally **not** tied to a single base class. `AnomalyDetector` accepts any object that behaves like **`algorithm(runtimes) -> AnomalyResult`**, where `runtimes` is a `list[float]` of durations (historical successful runs plus the current run, newest last). Built-ins (`ThresholdAnomaly`, `AlwaysAnomaly`, etc.) are small callables with `__call__`; custom code can be a class instance or a plain function. The contract is **documented + duck-typed** at runtime; if you later decide to tighten typing, prefer a **`typing.Protocol`** over forcing inheritance so worker code and user DAGs stay decoupled. Anything that violates the shape (wrong return type, mutating inputs in surprising ways) should be caught by tests and runtime logs when `AnomalyDetector.__call__` runs after a successful task.

```mermaid
classDiagram
    direction TB

    class AnomalyResult {
        +bool is_anomaly
        +str message
        +dict details
    }

    class AnomalyDetector {
        +int min_runs
        +int max_runs
        +object algorithm
        __call__(context)
        _get_historical_runtimes(ti)
    }

    class AlwaysAnomaly {
        __call__(runtimes) AnomalyResult
    }

    class ThresholdAnomaly {
        +float min_runtime
        +float max_runtime
        __call__(runtimes) AnomalyResult
    }

    class ZScoreAnomaly {
        +float z_threshold
        __call__(runtimes) AnomalyResult
    }

    class MovingAverageAnomaly {
        +float min_ratio
        +float max_ratio
        __call__(runtimes) AnomalyResult
    }

    AnomalyDetector --> AlwaysAnomaly : default if algorithm omitted
    AnomalyDetector ..> ThresholdAnomaly : optional
    AnomalyDetector ..> ZScoreAnomaly : optional
    AnomalyDetector ..> MovingAverageAnomaly : optional

    AlwaysAnomaly ..> AnomalyResult : returns
    ThresholdAnomaly ..> AnomalyResult : returns
    ZScoreAnomaly ..> AnomalyResult : returns
    MovingAverageAnomaly ..> AnomalyResult : returns

    AnomalyDetector ..> AnomalyResult : via algorithm
```

### 1.3.2 Metadata Database Persisted Anomaly Row

The ORM model lives in **`airflow-core/src/airflow/models/task_instance_anomaly`**.  Writes go through **`record_task_instance_anomaly(...)`** from the execution API after the worker emits **`RecordTaskAnomaly`** (see the sequence diagram).

```mermaid
classDiagram
    direction TD

    class TaskInstanceAnomaly {
        +int id (primary key)
        +str dag_id
        +str run_id
        +str task_id
        +int map_index
        +int try_number
        +bool is_anomalous
        +str detector_name
        +str reason
        +int historic_runs_count
        +bool used_equal_map_index
        +float duration
        +datetime start_date
        +datetime created_at
        +datetime updated_at
    }

    note for TaskInstanceAnomaly "Table task_instance_anomaly. Unique on dag_id, run_id, task_id, map_index, try_number."
```

# 2 Code Summary

| **File** | **Component** | **Description** |
| --- | --- | --- |
| `task-sdk/src/airflow/sdk/definitions/anomaly_detection.py` | Task-SDK | Contains class definition for AnomalyDetector, as well as anomaly detection algorithms and evaluation logic. |
| `airflow-core/src/airflow/models/task_instance_anomaly.py` | Backend | DESCRIPTION |
| `airflow-core/src/airflow/api_fastapi/core_api/routes/public/task_instance_anomaly.py` | Backend |DESCRIPTION |
| `airflow-core/src/airflow/api_fastapi/core_api/datamodels/task_instance_anomaly.py` | Backend |DESCRIPTION |

TODO: @Oceana include the primary UI files changed.
TODO: @David add descriptions for backend files.

## 2.1 Task SDK

## 2.2 Backend API

### 2.2.1 Persistence & Migrations

# 3 Final UI Designs

# 4 Testing
TODO: describe this

# 5 Deployment
TODO: describe this

# 6 Developer Workflow
TODO: describe style guide, etc.