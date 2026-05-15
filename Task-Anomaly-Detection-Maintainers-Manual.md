# 1. System Design

## 1.1 Requirements

This section maps the original functional and non-functional requirements from the project plan to the delivered implementation. All requirements listed below were fully satisfied as of the final delivery. Maintainers should use this as a reference for understanding the intended scope and behavior of the feature.

### Functional Requirements

| Requirement | Implementation Notes |
|-------------|---------------------|
| The system must continuously track historical task runtime performance across DAG runs. | Historical runtimes are retrieved per-task via `get_previous_ti()` in the task-sdk. The `max_runs` parameter on `AnomalyDetector` bounds how many prior runs are considered. Runtimes are not pre-aggregated; they are fetched on each task success callback. |
| The system must evaluate completed task executions against historical baselines. | Evaluation happens in the task-sdk's `AnomalyDetector.__call__()` method, triggered by the `on_success_callback` hook after a task instance completes successfully. |
| The system must trigger anomaly-related actions only when an execution is classified as anomalous. | Non-anomalous results are logged but not persisted to the `task_instance_anomaly` table. Only anomalous results are written via the execution API (`PUT .../task-instances/{id}/anomaly`). Detection is also skipped entirely when `min_runs` is not met. |
| The system must support multiple anomaly detection algorithms operating on runtime time series. | Four built-in algorithms ship with the SDK: `AlwaysAnomaly`, `ThresholdAnomaly`, `ZScoreAnomaly`, and `MovingAverageAnomaly`. Users can also pass custom callable algorithms `(runtimes: list[float]) -> AnomalyResult`. |
| The system must allow users to select and configure anomaly detection strategies. | Configuration happens in the DAG file via the `AnomalyDetector` constructor, which accepts `min_runs`, `max_runs`, and `algorithm`. Each built-in algorithm exposes its own parameters (e.g. `z_threshold`, `min_ratio`/`max_ratio`, `min_runtime`/`max_runtime`). |
| The system must persist anomaly metadata for retrieval by the frontend. | Anomaly results are persisted to the `task_instance_anomaly` table in the Airflow metadata database. Fields include `dag_id`, `task_id`, `run_id`, `map_index`, `try_number`, `is_anomalous`, `detector_name`, `reason`, `historical_runs_used`, `use_same_map_index`, `duration`, and `start_date`. |
| The system must provide clear visual indicators for anomalous task executions in the Airflow UI. | Anomaly indicators appear in the DAG list view (triangle badge), the DAG grid view (cell overlay), the DAG graph view, a dedicated DAG-level Anomalies tab, a task-level Task Anomalies tab, and inline `TaskInstanceAnomalyIndicator` badges in the Task Instances table and Task Instance Details view. |

### Non-Functional Requirements

| Requirement | Implementation Notes |
|-------------|---------------------|
| **Performance**: Normal task completions must not incur unnecessary analysis or UI overhead. | Anomaly detection is opt-in per task via `on_success_callback`. Tasks without an attached detector are completely unaffected. UI anomaly data is fetched lazily via REST API calls, not pushed on every page load. |
| **Reliability**: Anomaly detection must handle sparse or noisy historical data gracefully. | The `min_runs` parameter prevents detection from firing when insufficient history exists. `ZScoreAnomaly` enforces a minimum of 3 runs, and `MovingAverageAnomaly` enforces a minimum of 2. When detection is skipped, a log message is emitted explaining why. |
| **Usability**: Only anomalous executions should demand user attention. | Non-anomalous task instances show no additional UI elements. Anomaly badges and table entries only appear for flagged instances. |
| **Maintainability**: Triggering logic and detection algorithms should be modular and extensible. | The algorithm interface is a simple callable `(runtimes: list[float]) -> AnomalyResult`. Adding a new built-in algorithm requires only implementing this interface and registering it as an import in `airflow.sdk`. The `AnomalyDetector` class, algorithm definitions, and result model all live in a single file (`anomaly_detection.py`). |
| **Backward Compatibility**: Existing DAGs must behave identically unless anomaly detection is enabled. | No changes to the default task lifecycle. The `on_success_callback` parameter already existed in Airflow; anomaly detection simply uses it as a hook. The `task_instance_anomaly` table is additive and does not modify existing schema. |

### Out of Scope

These items were explicitly excluded from the project scope and remain unimplemented:

- Root-cause analysis or correlation with external system metrics (CPU, memory, cluster load)
- Cross-DAG or cross-task dependency performance analysis
- Automated remediation actions (e.g. task retries, alerts to external systems)

### Possible Future Improvements

These items were explored or discussed during development but were not implemented due to scope or architectural constraints. They represent natural extensions of the feature for future maintainers.

- **Multiple anomaly detectors per task**: The team investigated this during Sprint 3 and determined that the `on_success_callback` parameter already accepts a list, so the backend is largely prepared. The remaining work is on the UI and persistence side: the `task_instance_anomaly` table and frontend would need to support and visually distinguish multiple detector results for the same task instance. This was deprioritized in favor of documentation and testing, but could be picked up with relatively low backend effort.
- **Pre-completion anomaly detection for long-running tasks**: In the context of ML training workflows, where detecting an anomalous runtime before the task finishes could save significant compute or token cost. This is not feasible under the current architecture, which triggers detection via the `on_success_callback` hook (meaning the task must complete before any evaluation occurs). Supporting this would require identifying or creating a different execution lifecycle hook, such as a periodic heartbeat or a duration-based interrupt, that fires while the task is still running.
- **Stateful anomaly detection algorithms**: The current algorithm interface is stateless; each invocation receives a flat list of historical runtimes with no access to its own prior outputs. For use cases like adaptive thresholds or exponentially weighted moving averages, algorithms would benefit from being able to read back state they persisted on previous runs. The `details` field on `AnomalyResult` is already populated by algorithms for logging purposes, but is not currently persisted to the database or included in the `RecordTaskAnomaly` comms message. Supporting this would require adding a `details` column to the `task_instance_anomaly` table, including it in the `RecordTaskAnomaly` message and execution API endpoint, and exposing a retrieval path back through the supervisor comms layer so the `AnomalyDetector` can fetch prior results during evaluation. The algorithm signature would also need to be widened to accept prior state.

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

# 2. Code Summary

| **File** | **Component** | **Description** |
| --- | --- | --- |
| `task-sdk/src/airflow/sdk/definitions/anomaly_detection.py` | Task-SDK | Contains class definition for AnomalyDetector, as well as anomaly detection algorithms and evaluation logic. |
| `airflow-core/src/airflow/models/task_instance_anomaly.py` | Backend | ORM model corresponding to anomaly entries in database |
| `airflow-core/src/airflow/api_fastapi/core_api/routes/public/task_instance_anomaly.py` | Backend | Route performing database query and responding with anomaly data to frontend |
| `airflow-core/src/airflow/api_fastapi/core_api/datamodels/task_instance_anomaly.py` | Backend | Response model to be returned by corresponding route |
| `airflow-core/src/airflow/example_dags/example_anomaly_detection.py` | Example Dag | simple detector with user-inputted runtimes |
| `airflow-core/src/airflow/example_dags/example_multiple_anomaly_detectors.py` | Example Dag | multiple tasks with different detectors for more rigorous testing |
| `‎.github/workflows/ci-anomaly.yml` | Continuous Integration | CI workflow for anomaly detection feature, including prek, backend, task-sdk, and frontend tests |
| `.github/anomaly-ci/` | Continuous Integration | Folder containing utilities used by the `ci-anomaly.yml` workflow |
| `components/TaskInstanceAnomalyIndicator.tsx` | Frontend | Reusable red "Anomaly" badge linking to the logs page|
| `pages/Dag/Anomalies/Anomalies.tsx` | Frontend | DAG-level Anomalies tab; per-task status table with links into Task Anomalies|
| `pages/Task/TaskAnomalies.tsx` | Frontend | Task-level Task Anomalies tab |
| `pages/DagsList/DagCard.tsx`| Frontend | DAG list warning-triangle indicator; clicking it routes to the DAG's Anomalies tab|
| `pages/TaskInstances/TaskInstances.tsx`| Frontend | Render the anomaly badge inline in the Task Instances table and details state row|
| `layouts/Details/Graph/Graph.tsx` | Frontend | Fetch anomalies for the current run and render the badge on anomalous task nodes in the Graph view|
| `layouts/Details/Grid/Grid.tsx` | Frontend | Per-cell anomaly triangle and hover tooltip in the DAG grid view|
| `router.tsx` | Frontend | Routes for the new anomaly pages|


## 2.1 Task SDK

The task-sdk is where anomaly detection evaluation logic lives. This was a deliberate architectural choice, because by keeping algorithm execution in the SDK instead of airflow-core, users can define custom anomaly detection algorithms directly in their DAG files without needing to serialize them across process boundaries. The tradeoff is that historical runtime retrieval uses the SDK-safe `get_previous_ti()` path rather than direct database queries.

### `task-sdk/src/airflow/sdk/definitions/anomaly_detection.py`

This is the primary file for the anomaly detection feature in the task-sdk. It contains all user-facing classes and algorithms.

**`AnomalyResult`** - A data model returned by every algorithm invocation. Fields:
- `is_anomaly: bool` - whether the current runtime is flagged.
- `message: str` - human-readable reason, surfaced in the UI and task logs.
- `details: dict | None` - optional structured context for richer logging. Algorithms can populate this with arbitrary key-value pairs (e.g. computed z-score, threshold values). *Used for task-level logging only & not persisted to the database*.

**`AnomalyDetector`** - The main class that DAG authors instantiate and attach to tasks via `on_success_callback`. Constructor parameters:
- `min_runs: int` - minimum total runtimes (historical + current) required before detection runs. If not met, detection is skipped with a log message.
- `max_runs: int` - maximum number of historical runs to retrieve. Older runs beyond this window are not fetched.
- `algorithm` - a callable matching `(runtimes: list[float]) -> AnomalyResult`. Defaults to `AlwaysAnomaly` if omitted.

When called (`__call__(self, context)`), the detector:
1. Reads `dag_id`, `run_id`, `task_id`, `map_index`, `try_number`, `start_date`, and `end_date` from the task instance context.
2. Computes `current_duration` from `end_date - start_date`.
3. Calls `_get_historical_runtimes()`, which loops over `get_previous_ti()` calls (filtered to `state=SUCCESS` and matching `map_index`) up to `max_runs` times, collecting prior durations.
4. Builds `runtimes = historical + [current_duration]` (newest last).
5. If `len(runtimes) < min_runs`, skips detection and logs accordingly.
6. Otherwise, calls `self.algorithm(runtimes)` to produce an `AnomalyResult`.
7. Logs the result with structured markers for detection start, skip, or completion.
8. If supervisor comms are available, sends a `RecordTaskAnomaly` message to persist the result.

**Built-in algorithms:**

- `AlwaysAnomaly()` - flags every runtime. Used for testing detector wiring.
- `ThresholdAnomaly(min_runtime=None, max_runtime=None)` - flags runtimes outside a fixed `[min_runtime, max_runtime]` window. Either bound can be `None`. If `min_runtime > max_runtime`, every runtime is flagged.
- `ZScoreAnomaly(z_threshold=3.0)` - flags runtimes more than `z_threshold` standard deviations from the historical mean. Requires `min_runs >= 3`. `z_threshold` must be > 0.
- `MovingAverageAnomaly(min_ratio=0.5, max_ratio=1.5)` - flags runtimes outside `[moving_avg * min_ratio, moving_avg * max_ratio]`. `min_ratio` must be between 0 and 1 exclusive; `max_ratio` must be > 1. Requires `min_runs >= 2`.

**Custom algorithms:** Any callable or class with a `__call__` method matching `(runtimes: list[float]) -> AnomalyResult` can be passed as the `algorithm` parameter. This is how users define their own detection logic directly in DAG files without modifying SDK source code.

### Additional Files

**`task-sdk/src/airflow/sdk/__init__.py` and `__init__.pyi`** export the anomaly detection classes so that users can import them directly from `airflow.sdk`. `__init__.py` contains the runtime imports and `__init__.pyi` provides the corresponding type stubs for IDE support. Any new built-in algorithm added to `anomaly_detection.py` must also be registered in both of these files to be importable from `airflow.sdk`.

**`task-sdk/tests/task_sdk/definitions/test_anomaly_detection.py`** contains unit tests for anomaly logic in the task-sdk. Tests use mocks to avoid actual dagruns. Enforced at 90% line and 90% branch coverage by the CI workflow.

Three files handle the flow of anomaly results from the SDK to the database. The `AnomalyDetector` sends a message, the supervisor forwards it to the execution API, and the API persists it. No response is returned to the task process, and errors are logged by the supervisor but do not propagate back to the task.

**`task-sdk/src/airflow/sdk/execution_time/comms.py`** defines `RecordTaskAnomaly`, a `BaseModel` message carrying `dag_id`, `run_id`, `task_id`, `map_index`, `try_number`, `is_anomalous`, `detector_name`, `reason`, `historic_runs_count`, and `used_equal_map_index`. It is registered in the `ToSupervisor` tagged union (discriminated on the `type` field), which is how the supervisor knows how to decode it. Any new message type sent from the task process to the supervisor must be added to this union.

**`task-sdk/src/airflow/sdk/execution_time/supervisor.py`** receives the decoded `RecordTaskAnomaly` message in `ActivitySubprocess._handle_request()` and forwards it to the client by calling `self.client.task_instances.record_anomaly()` with the message payload (excluding the `type` discriminator). The supervisor imports `RecordTaskAnomaly` from comms alongside all other message types it handles.

**`task-sdk/src/airflow/sdk/api/client.py`** contains `TaskInstanceOperations.record_anomaly()`, which issues a `PUT` request to the execution API at `task-instances/{task_instance_id}/anomaly` with the serialized anomaly data.

### Architectural Constraints

- **No direct DB access from the SDK.** The task-sdk runs in the worker process and cannot query the metadata database. All historical data retrieval goes through `get_previous_ti()` (one task instance at a time), and all writes go through the supervisor comms to the execution API.
- **Algorithm evaluation is synchronous.** Detection runs inline within the `on_success_callback` after task completion. For simple algorithms this is negligible overhead, but computationally expensive custom algorithms could delay the callback return. The `max_runs` parameter bounds the retrieval cost.
- **Anomaly recording is fire-and-forget.** The `RecordTaskAnomaly` message is sent to the supervisor but no response is awaited. Errors in persistence are logged by the supervisor but do not affect the task's final state.
- **`details` is not persisted.** The `AnomalyResult.details` dict is used for structured logging within the task process only. It is not included in `RecordTaskAnomaly` and does not reach the database. See the Future Improvements section in Section 1.1 for discussion of how this could be extended to support stateful algorithms.

## 2.2 Backend API
The backend API handles the retrieval and filtering of task instance anomalies stored in the metadata database. While the detection logic resides in the Task SDK, this API layer provides the interface for the UI and external clients to query the historical record of these anomalies.

### `airflow-core/src/airflow/api_fastapi/core_api/routes/public/task_instance_anomaly.py`
This file defines the FastAPI router and endpoints for accessing task instance anomaly data.
- **get_task_instance_anomalies** - The primary GET endpoint for the /task_instance_anomaly prefix. It retrieves a collection of anomaly records based on provided filters. The query supports optional filtering to narrow down results:
- `dag_id`: Filter by a specific DAG.
- `task_id`: Filter by a specific Task within a DAG.
- `run_id`: Filter by a specific DagRun.
Results are ordered by `start_date` in descending order.

### `airflow-core/src/airflow/models/task_instance_anomaly.py`
This file defines the SQLAlchemy database model and persistence helper function for storing task runtime anomalies.
- `TaskInstanceAnomaly` - The primary ORM model mapped to the task_instance_anomaly database table. It tracks the definitive evaluation results for a single task execution attempt.
- `record_task_instance_anomaly()` - A transactional utility function used to perform an upsert operation for an anomaly event. It is called from task-sdk via a `COMMS` channel

# 3. Final UI Designs

## 3.1 UI Surfaces and Component Mapping

The table below lists every anomaly-related UI surface along with the component that renders it, the data hook it consumes, and any reuse notes. When adding a new anomaly view, prefer reusing the existing hooks and badge over introducing parallel ones.

| Surface | Rendering component | Data hook | Notes |
| --- | --- | --- | --- |
| DAG list warning triangle | `pages/DagsList/DagCard.tsx` + `components/DagRunInfo.tsx` | `useTaskInstanceAnomalyServiceGetTaskInstanceAnomalies` (filtered by `dag_id`) | The triangle is a standalone icon, **not** the `TaskInstanceAnomalyIndicator` badge. Clicking it routes to `/dags/:dagId/anomalies`. |
| DAG Anomalies tab | `pages/Dag/Anomalies/Anomalies.tsx` | Same hook + `useTaskServiceGetTasks` | Aggregates multiple anomaly rows into a per-task status table. Task names link to the task-level tab. |
| Task Anomalies tab | `pages/Task/TaskAnomalies.tsx` | Same hook (filtered by `dag_id` + `task_id`) | Rendered via `DataTable`; URL state managed by `useTableURLState`. |
| Grid view triangle | `layouts/Details/Grid/Grid.tsx`, `GridTI.tsx`, `TaskInstancesColumn.tsx` | Same hook (filtered by `dag_id` + `run_id`) | Rendered per cell; hover tooltip shows detector and reason. |
| Graph view node badge | `layouts/Details/Graph/Graph.tsx`, `components/Graph/TaskNode.tsx` | Same hook; an anomalous `(run_id, task_id, map_index)` key set is built on the client | The `isAnomalous` flag is threaded through `reactflowUtils.ts` to the node props. The badge reuses the `TaskInstanceAnomalyIndicator` style. |
| Task Instances table badge | `pages/TaskInstances/TaskInstances.tsx` | Same hook | Reuses `TaskInstanceAnomalyIndicator` directly. |
| Task Instance Details state row badge | `pages/TaskInstance/Details.tsx` | Same hook | Reuses `TaskInstanceAnomalyIndicator` directly. |

## 3.2 Routing Structure

All anomaly-related routes are registered in `airflow-core/src/airflow/ui/src/router.tsx`.

```mermaid
flowchart TD
    A["/"] --> B["/dags"]
    B --> C["/dags/:dagId"]
    C --> C1["/dags/:dagId/anomalies<br/>→ Dag/Anomalies/Anomalies.tsx"]
    C --> D["/dags/:dagId/tasks/:taskId"]
    D --> D1["/dags/:dagId/tasks/:taskId/task_anomalies<br/>→ Task/TaskAnomalies.tsx"]
    D --> E["/dags/:dagId/tasks/:taskId/mapped/:mapIndex"]
    E --> E1["/.../mapped/:mapIndex/task_anomalies<br/>→ Task/TaskAnomalies.tsx"]
```

When adding a new view, register it in `router.tsx` at the appropriate level. DAG-level views are tabbed through `Dag/Dag.tsx`; task-level views are tabbed through `Task/Task.tsx`.

## 3.3 Design Conventions

Follow these conventions when extending the anomaly UI to keep the surface consistent and reduce maintenance overhead:

- **One badge for anomaly status.** Use `components/TaskInstanceAnomalyIndicator.tsx` (red pill + `FiAlertTriangle` + "Anomaly" label) for any anomaly indicator. Do not introduce a parallel style. The plain triangle on the DAG list is the exception, which is an entry-point affordance, not a status badge.
- **Always go through the generated hook.** All anomaly data should be fetched via `useTaskInstanceAnomalyServiceGetTaskInstanceAnomalies`. Do not call `fetch` directly or bypass TanStack Query. Filter on the client (by `dag_id` / `run_id` / `task_id`) rather than introducing per-view endpoints.
- **All copy goes through i18n.** Every user-visible string (badge label, tooltip, tab title, column header, empty state) must use `react-i18next` via `useTranslation`. Add keys to `public/i18n/locales/en/*.json`. Do not hard-code English.
- **Route naming.** DAG-level routes use `anomalies`; task-level routes use `task_anomalies` (snake_case, matching existing Airflow route conventions).
- **Accessibility.** The badge must carry an `aria-label` (see `taskInstance.anomalyBadgeAria`). Anomaly state must not be conveyed by color alone. Always pair it with the icon and a tooltip.
- **Tooltips.** Use `src/components/BasicTooltip` rather than Chakra's `Tooltip` directly, to stay consistent with the rest of the UI.

# 4. Testing

## 4.1 Testing Overview
The team has a test plan that includes several components. Testing a feature for a complex system like Apache Airflow requires careful thought, and testing at multiple levels.  The team has included example dag files for manual end-to-end testing, which developers can run through the UI or the command line interface.  The next layer is a continuous integration workflow, which gets run for any pull request merging into the `anomaly-dev` branch.  The workflow runs static analysis checks via `Prek`, as well as executing test suites for UI, backend, and task-sdk software components.  The automated tests calculate the code that gets executed by the tests, and compares line and branch coverage against thresholds, listed below:

Component | Line | Branch | Reason
-- | -- | -- | --
Task SDK | 90% | 90% | Deterministic library code with few integrations; contains core algorithm logic, which should be thoroughly tested
Backend | 80% | 60% | Backend logic has more conditionals / edge cases, making branch coverage harder; still feasible to keep line coverage high for this focused feature
Frontend | 60% | 70% | UI coverage is noisier, aiming for meaningful interaction coverage rather than chasing a high percent line coverage.

As new anomaly-related features get developed, tests should be developed to keep the tests coverage passing the thresholds.

Testing for airflow anomaly detection includes:

* Manual end-to-end testing with the following dagfiles: 
  * `airflow-core/src/airflow/example_dags/example_anomaly_detection.py` - simple detector with user-inputted runtimes.
  * `airflow-core/src/airflow/example_dags/example_multiple_anomaly_detectors.py` - multiple tasks with different detectors for more rigorous testing.
* Continuous Integration workflow, located in `.github/workflows/ci-anomaly.yml`.
* Automated testing scripts, located in:
  * `task-sdk/tests/task_sdk/definitions/test_anomaly_detection.py`: Pytest coverage for Task SDK anomaly **algorithms** (`AlwaysAnomaly`, `ThresholdAnomaly`, etc.) and `AnomalyResult` behavior on synthetic runtime lists.
  * `airflow-core/tests/unit/api_fastapi/core_api/routes/public/test_task_instance_anomaly.py`: Pytest API tests for **`GET /task_instance_anomaly`** (empty list, filters by `dag_id` / `task_id` / `run_id`) using `TaskInstanceAnomaly` ORM rows and the FastAPI `test_client`.
  * `airflow-core/src/airflow/ui/src/pages/AnomalyDashboard/AnomalyDashboard.test.tsx`: Vitest/React Testing Library smoke test for the **Anomaly dashboard** page (layout, copy via in-memory i18n, empty state).

## 4.2 Manual End-To-End Testing Guide

In order to run manual end-to-end testing, one must follow these steps:
* Run airflow with example dags enabled, via `breeze start-airflow -e`
* If testing through the UI:
  * Open the UI, then navigate to the sample dag of interest.
  * Run the dag with runtimes designated, in order to trigger the airflow anomaly detection algorithm of interest.
  * Click through the UI to test the desired functionality
* If testing through the CLI:
  * Execute the dag of interest via `airflow dags trigger example_anomaly_detection` (or whatever the name of the test dag)
  * If you wish to reset the metadata database, run `airflow db reset`
  * If you wish to examine the metadata database, run `airflow db shell`, then query via commands like `select * from task_instance_anomaly;`

## 4.3 Continuous Integration Guide

Every pull request to the `anomaly-dev` branch triggers the workflow found in `.github/workflows/ci-anomaly.yml`, which kicks off a set of four checks.  In order to merge the pull request, all four of these checks should be passing.  To navigate to the checks, one can select the `Checks` tab of the pull request, as seen below.

<img width="500" alt="image" src="https://github.com/user-attachments/assets/36cd17ba-c24f-4d4a-a382-d2c0a225d9fd" />

This should display a menu with all four checks, with status indicators showing whether they are still running, have completed successfully, or have failed.  In the example below, the `Prek checks` and `Backend tests` completed successfully, with failures for `Task SDK tests` and `UI tests`.

<img width="500" alt="image" src="https://github.com/user-attachments/assets/b6bdd307-0a37-44be-a2ea-2556f3894307" />

Selecting the `Task SDK tests` check takes me to the log file for the failing item.  Note that in this case, the tests failed because the line and branch coverage was below the required threshold.  Testing failures or unexpected errors would also be shown in the logs here, and would need to be debugged accordingly.

<img width="500" alt="image" src="https://github.com/user-attachments/assets/21bc963d-9bba-46fa-bc07-2e87e27301ae" />

Since this is a coverage issue, it could be helpful to look at the test coverage report, which can be found in the workflow artifacts.  Moving back to the `Checks` tab, the top of the screen shows an `Artifacts` button, which can be selected to download coverage reports for backend, task-sdk, or UI accordingly.

<img src="https://github.com/user-attachments/assets/ef48b0c8-f2ba-4e9b-b2c4-dab599e44f10" alt="drawing" width="500"/>

Unzipping the downloaded archive, then navigating to the included `index.html` shows the top-level summary of the coverage, where you can navigate to each file and see what specific lines and branches are covered by tests.

<img width="500" alt="image" src="https://github.com/user-attachments/assets/620a7db7-de5e-4240-a85f-b4f0ee52c704" />



# 5. Deployment
This section covers how to get this Airflow fork running on a new local environment. Since this is a development-heavy project, we rely on **Apache Airflow Breeze** to provide a consistent environment.

## 5.1 Prerequisites

Before starting, ensure the following are installed:
* **Docker Desktop**
* **Ubuntu 22.04**(for Windows)
* **4GB RAM, 40GB disk space, and at least 2 CPU cores**

## 5.2 Installing Dependencies

**Window User**
Inside your WSL Ubuntu shell, update your package manager and install the core build tools, Python packages, and database libraries required by Airflow:

```bash
sudo apt update && sudo apt upgrade -y

# Core build tools and Git
sudo apt install -y build-essential gcc g++ make pkg-config git

# Python development environment
sudo apt install -y python3 python3-venv python3-dev python3-pip

# Database system dependencies
sudo apt install -y libpq-dev default-libmysqlclient-dev sqlite3

# Encryption, compression, and security libraries
sudo apt install -y libssl-dev libffi-dev zlib1g-dev libbz2-dev liblzma-dev libreadline-dev

# Kerberos security dependencies
sudo apt install -y libkrb5-dev krb5-config
```

**Mac User**
```bash
# Update Homebrew
brew update

# Install core tools and Python
brew install git python@3.10

# Install database and security dependencies required by Airflow
brew install openssl readline sqlite3 xz zlib pkg-config libpq mysql-client krb5
```

## 5.3 Development Tools Setup
Install uv:
```bash
curl -LsSf https://astral.sh/uv/install.sh | sh
```
Install prek & Git Hooks:
```bash
uv tool install prek
prek install -f
prek install -f --hook-type pre-push
```

## 5.4 Repository Setup & Running Breeze
Clone the repository inside your WSL environment and set up breeze
```bash
git clone https://github.com/CS-5150-Airflow-Anomaly-Detection/airflow-anomaly-detection.git
cd airflow-anomaly-detection
./scripts/tools/setup_breeze

# For IntelliJ IDEA and PyCharm
uv run dev/ide_setup/setup_idea.py

# For VS Code
uv run dev/ide_setup/setup_vscode.py
```
Launch the local Airflow environment via Breeze. The -e flag automatically loads our custom anomaly detection example DAGs for testing:
```bash
breeze start-airflow -e
```

# 6. Developer Workflow
This section outlines the standard operating procedures for developing, formatting, and testing contributions. To maintain code quality, we rely on a custom Continuous Integration (CI) workflow triggered on pull requests merging into the airflow-dev branch. For a more in-depth approach to the requirements, reference pyproject.toml for Python code and airflow-core/src/airflow/api_fastapi/auth/managers/simple/ui/eslint.config.js for Javascript/Typescript.

## 6.1 Code Formatting and Linting
**Python (Backend & Task-SDK)**: We use Black for code formatting, standardized to a 110-character line length. For linting, we use Ruff, which is heavily configured to enforce clean imports, semantic variable usage, and specific docstring formats. We also enforce strict static type checking across the codebase using Mypy.

**JavaScript/TypeScript (Frontend)**: We use ESLint running on a modern flat configuration. This pipeline enforces rules for TypeScript, React, Stylistic choices, Unicorn, and Perfectionist (for organized sorting). Prettier is integrated to handle consistent frontend formatting.

## 6.2 Branching Strategy
To avoid conflicting changes and maintain a clean git history, follow our specific branching model:
1. The `main` branch is protected and should not be merged with feature branches directly.
2. The `anomaly-dev` branch contains the latest stable version. Open feature branches from it to start contribution.
3. Always open a Pull Request for merging into `anomaly-dev` with assigned reviewers once a feature branch is complete.

## 6.3 Development Practices
Please follow the [Airflow Best Practices](https://airflow.apache.org/docs/apache-airflow/stable/best-practices.html) guide in your specific code changes and DAG handling.
