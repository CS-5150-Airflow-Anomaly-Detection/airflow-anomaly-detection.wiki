# 1. Introduction

The new Airflow Task Anomaly Detection feature adds the capability to monitor task runtimes, comparing them to previous task instance runtimes, and report anomalies when the newly finished task runtime is unexpected or anomalous.  Detectors get attached to tasks when the tasks are defined in a Dag File, and make it easy to choose between pre-built detector algorithms, or implementing a custom algorithm.  The Airflow user interface makes it easy to see when task instances are anomalous, with convenient views for understanding why.

# 2. DAG File Interface

## 2.1 Attaching an Anomaly Detector to a Task

An `AnomalyDetector` is attached to a task via the `on_success_callback` parameter. It runs after each successful task instance, collects historical runtimes, and reports anomalies.

**Parameters:**

- `min_runs` -- minimum total runtimes (historical + current) required before detection runs. Skips silently if not met.
- `max_runs` -- maximum number of historical runs to consider. Older runs are discarded.
- `algorithm` -- the detection algorithm to use. Defaults to `AlwaysAnomaly` if omitted.

**Example:**

```python
from airflow.sdk import DAG, AnomalyDetector, ThresholdAnomaly, task

api_latency_detector = AnomalyDetector(
    min_runs=2,
    max_runs=4,
    algorithm=ThresholdAnomaly(max_runtime=1.0),
)

@task(
    task_id="check_api_latency",
    on_success_callback=api_latency_detector,
)
def check_api_latency(n_seconds: float) -> float:
    ...
```

## 2.2 Built-in Anomaly Detection Algorithms

All algorithms are imported from `airflow.sdk`.

### `ThresholdAnomaly(min_runtime=None, max_runtime=None)`

Flags runtimes outside a fixed `[min_runtime, max_runtime]` window. Either bound can be omitted to leave that direction unbounded. If `min_runtime > max_runtime`, every runtime is flagged.

**Example:** Flag API check tasks that exceed 1 second.

```python
from airflow.sdk import AnomalyDetector, ThresholdAnomaly

api_latency_detector = AnomalyDetector(
    min_runs=2,
    max_runs=4,
    algorithm=ThresholdAnomaly(max_runtime=1.0),
)
```

### `ZScoreAnomaly(z_threshold=3.0)`

Flags runtimes more than `z_threshold` standard deviations from the historical mean. Requires at least 3 total runs (`min_runs >= 3`). `z_threshold` must be > 0.

**Example:** Flag ETL tasks whose runtime is a statistical outlier compared to recent history.

```python
from airflow.sdk import AnomalyDetector, ZScoreAnomaly

etl_runtime_detector = AnomalyDetector(
    min_runs=5,
    max_runs=20,
    algorithm=ZScoreAnomaly(z_threshold=2.5),
)
```

### `MovingAverageAnomaly(min_ratio=0.5, max_ratio=1.5)`

Flags runtimes outside `[moving_avg * min_ratio, moving_avg * max_ratio]`. `min_ratio` must be between 0 and 1 (exclusive); `max_ratio` must be > 1. Requires at least 2 total runs (`min_runs >= 2`).

**Example:** Flag report tasks whose runtime strays far from the recent trend.

```python
from airflow.sdk import AnomalyDetector, MovingAverageAnomaly

report_runtime_detector = AnomalyDetector(
    min_runs=3,
    max_runs=6,
    algorithm=MovingAverageAnomaly(min_ratio=0.5, max_ratio=1.75),
)
```

### `AlwaysAnomaly()`

Flags every runtime as anomalous. Useful for testing detector wiring.

```python
from airflow.sdk import AnomalyDetector, AlwaysAnomaly

test_detector = AnomalyDetector(
    min_runs=1,
    max_runs=10,
    algorithm=AlwaysAnomaly(),
)
```

## 2.3 Building Custom Anomaly Detection Algorithms

Any callable with the signature `(runtimes: list[float]) -> AnomalyResult` works as an algorithm. `runtimes` is ordered oldest-first, so `runtimes[-1]` is the current run.

### `AnomalyResult`

```python
AnomalyResult(is_anomaly: bool, message: str = "", details: dict | None = None)
```

- `is_anomaly` -- whether to flag this runtime.
- `message` -- human-readable reason shown in the UI.
- `details` -- optional structured fields included in logs.

**Example:** Flag a task instance whenever the detector has seen an even number of total runtimes.

```python
from airflow.sdk import AnomalyDetector, AnomalyResult

class EvenRunCountAnomaly:
    """Flag a task instance when the detector receives an even number of runtimes."""

    def __call__(self, runtimes: list[float]) -> AnomalyResult:
        run_count = len(runtimes)
        is_anomaly = run_count % 2 == 0
        details = {
            "run_count": run_count,
            "current_runtime": runtimes[-1],
        }
        message = (
            "Even number of runtimes observed."
            if is_anomaly
            else "Odd number of runtimes observed."
        )
        return AnomalyResult(is_anomaly, message, details=details)

even_run_count_detector = AnomalyDetector(
    min_runs=1,
    max_runs=8,
    algorithm=EvenRunCountAnomaly(),
)
```

# 3. User Interface

Anomaly indicators and pages are integrated into multiple parts of the Airflow interface, including the DAG List, Anomalies tab, Grid View, Graph View, and Task Instance pages.

---

## 3.1 DAG Runs and List View

After a DAG run completes, an orange warning triangle is displayed when one or more task instances are detected as anomalous.
Clicking the indicator redirects users directly to the DAG’s **Anomalies** tab for further investigation.

<img width="401" height="256" alt="Screenshot 2026-05-14 at 3 40 54 PM" src="https://github.com/user-attachments/assets/14d0af16-329e-451c-91e4-a49f40ea31ba" />

---

## 3.2 Anomalies Tab

A new **Anomalies** tab is added to the DAG detail page.
The page displays a summary table of detected task anomalies, including: Task name, Detection timestamps, Detection algorithm, Detection reason, and Current status.
Task names are clickable and navigate directly to the corresponding **Task Anomalies** page.

<img width="626" height="276" alt="Screenshot 2026-05-14 at 3 41 58 PM" src="https://github.com/user-attachments/assets/700aeea5-f38f-482e-a3d5-e3152440c317" />

---

## 3.3 Task Anomalies Page

Each task includes a dedicated **Task Anomalies** tab for viewing detailed anomaly records.
The page displays anomaly information in a sortable table, including DAG run information, detection results, historical run usage, task start time, and duration.
The **Dag Run** column links directly to the related task instance logs page.

<img width="620" height="333" alt="Screenshot 2026-05-14 at 3 42 40 PM" src="https://github.com/user-attachments/assets/2c7345b1-b8b8-4d44-a647-0f0582da4ab4" />

---

## 3.4 Grid View Indicators

The DAG Grid View displays anomaly indicators directly on anomalous task run cells.
Hovering over an anomalous cell shows additional information, including: Task ID, Task state, Detector name, and Performance anomaly message.

<img width="366" height="279" alt="Screenshot 2026-05-14 at 3 44 22 PM" src="https://github.com/user-attachments/assets/21f71880-a6da-4acb-a0f6-7b948fc2ddd6" />

---

## 3.5 Graph View Indicators

The Graph View also displays anomaly badges on anomalous task nodes.
This allows users to identify anomalous tasks directly from the DAG structure visualization.

<img width="425" height="210" alt="Screenshot 2026-05-14 at 3 44 51 PM" src="https://github.com/user-attachments/assets/fba98816-6852-468c-82e4-a52c3d846b78" />

---

## 3.6 TaskInstanceAnomalyIndicator Badge

A reusable `TaskInstanceAnomalyIndicator` badge is used throughout the interface.
The badge appears next to anomalous task instances and links directly to the related task logs page.
It is integrated into:

* Task Instances tables
* Task Instance Details pages
* DAG Runs and List View
* Graph View

<img width="469" height="221" alt="Screenshot 2026-05-14 at 3 45 43 PM" src="https://github.com/user-attachments/assets/f47438d2-1e07-4cba-8f13-79a8e3dd2937" />
