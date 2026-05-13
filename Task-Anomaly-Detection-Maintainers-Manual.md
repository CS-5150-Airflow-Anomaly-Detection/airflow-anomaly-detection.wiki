# System Design

## Requirements

TODO: Add these

## Sequence Diagram
TODO: update to match current schema
```mermaid
sequenceDiagram
    participant TI as Scheduler
    participant AS as AnomalyService
    participant DB as Metadata DB
    participant UI as Webserver
    activate TI
    Note over TI: On Success Callback

    alt anomaly detection enabled
        TI-)+AS: AnomalyDetector.__call__(task_instance)

        AS->>+DB: get_historical_runs(task_id)
        DB-->>-AS: historical_data

        AS->>AS: compute_anomaly()

        alt anomaly detected
            AS->>+DB: store_anomaly(task_instance_id, result)
            DB-->>-AS: ok
            deactivate AS
        else no anomaly
            AS->>AS: no-op
        end
    else detection disabled
        TI->>TI: continue normal execution
    end

    Note over UI: Later during UI rendering
    activate UI

    UI->>+DB: get_anomaly(task_instance_id)
    DB-->>-UI: anomaly_status

    UI->>UI: render_indicator()
    deactivate UI
    deactivate TI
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