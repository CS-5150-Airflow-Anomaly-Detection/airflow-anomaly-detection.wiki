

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