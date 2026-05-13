# 1. Introduction

The new Airflow Task Anomaly Detection feature adds the capability to monitor task runtimes, comparing them to previous task instance runtimes, and report anomalies when the newly finished task runtime is unexpected or anomalous.  Detectors get attached to tasks when the tasks are defined in a Dag File, and make it easy to choose between pre-built detector algorithms, or implementing a custom algorithm.  The Airflow user interface makes it easy to see when task instances are anomalous, with convenient views for understanding why.

# 2. Dag File Interface

## 2.1 Attaching an Anomaly Detector to a Task

## 2.2 Existing Anomaly Detection Algorithms

## 2.3 Building Custom Anomaly Detection Algorithms

# 3. User Interface

(Insert Subsection for each UI view?)