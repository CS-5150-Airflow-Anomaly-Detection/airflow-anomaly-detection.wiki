
# CI / Automated Testing Summary
This repo uses a large GitHub Actions matrix orchestrated by the main workflow [`ci-amd-arm.yml`](https://github.com/CS-5150-Airflow-Anomaly-Detection/airflow-anomaly-detection/blob/main/.github/workflows/ci-amd-arm.yml), with selective checks deciding which jobs run per PR.

### Entry points:
1. PRs to `main`/release branches, selected pushes, scheduled runs, and manual dispatch trigger the main pipeline.
2. A `build-info` job computes selective-check outputs (what to run, test types, platforms, Python/DB matrix, etc.).

### Core test layers:
1. Basic/static checks + UI unit tests in [`basic-tests.yml`](https://github.com/CS-5150-Airflow-Anomaly-Detection/airflow-anomaly-detection/blob/main/.github/workflows/basic-tests.yml) (`prek`, shared package tests, React UI `pnpm test` for both UIs).
2. Python unit tests in [`run-unit-tests.yml`](https://github.com/CS-5150-Airflow-Anomaly-Detection/airflow-anomaly-detection/blob/main/.github/workflows/run-unit-tests.yml): split by `core/providers`, DB vs non-DB, and backend matrix (`sqlite/postgres/mysql`) with multiple Python versions.
3. Integration/system tests in [`integration-system-tests.yml`](https://github.com/CS-5150-Airflow-Anomaly-Detection/airflow-anomaly-detection/blob/main/.github/workflows/integration-system-tests.yml).
4. Provider distribution/compat tests in [`test-providers.yml`](https://github.com/CS-5150-Airflow-Anomaly-Detection/airflow-anomaly-detection/blob/main/.github/workflows/test-providers.yml).
5. UI E2E Playwright tests in [`ui-e2e-tests.yml`](https://github.com/CS-5150-Airflow-Anomaly-Detection/airflow-anomaly-detection/blob/main/.github/workflows/ui-e2e-tests.yml), invoked from additional PROD-image tests.
6. Final gate/constraints/update flow in [`finalize-tests.yml`](https://github.com/CS-5150-Airflow-Anomaly-Detection/airflow-anomaly-detection/blob/main/.github/workflows/finalize-tests.yml).

### Tooling conventions:
1. Python tests run with `pytest` and centralized config in [`pyproject.toml`](https://github.com/CS-5150-Airflow-Anomaly-Detection/airflow-anomaly-detection/blob/main/pyproject.toml).
2. UI tests use Vitest and Playwright from [`airflow-core/src/airflow/ui/package.json`](https://github.com/CS-5150-Airflow-Anomaly-Detection/airflow-anomaly-detection/blob/main/airflow-core/src/airflow/ui/package.json).
3. Contributor testing docs are in [`contributing-docs/09_testing.rst`](https://github.com/CS-5150-Airflow-Anomaly-Detection/airflow-anomaly-detection/blob/main/contributing-docs/09_testing.rst).

# Where/How To Add Tests For A Feature With UI + Backend

### Backend API (UI-facing FastAPI):
1. Add/modify endpoint in [`airflow-core/src/airflow/api_fastapi/core_api/routes/ui`](https://github.com/CS-5150-Airflow-Anomaly-Detection/airflow-anomaly-detection/blob/main/airflow-core/src/airflow/api_fastapi/core_api/routes/ui).
2. Add logic in [`airflow-core/src/airflow/api_fastapi/core_api/services/ui`](https://github.com/CS-5150-Airflow-Anomaly-Detection/airflow-anomaly-detection/blob/main/airflow-core/src/airflow/api_fastapi/core_api/services/ui) if needed.
3. Add route tests in [`airflow-core/tests/unit/api_fastapi/core_api/routes/ui`](https://github.com/CS-5150-Airflow-Anomaly-Detection/airflow-anomaly-detection/blob/main/airflow-core/tests/unit/api_fastapi/core_api/routes/ui) (follow existing `test_*.py` pattern, include auth/403/validation/happy path).

### UI unit/integration (frontend):
1. Main UI code: [`airflow-core/src/airflow/ui/src`](https://github.com/CS-5150-Airflow-Anomaly-Detection/airflow-anomaly-detection/blob/main/airflow-core/src/airflow/ui/src).
2. Add colocated `*.test.ts` / `*.test.tsx` beside changed components/pages.
3. If auth-manager UI is touched, add tests there too: [`airflow-core/src/airflow/api_fastapi/auth/managers/simple/ui/src`](https://github.com/CS-5150-Airflow-Anomaly-Detection/airflow-anomaly-detection/blob/main/airflow-core/src/airflow/api_fastapi/auth/managers/simple/ui/src).

### UI end-to-end:
1. Add page object (if needed) under [`airflow-core/src/airflow/ui/tests/e2e/pages`](https://github.com/CS-5150-Airflow-Anomaly-Detection/airflow-anomaly-detection/blob/main/airflow-core/src/airflow/ui/tests/e2e/pages).
2. Add scenario spec under [`airflow-core/src/airflow/ui/tests/e2e/specs`](https://github.com/CS-5150-Airflow-Anomaly-Detection/airflow-anomaly-detection/blob/main/airflow-core/src/airflow/ui/tests/e2e/specs).
3. Follow conventions in [`airflow-core/src/airflow/ui/tests/e2e/README.md`](https://github.com/CS-5150-Airflow-Anomaly-Detection/airflow-anomaly-detection/blob/main/airflow-core/src/airflow/ui/tests/e2e/README.md).

### Practical Local Commands Before PR
1. `prek --all-files`
2. `pytest airflow-core/tests/unit/api_fastapi/core_api/routes/ui/test_<feature>.py`
3. `cd airflow-core/src/airflow/ui && pnpm install && pnpm test`
4. `breeze testing ui-e2e-tests --browser chromium --test-pattern "<feature>.spec.ts"`