# How to Contribute

We would love to accept your patches and contributions to this project. This
document outlines the end-to-end process for contributing to
`orchestration-pipelines`.

## Before You Begin

### 1. Sign our Contributor License Agreement (CLA)

Contributions to this project must be accompanied by a
[Contributor License Agreement](https://cla.developers.google.com/about) (CLA).
You (or your employer) retain the copyright to your contribution; this simply
gives us permission to use and redistribute your contributions as part of the
project.

If you or your current employer have already signed the Google CLA (even if it
was for a different project), you probably do not need to do it again.

Visit <https://cla.developers.google.com/> to see your current agreements or to
sign a new one. Every pull request is automatically checked by the `google-cla`
bot (`cla/google`).

### 2. Review our Community Guidelines

This project follows
[Google's Open Source Community Guidelines](https://opensource.google/conduct/).
Please also review our local [Code of Conduct](docs/code-of-conduct.md).

## Architecture & Improvement Proposals (AIPs)

Minor bug fixes, documentation updates, and test additions do not require an
Architecture & Improvement Proposal (AIP); you may open a pull request directly.

For **new features, declarative YAML schema additions, or major architectural
changes**, you must submit an AIP before writing the implementation code:

1. **Draft Proposal**: Copy `docs/aips/0000-template.md` to
   `docs/aips/XXXX-your-feature-name.md` (where `XXXX` is the next sequential
   number or the PR number).
2. **Submit AIP Pull Request**: Open a Pull Request on GitHub containing **only
   the markdown proposal**. Prefix your PR title with `[AIP]`.
3. **Review & Approval**: Maintainers and the community will review the design
   directly on the PR. Once consensus is reached, the AIP PR is merged into
   `main`.
4. **Implementation**: Only after the AIP is merged should you open a separate
   PR with the implementation code referencing the approved AIP.

## Schema Changes & Runner Compatibility

Capabilities in `orchestration_pipeline.proto` (under
`orchestration_pipelines_models/pipeline_v1_model/protos/`) use explicit opt-in
compatibility annotations defined in `validation.proto`:

- `(pipeline_models.validation.supported_on)` on all top-level
  `OrchestrationPipeline` fields, all `Defaults` fields, top-level capability
  roots (triggers, actions, engines, and framework execution branches), and any
  child field with narrower runner or version support. Structural containers
  (`defaults`, `triggers`, `actions`) omit `min_version` so version checks
  report specific child branches. Unannotated nested fields inherit the allowed
  runners of their nearest annotated ancestor, and explicit child annotations
  can only narrow (never widen) compatibility relative to ancestors.
- `(pipeline_models.validation.enum_value_supported_on)` on non-zero enum
  values with narrower runner or version support than their containing field
  (zero enum values must not declare `enum_value_supported_on`).

A capability is treated as unsupported on a runner or runtime version until it
is explicitly listed in `supported_on` (or `enum_value_supported_on`) and
verified with end-to-end (E2E) tests. Schema tests also enforce that every
`runner` is declared in `enum PipelineRunner`, no `runner` is duplicated on the
same field or enum value, and `min_version` (when set) uses strict
`major.minor[.patch]` syntax without leading zeros or pre-release/build tags.

### Adding a New DSL Property or Enum Value

1. Implement the feature in the target runner(s) and add E2E test coverage.
2. In `orchestration_pipeline.proto`, annotate the new field (or capability
   root) with `supported_on`, or the new non-zero enum value with
   `enum_value_supported_on`, listing only the runner(s) and `min_version`
   where E2E tests pass (for example,
   `{ runner: "airflow", min_version: "3.0" }`).
3. Recompile the generated Python protobuf modules with
   `make proto-pipeline-v1` and verify unit tests pass, including checks under
   `tests/orchestration_pipelines_models/pipeline_v1_model/`
   (`runner_compatibility_options_test.py` and `runner_compatibility_test.py`).
4. Update [docs/doc.md](docs/doc.md) to reflect the runner and minimum version
   requirements.

### Enabling an Existing Property on a New Runner or Version

1. Implement support for the property in the target runner or runtime version
   and verify it with E2E tests.
2. If adding a new runner, declare it in `enum PipelineRunner` in
   `orchestration_pipeline.proto`. Append the newly validated `RunnerSupport`
   entry (or update `min_version`) in the field's `supported_on` or enum
   value's `enum_value_supported_on` option, then run `make proto-pipeline-v1`.
3. Update [docs/doc.md](docs/doc.md) and compatibility tests to reflect the
   expanded support.

## Local Development & Code Preparation

### Prerequisites

- **Python**: `>= 3.11` (CI runs on Python `3.11.9`)
- **uv**: Used for dependency management, lockfile verification, and running
  test/lint environments.

### Running Checks Locally

All pull requests are validated by GitHub Actions CI. Before pushing your
branch, ensure the following checks pass locally:

1. **Verify `uv.lock` consistency**:

   ```bash
   uv lock --check --no-config --default-index https://pypi.org/simple
   ```

2. **Run Ruff linter & formatter checks**:

   ```bash
   uv run --no-config --default-index https://pypi.org/simple --frozen --group dev \
     ruff check orchestration_pipelines_lib orchestration_pipelines_models examples
   ```

3. **Run `pre-commit` hooks (formatting, YAML checks, markdownlint)**:

   ```bash
   PRE_COMMIT_USE_UV=1 PIP_EXTRA_INDEX_URL=https://pypi.org/simple \
     uv run --no-config --default-index https://pypi.org/simple --frozen --group dev \
     pre-commit run --config=.pre-commit-config.yaml --all-files --show-diff-on-failure
   ```

4. **Run unit tests for both Airflow 2 and Airflow 3 (minimum 90% coverage)**:

   ```bash
   UV_PROJECT_ENVIRONMENT=.venv-a2 uv sync --no-config --default-index https://pypi.org/simple --frozen --group dev --group airflow2
   PYTHONPATH=. .venv-a2/bin/pytest tests/ \
     --cov=orchestration_pipelines_lib --cov=orchestration_pipelines_models \
     --cov-report=term-missing --cov-report=term:skip-covered --cov-append

   UV_PROJECT_ENVIRONMENT=.venv-a3 uv sync --no-config --default-index https://pypi.org/simple --frozen --group dev --group airflow3
   PYTHONPATH=. .venv-a3/bin/pytest tests/ \
     --cov=orchestration_pipelines_lib --cov=orchestration_pipelines_models \
     --cov-report=term-missing --cov-report=term:skip-covered --cov-append

   .venv-a2/bin/coverage report --fail-under=90 -m
   ```

### Coding Style & Git Hygiene

- Format and lint your Python code to follow the
  [Google Python Style Guide](https://google.github.io/styleguide/pyguide.html).
- Include the standard Apache 2.0 license header at the top of any newly created
  source files.
- Keep your pull request branch rebased on top of the latest `main` branch with
  a clean commit history.

## Pull Request Review & Merge Process

All submissions require code review via
[GitHub pull requests](https://docs.github.com/articles/about-pull-requests):

1. **Pull Request & CI**: Open a Pull Request against the `main` branch on
   GitHub. The `google-cla` bot and GitHub Actions CI will automatically
   validate your changes.
2. **Maintainer Review**: A project maintainer will review your code on GitHub.
   If changes are requested, push new commits to your PR branch.
3. **Merge & Sync**: This repository is synchronized using
   [Copybara](https://github.com/google/copybara). Once all checks pass and a
   maintainer approves your PR, Copybara imports and merges the change into the
   `main` branch, automatically closing the PR and preserving your Git `Author`
   attribution on the final commit.
