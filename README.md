# CivicSignal

**An end-to-end data engineering project built around NYC 311 Service
Requests.**

CivicSignal is designed to collect NYC 311 complaint records, identify
new complaints and meaningful changes to existing complaints, process
the data through a lakehouse architecture, and prepare reliable datasets
for analysis and a final dashboard.


------------------------------------------------------------------------

## 1. Project goals

CivicSignal aims to:

-   Collect NYC 311 Service Request data from the NYC Open Data API.
-   Support an initial run and recurring daily runs using the same
    reusable pipeline code.
-   Identify new complaints and detect changes to existing complaints.
-   Preserve raw source data so that processing decisions can be
    reviewed later.
-   Maintain both the latest known state of each complaint and a history
    of changes captured by the pipeline.
-   Validate data quality and make processing failures recoverable.
-   Build analytical datasets that support a useful, understandable
    dashboard.
-   Keep code, configuration examples, tests and documentation organised
    and version-controlled.

The project is intended to demonstrate practical data engineering
principles, not just connect a collection of tools.

## 2. Data source

The primary source is the **NYC 311 Service Requests** dataset published
through NYC Open Data.

  ---------------------------------------------------------------------------------------------
  Item                                Details
  ----------------------------------- ---------------------------------------------------------
  Dataset                             NYC 311 Service Requests

  Socrata resource ID                 `erm2-nwe9`

  API endpoint                        `https://data.cityofnewyork.us/resource/erm2-nwe9.json`

  Data access                         Socrata Open Data API

  Main record identifier              `unique_key`
  ---------------------------------------------------------------------------------------------

The source contains complaint details, dates, agency information,
status, location attributes and resolution information.

### Source-data considerations

The source schema is not perfectly uniform across all records. Some
fields may be absent or empty, and some fields contain source
placeholders such as `N/A` or `Unspecified`.

CivicSignal must not automatically treat every placeholder as a true
null. It must also avoid assuming that a missing `closed_date` alone
proves a complaint is open. Status and resolution-related fields must be
interpreted separately.

The source's `:updated_at` system field may help identify candidate
records that have changed. Its behaviour must be handled carefully
because large groups of records can share the same timestamp. The
pipeline must not advance a checkpoint past records that have not yet
been processed.

## 3. Technology stack

The following tools form the planned project stack. Their exact
integration and execution responsibilities will be validated as the
project is implemented.

  -----------------------------------------------------------------------
  Technology                          Planned responsibility
  ----------------------------------- -----------------------------------
  Python                              API access, ingestion control,
                                      reusable application logic and
                                      supporting utilities

  Aiven Kafka                         Message transport between source
                                      extraction and downstream ingestion

  Databricks                          Data engineering workspace and
                                      execution environment

  Apache Spark / PySpark              Distributed data processing and
                                      transformations

  Delta Lake                          Reliable storage for Bronze and
                                      Silver data

  dbt                                 SQL-based analytical
                                      transformations and data tests for
                                      the Gold layer

  Apache Airflow                      Scheduling, dependency management,
                                      retries and recurring orchestration

  GitHub                              Source-code version control,
                                      collaboration and project history

  GitHub Actions                      Automated code checks and CI/CD
                                      workflows

  Dashboard tool                      Final presentation of analytical
                                      findings; platform to be confirmed
  -----------------------------------------------------------------------

Tools will only be used where they have a clear responsibility. The same
transformation must not be implemented twice in different tools without
a specific reason.

## 4. High-level data flow

The intended data flow is:

``` text
NYC Open Data 311 API
        |
        v
Python ingestion application
        |
        v
Aiven Kafka
        |
        v
Databricks / PySpark
        |
        v
Bronze Delta tables
        |
        v
Silver Delta tables
  - Latest complaint state
  - Captured change history
        |
        v
dbt transformations
        |
        v
Gold analytical models
        |
        v
Final dashboard
```

Apache Airflow will coordinate recurring pipeline execution. It will
trigger the same reusable application and processing logic used during
manual execution, with the appropriate run parameters.

## 5. Initial and recurring execution

CivicSignal will support two execution modes.

### Initial execution

The initial execution establishes the first dataset and processing
baseline.

It will:

1.  Read the initial-run configuration.
2.  Retrieve records for the agreed first ingestion date.
3.  Publish the retrieved records through the ingestion flow.
4.  Store the raw source records in Bronze.
5.  Establish the initial Silver latest-state dataset and baseline
    history.
6.  Build the first Gold analytical models.
7.  Record run metadata and initialise the required checkpoints.

The initial execution is **not automatically a large historical
backfill**. The starting date and scope are controlled by the project
configuration.

### Recurring execution

Recurring execution keeps the dataset current.

It will:

1.  Read the recurring-run configuration and any unfinished work.
2.  Prioritise checks of recent, already-ingested complaints for
    meaningful changes.
3.  Identify new complaints for the applicable ingestion date.
4.  Process updates and new records within the daily processing budget.
5.  Append source records and ingestion metadata to Bronze.
6.  Apply the shared Silver transformation logic in incremental mode.
7.  Update the latest complaint state and record detected changes in
    history.
8.  Refresh the relevant Gold models and run data tests.
9.  Save checkpoints, metrics and execution status.

The manual and automated runs must use the same core business logic.
Airflow changes how and when a run is triggered; it must not create a
separate implementation of the pipeline.

## 6. Incremental ingestion policy

The current working design uses the following processing policy:

  -----------------------------------------------------------------------
  Rule                                Working design
  ----------------------------------- -----------------------------------
  Daily processing ceiling            Maximum 15,000 records per daily
                                      run

  Initial update allocation           45%, up to 6,750 records

  Initial new-record allocation       55%, up to 8,250 records

  Update priority                     Recent, already-ingested
                                      complaints, starting with the most
                                      recent eligible complaint date

  New-record selection                Based on the agreed T-2 ingestion
                                      date

  Update detection                    Compare selected business fields
                                      with the previously stored
                                      complaint

  Unused update capacity              Can be used for new complaints

  Unfinished work                     Must be checkpointed and carried
                                      forward safely
  -----------------------------------------------------------------------

The 45% and 55% figures are **initial capacity allocations**, not
assumptions about the actual proportion of updated and new complaints.
If fewer update candidates are found, unused capacity can be used for
new complaints. If update candidates exceed the update allocation,
unfinished work must remain pending rather than being silently
discarded.

The `:updated_at` field can be used as a candidate-discovery signal, but
a large timestamp group must be paginated and checkpointed safely. The
pipeline must not mark a timestamp range complete until all records in
that range that are in scope have been processed.

### Important coverage limitation

Prioritising recent complaints improves the relevance of the dashboard,
but it does not guarantee that every change to every older complaint
will be discovered. The project must document this limitation clearly.
Any later expansion of older-record coverage must be designed with the
daily processing limit and backlog behaviour in mind.

## 7. Data-layer responsibilities

### Bronze --- raw source data

Bronze preserves the source records received by CivicSignal, together
with useful ingestion metadata.

Expected responsibilities include:

-   Preserve the original source payload.
-   Record when and through which run the record was ingested.
-   Retain the source complaint identifier.
-   Support traceability and reprocessing.
-   Avoid silently overwriting the raw source evidence.

Initial and recurring executions use the same Bronze schema and shared
write implementation. The execution mode determines whether the table is
being established or existing data is being appended.

### Silver --- cleaned data and complaint state

Silver converts Bronze data into a consistent, validated representation.

It will maintain two distinct outputs:

1.  **Latest-state data:** one current known state per complaint
    identifier.
2.  **Change history:** versions or detected field-level changes
    captured by CivicSignal over time.

The initial run establishes the baseline. Recurring runs use the same
transformation and validation logic in incremental mode, then merge the
latest state and append detected changes to history.

A source record being fetched again does not automatically mean that a
business-field change occurred. The pipeline should compare relevant
fields and avoid creating unnecessary change-history entries when those
fields have not changed.

### Gold --- analytical data

Gold contains business-facing datasets prepared for reporting and
dashboard use.

Gold models will be developed in dbt. The final model design will be
based on the questions the dashboard needs to answer and on the fields
that have passed source and Silver-layer validation.

Potential analysis areas include complaint volumes, status progression,
agency workload, borough-level patterns, complaint types and resolution
trends. These are candidate analysis areas, not a claim that every
metric has already been defined or validated.

## 8. Repository structure

The repository is organised by responsibility.

``` text
CivicSignal/
│
├── README.md
├── config/
├── src/
├── notebooks/
├── databricks/
├── dbt/
├── airflow/
├── tests/
├── docs/
└── dashboard/
```

  -----------------------------------------------------------------------
  Path                                Purpose
  ----------------------------------- -----------------------------------
  `config/`                           Non-secret configuration such as
                                      run settings, limits and
                                      environment-specific parameters

  `src/`                              Reusable Python application code
                                      and shared processing logic

  `notebooks/`                        Data exploration, investigation and
                                      validation notebooks; not duplicate
                                      production implementations

  `databricks/`                       Databricks job and deployment
                                      configuration

  `dbt/`                              The separate dbt project, including
                                      models, tests, macros and project
                                      configuration

  `airflow/`                          Airflow DAGs and
                                      orchestration-specific
                                      configuration

  `tests/`                            Unit tests, integration tests and
                                      test fixtures

  `docs/`                             Architecture, design decisions,
                                      setup instructions and operational
                                      documentation

  `dashboard/`                        Dashboard documentation, data
                                      dictionary and project-owned
                                      dashboard assets
  -----------------------------------------------------------------------

The repository contains source code and project documentation. It is not
the storage location for production Bronze, Silver or Gold datasets.

## 9. Code and notebook documentation standards

Every Python file and notebook must explain its purpose in clear,
human-readable language.

### Every Python file must document

-   What the file is responsible for.
-   Why the file is needed.
-   What inputs it receives.
-   What output it produces.
-   What its main functions do.
-   How errors and unexpected conditions are handled.

### Every notebook must begin with

-   Objective
-   Why this task is being performed
-   Input data
-   Processing steps
-   Expected output
-   Validation performed
-   Findings and observations

Comments should explain the intention and reasoning behind code. They
should not merely repeat what an obvious line of code already says.

## 10. Security and credential handling

Passwords, access tokens, private keys and certificates must never be
hardcoded in Python files, notebooks, configuration committed to GitHub
or log messages.

The intended credential-management approach is:

  -----------------------------------------------------------------------
  Component                           Planned approach
  ----------------------------------- -----------------------------------
  NYC Open Data                       Securely retrieve a Socrata app
                                      token if one is required

  Aiven Kafka                         Store authentication details and CA
                                      certificate securely

  Databricks                          Use supported workspace
                                      authentication and
                                      secret-management facilities

  Airflow                             Use Airflow Connections or a
                                      supported secrets backend

  GitHub Actions                      Use GitHub Actions secrets and
                                      protected environments
  -----------------------------------------------------------------------

`.env.example` may document required variable names with placeholder
values. Actual `.env` files and private credential material must be
excluded from version control.

A CA certificate is a trust certificate used to verify a server; it is
not the same thing as a password. Certificate files must still be
protected and managed appropriately.

## 11. Reliability, validation and recovery

Reliability is part of the design, not an optional final step.

The pipeline must be designed to support:

-   Stable record identification using `unique_key`.
-   Duplicate prevention and idempotent reruns.
-   Controlled API pagination.
-   Persistent checkpoints for unfinished work.
-   Safe recovery after failed runs.
-   Schema and data-quality validation.
-   Source-to-target reconciliation where practical.
-   Useful run logs and processing metrics.
-   Separation of transient failures from data-quality or configuration
    failures.

A checkpoint must only advance when the corresponding work has been
successfully processed. A failed or partially completed batch must be
recoverable without silently skipping records.

## 12. Development and execution principles

The following principles apply throughout the project:

1.  **One shared implementation:** Manual and Airflow-triggered runs use
    the same core processing code.
2.  **No duplicated transformations:** Each layer has a clearly assigned
    transformation responsibility.
3.  **Configuration is separate from business logic:** Dates, limits and
    environment settings should not be scattered as hardcoded values.
4.  **Credentials stay out of source control:** Secrets are retrieved at
    runtime from secure storage.
5.  **Test before depending on an integration:** Connectivity and
    behaviour are validated before building downstream stages around
    them.
6.  **Document decisions:** Important design choices and known
    limitations are recorded in `docs/`.
7.  **Preserve traceability:** Raw source evidence, run metadata and
    captured changes should be reviewable.
8.  **Avoid unnecessary tools:** Every technology must have a clear
    purpose in the architecture.

## 13. Project implementation roadmap

The project will be built in controlled stages.

  -----------------------------------------------------------------------
  Stage                               Work
  ----------------------------------- -----------------------------------
  01                                  Confirm architecture, requirements
                                      and repository scaffold

  02                                  Configure GitHub integration and
                                      project settings

  03                                  Configure application settings and
                                      secure credential access

  04                                  Implement and validate NYC Open
                                      Data API extraction

  05                                  Configure Aiven Kafka and validate
                                      message publishing

  06                                  Implement the initial ingestion
                                      path and Bronze storage

  07                                  Implement recurring ingestion,
                                      update selection and checkpoints

  08                                  Implement Silver transformations,
                                      latest-state merging and change
                                      history

  09                                  Build Gold analytical models and
                                      dbt tests

  10                                  Configure Airflow scheduling,
                                      dependencies and recovery

  11                                  Add automated tests and GitHub
                                      Actions workflows

  12                                  Build and validate the final
                                      dashboard

  13                                  Complete end-to-end testing and
                                      project documentation
  -----------------------------------------------------------------------

The order may be adjusted when a technical dependency requires it, but
changes must be deliberate and documented.

## 14. Project status

CivicSignal is currently in the **foundation and setup stage**.

The repository structure and architecture are being established before
production code is added. Planned components should not be described as
completed or operational until they have been implemented and tested.

------------------------------------------------------------------------

**CivicSignal --- turning public service-request data into traceable,
useful insights.**
