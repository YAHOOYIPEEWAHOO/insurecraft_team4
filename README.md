# Change pipeline from ETL to ELT

The objective of this project is to turn what was previously an ETL pipeline for Insurecraft, into an ELT pipeline that utilises orchestration using Airflow. The output of the ELT pipeline must be the same output as the ETL pipeline, the final step of the dag is a check to see if the results reconcile and match the initial ETL claim_summary.

## How to run
### Prepare a ".env" file in the root of the project directory with the following constants:


- `INSURECRAFT_DB_HOST= <YOUR OWN DATABASE HOST>`
- `INSURECRAFT_DB_PORT= <YOUR DATABASE HOST>`
- `INSURECRAFT_DB_USER= <YOUR USERNAME FOR THE HOSTED DATABASE>`
- `INSURECRAFT_DB_PASSWORD= <YOUR PASSWORD FOR THE HOSTED DATABASE>`
- `INSURECRAFT_DB_NAME= <DATABASE NAME>`
- `INSURECRAFT_DB_ROLE= <DATABASE ROLE/PERMISSIONS>`
- `TARGET_SCHEMA= <TARGET SCHEMA NAME>`
- `POLICYHOLDERS_CSV=data/<CSV NAME FOR THE POLICYHOLDERS DATABASE>.csv`
- `POSTCODES_OFFLINE_FILE=`
- `PSEUDONYM_SALT=<SALT REQUIRED FOR POLICY REF, NEEDS TO MATCH PREVIOUS PROJECT SALTS FROM WEEK 3 FOR RECONCILE TO PASS>`
- `RECONCILE_SCHEMA=<USE ETL SCHEMA TO REFERENCE FOR RECONCILE>`
- `INSURECRAFT_DBT_BIN=dbt`

Full path to dbt. In the sandbox your trainer gives you this; on your own machine leave it as dbt.  
Place raw policyholders csv into "data" folder.

### Required libraries found in requirements.txt:
- `pandas>=2.2`
- `SQLAlchemy>=2.0`
- `psycopg[binary]>=3.1`
- `requests>=2.31`
- `python-dotenv>=1.0`
- `dbt-postgres>=1.8,<2.0`   


In Airflow, find dag `<USERNAME>_insurecraft_elt` and trigger with current logical date. The username is determined by the folder name one directory up from the project folder root. 

### insurecraft_elt.py instantiation and pathing:
- The pipeline is expected to run in Airflow, using a virtual sandbox environment where Airflow receives and can run the tasks. Import folder into sandbox to have Airflow function.
- If the sandbox unavailable, `run_local.py` found in the root directory of the project runs the same pipeline without Airflow if necessary. The `elt_task.py` contains the functions that the dag would use when running locally.
- The pipeline is created to be compatible with both Airflow 2 and 3 using `try: except:` to import between line 18 - line 27. 
- From line 27 - line 49 the file pathing is established with the root being the folder that holds `dbt/`, `dags/` and `.env` file. 

## Documentation

## DAG Configuration

The DAG is configured using the `@dag` decorator, which provides execution settings of the pipeline.

- **`dag_id`** - Generates a DAG name using the user's username, followed by `insurecraft_elt`.
- **`schedule=None`** - No scheduling applied, this can be altered to run on an automatic schedule in airflow.
- **`start_date`** - Sets the DAG's starting date to 1 November 2026, using the `Europe/London` timezone to ensure execution dates follow UK local time.
- **`catchup=False`** - Prevents Airflow from automatically running historical DAG instances for dates between the start date and the current date.
- **`default_args`** - Sets the DAG owner to the user's username and disables automatic retries (`retries=0`). 
- **`tags`** - Adds `insurecraft` and `through-line` tags to make the DAG easier to identify and organise within the Airflow UI.

The pipeline has these settings to make it manually controlled.

### DAG Tasks and order

The DAG defines dependencies between extraction, transformation and reconciliation tasks to ensure data is processed in the correct order.

- **Data extraction:** Payment, claims and policyholder data extraction begin independently and run in parallel.
- **Postcode extraction:** The postcode extraction task depends on the successful completion of policyholder extraction. This ensures the policyholder data is available before postcode processing begins.
- **dbt transformation:** The dbt build task waits for payment extraction, claims processing and the policyholder-to-postcode extraction chain to complete. Once all upstream tasks finish successfully, dbt builds the staging, intermediate into the final claims summary.
- **Reconciliation:** After dbt completes successfully, the reconciliation task runs to validate the resulting data with the data output from the ETL pipeline.
![Airflow orchestration Pipeline](/images/student19_insurecraft_elt-graph.png)  

This dependency structure allows independent extraction tasks to execute concurrently while ensuring that downstream transformations and validation only occur after their required inputs are available.

The tasks run functions found in the `insurecraft_etl` folder in the `elt_tasks.py`. The tasks run are the same functions used to Extract from week 3 ETL pipeline. 

### .airflowignore

This file makes sure that the local files and dbt are not run as part of the orchestration.

### Extraction Functions
Extract.py has the extraction functions, they are self explanatory functions except for lookup_postcode.  
- `def extract_claims` returns all the rows from the claims table from the raw data source as a dataframe using panda.  
- `def extract_claims_payments` returns all the rows from the claims_payments table from the raw data source as a dataframe using panda.  
- `def extract_policyholders` exports the policyholders csv as a dataframe, reading every column as text.  
- `def lookup_postcode` makes an api call using the complete postcodes found in the policyholders table, handling the data in batches of 100. Invalid postcodes **do not drop** the columns, if the API is down, an offline_file will be read instead. The result is saved for each postcode from the API. 

For more detail on how these functions work, please refer to the Insurecraft ETL pipeline readme.

### Load function
There are two load functions. 
`load_table` writes the raw dataframes to the target schema in one go and returns the number of rows written. The table updates without duplicating if the table already exists.
`save_processed` is for having a local copy of the claims_summary

## dbt Build

### dbt Configuration yaml files

`dbt_project.yml` controls what dbt builds and how the project is organised, whereas `profiles.yml` controls where dbt connects and which database credentials and schema it uses.

The `dbt_project.yml` file provides the configuration of the dbt build. It is overall self explanatory what each configuration provides. It provides the:
- project name
- project version
- dbt version
- connection profile
- model pathing
- macro pathing
- test pathing
- snapshot pathing
- clean-targets shows generated directories that can be removed with dbt clean

- contains the date used for the `as_of_date` for `days_to_report`, used for checking consistency between ETL pipeline and ELT.

configures both the staging and marts models to be materialised as PostgreSQL tables.
- Staging: Raw source data is cleaned, standardised and prepared for further transformations. Materialising these models as tables means the cleaned data is stored in the database and can be reused by downstream models.
- Marts: These models combine and transform the staging data into final, business-ready tables, such as `claims_summary`  

Using table materialisation means dbt creates or rebuilds the tables when the models are run, rather than executing the underlying SQL every time a downstream query accesses them.


The `profiles.yml` file defines the PostgreSQL connection settings used by dbt. It specifies the database host, port, username, password, database name and target schema.

For security, database credentials are retrieved from environment variables rather than being hardcoded into the configuration file.  

Configuration:
- insurecraft	Profile name, matching the profile: insurecraft setting in `dbt_project.yml`.
- target: dev	Specifies that dbt should use the development connection.
- outputs	Defines the available database connection configurations.
- type: postgres	Identifies PostgreSQL as the database platform.
- host	Retrieves the PostgreSQL server address from `INSURECRAFT_DB_HOST`.
- port	Retrieves the database port from `INSURECRAFT_DB_PORT`, defaulting to `5432` if not provided. `as_number` converts it into a numeric value.
- user	Retrieves the database username from `INSURECRAFT_DB_USER`.
- password	Retrieves the database password from `INSURECRAFT_DB_PASSWORD`.
- dbname	Retrieves the PostgreSQL database name from `INSURECRAFT_DB_NAME`.
- schema	Retrieves the target schema from `TARGET_SCHEMA`, determining where dbt creates its tables.
- role	Retrieves the PostgreSQL role from `INSURECRAFT_DB_ROLE`, defaulting to `insurecraft_learner`.
- threads: 4	Allows dbt to execute up to four model operations concurrently, where dependencies permit.

The configuration uses Jinja `env_var()` function to retrieve connection details from environment variables.

### .dbtignore

This file is used to ensure that dbt build does not attempt to use files it cannot, solves the issue of `.ipynb` checkpoints breaking the build process

## macros
### normalise_postcode

The `normalise_postcode.sql` macro standardises postcodes by converting them to uppercase, removing whitespace, reinserting the standard space before the final three characters, and validating the resulting format.

Invalid or blank postcodes return `NULL`, preventing incorrectly formatted postcodes from being passed into downstream models.

`{% macro normalise_postcode(column) -%}`
- `{% macro %}` declares a reusable dbt macro.
- `normalise_postcode` is the macro name.
- column is the input argument, allowing the macro to work with different column names.
- `-%}` controls whitespace in the generated SQL.

Works the same as the transformation that cleans the postcodes in ETL pipeline. 
It removes whitespace characters, uses upper to turn all postcodes to uppercase.
It checks the postcode is of the correct lengths of between 5 and 7 characters long.
The space also gets reinserted into the correct position.
If the postcode passes both the length and format checks, the macro returns the standardised postcode.
If it fails either check, the SQL CASE statement returns NULL because no ELSE condition is specified.

This macro is used in `stg_policyholders.sql` as part of staging transformation before the data is used downstream.

### tidy.sql
The `tidy.sql` macro is for general purpose text cleaning, used for removing whitespace and blank values, while leaving null values alone.

# Staging models
## _staging.yml

The `_staging.yml` file provides documentation and data quality testing for the four staging models:
- `stg_claims`
- `stg_claim_payments`
- `stg_policyholders`
- `stg_postcodes`
It uses dbt's YAML configuration to define column descriptions and tests, helping identify duplicate records, missing values and relationships between datasets.

### stg_claims staging tests
The models section lists the dbt models that this YAML file documents and tests.
Each name must match the corresponding SQL model filename, for example, `stg_claims` refers to `stg_claims.sql`.
The description explains the purpose of the model.

These tests ensure that the `claim_id` column satisfies two conditions:
`unique` Ensures each claim has a unique identifier, preventing duplicate claims.
`not_null` Ensures every claim has an identifier.
If either test fails, dbt reports a data quality failure.


The `policy_id` test is particularly important because `claims` and `policyholders` are related datasets.
The relationship test checks whether the `policy_id` values in `stg_claims` exist in the `policy_id` column of `stg_policyholders`.

- relationships: Checks whether values in one column exist in another model.
- to: Identifies the model being checked against, in this case `stg_policyholders`.
- field: Specifies the column to match against, `policy_id`.
- severity: warn: Reports unmatched policy IDs as warnings rather than failing the entire dbt build.

The missing policyholder records are a known data quality issue from the initial export. Rather than stopping the entire pipeline, dbt reports the problem while allowing the remaining transformations to continue.

This makes it possible to monitor data quality without unnecessarily preventing the production tables from being rebuilt.
dbt relationship tests generally exclude NULL values in the column being tested. The test identifies non-NULL policy IDs that cannot be matched to a policyholder.

### stg_claim_payments staging tests
The tests ensure that every payment has a unique, non-NULL payment_id.

This is important because payment records are aggregated later in the pipeline to calculate:
- total_paid: Total payment amount per claim.
- payment_count: Number of payments associated with each claim.
Duplicate payment records could otherwise result in inflated payment totals.

### stg_policyholders staging tests
The tests ensure that every policyholder record has a unique, non-NULL policy_id.
This is important because stg_policyholders is joined to stg_claims using policy_id when building the final claims summary.

### stg_postcodes staging tests
The tests ensure that every postcode record has a unique, non-NULL postcode.
This is important because postcode data is used to enrich claims with geographical information, including:
- Region
- Local authority
- Latitude
- Longitude
Ensuring postcode uniqueness helps prevent unintended row duplication when joining postcode data to policyholders.

## _sources.yml
`_sources.yml` file declares the raw PostgreSQL tables loaded by the Airflow extract-and-load tasks.
Rather than hardcoding raw table names and schemas in SQL models, dbt uses source definitions to identify and reference the original datasets.
The file also describes the purpose of each raw table, making it easier to understand where the staging data originates.

## stg_claim_payments
The `stg_claim_payments` model reads payment records from the `raw_claim_payments` source table and prepares them for use in the final `claims_summary`.
It removes duplicate records using `distinct`, converts payment amounts and dates into appropriate data types, and excludes records with missing payment amounts. 

## stg_claims
The `stg_claims` model takes the raw claims data loaded into PostgreSQL and applies a series of cleaning and standardisation steps.

It removes exact duplicate records, converts date columns into the correct data types, standardises peril and claim status values, and filters out records that do not meet the required data quality conditions. Uses the `tidy` macro for both `peril` and `status` before standardising both to correct field.

## stg_policyholders
The `stg_policyholders` model reads the raw `policyholder` data from PostgreSQL and applies several transformations:
- Standardises product categories.
- Normalises UK postcodes using a reusable dbt macro.
- Removes duplicate policyholder records, retaining the first record for each policy ID.

This uses your reusable `tidy()` macro and a SQL `CASE` statement to standardise the product categories.
Retains the policyholder's unique policy identifier. This is particularly important because `policy_id` is used to join `policyholder` records to claims in the final `claims_summary` model.

## stg_postcodes
The `stg_postcodes` model retrieves raw postcode lookup records from PostgreSQL and prepares them for further geographical fields.
It ensures there is one record per postcode, handles missing regional information, renames columns to make their purpose clearer and converts latitude and longitude into appropriate numeric data types.

# Marts
## _marts.yml
The `_marts.yml` ensures that `claim_summary` has columns with correct field. 
- `claim_id` is tested to ensure it is unique and not null
- `policy_ref`is tested to ensure it is not null
- `product` is tested to only accept values `['Buildings', 'Contents', 'Buildings & Contents']`
- `peril` is tested to only accept values `['Fire', 'Flood', 'Theft', 'Storm', 'Accidental damage', 'Subsidence', 'Escape of water']`
- `status` is tested to only accept values `['Open', 'Declined', 'Settled', 'Closed', 'Reopened']`
- `total_paid` is tested to ensure it is not null.

## claims_summary.sql
`claims_summary.sql` is the final dbt model that combines the cleaned staging tables into one production-ready claims table. Joins and aggregation takes place here.

It recreates the output of the Week 3 Python ETL transformation, but instead of transforming the data in Python, the SQL transformations are executed directly inside PostgreSQL.
The model brings together:
- Cleaned `claims` from `stg_claims`.
- Policyholder information from `stg_policyholders`.
- Payment `totals` from `stg_claim_payments`.
- Geographic information from `stg_postcodes`.

The result is one row per valid claim, enriched with policyholder, payment and postcode information, alongside calculated fields such as `policy_ref`, `days_to_report` and `days_open`.

`payment_summary` summarises payment records so that each claim has a single row containing its payment totals.
- `ref('stg_claim_payments')` references the cleaned payments staging model.
- `SUM(amount)` calculates the total amount paid for each claim.
- `COUNT(amount)` counts the number of payment records for each claim.
- `GROUP BY claim_id` groups all payment records belonging to the same claim.

`claims_with_details` joins the staging tables together. 
- `stg_policyholders` inner joins onto `stg_claims` on `policy_id`. Inner join is to remove missing ids.
- `payment_summary` left joins onto `stg_claims` on `claim_id`. This is to keep claims with no payment records.
- `stg_postcodes` left joins onto `stg_claims` on `postcode`. This is to keep claims without postcode information.
- `WHERE reported_date::date >= loss_date::date` makes sure that the reported dates are greater then loss dates as it would not be valid the other way round.

After joining the staging models, the final SELECT determines which columns appear in the finished `claims_summary` table. With `policy_ref` salted the same exact way as the ETL pipeline to ensure consistent reconciliation. The `days_to_report` column calculates the days taken for a report to be made from the loss date. 
The final case statement makes sure that when status is considered a condition of closed `('Closed', 'Settled','Declined')` and has a closed date, that date is used. Otherwise, the `as_of_date` in the `dbt_project.yml` is used as an end date, to calculate how long a case has been opened.

# assert_no_negative_durations.sql
Ensures `claim_summary` does not have any claims that have the `days_open` to be less then 0. This is why `claims_with_details` in `claims_summary` has the `WHERE reported_date::date >= loss_date::date` clause to ensure this test passes.