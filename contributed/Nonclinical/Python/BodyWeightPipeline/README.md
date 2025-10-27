# Body Weight Analysis Data Pipeline

This Python module replicates the data loading, enrichment, processing, and transformation logic from the R Shiny body weight analysis application located at `contributed/Nonclinical/R/BGapp/app.R`.

## Purpose

This module extracts the **data pipeline only** from the R Shiny application - it does not include any UI components or visualization code. The output is clean, processed pandas DataFrames that can be used by downstream systems, visualization layers, or Apache Airflow workflows.

## Features

The module provides the following functionality:

1. **Data Loading**: Load SEND data from XPT files (local or GitHub) or CSV files
2. **Data Enrichment**: Merge demographic and treatment information from multiple SEND domains (equivalent to `groupSEND()` in R)
3. **Data Processing**: Filter data by test article, sex, recovery status, and TK status
4. **Percent Change Calculation**: Calculate percent change from day 1 body weight
5. **Weight Gain Calculation**: Calculate body weight gains across specified intervals

## Installation

```bash
pip install -r requirements.txt
```

## Usage

### Basic Example

```python
from body_weight_pipeline import (
    load_xpt_files,
    group_send,
    process_data,
    calculate_percent_change,
    calculate_weight_gain
)

# Load SEND data from local XPT files
data_path = "path/to/send/data"
dataset = load_xpt_files(data_path)

# Enrich the body weight domain with demographic and treatment info
enriched_bw = group_send(dataset, 'bw')

# Filter data
filtered_data = process_data(
    enriched_bw,
    test_articles=['Test Article 1'],
    sex='Both',
    recovery='Main Study Group',
    include_tk='Both (pooled)'
)

# Calculate percent change from day 1
percent_change_data = calculate_percent_change(filtered_data, xaxis='BWDY')

# Calculate weight gain over 7-day intervals
weight_gain_data = calculate_weight_gain(filtered_data, interval=7, xaxis='BWDY')
```

### Loading Data from GitHub

```python
from body_weight_pipeline import load_github_xpt_files

# Load from PhUSE GitHub repository
dataset = load_github_xpt_files(
    study_dir='data/send/PDS/Xpt',
    github_repo='phuse-org/phuse-scripts'
)
```

### Loading CSV Files

```python
from body_weight_pipeline import load_csv_files

# Load from local CSV files
dataset = load_csv_files("path/to/csv/data")
```

## Function Reference

### Data Loading Functions

#### `load_xpt_files(path, domains_of_interest=None)`
Load SEND data from local XPT files.

**Parameters:**
- `path` (str): Path to directory containing XPT files
- `domains_of_interest` (list, optional): List of domain names to load (e.g., ['dm', 'ex', 'bw'])

**Returns:** Dictionary of DataFrames keyed by domain name

#### `load_github_xpt_files(study_dir, github_repo, domains_of_interest=None, ...)`
Load SEND data from GitHub repository.

**Parameters:**
- `study_dir` (str): Path to study directory within the GitHub repository
- `github_repo` (str): GitHub repository in format 'owner/repo'
- `domains_of_interest` (list, optional): List of domain names to load

**Returns:** Dictionary of DataFrames keyed by domain name

#### `load_csv_files(path, domains_of_interest=None)`
Load SEND data from local CSV files.

**Parameters:**
- `path` (str): Path to directory containing CSV files
- `domains_of_interest` (list, optional): List of domain names to load

**Returns:** Dictionary of DataFrames keyed by domain name

### Data Enrichment Function

#### `group_send(dataset, target_domain, dm_fields=None, ex_fields=None, tx_params=None)`
Merge demographic and treatment data into the target SEND domain.

**Parameters:**
- `dataset` (dict): Dictionary of DataFrames containing SEND domains
- `target_domain` (str): Name of the target domain to enrich (e.g., 'bw')
- `dm_fields` (list, optional): Fields to merge from DM domain
- `ex_fields` (list, optional): Fields to merge from EX domain
- `tx_params` (list, optional): Parameters to extract from TX domain

**Returns:** Enriched DataFrame with columns including:
- Sex, Treatment, TreatmentDose, Dose
- RecoveryStatus, InterimStatus
- Disposition, TKstatus

**Required SEND domains:**
- dm (demographics)
- ex (exposure)
- tx (trial parameters)
- pp (pharmacokinetics)
- ta (trial arms) or se (subject elements)
- ds (disposition)

### Data Processing Function

#### `process_data(grouped_data, test_articles=None, sex='Both', recovery='Main Study Group', include_tk='Both (pooled)')`
Process and filter SEND data based on various criteria.

**Parameters:**
- `grouped_data` (DataFrame): Data enriched by group_send()
- `test_articles` (list, optional): List of test articles to include
- `sex` (str): 'Male', 'Female', 'Both', or 'Both (split)'
- `recovery` (str): 'Main Study Group', 'Recovery Group', or 'Both (split)'
- `include_tk` (str): 'No TK', 'TK only', 'Both (pooled)', or 'Both (split)'

**Returns:** Filtered DataFrame with Group column

### Data Transformation Functions

#### `calculate_percent_change(data, xaxis='BWDY')`
Calculate percent change from day 1 body weight.

**Formula:** `BWPDIFF = 100 * ((current_weight - day1_weight) / day1_weight)`

**Parameters:**
- `data` (DataFrame): Processed data with body weight measurements
- `xaxis` (str): Column name for x-axis ('BWDY' or 'VISITDY')

**Returns:** DataFrame with BWPDIFF column

#### `calculate_weight_gain(data, interval=7, xaxis='BWDY')`
Calculate body weight gain across specified intervals.

**Parameters:**
- `data` (DataFrame): Processed data with body weight measurements
- `interval` (int): Minimum days between measurements for calculating gain
- `xaxis` (str): Column name for x-axis ('BWDY' or 'VISITDY')

**Returns:** DataFrame with BGSTRESN column (NA values removed)

## Data Structure

### SEND Domains
The module works with SEND (Standard for Exchange of Nonclinical Data) domains:

- **dm**: Demographics (subject information)
- **ex**: Exposure (dosing information)
- **tx**: Trial parameters
- **bw**: Body weight measurements
- **pp**: Pharmacokinetics (for TK status)
- **ta**: Trial arms (for recovery status)
- **se**: Subject elements (alternative for recovery status)
- **ds**: Disposition

### Key Columns
After enrichment with `group_send()`, the data includes:

- **Sex**: Subject sex (from SEX column)
- **Treatment**: Treatment description
- **Dose**: Dose level with units
- **TreatmentDose**: Combined treatment and dose
- **RecoveryStatus**: Boolean indicating recovery group
- **InterimStatus**: Boolean indicating interim sacrifice
- **TKstatus**: Boolean indicating toxicokinetics sampling
- **Disposition**: Subject disposition
- **BWSTRESN**: Body weight measurement (numeric)
- **BWDY**: Study day of body weight measurement
- **USUBJID**: Unique subject identifier

## Mapping from R Code

This module replicates the following sections of the R Shiny application:

| R Function/Section | Python Function | Lines in R Code |
|-------------------|-----------------|-----------------|
| `load.xpt.files()` | `load_xpt_files()` | Functions.R:109-128 |
| `load.GitHub.xpt.files()` | `load_github_xpt_files()` | Functions.R:68-105 |
| `load.csv.files()` | `load_csv_files()` | Functions.R:131-149 |
| `groupSEND()` | `group_send()` | groupSEND.R:19-290 |
| `processData()` | `process_data()` | app.R:168-246 |
| `prepBWdiffPlot()` | `calculate_percent_change()` | app.R:262-298 |
| `prepBGplot()` | `calculate_weight_gain()` | app.R:300-348 |

## Notes

- All column names are converted to uppercase to match R behavior
- Missing values are handled using pandas `np.nan`
- The module preserves the R logic for filtering and calculations
- Group columns are created for split analyses (by sex, recovery, TK status)

## References

- Original R Shiny Application: `contributed/Nonclinical/R/BGapp/app.R`
- R Utility Functions: `contributed/Nonclinical/R/Functions/Functions.R`
- R groupSEND Function: `contributed/Nonclinical/R/Functions/groupSEND.R`

## Author

Converted from R to Python by Devin AI (@taylor-curran)
Original R code by PhUSE SEND team
