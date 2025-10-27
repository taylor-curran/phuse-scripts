"""
Body Weight Analysis Data Pipeline

This module replicates the data loading, enrichment, processing, and transformation
logic from the R Shiny body weight analysis application located at:
contributed/Nonclinical/R/BGapp/app.R

The pipeline includes:
1. Data loading from XPT or CSV files
2. Data enrichment (groupSEND equivalent) 
3. Data processing and filtering
4. Percent change calculations
5. Weight gain calculations
"""

import os
import re
import glob
from typing import Dict, List, Optional, Union
import warnings

import pandas as pd
import numpy as np
import pyreadstat
import requests


def load_xpt_files(
    path: str,
    domains_of_interest: Optional[List[str]] = None
) -> Dict[str, pd.DataFrame]:
    """
    Load SEND data from local XPT files.
    
    Equivalent to load.xpt.files() in Functions.R (lines 109-128).
    
    Parameters
    ----------
    path : str
        Path to directory containing XPT files
    domains_of_interest : list of str, optional
        List of domain names to load (e.g., ['dm', 'ex', 'bw']).
        If None, loads all XPT files in the directory.
    
    Returns
    -------
    dict
        Dictionary of DataFrames keyed by domain name (lowercase)
    """
    xpt_pattern = os.path.join(path, '*.xpt')
    xpt_files = glob.glob(xpt_pattern)
    
    if domains_of_interest is not None:
        domains_of_interest_lower = [d.lower() for d in domains_of_interest]
        xpt_files = [
            f for f in xpt_files
            if os.path.splitext(os.path.basename(f))[0].lower() in domains_of_interest_lower
        ]
    
    dataframes = {}
    for xpt_file in xpt_files:
        domain_name = os.path.splitext(os.path.basename(xpt_file))[0].lower()
        df, meta = pyreadstat.read_xport(xpt_file)
        df.columns = [col.upper() for col in df.columns]
        dataframes[domain_name] = df
    
    return dataframes


def load_github_xpt_files(
    study_dir: str = 'data/send/PDS/Xpt',
    github_repo: str = 'phuse-org/phuse-scripts',
    base_dir_github: str = 'https://github.com/phuse-org/phuse-scripts/raw/master',
    domains_of_interest: Optional[List[str]] = None,
    authenticate: bool = False,
    user: Optional[str] = None,
    password: Optional[str] = None
) -> Dict[str, pd.DataFrame]:
    """
    Load SEND data from GitHub repository XPT files.
    
    Equivalent to load.GitHub.xpt.files() in Functions.R (lines 68-105).
    
    Parameters
    ----------
    study_dir : str
        Path to study directory within the GitHub repository
    github_repo : str
        GitHub repository in format 'owner/repo'
    base_dir_github : str
        Base URL for raw file access
    domains_of_interest : list of str, optional
        List of domain names to load. If provided, automatically includes
        groupSEND required domains (dm, ex, tx, pp, ta, se, ds).
    authenticate : bool
        Whether to use authentication for API requests
    user : str, optional
        GitHub username for authentication
    password : str, optional
        GitHub password/token for authentication
    
    Returns
    -------
    dict
        Dictionary of DataFrames keyed by domain name (lowercase)
    """
    api_url = f'https://api.github.com/repos/{github_repo}/contents/{study_dir}'
    
    if authenticate and user and password:
        response = requests.get(api_url, auth=(user, password))
    else:
        response = requests.get(api_url)
    
    response.raise_for_status()
    contents = response.json()
    
    files = [
        f"{base_dir_github}/{item['path']}"
        for item in contents
        if item['name'].endswith('.xpt')
    ]
    
    if domains_of_interest is not None:
        group_send_domains = ['dm', 'ex', 'tx', 'pp', 'ta', 'se', 'ds']
        domains_of_interest = list(set(group_send_domains + domains_of_interest))
        
        domain_dir = os.path.dirname(files[0]) if files else ''
        domains_of_interest_files = [
            f"{domain_dir}/{domain}.xpt" for domain in domains_of_interest
        ]
        files = [f for f in files if f.lower() in [d.lower() for d in domains_of_interest_files]]
    
    dataframes = {}
    for file_url in files:
        domain_name = os.path.splitext(os.path.basename(file_url))[0].lower()
        
        response = requests.get(file_url)
        response.raise_for_status()
        
        import tempfile
        with tempfile.NamedTemporaryFile(suffix='.xpt', delete=False) as tmp_file:
            tmp_file.write(response.content)
            tmp_path = tmp_file.name
        
        try:
            df, meta = pyreadstat.read_xport(tmp_path)
            df.columns = [col.upper() for col in df.columns]
            dataframes[domain_name] = df
        finally:
            os.unlink(tmp_path)
    
    return dataframes


def load_csv_files(
    path: str,
    domains_of_interest: Optional[List[str]] = None
) -> Dict[str, pd.DataFrame]:
    """
    Load SEND data from local CSV files.
    
    Equivalent to load.csv.files() in Functions.R (lines 131-149).
    
    Parameters
    ----------
    path : str
        Path to directory containing CSV files
    domains_of_interest : list of str, optional
        List of domain names to load (e.g., ['dm', 'ex', 'bw']).
        If None, loads all CSV files in the directory.
    
    Returns
    -------
    dict
        Dictionary of DataFrames keyed by domain name (lowercase)
    """
    csv_pattern = os.path.join(path, '*.csv')
    csv_files = glob.glob(csv_pattern)
    
    if domains_of_interest is not None:
        domains_of_interest_lower = [d.lower() for d in domains_of_interest]
        csv_files = [
            f for f in csv_files
            if os.path.splitext(os.path.basename(f))[0].lower() in domains_of_interest_lower
        ]
    
    dataframes = {}
    for csv_file in csv_files:
        domain_name = os.path.splitext(os.path.basename(csv_file))[0].lower()
        df = pd.read_csv(csv_file)
        dataframes[domain_name] = df
    
    return dataframes


def _get_field_value(df: pd.DataFrame, value_col: str, key_cols: List[str], key_vals: List) -> Optional[str]:
    """Helper function to get a field value based on key column matches."""
    mask = pd.Series([True] * len(df))
    for col, val in zip(key_cols, key_vals):
        mask &= (df[col] == val)
    
    matching_rows = df.loc[mask, value_col]
    if len(matching_rows) == 1:
        return matching_rows.iloc[0]
    elif len(matching_rows) == 0:
        return None
    else:
        return matching_rows.iloc[0]


def group_send(
    dataset: Dict[str, pd.DataFrame],
    target_domain: str,
    dm_fields: Optional[List[str]] = None,
    ex_fields: Optional[List[str]] = None,
    tx_params: Optional[List[str]] = None
) -> pd.DataFrame:
    """
    Merge demographic and treatment data into the target SEND domain.
    
    Equivalent to groupSEND() in groupSEND.R (lines 19-290).
    
    This function enriches the target domain (e.g., 'bw') with information from
    multiple SEND domains including demographics (dm), exposure (ex), trial
    parameters (tx), pharmacokinetics (pp), trial arms (ta) or subject elements (se),
    and disposition (ds).
    
    Parameters
    ----------
    dataset : dict
        Dictionary of DataFrames containing SEND domains
    target_domain : str
        Name of the target domain to enrich (e.g., 'bw')
    dm_fields : list of str, optional
        Fields to merge from DM domain. Default: ['SEX', 'ARMCD', 'SETCD', 'USUBJID']
    ex_fields : list of str, optional
        Fields to merge from EX domain. Default: ['EXTRT', 'EXDOSE', 'EXDOSU']
    tx_params : list of str, optional
        Parameters to extract from TX domain. Default: ['TRTDOS', 'TRTDOSU', 'TKDESC', 'GRPLBL', 'SPGRPCD']
    
    Returns
    -------
    DataFrame
        Enriched DataFrame with demographic and treatment information
    """
    if dm_fields is None:
        dm_fields = ['SEX', 'ARMCD', 'SETCD', 'USUBJID']
    if ex_fields is None:
        ex_fields = ['EXTRT', 'EXDOSE', 'EXDOSU']
    if tx_params is None:
        tx_params = ['TRTDOS', 'TRTDOSU', 'TKDESC', 'GRPLBL', 'SPGRPCD']
    
    required_domains = ['dm', 'ex', 'tx', 'ta', 'ds']
    for domain in required_domains:
        if domain not in dataset:
            raise ValueError(f'SEND dataset does not contain required domain: {domain}')
    
    grouped_data = dataset[target_domain].copy()
    
    if 'USUBJID' not in grouped_data.columns:
        raise ValueError(f'Target domain {target_domain} does not contain USUBJID column')
    
    grouped_data['USUBJID'] = grouped_data['USUBJID'].astype(str)
    subjects = grouped_data['USUBJID'].unique()
    subjects = [s for s in subjects if s != '']
    
    dm_data = dataset['dm'].copy()
    dm_data['USUBJID'] = dm_data['USUBJID'].astype(str)
    grouped_data = grouped_data.merge(dm_data[dm_fields], on='USUBJID', how='left')
    
    ex_data = dataset['ex'].copy()
    ex_data['USUBJID'] = ex_data['USUBJID'].astype(str)
    
    ex_summary = []
    for subject in subjects:
        subject_ex = ex_data[ex_data['USUBJID'] == subject]
        row = {'USUBJID': subject}
        
        for field in ex_fields:
            if field == 'USUBJID':
                continue
            unique_values = subject_ex[field].dropna().unique()
            if len(unique_values) > 1:
                row[field] = '; '.join(str(v) for v in unique_values)
                warnings.warn(f'Multiple values recorded for {field}')
            elif len(unique_values) == 1:
                row[field] = unique_values[0]
            else:
                row[field] = None
        
        ex_summary.append(row)
    
    ex_summary_df = pd.DataFrame(ex_summary)
    grouped_data = grouped_data.merge(ex_summary_df, on='USUBJID', how='left')
    
    tx_data = dataset['tx'].copy()
    setcd_values = tx_data['SETCD'].unique()
    
    tx_summary = []
    for setcd in setcd_values:
        setcd_tx = tx_data[tx_data['SETCD'] == setcd]
        row = {'SETCD': setcd}
        
        set_values = setcd_tx['SET'].unique()
        row['SET'] = set_values[0] if len(set_values) > 0 else None
        
        for param in tx_params:
            if param in tx_data['TXPARMCD'].values:
                val = _get_field_value(tx_data, 'TXVAL', ['SETCD', 'TXPARMCD'], [setcd, param])
                row[param] = val
            else:
                row[param] = None
        
        if 'TCNTRL' in tx_data['TXPARMCD'].values:
            trtdos_val = row.get('TRTDOS')
            try:
                if trtdos_val is not None and float(trtdos_val) == 0:
                    row['TCNTRL'] = _get_field_value(tx_data, 'TXVAL', ['SETCD', 'TXPARMCD'], [setcd, 'TCNTRL'])
                else:
                    row['TCNTRL'] = None
            except (ValueError, TypeError):
                row['TCNTRL'] = None
        else:
            row['TCNTRL'] = None
        
        tx_summary.append(row)
    
    tx_summary_df = pd.DataFrame(tx_summary)
    grouped_data = grouped_data.merge(tx_summary_df, on='SETCD', how='left')
    
    if 'pp' in dataset:
        pp_data = dataset['pp'].copy()
        pp_data['USUBJID'] = pp_data['USUBJID'].astype(str)
        tk_status = pd.DataFrame({
            'USUBJID': subjects,
            'TKstatus': [subj in pp_data['USUBJID'].values for subj in subjects]
        })
        grouped_data = grouped_data.merge(tk_status, on='USUBJID', how='left')
    else:
        grouped_data['TKstatus'] = False
    
    if 'ta' in dataset and dataset['ta'] is not None and len(dataset['ta']) > 0:
        ta_data = dataset['ta'].copy()
        armcd_values = ta_data['ARMCD'].unique()
        
        ta_summary = []
        for armcd in armcd_values:
            armcd_ta = ta_data[ta_data['ARMCD'] == armcd]
            epochs = armcd_ta['EPOCH'].astype(str).str.lower()
            
            has_recovery = epochs.str.contains('recovery', case=False, na=False).any()
            has_interim = epochs.str.contains('interim', case=False, na=False).any()
            
            ta_summary.append({
                'ARMCD': armcd,
                'RecoveryStatus': has_recovery,
                'InterimStatus': has_interim if not has_recovery else False
            })
        
        ta_summary_df = pd.DataFrame(ta_summary)
        grouped_data = grouped_data.merge(ta_summary_df, on='ARMCD', how='left')
    
    elif 'se' in dataset and dataset['se'] is not None and len(dataset['se']) > 0:
        se_data = dataset['se'].copy()
        se_data['USUBJID'] = se_data['USUBJID'].astype(str)
        
        se_summary = []
        for subject in subjects:
            subject_se = se_data[se_data['USUBJID'] == subject]
            if len(subject_se) > 0:
                elements = subject_se['ELEMENT'].astype(str).str.lower()
                has_recovery = elements.str.contains('recovery', case=False, na=False).any()
                has_interim = elements.str.contains('interim', case=False, na=False).any()
                
                se_summary.append({
                    'USUBJID': subject,
                    'RecoveryStatus': has_recovery,
                    'InterimStatus': has_interim if not has_recovery else False
                })
            else:
                se_summary.append({
                    'USUBJID': subject,
                    'RecoveryStatus': False,
                    'InterimStatus': False
                })
        
        se_summary_df = pd.DataFrame(se_summary)
        grouped_data = grouped_data.merge(se_summary_df, on='USUBJID', how='left')
    else:
        grouped_data['RecoveryStatus'] = False
        grouped_data['InterimStatus'] = False
    
    if 'ds' in dataset:
        ds_data = dataset['ds'].copy()
        ds_data['USUBJID'] = ds_data['USUBJID'].astype(str)
        ds_subset = ds_data[ds_data['USUBJID'].isin(subjects)][['USUBJID', 'DSDECOD']].copy()
        ds_subset['Disposition'] = ds_subset['DSDECOD']
        grouped_data = grouped_data.merge(ds_subset[['USUBJID', 'DSDECOD', 'Disposition']], on='USUBJID', how='left')
    
    grouped_data['Sex'] = grouped_data['SEX']
    
    if 'TCNTRL' in grouped_data.columns:
        tcntrl_mask = grouped_data['TCNTRL'].notna()
        if tcntrl_mask.any():
            grouped_data.loc[tcntrl_mask, 'EXTRT'] = grouped_data.loc[tcntrl_mask, 'TCNTRL']
    
    grouped_data['Treatment'] = grouped_data['EXTRT']
    
    drop_columns = ['TCNTRL'] if 'TCNTRL' in grouped_data.columns else []
    
    if 'EXDOSE' in grouped_data.columns and 'TRTDOS' in grouped_data.columns:
        try:
            exdose_numeric = pd.to_numeric(grouped_data['EXDOSE'], errors='coerce')
            trtdos_numeric = pd.to_numeric(grouped_data['TRTDOS'], errors='coerce')
            
            doses_equal = (exdose_numeric == trtdos_numeric) | (exdose_numeric.isna() & trtdos_numeric.isna())
            if doses_equal.all():
                drop_columns.append('TRTDOS')
        except:
            pass
    
    if 'EXDOSE' in grouped_data.columns:
        grouped_data['DoseN'] = grouped_data['EXDOSE']
    
    if 'EXDOSU' in grouped_data.columns and 'TRTDOSU' in grouped_data.columns:
        if grouped_data['EXDOSU'].equals(grouped_data['TRTDOSU']):
            drop_columns.append('TRTDOSU')
    
    if 'EXDOSU' in grouped_data.columns:
        grouped_data['DoseUnit'] = grouped_data['EXDOSU']
    
    if 'DoseN' in grouped_data.columns and 'DoseUnit' in grouped_data.columns:
        grouped_data['Dose'] = grouped_data['DoseN'].astype(str) + ' ' + grouped_data['DoseUnit'].astype(str)
        grouped_data['TreatmentDose'] = grouped_data['Treatment'].astype(str) + ' ' + grouped_data['Dose'].astype(str)
        drop_columns.extend(['DoseN', 'DoseUnit'])
    
    if 'TKDESC' in grouped_data.columns:
        tk_desc_lower = grouped_data['TKDESC'].astype(str).str.lower()
        no_tk_mask = tk_desc_lower.str.contains('no', case=False, na=False)
        grouped_data.loc[no_tk_mask, 'TKstatus'] = False
        grouped_data.loc[~no_tk_mask & grouped_data['TKDESC'].notna(), 'TKstatus'] = True
        drop_columns.append('TKDESC')
    
    drop_columns = [col for col in drop_columns if col in grouped_data.columns]
    if drop_columns:
        grouped_data = grouped_data.drop(columns=drop_columns)
    
    priority_columns = ['SET', 'Treatment', 'TreatmentDose', 'Dose', 'Sex', 
                       'RecoveryStatus', 'InterimStatus', 'Disposition', 'TKstatus']
    existing_priority = [col for col in priority_columns if col in grouped_data.columns]
    other_columns = [col for col in grouped_data.columns if col not in existing_priority]
    grouped_data = grouped_data[existing_priority + other_columns]
    
    return grouped_data


def process_data(
    grouped_data: pd.DataFrame,
    test_articles: Optional[List[str]] = None,
    sex: str = 'Both',
    recovery: str = 'Main Study Group',
    include_tk: str = 'Both (pooled)'
) -> pd.DataFrame:
    """
    Process and filter SEND data based on various criteria.
    
    Equivalent to processData() in app.R (lines 168-246).
    
    Parameters
    ----------
    grouped_data : DataFrame
        Data enriched by group_send()
    test_articles : list of str, optional
        List of test articles to include. If None, includes all.
    sex : str
        Sex filter: 'Male', 'Female', 'Both', or 'Both (split)'
        Default: 'Both'
    recovery : str
        Recovery status filter: 'Main Study Group', 'Recovery Group', or 'Both (split)'
        Default: 'Main Study Group'
    include_tk : str
        TK status filter: 'No TK', 'TK only', 'Both (pooled)', or 'Both (split)'
        Default: 'Both (pooled)'
    
    Returns
    -------
    DataFrame
        Filtered and processed data with Group column
    """
    data = grouped_data.copy()
    
    if 'EXDOSE' in data.columns:
        data['Group'] = data['EXDOSE'].astype(str)
    else:
        data['Group'] = 'Unknown'
    
    if test_articles is not None and 'EXTRT' in data.columns:
        data = data[data['EXTRT'].isin(test_articles)]
    
    if sex in ['Male', 'Female', 'Both (split)'] and 'SEX' in data.columns:
        if sex == 'Male':
            data['Group'] = data['Group'] + ' ' + data['SEX']
            data = data[data['SEX'] == 'M']
        elif sex == 'Female':
            data['Group'] = data['Group'] + ' ' + data['SEX']
            data = data[data['SEX'] == 'F']
        elif sex == 'Both (split)':
            data['Group'] = data['Group'] + ' ' + data['SEX']
    
    if 'RecoveryStatus' in data.columns:
        if recovery == 'Main Study Group':
            data = data[data['RecoveryStatus'] == False]
        elif recovery == 'Recovery Group':
            data = data[data['RecoveryStatus'] == True]
        elif recovery == 'Both (split)':
            data.loc[data['RecoveryStatus'] == True, 'Group'] = data['Group'] + ' Recovery'
    
    if 'TKstatus' in data.columns:
        data['TK'] = data['TKstatus'].apply(lambda x: 'TK' if x else 'No TK')
        
        if include_tk == 'No TK':
            data = data[data['TKstatus'] == False]
        elif include_tk == 'TK only':
            data = data[data['TKstatus'] == True]
        elif include_tk == 'Both (split)':
            data['Group'] = data['Group'] + ' ' + data['TK']
    
    return data


def calculate_percent_change(
    data: pd.DataFrame,
    xaxis: str = 'BWDY'
) -> pd.DataFrame:
    """
    Calculate percent change from day 1 body weight.
    
    Equivalent to prepBWdiffPlot() in app.R (lines 262-298).
    
    Parameters
    ----------
    data : DataFrame
        Processed data with body weight measurements
    xaxis : str
        Column name to use as x-axis for identifying day 1 ('BWDY' or 'VISITDY')
        Default: 'BWDY'
    
    Returns
    -------
    DataFrame
        Data with BWPDIFF column containing percent change from day 1
    """
    result = data.copy()
    result['BWPDIFF'] = np.nan
    
    if 'BWSTRESN' not in result.columns or xaxis not in result.columns or 'USUBJID' not in result.columns:
        return result
    
    for idx, row in result.iterrows():
        subject_id = row['USUBJID']
        
        day_one_data = result[(result[xaxis] == 1) & (result['USUBJID'] == subject_id)]
        
        if len(day_one_data) > 0:
            day_one_weight = day_one_data['BWSTRESN'].iloc[0]
            
            if pd.notna(day_one_weight) and day_one_weight != 0:
                current_weight = row['BWSTRESN']
                if pd.notna(current_weight):
                    percent_diff = 100 * ((current_weight - day_one_weight) / day_one_weight)
                    result.at[idx, 'BWPDIFF'] = percent_diff
    
    return result


def calculate_weight_gain(
    data: pd.DataFrame,
    interval: int = 7,
    xaxis: str = 'BWDY'
) -> pd.DataFrame:
    """
    Calculate body weight gain across specified intervals.
    
    Equivalent to prepBGplot() in app.R (lines 300-348).
    
    Parameters
    ----------
    data : DataFrame
        Processed data with body weight measurements
    interval : int
        Minimum number of days between measurements for calculating gain
        Default: 7
    xaxis : str
        Column name to use as x-axis ('BWDY' or 'VISITDY')
        Default: 'BWDY'
    
    Returns
    -------
    DataFrame
        Data with BGSTRESN column containing body weight gains
        (NA values removed)
    """
    result = data.copy()
    
    if 'BWSTRESN' not in result.columns or xaxis not in result.columns or 'USUBJID' not in result.columns:
        return result
    
    result = result.sort_values(['USUBJID', xaxis])
    result['BGSTRESN'] = np.nan
    
    for subject in result['USUBJID'].unique():
        subject_mask = result['USUBJID'] == subject
        subject_data = result[subject_mask].copy()
        subject_indices = subject_data.index.tolist()
        
        bg_values = []
        interval_counter = 1
        
        for i, idx in enumerate(subject_indices):
            if i == 0:
                bg_values.append(0)
                interval_counter = 1
            else:
                current_day = subject_data.loc[idx, xaxis]
                prev_idx = subject_indices[i - interval_counter]
                prev_day = subject_data.loc[prev_idx, xaxis]
                
                if (current_day - prev_day >= interval) or (current_day == 1):
                    current_weight = subject_data.loc[idx, 'BWSTRESN']
                    prev_weight = subject_data.loc[prev_idx, 'BWSTRESN']
                    
                    if pd.notna(current_weight) and pd.notna(prev_weight):
                        bg_value = current_weight - prev_weight
                        bg_values.append(bg_value)
                    else:
                        bg_values.append(np.nan)
                    
                    interval_counter = 1
                else:
                    bg_values.append(np.nan)
                    interval_counter += 1
        
        result.loc[subject_indices, 'BGSTRESN'] = bg_values
    
    result = result[result['BGSTRESN'].notna()]
    
    return result
