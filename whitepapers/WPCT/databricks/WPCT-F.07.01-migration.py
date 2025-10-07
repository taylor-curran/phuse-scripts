



dbutils.widgets.text("dataset", "ADLBC", "Dataset Name")
dbutils.widgets.text("parameters", "ALB", "Parameters (comma-separated)")
dbutils.widgets.text("visits", "0,2,4,6", "Visits (comma-separated)")
dbutils.widgets.text("treatment_var", "trtp_short", "Treatment Variable")
dbutils.widgets.text("treatment_num_var", "trtpn", "Treatment Number Variable")
dbutils.widgets.text("measure_var", "aval", "Measurement Variable")
dbutils.widgets.text("low_var", "a1lo", "Lower Reference Limit Variable")
dbutils.widgets.text("high_var", "a1hi", "Upper Reference Limit Variable")
dbutils.widgets.text("population_flag", "saffl", "Population Flag Variable")
dbutils.widgets.text("analysis_flag", "anl01fl", "Analysis Flag Variable")
dbutils.widgets.dropdown("ref_lines", "UNIFORM", ["NONE", "UNIFORM", "NARROW", "ALL"], "Reference Lines Type")
dbutils.widgets.text("max_boxes_per_page", "20", "Max Boxes Per Page")




from pyspark.sql import functions as F
from pyspark.sql.types import StringType, DoubleType
from typing import Dict, List, Tuple, Optional
import math






def labels_from_var(df, code_col: str, label_col: str) -> Dict[str, str]:
    """
    Extract unique parameter codes and their labels.
    
    SAS Equivalent: %util_labels_from_var macro (util_labels_from_var.sas)
    
    Args:
        df: PySpark DataFrame containing the data
        code_col: Column name containing parameter codes (e.g., 'paramcd')
        label_col: Column name containing parameter labels (e.g., 'param')
    
    Returns:
        Dictionary mapping parameter codes to their labels
    """
    param_df = df.select(code_col, label_col).distinct()
    param_dict = {row[code_col]: row[label_col] for row in param_df.collect()}
    return param_dict




def count_unique_values(df, column: str) -> int:
    """
    Count distinct values in a column.
    
    SAS Equivalent: %util_count_unique_values macro (util_count_unique_values.sas)
    
    Args:
        df: PySpark DataFrame containing the data
        column: Column name to count distinct values
    
    Returns:
        Count of distinct values in the column
    """
    return df.select(column).distinct().count()




def get_reference_lines(df, low_var: str, high_var: str, ref_lines_type: str = "UNIFORM") -> List[float]:
    """
    Calculate normal range reference lines.
    
    SAS Equivalent: %util_get_reference_lines macro (util_get_reference_lines.sas)
    
    Args:
        df: PySpark DataFrame containing the data
        low_var: Column name for lower limit of normal range
        high_var: Column name for upper limit of normal range
        ref_lines_type: Type of reference lines to generate:
            - "NONE": No reference lines
            - "UNIFORM": Only plot reference lines if uniform for all observations
            - "NARROW": Display only the narrow normal limits (max LOW, min HIGH)
            - "ALL": Display all reference lines (discouraged)
    
    Returns:
        List of reference line values
    """
    if ref_lines_type == "NONE":
        return []
    
    if ref_lines_type in ["UNIFORM", "NARROW", "ALL"]:
        low_values = [row[0] for row in df.select(low_var).distinct().filter(F.col(low_var).isNotNull()).collect()]
        high_values = [row[0] for row in df.select(high_var).distinct().filter(F.col(high_var).isNotNull()).collect()]
        
        ref_lines = []
        if ref_lines_type == "UNIFORM":
            if len(low_values) == 1:
                ref_lines.append(low_values[0])
            if len(high_values) == 1:
                ref_lines.append(high_values[0])
        elif ref_lines_type == "NARROW":
            if low_values:
                ref_lines.append(max(low_values))
            if high_values:
                ref_lines.append(min(high_values))
        elif ref_lines_type == "ALL":
            ref_lines.extend(low_values + high_values)
        
        return sorted(list(set(ref_lines)))
    
    return []




def get_var_min_max(df, var: str, extra_values: Optional[List[float]] = None) -> Tuple[float, float]:
    """
    Determine axis ranges based on data and reference lines.
    
    SAS Equivalent: %util_get_var_min_max macro (util_get_var_min_max.sas)
    
    Args:
        df: PySpark DataFrame containing the data
        var: Column name for the measurement variable
        extra_values: Additional values (like reference lines) to consider
    
    Returns:
        Tuple of (min_value, max_value) for axis range
    """
    stats = df.select(
        F.min(var).alias("min_val"),
        F.max(var).alias("max_val")
    ).collect()[0]
    
    min_val = stats["min_val"]
    max_val = stats["max_val"]
    
    if extra_values:
        all_values = [min_val, max_val] + extra_values
        min_val = min(v for v in all_values if v is not None)
        max_val = max(v for v in all_values if v is not None)
    
    range_val = max_val - min_val
    padding = range_val * 0.05
    
    return (min_val - padding, max_val + padding)




def value_format(df, var: str) -> Dict[str, str]:
    """
    Format statistical values for display with appropriate precision.
    
    SAS Equivalent: %util_value_format macro (util_value_format.sas)
    
    The original SAS macro determines precision based on data:
    - MEAN gets 1 extra decimal
    - STD DEV gets 2 extra decimals
    
    Args:
        df: PySpark DataFrame containing the data
        var: Column name for the measurement variable
    
    Returns:
        Dictionary with format strings for different statistics
    """
    numeric_data = df.select(var).filter(F.col(var).isNotNull())
    
    if numeric_data.count() == 0:
        return {
            "mean": "%.1f",
            "std": "%.2f",
            "median": "%.1f",
            "q1": "%.1f",
            "q3": "%.1f"
        }
    
    sample_values = [row[0] for row in numeric_data.limit(100).collect()]
    has_decimals = any(isinstance(val, float) and val != int(val) for val in sample_values)
    
    if has_decimals:
        return {
            "mean": "%.1f",
            "std": "%.2f",
            "median": "%.1f",
            "q1": "%.1f",
            "q3": "%.1f"
        }
    else:
        return {
            "mean": "%.0f",
            "std": "%.1f",
            "median": "%.0f",
            "q1": "%.0f",
            "q3": "%.0f"
        }




def boxplot_block_ranges(df, block_var: str, cat_vars: List[str], max_boxes: int = 20) -> List[str]:
    """
    Paginate visits for multiple plot pages.
    
    SAS Equivalent: %util_boxplot_block_ranges macro (util_boxplot_block_ranges.sas)
    
    The original SAS implementation creates pages to limit the number of boxes per page,
    where each combination of block_var and cat_vars creates one box.
    
    Args:
        df: PySpark DataFrame containing the data
        block_var: Column name for the block variable (e.g., 'avisitn')
        cat_vars: List of category variables (e.g., ['trtpn'])
        max_boxes: Maximum number of boxes per page
    
    Returns:
        List of filter expressions for each page
    """
    block_values = sorted([row[0] for row in df.select(block_var).distinct().collect()])
    
    cat_counts = {}
    for block_val in block_values:
        cat_count = df.filter(F.col(block_var) == block_val).select(*cat_vars).distinct().count()
        cat_counts[block_val] = cat_count
    
    pages = []
    current_page = []
    current_boxes = 0
    
    for block_val in block_values:
        block_boxes = cat_counts[block_val]
        
        if current_boxes + block_boxes > max_boxes and current_page:
            pages.append(current_page)
            current_page = [block_val]
            current_boxes = block_boxes
        else:
            current_page.append(block_val)
            current_boxes += block_boxes
    
    if current_page:
        pages.append(current_page)
    
    filter_expressions = []
    for page in pages:
        expr = f"{block_var} IN ({', '.join(str(val) for val in page)})"
        filter_expressions.append(expr)
    
    return filter_expressions




def axis_order(min_val: float, max_val: float) -> Tuple[float, float, float]:
    """
    Calculate axis tick intervals for plotting.
    
    SAS Equivalent: %util_axis_order macro (util_axis_order.sas)
    
    Args:
        min_val: Minimum value for the axis
        max_val: Maximum value for the axis
    
    Returns:
        Tuple of (min_val_rounded, max_val_rounded, tick_interval)
    """
    range_val = max_val - min_val
    
    if range_val <= 1:
        tick_interval = 0.1
    elif range_val <= 5:
        tick_interval = 0.5
    elif range_val <= 10:
        tick_interval = 1
    elif range_val <= 50:
        tick_interval = 5
    elif range_val <= 100:
        tick_interval = 10
    elif range_val <= 500:
        tick_interval = 50
    else:
        tick_interval = 100
    
    min_val_rounded = math.floor(min_val / tick_interval) * tick_interval
    max_val_rounded = math.ceil(max_val / tick_interval) * tick_interval
    
    return (min_val_rounded, max_val_rounded, tick_interval)




def filter_and_preprocess(input_df):
    """
    Filter dataset and create outlier detection.
    
    SAS Equivalent: Lines 171-181 and 217-227 in WPCT-F.07.01.sas
    
    This function performs:
    1. Data filtering based on parameters, visits, and flags
    2. Treatment abbreviation creation
    3. Outlier detection based on normal range limits
    
    Args:
        input_df: Input PySpark DataFrame (assumed to be provided)
    
    Returns:
        Preprocessed DataFrame with outliers marked
    """
    params = [p.strip() for p in dbutils.widgets.get("parameters").split(",")]
    visits = [int(v.strip()) for v in dbutils.widgets.get("visits").split(",")]
    p_fl = dbutils.widgets.get("population_flag")
    a_fl = dbutils.widgets.get("analysis_flag")
    m_var = dbutils.widgets.get("measure_var")
    lo_var = dbutils.widgets.get("low_var")
    hi_var = dbutils.widgets.get("high_var")
    
    filtered_df = input_df.filter(
        (F.col("paramcd").isin(params)) &
        (F.col("avisitn").isin(visits)) &
        (F.col(p_fl) == "Y") &
        (F.col(a_fl) == "Y")
    )
    
    def abbreviate_treatment(trt_num):
        if trt_num == 0:
            return "P"
        elif trt_num == 54:
            return "X-high"
        elif trt_num == 81:
            return "X-low"
        else:
            return "UNEXPECTED"
    
    abbrev_udf = F.udf(abbreviate_treatment, StringType())
    tn_var = dbutils.widgets.get("treatment_num_var")
    t_var = dbutils.widgets.get("treatment_var")
    
    processed_df = filtered_df.withColumn(t_var, abbrev_udf(F.col(tn_var)))
    
    outlier_df = processed_df.withColumn(
        f"{m_var}_outlier",
        F.when(
            (F.col(m_var).isNotNull() & F.col(lo_var).isNotNull() & (F.col(m_var) < F.col(lo_var))) |
            (F.col(m_var).isNotNull() & F.col(hi_var).isNotNull() & (F.col(m_var) > F.col(hi_var))),
            F.col(m_var)
        ).otherwise(None)
    )
    
    return outlier_df




def calculate_statistics(df):
    """
    Calculate summary statistics.
    
    SAS Equivalent: PROC SUMMARY (lines 320-326 in WPCT-F.07.01.sas)
    
    Calculates: n, mean, std, median, min, max, q1, q3
    
    Args:
        df: PySpark DataFrame containing the data for one timepoint
    
    Returns:
        DataFrame with calculated statistics grouped by visit and treatment
    """
    m_var = dbutils.widgets.get("measure_var")
    t_var = dbutils.widgets.get("treatment_var")
    tn_var = dbutils.widgets.get("treatment_num_var")
    
    stats_df = df.groupBy("avisitn", tn_var, "avisit", t_var).agg(
        F.count(m_var).alias("n"),
        F.mean(m_var).alias("mean"),
        F.stddev(m_var).alias("std"),
        F.expr(f"percentile_approx({m_var}, 0.5)").alias("median"),
        F.min(m_var).alias("datamin"),
        F.max(m_var).alias("datamax"),
        F.expr(f"percentile_approx({m_var}, 0.25)").alias("q1"),
        F.expr(f"percentile_approx({m_var}, 0.75)").alias("q3")
    )
    
    return stats_df




def process_boxplot_data(input_df):
    """
    Main processing loop for each parameter and timepoint.
    
    SAS Equivalent: Nested macro loops (lines 270-411 in WPCT-F.07.01.sas)
    
    This function implements the three-level loop structure:
    - LOOP 1: Process each parameter
    - LOOP 2: Process each timepoint for the parameter
    - LOOP 3: Process each page of visits (pagination)
    
    Args:
        input_df: Input PySpark DataFrame (assumed to be provided)
    
    Returns:
        None - Saves output DataFrames to Delta tables
    """
    print("Starting data preprocessing...")
    css_anadata = filter_and_preprocess(input_df)
    
    paramcd_labels = labels_from_var(css_anadata, "paramcd", "param")
    print(f"Found {len(paramcd_labels)} parameters to process")
    
    for param_code, param_label in paramcd_labels.items():
        print(f"\n{'='*80}")
        print(f"LOOP 1: Processing parameter: {param_code} - {param_label}")
        print(f"{'='*80}")
        
        css_nextparam = css_anadata.filter(F.col("paramcd") == param_code)
        
        atptn_labels = labels_from_var(css_nextparam, "atptn", "atpt")
        print(f"Found {len(atptn_labels)} timepoints for parameter {param_code}")
        
        lo_var = dbutils.widgets.get("low_var")
        hi_var = dbutils.widgets.get("high_var")
        ref_type = dbutils.widgets.get("ref_lines")
        nxt_reflines = get_reference_lines(css_nextparam, lo_var, hi_var, ref_type)
        print(f"Reference lines: {nxt_reflines}")
        
        for tp_num, tp_label in atptn_labels.items():
            print(f"\n  {'-'*76}")
            print(f"  LOOP 2: Processing timepoint: {tp_num} - {tp_label}")
            print(f"  {'-'*76}")
            
            tn_var = dbutils.widgets.get("treatment_num_var")
            css_nexttimept = css_nextparam.filter(
                F.col("atptn") == tp_num
            ).orderBy("avisitn", tn_var)
            
            m_var = dbutils.widgets.get("measure_var")
            aval_min, aval_max = get_var_min_max(css_nexttimept, m_var, nxt_reflines)
            print(f"  Y-axis range: [{aval_min:.2f}, {aval_max:.2f}]")
            
            visn = count_unique_values(css_nexttimept, "avisitn")
            print(f"  Number of visits: {visn}")
            
            formats = value_format(css_nexttimept, m_var)
            print(f"  Value formats: {formats}")
            
            max_boxes = int(dbutils.widgets.get("max_boxes_per_page"))
            block_ranges = boxplot_block_ranges(css_nexttimept, "avisitn", [tn_var], max_boxes)
            print(f"  Number of pages: {len(block_ranges)}")
            
            css_stats = calculate_statistics(css_nexttimept)
            
            print(f"  Calculated statistics - {css_stats.count()} rows")
            
            t_var = dbutils.widgets.get("treatment_var")
            
            data_cols = ["avisitn", "avisit", tn_var, t_var, m_var, f"{m_var}_outlier"]
            css_data_subset = css_nexttimept.select(*data_cols)
            
            stats_cols_for_union = ["avisitn", "avisit", tn_var, t_var]
            css_stats_subset = css_stats.select(
                *stats_cols_for_union,
                F.lit(None).cast(DoubleType()).alias(m_var),
                F.lit(None).cast(DoubleType()).alias(f"{m_var}_outlier")
            )
            
            css_plot = css_data_subset.unionByName(css_stats_subset)
            
            axis_min, axis_max, axis_incr = axis_order(aval_min, aval_max)
            print(f"  Axis settings: min={axis_min}, max={axis_max}, increment={axis_incr}")
            
            output_dir = f"/tmp/wpct_output/param_{param_code}/tp_{tp_num}"
            
            print(f"  Saving data to {output_dir}/data")
            css_nexttimept.write.mode("overwrite").format("delta").save(f"{output_dir}/data")
            
            print(f"  Saving statistics to {output_dir}/stats")
            css_stats.write.mode("overwrite").format("delta").save(f"{output_dir}/stats")
            
            print(f"  Saving plot data to {output_dir}/plot_data")
            css_plot.write.mode("overwrite").format("delta").save(f"{output_dir}/plot_data")
            
            metadata = {
                "parameter_code": param_code,
                "parameter_label": param_label,
                "timepoint_num": int(tp_num),
                "timepoint_label": tp_label,
                "reference_lines": nxt_reflines,
                "axis_min": float(axis_min),
                "axis_max": float(axis_max),
                "axis_increment": float(axis_incr),
                "block_ranges": block_ranges,
                "value_formats": formats,
                "num_visits": visn
            }
            
            import json
            metadata_path = f"{output_dir}/metadata.json"
            dbutils.fs.put(metadata_path, json.dumps(metadata, indent=2), overwrite=True)
            print(f"  Saved metadata to {metadata_path}")
    
    print(f"\n{'='*80}")
    print("Processing complete!")
    print(f"{'='*80}")
