

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import DoubleType, StringType, IntegerType




dbutils.widgets.text("dataset", "ADLBC", "Dataset Name")
dbutils.widgets.text("param_filter", "ALB", "Parameter Filter (comma-separated)")
dbutils.widgets.text("visit_filter", "0,2,4,6", "Visit Numbers (comma-separated)")
dbutils.widgets.text("t_var", "trtp_short", "Treatment Variable")
dbutils.widgets.text("tn_var", "trtpn", "Treatment Number Variable")
dbutils.widgets.text("m_var", "aval", "Measurement Variable")
dbutils.widgets.text("lo_var", "a1lo", "Lower Reference Limit Variable")
dbutils.widgets.text("hi_var", "a1hi", "Upper Reference Limit Variable")
dbutils.widgets.text("p_fl", "saffl", "Population Flag Variable")
dbutils.widgets.text("a_fl", "anl01fl", "Analysis Flag Variable")
dbutils.widgets.dropdown("ref_lines", "UNIFORM", ["NONE", "UNIFORM", "NARROW", "ALL"], "Reference Lines Option")

dataset = dbutils.widgets.get("dataset")
param_filter = [p.strip() for p in dbutils.widgets.get("param_filter").split(",")]
visit_filter = [int(v.strip()) for v in dbutils.widgets.get("visit_filter").split(",")]
t_var = dbutils.widgets.get("t_var")
tn_var = dbutils.widgets.get("tn_var")
m_var = dbutils.widgets.get("m_var")
lo_var = dbutils.widgets.get("lo_var")
hi_var = dbutils.widgets.get("hi_var")
p_fl = dbutils.widgets.get("p_fl")
a_fl = dbutils.widgets.get("a_fl")
ref_lines = dbutils.widgets.get("ref_lines")




def get_unique_values_and_labels(df, value_var, label_var):
    """
    Get unique value-label pairs from a DataFrame.
    
    PySpark equivalent of SAS macro util_labels_from_var.
    
    Args:
        df: Input DataFrame
        value_var: Column name for values (e.g., 'paramcd')
        label_var: Column name for labels (e.g., 'param')
    
    Returns:
        List of tuples: [(value1, label1), (value2, label2), ...]
    """
    result = df.select(value_var, label_var) \
               .distinct() \
               .orderBy(value_var) \
               .collect()
    
    return [(row[value_var], row[label_var]) for row in result]


def count_unique_values(df, var):
    """
    Count unique values in a column.
    
    PySpark equivalent of SAS macro util_count_unique_values.
    
    Args:
        df: Input DataFrame
        var: Column name to count unique values
    
    Returns:
        Integer count of unique values
    """
    return df.select(var).distinct().count()


def get_reference_lines(df, low_var, high_var, ref_lines_option):
    """
    Determine reference lines based on normal range limits.
    
    PySpark equivalent of SAS macro util_get_reference_lines.
    
    Args:
        df: Input DataFrame with normal range variables
        low_var: Column name for lower reference limit
        high_var: Column name for upper reference limit
        ref_lines_option: 'NONE', 'UNIFORM', 'NARROW', or 'ALL'
    
    Returns:
        List of reference line values, or empty list
    """
    if ref_lines_option == "NONE":
        return []
    
    ref_ranges = df.select(low_var, high_var) \
                   .filter((F.col(low_var).isNotNull()) | (F.col(high_var).isNotNull())) \
                   .distinct() \
                   .collect()
    
    if len(ref_ranges) == 0:
        return []
    
    if ref_lines_option == "UNIFORM":
        if len(ref_ranges) == 1:
            result = []
            if ref_ranges[0][low_var] is not None:
                result.append(ref_ranges[0][low_var])
            if ref_ranges[0][high_var] is not None:
                result.append(ref_ranges[0][high_var])
            return sorted(set(result))
        else:
            return []
    
    elif ref_lines_option == "NARROW":
        low_vals = [r[low_var] for r in ref_ranges if r[low_var] is not None]
        high_vals = [r[high_var] for r in ref_ranges if r[high_var] is not None]
        result = []
        if low_vals:
            result.append(max(low_vals))
        if high_vals:
            result.append(min(high_vals))
        return sorted(set(result))
    
    elif ref_lines_option == "ALL":
        result = []
        for r in ref_ranges:
            if r[low_var] is not None:
                result.append(r[low_var])
            if r[high_var] is not None:
                result.append(r[high_var])
        return sorted(set(result))
    
    return []


def determine_value_format(df, var):
    """
    Determine decimal precision for MEAN and STDDEV based on measurement precision.
    
    PySpark equivalent of SAS macro util_value_format.
    Returns format with 1 extra decimal for MEAN, 2 extra for STDDEV.
    
    Args:
        df: Input DataFrame
        var: Column name with measurement values
    
    Returns:
        Tuple of (mean_decimals, std_decimals)
    """
    max_decimals = df.select(
        F.max(
            F.length(
                F.regexp_extract(F.col(var).cast("string"), r"\.(\d+)", 1)
            )
        ).alias("max_dec")
    ).collect()[0]["max_dec"]
    
    if max_decimals is None:
        max_decimals = 0
    
    mean_decimals = max_decimals + 1
    std_decimals = max_decimals + 2
    
    return (mean_decimals, std_decimals)


def create_treatment_abbreviation(df, tn_var, t_var_new):
    """
    Create abbreviated treatment labels.
    
    Equivalent to SAS format application for treatment abbreviation.
    
    Args:
        df: Input DataFrame
        tn_var: Treatment number variable
        t_var_new: New column name for abbreviated treatment
    
    Returns:
        DataFrame with new treatment abbreviation column
    """
    return df.withColumn(
        t_var_new,
        F.when(F.col(tn_var) == 0, "P")
         .when(F.col(tn_var) == 54, "X-high")
         .when(F.col(tn_var) == 81, "X-low")
         .otherwise("UNEXPECTED")
    )




def preprocess_data(input_df, param_filter, visit_filter):
    """
    Preprocess measurement data for box plot analysis.
    
    Equivalent to SAS DATA step preprocessing in WPCT-F.07.01.sas.
    
    Args:
        input_df: Input ADaM DataFrame
        param_filter: List of parameter codes to include
        visit_filter: List of visit numbers to include
    
    Returns:
        Preprocessed DataFrame ready for analysis
    """
    df = input_df.filter(
        (F.col("paramcd").isin(param_filter)) &
        (F.col("avisitn").isin(visit_filter))
    )
    
    df = create_treatment_abbreviation(df, tn_var, t_var)
    
    df = df.filter(
        (F.col(p_fl) == "Y") &
        (F.col(a_fl) == "Y")
    )
    
    df = df.withColumn(
        "m_var_outlier",
        F.when(
            (F.col(m_var).isNotNull() & F.col(lo_var).isNotNull() & (F.col(m_var) < F.col(lo_var))) |
            (F.col(m_var).isNotNull() & F.col(hi_var).isNotNull() & (F.col(m_var) > F.col(hi_var))),
            F.col(m_var)
        ).otherwise(F.lit(None).cast(DoubleType()))
    )
    
    return df




def calculate_statistics_by_param_timepoint(preprocessed_df):
    """
    Calculate summary statistics for each parameter and analysis timepoint.
    
    Equivalent to the three-level nested loop in SAS macro boxplot_each_param_tp.
    
    Args:
        preprocessed_df: Preprocessed measurement DataFrame
    
    Returns:
        Dictionary with keys (paramcd, atptn) and values as DataFrames containing:
        - Original measurement data
        - Summary statistics (n, mean, std, median, min, max, q1, q3)
    """
    results = {}
    
    param_list = get_unique_values_and_labels(preprocessed_df, "paramcd", "param")
    
    for paramcd_val, paramcd_lab in param_list:
        param_df = preprocessed_df.filter(F.col("paramcd") == paramcd_val)
        
        timepoint_list = get_unique_values_and_labels(param_df, "atptn", "atpt")
        
        ref_line_values = get_reference_lines(param_df, lo_var, hi_var, ref_lines)
        
        for atptn_val, atptn_lab in timepoint_list:
            timept_df = param_df.filter(F.col("atptn") == atptn_val)
            
            mean_decimals, std_decimals = determine_value_format(timept_df, m_var)
            
            stats_df = timept_df.groupBy("avisitn", tn_var, "avisit", t_var).agg(
                F.count(m_var).alias("n"),
                F.mean(m_var).alias("mean"),
                F.stddev(m_var).alias("std"),
                F.expr(f"percentile_approx({m_var}, 0.5)").alias("median"),
                F.min(m_var).alias("datamin"),
                F.max(m_var).alias("datamax"),
                F.expr(f"percentile_approx({m_var}, 0.25)").alias("q1"),
                F.expr(f"percentile_approx({m_var}, 0.75)").alias("q3")
            ).orderBy("avisitn", tn_var)
            
            stats_df = stats_df.withColumn("mean", F.round(F.col("mean"), mean_decimals)) \
                               .withColumn("std", F.round(F.col("std"), std_decimals))
            
            result_data = {
                "paramcd": paramcd_val,
                "param_label": paramcd_lab,
                "atptn": atptn_val,
                "atpt_label": atptn_lab,
                "measurement_data": timept_df,
                "statistics": stats_df,
                "reference_lines": ref_line_values,
                "mean_decimals": mean_decimals,
                "std_decimals": std_decimals
            }
            
            results[(paramcd_val, atptn_val)] = result_data
    
    return results


# MAGIC # Save statistics to Delta table


# MAGIC # 1. Load input data (would be provided by data loading module)
# MAGIC # 2. Preprocess data
# MAGIC # 3. Calculate statistics
# MAGIC # 4. Access results for a specific parameter-timepoint
# MAGIC # 5. Save to Delta tables for downstream visualization
