"""
Demo script for the Body Weight Analysis Data Pipeline

This script demonstrates how to use the body weight pipeline functions
with the PDS sample data from the PhUSE repository.
"""

import os
import sys

from body_weight_pipeline import (
    load_xpt_files,
    group_send,
    process_data,
    calculate_percent_change,
    calculate_weight_gain
)


def main():
    """Run a complete demonstration of the body weight pipeline."""
    
    print("=" * 70)
    print("Body Weight Analysis Data Pipeline - Demo")
    print("=" * 70)
    print()
    
    repo_root = os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))))
    data_path = os.path.join(repo_root, 'data', 'send', 'PDS', 'Xpt')
    
    if not os.path.exists(data_path):
        print(f"Error: Sample data not found at {data_path}")
        print("Please ensure the PDS sample data is available in the repository.")
        sys.exit(1)
    
    print(f"Loading SEND data from: {data_path}")
    print()
    
    try:
        dataset = load_xpt_files(data_path)
        print(f"✓ Loaded {len(dataset)} SEND domains")
        print(f"  Domains: {', '.join(sorted(dataset.keys()))}")
        print()
        
        if 'bw' not in dataset:
            print("Error: Body weight (bw) domain not found in dataset")
            sys.exit(1)
        
        print(f"Body weight domain shape: {dataset['bw'].shape}")
        print(f"  Rows: {len(dataset['bw'])}, Columns: {len(dataset['bw'].columns)}")
        print()
        
        print("Step 2: Enriching body weight data with groupSEND...")
        enriched_bw = group_send(dataset, 'bw')
        print(f"✓ Enriched data shape: {enriched_bw.shape}")
        print(f"  Added columns: Sex, Treatment, Dose, RecoveryStatus, TKstatus, etc.")
        print()
        
        new_columns = [col for col in enriched_bw.columns if col not in dataset['bw'].columns]
        print(f"  New columns added: {', '.join(new_columns[:10])}")
        if len(new_columns) > 10:
            print(f"  ... and {len(new_columns) - 10} more")
        print()
        
        print("Step 3: Processing and filtering data...")
        processed_data = process_data(
            enriched_bw,
            sex='Both',
            recovery='Main Study Group',
            include_tk='Both (pooled)'
        )
        print(f"✓ Processed data shape: {processed_data.shape}")
        
        if 'Group' in processed_data.columns:
            unique_groups = processed_data['Group'].nunique()
            print(f"  Number of unique groups: {unique_groups}")
        print()
        
        print("Step 4: Calculating percent change from day 1...")
        if 'BWDY' in processed_data.columns:
            percent_change_data = calculate_percent_change(processed_data, xaxis='BWDY')
            print(f"✓ Calculated percent change for {len(percent_change_data)} records")
            
            if 'BWPDIFF' in percent_change_data.columns:
                valid_pct_change = percent_change_data['BWPDIFF'].notna().sum()
                print(f"  Valid percent change values: {valid_pct_change}")
                
                if valid_pct_change > 0:
                    mean_change = percent_change_data['BWPDIFF'].mean()
                    print(f"  Mean percent change: {mean_change:.2f}%")
        else:
            print("  Warning: BWDY column not found, skipping percent change calculation")
        print()
        
        print("Step 5: Calculating weight gain over 7-day intervals...")
        if 'BWDY' in processed_data.columns:
            weight_gain_data = calculate_weight_gain(processed_data, interval=7, xaxis='BWDY')
            print(f"✓ Calculated weight gain for {len(weight_gain_data)} records")
            
            if 'BGSTRESN' in weight_gain_data.columns and len(weight_gain_data) > 0:
                mean_gain = weight_gain_data['BGSTRESN'].mean()
                print(f"  Mean weight gain: {mean_gain:.2f}")
        else:
            print("  Warning: BWDY column not found, skipping weight gain calculation")
        print()
        
        print("=" * 70)
        print("Summary Statistics")
        print("=" * 70)
        print()
        
        if 'Treatment' in enriched_bw.columns:
            print(f"Treatments in study: {enriched_bw['Treatment'].nunique()}")
            print(enriched_bw['Treatment'].value_counts().head())
            print()
        
        if 'Sex' in enriched_bw.columns:
            print("Sex distribution:")
            print(enriched_bw['Sex'].value_counts())
            print()
        
        if 'RecoveryStatus' in enriched_bw.columns:
            print("Recovery status distribution:")
            print(enriched_bw['RecoveryStatus'].value_counts())
            print()
        
        if 'TKstatus' in enriched_bw.columns:
            print("TK status distribution:")
            print(enriched_bw['TKstatus'].value_counts())
            print()
        
        print("=" * 70)
        print("Pipeline demonstration completed successfully!")
        print("=" * 70)
        
    except Exception as e:
        print(f"Error during pipeline execution: {e}")
        import traceback
        traceback.print_exc()
        sys.exit(1)


if __name__ == '__main__':
    main()
