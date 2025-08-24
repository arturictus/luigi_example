import luigi
import duckdb
import pandas as pd
import numpy as np
from datetime import datetime
import os

class Task1_ValidateCalculateStore(luigi.Task):
    """
    First task in the pipeline:
    a) Validates the input data
    b) Runs some calculations
    c) Stores the results with DuckDB
    """
    
    input_file = luigi.Parameter(default='input_data.csv')
    
    def output(self):
        return luigi.LocalTarget('task1_complete.txt')
    
    def run(self):
        # Step a) Validate the input
        print("🔍 Task 1a: Validating input data...")
        
        # Generate sample input data if it doesn't exist
        if not os.path.exists(self.input_file):
            print(f"Creating sample input file: {self.input_file}")
            sample_data = pd.DataFrame({
                'product_id': range(1, 101),
                'price': np.random.uniform(10, 1000, 100),
                'quantity': np.random.randint(1, 50, 100),
                'category': np.random.choice(['Electronics', 'Clothing', 'Books', 'Home'], 100)
            })
            sample_data.to_csv(self.input_file, index=False)
        
        # Load and validate data
        df = pd.read_csv(self.input_file)
        
        # Validation checks
        if df.empty:
            raise ValueError("Input data is empty")
        
        required_columns = ['product_id', 'price', 'quantity', 'category']
        missing_columns = [col for col in required_columns if col not in df.columns]
        if missing_columns:
            raise ValueError(f"Missing required columns: {missing_columns}")
        
        # Check for negative values
        if (df['price'] < 0).any() or (df['quantity'] < 0).any():
            raise ValueError("Price and quantity must be non-negative")
        
        print(f"✅ Validation passed! Found {len(df)} records")
        
        # Step b) Run calculations
        print("🧮 Task 1b: Running calculations...")
        
        df['total_value'] = df['price'] * df['quantity']
        df['price_category'] = pd.cut(df['price'], 
                                    bins=[0, 50, 200, 500, float('inf')], 
                                    labels=['Budget', 'Mid-range', 'Premium', 'Luxury'])
        df['revenue_score'] = (df['total_value'] / df['total_value'].max()) * 100
        df['created_at'] = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
        
        print(f"📊 Calculated total revenue: ${df['total_value'].sum():.2f}")
        
        # Step c) Store results with DuckDB
        print("💾 Task 1c: Storing results in DuckDB...")
        
        con = duckdb.connect('pipeline.duckdb')
        
        # Create table if it doesn't exist
        con.execute("""
            CREATE TABLE IF NOT EXISTS products_analysis (
                product_id INTEGER,
                price DOUBLE,
                quantity INTEGER,
                category VARCHAR,
                total_value DOUBLE,
                price_category VARCHAR,
                revenue_score DOUBLE,
                created_at VARCHAR,
                status VARCHAR DEFAULT 'pending'
            )
        """)
        
        # Clear existing data and insert new data
        con.execute("DELETE FROM products_analysis")
        
        # Insert data
        for _, row in df.iterrows():
            con.execute("""
                INSERT INTO products_analysis 
                (product_id, price, quantity, category, total_value, price_category, revenue_score, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """, (
                row['product_id'], row['price'], row['quantity'], row['category'],
                row['total_value'], str(row['price_category']), row['revenue_score'], row['created_at']
            ))
        
        con.close()
        print(f"✅ Stored {len(df)} records in products_analysis table")
        
        # Mark task as complete
        with open(self.output().path, 'w') as f:
            f.write(f'Task 1 completed at {datetime.now()}\n')
            f.write(f'Records processed: {len(df)}\n')
            f.write(f'Total revenue: ${df["total_value"].sum():.2f}\n')


class Task2_ReadFormatPrint(luigi.Task):
    """
    Second task:
    a) Reads the stored data from first task
    b) Formats the output and prints in console
    """
    
    def requires(self):
        return Task1_ValidateCalculateStore()
    
    def output(self):
        return luigi.LocalTarget('task2_complete.txt')
    
    def run(self):
        print("📖 Task 2a: Reading stored data from first task...")
        
        con = duckdb.connect('pipeline.duckdb')
        
        # Read data from first task
        df = con.execute("SELECT * FROM products_analysis").df()
        con.close()
        
        print(f"📊 Loaded {len(df)} records from products_analysis table")
        
        # Step b) Format output and print in console
        print("🎨 Task 2b: Formatting and printing results...")
        
        print("\n" + "="*80)
        print("📈 PRODUCT ANALYSIS REPORT")
        print("="*80)
        
        # Summary statistics
        print(f"\n📊 SUMMARY STATISTICS:")
        print(f"Total Products: {len(df):,}")
        print(f"Total Revenue: ${df['total_value'].sum():,.2f}")
        print(f"Average Price: ${df['price'].mean():.2f}")
        print(f"Average Quantity: {df['quantity'].mean():.1f}")
        
        # Category breakdown
        print(f"\n🏷️  CATEGORY BREAKDOWN:")
        category_stats = df.groupby('category').agg({
            'product_id': 'count',
            'total_value': 'sum',
            'price': 'mean'
        }).round(2)
        category_stats.columns = ['Product Count', 'Total Revenue', 'Avg Price']
        print(category_stats.to_string())
        
        # Price category distribution
        print(f"\n💰 PRICE CATEGORY DISTRIBUTION:")
        price_dist = df['price_category'].value_counts()
        for category, count in price_dist.items():
            percentage = (count / len(df)) * 100
            print(f"{category}: {count} products ({percentage:.1f}%)")
        
        # Top performers
        print(f"\n🏆 TOP 5 REVENUE GENERATORS:")
        top_products = df.nlargest(5, 'total_value')[['product_id', 'category', 'price', 'quantity', 'total_value']]
        for _, product in top_products.iterrows():
            print(f"Product {product['product_id']:3d} ({product['category']:12s}): "
                  f"${product['price']:6.2f} × {product['quantity']:2d} = ${product['total_value']:8.2f}")
        
        print("="*80 + "\n")
        
        # Mark task as complete
        with open(self.output().path, 'w') as f:
            f.write(f'Task 2 completed at {datetime.now()}\n')
            f.write(f'Report generated for {len(df)} products\n')


class Task3_TransformStore(luigi.Task):
    """
    Third task:
    a) Reads first task stored data
    b) Uses this data to generate different data with different schema
    c) Stores the newly calculated data in a different table
    """
    
    def requires(self):
        return Task1_ValidateCalculateStore()
    
    def output(self):
        return luigi.LocalTarget('task3_complete.txt')
    
    def run(self):
        print("📊 Task 3a: Reading first task stored data...")
        
        con = duckdb.connect('pipeline.duckdb')
        
        # Read original data
        df = con.execute("SELECT * FROM products_analysis").df()
        print(f"📖 Loaded {len(df)} records from products_analysis")
        
        # Step b) Generate different data with different schema
        print("🔄 Task 3b: Transforming data to create category summaries...")
        
        # Create category-based aggregated data
        category_summary = df.groupby(['category', 'price_category']).agg({
            'product_id': 'count',
            'total_value': ['sum', 'mean'],
            'revenue_score': 'mean',
            'price': ['min', 'max', 'mean']
        }).round(2)
        
        # Flatten column names
        category_summary.columns = [
            'product_count', 'total_revenue', 'avg_revenue_per_product',
            'avg_revenue_score', 'min_price', 'max_price', 'avg_price'
        ]
        category_summary = category_summary.reset_index()
        
        # Add calculated fields
        category_summary['revenue_percentage'] = (
            category_summary['total_revenue'] / category_summary['total_revenue'].sum() * 100
        ).round(2)
        category_summary['profit_margin_estimate'] = (
            category_summary['avg_price'] * 0.3  # Assume 30% margin
        ).round(2)
        category_summary['performance_tier'] = pd.cut(
            category_summary['avg_revenue_score'],
            bins=[0, 25, 50, 75, 100],
            labels=['Low', 'Medium', 'High', 'Excellent']
        )
        category_summary['analysis_date'] = datetime.now().strftime('%Y-%m-%d')
        
        print(f"📋 Generated {len(category_summary)} category summary records")
        
        # Step c) Store in different table
        print("💾 Task 3c: Storing transformed data in category_summary table...")
        
        # Create new table with different schema
        con.execute("""
            CREATE TABLE IF NOT EXISTS category_summary (
                category VARCHAR,
                price_category VARCHAR,
                product_count INTEGER,
                total_revenue DOUBLE,
                avg_revenue_per_product DOUBLE,
                avg_revenue_score DOUBLE,
                min_price DOUBLE,
                max_price DOUBLE,
                avg_price DOUBLE,
                revenue_percentage DOUBLE,
                profit_margin_estimate DOUBLE,
                performance_tier VARCHAR,
                analysis_date VARCHAR
            )
        """)
        
        # Clear and insert new data
        con.execute("DELETE FROM category_summary")
        
        for _, row in category_summary.iterrows():
            con.execute("""
                INSERT INTO category_summary VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, tuple(row))
        
        con.close()
        print(f"✅ Stored {len(category_summary)} records in category_summary table")
        
        # Mark task as complete
        with open(self.output().path, 'w') as f:
            f.write(f'Task 3 completed at {datetime.now()}\n')
            f.write(f'Category summaries created: {len(category_summary)}\n')


class Task4_ReportAndUpdate(luigi.Task):
    """
    Fourth task:
    a) Reads First and Third task data using DuckDB
    b) Creates a Markdown document describing the results
    c) Updates some data of the first task, adding a column and marking them as done
    """
    
    def requires(self):
        return [Task1_ValidateCalculateStore(), Task3_TransformStore()]
    
    def output(self):
        return luigi.LocalTarget('task4_complete.txt')
    
    def run(self):
        print("📚 Task 4a: Reading data from first and third tasks...")
        
        con = duckdb.connect('pipeline.duckdb')
        
        # Read data from both tables
        products_df = con.execute("SELECT * FROM products_analysis").df()
        summary_df = con.execute("SELECT * FROM category_summary").df()
        
        print(f"📖 Loaded {len(products_df)} product records and {len(summary_df)} category summaries")
        
        # Step b) Create Markdown document
        print("📝 Task 4b: Creating Markdown report...")
        
        report_content = f"""# Product Analysis Report
Generated on: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}

## Executive Summary

This report presents a comprehensive analysis of product data including pricing, sales, and category performance.

### Key Metrics
- **Total Products Analyzed**: {len(products_df):,}
- **Total Revenue**: ${products_df['total_value'].sum():,.2f}
- **Average Product Price**: ${products_df['price'].mean():.2f}
- **Average Quantity per Product**: {products_df['quantity'].mean():.1f}

## Category Performance

### Revenue by Category
"""
        
        # Add category revenue table
        category_revenue = products_df.groupby('category')['total_value'].sum().sort_values(ascending=False)
        report_content += "\n| Category | Total Revenue | Percentage |\n"
        report_content += "|----------|---------------|------------|\n"
        
        total_revenue = category_revenue.sum()
        for category, revenue in category_revenue.items():
            percentage = (revenue / total_revenue) * 100
            report_content += f"| {category} | ${revenue:,.2f} | {percentage:.1f}% |\n"
        
        # Add price category analysis
        report_content += "\n### Price Category Distribution\n\n"
        price_dist = products_df['price_category'].value_counts()
        for category, count in price_dist.items():
            percentage = (count / len(products_df)) * 100
            report_content += f"- **{category}**: {count} products ({percentage:.1f}%)\n"
        
        # Add top performers
        report_content += "\n## Top Performing Products\n\n"
        top_products = products_df.nlargest(5, 'total_value')
        report_content += "| Product ID | Category | Price | Quantity | Total Value |\n"
        report_content += "|------------|----------|-------|----------|-------------|\n"
        
        for _, product in top_products.iterrows():
            report_content += f"| {product['product_id']} | {product['category']} | "
            report_content += f"${product['price']:.2f} | {product['quantity']} | "
            report_content += f"${product['total_value']:.2f} |\n"
        
        # Add summary insights
        report_content += f"\n## Category Summary Analysis\n\n"
        report_content += "| Category | Price Tier | Products | Avg Revenue | Performance |\n"
        report_content += "|----------|------------|----------|-------------|-------------|\n"
        
        for _, row in summary_df.iterrows():
            report_content += f"| {row['category']} | {row['price_category']} | "
            report_content += f"{row['product_count']} | ${row['avg_revenue_per_product']:.2f} | "
            report_content += f"{row['performance_tier']} |\n"
        
        report_content += f"\n## Recommendations\n\n"
        
        # Generate recommendations based on data
        best_category = category_revenue.index[0]
        worst_category = category_revenue.index[-1]
        
        report_content += f"1. **Focus on {best_category}**: This category generates the highest revenue (${category_revenue.iloc[0]:,.2f})\n"
        report_content += f"2. **Improve {worst_category} performance**: This category has the lowest revenue and may need attention\n"
        report_content += f"3. **Premium products**: {len(products_df[products_df['price_category'] == 'Luxury'])} luxury items show strong potential\n"
        report_content += f"4. **Inventory optimization**: Consider increasing stock for high-performing categories\n"
        
        report_content += f"\n---\n*Report generated by Luigi Pipeline on {datetime.now().strftime('%Y-%m-%d')}*\n"
        
        # Save markdown report
        with open('analysis_report.md', 'w') as f:
            f.write(report_content)
        
        print("📋 Markdown report saved as 'analysis_report.md'")
        
        # Step c) Update first task data
        print("🔄 Task 4c: Updating first task data...")
        
        # Add processing status and completion timestamp
        con.execute("""
            ALTER TABLE products_analysis 
            ADD COLUMN IF NOT EXISTS processed_at VARCHAR
        """)
        
        con.execute("""
            ALTER TABLE products_analysis 
            ADD COLUMN IF NOT EXISTS report_included BOOLEAN DEFAULT FALSE
        """)
        
        # Update records to mark them as processed
        current_time = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
        
        # First count how many records will be updated
        pending_count = con.execute("SELECT COUNT(*) FROM products_analysis WHERE status = 'pending'").fetchone()[0]
        
        con.execute("""
            UPDATE products_analysis 
            SET status = 'completed',
                processed_at = ?,
                report_included = TRUE
            WHERE status = 'pending'
        """, (current_time,))
        
        updated_count = pending_count
        
        con.close()
        
        print(f"✅ Updated {updated_count} records in products_analysis table")
        print("📊 Added 'processed_at' and 'report_included' columns")
        
        # Mark task as complete
        with open(self.output().path, 'w') as f:
            f.write(f'Task 4 completed at {datetime.now()}\n')
            f.write(f'Markdown report created: analysis_report.md\n')
            f.write(f'Updated {updated_count} product records\n')


class RunFullPipeline(luigi.WrapperTask):
    """
    Wrapper task that runs all four tasks in the correct order
    """
    
    def requires(self):
        return [
            Task1_ValidateCalculateStore(),
            Task2_ReadFormatPrint(),
            Task3_TransformStore(),
            Task4_ReportAndUpdate()
        ]


if __name__ == "__main__":
    # You can run individual tasks or the full pipeline
    print("🚀 Starting Advanced Luigi Pipeline...")
    print("="*60)
    
    # Run the full pipeline
    luigi.build([RunFullPipeline()], local_scheduler=True)
    
    print("\n" + "="*60)
    print("🎉 Pipeline completed successfully!")
    print("Check the following outputs:")
    print("  - analysis_report.md (Markdown report)")
    print("  - pipeline.duckdb (Database with results)")
    print("  - task*_complete.txt (Task completion markers)")
