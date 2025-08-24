import luigi
import duckdb
import pandas as pd

class GenerateData(luigi.Task):
    """First task in the pipeline: generates sample CSV data"""
    
    def output(self):
        # Luigi target - defines where this task's output will be stored
        return luigi.LocalTarget('data.csv')

    def run(self):
        # Create sample DataFrame with test data
        df = pd.DataFrame({
            'id': range(1, 6),
            'value': [10, 20, 30, 40, 50]
        })
        # Save DataFrame to CSV file (Luigi will track this as task completion)
        df.to_csv(self.output().path, index=False)

class StoreInDuckDB(luigi.Task):
    """Second task: loads CSV data into DuckDB database"""
    
    def requires(self):
        # This task depends on GenerateData - Luigi will run it first
        return GenerateData()

    def output(self):
        # Luigi target - marker file to indicate this task is complete
        return luigi.LocalTarget('duckdb_done.txt')

    def run(self):
        # Connect to DuckDB database (creates file if it doesn't exist)
        con = duckdb.connect('example.duckdb')
        # Create table structure if it doesn't exist
        con.execute("CREATE TABLE IF NOT EXISTS my_table (id INTEGER, value INTEGER)")
        # Load CSV data directly into DuckDB using read_csv_auto function
        con.execute("INSERT INTO my_table SELECT * FROM read_csv_auto('{}')".format(self.input().path))
        con.close()
        # Create marker file to signal task completion
        with open(self.output().path, 'w') as f:
            f.write('done')

if __name__ == "__main__":
    # Build and run the pipeline with Luigi's local scheduler
    # This will execute StoreInDuckDB and its dependency GenerateData
    luigi.build([StoreInDuckDB()], local_scheduler=True)
