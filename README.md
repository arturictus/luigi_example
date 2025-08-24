# Luigi + DuckDB Example

This project demonstrates a simple Luigi pipeline that generates data and stores it in DuckDB.

## Quick Start

1. **Set up the environment:**
   ```bash
   conda env create -f environment.yml
   conda activate luigi_example
   ```

2. **Run the interactive pipeline:**
   ```bash
   ./run_with_visualization.py
   ```

3. **Or run individual pipelines:**
   ```bash
   python luigi_duckdb_example.py          # Simple pipeline
   python advanced_luigi_pipeline.py       # Advanced pipeline
   ```

## Setup Environment

### Option 1: Using environment.yml (Recommended)
```bash
conda env create -f environment.yml
conda activate luigi_example
```

### Option 2: Using conda-lock (Exact Reproduction)
```bash
conda-lock install --name luigi_example conda-lock.yml
conda activate luigi_example
```

### Option 3: Manual setup
```bash
conda create -n luigi_example python=3.11
conda activate luigi_example
pip install -r requirements.txt
```

## Files

### Pipeline Scripts
- `luigi_duckdb_example.py`: Simple Luigi pipeline with DuckDB integration
- `advanced_luigi_pipeline.py`: Complex multi-task pipeline demonstrating advanced features
- `run_with_visualization.py`: Interactive runner with visualization options

### Configuration Files
- `environment.yml`: Conda environment specification
- `conda-lock.yml`: Exact environment lock file for reproducible builds
- `requirements.txt`: Pip dependencies

### Output Files
- `data.csv` / `input_data.csv`: Generated or processed data files
- `example.duckdb` / `pipeline.duckdb`: DuckDB database files
- `*.txt`: Task completion marker files
- `logs/`: Luigi execution logs and server logs

## Pipeline Architecture

### Simple Pipeline
```
GenerateData → StoreInDuckDB
```

### Advanced Pipeline
```
Task1_ValidateCalculateStore
    ├── Task2_ReadFormatPrint
    ├── Task3_TransformStore
    └── Task4_ReportAndUpdate
         └── RunFullPipeline
```

## Troubleshooting

### Common Issues

**Port already in use:**
```bash
# If port 8082 is busy, use a different port
luigid --port 8083
```

**Tasks not running:**
- Ensure the Luigi daemon is running (`luigid`)
- Check that task outputs don't already exist (Luigi skips completed tasks)
- Verify all dependencies are installed

**Permission errors:**
```bash
# Make sure the script is executable
chmod +x run_with_visualization.py
```

**Environment issues:**
```bash
# Verify the conda environment is activated
conda info --envs
conda activate luigi_example

# If getting "ModuleNotFoundError: No module named 'luigi'", use:
conda run --live-stream --name luigi_example python your_script.py
```

**Module import errors:**
If you get `ModuleNotFoundError: No module named 'luigi'` when running scripts directly:
- Make sure to activate the conda environment first: `conda activate luigi_example`
- Or use the full conda run command: `conda run --live-stream --name luigi_example python script.py`
- The `run_with_visualization.py` script is configured to work directly with `./run_with_visualization.py`

### Debugging Tips

1. **Use local scheduler for testing:**
   ```bash
   luigi --module your_module TaskName --local-scheduler
   ```

2. **Check task completion:**
   Luigi skips tasks whose output files already exist. Delete output files to rerun tasks.

3. **View detailed logs:**
   Check the `logs/` directory or use verbose mode with `--logging-conf-file`

4. **Inspect database contents:**
   ```python
   import duckdb
   con = duckdb.connect('example.duckdb')
   con.execute("SELECT * FROM my_table").fetchall()
   ```

## Running the Luigi Pipelines

This project includes multiple Luigi pipelines to demonstrate different features and complexity levels.

### Prerequisites

Make sure the conda environment is properly set up and activated:
```bash
conda activate luigi_example
```

### Simple Pipeline (Basic Example)

Run the basic DuckDB pipeline:
```bash
conda run --live-stream --name luigi_example python luigi_duckdb_example.py
# OR (if environment is activated)
python luigi_duckdb_example.py
```

After running, you will find:
- `data.csv`: Generated data
- `example.duckdb`: DuckDB database file
- `duckdb_done.txt`: Marker file for completion

### Advanced Pipeline

Run the more complex multi-task pipeline:
```bash
conda run --live-stream --name luigi_example python advanced_luigi_pipeline.py
# OR (if environment is activated)
python advanced_luigi_pipeline.py
```

### Interactive Pipeline Runner

For a guided experience with visualization options:
```bash
./run_with_visualization.py
# OR
conda run --live-stream --name luigi_example python run_with_visualization.py
```

**Note**: The `run_with_visualization.py` script has been configured to work directly with `./run_with_visualization.py` as it uses the correct conda environment path in its shebang.

## Luigi Web Interface

Luigi provides a built-in web interface to monitor and manage your tasks.

### Starting the Luigi Daemon (Scheduler)

To use the web interface, first start the Luigi daemon in a separate terminal:

```bash
luigid
```

This starts the Luigi scheduler daemon on `http://localhost:8082`

### Running Tasks with the Central Scheduler

Once the daemon is running, execute tasks using the central scheduler:

```bash
# Run simple pipeline with web interface
conda run --live-stream --name luigi_example luigi --module luigi_duckdb_example StoreInDuckDB

# Run advanced pipeline with web interface  
conda run --live-stream --name luigi_example luigi --module advanced_luigi_pipeline RunFullPipeline

# Run individual tasks
conda run --live-stream --name luigi_example luigi --module advanced_luigi_pipeline Task1_ValidateCalculateStore
```

**Alternative (if environment is activated):**
```bash
conda activate luigi_example

# Then run normally
luigi --module luigi_duckdb_example StoreInDuckDB
luigi --module advanced_luigi_pipeline RunFullPipeline
luigi --module advanced_luigi_pipeline Task1_ValidateCalculateStore
```

### Accessing the Web Interface

1. Open your browser and go to: `http://localhost:8082`
2. The interface shows:
   - **Task History**: All executed tasks with status and timing
   - **Dependency Graph**: Visual representation of task dependencies
   - **Task Details**: Logs, parameters, and execution details
   - **Search & Filters**: Find specific tasks and filter by status

### Web Interface Features

- **Real-time Monitoring**: Watch tasks execute in real-time
- **Dependency Visualization**: See how tasks depend on each other
- **Error Debugging**: View detailed error messages and logs
- **Task Management**: Monitor task progress and completion status
- **Historical Data**: Browse previous pipeline runs

## Command Line Options

### Running Specific Tasks

```bash
# Run with parameters
conda run --live-stream --name luigi_example luigi --module advanced_luigi_pipeline Task1_ValidateCalculateStore --input-file custom_data.csv

# Run with local scheduler (no web interface)
conda run --live-stream --name luigi_example luigi --module luigi_duckdb_example StoreInDuckDB --local-scheduler

# Run with specific number of workers
conda run --live-stream --name luigi_example luigi --module advanced_luigi_pipeline RunFullPipeline --workers 4
```

### Useful Luigi Commands

```bash
# Check task status without running
conda run --live-stream --name luigi_example luigi --module luigi_duckdb_example StoreInDuckDB --no-lock

# Show task dependency tree
conda run --live-stream --name luigi_example luigi --module advanced_luigi_pipeline RunFullPipeline --local-scheduler --show-deps

# Run in verbose mode for debugging
conda run --live-stream --name luigi_example luigi --module luigi_duckdb_example StoreInDuckDB --local-scheduler --logging-conf-file logging.conf
```
