#!/opt/anaconda3/envs/luigi_example/bin/python
"""
Luigi Pipeline Runner with Visualization
This script runs your Luigi tasks and then provides options to visualize them.
"""

import luigi
import os
import sys
from advanced_luigi_pipeline import RunFullPipeline, Task1_ValidateCalculateStore, Task2_ReadFormatPrint, Task3_TransformStore, Task4_ReportAndUpdate
from luigi_duckdb_example import StoreInDuckDB, GenerateData

def run_simple_pipeline():
    """Run the simple DuckDB pipeline"""
    print("🔄 Running Simple DuckDB Pipeline...")
    result = luigi.build([StoreInDuckDB()], local_scheduler=True)
    return result

def run_advanced_pipeline():
    """Run the advanced pipeline"""
    print("🔄 Running Advanced Pipeline...")
    result = luigi.build([RunFullPipeline()], local_scheduler=True)
    return result

def run_individual_task():
    """Run an individual task with different parameters"""
    print("🔄 Running Individual Task with Custom Parameters...")
    result = luigi.build([Task1_ValidateCalculateStore(input_file='custom_data.csv')], local_scheduler=True)
    return result

def show_task_dependencies():
    """Show task dependency information"""
    print("\n" + "="*80)
    print("📊 LUIGI TASK DEPENDENCY ANALYSIS")
    print("="*80)
    
    # Simple pipeline tasks
    print("\n🔹 Simple Pipeline Tasks:")
    print("  GenerateData() -> StoreInDuckDB()")
    
    # Advanced pipeline tasks
    print("\n🔹 Advanced Pipeline Tasks:")
    print("  Task1_ValidateCalculateStore() -> Task2_ReadFormatPrint()")
    print("  Task1_ValidateCalculateStore() -> Task3_TransformStore()")
    print("  [Task1, Task3] -> Task4_ReportAndUpdate()")
    print("  [Task1, Task2, Task3, Task4] -> RunFullPipeline()")
    
    # Task descriptions
    print("\n📝 Task Descriptions:")
    tasks = [
        ("GenerateData", "Creates sample CSV data"),
        ("StoreInDuckDB", "Loads CSV into DuckDB database"),
        ("Task1_ValidateCalculateStore", "Validates input, calculates metrics, stores in DB"),
        ("Task2_ReadFormatPrint", "Reads data and prints formatted report"),
        ("Task3_TransformStore", "Transforms data and creates category summaries"),
        ("Task4_ReportAndUpdate", "Creates Markdown report and updates data"),
        ("RunFullPipeline", "Wrapper task that runs all advanced tasks")
    ]
    
    for task_name, description in tasks:
        print(f"  • {task_name:30s}: {description}")

def show_task_outputs():
    """Show what outputs each task creates"""
    print("\n" + "="*80)
    print("📁 TASK OUTPUTS AND FILES CREATED")
    print("="*80)
    
    # Check what files exist
    files_to_check = [
        ('data.csv', 'GenerateData output'),
        ('example.duckdb', 'StoreInDuckDB database'),
        ('duckdb_done.txt', 'StoreInDuckDB completion marker'),
        ('input_data.csv', 'Task1 input data'),
        ('pipeline.duckdb', 'Advanced pipeline database'),
        ('task1_complete.txt', 'Task1 completion marker'),
        ('task2_complete.txt', 'Task2 completion marker'),
        ('task3_complete.txt', 'Task3 completion marker'),
        ('task4_complete.txt', 'Task4 completion marker'),
        ('analysis_report.md', 'Task4 generated report'),
    ]
    
    print("\n📋 File Status:")
    for filename, description in files_to_check:
        if os.path.exists(filename):
            size = os.path.getsize(filename)
            print(f"  ✅ {filename:25s}: {description:30s} ({size:,} bytes)")
        else:
            print(f"  ❌ {filename:25s}: {description:30s} (not found)")

def visualize_with_graphviz():
    """Create a visual representation of the task graph"""
    print("\n🎨 Creating Task Dependency Graph...")
    
    try:
        # Try to import graphviz for visualization
        import graphviz
        
        # Create a new directed graph
        dot = graphviz.Digraph(comment='Luigi Task Dependencies')
        dot.attr(rankdir='TB')
        
        # Simple pipeline
        dot.node('GenerateData', 'GenerateData\n(CSV creation)', color='lightblue', style='filled')
        dot.node('StoreInDuckDB', 'StoreInDuckDB\n(DB storage)', color='lightgreen', style='filled')
        dot.edge('GenerateData', 'StoreInDuckDB')
        
        # Advanced pipeline
        dot.node('Task1', 'Task1_ValidateCalculateStore\n(Validate + Calculate)', color='orange', style='filled')
        dot.node('Task2', 'Task2_ReadFormatPrint\n(Read + Format)', color='yellow', style='filled')
        dot.node('Task3', 'Task3_TransformStore\n(Transform + Store)', color='pink', style='filled')
        dot.node('Task4', 'Task4_ReportAndUpdate\n(Report + Update)', color='lightcoral', style='filled')
        dot.node('RunFullPipeline', 'RunFullPipeline\n(Wrapper)', color='purple', style='filled', fontcolor='white')
        
        # Dependencies
        dot.edge('Task1', 'Task2')
        dot.edge('Task1', 'Task3')
        dot.edge('Task1', 'Task4')
        dot.edge('Task3', 'Task4')
        dot.edge('Task1', 'RunFullPipeline')
        dot.edge('Task2', 'RunFullPipeline')
        dot.edge('Task3', 'RunFullPipeline')
        dot.edge('Task4', 'RunFullPipeline')
        
        # Save the graph
        dot.render('luigi_task_graph', format='png', cleanup=True)
        print("✅ Task dependency graph saved as 'luigi_task_graph.png'")
        
        # Also create a PDF version
        dot.render('luigi_task_graph', format='pdf', cleanup=True)
        print("✅ Task dependency graph saved as 'luigi_task_graph.pdf'")
        
    except ImportError:
        print("❌ Graphviz not available. Install with: pip install graphviz")
        print("   You'll also need to install Graphviz system package:")
        print("   - macOS: brew install graphviz")
        print("   - Ubuntu: sudo apt-get install graphviz")

def main():
    """Main function with menu options"""
    print("🚀 Luigi Pipeline Visualization Tool")
    print("="*60)
    
    while True:
        print("\nChoose an option:")
        print("1. Run Simple Pipeline (GenerateData -> StoreInDuckDB)")
        print("2. Run Advanced Pipeline (Full 4-task pipeline)")
        print("3. Run Individual Task (with custom parameters)")
        print("4. Show Task Dependencies")
        print("5. Show Task Outputs")
        print("6. Create Visual Task Graph (requires graphviz)")
        print("7. Exit")
        
        choice = input("\nEnter your choice (1-7): ").strip()
        
        if choice == '1':
            run_simple_pipeline()
        elif choice == '2':
            run_advanced_pipeline()
        elif choice == '3':
            run_individual_task()
        elif choice == '4':
            show_task_dependencies()
        elif choice == '5':
            show_task_outputs()
        elif choice == '6':
            visualize_with_graphviz()
        elif choice == '7':
            print("👋 Goodbye!")
            break
        else:
            print("❌ Invalid choice. Please enter 1-7.")

if __name__ == "__main__":
    main()
