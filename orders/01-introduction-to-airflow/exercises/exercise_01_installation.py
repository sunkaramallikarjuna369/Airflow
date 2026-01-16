"""
Exercise 01: Airflow Installation Verification
==============================================

This exercise helps you verify your Airflow installation and understand
the basic configuration.

Learning Objectives:
- Verify Airflow is installed correctly
- Understand AIRFLOW_HOME directory structure
- Explore basic Airflow CLI commands

Instructions:
1. Run this script to check your installation
2. Complete the TODO sections
3. Answer the questions at the end
"""

import subprocess
import os
import sys


def check_airflow_installed():
    """Check if Airflow is installed and get version."""
    try:
        result = subprocess.run(
            ['airflow', 'version'],
            capture_output=True,
            text=True
        )
        if result.returncode == 0:
            version = result.stdout.strip()
            print(f"✓ Airflow is installed: {version}")
            return True
        else:
            print("✗ Airflow is not installed or not in PATH")
            return False
    except FileNotFoundError:
        print("✗ Airflow is not installed or not in PATH")
        return False


def check_airflow_home():
    """Check AIRFLOW_HOME environment variable."""
    airflow_home = os.environ.get('AIRFLOW_HOME', os.path.expanduser('~/airflow'))
    print(f"\nAIRFLOW_HOME: {airflow_home}")
    
    if os.path.exists(airflow_home):
        print(f"✓ AIRFLOW_HOME directory exists")
        
        # List contents
        print("\nDirectory contents:")
        for item in os.listdir(airflow_home):
            item_path = os.path.join(airflow_home, item)
            item_type = "DIR" if os.path.isdir(item_path) else "FILE"
            print(f"  [{item_type}] {item}")
    else:
        print(f"✗ AIRFLOW_HOME directory does not exist")
        print("  Run 'airflow db init' to create it")
    
    return airflow_home


def explore_cli_commands():
    """Explore basic Airflow CLI commands."""
    print("\n" + "="*50)
    print("Basic Airflow CLI Commands")
    print("="*50)
    
    commands = [
        ("airflow version", "Show Airflow version"),
        ("airflow info", "Show system and configuration info"),
        ("airflow config list", "List all configuration options"),
        ("airflow dags list", "List all DAGs"),
        ("airflow tasks list <dag_id>", "List tasks in a DAG"),
        ("airflow db check", "Check database connection"),
    ]
    
    for cmd, description in commands:
        print(f"\n{cmd}")
        print(f"  → {description}")


def exercise_questions():
    """Questions to test understanding."""
    print("\n" + "="*50)
    print("Exercise Questions")
    print("="*50)
    
    questions = [
        {
            "question": "1. What is the default location of AIRFLOW_HOME?",
            "hint": "Check the environment variable or default path",
            "answer": "~/airflow"
        },
        {
            "question": "2. What file contains Airflow's main configuration?",
            "hint": "Look in the AIRFLOW_HOME directory",
            "answer": "airflow.cfg"
        },
        {
            "question": "3. What command initializes the Airflow database?",
            "hint": "It's a db subcommand",
            "answer": "airflow db init"
        },
        {
            "question": "4. Where should you place your DAG files?",
            "hint": "It's a folder in AIRFLOW_HOME",
            "answer": "dags/ folder in AIRFLOW_HOME"
        },
    ]
    
    print("\nAnswer these questions based on your exploration:\n")
    for q in questions:
        print(f"{q['question']}")
        print(f"   Hint: {q['hint']}")
        print()
    
    # Show answers option
    show_answers = input("\nWould you like to see the answers? (yes/no): ")
    if show_answers.lower() in ['yes', 'y']:
        print("\n--- Answers ---")
        for q in questions:
            print(f"{q['question']}")
            print(f"   Answer: {q['answer']}")
            print()


def todo_exercise():
    """
    TODO Exercise: Complete the following tasks
    
    Task 1: Write a function that returns the Airflow version as a tuple
            Example: "2.8.0" should return (2, 8, 0)
    
    Task 2: Write a function that checks if a specific provider is installed
            Example: check_provider("apache-airflow-providers-postgres")
    
    Task 3: Write a function that lists all installed Airflow providers
    """
    
    print("\n" + "="*50)
    print("TODO Exercise")
    print("="*50)
    print("""
Complete the following tasks in this file:

Task 1: Implement get_airflow_version_tuple()
        - Should return Airflow version as a tuple of integers
        - Example: "2.8.0" → (2, 8, 0)

Task 2: Implement check_provider(provider_name)
        - Should return True if the provider is installed
        - Example: check_provider("apache-airflow-providers-postgres")

Task 3: Implement list_installed_providers()
        - Should return a list of all installed Airflow providers

Uncomment and complete the functions below:
""")


# TODO: Uncomment and implement these functions

# def get_airflow_version_tuple():
#     """
#     Get Airflow version as a tuple of integers.
#     
#     Returns:
#         tuple: Version as (major, minor, patch)
#     
#     Example:
#         >>> get_airflow_version_tuple()
#         (2, 8, 0)
#     """
#     # Your code here
#     pass


# def check_provider(provider_name):
#     """
#     Check if a specific Airflow provider is installed.
#     
#     Args:
#         provider_name: Name of the provider package
#     
#     Returns:
#         bool: True if installed, False otherwise
#     
#     Example:
#         >>> check_provider("apache-airflow-providers-postgres")
#         True
#     """
#     # Your code here
#     pass


# def list_installed_providers():
#     """
#     List all installed Airflow providers.
#     
#     Returns:
#         list: List of installed provider names
#     
#     Example:
#         >>> list_installed_providers()
#         ['apache-airflow-providers-common-sql', 'apache-airflow-providers-postgres', ...]
#     """
#     # Your code here
#     pass


def main():
    """Main function to run all exercises."""
    print("="*50)
    print("Exercise 01: Airflow Installation Verification")
    print("="*50)
    
    # Check installation
    installed = check_airflow_installed()
    
    if not installed:
        print("\nPlease install Airflow first using:")
        print("  pip install apache-airflow")
        print("\nOr follow the installation guide in the module.")
        return
    
    # Check AIRFLOW_HOME
    check_airflow_home()
    
    # Show CLI commands
    explore_cli_commands()
    
    # Show TODO exercise
    todo_exercise()
    
    # Exercise questions
    exercise_questions()
    
    print("\n" + "="*50)
    print("Exercise Complete!")
    print("="*50)
    print("\nNext: Proceed to Exercise 02 to create your first DAG")


if __name__ == "__main__":
    main()
