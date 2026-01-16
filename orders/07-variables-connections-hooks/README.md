# Module 07: Variables, Connections, and Hooks

## Overview

This module covers Airflow's configuration management features: Variables for storing configuration values, Connections for managing credentials, and Hooks for interacting with external systems.

## Learning Objectives

After completing this module, you will be able to:

1. Create and use Variables for configuration
2. Set up Connections for external systems
3. Use Hooks to interact with databases and APIs
4. Apply security best practices

## Prerequisites

- Completed Module 06: XComs
- Basic understanding of databases and APIs

## Variables

Variables are key-value pairs stored in the Airflow metadata database, useful for storing configuration that can be accessed across DAGs.

### Creating Variables

#### Via UI
1. Navigate to Admin → Variables
2. Click the "+" button
3. Enter Key and Value
4. Click Save

#### Via CLI
```bash
# Set a variable
airflow variables set my_key my_value

# Get a variable
airflow variables get my_key

# Delete a variable
airflow variables delete my_key

# Import from JSON
airflow variables import variables.json

# Export to JSON
airflow variables export variables.json
```

#### Via Environment Variables
```bash
# Simple value
export AIRFLOW_VAR_MY_KEY=my_value

# JSON value
export AIRFLOW_VAR_CONFIG='{"database": "prod", "debug": false}'
```

### Using Variables in Code

```python
from airflow.models import Variable

# Get a variable
value = Variable.get("my_key")

# Get with default
value = Variable.get("my_key", default_var="default_value")

# Get JSON variable
config = Variable.get("config", deserialize_json=True)
print(config["database"])  # "prod"

# Set a variable
Variable.set("my_key", "new_value")

# Set JSON variable
Variable.set("config", {"key": "value"}, serialize_json=True)
```

### Using Variables in Templates (Recommended)

```python
# Simple variable
task = BashOperator(
    task_id='use_var',
    bash_command='echo {{ var.value.my_key }}',
)

# JSON variable
task = BashOperator(
    task_id='use_json_var',
    bash_command='echo {{ var.json.config.database }}',
)
```

### Performance Warning

Avoid using `Variable.get()` at the top level of your DAG file:

```python
# BAD - causes database query on every parse
MY_VAR = Variable.get("my_key")

with DAG(...) as dag:
    task = BashOperator(
        task_id='task',
        bash_command=f'echo {MY_VAR}',
    )

# GOOD - uses template, evaluated at runtime
with DAG(...) as dag:
    task = BashOperator(
        task_id='task',
        bash_command='echo {{ var.value.my_key }}',
    )
```

## Connections

Connections store credentials and connection details for external systems.

### Connection Fields

| Field | Description | Example |
|-------|-------------|---------|
| Conn Id | Unique identifier | my_postgres |
| Conn Type | Type of connection | Postgres, MySQL, HTTP |
| Host | Hostname or IP | localhost |
| Schema | Database name | mydb |
| Login | Username | admin |
| Password | Password (encrypted) | **** |
| Port | Port number | 5432 |
| Extra | Additional JSON config | {"ssl": true} |

### Creating Connections

#### Via UI
1. Navigate to Admin → Connections
2. Click the "+" button
3. Fill in connection details
4. Click Save

#### Via CLI
```bash
airflow connections add my_postgres \
    --conn-type postgres \
    --conn-host localhost \
    --conn-schema mydb \
    --conn-login admin \
    --conn-password secret \
    --conn-port 5432
```

#### Via Environment Variables

```bash
# URI format
export AIRFLOW_CONN_MY_POSTGRES=postgresql://admin:secret@localhost:5432/mydb

# JSON format
export AIRFLOW_CONN_MY_POSTGRES='{
    "conn_type": "postgres",
    "host": "localhost",
    "schema": "mydb",
    "login": "admin",
    "password": "secret",
    "port": 5432,
    "extra": {"sslmode": "require"}
}'
```

### Common Connection Types

| Type | URI Scheme | Use Case |
|------|------------|----------|
| postgres | postgresql:// | PostgreSQL databases |
| mysql | mysql:// | MySQL databases |
| http | http:// | REST APIs |
| aws | aws:// | AWS services |
| google_cloud_platform | google-cloud-platform:// | GCP services |
| slack | slack:// | Slack messaging |

## Hooks

Hooks are Python classes that use Connections to interact with external systems.

### Common Hooks

#### PostgresHook
```python
from airflow.providers.postgres.hooks.postgres import PostgresHook

def query_database(**context):
    hook = PostgresHook(postgres_conn_id='my_postgres')
    
    # Get records
    records = hook.get_records("SELECT * FROM users LIMIT 10")
    
    # Get pandas DataFrame
    df = hook.get_pandas_df("SELECT * FROM users")
    
    # Execute SQL
    hook.run("INSERT INTO logs (id, message) VALUES (%s, %s)", 
             parameters=(1, 'test'))
    
    # Bulk insert
    hook.insert_rows(
        table='users',
        rows=[(1, 'Alice'), (2, 'Bob')],
        target_fields=['id', 'name']
    )
    
    return records
```

#### HttpHook
```python
from airflow.providers.http.hooks.http import HttpHook

def call_api(**context):
    hook = HttpHook(method='GET', http_conn_id='my_api')
    
    # GET request
    response = hook.run(endpoint='/users')
    data = response.json()
    
    # POST request
    hook = HttpHook(method='POST', http_conn_id='my_api')
    response = hook.run(
        endpoint='/users',
        data='{"name": "Alice"}',
        headers={'Content-Type': 'application/json'}
    )
    
    return data
```

#### S3Hook
```python
from airflow.providers.amazon.aws.hooks.s3 import S3Hook

def work_with_s3(**context):
    hook = S3Hook(aws_conn_id='my_aws')
    
    # List files
    files = hook.list_keys(bucket_name='my-bucket', prefix='data/')
    
    # Read file
    content = hook.read_key(key='data/file.json', bucket_name='my-bucket')
    
    # Upload file
    hook.load_string(
        string_data='{"key": "value"}',
        key='data/output.json',
        bucket_name='my-bucket'
    )
    
    # Check if file exists
    exists = hook.check_for_key(key='data/file.json', bucket_name='my-bucket')
    
    return files
```

### Creating Custom Hooks

```python
from airflow.hooks.base import BaseHook

class MyCustomHook(BaseHook):
    conn_name_attr = 'my_conn_id'
    default_conn_name = 'my_default_conn'
    conn_type = 'my_custom'
    hook_name = 'My Custom Hook'
    
    def __init__(self, my_conn_id='my_default_conn'):
        super().__init__()
        self.my_conn_id = my_conn_id
        self.connection = self.get_connection(my_conn_id)
    
    def get_data(self):
        # Use self.connection.host, self.connection.login, etc.
        return f"Connected to {self.connection.host}"
```

## Secrets Backend

For production environments, use a secrets backend instead of storing credentials in the database.

### AWS Secrets Manager
```python
# In airflow.cfg
[secrets]
backend = airflow.providers.amazon.aws.secrets.secrets_manager.SecretsManagerBackend
backend_kwargs = {
    "connections_prefix": "airflow/connections",
    "variables_prefix": "airflow/variables"
}
```

### HashiCorp Vault
```python
[secrets]
backend = airflow.providers.hashicorp.secrets.vault.VaultBackend
backend_kwargs = {
    "connections_path": "airflow/connections",
    "variables_path": "airflow/variables",
    "url": "http://vault:8200"
}
```

### GCP Secret Manager
```python
[secrets]
backend = airflow.providers.google.cloud.secrets.secret_manager.CloudSecretManagerBackend
backend_kwargs = {
    "connections_prefix": "airflow-connections",
    "variables_prefix": "airflow-variables",
    "project_id": "my-project"
}
```

## Best Practices

### 1. Never Hardcode Credentials
```python
# BAD
connection_string = "postgresql://admin:secret@localhost:5432/mydb"

# GOOD
hook = PostgresHook(postgres_conn_id='my_postgres')
```

### 2. Use Environment Variables for Sensitive Data
```bash
# Set in environment, not in code
export AIRFLOW_CONN_MY_DB=postgresql://...
export AIRFLOW_VAR_API_KEY=secret123
```

### 3. Access Variables in Templates
```python
# Avoid database queries during DAG parsing
bash_command='echo {{ var.value.my_key }}'
```

### 4. Use Hooks for Consistency
```python
# Hooks provide error handling, logging, and connection management
hook = PostgresHook(postgres_conn_id='my_postgres')
hook.run(sql)  # Better than raw psycopg2
```

### 5. Encrypt Sensitive Data
Ensure Fernet encryption is configured:
```bash
# Generate Fernet key
python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"

# Set in airflow.cfg or environment
export AIRFLOW__CORE__FERNET_KEY=your_fernet_key
```

## Summary

- **Variables**: Key-value configuration storage
- **Connections**: Credential and connection management
- **Hooks**: Python interfaces to external systems
- Use templates (`{{ var.value.key }}`) instead of `Variable.get()`
- Use secrets backends for production security

## Exercises

Complete the exercises in the `exercises/` folder to practice configuration management.

## Next Steps

Proceed to [Module 08: Sensors](../08-sensors/README.md) to learn about waiting for external events.
