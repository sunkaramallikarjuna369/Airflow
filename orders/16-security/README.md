# Module 16: Security and Authentication

## Overview

Learn how to secure your Airflow installation with RBAC, encryption, and secrets management.

## Learning Objectives

1. Configure Role-Based Access Control (RBAC)
2. Set up Fernet encryption
3. Use secrets backends
4. Apply security best practices

## RBAC (Role-Based Access Control)

### Built-in Roles
- **Admin**: Full access
- **Op**: Operational access
- **User**: View DAGs and status
- **Viewer**: Read-only
- **Public**: No access

### Enable RBAC
```ini
[webserver]
rbac = True
authenticate = True
```

### Create Users
```bash
airflow users create \
    --username admin \
    --role Admin \
    --email admin@example.com \
    --password secure_password
```

## Fernet Encryption

```bash
# Generate key
python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"

# Set in environment
export AIRFLOW__CORE__FERNET_KEY=your_key_here
```

## Secrets Backend

### AWS Secrets Manager
```ini
[secrets]
backend = airflow.providers.amazon.aws.secrets.secrets_manager.SecretsManagerBackend
```

### HashiCorp Vault
```ini
[secrets]
backend = airflow.providers.hashicorp.secrets.vault.VaultBackend
```

## Best Practices

1. Always enable RBAC in production
2. Use strong Fernet keys
3. Use secrets backend for credentials
4. Never expose config in webserver
5. Use HTTPS
6. Regularly rotate credentials

## Exercises

Complete the exercises in the `exercises/` folder.

## Next Steps

Proceed to [Module 17: Monitoring](../17-monitoring/README.md).
