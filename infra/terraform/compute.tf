# ------------------------------------------------------------------ Databricks (Spark jobs)
resource "azurerm_databricks_workspace" "dbx" {
  count                       = var.enable_databricks ? 1 : 0
  name                        = "dbw-${local.name}"
  resource_group_name         = azurerm_resource_group.rg.name
  location                    = azurerm_resource_group.rg.location
  sku                         = "premium"
  managed_resource_group_name = "rg-${var.prefix}-${var.environment}-dbx-managed"
  tags                        = local.tags
}

# ------------------------------------------------------------------ Azure Machine Learning (MLflow-compatible)
resource "azurerm_application_insights" "aml" {
  count               = var.enable_azureml ? 1 : 0
  name                = "appi-${local.name}"
  location            = azurerm_resource_group.rg.location
  resource_group_name = azurerm_resource_group.rg.name
  workspace_id        = azurerm_log_analytics_workspace.logs.id
  application_type    = "web"
  tags                = local.tags
}

resource "azurerm_storage_account" "aml" {
  count                    = var.enable_azureml ? 1 : 0
  name                     = substr("staml${local.name}", 0, 24)
  resource_group_name      = azurerm_resource_group.rg.name
  location                 = azurerm_resource_group.rg.location
  account_tier             = "Standard"
  account_replication_type = "LRS"
  tags                     = local.tags
}

resource "azurerm_machine_learning_workspace" "aml" {
  count                   = var.enable_azureml ? 1 : 0
  name                    = "mlw-${local.name}"
  location                = azurerm_resource_group.rg.location
  resource_group_name     = azurerm_resource_group.rg.name
  application_insights_id = azurerm_application_insights.aml[0].id
  key_vault_id            = azurerm_key_vault.kv.id
  storage_account_id      = azurerm_storage_account.aml[0].id
  identity { type = "SystemAssigned" }
  tags = local.tags
}

# ------------------------------------------------------------------ containers
resource "azurerm_container_registry" "acr" {
  name                = substr("acr${local.name}", 0, 50)
  resource_group_name = azurerm_resource_group.rg.name
  location            = azurerm_resource_group.rg.location
  sku                 = "Basic"
  admin_enabled       = false
  tags                = local.tags
}

resource "azurerm_user_assigned_identity" "apps" {
  name                = "id-${local.name}-apps"
  location            = azurerm_resource_group.rg.location
  resource_group_name = azurerm_resource_group.rg.name
}

resource "azurerm_role_assignment" "acr_pull" {
  scope                = azurerm_container_registry.acr.id
  role_definition_name = "AcrPull"
  principal_id         = azurerm_user_assigned_identity.apps.principal_id
}

resource "azurerm_role_assignment" "lake_rw" {
  scope                = azurerm_storage_account.lake.id
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = azurerm_user_assigned_identity.apps.principal_id
}

resource "azurerm_role_assignment" "kv_read" {
  scope                = azurerm_key_vault.kv.id
  role_definition_name = "Key Vault Secrets User"
  principal_id         = azurerm_user_assigned_identity.apps.principal_id
}

resource "azurerm_role_assignment" "aml_contrib" {
  count                = var.enable_azureml ? 1 : 0
  scope                = azurerm_machine_learning_workspace.aml[0].id
  role_definition_name = "AzureML Data Scientist"
  principal_id         = azurerm_user_assigned_identity.apps.principal_id
}

resource "azurerm_container_app_environment" "env" {
  name                       = "cae-${local.name}"
  location                   = azurerm_resource_group.rg.location
  resource_group_name        = azurerm_resource_group.rg.name
  log_analytics_workspace_id = azurerm_log_analytics_workspace.logs.id
  tags                       = local.tags
}

locals {
  kv_ref = { for k, s in azurerm_key_vault_secret.app : k => s.versionless_id }
  backend_env = {
    DB_NAME                     = "dataforge"
    DATAFORGE_STREAM_BACKEND    = "kafka"
    KAFKA_BOOTSTRAP_SERVERS     = "${azurerm_eventhub_namespace.ehns.name}.servicebus.windows.net:9093"
    KAFKA_SECURITY_PROTOCOL     = "SASL_SSL"
    KAFKA_SASL_MECHANISM        = "PLAIN"
    KAFKA_SASL_USERNAME         = "$ConnectionString"
    KAFKA_IDEMPOTENCE           = "false"
    KAFKA_COMPRESSION           = "none"
    DATAFORGE_PROCESSING_ENGINE = "spark"
    SPARK_MASTER_URL            = "local[*]"
    SPARK_JARS_PACKAGES         = "org.apache.hadoop:hadoop-azure:3.4.1"
    DATAFORGE_LAKE_URI          = "abfss://lake@${azurerm_storage_account.lake.name}.dfs.core.windows.net"
    AZURE_STORAGE_ACCOUNT_NAME  = azurerm_storage_account.lake.name
    AZURE_CLIENT_ID             = azurerm_user_assigned_identity.apps.client_id
    MLFLOW_TRACKING_URI = var.enable_azureml ? join("", [
      "azureml://${azurerm_resource_group.rg.location}.api.azureml.ms/mlflow/v1.0/subscriptions/",
      data.azurerm_client_config.current.subscription_id, "/resourceGroups/", azurerm_resource_group.rg.name,
      "/providers/Microsoft.MachineLearningServices/workspaces/", azurerm_machine_learning_workspace.aml[0].name
    ]) : "sqlite:////app/data/mlflow.db"
    CLERK_PUBLISHABLE_KEY       = var.clerk_publishable_key
  }
  backend_secret_env = {
    MONGO_URL                = "mongo-url"
    DATAFORGE_WAREHOUSE_URL  = "warehouse-url"
    KAFKA_SASL_PASSWORD      = "eventhubs-connection"
    DATAFORGE_SERVICE_TOKEN  = "service-token"
    CLERK_SECRET_KEY         = "clerk-secret-key"
    LLM_API_KEY              = "llm-api-key"
  }
}

resource "azurerm_container_app" "backend" {
  name                         = "dataforge-backend"
  container_app_environment_id = azurerm_container_app_environment.env.id
  resource_group_name          = azurerm_resource_group.rg.name
  revision_mode                = "Single"
  identity {
    type         = "UserAssigned"
    identity_ids = [azurerm_user_assigned_identity.apps.id]
  }
  registry {
    server   = azurerm_container_registry.acr.login_server
    identity = azurerm_user_assigned_identity.apps.id
  }
  dynamic "secret" {
    for_each = local.backend_secret_env
    content {
      name                = secret.value
      key_vault_secret_id = local.kv_ref[secret.value]
      identity            = azurerm_user_assigned_identity.apps.id
    }
  }
  template {
    min_replicas = 1
    max_replicas = 1 # background loops (stream consumer, scheduler) run in-process: keep a single replica
    container {
      name   = "backend"
      image  = "${azurerm_container_registry.acr.login_server}/dataforge-backend:${var.image_tag}"
      cpu    = 2
      memory = "4Gi"
      dynamic "env" {
        for_each = local.backend_env
        content {
          name  = env.key
          value = env.value
        }
      }
      dynamic "env" {
        for_each = local.backend_secret_env
        content {
          name        = env.key
          secret_name = env.value
        }
      }
      liveness_probe {
        transport = "HTTP"
        port      = 8001
        path      = "/api/health"
      }
    }
  }
  ingress {
    external_enabled = false
    target_port      = 8001
    traffic_weight {
      percentage      = 100
      latest_revision = true
    }
  }
  depends_on = [azurerm_role_assignment.acr_pull, azurerm_role_assignment.kv_read]
}

resource "azurerm_container_app" "frontend" {
  name                         = "dataforge-frontend"
  container_app_environment_id = azurerm_container_app_environment.env.id
  resource_group_name          = azurerm_resource_group.rg.name
  revision_mode                = "Single"
  identity {
    type         = "UserAssigned"
    identity_ids = [azurerm_user_assigned_identity.apps.id]
  }
  registry {
    server   = azurerm_container_registry.acr.login_server
    identity = azurerm_user_assigned_identity.apps.id
  }
  template {
    min_replicas = 1
    max_replicas = 3
    container {
      name   = "frontend"
      image  = "${azurerm_container_registry.acr.login_server}/dataforge-frontend:${var.image_tag}"
      cpu    = 0.5
      memory = "1Gi"
      env {
        name  = "BACKEND_URL"
        value = "http://dataforge-backend"
      }
    }
  }
  ingress {
    external_enabled = true
    target_port      = 80
    traffic_weight {
      percentage      = 100
      latest_revision = true
    }
  }
  depends_on = [azurerm_role_assignment.acr_pull]
}

resource "azurerm_container_app" "airflow" {
  name                         = "dataforge-airflow"
  container_app_environment_id = azurerm_container_app_environment.env.id
  resource_group_name          = azurerm_resource_group.rg.name
  revision_mode                = "Single"
  identity {
    type         = "UserAssigned"
    identity_ids = [azurerm_user_assigned_identity.apps.id]
  }
  registry {
    server   = azurerm_container_registry.acr.login_server
    identity = azurerm_user_assigned_identity.apps.id
  }
  secret {
    name                = "service-token"
    key_vault_secret_id = local.kv_ref["service-token"]
    identity            = azurerm_user_assigned_identity.apps.id
  }
  template {
    min_replicas = 1
    max_replicas = 1
    container {
      name    = "airflow"
      image   = "${azurerm_container_registry.acr.login_server}/dataforge-airflow:${var.image_tag}"
      cpu     = 1
      memory  = "2Gi"
      command = ["airflow", "standalone"]
      env {
        name  = "DATAFORGE_API_URL"
        value = "http://dataforge-backend/api"
      }
      env {
        name        = "DATAFORGE_SERVICE_TOKEN"
        secret_name = "service-token"
      }
      env {
        name  = "AIRFLOW__CORE__LOAD_EXAMPLES"
        value = "False"
      }
    }
  }
  ingress {
    external_enabled = false # reach it with `az containerapp` port-forward / VNet; add auth before exposing
    target_port      = 8080
    traffic_weight {
      percentage      = 100
      latest_revision = true
    }
  }
  depends_on = [azurerm_role_assignment.acr_pull, azurerm_role_assignment.kv_read]
}
