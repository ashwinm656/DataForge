# DATAFORGE on Azure
#   ADLS Gen2 (lake) · Event Hubs (Kafka protocol) · Cosmos DB for MongoDB vCore (operational store)
#   PostgreSQL Flexible Server (warehouse) · Databricks (Spark) · Azure ML (MLflow tracking/registry)
#   Container Registry + Container Apps (backend, frontend, airflow) · Key Vault · Log Analytics

data "azurerm_client_config" "current" {}

resource "random_string" "suffix" {
  length  = 5
  upper   = false
  special = false
}

resource "random_password" "pg" {
  length  = 24
  special = false
}

resource "random_password" "mongo" {
  length  = 24
  special = false
}

resource "random_password" "service_token" {
  length  = 40
  special = false
}

locals {
  name = "${var.prefix}${var.environment}${random_string.suffix.result}"
  tags = { app = "dataforge", environment = var.environment, managed_by = "terraform" }
}

resource "azurerm_resource_group" "rg" {
  name     = "rg-${var.prefix}-${var.environment}"
  location = var.location
  tags     = local.tags
}

resource "azurerm_log_analytics_workspace" "logs" {
  name                = "log-${local.name}"
  location            = azurerm_resource_group.rg.location
  resource_group_name = azurerm_resource_group.rg.name
  sku                 = "PerGB2018"
  retention_in_days   = 30
  tags                = local.tags
}

# ------------------------------------------------------------------ lake: ADLS Gen2
resource "azurerm_storage_account" "lake" {
  name                            = substr("st${local.name}", 0, 24)
  resource_group_name             = azurerm_resource_group.rg.name
  location                        = azurerm_resource_group.rg.location
  account_tier                    = "Standard"
  account_replication_type        = "LRS"
  is_hns_enabled                  = true # hierarchical namespace = Data Lake Gen2
  min_tls_version                 = "TLS1_2"
  allow_nested_items_to_be_public = false
  tags                            = local.tags
}

resource "azurerm_storage_data_lake_gen2_filesystem" "lake" {
  name               = "lake"
  storage_account_id = azurerm_storage_account.lake.id
}

resource "azurerm_storage_data_lake_gen2_filesystem" "mlflow" {
  name               = "mlflow"
  storage_account_id = azurerm_storage_account.lake.id
}

# ------------------------------------------------------------------ stream: Event Hubs (Kafka)
resource "azurerm_eventhub_namespace" "ehns" {
  name                = "evhns-${local.name}"
  location            = azurerm_resource_group.rg.location
  resource_group_name = azurerm_resource_group.rg.name
  sku                 = "Standard" # Standard+ exposes the Kafka endpoint
  capacity            = 1
  tags                = local.tags
}

resource "azurerm_eventhub" "topics" {
  for_each          = toset(["customers", "suppliers", "products", "orders", "shipments", "payments", "incidents", "telemetry"])
  name              = "dataforge.${each.key}"
  namespace_id      = azurerm_eventhub_namespace.ehns.id
  partition_count   = 3
  message_retention = 7
}

resource "azurerm_eventhub_namespace_authorization_rule" "app" {
  name                = "dataforge-app"
  namespace_name      = azurerm_eventhub_namespace.ehns.name
  resource_group_name = azurerm_resource_group.rg.name
  listen              = true
  send                = true
  manage              = false
}

# ------------------------------------------------------------------ operational store: Cosmos DB for MongoDB (vCore)
resource "azurerm_mongo_cluster" "mongo" {
  name                   = "mongo-${local.name}"
  resource_group_name    = azurerm_resource_group.rg.name
  location               = azurerm_resource_group.rg.location
  administrator_username = "dataforge"
  administrator_password = random_password.mongo.result
  shard_count            = 1
  compute_tier           = "M30"
  high_availability_mode = "Disabled"
  storage_size_in_gb     = 32
  version                = "7.0"
  public_network_access  = "Enabled"
  tags                   = local.tags
}

resource "azurerm_mongo_cluster_firewall_rule" "azure" {
  name             = "allow-azure-services"
  mongo_cluster_id = azurerm_mongo_cluster.mongo.id
  start_ip_address = "0.0.0.0"
  end_ip_address   = "0.0.0.0"
}

# ------------------------------------------------------------------ warehouse: PostgreSQL Flexible Server
resource "azurerm_postgresql_flexible_server" "pg" {
  name                          = "psql-${local.name}"
  resource_group_name           = azurerm_resource_group.rg.name
  location                      = azurerm_resource_group.rg.location
  version                       = "16"
  administrator_login           = "dataforge"
  administrator_password        = random_password.pg.result
  sku_name                      = "B_Standard_B2s"
  storage_mb                    = 32768
  backup_retention_days         = 7
  public_network_access_enabled = true
  zone                          = "1"
  tags                          = local.tags
}

resource "azurerm_postgresql_flexible_server_database" "dw" {
  name      = "dataforge"
  server_id = azurerm_postgresql_flexible_server.pg.id
  charset   = "UTF8"
  collation = "en_US.utf8"
}

resource "azurerm_postgresql_flexible_server_firewall_rule" "azure" {
  name             = "allow-azure-services"
  server_id        = azurerm_postgresql_flexible_server.pg.id
  start_ip_address = "0.0.0.0"
  end_ip_address   = "0.0.0.0"
}

# ------------------------------------------------------------------ secrets
resource "azurerm_key_vault" "kv" {
  name                      = substr("kv-${local.name}", 0, 24)
  location                  = azurerm_resource_group.rg.location
  resource_group_name       = azurerm_resource_group.rg.name
  tenant_id                 = data.azurerm_client_config.current.tenant_id
  sku_name                  = "standard"
  enable_rbac_authorization = true
  purge_protection_enabled  = false
  tags                      = local.tags
}

resource "azurerm_role_assignment" "kv_admin_deployer" {
  scope                = azurerm_key_vault.kv.id
  role_definition_name = "Key Vault Secrets Officer"
  principal_id         = data.azurerm_client_config.current.object_id
}

locals {
  secrets = {
    "mongo-url"            = "mongodb+srv://dataforge:${random_password.mongo.result}@${azurerm_mongo_cluster.mongo.name}.global.mongocluster.cosmos.azure.com/?tls=true&authMechanism=SCRAM-SHA-256&retrywrites=false"
    "warehouse-url"        = "postgresql://dataforge:${random_password.pg.result}@${azurerm_postgresql_flexible_server.pg.fqdn}:5432/dataforge?sslmode=require"
    "eventhubs-connection" = azurerm_eventhub_namespace_authorization_rule.app.primary_connection_string
    "service-token"        = random_password.service_token.result
    "clerk-secret-key"     = var.clerk_secret_key
    "llm-api-key"          = var.llm_api_key == "" ? "unset" : var.llm_api_key
  }
}

resource "azurerm_key_vault_secret" "app" {
  for_each     = local.secrets
  name         = each.key
  value        = each.value
  key_vault_id = azurerm_key_vault.kv.id
  depends_on   = [azurerm_role_assignment.kv_admin_deployer]
}
