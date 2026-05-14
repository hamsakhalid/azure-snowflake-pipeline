# ============================================================
# main.tf — Azure Infrastructure for Clinical Data Pipeline
# ============================================================

terraform {
  required_providers {
    azurerm = {
      source  = "hashicorp/azurerm"
      version = "~> 3.100"
    }
    snowflake = {
      source  = "Snowflake-Labs/snowflake"
      version = "~> 0.90"
    }
  }
  backend "azurerm" {
    resource_group_name  = "medicore-tfstate-rg"
    storage_account_name = "medicoretfstate"
    container_name       = "tfstate"
    key                  = "clinical-pipeline.tfstate"
  }
}

provider "azurerm" {
  features {}
}

# ── Resource Group ────────────────────────────────────────────

resource "azurerm_resource_group" "main" {
  name     = "${var.prefix}-rg"
  location = var.location
  tags     = var.common_tags
}

# ── Azure Data Lake Storage Gen2 ─────────────────────────────

resource "azurerm_storage_account" "datalake" {
  name                     = "${var.prefix}adls"
  resource_group_name      = azurerm_resource_group.main.name
  location                 = azurerm_resource_group.main.location
  account_tier             = "Standard"
  account_replication_type = "GRS"
  account_kind             = "StorageV2"
  is_hns_enabled           = true   # Hierarchical namespace = ADLS Gen2

  tags = var.common_tags
}

resource "azurerm_storage_container" "raw" {
  name                  = "raw"
  storage_account_name  = azurerm_storage_account.datalake.name
  container_access_type = "private"
}

resource "azurerm_storage_container" "processed" {
  name                  = "processed"
  storage_account_name  = azurerm_storage_account.datalake.name
  container_access_type = "private"
}

resource "azurerm_storage_container" "rejected" {
  name                  = "rejected"
  storage_account_name  = azurerm_storage_account.datalake.name
  container_access_type = "private"
}

# ── Azure Data Factory ────────────────────────────────────────

resource "azurerm_data_factory" "main" {
  name                = "${var.prefix}-adf"
  location            = azurerm_resource_group.main.location
  resource_group_name = azurerm_resource_group.main.name

  identity {
    type = "SystemAssigned"
  }

  tags = var.common_tags
}

# Grant ADF Managed Identity access to ADLS
resource "azurerm_role_assignment" "adf_storage" {
  scope                = azurerm_storage_account.datalake.id
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = azurerm_data_factory.main.identity[0].principal_id
}

# ── Azure Key Vault (secrets management) ─────────────────────

resource "azurerm_key_vault" "main" {
  name                = "${var.prefix}-kv"
  location            = azurerm_resource_group.main.location
  resource_group_name = azurerm_resource_group.main.name
  tenant_id           = data.azurerm_client_config.current.tenant_id
  sku_name            = "standard"
  soft_delete_retention_days = 7

  tags = var.common_tags
}

data "azurerm_client_config" "current" {}

# ── Outputs ───────────────────────────────────────────────────

output "storage_account_name" {
  value = azurerm_storage_account.datalake.name
}

output "adf_name" {
  value = azurerm_data_factory.main.name
}

output "key_vault_uri" {
  value = azurerm_key_vault.main.vault_uri
}
