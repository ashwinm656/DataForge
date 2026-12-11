variable "prefix" {
  description = "Short lowercase name prefix (3-10 letters/digits)"
  type        = string
  default     = "dforge"
}

variable "location" {
  type    = string
  default = "eastus2"
}

variable "environment" {
  type    = string
  default = "dev"
}

variable "image_tag" {
  description = "Container image tag pushed by the deploy workflow"
  type        = string
  default     = "latest"
}

variable "clerk_publishable_key" {
  type      = string
  sensitive = true
}

variable "clerk_secret_key" {
  type      = string
  sensitive = true
}

variable "llm_api_key" {
  type      = string
  default   = ""
  sensitive = true
}

variable "enable_databricks" {
  description = "Create an Azure Databricks workspace for the Spark jobs"
  type        = bool
  default     = true
}

variable "enable_azureml" {
  description = "Create an Azure Machine Learning workspace (MLflow-compatible tracking/registry)"
  type        = bool
  default     = true
}
