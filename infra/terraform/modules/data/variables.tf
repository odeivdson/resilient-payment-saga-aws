variable "name_prefix" {
  type = string
}

variable "enable_multi_az" {
  type    = bool
  default = false
}

variable "db_username" {
  type = string
}

variable "db_password" {
  type      = string
  sensitive = true
}
