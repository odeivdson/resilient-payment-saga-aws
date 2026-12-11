variable "name_prefix" {
  type = string
}

variable "dlq_max_receive_count" {
  type    = number
  default = 3
}
