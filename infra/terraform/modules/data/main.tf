resource "aws_db_instance" "postgres" {
  identifier              = "${var.name_prefix}-postgres"
  engine                  = "postgres"
  engine_version          = "16.4"
  instance_class          = "db.t4g.micro"
  allocated_storage       = 20
  storage_type            = "gp3"
  storage_encrypted       = true
  db_name                 = "payment_saga"
  username                = var.db_username
  password                = var.db_password
  multi_az                = var.enable_multi_az
  backup_retention_period = 7
  deletion_protection     = var.enable_multi_az
  skip_final_snapshot     = !var.enable_multi_az
  publicly_accessible     = false
}
