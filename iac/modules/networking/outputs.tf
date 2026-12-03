output "vpc_id" {
  description = "ID of the private VPC."
  value       = aws_vpc.this.id
}

output "private_subnet_ids" {
  description = "IDs of the private subnets across two availability zones."
  value       = aws_subnet.private[*].id
}

output "private_subnet_availability_zones" {
  description = "Availability zones corresponding to private_subnet_ids."
  value       = aws_subnet.private[*].availability_zone
}

output "db_subnet_group_name" {
  description = "Name of the Aurora DB subnet group."
  value       = aws_db_subnet_group.aurora.name
}

output "glue_security_group_id" {
  description = "ID of the AWS Glue ENI security group."
  value       = aws_security_group.glue.id
}

output "aurora_security_group_id" {
  description = "ID of the Aurora PostgreSQL security group."
  value       = aws_security_group.aurora.id
}
