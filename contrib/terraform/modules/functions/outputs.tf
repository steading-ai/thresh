output "functions" {
  description = "Each function's name, ARN, role ARN and role name, by its name in defs."
  value = { for n, f in aws_lambda_function.this : n => {
    name      = f.function_name
    arn       = f.arn
    role_arn  = aws_iam_role.function[n].arn
    role_name = aws_iam_role.function[n].name
  } }
}
