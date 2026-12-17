output "functions" {
  description = "Each function's name, ARN and role ARN, by its name in defs."
  value = { for n, f in aws_lambda_function.this : n => {
    name     = f.function_name
    arn      = f.arn
    role_arn = aws_iam_role.function[n].arn
  } }
}
