package defs

// Role describes an IAM role Thresh uses.
type Role struct {
	Name string
}

// ARN is the role's ARN in account, in the aws partition.
func (r Role) ARN(account string) string { return "arn:aws:iam::" + account + ":role/" + r.Name }

// JobRunner is the role whose sessions, narrowed to one job, the edge
// serves to a job on a queue with workload identity (docs/security.md
// "Workload identity"). Locally Moto's STS issues them in its default
// account, LocalAccount.
var JobRunner = Role{Name: "thresh-job-runner"}

// LocalAccount is the account Moto reports for the Compose stack.
const LocalAccount = "123456789012"
