package grid

// Provider identifies a backend and its expected responses and baseline signal.
type Provider struct {
	Name          string
	ResourceName  string
	Identity      string
	BaselineQueue string
}

func (p Provider) DeploymentName() string { return "mock-inference-" + p.Name }
func (p Provider) CredentialName() string { return "mock-credential-" + p.Name }
