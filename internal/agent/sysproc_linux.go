package agent

import "syscall"

// sysProcAttr puts the Worker into its own process group and ends it with the agent, also in a pod with a shared PID
// namespace, where the agent is not PID 1.
func sysProcAttr() *syscall.SysProcAttr {
	return &syscall.SysProcAttr{Setpgid: true, Pdeathsig: syscall.SIGKILL}
}
