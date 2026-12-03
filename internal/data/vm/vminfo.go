package vm

import (
	"context"

	"github.com/agoda-com/macOS-vz-kubelet/internal/sshconn"
	"github.com/agoda-com/macOS-vz-kubelet/pkg/resource"
)

// VirtualMachineInfo stores the information about macOS virtual machine
type VirtualMachineInfo struct {
	Ref string
	// UID is the pod's UID. A pod deleted and created again under the same
	// namespace and name gets a new record with a new UID; the old pod's creation
	// only changes a record with its own UID.
	UID                string
	Resource           resource.MacOSVirtualMachine
	DownloadCancelFunc context.CancelFunc
	// Slot is the VM's slot number on the host (1 to MaxVirtualMachines), or 0
	// while the VM is waiting for one.
	Slot int
	// Creating is true from CreateVirtualMachine until the creation has started
	// the VM and handed it over (or has ended). While it is true the creation
	// owns the VM's slot, and a deletion leaves the slot to it.
	Creating bool
	// Deleting is set when DeleteVirtualMachine begins. A creation still running
	// then does not publish or keep its VM.
	Deleting bool

	// SSHConn is the per-VM persistent SSH connection: one cached client shared
	// across all exec sessions for this VM, reconnecting on transport death. Nil
	// until CreateVirtualMachine eager-creates it; closed in DeleteVirtualMachine.
	SSHConn *sshconn.Connection
}
