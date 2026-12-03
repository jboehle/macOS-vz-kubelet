package resourcemanager

import (
	"context"
	"testing"
	"time"

	vmdata "github.com/agoda-com/macOS-vz-kubelet/internal/data/vm"
	"github.com/agoda-com/macOS-vz-kubelet/pkg/resource"

	"github.com/Code-Hex/vz/v3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newHandoffClient returns a client with one slot and a pod "a" as
// CreateVirtualMachine stores it.
func newHandoffClient(t *testing.T) *MacOSClient {
	t.Helper()
	c := &MacOSClient{vmSlots: newSlotPool(1), vms: vmdata.NewVirtualMachineData()}
	_, loaded := c.vms.LoadOrStore("default", "a", vmdata.VirtualMachineInfo{
		Resource: resource.NewMacOSVirtualMachine(nil),
		Creating: true,
	})
	require.False(t, loaded)
	return c
}

// markDeleting is the first step of DeleteVirtualMachine.
func markDeleting(c *MacOSClient, name string) {
	c.vms.Update("default", name, func(i vmdata.VirtualMachineInfo) vmdata.VirtualMachineInfo {
		i.Deleting = true
		return i
	})
}

// slotFree reports whether another pod gets a slot within wait.
func slotFree(c *MacOSClient, wait time.Duration) bool {
	ctx, cancel := context.WithTimeout(context.Background(), wait)
	defer cancel()
	_, err := c.vmSlots.acquire(ctx, key("b"), nil)
	return err == nil
}

// Deleting the pod between slot acquisition and instance publication must not free
// the slot while the creation still holds it, and the creation must not publish
// (and so not start) its VM.
func TestDeleteBetweenSlotAcquisitionAndPublicationLeavesTheSlotToTheCreation(t *testing.T) {
	c := newHandoffClient(t)
	ctx := context.Background()

	_, guard, err := c.acquireSlot(ctx, key("a"))
	require.NoError(t, err)

	// DeleteVirtualMachine runs while the VM is being built.
	markDeleting(c, "a")
	c.finishDeletion(ctx, "default", "a")
	assert.False(t, slotFree(c, 50*time.Millisecond), "deletion freed a slot the creation still holds")

	// The creation finishes building: it may not publish or start the VM.
	assert.False(t, c.publishInstance("default", "a", nil))

	// The creation returns; its guard gives the slot back.
	guard.Release(ctx)
	assert.True(t, slotFree(c, time.Second))
}

// Deleting the pod while its VM starts: the creation does not hand the VM over,
// stops it, and keeps the slot until it has stopped.
func TestDeleteWhileTheVMStartsKeepsTheSlotUntilTheCreationsVMStops(t *testing.T) {
	fastSlotStopPolling(t)
	c := newHandoffClient(t)
	ctx := context.Background()

	_, guard, err := c.acquireSlot(ctx, key("a"))
	require.NoError(t, err)
	require.True(t, c.publishInstance("default", "a", nil))
	vm := &fakeVM{state: vz.VirtualMachineStateRunning}
	guard.SetInstance(vm)

	markDeleting(c, "a")
	assert.False(t, c.commitCreation("default", "a"), "creation handed over a VM whose pod is being deleted")
	c.finishDeletion(ctx, "default", "a")

	vm.set(vz.VirtualMachineStateStopping) // the creation stops its VM
	guard.Release(ctx)
	assert.False(t, slotFree(c, 50*time.Millisecond), "slot freed while the VM was still stopping")

	vm.set(vz.VirtualMachineStateStopped)
	assert.True(t, slotFree(c, time.Second))
}

// A creation that started and handed over its VM leaves the slot to the deletion.
func TestDeleteAfterTheHandOverReleasesTheSlot(t *testing.T) {
	c := newHandoffClient(t)
	ctx := context.Background()

	_, guard, err := c.acquireSlot(ctx, key("a"))
	require.NoError(t, err)
	require.True(t, c.publishInstance("default", "a", nil))
	require.True(t, c.commitCreation("default", "a"))
	guard.Commit()
	guard.Release(ctx) // the creation returns: a committed guard releases nothing
	assert.False(t, slotFree(c, 50*time.Millisecond))

	markDeleting(c, "a")
	c.finishDeletion(ctx, "default", "a") // no VM instance in this test: released at once
	assert.True(t, slotFree(c, time.Second))
	_, found := c.vms.Load("default", "a")
	assert.False(t, found)
}

// A pod deleted while waiting for a slot never gets one.
func TestDeletedPodDoesNotClaimASlot(t *testing.T) {
	c := newHandoffClient(t)
	markDeleting(c, "a")

	_, _, err := c.acquireSlot(context.Background(), key("a"))
	require.Error(t, err)
	assert.True(t, slotFree(c, time.Second))
}
