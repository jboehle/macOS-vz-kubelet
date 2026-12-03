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
	"k8s.io/apimachinery/pkg/types"
)

// podA is the pod every hand-over test creates; uidA is its UID.
var podA = types.NamespacedName{Namespace: "default", Name: "a"}

const uidA = "uid-a"

// newHandoffClient returns a client with one slot and pod a stored as
// CreateVirtualMachine stores it.
func newHandoffClient(t *testing.T) *MacOSClient {
	t.Helper()
	c := &MacOSClient{vmSlots: newSlotPool(1), vms: vmdata.NewVirtualMachineData()}
	storePod(t, c, uidA)
	return c
}

// storePod registers pod a with the given UID, as CreateVirtualMachine does.
func storePod(t *testing.T, c *MacOSClient, uid string) {
	t.Helper()
	_, loaded := c.vms.LoadOrStore(podA.Namespace, podA.Name, vmdata.VirtualMachineInfo{
		UID:      uid,
		Resource: resource.NewMacOSVirtualMachine(nil),
		Creating: true,
	})
	require.False(t, loaded)
}

// markDeleting is the first step of DeleteVirtualMachine.
func markDeleting(c *MacOSClient) {
	c.vms.Update(podA.Namespace, podA.Name, func(i vmdata.VirtualMachineInfo) vmdata.VirtualMachineInfo {
		i.Deleting = true
		return i
	})
}

// slotFree reports whether another pod gets a slot within wait.
func slotFree(c *MacOSClient, wait time.Duration) bool {
	ctx, cancel := context.WithTimeout(context.Background(), wait)
	defer cancel()
	_, err := c.vmSlots.acquire(ctx, key("other"), nil)
	return err == nil
}

// Deleting the pod between slot acquisition and instance publication must not free
// the slot while the creation still holds it, and the creation must not publish
// (and so not start) its VM.
func TestDeleteBetweenSlotAcquisitionAndPublicationLeavesTheSlotToTheCreation(t *testing.T) {
	c := newHandoffClient(t)
	ctx := context.Background()

	_, guard, err := c.acquireSlot(ctx, podA, uidA)
	require.NoError(t, err)

	// DeleteVirtualMachine runs while the VM is being built.
	markDeleting(c)
	c.finishDeletion(ctx, podA.Namespace, podA.Name)
	assert.False(t, slotFree(c, 50*time.Millisecond), "deletion freed a slot the creation still holds")

	// The creation finishes building: it may not publish or start the VM.
	assert.False(t, c.publishInstance(podA.Namespace, podA.Name, uidA, nil))

	// The creation returns; its guard gives the slot back.
	guard.Release(ctx)
	assert.True(t, slotFree(c, time.Second))
}

// A pod created again under the same namespace and name between the old pod's
// deletion and its creation's publication: the old creation must not publish into,
// start from or hand over the new pod's record, the new pod gets a slot of its own,
// and the old creation releases only its own slot, once its VM has stopped.
func TestSameNamePodCreatedBeforeTheOldCreationPublishesIsNotTakenOver(t *testing.T) {
	fastSlotStopPolling(t)
	c := &MacOSClient{vmSlots: newSlotPool(2), vms: vmdata.NewVirtualMachineData()}
	storePod(t, c, uidA)
	ctx := context.Background()

	oldSlot, oldGuard, err := c.acquireSlot(ctx, podA, uidA)
	require.NoError(t, err)

	// The old pod is deleted while its VM is being built, and a new pod with the
	// same namespace and name is created.
	markDeleting(c)
	c.finishDeletion(ctx, podA.Namespace, podA.Name)
	const uidB = "uid-b"
	storePod(t, c, uidB)

	// The old creation resumes: none of its updates may land on the new record.
	assert.False(t, c.publishInstance(podA.Namespace, podA.Name, uidA, nil), "old creation published into the new pod's record")
	assert.False(t, c.commitCreation(podA.Namespace, podA.Name, uidA), "old creation handed over the new pod's record")
	info, found := c.vms.Load(podA.Namespace, podA.Name)
	require.True(t, found)
	assert.Equal(t, uidB, info.UID)
	assert.True(t, info.Creating, "the old creation changed the new pod's record")
	assert.False(t, info.Deleting)
	assert.Equal(t, 0, info.Slot)

	// The new pod gets the other slot while the old creation still holds its own.
	newSlot, newGuard, err := c.acquireSlot(ctx, podA, uidB)
	require.NoError(t, err)
	assert.NotEqual(t, oldSlot, newSlot)
	info, _ = c.vms.Load(podA.Namespace, podA.Name)
	assert.Equal(t, newSlot, info.Slot)

	// The old creation had started its VM and now stops it: its slot stays held
	// until that VM has stopped, and only that slot is released.
	oldVM := &fakeVM{state: vz.VirtualMachineStateStopping}
	oldGuard.SetInstance(oldVM)
	oldGuard.Release(ctx)
	assert.False(t, slotFree(c, 50*time.Millisecond), "old VM's slot freed while it was still stopping")
	oldVM.set(vz.VirtualMachineStateStopped)
	waitCtx, cancel := context.WithTimeout(ctx, time.Second)
	got, err := c.vmSlots.acquire(waitCtx, key("other"), nil)
	cancel()
	require.NoError(t, err)
	assert.Equal(t, oldSlot, got)

	// The new pod starts and hands over its VM; its slot stays its own.
	assert.True(t, c.publishInstance(podA.Namespace, podA.Name, uidB, nil))
	assert.True(t, c.commitCreation(podA.Namespace, podA.Name, uidB))
	newGuard.Commit()
	newGuard.Release(ctx)
	waitCtx, cancel = context.WithTimeout(ctx, 50*time.Millisecond)
	_, err = c.vmSlots.acquire(waitCtx, key("another"), nil)
	cancel()
	assert.ErrorIs(t, err, context.DeadlineExceeded, "the new pod's slot was released")
}

// Deleting the pod while its VM starts: the creation does not hand the VM over,
// stops it, and keeps the slot until it has stopped.
func TestDeleteWhileTheVMStartsKeepsTheSlotUntilTheCreationsVMStops(t *testing.T) {
	fastSlotStopPolling(t)
	c := newHandoffClient(t)
	ctx := context.Background()

	_, guard, err := c.acquireSlot(ctx, podA, uidA)
	require.NoError(t, err)
	require.True(t, c.publishInstance(podA.Namespace, podA.Name, uidA, nil))
	vm := &fakeVM{state: vz.VirtualMachineStateRunning}
	guard.SetInstance(vm)

	markDeleting(c)
	assert.False(t, c.commitCreation(podA.Namespace, podA.Name, uidA), "creation handed over a VM whose pod is being deleted")
	c.finishDeletion(ctx, podA.Namespace, podA.Name)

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

	_, guard, err := c.acquireSlot(ctx, podA, uidA)
	require.NoError(t, err)
	require.True(t, c.publishInstance(podA.Namespace, podA.Name, uidA, nil))
	require.True(t, c.commitCreation(podA.Namespace, podA.Name, uidA))
	guard.Commit()
	guard.Release(ctx) // the creation returns: a committed guard releases nothing
	assert.False(t, slotFree(c, 50*time.Millisecond))

	markDeleting(c)
	c.finishDeletion(ctx, podA.Namespace, podA.Name) // no VM instance in this test: released at once
	assert.True(t, slotFree(c, time.Second))
	_, found := c.vms.Load(podA.Namespace, podA.Name)
	assert.False(t, found)
}

// A pod deleted while waiting for a slot never gets one.
func TestDeletedPodDoesNotClaimASlot(t *testing.T) {
	c := newHandoffClient(t)
	markDeleting(c)

	_, _, err := c.acquireSlot(context.Background(), podA, uidA)
	require.Error(t, err)
	assert.True(t, slotFree(c, time.Second))
}

// A pod whose record was replaced while it waited for a slot never gets one.
func TestReplacedPodDoesNotClaimASlot(t *testing.T) {
	c := newHandoffClient(t)
	markDeleting(c)
	c.finishDeletion(context.Background(), podA.Namespace, podA.Name)
	storePod(t, c, "uid-b")

	_, _, err := c.acquireSlot(context.Background(), podA, uidA)
	require.Error(t, err)
	info, _ := c.vms.Load(podA.Namespace, podA.Name)
	assert.Equal(t, 0, info.Slot)
	assert.Empty(t, info.Resource.Env())
	assert.True(t, slotFree(c, time.Second))
}
