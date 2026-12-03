package resourcemanager

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	vmdata "github.com/agoda-com/macOS-vz-kubelet/internal/data/vm"

	"github.com/Code-Hex/vz/v3"

	"github.com/virtual-kubelet/virtual-kubelet/errdefs"
	"github.com/virtual-kubelet/virtual-kubelet/log"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
)

// slotPool hands out the host's VM slots, numbered 1 to MaxVirtualMachines. A VM
// holds one slot from just before it is built until it is deleted, so two running
// VMs never share a number. Slots are held per pod UID, so a pod created again
// under the same name never takes over the slot of the old pod's VM. The number lets a VM use per-slot host resources, such
// as its own persistent cache disk, without any locking between the VMs.
type slotPool struct {
	free chan int

	mu   sync.Mutex
	held map[string]int
}

func newSlotPool(size int) *slotPool {
	p := &slotPool{
		free: make(chan int, size),
		held: make(map[string]int, size),
	}
	for slot := 1; slot <= size; slot++ {
		p.free <- slot
	}
	return p
}

// acquire blocks until a slot is free or ctx is done. claim runs with the pool
// locked, so a concurrent release for the same key waits until claim has returned;
// when claim reports false (the VM was deleted while waiting) the slot goes back
// to the pool and acquire fails with NotFound.
func (p *slotPool) acquire(ctx context.Context, key string, claim func(slot int) bool) (int, error) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	for {
		select {
		case slot := <-p.free:
			p.mu.Lock()
			if _, ok := p.held[key]; ok {
				p.mu.Unlock()
				p.free <- slot
				return 0, errdefs.AsInvalidInput(fmt.Errorf("virtual machine already holds a slot"))
			}
			if claim != nil && !claim(slot) {
				p.mu.Unlock()
				p.free <- slot
				return 0, errdefs.NotFound("virtual machine info expired")
			}
			p.held[key] = slot
			p.mu.Unlock()
			return slot, nil
		case <-ticker.C:
			log.G(ctx).Debug("waiting for a free VM slot")
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
}

// release returns the key's slot to the pool. It is a no-op when the key holds no
// slot, so calling it twice for the same VM is safe.
func (p *slotPool) release(key string) (int, bool) {
	slot, ok := p.detach(key)
	if ok {
		p.put(slot)
	}
	return slot, ok
}

// detach removes the key's slot from the held slots without making it free, for a
// slot whose VM has not stopped yet. The caller hands it back with put. Like
// release, it is a no-op when the key holds no slot.
func (p *slotPool) detach(key string) (int, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	slot, ok := p.held[key]
	if ok {
		delete(p.held, key)
	}
	return slot, ok
}

// put makes a detached slot free again.
func (p *slotPool) put(slot int) {
	p.free <- slot
}

// slotGuard releases a slot acquired for a VM that was never handed over: one that
// failed to build or start, or whose pod was deleted during the creation. Commit
// marks the hand-over (see commitCreation); from then on DeleteVirtualMachine
// releases the slot.
type slotGuard struct {
	client    *MacOSClient
	uid       string
	instance  vmStateReporter
	committed atomic.Bool
	release   sync.Once
}

// SetInstance records the VM built for the slot, so a failed start keeps the slot
// until that VM has stopped.
func (g *slotGuard) SetInstance(instance vmStateReporter) {
	g.instance = instance
}

func (g *slotGuard) Commit() {
	g.committed.Store(true)
}

func (g *slotGuard) Release(ctx context.Context) {
	g.release.Do(func() {
		if g.committed.Load() {
			return
		}
		g.client.releaseSlot(ctx, g.uid, g.instance)
	})
}

// vmStateReporter is the part of a VM instance the slot pool needs;
// *vm.VirtualMachineInstance satisfies it.
type vmStateReporter interface {
	State() vz.VirtualMachineState
}

// hasStopped reports whether a VM no longer runs, so its slot's disk is free.
func hasStopped(state vz.VirtualMachineState) bool {
	return state == vz.VirtualMachineStateStopped || state == vz.VirtualMachineStateError
}

// slotStopPollInterval is how often a slot whose VM did not stop checks again, and
// slotStopWarnInterval how often it says it is still waiting. Variables for the tests.
var (
	slotStopPollInterval = 2 * time.Second
	slotStopWarnInterval = 5 * time.Minute
)

// SlotEnvVar is set in every exec session of a VM to the VM's slot number.
const SlotEnvVar = "MACOS_VZ_SLOT"

// acquireSlot blocks until a VM slot is free, records it in the VM's info and adds
// SlotEnvVar to the VM's environment.
func (c *MacOSClient) acquireSlot(ctx context.Context, key types.NamespacedName, uid string) (int, *slotGuard, error) {
	slot, err := c.vmSlots.acquire(ctx, uid, func(slot int) bool {
		claimed := false
		c.updateOwn(key.Namespace, key.Name, uid, func(info vmdata.VirtualMachineInfo) vmdata.VirtualMachineInfo {
			if info.Deleting {
				return info
			}
			info.Slot = slot
			info.Resource.AddEnv(corev1.EnvVar{Name: SlotEnvVar, Value: strconv.Itoa(slot)})
			claimed = true
			return info
		})
		return claimed
	})
	if err != nil {
		return 0, nil, err
	}
	log.G(ctx).WithField("slot", slot).Info("acquired VM slot")
	return slot, &slotGuard{client: c, uid: uid}, nil
}

// releaseSlot gives the key's slot back once its VM has stopped. A VM that is still
// running (a force stop that failed or has not finished) may still be writing to the
// slot's disk, so its slot stays out of the pool until the VM stops, possibly never:
// a host then runs fewer VMs, but two VMs never share a slot's disk. instance is nil
// when no VM was built.
func (c *MacOSClient) releaseSlot(ctx context.Context, uid string, instance vmStateReporter) {
	slot, ok := c.vmSlots.detach(uid)
	if !ok {
		return
	}
	logger := log.G(ctx).WithField("slot", slot)
	if instance == nil || hasStopped(instance.State()) {
		c.vmSlots.put(slot)
		logger.Info("released VM slot")
		return
	}
	logger.WithField("state", instance.State().String()).Error("VM has not stopped; keeping its slot until it does")
	go func() {
		poll := time.NewTicker(slotStopPollInterval)
		defer poll.Stop()
		lastWarning := time.Now()
		for range poll.C {
			if hasStopped(instance.State()) {
				c.vmSlots.put(slot)
				logger.Info("VM stopped; released VM slot")
				return
			}
			if time.Since(lastWarning) >= slotStopWarnInterval {
				logger.WithField("state", instance.State().String()).Error("VM still has not stopped; its slot stays held")
				lastWarning = time.Now()
			}
		}
	}()
}
