// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package controllers

import (
	"bytes"
	"context"
	"fmt"
	"net/netip"
	"strings"
	"time"

	"github.com/cosi-project/runtime/pkg/resource"
	machineapi "github.com/siderolabs/talos/pkg/machinery/api/machine"
	talosclient "github.com/siderolabs/talos/pkg/machinery/client"
	clientconfig "github.com/siderolabs/talos/pkg/machinery/client/config"
	"github.com/siderolabs/talos/pkg/machinery/config/configloader"
	"github.com/siderolabs/talos/pkg/machinery/config/encoder"
	configres "github.com/siderolabs/talos/pkg/machinery/resources/config"
	corev1 "k8s.io/api/core/v1"
	capiv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// Default in-place apply mode for Talos ApplyConfiguration. AUTO reboots the
// node only when the change requires it; NO_REBOOT fails instead of rebooting.
// Overridden via --in-place-apply-mode / TALOS_IN_PLACE_APPLY_MODE.
var inPlaceApplyMode = machineapi.ApplyConfigurationRequest_AUTO

// inPlaceApplyConvergeTimeout bounds post-apply verification, including time
// spent waiting for apid after an AUTO/REBOOT reboot.
const inPlaceApplyConvergeTimeout = 10 * time.Minute

// inPlaceUpgradeTimeout bounds waiting for a Talos OS upgrade (installer pull,
// A/B install, reboot) before ApplyConfiguration continues. Factory image
// pulls on bare metal can be slow; keep this comfortably above typical
// talosctl upgrade durations.
const inPlaceUpgradeTimeout = 20 * time.Minute

// inPlaceOperationTimeout is the outer budget for a full in-place update
// (optional upgrade + apply + secret rewrite). Used by the UpdateMachine
// background goroutine.
const inPlaceOperationTimeout = inPlaceUpgradeTimeout + inPlaceApplyConvergeTimeout + 2*time.Minute

// inPlaceApplier applies a fully rendered machine configuration to a live
// node. Split behind an interface so the UpdateMachine hook can be tested
// with a fake.
type inPlaceApplier interface {
	Apply(ctx context.Context, cluster *capiv1.Cluster, machine *capiv1.Machine, desiredConfig []byte) error
}

// talosAPIApplier talks to the node over the Talos API (apid), authenticated
// with the cluster talosconfig CABPT itself maintains. Note: machine
// configuration bytes contain the cluster secrets bundle — they must never be
// logged or embedded in errors.
type talosAPIApplier struct {
	client client.Client
	mode   machineapi.ApplyConfigurationRequest_Mode
}

func newTalosAPIApplier(c client.Client) *talosAPIApplier {
	return &talosAPIApplier{client: c, mode: inPlaceApplyMode}
}

// SetInPlaceApplyMode sets the package-wide Talos apply mode used by new
// appliers (UpdateMachine hook and TalosConfig UpdateInProgress path).
func SetInPlaceApplyMode(mode machineapi.ApplyConfigurationRequest_Mode) {
	inPlaceApplyMode = mode
}

// ParseInPlaceApplyMode maps CLI/env values to Talos ApplyConfiguration modes.
func ParseInPlaceApplyMode(s string) (machineapi.ApplyConfigurationRequest_Mode, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "", "auto":
		return machineapi.ApplyConfigurationRequest_AUTO, nil
	case "no-reboot", "noreboot", "no_reboot":
		return machineapi.ApplyConfigurationRequest_NO_REBOOT, nil
	case "reboot":
		return machineapi.ApplyConfigurationRequest_REBOOT, nil
	case "staged":
		return machineapi.ApplyConfigurationRequest_STAGED, nil
	default:
		return 0, fmt.Errorf("invalid in-place-apply-mode %q (want auto|no-reboot|reboot|staged)", s)
	}
}

func (a *talosAPIApplier) Apply(ctx context.Context, cluster *capiv1.Cluster, machine *capiv1.Machine, desiredConfig []byte) error {
	mode := a.mode
	if mode == 0 && inPlaceApplyMode != 0 {
		mode = inPlaceApplyMode
	}
	if mode == 0 {
		// Proto zero value is REBOOT; prefer AUTO unless explicitly configured.
		mode = machineapi.ApplyConfigurationRequest_AUTO
	}

	nodeIP, err := machineNodeAddress(machine)
	if err != nil {
		return err
	}

	cfg, err := a.clientConfig(ctx, cluster)
	if err != nil {
		return err
	}

	c, err := talosclient.New(ctx, talosclient.WithConfig(cfg))
	if err != nil {
		return fmt.Errorf("failed to create talos client: %w", err)
	}

	defer c.Close() //nolint:errcheck

	// apid on the endpoint (control plane) proxies the call to the target node.
	nodeCtx := talosclient.WithNode(ctx, nodeIP)

	desired, err := normalizeConfig(desiredConfig)
	if err != nil {
		return fmt.Errorf("failed to normalize desired config: %w", err)
	}

	live, err := a.liveConfig(nodeCtx, c)
	if err != nil {
		return err
	}

	if bytes.Equal(live, desired) {
		// already converged — idempotent no-op
		return nil
	}

	// ApplyConfiguration only updates machine config; it does not install a
	// new OS. When machine.install.image changes, run Talos Upgrade first
	// (A/B, no wipe of STATE/EPHEMERAL), then apply any remaining config.
	upgraded, err := a.upgradeIfInstallImageChanged(ctx, c, nodeIP, live, desired)
	if err != nil {
		return err
	}

	if upgraded {
		// Re-check after upgrade: image-only changes may already match;
		// otherwise ApplyConfiguration covers remaining fields.
		live, err = a.liveConfig(nodeCtx, c)
		if err != nil {
			return err
		}

		if bytes.Equal(live, desired) {
			return nil
		}
	}

	// AUTO: reboot only if the change requires it.
	// NO_REBOOT: fail if a reboot would be required.
	// REBOOT: always reboot after apply.
	// STAGED: write for next boot only (no live convergence expected).
	_, applyErr := c.ApplyConfiguration(nodeCtx, &machineapi.ApplyConfigurationRequest{
		Data: desiredConfig,
		Mode: mode,
	})

	if mode == machineapi.ApplyConfigurationRequest_STAGED {
		if applyErr != nil {
			return fmt.Errorf("apply configuration failed (node %s, mode staged): %w", nodeIP, applyErr)
		}

		// Staged config is not active until reboot — do not wait for live match.
		return nil
	}

	// AUTO/REBOOT may reboot the node: ApplyConfiguration can return an error
	// if apid drops mid-flight. Prefer convergence over the RPC error.
	if err := a.waitConfigConverged(ctx, c, nodeIP, desired); err != nil {
		if applyErr != nil {
			return fmt.Errorf("apply configuration failed (node %s, mode %s): %w (convergence: %v)",
				nodeIP, mode.String(), applyErr, err)
		}

		return fmt.Errorf("configuration did not converge after apply on node %s (mode %s): %w",
			nodeIP, mode.String(), err)
	}

	return nil
}

// upgradeIfInstallImageChanged runs talos Upgrade when desired machine.install.image
// differs from the live node. Returns upgraded=true when Upgrade was invoked and
// the live install image converged. No-op when images match or desired is empty.
//
// Upgrade A/B-installs the OS from the installer image and reboots; it does
// not wipe STATE/EPHEMERAL. stage=false starts immediately; force=false keeps
// Talos safety checks (e.g. etcd).
func (a *talosAPIApplier) upgradeIfInstallImageChanged(
	ctx context.Context,
	c *talosclient.Client,
	nodeIP string,
	live, desired []byte,
) (bool, error) {
	desiredImage, err := installImageFromConfig(desired)
	if err != nil {
		return false, fmt.Errorf("failed to read desired install image: %w", err)
	}

	liveImage, err := installImageFromConfig(live)
	if err != nil {
		return false, fmt.Errorf("failed to read live install image: %w", err)
	}

	if !installImageChanged(liveImage, desiredImage) {
		return false, nil
	}

	nodeCtx := talosclient.WithNode(ctx, nodeIP)

	// Upgrade RPC often returns before reboot completes, or fails when apid
	// drops mid-flight — same pattern as ApplyConfiguration + converge.
	_, upgradeErr := c.Upgrade(nodeCtx, desiredImage, false /* stage */, false /* force */)

	if err := a.waitInstallImage(ctx, c, nodeIP, desiredImage); err != nil {
		if upgradeErr != nil {
			return false, fmt.Errorf("upgrade to %s failed on node %s: %w (wait: %v)",
				desiredImage, nodeIP, upgradeErr, err)
		}

		return false, fmt.Errorf("upgrade to %s did not converge on node %s: %w",
			desiredImage, nodeIP, err)
	}

	return true, nil
}

// installImageChanged reports whether desired install image should trigger Upgrade.
// Empty desired image is ignored (no upgrade with an empty ref).
func installImageChanged(liveImage, desiredImage string) bool {
	if desiredImage == "" {
		return false
	}

	return liveImage != desiredImage
}

// installImageFromConfig returns machine.install.image from normalized config bytes.
func installImageFromConfig(raw []byte) (string, error) {
	provider, err := configloader.NewFromBytes(raw)
	if err != nil {
		return "", err
	}

	if provider.Machine() == nil {
		return "", nil
	}

	return provider.Machine().Install().Image(), nil
}

// waitInstallImage polls until live machine.install.image matches desired or
// the upgrade deadline expires. Tolerates transient apid unavailability during
// the upgrade reboot.
func (a *talosAPIApplier) waitInstallImage(
	ctx context.Context,
	c *talosclient.Client,
	nodeIP string,
	desiredImage string,
) error {
	deadline := time.Now().Add(inPlaceUpgradeTimeout)
	nodeCtx := talosclient.WithNode(ctx, nodeIP)

	var lastErr error

	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		if time.Now().After(deadline) {
			if lastErr != nil {
				return fmt.Errorf("timed out after %s: %w", inPlaceUpgradeTimeout, lastErr)
			}

			return fmt.Errorf("timed out after %s waiting for install image %q on %s",
				inPlaceUpgradeTimeout, desiredImage, nodeIP)
		}

		live, err := a.liveConfig(nodeCtx, c)
		if err != nil {
			lastErr = err
		} else {
			img, imgErr := installImageFromConfig(live)
			if imgErr != nil {
				lastErr = imgErr
			} else if img == desiredImage {
				return nil
			} else {
				lastErr = fmt.Errorf("live install image %q still differs from %q", img, desiredImage)
			}
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(5 * time.Second):
		}
	}
}

// waitConfigConverged polls live machine config until it matches desired or
// the deadline expires. Tolerates transient apid unavailability during reboot.
func (a *talosAPIApplier) waitConfigConverged(
	ctx context.Context,
	c *talosclient.Client,
	nodeIP string,
	desired []byte,
) error {
	deadline := time.Now().Add(inPlaceApplyConvergeTimeout)
	nodeCtx := talosclient.WithNode(ctx, nodeIP)

	var lastErr error

	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		if time.Now().After(deadline) {
			if lastErr != nil {
				return fmt.Errorf("timed out after %s: %w", inPlaceApplyConvergeTimeout, lastErr)
			}

			return fmt.Errorf("timed out after %s waiting for config convergence on %s",
				inPlaceApplyConvergeTimeout, nodeIP)
		}

		live, err := a.liveConfig(nodeCtx, c)
		if err != nil {
			// Node rebooting or apid temporarily unreachable.
			lastErr = err
		} else if bytes.Equal(live, desired) {
			return nil
		} else {
			lastErr = fmt.Errorf("live config still differs from desired")
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(5 * time.Second):
		}
	}
}

// clientConfig loads the cluster talosconfig (maintained by
// reconcileClientConfig) and keeps only routable endpoints.
func (a *talosAPIApplier) clientConfig(ctx context.Context, cluster *capiv1.Cluster) (*clientconfig.Config, error) {
	secret := &corev1.Secret{}
	if err := a.client.Get(ctx, client.ObjectKey{
		Namespace: cluster.Namespace,
		Name:      cluster.Name + "-talosconfig",
	}, secret); err != nil {
		return nil, fmt.Errorf("failed to get cluster talosconfig secret: %w", err)
	}

	raw, ok := secret.Data["talosconfig"]
	if !ok {
		return nil, fmt.Errorf("cluster talosconfig secret has no talosconfig key")
	}

	cfg, err := clientconfig.FromBytes(raw)
	if err != nil {
		return nil, fmt.Errorf("failed to parse cluster talosconfig: %w", err)
	}

	talosCtx, ok := cfg.Contexts[cfg.Context]
	if !ok {
		return nil, fmt.Errorf("cluster talosconfig has no context %q", cfg.Context)
	}

	talosCtx.Endpoints = preferredEndpoints(talosCtx.Endpoints)
	if len(talosCtx.Endpoints) == 0 {
		return nil, fmt.Errorf("cluster talosconfig has no usable endpoints")
	}

	return cfg, nil
}

func (a *talosAPIApplier) liveConfig(ctx context.Context, c *talosclient.Client) ([]byte, error) {
	res, err := c.COSI.Get(ctx, resource.NewMetadata(
		configres.NamespaceName,
		configres.MachineConfigType,
		configres.ActiveID,
		resource.VersionUndefined,
	))
	if err != nil {
		return nil, fmt.Errorf("failed to read live machine config: %w", err)
	}

	mc, ok := res.(*configres.MachineConfig)
	if !ok {
		return nil, fmt.Errorf("unexpected live machine config resource type %T", res)
	}

	raw, err := mc.Container().EncodeBytes(encoder.WithComments(encoder.CommentsDisabled))
	if err != nil {
		return nil, fmt.Errorf("failed to encode live machine config: %w", err)
	}

	return normalizeConfig(raw)
}

// normalizeConfig round-trips configuration bytes through the loader/encoder
// so live and rendered configs compare on canonical form.
func normalizeConfig(raw []byte) ([]byte, error) {
	provider, err := configloader.NewFromBytes(raw)
	if err != nil {
		return nil, err
	}

	return provider.EncodeBytes(encoder.WithComments(encoder.CommentsDisabled))
}

// machineNodeAddress picks the address apid should proxy to: prefer the
// machine's ExternalIP, fall back to an InternalIP outside the CGNAT range
// (mesh VPN addresses are never valid Talos node addresses).
func machineNodeAddress(machine *capiv1.Machine) (string, error) {
	cgnat := netip.MustParsePrefix("100.64.0.0/10")

	var internal string

	for _, addr := range machine.Status.Addresses {
		switch addr.Type {
		case capiv1.MachineExternalIP:
			return addr.Address, nil
		case capiv1.MachineInternalIP:
			if ip, err := netip.ParseAddr(addr.Address); err == nil && !cgnat.Contains(ip) && internal == "" {
				internal = addr.Address
			}
		}
	}

	if internal == "" {
		return "", fmt.Errorf("machine %s has no usable node address", machine.Name)
	}

	return internal, nil
}

// preferredEndpoints keeps public (globally routable) endpoints when any
// exist — the extension usually runs outside the cluster's private networks —
// and returns the input unchanged otherwise. Hostnames are always kept.
func preferredEndpoints(endpoints []string) []string {
	var public []string

	for _, ep := range endpoints {
		ip, err := netip.ParseAddr(ep)
		if err != nil {
			// hostname — assume routable
			public = append(public, ep)

			continue
		}

		if ip.IsGlobalUnicast() && !ip.IsPrivate() && !netip.MustParsePrefix("100.64.0.0/10").Contains(ip) {
			public = append(public, ep)
		}
	}

	if len(public) > 0 {
		return public
	}

	return endpoints
}
