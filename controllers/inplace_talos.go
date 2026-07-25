// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package controllers

import (
	"bytes"
	"context"
	"fmt"
	"net/netip"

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
}

func (a *talosAPIApplier) Apply(ctx context.Context, cluster *capiv1.Cluster, machine *capiv1.Machine, desiredConfig []byte) error {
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

	// NO_REBOOT: the apply fails instead of rebooting an in-service node when
	// the change cannot be applied live; the operator then falls back to a
	// rolling recreate (generation bump).
	_, err = c.ApplyConfiguration(nodeCtx, &machineapi.ApplyConfigurationRequest{
		Data: desiredConfig,
		Mode: machineapi.ApplyConfigurationRequest_NO_REBOOT,
	})
	if err != nil {
		return fmt.Errorf("apply configuration failed (node %s): %w", nodeIP, err)
	}

	// Verify convergence.
	live, err = a.liveConfig(nodeCtx, c)
	if err != nil {
		return err
	}

	if !bytes.Equal(live, desired) {
		return fmt.Errorf("configuration did not converge after apply on node %s", nodeIP)
	}

	return nil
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
