// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package controllers

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestInstallImageChanged(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name    string
		live    string
		desired string
		want    bool
	}{
		{name: "same", live: "img:v1", desired: "img:v1", want: false},
		{name: "different", live: "img:v1", desired: "img:v2", want: true},
		{name: "empty desired ignores", live: "img:v1", desired: "", want: false},
		{name: "empty live with desired", live: "", desired: "img:v2", want: true},
		{name: "both empty", live: "", desired: "", want: false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tc.want, installImageChanged(tc.live, tc.desired))
		})
	}
}

func TestInstallImageFromConfig(t *testing.T) {
	t.Parallel()

	withImage := []byte(strings.TrimSpace(`
version: v1alpha1
machine:
  type: worker
  token: "xxxxxxxx.yyyyyyyyyyyyyyyy"
  ca:
    crt: LS0tLS0tLS0=
  install:
    image: factory.talos.dev/installer/abc123:v1.13.7
    disk: /dev/sda
cluster:
  id: "cluster-id"
  secret: "cluster-secret"
  controlPlane:
    endpoint: https://127.0.0.1:6443
  clusterName: test
  network:
    dnsDomain: cluster.local
    podSubnets:
      - 10.244.0.0/16
    serviceSubnets:
      - 10.96.0.0/12
  token: "zzzzzzzz.wwwwwwwwwwwwwwww"
  ca:
    crt: LS0tLS0tLS0=
`) + "\n")

	img, err := installImageFromConfig(withImage)
	require.NoError(t, err)
	assert.Equal(t, "factory.talos.dev/installer/abc123:v1.13.7", img)

	// normalizeConfig must preserve install.image for live/desired compares
	normalized, err := normalizeConfig(withImage)
	require.NoError(t, err)
	imgNorm, err := installImageFromConfig(normalized)
	require.NoError(t, err)
	assert.Equal(t, img, imgNorm)
}

func TestInstallImageFromConfigNoInstall(t *testing.T) {
	t.Parallel()

	noInstall := []byte(strings.TrimSpace(`
version: v1alpha1
machine:
  type: worker
  token: "xxxxxxxx.yyyyyyyyyyyyyyyy"
  ca:
    crt: LS0tLS0tLS0=
cluster:
  id: "cluster-id"
  secret: "cluster-secret"
  controlPlane:
    endpoint: https://127.0.0.1:6443
  clusterName: test
  network:
    dnsDomain: cluster.local
    podSubnets:
      - 10.244.0.0/16
    serviceSubnets:
      - 10.96.0.0/12
  token: "zzzzzzzz.wwwwwwwwwwwwwwww"
  ca:
    crt: LS0tLS0tLS0=
`) + "\n")

	img, err := installImageFromConfig(noInstall)
	require.NoError(t, err)
	assert.Empty(t, img)
	assert.False(t, installImageChanged(img, ""))
}

func TestInPlaceOperationTimeoutCoversUpgrade(t *testing.T) {
	t.Parallel()

	// Outer budget must leave room for upgrade then apply.
	assert.GreaterOrEqual(t, inPlaceOperationTimeout, inPlaceUpgradeTimeout+inPlaceApplyConvergeTimeout)
}
