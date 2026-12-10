/*
Copyright 2026 The Rook Authors. All rights reserved.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

	http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package object

import (
	"context"
	"testing"

	cephv1 "github.com/rook/rook/pkg/apis/ceph.rook.io/v1"
	rookfake "github.com/rook/rook/pkg/client/clientset/versioned/fake"
	"github.com/rook/rook/pkg/clusterd"
	"github.com/stretchr/testify/assert"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestRootPoolArgs(t *testing.T) {
	assert.Equal(t, []string{
		"--rgw-realm-root-pool=.rgw.root:my-store",
		"--rgw-zonegroup-root-pool=.rgw.root:my-store",
		"--rgw-zone-root-pool=.rgw.root:my-store",
		"--rgw-period-root-pool=.rgw.root:my-store",
	}, rootPoolArgs(rootPoolLocation("my-store")))

	assert.Equal(t, []string{
		"--rgw-realm-root-pool=.rgw.root",
		"--rgw-zonegroup-root-pool=.rgw.root",
		"--rgw-zone-root-pool=.rgw.root",
		"--rgw-period-root-pool=.rgw.root",
	}, rootPoolArgs(SharedRootPoolLocation()))
}

func TestDeriveRootPoolLocation(t *testing.T) {
	t.Run("empty strategy keeps the shared root pool", func(t *testing.T) {
		location, err := DeriveRootPoolLocation("", "my-realm")
		assert.NoError(t, err)
		assert.Equal(t, ".rgw.root", location)
	})
	t.Run("RealmName namespaces by realm", func(t *testing.T) {
		location, err := DeriveRootPoolLocation(cephv1.RootPoolNamespaceStrategyRealmName, "my-realm")
		assert.NoError(t, err)
		assert.Equal(t, ".rgw.root:my-realm", location)
	})
	t.Run("an unknown strategy is refused", func(t *testing.T) {
		_, err := DeriveRootPoolLocation("MetaPool", "my-realm")
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "unknown rootPoolNamespaceStrategy")
	})
}

func TestParseRootPoolLocation(t *testing.T) {
	t.Run("shared root pool", func(t *testing.T) {
		namespace, err := ParseRootPoolLocation(".rgw.root")
		assert.NoError(t, err)
		assert.Equal(t, "", namespace)
	})
	t.Run("namespaced root pool", func(t *testing.T) {
		namespace, err := ParseRootPoolLocation(".rgw.root:my-realm")
		assert.NoError(t, err)
		assert.Equal(t, "my-realm", namespace)
	})
	for _, invalid := range []string{"", "other-pool", "other-pool:ns", ".rgw.root:", ".rgw.root:a:b"} {
		t.Run("invalid location "+invalid, func(t *testing.T) {
			_, err := ParseRootPoolLocation(invalid)
			assert.Error(t, err)
		})
	}
}

func TestRealmRootPoolLocation(t *testing.T) {
	realm := &cephv1.CephObjectRealm{ObjectMeta: metav1.ObjectMeta{Name: "realm-a", Namespace: "rook-ceph"}}

	t.Run("no status yet", func(t *testing.T) {
		_, err := RealmRootPoolLocation(realm)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "has not published")
	})
	t.Run("status without a location", func(t *testing.T) {
		realm.Status = &cephv1.ObjectRealmStatus{Phase: "Ready"}
		_, err := RealmRootPoolLocation(realm)
		assert.Error(t, err)
	})
	t.Run("published shared location", func(t *testing.T) {
		realm.Status = &cephv1.ObjectRealmStatus{RootPool: ".rgw.root"}
		location, err := RealmRootPoolLocation(realm)
		assert.NoError(t, err)
		assert.Equal(t, ".rgw.root", location)
		namespace, err := RealmRootPoolNamespace(realm)
		assert.NoError(t, err)
		assert.Equal(t, "", namespace)
	})
	t.Run("published namespaced location", func(t *testing.T) {
		realm.Status = &cephv1.ObjectRealmStatus{RootPool: ".rgw.root:realm-a"}
		namespace, err := RealmRootPoolNamespace(realm)
		assert.NoError(t, err)
		assert.Equal(t, "realm-a", namespace)
	})
	t.Run("hand-edited location is refused", func(t *testing.T) {
		realm.Status = &cephv1.ObjectRealmStatus{RootPool: "bulk-data-pool"}
		_, err := RealmRootPoolLocation(realm)
		assert.Error(t, err)
	})
}

func TestGetMultisiteForObjectStoreRootPoolNamespace(t *testing.T) {
	ctx := context.TODO()
	namespace := "rook-ceph"

	newStore := func(spec cephv1.ObjectStoreSpec) *cephv1.CephObjectStore {
		return &cephv1.CephObjectStore{
			ObjectMeta: metav1.ObjectMeta{Name: "my-store", Namespace: namespace},
			Spec:       spec,
		}
	}

	t.Run("single-site store without a strategy", func(t *testing.T) {
		realm, zonegroup, zone, rootPoolNamespace, err := getMultisiteForObjectStore(ctx, &clusterd.Context{}, newStore(cephv1.ObjectStoreSpec{}))
		assert.NoError(t, err)
		assert.Equal(t, "my-store", realm)
		assert.Equal(t, "my-store", zonegroup)
		assert.Equal(t, "my-store", zone)
		assert.Equal(t, "", rootPoolNamespace)
	})

	t.Run("single-site store with RealmName", func(t *testing.T) {
		store := newStore(cephv1.ObjectStoreSpec{RootPoolNamespaceStrategy: cephv1.RootPoolNamespaceStrategyRealmName})
		_, _, _, rootPoolNamespace, err := getMultisiteForObjectStore(ctx, &clusterd.Context{}, store)
		assert.NoError(t, err)
		assert.Equal(t, "my-store", rootPoolNamespace)
	})

	t.Run("single-site store with an unknown strategy is refused", func(t *testing.T) {
		store := newStore(cephv1.ObjectStoreSpec{RootPoolNamespaceStrategy: "MetaPool"})
		_, _, _, _, err := getMultisiteForObjectStore(ctx, &clusterd.Context{}, store)
		assert.Error(t, err)
	})

	t.Run("single-site store follows its published status.rootPool over the spec", func(t *testing.T) {
		// the published location is the source of truth: consumers keep operating at the
		// records' real location even while the owner refuses a disagreeing spec edit
		store := newStore(cephv1.ObjectStoreSpec{RootPoolNamespaceStrategy: "MetaPool"})
		store.Status = &cephv1.ObjectStoreStatus{RootPool: ".rgw.root:my-store"}
		_, _, _, rootPoolNamespace, err := getMultisiteForObjectStore(ctx, &clusterd.Context{}, store)
		assert.NoError(t, err)
		assert.Equal(t, "my-store", rootPoolNamespace)
	})

	t.Run("single-site store provisioned before the field existed is pinned to the shared pool", func(t *testing.T) {
		store := newStore(cephv1.ObjectStoreSpec{RootPoolNamespaceStrategy: cephv1.RootPoolNamespaceStrategyRealmName})
		store.Status = &cephv1.ObjectStoreStatus{}
		_, _, _, rootPoolNamespace, err := getMultisiteForObjectStore(ctx, &clusterd.Context{}, store)
		assert.NoError(t, err)
		assert.Equal(t, "", rootPoolNamespace)
	})

	t.Run("external store", func(t *testing.T) {
		store := newStore(cephv1.ObjectStoreSpec{Gateway: cephv1.GatewaySpec{ExternalRgwEndpoints: []cephv1.EndpointAddress{{IP: "192.168.0.1"}}}})
		_, _, _, rootPoolNamespace, err := getMultisiteForObjectStore(ctx, &clusterd.Context{}, store)
		assert.NoError(t, err)
		assert.Equal(t, "", rootPoolNamespace)
	})

	t.Run("multisite store follows the realm's published location", func(t *testing.T) {
		zone := &cephv1.CephObjectZone{
			ObjectMeta: metav1.ObjectMeta{Name: "zone-a", Namespace: namespace},
			Spec:       cephv1.ObjectZoneSpec{ZoneGroup: "zonegroup-a"},
		}
		zonegroup := &cephv1.CephObjectZoneGroup{
			ObjectMeta: metav1.ObjectMeta{Name: "zonegroup-a", Namespace: namespace},
			Spec:       cephv1.ObjectZoneGroupSpec{Realm: "realm-a"},
		}
		realm := &cephv1.CephObjectRealm{
			ObjectMeta: metav1.ObjectMeta{Name: "realm-a", Namespace: namespace},
			Status:     &cephv1.ObjectRealmStatus{RootPool: ".rgw.root:realm-a"},
		}
		clusterdCtx := &clusterd.Context{RookClientset: rookfake.NewSimpleClientset(zone, zonegroup, realm)}

		store := newStore(cephv1.ObjectStoreSpec{Zone: cephv1.ZoneSpec{Name: "zone-a"}})
		realmName, zonegroupName, zoneName, rootPoolNamespace, err := getMultisiteForObjectStore(ctx, clusterdCtx, store)
		assert.NoError(t, err)
		assert.Equal(t, "realm-a", realmName)
		assert.Equal(t, "zonegroup-a", zonegroupName)
		assert.Equal(t, "zone-a", zoneName)
		assert.Equal(t, "realm-a", rootPoolNamespace)
	})

	t.Run("multisite store waits for an unpublished realm location", func(t *testing.T) {
		zone := &cephv1.CephObjectZone{
			ObjectMeta: metav1.ObjectMeta{Name: "zone-a", Namespace: namespace},
			Spec:       cephv1.ObjectZoneSpec{ZoneGroup: "zonegroup-a"},
		}
		zonegroup := &cephv1.CephObjectZoneGroup{
			ObjectMeta: metav1.ObjectMeta{Name: "zonegroup-a", Namespace: namespace},
			Spec:       cephv1.ObjectZoneGroupSpec{Realm: "realm-a"},
		}
		realm := &cephv1.CephObjectRealm{
			ObjectMeta: metav1.ObjectMeta{Name: "realm-a", Namespace: namespace},
		}
		clusterdCtx := &clusterd.Context{RookClientset: rookfake.NewSimpleClientset(zone, zonegroup, realm)}

		store := newStore(cephv1.ObjectStoreSpec{Zone: cephv1.ZoneSpec{Name: "zone-a"}})
		_, _, _, _, err := getMultisiteForObjectStore(ctx, clusterdCtx, store)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "root pool location")
	})
}
