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
	"strings"

	"github.com/pkg/errors"
	cephv1 "github.com/rook/rook/pkg/apis/ceph.rook.io/v1"
)

// RGW and radosgw-admin resolve the pools holding the RGW topology records (realm, zone group,
// zone, and period) from the four rgw_*_root_pool config options, each defaulting to the shared
// `.rgw.root`. Ceph parses the values as `pool[:namespace]`, so pointing all four at
// `.rgw.root:<realm>` confines a realm's topology records to a RADOS namespace of `.rgw.root`
// (spec rootPoolNamespaceStrategy: RealmName).
//
// The owner CR's spec decides the location when the realm is created — the CephObjectRealm in
// multisite, the CephObjectStore in single-site. The owner controller publishes the location in
// its CR's status.rootPool before writing any topology record, and every consumer reads it from
// there through the CR reference chain. Ceph is never asked where the records are: a consumer
// that cannot read the location requeues and tries again instead of guessing.

// rootPoolOptionNames are the four config options through which RGW and radosgw-admin resolve
// the pool holding each topology record type; Ceph parses their values as `pool[:namespace]`.
var rootPoolOptionNames = []string{
	"rgw_realm_root_pool",
	"rgw_zonegroup_root_pool",
	"rgw_zone_root_pool",
	"rgw_period_root_pool",
}

// rootPoolLocation renders a root pool location as `pool[:namespace]`. The empty namespace is
// the shared, un-namespaced `.rgw.root`.
func rootPoolLocation(namespace string) string {
	if namespace == "" {
		return rootPool
	}
	return rootPool + ":" + namespace
}

// SharedRootPoolLocation returns the location of the shared, un-namespaced root pool, the
// location of every realm provisioned without rootPoolNamespaceStrategy.
func SharedRootPoolLocation() string {
	return rootPoolLocation("")
}

// rootPoolArgs returns the CLI overrides pointing every topology record type at the given root
// pool location. The same --key=value form is understood by radosgw-admin and by the radosgw
// daemon.
func rootPoolArgs(location string) []string {
	args := make([]string, 0, len(rootPoolOptionNames))
	for _, option := range rootPoolOptionNames {
		args = append(args, "--"+strings.ReplaceAll(option, "_", "-")+"="+location)
	}
	return args
}

// DeriveRootPoolLocation derives the root pool location from an owner CR's
// rootPoolNamespaceStrategy and its realm name. An unknown strategy value is refused: the CR
// asks for a placement this operator version does not implement, and provisioning at the shared
// `.rgw.root` instead would silently put the records in the wrong place.
func DeriveRootPoolLocation(strategy, realmName string) (string, error) {
	switch strategy {
	case "":
		return rootPoolLocation(""), nil
	case cephv1.RootPoolNamespaceStrategyRealmName:
		return rootPoolLocation(realmName), nil
	default:
		return "", errors.Errorf("unknown rootPoolNamespaceStrategy %q: this operator version supports only %q", strategy, cephv1.RootPoolNamespaceStrategyRealmName)
	}
}

// ParseRootPoolLocation splits a published root pool location into its RADOS namespace, with
// the empty string meaning the shared, un-namespaced `.rgw.root`. Only `.rgw.root` locations
// are valid: the controllers never publish any other pool, so any other value is a hand-edited
// status. The namespace is spliced into the rgw_*_root_pool values, where `:` changes Ceph's
// pool[:namespace] parsing, so a second separator is rejected as well.
func ParseRootPoolLocation(location string) (string, error) {
	pool, namespace, found := strings.Cut(location, ":")
	if pool != rootPool || (found && namespace == "") || strings.Contains(namespace, ":") {
		return "", errors.Errorf("invalid root pool location %q: must be %q or %q", location, rootPool, rootPool+":<realm>")
	}
	return namespace, nil
}

// RealmRootPoolLocation reads the root pool location the realm controller published in the
// realm CR's status. Consumers reach this through the CR reference chain and requeue on error:
// a realm without a published location has not finished its first reconcile on an operator that
// knows the field yet.
func RealmRootPoolLocation(realm *cephv1.CephObjectRealm) (string, error) {
	if realm.Status == nil || realm.Status.RootPool == "" {
		return "", errors.Errorf("realm %q has not published its root pool location in status.rootPool yet", realm.Name)
	}
	if _, err := ParseRootPoolLocation(realm.Status.RootPool); err != nil {
		return "", errors.Wrapf(err, "realm %q published an invalid root pool location in status.rootPool", realm.Name)
	}
	return realm.Status.RootPool, nil
}

// RealmRootPoolNamespace is RealmRootPoolLocation reduced to the RADOS namespace, the form the
// Context carries for radosgw-admin invocations.
func RealmRootPoolNamespace(realm *cephv1.CephObjectRealm) (string, error) {
	location, err := RealmRootPoolLocation(realm)
	if err != nil {
		return "", err
	}
	return ParseRootPoolLocation(location)
}
