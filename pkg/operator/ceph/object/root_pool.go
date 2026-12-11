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
	"encoding/json"
	"strings"
	"syscall"

	"github.com/pkg/errors"
	cephv1 "github.com/rook/rook/pkg/apis/ceph.rook.io/v1"
	cephclient "github.com/rook/rook/pkg/daemon/ceph/client"
	cephconfig "github.com/rook/rook/pkg/operator/ceph/config"
	"github.com/rook/rook/pkg/util/exec"
	"github.com/rook/rook/pkg/util/log"
)

// ErrRootPoolLocationNotPublished reports a realm CR whose controller has not published
// status.rootPool yet — the state of every realm for a moment after an operator upgrade and
// in an all-at-once multisite apply. Consumers treat it as wait-and-requeue, not a failure.
var ErrRootPoolLocationNotPublished = errors.New("the realm has not published its root pool location in status.rootPool yet")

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

// rootPoolArgs returns the CLI overrides pointing every topology record type at the given root
// pool location. The same --key=value form is understood by radosgw-admin and by the radosgw
// daemon.
func rootPoolArgs(location string) []string {
	args := make([]string, 0, len(rootPoolOptionNames))
	for _, option := range rootPoolOptionNames {
		args = append(args, cephconfig.NewFlag(option, location))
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
		return rootPool, nil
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

// RealmRootPoolNamespace reads the RADOS namespace of the root pool location the realm
// controller published in the realm CR's status. Consumers reach this through the CR reference
// chain and requeue on error: a realm without a published location has not finished its first
// reconcile on an operator that knows the field yet.
func RealmRootPoolNamespace(realm *cephv1.CephObjectRealm) (string, error) {
	if realm.Status == nil || realm.Status.RootPool == "" {
		return "", errors.Wrapf(ErrRootPoolLocationNotPublished, "realm %q", realm.Name)
	}
	namespace, err := ParseRootPoolLocation(realm.Status.RootPool)
	if err != nil {
		return "", errors.Wrapf(err, "realm %q published an invalid root pool location in status.rootPool", realm.Name)
	}
	return namespace, nil
}

// ownerRootPoolLocation returns where an owner CR's topology records live. published is the
// CR's status.rootPool, nil while the CR has no status. The published location wins over the
// spec. A status without a location marks a CR provisioned before rootPoolNamespaceStrategy
// existed, which lives at the shared root pool. A CR without a status has provisioned nothing
// yet, so its spec decides.
func ownerRootPoolLocation(published *string, strategy, realmName string) (string, error) {
	if published == nil {
		return DeriveRootPoolLocation(strategy, realmName)
	}
	if *published == "" {
		return rootPool, nil
	}
	return *published, nil
}

// ReconcileOwnerRootPoolLocation publishes an owner CR's root pool location through publish
// when status.rootPool does not carry it yet, and runs the location agreement check: a spec
// whose derived location no longer matches the published one is refused, because topology
// records cannot be relocated (the CRD immutability rule cannot catch an edit that adds or
// removes the field). It returns the RADOS namespace of the location.
func ReconcileOwnerRootPoolLocation(published *string, strategy, realmName string, publish func(location string) error) (string, error) {
	desired, err := DeriveRootPoolLocation(strategy, realmName)
	if err != nil {
		return "", err
	}
	location, err := ownerRootPoolLocation(published, strategy, realmName)
	if err != nil {
		return "", err
	}
	namespace, err := ParseRootPoolLocation(location)
	if err != nil {
		return "", errors.Wrap(err, "invalid root pool location in status.rootPool")
	}
	if published == nil || *published != location {
		if err := publish(location); err != nil {
			return "", errors.Wrapf(err, "failed to publish the root pool location %q", location)
		}
	}
	if location != desired {
		return "", errors.Errorf("the topology records live at root pool location %q (status.rootPool) but the spec derives %q: topology records cannot be relocated; revert the rootPoolNamespaceStrategy change", location, desired)
	}
	return namespace, nil
}

// listRealmsAtRootPoolLocation runs `radosgw-admin realm list` with the four root pool options
// pointed explicitly at the given RADOS namespace of `.rgw.root` (the empty namespace is the
// un-namespaced pool itself) and returns the realm names it reports.
func listRealmsAtRootPoolLocation(objContext *Context, namespace string) ([]string, error) {
	// the explicit args carry the location; zero the context's own namespace so the
	// overrides are not emitted twice
	locationContext := *objContext
	locationContext.RootPoolNamespace = ""
	args := append([]string{"realm", "list"}, rootPoolArgs(rootPoolLocation(namespace))...)
	output, err := RunAdminCommandNoMultisite(&locationContext, true, args...)
	if err != nil {
		// ENOENT means no realm exists at the location
		if code, extractErr := exec.ExtractExitCode(err); extractErr == nil && code == int(syscall.ENOENT) {
			return []string{}, nil
		}
		return nil, err
	}

	var r realmType
	if err := json.Unmarshal([]byte(output), &r); err != nil {
		return nil, errors.Wrap(err, "failed to unmarshal realms")
	}
	return r.Realms, nil
}

// canDeleteRootPool reports whether deleting the shared `.rgw.root` pool is provably safe while
// tearing down the last single-site object store. The lastStore signal comes from `realm list`,
// which reports only the realms at the caller's own root pool location: it cannot see realms
// stored in other RADOS namespaces of the pool (spec rootPoolNamespaceStrategy), and a
// namespaced store's list never sees shared realms. Deleting the pool destroys every namespace
// in it, so every RADOS namespace that still holds objects is checked for realms, and only a
// check that proves the whole pool realm-free lets the deletion proceed. An occupied or
// unverifiable pool is retained with a log naming the reason, the store's own teardown
// continues either way, and retaining `.rgw.root` is already the normal outcome whenever
// another realm exists.
func canDeleteRootPool(objContext *Context) bool {
	namespaces, err := cephclient.RadosNamespacesWithObjects(objContext.Context, objContext.clusterInfo, rootPool)
	if err != nil {
		log.NamedWarning(objContext.NsName(), logger, "not deleting pool %q: cannot list its rados namespaces to verify that no other realm still uses it. %v", rootPool, err)
		return false
	}
	for _, namespace := range namespaces {
		realms, err := listRealmsAtRootPoolLocation(objContext, namespace)
		if err != nil {
			log.NamedWarning(objContext.NsName(), logger, "not deleting pool %q: cannot verify that root pool location %q holds no realm. %v", rootPool, rootPoolLocation(namespace), err)
			return false
		}
		if len(realms) > 0 {
			log.NamedInfo(objContext.NsName(), logger, "not deleting pool %q: realms %v still live at root pool location %q", rootPool, realms, rootPoolLocation(namespace))
			return false
		}
	}
	return true
}
