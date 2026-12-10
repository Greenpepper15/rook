---
title: CephObjectRealm CRD
---

Rook allows creation of a realm in a [Ceph Object Multisite](../../Storage-Configuration/Object-Storage-RGW/ceph-object-multisite.md)
configuration through a CRD. The following settings are available for Ceph object store realms.

## Example

```yaml
apiVersion: ceph.rook.io/v1
kind: CephObjectRealm
metadata:
  name: realm-a
  namespace: rook-ceph
# This endpoint in this section needs is an endpoint from the master zone  in the master zone group of realm-a. See object-multisite.md for more details.
spec:
  pull:
    endpoint: http://10.2.105.133:80
  defaultRealm: true
```

## Settings

### Metadata

* `name`: The name of the object realm to create
* `namespace`: The namespace of the Rook cluster where the object realm is created.

### Spec

* `pull`: This optional section is for the pulling the realm for another ceph cluster.
    * `endpoint`: The endpoint in the realm from another ceph cluster you want to pull from. This endpoint must be in the master zone of the master zone group of the realm.
* `defaultRealm`: When set to true, Rook will mark the CephObjectStore's realm as the default realm in the Ceph cluster. Only one realm can be marked default per root pool location: a realm namespaced by `rootPoolNamespaceStrategy` keeps its default marker at its own location and does not compete with realms elsewhere. Ceph does not allow default to be unassigned after it is assigned; a different realm can be marked default instead.
* `rootPoolNamespaceStrategy`: Controls where the realm's RGW topology records (realm, zone group, zone, and period)
    are stored. When unset, the records share the cluster-wide `.rgw.root` pool with every other realm. `RealmName`
    stores them in the RADOS namespace of `.rgw.root` named after the realm; the zone group, zone, and object store
    controllers for this realm follow the realm's resolved location, published in the realm's `status.rootPool`.
    The field is immutable and only applies to newly created (or pulled) realms: existing RGW topology cannot be
    relocated.
    See [Namespacing the RGW topology pool](../../Storage-Configuration/Object-Storage-RGW/object-storage.md#namespacing-the-rgw-topology-pool)
    for details and operational notes.

When deleting a CephObjectRealm, deletion will be blocked until all `CephObjectZoneGroups` belonging to the realm are removed.
