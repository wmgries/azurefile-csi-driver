/*
Copyright 2026 The Kubernetes Authors.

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

package azurefile

import (
	"maps"
	"slices"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// checkMFSParameterKeys returns InvalidArgument when two keys of one parameter map differ only in case, for example
// shareName and SHARENAME. Parameter names are not case sensitive, so they are the same parameter, and the order of a
// Go map would decide which value the driver used. A retry of the same request could then name another file share.
// source names the map in the message: the StorageClass, or the VolumeAttributesClass.
//
// A key of the VolumeAttributesClass that has the name of a key of the StorageClass in another case is not a
// duplicate: the merge of the two maps lets the VolumeAttributesClass replace the key, so the caller checks each map
// before the merge.
func checkMFSParameterKeys(parameters map[string]string, source string) error {
	keysByName := make(map[string][]string, len(parameters))
	for key := range parameters {
		name := strings.ToLower(key)
		keysByName[name] = append(keysByName[name], key)
	}
	for _, name := range slices.Sorted(maps.Keys(keysByName)) {
		if keys := keysByName[name]; len(keys) > 1 {
			slices.Sort(keys)
			return status.Errorf(codes.InvalidArgument, "%s has the parameters %q and %q, which are the same parameter because the names are not case sensitive: keep one of them", source, keys[0], keys[1])
		}
	}
	return nil
}

// checkMFSMutableParameters enforces the documented VolumeAttributesClass allowlist on CreateVolume
// (provisionedIOPS and provisionedBandwidth, case-insensitive) in sorted key order so unsupported keys
// cannot override StorageClass access or naming policy at creation time.
func checkMFSMutableParameters(mutableParams map[string]string) error {
	for _, key := range slices.Sorted(maps.Keys(mutableParams)) {
		switch strings.ToLower(key) {
		case provisionedIopsField, provisionedBandwidthField:
		default:
			return status.Errorf(codes.InvalidArgument, "mutable parameter %q is not supported for %s: only provisionedIOPS and provisionedBandwidth are mutable", key, microsoftFileShares)
		}
	}
	return nil
}
