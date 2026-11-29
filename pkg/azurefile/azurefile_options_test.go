/*
Copyright 2019 The Kubernetes Authors.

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
	"flag"
	"reflect"
	"testing"
)

func TestDriverOptions_AddFlags(t *testing.T) {
	o := &DriverOptions{}
	typeInfo := reflect.TypeOf(*o)

	got := o.AddFlags()
	count := 0
	got.VisitAll(func(_ *flag.Flag) {
		count++
	})
	if count != typeInfo.NumField() {
		t.Errorf("DriverOptions.AddFlags() = %v, want %v", count, typeInfo.NumField())
	}
}

func TestDriverOptions_EnableMicrosoftFileShares(t *testing.T) {
	tests := []struct {
		desc     string
		args     []string
		expected bool
	}{
		{
			desc:     "on by default",
			args:     []string{},
			expected: true,
		},
		{
			desc:     "on with the flag",
			args:     []string{"--enable-microsoft-fileshares=true"},
			expected: true,
		},
		{
			desc:     "off with the flag",
			args:     []string{"--enable-microsoft-fileshares=false"},
			expected: false,
		},
	}

	for _, test := range tests {
		o := &DriverOptions{}
		if err := o.AddFlags().Parse(test.args); err != nil {
			t.Fatalf("test case: %s, failed to parse flags: %v", test.desc, err)
		}
		if o.EnableMicrosoftFileShares != test.expected {
			t.Errorf("test case: %s, EnableMicrosoftFileShares = %v, want %v", test.desc, o.EnableMicrosoftFileShares, test.expected)
		}
		if got := NewDriver(o).enableMicrosoftFileShares; got != test.expected {
			t.Errorf("test case: %s, driver enableMicrosoftFileShares = %v, want %v", test.desc, got, test.expected)
		}
	}
}
