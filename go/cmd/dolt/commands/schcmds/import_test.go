// Copyright 2026 Dolthub, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package schcmds

import (
	"regexp"
	"testing"

	"github.com/stretchr/testify/assert"
)

// TestImportSynopsisOptionsAreSupported checks that every --option shown in the
// synopsis of `dolt schema import` is accepted by its argument parser.
func TestImportSynopsisOptionsAreSupported(t *testing.T) {
	ap := ImportCmd{}.ArgParser()
	supported := make(map[string]bool)
	for _, opt := range ap.Supported {
		supported[opt.Name] = true
	}

	optRegex := regexp.MustCompile(`--([a-z][a-z0-9-]*)`)
	for _, line := range schImportDocs.Synopsis {
		for _, match := range optRegex.FindAllStringSubmatch(line, -1) {
			assert.True(t, supported[match[1]], "synopsis mentions unsupported option --%s", match[1])
		}
	}
}
