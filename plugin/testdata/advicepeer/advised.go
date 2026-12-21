//go:build advised

package main

import (
	packages "github.com/colony-2/c2j-packages"
	api "github.com/colony-2/pulse-provider-api"
)

func addAdvice(launch *api.Launch) {
	launch.Packages = &packages.Block{Refs: []string{"nix:A", "uv:B", "nix:A"}}
}

func received(launch api.Launch) string {
	if launch.Packages == nil {
		return "absent"
	}
	return "present"
}
