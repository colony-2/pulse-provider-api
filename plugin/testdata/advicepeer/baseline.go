//go:build !advised

package main

import api "github.com/colony-2/pulse-provider-api"

func addAdvice(*api.Launch) {}

func received(api.Launch) string { return "unsupported" }
